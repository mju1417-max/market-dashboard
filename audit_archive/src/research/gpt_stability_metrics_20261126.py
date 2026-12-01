#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GPT #17871 지시서 ①~⑥ 완료 증거 집계 (2026-11-26 적용).

적용 전(2026-11-25 07:50 ~ 2026-11-26 07:34)과 적용 후(2026-11-26 07:45 ~ 집계시각)의
같은 소스 로그를 대조한다. 읽기 전용 — 어떤 원장도 고치지 않는다.

① 추가 AI 호출 횟수          : check 실패(=복구 turn/AI 호출) 횟수, meta.check_fail_count
② 실행 전 대기·실행 중 초과  : heartbeat 간격 공백(실행 누락), 실행 중 소요 50초 초과
③ 제때 수신 종목·분봉과 지연 : upbit bar_receipts 의 (received_at - bar_ts) 분포
④ Shadow 완료·이월·재개      : P78 ticks(DB_READ_DEFERRED 포함) · P1/P2 ticks.jsonl
⑤ P78 DB 열기 실패·폴백·첫 정상 회차 : p78_shadow.db ticks/db_read_state + db_read.log
⑥ 중요 감시 지연·장중 경보 유지     : POSID 회차 간격, P78/P1P2/upbit 경보 조건 잔존
"""
from __future__ import annotations

import datetime
import json
import os
import re
import sqlite3
import statistics
import sys

WS = "<WORKSPACE>"
KST = datetime.timezone(datetime.timedelta(hours=9))
BEFORE = (datetime.datetime(2026, 11, 25, 7, 50), datetime.datetime(2026, 11, 26, 7, 34))
AFTER = (datetime.datetime(2026, 11, 26, 7, 45), datetime.datetime.now())
SA = "scheduled-actions"


def kst(s):
    return datetime.datetime.strptime(str(s)[:19], "%Y-%m-%d %H:%M:%S")


def in_win(t, w):
    return w[0] <= t <= w[1]


def hb(path):
    out = []
    try:
        lines = open(path, encoding="utf-8", errors="replace").read().splitlines()
    except OSError:
        return out
    for l in lines:
        m = re.match(r"(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) KST\t(\S+)\t(\d+)s", l)
        if m:
            rec = dict(at=kst(m.group(1)), state=m.group(2), elapsed=int(m.group(3)), raw=l)
            md = re.search(r"sched_delay=(-?\d+)s", l)
            rec["sched_delay"] = int(md.group(1)) if md else None
            mc = re.search(r"collect=(\w+)@end([\d.]+)s", l)
            if mc:
                rec["phase"], rec["collect_end"] = mc.group(1), float(mc.group(2))
            out.append(rec)
            continue
        try:
            d = json.loads(l)
        except Exception:
            continue
        if "at" in d and ("outcome" in d or "elapsed_s" in d):
            d["at"] = kst(d["at"])
            d.setdefault("elapsed", int(d.get("elapsed_s") or 0))
            d["state"] = d.get("outcome") or d.get("state")
            out.append(d)
    return out


def gaps(records, interval_s):
    gs = []
    for a, b in zip(records, records[1:]):
        gs.append((b["at"] - a["at"]).total_seconds())
    return gs


def summarize_hb(name, interval_s, before=BEFORE, after=AFTER):
    recs = hb(os.path.join(WS, SA, name, "state/check_heartbeat.log"))
    first = min((x["at"] for x in recs), default=None)
    out = {"instrumented_from": (first.strftime("%Y-%m-%d %H:%M") if first else None)}
    for label, w in (("before", before), ("after", after)):
        r = [x for x in recs if in_win(x["at"], w)]
        g = gaps(r, interval_s)
        el = sorted(x["elapsed"] for x in r)
        hrs = max((w[1] - w[0]).total_seconds() / 3600.0, 0.01)
        out[label] = dict(
            runs=len(r), hours=round(hrs, 2), runs_per_hour=round(len(r) / hrs, 2),
            elapsed_p50=(statistics.median(el) if el else None), elapsed_max=(max(el) if el else None),
            elapsed_over_50=sum(1 for e in el if e >= 50),
            missed_runs=sum(1 for x in g if x > interval_s * 1.5),
            gap_max_s=(max(g) if g else None),
            alarms=sum(1 for x in r if str(x["state"]).startswith(("rc=", "alarm"))
                       or x["state"] in ("failed",)),
            sched_delay=[x["sched_delay"] for x in r if x.get("sched_delay") not in (None, -1)],
            states={s: sum(1 for x in r if x["state"] == s) for s in {x["state"] for x in r}},
        )
        out[label]["sched_delay_max"] = (max(out[label]["sched_delay"]) if out[label]["sched_delay"] else None)
        out[label].pop("sched_delay")
        if not out[label]["runs"]:
            out[label]["not_instrumented"] = True   # 이 창에 기록이 없음(0회와 구분)
    return out


def p78_ledger():
    p = os.path.join(WS, SA, "🔬-p78-shadow-전진/state/p78_shadow.db")
    con = sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=5)
    q = lambda s, a=(): con.execute(s, a).fetchall()
    out = {}
    for label, w in (("before", BEFORE), ("after", AFTER)):
        a, b = w[0].strftime("%Y-%m-%d %H:%M:%S"), w[1].strftime("%Y-%m-%d %H:%M:%S")
        rows = q("SELECT market, errors, scan_status, COALESCE(elapsed_ms,0) FROM ticks "
                 "WHERE run_at>=? AND run_at<=?", (a, b))
        by = {}
        for m, err, st, el in rows:
            d = by.setdefault(m, dict(ticks=0, errors=0, deferred=0, elapsed=[]))
            d["ticks"] += 1
            if err:
                d["errors"] += 1
            if st == "DB_READ_DEFERRED":
                d["deferred"] += 1
            d["elapsed"].append(el)
        for m, d in by.items():
            d["elapsed_p50_ms"] = round(statistics.median(d["elapsed"]), 0) if d["elapsed"] else None
            d.pop("elapsed")
        out[label] = by
    out["db_read_state"] = [dict(market=r[0], consecutive=r[1], last_error=r[2], last_mode=r[3],
                                 last_ok=r[4], first_ok_after_fail=r[5], fallback=r[6], deferred=r[7])
                            for r in q("SELECT market,consecutive_fail,last_error,last_mode,last_ok_at,"
                                       "first_ok_after_fail_at,fallback_count,deferred_count FROM db_read_state")]
    # 오류 이력(전체) — 원인·시각
    out["error_history"] = [dict(at=r[0], market=r[1], error=r[2]) for r in
                            q("SELECT run_at,market,errors FROM ticks WHERE errors IS NOT NULL "
                              "AND errors<>'' ORDER BY run_at")]
    con.close()
    # db_read.log 폴백 기록
    fb = []
    try:
        for l in open(os.path.join(WS, SA, "🔬-p78-shadow-전진/state/db_read.log"), encoding="utf-8"):
            d = json.loads(l)
            if d.get("fallback") or d.get("mode") != "source_ro":
                fb.append(d)
    except OSError:
        pass
    out["fallback_events"] = fb[-20:]
    return out


def p1p2():
    p = os.path.join(WS, SA, "🔬-p1-p2-독립-shadow-전진/state/ticks.jsonl")
    out = {}
    rows = []
    try:
        for l in open(p, encoding="utf-8", errors="replace"):
            try:
                d = json.loads(l)
            except Exception:
                continue
            d["_at"] = kst(str(d.get("run_at"))[:19].replace("T", " "))
            rows.append(d)
    except OSError:
        pass
    for label, w in (("before", BEFORE), ("after", AFTER)):
        r = [x for x in rows if in_win(x["_at"], w)]
        el = [x.get("elapsed_ms") or 0 for x in r]
        out[label] = dict(ticks=len(r), errors=sum(1 for x in r if x.get("outcome") == "error"),
                          elapsed_ms_p50=round(statistics.median(el), 0) if el else None,
                          elapsed_ms_max=max(el) if el else None,
                          partial=sum(1 for x in r if (x.get("budget") or {}).get("state") == "partial_deferred"),
                          signals=sum(int(x.get("signals") or 0) for x in r),
                          round_gap_min_max=None)
        times = [x["_at"] for x in r]
        gs = [(b - a).total_seconds() / 60.0 for a, b in zip(times, times[1:])]
        out[label]["round_gap_min_max"] = round(max(gs), 2) if gs else None
    return out


def upbit_receipts():
    """③ 제때 수신: 회차(5분)마다 **그 회차에 받은 최신 봉**의 지연과 종목 수.

    한 번에 count=N 봉을 받으므로 "모든 영수증의 지연"을 중앙값으로 쓰면 과거 봉이 섞여
    의미가 없다.<br>그래서 (종목, 수신 5분창)별로 **최신 봉**(max bar_ts)을 골라 지연을 잰다.
    """
    p = os.path.join(WS, SA, "📈-업비트-모의투자-분석/state/upbit_1m.db")
    con = sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=10)
    out = {}
    for label, w in (("before", BEFORE), ("after", AFTER)):
        a, b = int(w[0].timestamp()), int(w[1].timestamp())
        rows = con.execute("SELECT market, MAX(bar_ts), received_at FROM bar_receipts "
                           "WHERE received_at>=? AND received_at<=? "
                           "GROUP BY market, CAST(received_at/300 AS INT)", (a, b)).fetchall()
        lag = [r[2] - r[1] for r in rows]
        lag_sorted = sorted(lag)
        rounds = {}
        for m, bt, ra in rows:
            rounds.setdefault(ra // 300, set()).add(m)
        per_round = [len(v) for v in rounds.values()]
        hrs = max((w[1] - w[0]).total_seconds() / 3600.0, 0.01)
        out[label] = dict(
            rounds=len(rounds), receipts=len(rows),
            markets_per_round_p50=(statistics.median(per_round) if per_round else None),
            markets_per_round_max=(max(per_round) if per_round else None),
            lag_newest_p50_s=(lag_sorted[len(lag_sorted) // 2] if lag_sorted else None),
            lag_newest_p90_s=(lag_sorted[int(len(lag_sorted) * 0.9)] if lag_sorted else None),
            lag_le_180s_ratio=(round(sum(1 for x in lag if x <= 180) / len(lag), 3) if lag else None),
            rounds_per_hour=round(len(rounds) / hrs, 1))
    con.close()
    return out


def main():
    data = dict(
        generated_at=datetime.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
        windows=dict(before=[BEFORE[0].strftime("%Y-%m-%d %H:%M"), BEFORE[1].strftime("%Y-%m-%d %H:%M")],
                     after=[AFTER[0].strftime("%Y-%m-%d %H:%M"), AFTER[1].strftime("%Y-%m-%d %H:%M")]),
        posid=summarize_hb("🏛️-우체국금융개발원-이전-감시", 900),   # 2026-11-26 주기 5→15분
        p78_hb=summarize_hb("🔬-p78-shadow-전진", 300),
        p1p2_hb=summarize_hb("🔬-p1-p2-독립-shadow-전진", 300),
        upbit_hb=summarize_hb("📈-업비트-모의투자-분석", 300),
        p78=p78_ledger(),
        p1p2=p1p2(),
        upbit=upbit_receipts(),
    )
    # 적용 전 P78·P1/P2 는 하트비트 로그가 없었다(이번에 신설) — 원장 기준값을 전 창 근거로 따로 적는다.
    try:
        b = data["p78"]["before"]
        data["derived"] = {
            "note": ("적용 전 P78·P1P2 는 heartbeat 로그가 없다(2026-11-26 신설). "
                     "전 창 근거는 각 액션 원장(ticks)이다."),
            "p78_before_ticks_per_market": {m: b.get(m, {}).get("ticks") for m in ("UP", "KR", "US")},
            "p78_before_errors_per_market": {m: b.get(m, {}).get("errors") for m in ("UP", "KR", "US")},
            "p78_before_elapsed_p50_ms": {m: b.get(m, {}).get("elapsed_p50_ms") for m in ("UP", "KR", "US")},
            "p1p2_before_ticks": data["p1p2"]["before"].get("ticks"),
            "p1p2_before_errors": data["p1p2"]["before"].get("errors"),
        }
    except Exception:
        pass
    for name in ("🏛️-우체국금융개발원-이전-감시", "🔬-p78-shadow-전진",
                 "🔬-p1-p2-독립-shadow-전진", "📈-업비트-모의투자-분석"):
        try:
            m = json.load(open(os.path.join(WS, SA, name, "meta.json"), encoding="utf-8"))
        except OSError:
            continue
        key = {"🏛️-우체국금융개발원-이전-감시": "posid", "🔬-p78-shadow-전진": "p78_hb",
               "🔬-p1-p2-독립-shadow-전진": "p1p2_hb", "📈-업비트-모의투자-분석": "upbit_hb"}[name][:4]
        data.setdefault("meta", {})[name] = dict(check_fail_count=m.get("check_fail_count"),
                                                 failure_generation=m.get("check_failure_generation"),
                                                 last_check_test=m.get("check_test"),
                                                 next_run_at=m.get("next_run_at"))
    path = os.path.join(WS, "research/evaluation_summaries/gpt_stability_20261126.json")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=1)
    print(json.dumps({k: data[k] for k in ("windows", "posid", "p78_hb", "p1p2_hb", "upbit_hb")},
                     ensure_ascii=False, indent=1, default=str)[:4000])
    print("saved", path)


if __name__ == "__main__":
    main()
