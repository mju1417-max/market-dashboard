#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P105 — UP 5분 전종목 커버(병렬 수집) **비교 지표** 계산기.

지시 #22061 3항: "회차별 고유 조회 종목 수·유효 봉 수신 종목 수·비우선 종목 재방문 시간·발송 지연을
기존 방식과 비교하고, 무거래로 봉이 생성되지 않은 경우와 수집 실패를 구분하며, 새 수집 방식으로
상승 전 추가 포착한 고유 사건과 확보한 선행시간을 04시 보고에 넣으시오."

원천(모두 **읽기 전용**)
  · `📈-업비트-모의투자-분석/state/upbit_1m.db` — `bar_receipts`(수신 시각, received_at 인덱스)와
    `candles_1m`(봉). 창 안의 영수증을 **한 번** 범위 스캔해 지표를 만든다.
  · `.../state/collect_metrics.jsonl` — 적용 뒤 회차별 수집 요약(모듈이 쓴다).
  · `.../state/collector_cursor.json` — 마지막 회차 실측(고유 조회·429·소요).
  · `.../state/p105_apply.json` — 적용 시각(적용 전/후 경계).
  · `.../state/surge_patterns.json` — 5분 스냅샷 +5% 급등 사건(적용 전/후 공통 기준).
  · `research/evaluation_summaries/p105_ab_test_20261128.json` — 격리 A/B 시험 실측.

정의
  · 회차 = 5분 버킷. `회차 고유 종목` = 그 버킷에 **영수증이 하나라도 생긴** 종목 수(적용 전은
    커서에 회차 값이 남지 않으므로 같은 정의로 양쪽을 잰다. A/B 시험의 '조회 종목 수'가 별도 근거다).
  · `유효 봉 수신 종목` = 같은 버킷에서 **행이 실제로 늘어난** 종목 수(collect_metrics 적용 후).
  · `무거래(정상 0건)` = HTTP 200 응답에 새 봉이 없던 종목(ok_no_bar). `수집 실패` = 오류(HTTP·타임아웃·
    네트워크). 429 는 따로 센다 — **무거래를 실패로 세지 않는다**.
  · `비우선` = 현재 24h 거래대금 상위 24종목이 아닌 종목(양쪽 창에 같은 목록을 적용해 비교).
  · `재방문` = 같은 종목의 연속 영수증 간격(초).
  · `선행시간` = 급등 사건 직전 봉이 **사건 시작 전에** 도착해 있었는지. `prev_bar_age_s`(사건 시각 −
    직전 봉 영수증)가 작을수록 그 종목의 데이터가 신선했다는 뜻이다.
"""

from __future__ import annotations

import json
import sqlite3
import statistics
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
UP_STATE = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state"
UP_DB = UP_STATE / "upbit_1m.db"


def _jload(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def _q(vals, q):
    if not vals:
        return None
    s = sorted(vals)
    i = min(len(s) - 1, max(0, int(round((len(s) - 1) * q))))
    return s[i]


def load_apply(state_dir=None):
    return _jload((Path(state_dir) if state_dir else UP_STATE) / "p105_apply.json", {}) or {}


def top_volume_markets(state_dir=None, n=24):
    """비우선 판정용 상위 n 종목(현재 24h 거래대금 스냅샷). 양쪽 창에 같은 목록을 쓴다."""
    hist = _jload((Path(state_dir) if state_dir else UP_STATE) / "market_history.json", {}) or {}
    snap = hist.get("prev_snapshot") or {}
    ranked = sorted(snap.items(), key=lambda kv: (kv[1] or {}).get("vol_억", 0) or 0, reverse=True)
    return [m for m, _ in ranked[:n]]


def receipt_metrics(lo_ep, hi_ep, split_ep, top24=None, db_path=None):
    """한 번의 범위 스캔으로 적용 전/후 지표를 만든다.

    반환: {"pre": {...}, "post": {...}, "window": {...}}
    """
    path = str(db_path or UP_DB)
    top24 = set(top24 or [])
    conn = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=20.0)
    conn.execute("PRAGMA query_only=ON")
    conn.execute("PRAGMA temp_store=MEMORY")
    buckets = {"pre": {}, "post": {}}
    recv_by = {"pre": {}, "post": {}}
    lag = {"pre": [], "post": []}
    n_recv = {"pre": 0, "post": 0}
    try:
        cur = conn.execute(
            "SELECT market, bar_ts, received_at FROM bar_receipts"
            " WHERE received_at >= ? AND received_at < ?", (int(lo_ep), int(hi_ep)))
        for mk, bar_ts, recv in cur:
            side = "post" if (split_ep and recv >= split_ep) else "pre"
            n_recv[side] += 1
            b = (int(recv) // 300) * 300
            buckets[side].setdefault(b, set()).add(mk)
            recv_by[side].setdefault(mk, []).append(int(recv))
            if bar_ts is not None and recv is not None:
                l = int(recv) - (int(bar_ts) + 60)
                if -5 <= l <= 3 * 86400:
                    lag[side].append(l)
    finally:
        conn.close()

    out = {"window": {"lo_kst": datetime.fromtimestamp(lo_ep, KST).strftime("%Y-%m-%d %H:%M"),
                      "hi_kst": datetime.fromtimestamp(hi_ep, KST).strftime("%Y-%m-%d %H:%M"),
                      "split_kst": (datetime.fromtimestamp(split_ep, KST).strftime("%Y-%m-%d %H:%M")
                                    if split_ep else None)}}
    for side in ("pre", "post"):
        per_bucket = sorted(len(v) for v in buckets[side].values())
        rev_all, rev_nonprio = [], []
        for mk, arr in recv_by[side].items():
            arr.sort()
            for a, b in zip(arr, arr[1:]):
                if b > a:
                    rev_all.append(b - a)
                    if top24 and mk not in top24:
                        rev_nonprio.append(b - a)
        out[side] = {
            "receipts": n_recv[side],
            "buckets": len(per_bucket),
            "unique_per_bucket_p50": _q(per_bucket, 0.5),
            "unique_per_bucket_p90": _q(per_bucket, 0.9),
            "unique_per_bucket_max": per_bucket[-1] if per_bucket else None,
            "symbols": len(recv_by[side]),
            "revisit_p50_s": _q(rev_all, 0.5), "revisit_p90_s": _q(rev_all, 0.9),
            "revisit_max_s": rev_all and max(rev_all) or None,
            "nonprio_revisit_p50_s": _q(rev_nonprio, 0.5),
            "nonprio_revisit_p90_s": _q(rev_nonprio, 0.9),
            "nonprio_revisit_max_s": max(rev_nonprio) if rev_nonprio else None,
            "lag_p50_s": _q(lag[side], 0.5), "lag_p90_s": _q(lag[side], 0.9),
            "lag_over_90s_pct": (round(100.0 * sum(1 for x in lag[side] if x > 90) / len(lag[side]), 2)
                                 if lag[side] else None),
            "lag_le_60s_pct": (round(100.0 * sum(1 for x in lag[side] if x <= 60) / len(lag[side]), 2)
                               if lag[side] else None),
            "lag_le_300s_pct": (round(100.0 * sum(1 for x in lag[side] if x <= 300) / len(lag[side]), 2)
                                if lag[side] else None),
        }
    return out


def run_metrics(metrics_jsonl=None, split_ep=None):
    """collect_metrics.jsonl(적용 후 회차 요약) 집계 — 무거래/실패 구분이 여기 있다."""
    p = Path(metrics_jsonl) if metrics_jsonl else UP_STATE / "collect_metrics.jsonl"
    rows = []
    try:
        for line in p.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except Exception:
                continue
            if split_ep and int(r.get("ts") or 0) < split_ep:
                continue
            rows.append(r)
    except OSError:
        rows = []
    if not rows:
        return {"runs": 0}
    def avg(key):
        vals = [float(r[key]) for r in rows if isinstance(r.get(key), (int, float))]
        return round(sum(vals) / len(vals), 1) if vals else None
    def p90(key):
        vals = sorted(float(r[key]) for r in rows if isinstance(r.get(key), (int, float)))
        return _q(vals, 0.9)
    return {
        "runs": len(rows),
        "first_kst": rows[0].get("kst"), "last_kst": rows[-1].get("kst"),
        "workers": max(int(r.get("workers") or 0) for r in rows),
        "rps": max(float(r.get("rps") or 0) for r in rows),
        "attempted_avg": avg("attempted"), "attempted_p90": p90("attempted"),
        "attempted_max": max(int(r.get("attempted") or 0) for r in rows),
        "new_bar_markets_avg": avg("new_bar_markets"),
        "no_new_row_avg": avg("no_new_row"),
        "no_new_row_total": int(sum(int(r.get("no_new_row") or 0) for r in rows)),
        "ok_no_bar_avg": avg("ok_no_bar"),
        "errors_avg": avg("errors"), "errors_total": int(sum(int(r.get("errors") or 0) for r in rows)),
        "http_429_total": int(sum(int(r.get("http_429") or 0) for r in rows)),
        "net_errors_total": int(sum(int(r.get("net_errors") or 0) for r in rows)),
        "elapsed_avg": avg("elapsed_s"), "elapsed_max": max(float(r.get("elapsed_s") or 0) for r in rows),
        "collect_end_max": max(float(r.get("collect_end_s") or 0) for r in rows),
        "not_visited_avg": avg("not_visited"),
        "needed_avg": avg("needed"),
        "lag_p50_avg": avg("lag_p50_s"), "lag_p90_avg": avg("lag_p90_s"),
        "revisit_p50_avg": avg("revisit_p50_s"), "revisit_p90_avg": avg("revisit_p90_s"),
        "dup_ignored_total": int(sum(int(r.get("dup_ignored") or 0) for r in rows)),
        "rows_new_total": int(sum(int(r.get("rows_new") or 0) for r in rows)),
    }


def surge_lead(lo_ep, hi_ep, split_ep, db_path=None, limit=400):
    """급등 사건(5분 스냅샷 +5%)별 '직전 봉이 사건 전에 도착했는가'를 적용 전/후로 나눠 센다.

    · 사건 시각 t, 종목 m. `bar_receipts` 에서 m 의 t 이전 마지막 영수증 시각 r 를 찾는다(PK 범위 조회).
    · `prev_bar_age_s = t - r` — 작을수록 사건 직전에 그 종목 데이터가 신선했다.
      이 값이 버킷 간격(≈300초)보다 크면 **상승이 시작되기 전에 그 종목의 최신 봉이 없었다**(사후 포착).
    · `fresh = prev_bar_age_s <= 120` — 사건 2분 전 안에 봉이 들어와 있었던 사건.
    """
    p = Path(db_path) if db_path else UP_DB
    surges = (_jload(UP_STATE / "surge_patterns.json", {}) or {}).get("surges") or []
    conn = sqlite3.connect("file:%s?mode=ro" % (p,), uri=True, timeout=20.0)
    conn.execute("PRAGMA query_only=ON")
    res = {"pre": {"n": 0, "fresh": 0, "ages": []}, "post": {"n": 0, "fresh": 0, "ages": []},
           "unmatched": 0}
    try:
        for s in surges[-limit:]:
            try:
                t = datetime.fromisoformat(str(s.get("detected_at"))).timestamp()
            except Exception:
                continue
            if t < lo_ep or t >= hi_ep:
                continue
            mk = s.get("market")
            row = conn.execute(
                "SELECT MAX(received_at) FROM bar_receipts WHERE market = ? AND received_at <= ?",
                (mk, int(t))).fetchone()
            side = "post" if (split_ep and t >= split_ep) else "pre"
            res[side]["n"] += 1
            if not row or not row[0]:
                res["unmatched"] += 1
                continue
            age = int(t) - int(row[0])
            res[side]["ages"].append(age)
            if age <= 120:
                res[side]["fresh"] += 1
    finally:
        conn.close()
    for side in ("pre", "post"):
        ages = sorted(res[side]["ages"])
        res[side]["age_p50_s"] = _q(ages, 0.5)
        res[side]["age_p90_s"] = _q(ages, 0.9)
        res[side]["fresh_pct"] = (round(100.0 * res[side]["fresh"] / res[side]["n"], 1)
                                  if res[side]["n"] else None)
        res[side].pop("ages", None)
    return res


def ab_test(path=None):
    d = _jload(Path(path) if path else WS / "research" / "evaluation_summaries"
               / "p105_ab_test_20261128.json", {}) or {}
    rounds = d.get("rounds") or []
    if not rounds:
        return {"error": "missing"}
    def agg(arm):
        vals = {"unique": [], "new_bars": [], "elapsed": [], "429": 0, "errors": 0}
        for r in rounds:
            a = (r.get("arms") or {}).get(arm) or {}
            if arm == "A":
                vals["unique"].append(a.get("unique"))
                vals["new_bars"].append(a.get("new_bar_markets"))
            else:
                vals["unique"].append(a.get("attempted"))
                vals["new_bars"].append(a.get("ok_with_new_bars"))
            vals["elapsed"].append(a.get("elapsed_s"))
            vals["429"] += int(a.get("http_429") or 0)
            vals["errors"] += int(a.get("errors") or 0)
        u = [v for v in vals["unique"] if isinstance(v, (int, float))]
        nb = [v for v in vals["new_bars"] if isinstance(v, (int, float))]
        el = [v for v in vals["elapsed"] if isinstance(v, (int, float))]
        return {"rounds": len(rounds), "unique_avg": round(sum(u) / len(u), 1) if u else None,
                "unique_min": min(u) if u else None, "unique_max": max(u) if u else None,
                "new_bars_avg": round(sum(nb) / len(nb), 1) if nb else None,
                "elapsed_avg": round(sum(el) / len(el), 1) if el else None,
                "http_429": vals["429"], "errors": vals["errors"]}
    sw = d.get("truth_sweep") or {}
    loss = d.get("loss_check_after_last_visit") or {}
    return {
        "at": d.get("at"), "rounds_n": len(rounds),
        "arm_A": agg("A"), "arm_B": agg("B"),
        "sweep": {k: sw.get(k) for k in ("markets", "fetch_failed", "truth_bars_in_window",
                                         "since_kst")},
        "sweep_A": sw.get("A") or {}, "sweep_B": sw.get("B") or {},
        "loss_A": loss.get("A") or {}, "loss_B": loss.get("B") or {},
        "duplicates_B": d.get("duplicates_B") or {},
    }


def build(lo_ep, hi_ep, state_dir=None, db_path=None, metrics_jsonl=None):
    st = Path(state_dir) if state_dir else UP_STATE
    ap = load_apply(st)
    split = ap.get("applied_epoch")
    top24 = top_volume_markets(st)
    return {
        "schema": "p105_coverage_metrics/1",
        "generated_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "apply": ap,
        "split_epoch": split,
        "top24": top24,
        "receipts": receipt_metrics(lo_ep, hi_ep, split, top24, db_path or (st / "upbit_1m.db")),
        "runs": run_metrics(metrics_jsonl or (st / "collect_metrics.jsonl"), split),
        "cursor": _jload(st / "collector_cursor.json", {}) or {},
        "surge_lead": surge_lead(lo_ep, hi_ep, split, db_path or (st / "upbit_1m.db")),
        "ab": ab_test(),
    }


if __name__ == "__main__":
    import argparse
    ap_ = argparse.ArgumentParser()
    ap_.add_argument("--hours", type=float, default=24.0)
    ap_.add_argument("--cutoff", default=None, help='"YYYY-MM-DD HH:MM" KST')
    ap_.add_argument("--out", default=None)
    a = ap_.parse_args()
    if a.cutoff:
        cut = datetime.strptime(a.cutoff, "%Y-%m-%d %H:%M").replace(tzinfo=KST)
    else:
        cut = datetime.now(KST)
    hi = cut.timestamp()
    lo = hi - a.hours * 3600
    t0 = time.time()
    d = build(lo, hi)
    d["elapsed_s"] = round(time.time() - t0, 1)
    s = json.dumps(d, ensure_ascii=False, indent=1)
    if a.out:
        Path(a.out).write_text(s, encoding="utf-8")
        print("wrote", a.out, d["elapsed_s"], "s")
    else:
        print(s)
