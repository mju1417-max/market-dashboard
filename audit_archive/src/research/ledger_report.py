#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/ledger_report.py — 통합 원장 리포터(읽기 전용, P1-2).

무엇을 하나
  ① 3개 추적 액션(+연구 액션·연구 스터디 원장)의 `knowledge.db`를 **읽기 전용(mode=ro)** 으로
     열어 한 표로 모은다. 실시간 증거는 **완전 분리 집계**한다:
        - `verified_live`        : 봉 마감 후 360초 안에 처음 관측되고 최신봉으로 입증된 실시간 신호
        - `delayed_observation`  : 실시간 관측이지만 지연·재구성 → 실시간 성과 집계에서 제외
        - `replay` / `censored`  : 과거 재생·검열 — 실시간 성과와 섞지 않는다
  ② 액션 state/의 `pending_ledger.jsonl`(미적재 큐)과 아카이브(`state/archive/pending_ledger_*.jsonl`),
     `ledger_health.json`을 함께 읽어 **큐 손실 여부**를 보고한다(2026-11-19 이후 상한 초과분은
     폐기하지 않고 아카이브한다).
  ③ 전진 장부(`forward_trades*.json` + archive)의 **인과 순서**를 전수 감사한다:
        bar_close_at ≤ first_received_at ≤ decision_at ≤ entry_bar_ts
  ④ 사건 분모를 구분해 적는다: OOS 고유 사건(예: 23/47) vs 전체 기간 사건(53/196),
     그리고 '확정(decision) 이후 시작한 사건'만 인정하는 엄격 사전포착(리드타임 ≥ 2분).

원칙
  * 어떤 DB에도 쓰지 않는다(mode=ro + PRAGMA query_only). 없는 원장은 'absent'로 적는다.
  * 계산 불가한 값은 null, 표시는 `[unmeasured]`.

사용
  python3 research/ledger_report.py
  python3 research/ledger_report.py --json out.json --md out.md
"""
from __future__ import annotations

import argparse
import glob
import json
import sqlite3
import sys
from collections import Counter, defaultdict
from pathlib import Path

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
sys.path.insert(0, str(RESEARCH))
import online_evaluator as OE  # noqa: E402  (시장별 IS/OOS 날짜 정의 재사용)

SOURCES = [
    ("🇰🇷 한국주식", WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/knowledge.db", "live"),
    ("🇺🇸 미국주식", WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/knowledge.db", "live"),
    ("📊 업비트 전진검증", WS / "scheduled-actions/📊-업비트-전진검증-채점/state/knowledge.db", "live"),
    ("🔬 자가발전 연구", WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db", "research"),
    ("research 원장", RESEARCH / "knowledge.db", "research"),
]
LIVE_LABELS = ("verified_live", "delayed_observation")
RESEARCH_LABELS = ("replay", "censored", "unverified")
TRADE_GLOBS = [
    str(WS / "scheduled-actions/*/state/forward_trades*.json"),
    str(WS / "scheduled-actions/*/state/archive/forward_trades*.json"),
]
QUEUE_GLOBS = [str(WS / "scheduled-actions/*/state/pending_ledger.jsonl")]
ARCHIVE_GLOBS = [str(WS / "scheduled-actions/*/state/archive/pending_ledger_*.jsonl")]
HEALTH_GLOB = str(WS / "scheduled-actions/*/state/ledger_health.json")


def ro(path):
    """읽기 전용 연결. 쓰기 시도는 SQLite가 거부한다(query_only)."""
    c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=10)
    c.execute("PRAGMA query_only=ON")
    c.execute("PRAGMA busy_timeout=5000")
    return c


def tables(c):
    return {r[0] for r in c.execute("select name from sqlite_master where type='table'")}


def day_kst(ts):
    import datetime
    return datetime.datetime.fromtimestamp(int(ts), datetime.timezone.utc).astimezone(
        datetime.timezone(datetime.timedelta(hours=9))).strftime("%Y-%m-%d")


def read_source(label, path, kind):
    rec = dict(label=label, path=str(path), kind=kind, exists=path.exists())
    if not path.exists():
        rec["status"] = "absent(파일 없음 — 이 트랙에서 실시간 원장이 아직 생성되지 않음)"
        rec["labels"] = {}
        return rec
    try:
        c = ro(path)
        t = tables(c)
        rec["tables"] = sorted(t)
        rec["status"] = "ok"
        if "signal_ledger" in t:
            cols = {r[1] for r in c.execute("pragma table_info(signal_ledger)")}
            rec["columns"] = sorted(cols)
            rec["labels"] = dict(c.execute(
                "select eval_label, count(*) from signal_ledger group by eval_label").fetchall())
            rec["by_source"] = dict(c.execute(
                "select source_dataset, count(*) from signal_ledger group by source_dataset").fetchall())
            rec["by_rule"] = [dict(market=r[0], rule_id=r[1], label=r[2], n=r[3],
                                   first_bar=r[4], last_bar=r[5])
                              for r in c.execute(
                    "select market, rule_id, eval_label, count(*), min(bar_ts), max(bar_ts)"
                    " from signal_ledger group by market, rule_id, eval_label"
                    " order by market, rule_id, eval_label")]
            # 구 스키마(연구 액션)에는 first_recv_lag_sec/first_received_exact 열이 없다 → NULL
            lag = "avg(first_recv_lag_sec)" if "first_recv_lag_sec" in cols else "NULL"
            lagmax = "max(first_recv_lag_sec)" if "first_recv_lag_sec" in cols else "NULL"
            exact = ("sum(coalesce(first_received_exact,0))"
                     if "first_received_exact" in cols else "NULL")
            note = "eval_note" if "eval_note" in cols else "NULL"
            live = [dict(market=r[0], rule_id=r[1], n=r[2], first_bar=r[3], last_bar=r[4],
                         lag_median=r[5], lag_max=r[6], exact=r[7])
                    for r in c.execute(
                        "select market, rule_id, count(*), min(bar_ts), max(bar_ts),"
                        " %s, %s, %s"
                        " from signal_ledger where eval_label='verified_live'"
                        " group by market, rule_id" % (lag, lagmax, exact))]
            rec["verified_live"] = live
            rec["delayed_examples"] = [dict(market=r[0], symbol=r[1], bar_ts=r[2], note=r[3])
                                       for r in c.execute(
                                           "select market, symbol, bar_ts, %s from signal_ledger"
                                           " where eval_label='delayed_observation'"
                                           " order by bar_ts desc limit 8" % note)]
            rec["replay_n"] = int(sum(v for k, v in rec["labels"].items()
                                      if k in RESEARCH_LABELS))
        if "event_capture" in t:
            rec["event_capture"] = [dict(market=r[0], rule_id=r[1], n=r[2], captured=r[3])
                                    for r in c.execute(
                    "select market, rule_id, count(*), sum(captured) from event_capture"
                    " group by market, rule_id order by market, rule_id")]
        c.close()
    except sqlite3.Error as exc:
        rec["status"] = "error:%s" % exc
    return rec


def audit_trades():
    """전진 장부 전수 인과 감사 — 위반 0건을 확인하거나 위반을 그대로 보고한다."""
    out = dict(files=0, trades=0, with_decision=0, with_first_recv=0,
               entry_before_decision=0, entry_before_first_recv=0,
               first_recv_before_bar_close=0, examples=[], per_file=[])
    for pat in TRADE_GLOBS:
        for p in sorted(glob.glob(pat)):
            try:
                d = json.load(open(p))
            except Exception:
                continue
            out["files"] += 1
            rec = dict(path=p.replace(str(WS) + "/", ""), trades=0, bad=0)
            for bucket in ("pending", "open", "closed"):
                for tr in d.get(bucket) or []:
                    out["trades"] += 1
                    rec["trades"] += 1
                    dec = tr.get("decision_epoch") or tr.get("signal_confirmed_epoch")
                    fr = tr.get("first_received_epoch")
                    bc = tr.get("bar_close_epoch")
                    if bc is None and tr.get("signal_bar_epoch") is not None:
                        bc = int(tr["signal_bar_epoch"]) + 60
                    ent = tr.get("entry_ts_epoch")
                    if dec is not None:
                        out["with_decision"] += 1
                    if fr is not None:
                        out["with_first_recv"] += 1
                    bad = []
                    if ent is not None and dec is not None and int(ent) < int(dec):
                        out["entry_before_decision"] += 1
                        bad.append("entry<decision")
                    if ent is not None and fr is not None and int(ent) < int(fr):
                        out["entry_before_first_recv"] += 1
                        bad.append("entry<first_recv")
                    if fr is not None and bc is not None and int(fr) < int(bc):
                        out["first_recv_before_bar_close"] += 1
                        bad.append("first_recv<bar_close")
                    if bad:
                        rec["bad"] += 1
                        if len(out["examples"]) < 10:
                            out["examples"].append(dict(id=tr.get("id"), track=tr.get("track"),
                                                        bad=bad, entry_ts=tr.get("entry_ts"),
                                                        decision_at=tr.get("decision_at")
                                                        or tr.get("signal_confirmed_at"),
                                                        first_received_at=tr.get("first_received_at")))
            out["per_file"].append(rec)
    return out


def audit_queue():
    out = []
    for p in sorted(x for pat in QUEUE_GLOBS for x in glob.glob(pat)):
        try:
            lines = [ln for ln in Path(p).read_text(encoding="utf-8").splitlines() if ln.strip()]
        except OSError:
            lines = []
        bars = []
        for ln in lines:
            try:
                bars.append(int(json.loads(ln).get("bar_ts")))
            except Exception:
                pass
        out.append(dict(path=p.replace(str(WS) + "/", ""), queued=len(lines),
                        oldest_bar=day_kst(min(bars)) if bars else None,
                        newest_bar=day_kst(max(bars)) if bars else None))
    for p in sorted(x for pat in ARCHIVE_GLOBS for x in glob.glob(pat)):
        try:
            n = sum(1 for ln in Path(p).read_text(encoding="utf-8").splitlines() if ln.strip())
        except OSError:
            n = 0
        out.append(dict(path=p.replace(str(WS) + "/", ""), archived=n))
    health = []
    for p in sorted(x for pat in [HEALTH_GLOB] for x in glob.glob(pat)):
        try:
            d = json.load(open(p))
        except Exception:
            continue
        for track, h in (d.get("tracks") or {}).items():
            health.append(dict(file=p.replace(str(WS) + "/", ""), track=track,
                               ok_total=h.get("ok_total"), fail_total=h.get("fail_total"),
                               consecutive_fail=h.get("consecutive_fail"),
                               queued=h.get("queued"), queue_archived=h.get("queue_archived"),
                               queue_dropped=h.get("queue_dropped"),
                               warn=h.get("warn"), last_error=h.get("last_error"),
                               labels=h.get("labels")))
    return dict(queue=out, health=health)


def event_denominators():
    """사건 분모 구분: OOS 고유 사건 vs 전체 기간, 그리고 엄격(확정 후 시작) 사전포착."""
    p = RESEARCH / "knowledge.db"
    if not p.exists():
        return dict(status="absent")
    c = ro(p)
    rows = []
    try:
        for mkt, rid, ev_ts, cap, lead in c.execute(
                "select market, rule_id, event_ts, captured, lead_min from event_capture"):
            rows.append((mkt, rid, int(ev_ts), int(cap), lead))
    except sqlite3.Error as exc:
        c.close()
        return dict(status="error:%s" % exc)
    c.close()
    out = []
    for mkt in ("UP", "KR", "US"):
        oos = set(OE.CFG[mkt]["OOS"])
        for rid in ("ACCEL", "ZVOL2.5"):
            sub = [r for r in rows if r[0] == mkt and r[1] == rid]
            if not sub:
                continue
            o = [r for r in sub if day_kst(r[2]) in oos]
            out.append(dict(market=mkt, rule_id=rid,
                            all_n=len(sub), all_captured=sum(r[3] for r in sub),
                            all_captured_pct=round(100.0 * sum(r[3] for r in sub) / len(sub), 1),
                            oos_n=len(o), oos_captured=sum(r[3] for r in o),
                            oos_captured_pct=round(100.0 * sum(r[3] for r in o) / len(o), 1) if o else None,
                            strict_all=sum(1 for r in sub if r[3] and (r[4] or 0) >= 2),
                            strict_oos=sum(1 for r in o if r[3] and (r[4] or 0) >= 2),
                            lead0_captured=sum(1 for r in sub if r[3] and (r[4] or 0) == 0)))
    return dict(status="ok", note=(
        "decision_at = 신호봉 마감(bar_ts+60). 사건이 그 이전(같은 분)에 시작했으면 사후 추격이므로"
        " 엄격 사전포착(strict)에서 제외했다. lead_min = (event_ts - signal_bar_ts)//60 이므로"
        " strict = captured & lead_min>=2."), rows=out)


def build():
    sources = [read_source(*s) for s in SOURCES]
    doc = dict(
        generated_at=__import__("time").strftime("%Y-%m-%d %H:%M:%S"),
        separation_rule={
            "verified_live": "first_received_exact=1 & 봉 마감 후 수신지연 ≤360s & confirmed_at 존재",
            "delayed_observation": "실시간 관측이나 지연·재구성 — 실시간 성과 집계 제외",
            "replay/censored": "과거 재생·검열 — 실시간 성과와 절대 합산하지 않음"},
        sources=sources,
        live_trade_audit=audit_trades(),
        queue=audit_queue(),
        event_denominators=event_denominators())
    return doc


def to_md(doc):
    L = ["# 통합 원장 리포트 (읽기 전용)", "",
         "생성: %s" % doc["generated_at"], ""]
    L.append("## ① 실시간 / 지연 / 재생 분리")
    L.append("")
    L.append("| 원장 | 상태 | verified_live | delayed_observation | replay·censored | 비고 |")
    L.append("|---|---|---:|---:|---:|---|")
    for s in doc["sources"]:
        lb = s.get("labels") or {}
        live = lb.get("verified_live")
        dly = lb.get("delayed_observation")
        rep = s.get("replay_n")
        note = "" if s.get("status") == "ok" else s.get("status")
        L.append("| %s | %s | %s | %s | %s | %s |" % (
            s["label"], s.get("status"), live if live is not None else "—",
            dly if dly is not None else "—", rep if rep is not None else "—", note))
    L.append("")
    for s in doc["sources"]:
        if s.get("verified_live"):
            L.append("**%s verified_live (실시간만)**" % s["label"])
            L.append("")
            L.append("| 시장 | 규칙 | 건수 | 첫 봉 | 마지막 봉 | 평균 수신지연(초) | 최대(초) | exact=True |")
            L.append("|---|---|---:|---|---|---:|---:|---:|")
            for r in s["verified_live"]:
                L.append("| %s | %s | %d | %s | %s | %s | %s | %s |" % (
                    r["market"], r["rule_id"], r["n"], day_kst(r["first_bar"]),
                    day_kst(r["last_bar"]),
                    "—" if r["lag_median"] is None else "%.0f" % r["lag_median"],
                    r["lag_max"], r["exact"]))
            L.append("")
    a = doc["live_trade_audit"]
    L += ["## ② 전진 장부 인과 감사 (bar_close ≤ first_received ≤ decision ≤ entry)", "",
          "| 항목 | 값 |", "|---|---:|",
          "| 장부 파일 | %d |" % a["files"], "| 거래(전체) | %d |" % a["trades"],
          "| decision_at 기록 있음 | %d |" % a["with_decision"],
          "| first_received_at 기록 있음 | %d |" % a["with_first_recv"],
          "| **entry < decision** | **%d** |" % a["entry_before_decision"],
          "| entry < first_received | %d |" % a["entry_before_first_recv"],
          "| first_received < bar_close | %d |" % a["first_recv_before_bar_close"], ""]
    if a["examples"]:
        L.append("위반 예: `%s`" % json.dumps(a["examples"], ensure_ascii=False))
        L.append("")
    q = doc["queue"]
    L += ["## ③ 미적재 큐 / 아카이브", ""]
    if not q["queue"] and not q["health"]:
        L.append("- 큐·health 파일 없음(미적재 0건으로 판단)")
    for r in q["queue"]:
        L.append("- `%s`: %d건 (가장 오래된 봉 %s / 최신 %s)" % (
            r["path"], r["queued"], r["oldest_bar"], r["newest_bar"]))
    for r in q["queue"]:
        pass
    for h in q["health"]:
        L.append("- `%s` %s: ok=%s fail=%s 연속=%s 큐=%s 아카이브=%s 폐기=%s warn=%s" % (
            h["file"], h["track"], h["ok_total"], h["fail_total"], h["consecutive_fail"],
            h["queued"], h["queue_archived"], h["queue_dropped"], h["warn"]))
    L.append("")
    ed = doc["event_denominators"]
    L += ["## ④ 사건 분모 구분 (재생 기반)", ""]
    if ed.get("status") == "ok":
        L.append("| 시장 | 규칙 | 전체 사건 | 포착(전체) | OOS 고유 사건 | 포착(OOS) | 엄격 포착(OOS) | 같은 분(lead=0) |")
        L.append("|---|---|---:|---:|---:|---:|---:|---:|")
        for r in ed["rows"]:
            L.append("| %s | %s | %d | %d (%.1f%%) | %d | %d (%.1f%%) | %d | %d |" % (
                r["market"], r["rule_id"], r["all_n"], r["all_captured"], r["all_captured_pct"],
                r["oos_n"], r["oos_captured"], r["oos_captured_pct"] or 0,
                r["strict_oos"], r["lead0_captured"]))
        L.append("")
        L.append(ed["note"])
    else:
        L.append("- %s" % ed.get("status"))
    return "\n".join(L) + "\n"


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default=str(RESEARCH / "ledger_report_20261119.json"))
    ap.add_argument("--md", default=str(RESEARCH / "ledger_report_20261119.md"))
    a = ap.parse_args(argv)
    doc = build()
    Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    md = to_md(doc)
    Path(a.md).write_text(md, encoding="utf-8")
    print(md)
    print("saved", a.json, a.md)
    return 0


if __name__ == "__main__":
    sys.exit(main())
