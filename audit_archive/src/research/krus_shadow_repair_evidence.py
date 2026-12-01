#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/krus_shadow_repair_evidence.py — 2026-11-29 수리 증거를 읽기 전용으로 모아 JSON 으로 낸다."""
import datetime as dt
import json
import sqlite3
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
KST = dt.timezone(dt.timedelta(hours=9))
LEDGER = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
KR_DB = WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
US_DB = WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
UP_DB = WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
OUT = WS / "research/evaluation_summaries/krus_shadow_stall_repair_20261129.json"


def iso(t):
    try:
        return dt.datetime.fromtimestamp(int(t), KST).strftime("%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError):
        return None


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=30)
    c.execute("pragma query_only=1")
    return c


def main():
    out = dict(generated_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               ledger=str(LEDGER.relative_to(WS)), markets={})
    c = ro(LEDGER)
    try:
        for m in ("KR", "US", "UP"):
            ps = {k: v for k, v in c.execute("select key, value from prod_state where market=?", (m,))}
            runs = [dict(stage=r[0], status=r[1], sec=r[2], at=r[3],
                         detail=json.loads(r[4] or "{}"))
                    for r in c.execute("select stage,status,sec,at,detail_json from prod_runs "
                                       "where market=? order by at desc limit 8", (m,))]
            try:
                ck = c.execute("select last_bar_ts, n_signal, updated_at from ingest_checkpoint "
                               "where dataset='auto_researcher/panel' and market=? and rule_id='panel'",
                               (m,)).fetchone()
            except sqlite3.Error:
                ck = None
            n_panel = c.execute("select count(*) from research_panel where market=?", (m,)).fetchone()[0]
            pmax = c.execute("select max(bar_ts) from research_panel where market=?", (m,)).fetchone()[0]
            days = [dict(day=r[0], rows=r[1]) for r in
                    c.execute("select day, count(*) from research_panel where market=? "
                              "group by day order by day desc limit 6", (m,))]
            sig = c.execute("select count(*), sum(capture_class='prospective_early_capture'), "
                            "sum(capture_class='late_observation'), sum(lab=1), sum(lab=0) "
                            "from prod_signals where market=?", (m,)).fetchone()
            shadows = [dict(prod_id=r[0], status=r[1], last_scanned_ts=r[2], last_scan=iso(r[2]),
                            registered_at=r[3], stale_max_sec=r[4]) for r in
                       c.execute("select prod_id,status,last_scanned_ts,registered_at,stale_max_sec "
                                 "from prod_shadow where market=?", (m,))]
            scans = c.execute("select count(*), max(at) from prod_runs where market=? and stage='shadow_scan'",
                              (m,)).fetchone()
            out["markets"][m] = dict(
                next_stage=ps.get("next_stage"),
                rotate_partial_streak=ps.get("rotate_partial_streak"),
                last_scan_at=ps.get("last_scan_at"), last_scan_added=ps.get("last_scan_added"),
                last_scan_gap_skipped=ps.get("last_scan_gap_skipped"),
                cutoff_gate=ps.get("cutoff_gate"),
                panel=dict(rows=n_panel, max_bar_ts=iso(pmax), ckpt_last_bar_ts=iso(ck[0]) if ck else None,
                           ckpt_n_signal=ck[1] if ck else None, ckpt_updated_at=ck[2] if ck else None,
                           recent_days=days),
                prod_signals=dict(rows=sig[0], prospective=sig[1], late_observation=sig[2],
                                  lab1=sig[3], lab0=sig[4]),
                shadows=shadows,
                shadow_scan_runs=dict(count=scans[0], last_at=scans[1]),
                recent_runs=runs)
        # 시장 원천 워터마크
        src = {}
        for name, p in (("KR", KR_DB), ("US", US_DB)):
            mc = ro(p)
            try:
                src[name] = iso(mc.execute("select max(ts_utc) from candles_1m").fetchone()[0])
            finally:
                mc.close()
        out["source_max_ts_kst"] = src
    finally:
        c.close()
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(dict(written=str(OUT.relative_to(WS)), size=OUT.stat().st_size), ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
