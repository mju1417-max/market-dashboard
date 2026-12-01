#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p84_track_b/build_summary.py — 제84차 트랙B 백데이터(평가 요약 JSON) 생성."""
from __future__ import annotations

import json
import sqlite3
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
W = WS / "research" / ".p84_track_b"
KST = timezone(timedelta(hours=9))
OUT = WS / "research" / "evaluation_summaries" / "gpt_84th_track_b_20261124.json"


def load(p, d=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return d


def main():
    verify = load(WS / "research" / "test_results" / "verify_p84_track_b_20261124.json", {})
    con = sqlite3.connect("file:%s?mode=ro" % (W / "rec_live.db"), uri=True)
    cycles = [dict(zip(("at", "market", "strategy", "status", "detail", "n_source", "n_new",
                        "n_recorded", "n_gate_eligible"), r)) for r in con.execute(
        "SELECT at,market,strategy,status,detail,n_source,n_new,n_recorded,n_gate_eligible "
        "FROM cycle_market ORDER BY id")]
    cycle_status = Counter(c["status"] for c in cycles)
    recs = [dict(zip(("market", "strategy", "tier", "n"), r)) for r in con.execute(
        "SELECT market,strategy,tier,COUNT(*) FROM recommendation GROUP BY 1,2,3")]
    gate_fail = Counter()
    for (failing,) in con.execute("SELECT failing FROM gate_eval"):
        for k in (failing or "").split(","):
            if k:
                gate_fail[k] += 1
    gate_n = con.execute("SELECT COUNT(*) FROM gate_eval").fetchone()[0]
    gate_ok = con.execute("SELECT COUNT(*) FROM gate_eval WHERE eligible=1").fetchone()[0]
    out_row = con.execute("SELECT COUNT(*),ROUND(AVG(realized_pct),4),SUM(win) FROM outcome").fetchone()
    fills = [dict(zip(("basis", "n"), r)) for r in con.execute(
        "SELECT fill_basis,COUNT(*) FROM fill_link GROUP BY 1")]
    prov = [dict(zip(("data_provenance", "n"), r)) for r in con.execute(
        "SELECT data_provenance,COUNT(*) FROM recommendation GROUP BY 1")]
    prospect = [dict(zip(("rec_id", "market", "symbol", "tier", "lag_sec", "gate_failing"), r))
                for r in con.execute(
        "SELECT r.rec_id,r.market,r.symbol,r.tier,r.recommend_ts-r.signal_ts,"
        "(SELECT failing FROM gate_eval g WHERE g.rec_id=r.rec_id) "
        "FROM recommendation r WHERE data_provenance='prospective_shadow' ORDER BY recommend_ts")]
    cursor = [dict(zip(("market", "strategy", "last_epoch", "updated_at", "note"), r))
              for r in con.execute("SELECT market,strategy,last_epoch,updated_at,note FROM link_cursor")]
    con.close()

    names = load(W / "test_reporter_names.json", {})
    link = load(W / "rec_market_link_selftest.json", {})
    shadow = verify.get("sections", {}).get("up_shadow_404", {})
    kr = verify.get("sections", {}).get("kr_rerun", {})

    doc = {
        "kind": "gpt_84th_track_b_summary",
        "at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S%z"),
        "directive": "research/directives/gpt_84th_directive_20261124.md (3·5-1항)",
        "artifacts": {
            "report": "research/reports/gpt_84th_track_b_20261124.md",
            "verify": "research/test_results/verify_p84_track_b_20261124.json",
            "rec_db": "research/.p84_track_b/rec_live.db",
            "gate": "research/.p84_track_b/rec_send_gate.json",
            "approved_versions": "research/.p84_track_b/rec_approved_versions.json",
            "kr_rerun": "research/.p84_track_b/kr_rerun_test{,2}/",
            "up_shadow_copy": "research/.p84_track_b/up_shadow_test/",
        },
        "rec_pipeline": {
            "market_status_counts": dict(cycle_status),
            "cycles": cycles[-12:],
            "recommendations_by_tier": recs,
            "provenance": prov,
            "gate": {"evaluated": gate_n, "eligible": gate_ok, "failing_counts": dict(gate_fail),
                     "required_checks": 11},
            "outcomes": {"n": out_row[0], "mean_realized_pct": out_row[1], "wins": out_row[2]},
            "fill_link": fills,
            "prospective_examples": prospect[:5],
            "cursors": cursor,
            "send_mode": "off",
            "code": "research/rec_market_link.py (rec_pipeline.py Pipeline/record/enqueue 재사용)",
        },
        "symbol_names": {
            "module": "research/symbol_names.py",
            "format": "종목명 (종목코드)",
            "tests": {"reporter": {k: names.get(k) for k in ("passed", "total", "all_pass")},
                      "rec_market_link": {k: link.get(k) for k in ("passed", "total", "all_pass")}},
            "patched": verify.get("sections", {}).get("symbol_names", {}).get("patched_message_sites", []),
        },
        "up_shadow": {
            "legacy_404": shadow.get("legacy_notify_rows_404"),
            "isolated_tick": shadow.get("isolated_tick"),
            "settlement_split": shadow.get("settlement_split_in_isolated_copy"),
            "live_check_outcome": (shadow.get("live_check") or {}).get("stdout", "")[:260],
        },
        "kr_rerun": {
            "evidence": kr.get("evidence"),
            "completion": kr.get("isolated_completion"),
            "live_check": (kr.get("live_check") or {}).get("stdout", "")[:260],
        },
        "boundaries": ["실거래·자동주문·D70c·동결모델 변경 0", "운영 텔레그램 발송 0",
                       "예약 액션은 state/ 밖 쓰기 없음"],
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print("saved", OUT)
    print(json.dumps({"status": dict(cycle_status), "gate": doc["rec_pipeline"]["gate"],
                      "outcomes": doc["rec_pipeline"]["outcomes"]}, ensure_ascii=False)[:600])


if __name__ == "__main__":
    main()
