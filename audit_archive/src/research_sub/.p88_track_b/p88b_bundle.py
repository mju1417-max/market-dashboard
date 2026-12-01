#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""88차 트랙B 백데이터 JSON 조립 — research/evaluation_summaries/gpt_88th_track_b_20261126.json"""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone

WS = "<WORKSPACE>"
P = os.path.join(WS, "research", ".p88_track_b")
OUT = os.path.join(WS, "research", "evaluation_summaries", "gpt_88th_track_b_20261126.json")
KST = timezone(timedelta(hours=9))


def load(name):
    return json.load(open(os.path.join(P, name)))


def main():
    audit = load("audit.json")
    ana = load("analysis.json")
    dec = load("decomposition.json")
    lgbm = load("lgbm.json")
    feats = load("regime_feats.json")
    extras = load("extras.json")

    dec_slim = {k: v for k, v in dec.items() if k != "selection_effect"}
    sel = dec["selection_effect"]
    dec_slim["selection_effect"] = {k: v for k, v in sel.items() if k != "rows"}
    dec_slim["selection_effect_sample"] = sel["rows"][:5]

    out = {
        "document": "제88차 트랙B — UP 인과성 감사 및 전 전략·OOS 비교",
        "generated_at": datetime.now(KST).isoformat(timespec="seconds"),
        "directive": "research/directives/gpt_88th_directive_20261126.md §2·§3",
        "read_only": True,
        "report": "research/reports/gpt_88th_track_b_20261126.md",
        "cost_model": ana["cost_model"],
        "item2_audit": {
            "commit_check": audit["commit_check"],
            "windows": audit["windows"],
            "separation": audit["separation"],
            "migration": audit["migration"],
            "causality_summary": {
                "n": len(audit["trades"]),
                "c2_decision_ge_receipt": sum(1 for t in audit["trades"] if t["c2_decision_ge_receipt"]),
                "c3_entry_gt_decision": sum(1 for t in audit["trades"] if t["c3_entry_gt_decision"]),
                "c4_exit_le_timeout": sum(1 for t in audit["trades"] if t["c4_exit_le_timeout"]),
                "c5_hold_consistent": sum(1 for t in audit["trades"] if t["c5_hold_eq_exit_minus_entry"]),
                "entry_px_eq_bar_open": sum(1 for t in audit["trades"] if t["entry_px_eq_bar_open"]),
                "exit_px_eq_bar_close": sum(1 for t in audit["trades"] if t["exit_px_eq_bar_close"]),
                "c1_receipt_available": sum(1 for t in audit["trades"] if t["c1_bar_close_le_first_receipt"] is not None),
                "c1_receipt_missing": sum(1 for t in audit["trades"] if t["c1_bar_close_le_first_receipt"] is None),
                "first_received_exact_false": sum(1 for t in audit["trades"] if t["first_received_exact"] is False),
                "pnl_recompute_max_abs_diff": max(abs(t["pnl_recompute_diff"] or 0) for t in audit["trades"]),
            },
            "trades": audit["trades"],
        },
        "item3": {
            "regime": ana["regime"],
            "regime_feature_days": len(feats),
            "gen3_horizons": ana["gen3_horizons"],
            "gen3_mfe_mae": ana["gen3_mfe_mae"],
            "strategies": ana["strategies"],
            "gen3_by_regime_today": ana["gen3_by_regime_today"],
            "gen3_by_day": ana["gen3_by_day"],
            "gen3_by_recv_lag": ana["gen3_by_recv_lag"],
            "gen3_by_ledger_label": ana["gen3_by_ledger_label"],
            "decomposition": dec_slim,
            "lightgbm": lgbm,
            "extras": extras,
        },
    }
    json.dump(out, open(OUT, "w"), ensure_ascii=False, indent=1)
    print(OUT, os.path.getsize(OUT))


if __name__ == "__main__":
    main()
