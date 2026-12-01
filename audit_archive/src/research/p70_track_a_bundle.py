#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p70_track_a_bundle.py — 제70차 트랙A 백데이터(gpt_70th_track_a_20261123.json) 조립.

원자료(.p70_track_a/*.json, *.npz)에서 수치를 모아 한 파일로 만든다. 보고서 숫자는 이 파일에서만 인용한다.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p70_track_a_common as C   # noqa: E402

OUT = C.OUT70


def j(n):
    return C.jload(OUT / n) or {}


def main():
    audit = j("entry_causality_audit.json")
    perf = j("perf_before_after.json")
    live = j("live_entry_check.json")
    dedup = j("dedup_tests.json")
    ops = j("ops_precheck.json")
    tick = j("live_tick.json") if (OUT / "live_tick.json").exists() else {}
    last = {}
    tl = sorted(OUT.glob("live_tick_*.json"))
    if tl:
        last = C.jload(tl[-1]) or {}

    tables = {}
    for mk, d in (perf.get("markets") or {}).items():
        for hz, r in (d.get("by_horizon") or {}).items():
            v0, v1, v2 = r.get("v0", {}), r.get("v1", {}), r.get("v2", {})
            if not v2.get("n"):
                continue
            tables[f"{mk}/{hz}"] = {
                "cost_bps": d.get("cost_bps"),
                "before_n": v0.get("n"), "after_n": v2.get("n"),
                "dropped_by_causal_entry": r.get("dropped_by_causal_entry"),
                "before": {k: v0.get(k) for k in ("topk_net_pct", "topk_precision_pct", "topk_winrate_pct",
                                                  "topk_mdd_daily_pct", "base_hit5_pct")},
                "anchor_only": {k: v1.get(k) for k in ("topk_net_pct", "topk_precision_pct", "topk_winrate_pct",
                                                       "topk_mdd_daily_pct")},
                "after": {k: v2.get(k) for k in ("topk_net_pct", "topk_precision_pct", "topk_winrate_pct",
                                                 "topk_mdd_daily_pct", "base_hit5_pct")},
                "paired": r.get("paired_v1_v2"),
                "receipt_proven_subset": r.get("receipt_proven_subset"),
                "mean_entry_shift_s": v2.get("mean_entry_shift_s"),
            }
    keeps = {}
    for mk in C.MARKETS:
        mp = OUT / "mm" / f"{mk}_entries_meta.json"
        keeps[mk] = C.jload(mp) or {}

    back = {
        "meta": {"task": "제70차 트랙A — 진입가격 시간적 인과성·LIVE 중복 방지·운영 복구 사전 점검",
                 "generated_at": C.now_kst(), "market": "UP/KR/US",
                 "boundary": {"operational_change": 0, "scheduled_action_change": 0, "github_push": 0,
                              "auto_trade": 0, "original_delete": 0},
                 "paths": {"work": "research/.p70_track_a/", "code": "research/p70_track_a_*.py",
                           "report": str(C.REPORT), "backdata": str(C.BACKDATA),
                           "verify": str(C.VERIFY)}},
        "item2_entry_causality": {
            "audit": audit,
            "live_check": live,
            "table": tables,
            "entry_meta": keeps,
            "definition": {"replay": "entry_ts >= decision_ts (decision_ts = 봉마감 + 시장 지연)",
                           "live": "entry_ts >= actual_created_utc 이고 entry_ts >= 영수증 수신시각",
                           "causal_entry": "decision/created 이후 첫 가용 5분봉 시가(개장시각 >= 기준시각, ≤12봉)"},
        },
        "item3_dedup": {
            "pred_id_rule": "p70- + sha256('market|symbol|decision_bar_ts|model_version')[:24]",
            "tests": dedup,
            "ledger": {"path": str(C.LIVE70), "sha256": C.sha(C.LIVE70) if C.LIVE70.exists() else None},
            "live_tick_last": last,
        },
        "item4_7_ops": ops,
        "files": {},
    }
    for p in sorted(C.ROOT.glob("p70_track_a_*.py")):
        back["files"][str(p.relative_to("<WORKSPACE>"))] = C.sha(p)
    for p in (OUT / "entry_causality_audit.json", OUT / "perf_before_after.json",
              OUT / "live_entry_check.json", OUT / "dedup_tests.json", OUT / "ops_precheck.json",
              OUT / "p70_live_ledger.db"):
        if Path(p).exists():
            back["files"][str(Path(p).relative_to("<WORKSPACE>"))] = C.sha(p)
    C.jsave(C.BACKDATA, back)
    # 보고서용 요약 표
    print(f"wrote {C.BACKDATA}")
    print("| 셀 | n(전/후) | 순수익% 전→후 | 적중% 전→후 | 승률% 전→후 | 일MDD% 전→후 | 상호 Δr%p |")
    print("|---|---|---|---|---|---|---|")
    for k, v in tables.items():
        b, a, pr = v["before"], v["after"], v.get("paired") or {}
        print(f"| {k} | {v['before_n']}/{v['after_n']} | {b['topk_net_pct']}→{a['topk_net_pct']} | "
              f"{b['topk_precision_pct']}→{a['topk_precision_pct']} | {b['topk_winrate_pct']}→{a['topk_winrate_pct']} | "
              f"{b['topk_mdd_daily_pct']}→{a['topk_mdd_daily_pct']} | {pr.get('mean_delta_r_pct')} |")


if __name__ == "__main__":
    main()
