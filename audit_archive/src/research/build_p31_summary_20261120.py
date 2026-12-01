#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/build_p31_summary_20261120.py — 제31차 P0 검증 결과를 비식별 JSON 요약으로 묶는다.

공개 저장소에는 이 요약(수치·판정·근거 파일명)만 올린다. 원본 DB·절대경로·비밀은 넣지 않는다.
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

R = Path("<WORKSPACE>/research")
OUT = R / "evaluation_summaries" / "p31_summary_20261120.json"
KST = timezone(timedelta(hours=9))
V = {
    "monitor_schema": "verify_p31_monitor_schema_20261120.json",
    "kr_s16_split": "verify_p31_kr_s16_split_20261120.json",
    "rotation": "verify_p31_rotation_20261120.json",
    "kr_stage": "verify_p31_kr_stage_20261120.json",
    "wal": "verify_wal_backup_20261120.json",
    "supply_audit": "kr_s16_supply_audit_20261120.json",
    "gen28": "kr_gen28_promotion_gate_20261120.json",
    "stage23": "kr_stage_20261123_checklist.json",
}


def load(n):
    try:
        return json.loads((R / n).read_text(encoding="utf-8"))
    except Exception:
        return {}


def main():
    d = {k: load(v) for k, v in V.items()}
    wal = d["wal"]
    mon = d["monitor_schema"]
    s16 = d["kr_s16_split"]
    rot = d["rotation"]
    stg = d["kr_stage"]
    sup = d["supply_audit"].get("summary") or {}
    gen28 = d["gen28"]
    out = {
        "kind": "gpt_31st_p0_summary",
        "generated_at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "protocol_version": (mon.get("checks") and "budget-proto-v3-20261120"),
        "note": ("제31차 P0-1~P0-7 구현·검증의 비식별 요약. 원본 DB·절대경로·비밀 없음. "
                 "null=미측정, 0=실제 0."),
        "p0_1_p0_2_schema": dict(
            verify=dict(ok=mon.get("ok"), n=mon.get("n"), n_pass=mon.get("n_pass")),
            totals=mon.get("totals"),
            split=dict(
                forward="forward_signals_observed · forward_closed · forward_tracks (전진검증 장부)",
                research_shadow=("research_shadow_registered · research_shadow_signals_prospective · "
                                 "research_shadow_signals_historical_replay · shadow_labelled · "
                                 "shadow_tp · shadow_fp · shadow_censored · latency_exact_count"),
                candidates=("raw_lab_candidate_rows · hypotheses_tested · dev_pass · val_pass · "
                            "frozen_candidate_count · prospective_shadow_registered · rejected_count"),
                deprecated=["shadow_signals_measured", "shadow_signals_estimated", "candidate_count",
                            "frozen_count"],
            ),
            consistency=(mon.get("checks") and
                         next((c["detail"] for c in mon["checks"] if c["check"] == "sum_signals"), None)),
        ),
        "p0_3_s16_split": dict(
            verify=dict(ok=s16.get("ok"), n=s16.get("n"), n_pass=s16.get("n_pass")),
            numbers=s16.get("numbers"),
        ),
        "p0_4_supply_audit": dict(
            signals_audited=(sup.get("source") or {}).get("signals_audited"),
            verdicts=sup.get("verdicts"),
            availability_totals=sup.get("availability_totals"),
            supply_table=sup.get("supply_table"),
            same_day_without_proof=(sup.get("same_day_used_without_availability_proof") or {}).get("count"),
            day_2026_11_19=sup.get("day_2026_11_19"),
        ),
        "p0_5_wal_cutoff": dict(
            cases=list((wal.get("cases") or {}).keys()),
            ok=wal.get("ok"),
            reseed_failure=(wal.get("cases") or {}).get("reseed_failure"),
            cutoff_gate=(wal.get("cases") or {}).get("cutoff_gate"),
            live=(wal.get("cases") or {}).get("live_upbit", {}).get("watermark"),
        ),
        "p0_6_rotation": dict(
            verify=dict(ok=rot.get("ok"), n=rot.get("n"), n_pass=rot.get("n_pass")),
            live=rot.get("live"),
            late_arrival_sample=rot.get("late_arrival_sample"),
        ),
        "p0_7_kr_stage": dict(
            verify=dict(ok=stg.get("ok"), n=stg.get("n"), n_pass=stg.get("n_pass")),
            gen28=stg.get("gen28", {}).get("promotion"),
            stage_verify_reference=stg.get("stage_verify_reference"),
            checklist_2026_11_23=stg.get("checklist"),
        ),
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(out, ensure_ascii=False, indent=1)[:3000])
    print("saved", OUT.name)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
