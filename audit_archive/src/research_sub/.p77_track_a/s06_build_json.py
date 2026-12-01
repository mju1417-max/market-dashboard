#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P77 트랙A — 통합 백데이터 JSON 생성(보고서와 1:1 대응)."""
import json, os, hashlib
from datetime import datetime, timezone, timedelta

ROOT = "<WORKSPACE>"
OUT = f"{ROOT}/research/.p77_track_a"
DST = f"{ROOT}/research/evaluation_summaries/gpt_77th_track_a_20261123.json"
VER = f"{ROOT}/research/test_results/verify_p77_track_a_20261123.json"
KST = timezone(timedelta(hours=9))


def sha(p):
    return hashlib.sha256(open(p, "rb").read()).hexdigest()


d1 = json.load(open(f"{OUT}/s01_denominator.json"))
d2 = json.load(open(f"{OUT}/s02_recall.json"))
d3 = json.load(open(f"{OUT}/s03_pwatch.json"))
d4 = json.load(open(f"{OUT}/s04_p70_live.json"))
v = json.load(open(VER))

out = {
    "meta": {
        "report": "research/reports/gpt_77th_track_a_20261123.md",
        "title": "제77차 트랙A — 급등 사건 분모 통일 · Recall@K 재검증 · p_watch 횡단면 감사 · P70 라이브 재활용 감사",
        "created_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "scope": ["3-A 급등 사건 분모 통일", "3-B Recall@K 재검증", "3-C p_watch 횡단면 특징 감사", "6항 P70 라이브 재활용 확인"],
        "boundary": {
            "operational_files_modified": 0,
            "trading": False, "orders": False, "reservations": 0,
            "db_access": "mode=ro + PRAGMA query_only=ON",
            "write_paths": [f"{OUT}/", DST, VER],
            "untouched": ["production_connected.py", "research_universe.py", "scheduled-actions/", "knowledge.db 운영 테이블",
                          "동결 전략(P1/P2·GEN2/GEN3/ZVOL·KR_S16/KR_VCP·US_GEN16/US_WAVE_RANK)", "예산"],
        },
        "source_sha256": {
            "gen3_ledger_snapshot": d3["ledger_snapshot"]["sha256"],
            "gen3_ledger_last_run_at": d3["ledger_snapshot"]["last_run_at"],
            "frozen_watch_p61": sha(f"{ROOT}/research/.p61_track_a/frozen_watch_p61.json"),
            "surges_UP_parquet": sha(f"{ROOT}/research/.p75_analysis/out/surges_UP.parquet"),
            "alerts_v16_csv": sha(f"{ROOT}/research/.p75_analysis/out/alerts_v16.csv"),
            "alerts_live3_csv": sha(f"{ROOT}/research/.p75_analysis/out/alerts_live3.csv"),
        },
        "scripts": {f: sha(f"{OUT}/{f}")[:16] for f in sorted(os.listdir(OUT)) if f.endswith(".py")},
    },
    "section_3A_denominator": d1,
    "section_3B_recall": d2,
    "section_3C_pwatch": d3,
    "section_6_p70_live": d4,
    "code_change_log": v["code_change_log"],
    "execution_log": v["execution_log"],
    "before_after": v["before_after"],
    "six_stage_verdicts": v["six_stage_verdicts"],
    "verification": v["verification"],
}
json.dump(out, open(DST, "w"), ensure_ascii=False, indent=1)
print("wrote", DST, round(os.path.getsize(DST) / 1024, 1), "KB")
print(json.dumps(out["six_stage_verdicts"], ensure_ascii=False, indent=1))
