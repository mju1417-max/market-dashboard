#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/build_p67_track_a_bundle.py — 제67차 트랙A 백데이터 통합.

research/.p67_track_a/{gen3,sqlite,ops}_results.json + live_samples.jsonl + 회귀검증을
research/evaluation_summaries/gpt_67th_track_a_20261123.json 하나로 묶는다(원문 보존, 요약 중복 없음).
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
WORK = RESEARCH / ".p67_track_a"
KST = timezone(timedelta(hours=9))
OUT = RESEARCH / "evaluation_summaries" / "gpt_67th_track_a_20261123.json"


def load(p: Path):
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else None


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> int:
    gen3 = load(WORK / "gen3_results.json") or {}
    sql = load(WORK / "sqlite_results.json") or {}
    ops = load(WORK / "ops_results.json") or {}
    ver = load(RESEARCH / "test_results" / "verify_p67_track_a_20261123.json") or {}
    samples = []
    sp = WORK / "live_samples.jsonl"
    if sp.exists():
        samples = [json.loads(l) for l in sp.read_text(encoding="utf-8").splitlines() if l.strip()]
    doc = {
        "schema": "p67_track_a_bundle/1",
        "built_at": datetime.now(KST).isoformat(timespec="seconds"),
        "task": "제67차 트랙A — GEN3 장애주입·SQLite 안전성·3시장 운영",
        "boundaries": {
            "운영_무변경": ["UP/KR/US 수집기", "동결전략 WATCH_P61_FROZEN", "D70c", "예산",
                          "모의투자·실거래 코드", "운영 원장 DB"],
            "변경된_것_04시이후": ["research/p55_prospective_shadow_runner.py (04:02:59)",
                                "scheduled-actions/🔬-p1-p2-독립-shadow-전진/check.sh (04:18:53)"],
            "이번_작업_쓰기범위": ["research/.p67_track_a/", "research/p67_track_a_*.py",
                               "research/verify_p67_track_a_20261123.py",
                               "research/build_p67_track_a_bundle.py",
                               "research/notify_p67_track_a_20261123.py",
                               "research/reports/gpt_67th_track_a_20261123.md",
                               "research/evaluation_summaries/gpt_67th_track_a_20261123.json",
                               "research/test_results/verify_p67_track_a_20261123.json"],
        },
        "gen3": {
            "patch": gen3.get("patch"),
            "rollback_sim": gen3.get("rollback_sim"),
            "fi1_cold": gen3.get("fi1_cold"),
            "fi2_wal": gen3.get("fi2_wal"),
            "fi3_replica_swap": gen3.get("fi3_replica_swap"),
            "fi4_midnight": gen3.get("fi4_midnight"),
            "fi5_resume": gen3.get("fi5_resume"),
            "separation": gen3.get("separation"),
            "equivalence": gen3.get("equivalence"),
            "live_attribution": gen3.get("live_attribution"),
        },
        "sqlite": {
            "immutable_audit": sql.get("immutable_audit"),
            "alternatives": sql.get("alternatives"),
            "timing_budget": sql.get("timing_budget"),
            "change_inventory": sql.get("change_inventory"),
        },
        "ops": {
            "p1_prod_stall": ops.get("p1_prod_stall"),
            "p2_gap": ops.get("p2_gap"),
            "p3_replica_budget": ops.get("p3_replica_budget"),
            "p4_fetchlog": ops.get("p4_fetchlog"),
            "p5_direct_read": ops.get("p5_direct_read"),
            "p6_shadow_signals": ops.get("p6_shadow_signals"),
            "healthcheck_54": ops.get("healthcheck_54"),
            "monitoring_overlap": ops.get("monitoring_overlap"),
        },
        "live_samples": samples,
        "verification": {"counts": ver.get("counts"), "all_pass": ver.get("all_pass"),
                         "items": [{"id": r["id"], "name": r["name"], "status": r["status"]}
                                   for r in (ver.get("items") or [])]},
    }
    artifacts = []
    for p in (RESEARCH / "p67_track_a_gen3.py", RESEARCH / "p67_track_a_sqlite.py",
              RESEARCH / "p67_track_a_ops.py", RESEARCH / "p67_track_a_sample.py",
              RESEARCH / "verify_p67_track_a_20261123.py",
              RESEARCH / "build_p67_track_a_bundle.py",
              RESEARCH / "notify_p67_track_a_20261123.py",
              RESEARCH / "reports" / "gpt_67th_track_a_20261123.md",
              RESEARCH / "evaluation_summaries" / "gpt_67th_track_a_20261123.json",
              RESEARCH / "test_results" / "verify_p67_track_a_20261123.json",
              RESEARCH / ".p66_track_a" / "gen3_day_seed_v1.patch",
              RESEARCH / ".p66_track_a" / "gen3_day_seed_v1_patched_forward_tracker.py"):
        if p.exists():
            artifacts.append({"path": str(p.relative_to(WS)), "bytes": p.stat().st_size,
                              "sha256_16": sha256(p)[:16]})
    doc["artifacts"] = artifacts
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print("wrote", OUT.relative_to(WS), OUT.stat().st_size, "bytes")
    print(json.dumps({"artifacts": artifacts[-6:]}, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
