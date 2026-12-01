#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/build_p69_track_a_bundle.py — 제69차 트랙A 백데이터(.json) 묶음 생성.

원자료 4개( sqlite/gen3/up/hc )와 회귀검증 결과를 하나의 백데이터로 묶고, 보고서 핵심 수치를
`headline` 으로 함께 남긴다(보고서 md 와 짝). 원자료는 그대로 두고 요약·참조만 만든다.
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
W = R / ".p69_track_a"
KST = timezone(timedelta(hours=9))
OUT = R / "evaluation_summaries" / "gpt_69th_track_a_20261123.json"


def load(p):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return {}


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> int:
    sql = load(W / "sqlite_results.json")
    g3 = load(W / "gen3" / "gen3_results.json")
    up = load(W / "up" / "up_results.json")
    hc = load(W / "hc" / "healthcheck_results.json")
    vf = load(R / "test_results" / "verify_p69_track_a_20261123.json")

    b = sql.get("build", {})
    rp = sql.get("repro", {})
    cv = sql.get("coverage", {})
    ab = sql.get("abort", {})
    ct = sql.get("contention", {})
    lk = sql.get("lock", {})
    sk = sql.get("sigkill", {})
    inv = sql.get("invariance", {})
    rb = sql.get("rollback", {})
    fc = sql.get("fail_closed", {})
    fi = sql.get("fault", {})
    pc = g3.get("precheck", {})
    pu = up.get("prepare", {})
    bn = hc.get("bench", {})
    ind = hc.get("independent", {})
    al = hc.get("alerts", {})
    lt = hc.get("light", {})

    headline = dict(
        sqlite=dict(
            repro_return_value_ignored=rp.get("return_value_ignored"),
            repro_return_1_aborts=rp.get("return_1_aborts"),
            repro_exception_aborts=rp.get("exception_aborts"),
            python=rp.get("python"), sqlite_lib=rp.get("sqlite_lib"),
            orig_sha256=b.get("orig_sha256"), patch_sha256=b.get("patch_sha256"),
            patch_bytes=b.get("patch_bytes"), hunks=b.get("hunks"),
            fixed_sha256=b.get("fixed_sha256"),
            budget_abort=[(c.get("case"), c.get("elapsed_s"), c.get("exception")) for c in (ab.get("cases") or [])],
            generous_no_writer_s=(ab.get("generous") or {}).get("sec"),
            contention_continuous=(ct.get("continuous_writer") or {}).get("elapsed"),
            contention_gentle=(ct.get("gentle_writer") or {}).get("elapsed"),
            lock_read_ro=lk.get("read_ro"), lock_ladder_elapsed_s=(lk.get("ladder") or {}).get("elapsed_s"),
            lock_after_release=lk.get("after_release"),
            sigkill_kills=[(k.get("delay_s"), k.get("rc"), k.get("residue"), k.get("dst_exists"))
                           for k in (sk.get("kills") or [])],
            sigkill_recovery=sk.get("recovery"),
            coverage_orig_ratio=(cv.get("orig") or {}).get("ratio"),
            coverage_replica_ratio=(cv.get("replica") or {}).get("ratio"),
            coverage_query_cost_s=cv.get("query_cost_s"),
            stale_symbols_orig=(cv.get("orig") or {}).get("stale_symbols"),
            synthetic_one_missing_detected=(cv.get("synthetic_one_missing") or {}).get("detected"),
            synthetic_20_behind_symbols=(cv.get("synthetic_20_behind") or {}).get("stale_symbols"),
            regression=dict(orig=inv.get("regression", {}).get("orig_pass"),
                            fixed=inv.get("regression", {}).get("fixed_pass"),
                            identical=inv.get("regression", {}).get("test_identity"),
                            orig_sec=inv.get("regression", {}).get("orig_sec"),
                            fixed_sec=inv.get("regression", {}).get("fixed_sec")),
            tick_identical=(inv.get("tick") or {}).get("identical"),
            apply_check=rb.get("workspace_apply_check_rc"),
            rollback_git=rb.get("rollback_git_restores_orig"),
            rollback_cp=rb.get("rollback_cp_restores_orig"),
            orig_unchanged=rb.get("orig_unchanged"),
            fault={k: (fi.get(k, {}) or {}).get("blocking_reason") if isinstance(fi.get(k), dict) else None
                   for k in ("baseline_slice", "stale_90min", "replica_receipts_frozen")},
            fault_partial_ratio=(((fi.get("partial_receipts") or {}).get("tick") or {}).get("db_read") or {})
            .get("coverage", {}).get("ratio"),
            fail_closed={k: (v.get("blocking_reason") or v.get("opened")) for k, v in fc.items()},
        ),
        gen3=dict(orig_sha256=(pc.get("before") or {}).get("orig"),
                  patch_sha256=(pc.get("before") or {}).get("patch"),
                  patch_bytes=(pc.get("before") or {}).get("patch_bytes"),
                  applied_sha256=pc.get("applied_sha256"),
                  applied_matches_patched_ref=pc.get("applied_matches_patched_ref"),
                  apply_check_rc=pc.get("apply_check_rc"),
                  workspace_apply_check_rc=pc.get("workspace_apply_check_rc"),
                  rollback_git=pc.get("rollback_git_ok"), rollback_backup=pc.get("rollback_backup_ok"),
                  orig_unchanged=pc.get("orig_unchanged"),
                  classify=(g3.get("classify_test") or {}).get("classify_cases"),
                  scan_protocol=pc.get("scan_protocol"),
                  live=(g3.get("live_state") or {})),
        up=dict(has_prod_markets_row=pu.get("has_prod_markets_row"),
                effective_default=pu.get("effective_default"),
                knowledge_db=pu.get("knowledge_db"),
                sandbox=dict(apply_ok=(pu.get("sandbox_test") or {}).get("apply_ok"),
                             rollback_ok=(pu.get("sandbox_test") or {}).get("rollback_ok")),
                baseline=(pu.get("tracker") or {}).get("baseline"),
                plan_path=pu.get("plan_path"), expected_effect=pu.get("expected_effect")),
        healthcheck=dict(light=dict(verdict=lt.get("verdict"), elapsed_s=lt.get("elapsed_s"),
                                    counts=lt.get("counts"), items=len(lt.get("items") or [])),
                         bench_normal=(bn.get("normal") or {}).get("light"),
                         bench_precise=(bn.get("normal") or {}).get("precise"),
                         bench_load_light=(bn.get("under_load") or {}).get("light"),
                         bench_load_precise=(bn.get("under_load") or {}).get("precise"),
                         max_readonly_query_s=bn.get("max_readonly_query_s"),
                         impact=(hc.get("impact_logs") or {}).get("by_action"),
                         independent=dict(fetched=ind.get("fetched"), age_min=ind.get("age_min"),
                                          verdict=ind.get("verdict"), simulated=ind.get("simulated_90min")),
                         alerts=al.get("checks")),
        verify=dict(total=vf.get("total"), passed=vf.get("passed"), verdict=vf.get("verdict")),
    )

    refs = {}
    for name, p in (("sqlite_results", W / "sqlite_results.json"),
                    ("gen3_results", W / "gen3" / "gen3_results.json"),
                    ("up_results", W / "up" / "up_results.json"),
                    ("healthcheck_results", W / "hc" / "healthcheck_results.json"),
                    ("verify", R / "test_results" / "verify_p69_track_a_20261123.json"),
                    ("patch", W / "p69_sqlite_safe_ro.patch"),
                    ("fixed_runner", W / "p55_runner_fixed_p69.py"),
                    ("report", R / "reports" / "gpt_69th_track_a_20261123.md")):
        refs[name] = dict(path=str(p.relative_to(WS)), bytes=(p.stat().st_size if p.exists() else None),
                          sha256=(sha256(p) if p.exists() else None))

    out = dict(schema="p69_track_a_backdata_v1",
               generated_at=datetime.now(KST).isoformat(timespec="seconds"),
               task="제69차 트랙A — SQLite 교정·GEN3 사전검증·UP 준비·건강점검 분리",
               boundary=dict(operational_changes=0, scheduled_registrations=0, github_push=False,
                             auto_trading=False, originals_modified=False),
               headline=headline, results=dict(sqlite=sql, gen3=g3, up=up, healthcheck=hc),
               verify=vf, refs=refs)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print("wrote", OUT, OUT.stat().st_size, "bytes")
    print(json.dumps(headline["verify"], ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
