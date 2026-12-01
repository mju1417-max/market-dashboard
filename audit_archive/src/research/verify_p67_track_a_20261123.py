#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p67_track_a_20261123.py — 제67차 트랙A 회귀검증(V01~V16).

산출물: research/test_results/verify_p67_track_a_20261123.json
각 항목은 실제 측정값과 기대조건을 비교해 PASS/FAIL 을 남긴다. 실패는 숨기지 않는다.
"""
from __future__ import annotations

import hashlib
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
WORK = RESEARCH / ".p67_track_a"
KST = timezone(timedelta(hours=9))
OUT = RESEARCH / "test_results" / "verify_p67_track_a_20261123.json"


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def load(name):
    p = WORK / name
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}


def main() -> int:
    g = load("gen3_results.json")
    s = load("sqlite_results.json")
    o = load("ops_results.json")
    samples = WORK / "live_samples.jsonl"
    sample_rows = [json.loads(l) for l in samples.read_text(encoding="utf-8").splitlines() if l.strip()] \
        if samples.exists() else []
    rows = []

    def chk(vid, name, cond, measured, expect):
        rows.append({"id": vid, "name": name, "status": "PASS" if cond else "FAIL",
                     "measured": measured, "expect": expect})

    p = g.get("patch") or {}
    chk("V01", "패치 적용성(격리 git) · 적용본 해시 · py_compile",
        p.get("apply_check_rc") == 0 and p.get("apply_rc") == 0
        and p.get("applied_matches_p66_patched") and p.get("py_compile_rc") == 0,
        {"apply_check_rc": p.get("apply_check_rc"), "apply_rc": p.get("apply_rc"),
         "applied_matches": p.get("applied_matches_p66_patched"), "py_compile_rc": p.get("py_compile_rc"),
         "orig_sha256": p.get("orig_sha256"), "patch_sha256": p.get("patch_sha256"),
         "patch_bytes": p.get("patch_bytes"), "hunks": p.get("diff_hunks"),
         "added": p.get("diff_added"), "removed": p.get("diff_removed")},
        "check/apply rc=0, 적용본==기존 패치본, py_compile 0")

    rb = g.get("rollback_sim") or {}
    chk("V02", "롤백 경로(백업 cp · git checkout) 실측",
        bool(p.get("rollback_verified")) and bool(rb.get("restored_cp_matches"))
        and bool(rb.get("restored_git_matches")),
        {"patch_rollback_verified": p.get("rollback_verified"),
         "rollback_sim": {k: rb.get(k) for k in ("applied", "restored_cp_matches", "restored_git_matches")}},
        "복원 후 원본 SHA-256 일치(두 경로 모두)")

    f1 = g.get("fi1_cold") or {}
    chk("V03", "① 콜드 캐시 — 기존 상한 실패 / 패치 성공 / 값 동일",
        (f1.get("old_cold_cap1_6", {}).get("completed") is False)
        and bool(f1.get("patched_cold_first", {}).get("ok"))
        and bool((f1.get("patched_vs_reference") or {}).get("keys_equal"))
        and (f1.get("patched_vs_reference") or {}).get("max_abs_diff") == 0.0,
        {"old_cap1.6": f1.get("old_cold_cap1_6"), "old_cap180_s": f1.get("old_cold_cap180", {}).get("seconds"),
         "patched_first": f1.get("patched_cold_first"), "patched_second": f1.get("patched_cold_second"),
         "vs_reference": f1.get("patched_vs_reference")},
        "기존 1.6초 미완료, 패치 3초 내 완료, 값 오차 0")

    f2 = g.get("fi2_wal") or {}
    chk("V04", "② WAL 쓰기 중 읽기 — mode=ro 최신 / immutable 누락",
        (f2.get("verdict", {}).get("mode_ro_sees_commits") is True)
        and (f2.get("verdict", {}).get("immutable_misses_commits") is True),
        {"mode_ro_missing": f2.get("mode_ro", {}).get("max_missing_rows"),
         "immutable_missing": f2.get("immutable", {}).get("max_missing_rows"),
         "immutable_missing_min": f2.get("missing_minutes_equiv", {}).get("immutable"),
         "patched_seed_under_write": f2.get("patched_seed_under_write")},
        "mode=ro 놓친 봉 0, immutable 놓친 봉 > 0")

    f3 = g.get("fi3_replica_swap") or {}
    chk("V05", "③ 복제본 교체 — 원자 rename 무오류 / 열어 둔 연결 스냅숏 유지",
        (f3.get("atomic_rename", {}).get("errors") == 0)
        and bool(f3.get("held_connection", {}).get("same_snapshot"))
        and bool(f3.get("held_connection", {}).get("new_sees_new_file")),
        {"atomic": {k: f3.get("atomic_rename", {}).get(k) for k in ("reads", "errors", "counts")},
         "held": f3.get("held_connection"),
         "in_place_bigdb": f3.get("in_place_overwrite_bigdb"),
         "patched_scan_after_publish": f3.get("patched_scan_after_publish")},
        "원자 0오류, 열어 둔 연결은 이전 스냅숏, 새 연결은 새 파일")

    f4 = g.get("fi4_midnight") or {}
    cases = f4.get("cases") or []
    empty_win = [c for c in cases if c["label"] in ("00:15:10", "00:20", "00:40", "01:25")
                 and c["symbols"] == 0]
    full_after = [c for c in cases if c["label"] == "01:26" and (c["symbols"] or 0) > 0]
    cross = f4.get("cross_day_check") or {}
    chk("V06", "④ 날짜 전환 — KST 00:15~01:25 시드 공백(구조적 침묵) + 교차일 오염 없음",
        len(empty_win) >= 6 and len(full_after) >= 2
        and all((cross.get(v, {}).get("diff", {}).get("keys_equal")) for v in ("orig", "patched")),
        {"empty_window_cases": [(c["label"], c["version"], c["symbols"]) for c in empty_win],
         "first_non_empty": [(c["label"], c["version"], c["symbols"]) for c in full_after],
         "cross_day_diff": {v: cross.get(v, {}).get("diff") for v in ("orig", "patched")}},
        "00:15~01:25 양쪽 모두 0종목, 01:26부터 302종목, 교차일 값은 기준집계와 동일")

    f5 = g.get("fi5_resume") or {}
    chk("V07", "⑤ 진척 재개 — 실패 회차가 완료 창 저장 / 다음 회차 이어받아 최종 일치",
        (f5.get("run1", {}).get("ok") is False) and bool(f5.get("run1", {}).get("covered_until"))
        and bool(f5.get("run2", {}).get("ok"))
        and bool((f5.get("patched_final_vs_reference") or {}).get("keys_equal")),
        {"run1": f5.get("run1"), "run2": f5.get("run2"),
         "final_vs_reference": f5.get("patched_final_vs_reference"),
         "old_after_failure": f5.get("old_after_failure")},
        "1회차 실패+진척저장, 2회차 완료, 최종 값 기준집계와 동일")

    sep = g.get("separation") or {}
    op = {x["case"]: x for x in (sep.get("orig") or [])}
    pp = {x["case"]: x for x in (sep.get("patched") or [])}
    chk("V08", "⑥ 탐지 생략 vs 정상 무신호 vs 세션 게이트 분리",
        op.get("시드 실패(탐지 생략)", {}).get("seed_ok") is False
        and pp.get("시드 실패(탐지 생략)", {}).get("seed_ok") is False
        and pp.get("정상 무신호(규칙 미충족)", {}).get("scanned") == 302
        and pp.get("정상 무신호(규칙 미충족)", {}).get("new_signals") == 0,
        {"orig": sep.get("orig"), "patched": sep.get("patched"),
         "warm_scan_rate": sep.get("warm_scan_rate")},
        "시드 실패=scanned 0 / 정상 무신호=scanned>0·신호 0 / 게이트=둘 다 0")

    eq = g.get("equivalence") or {}
    cmp_ = eq.get("compare") or {}
    chk("V09", "⑦ 수정 전/후 신호·체결·청산 100% 동일",
        bool(eq.get("identical")) and cmp_.get("signals_identical") is True
        and cmp_.get("closed_identical") is True
        and cmp_.get("signals_patched", 0) > 0 and cmp_.get("closed_patched", 0) > 0,
        {"compare": cmp_, "identical": eq.get("identical")},
        "신호·청산 목록 동일(표본 > 0)")

    la = g.get("live_attribution") or {}
    chk("V10", "⑧ 패치 미적용 확인 + 정상 스캔 원인 구분",
        la.get("forward_tracker", {}).get("sha256") == "7644cecb8d42c82c2d95af9e2dd06557cc95b653bad19af15b1dd00666e2b8e7"
        and la.get("forward_tracker", {}).get("patch_applied") is False,
        {"forward_tracker": la.get("forward_tracker"),
         "last_scan": (la.get("state_file") or {}).get("last_scan"),
         "cache": (la.get("state_file") or {}).get("day_seed_cache"),
         "warm": la.get("live_warm"), "cold": la.get("live_cold")},
        "원본 해시 7644cecb…, 패치 미적용, 웜/콜드 실측 기록")

    ia = s.get("immutable_audit") or {}
    chk("V11", "immutable=1 감사 — mode=ro 놓친 봉 0 / immutable 누락 또는 오류",
        (ia.get("mode_ro", {}).get("max_missing_rows") == 0)
        and ((ia.get("immutable", {}).get("max_missing_rows") or 0) > 0
             or (ia.get("immutable", {}).get("errors") or 0) > 0),
        {"mode_ro": {k: ia.get("mode_ro", {}).get(k) for k in ("max_missing_rows", "errors")},
         "immutable": {k: ia.get("immutable", {}).get(k) for k in
                       ("max_missing_rows", "max_missing_minutes", "errors", "sample_errors")},
         "failure_modes": ia.get("failure_modes")},
        "mode=ro 0 / immutable >0 또는 오류")

    al = s.get("alternatives") or {}
    chk("V12", "대안 비교 — 샌드박스(읽기전용 dir) mode=ro 실패 / backup·replica 성공",
        (al.get("mode_ro_ro_dir", {}).get("ok") is False)
        and bool(al.get("backup_snapshot", {}).get("ok"))
        and bool(al.get("mode_ro_rw_dir", {}).get("ok")),
        {"mode_ro_ro_dir": al.get("mode_ro_ro_dir"), "immutable_ro_dir": al.get("immutable_ro_dir"),
         "backup": al.get("backup_snapshot"), "replica": al.get("replica_rename"),
         "latency": al.get("latency_table")},
        "읽기전용 디렉터리에서 mode=ro 실패(=p1/p2 오류 재현), backup/replica 지연 기록")

    tb = s.get("timing_budget") or {}
    chk("V13", "check.sh 26→45초 시간예산 — 38초 초과 0건",
        (tb.get("over_38s") == 0) and (tb.get("ms", {}).get("max") or 0) < 38000
        and (tb.get("over_26s") or 0) > 0,
        {k: tb.get(k) for k in ("ticks", "ms", "over_26s", "over_26s_pct", "over_38s", "over_45s",
                                "verdict_26s", "verdict_45s")},
        "26초 초과 사례 존재(변경 근거), 38초 초과 0")

    ci = s.get("change_inventory") or {}
    paths = [x["path"] for x in (ci.get("code_files") or [])] + \
            [x["path"] for x in (ci.get("scheduled_action_files") or [])]
    has_p55 = any(x.endswith("p55_prospective_shadow_runner.py") for x in paths)
    has_chk = any("p1-p2" in x and x.endswith("check.sh") for x in paths)
    chk("V14", "04:00~04:30 변경 파일 전수 — Shadow 러너·p1-p2 check.sh 포함",
        has_p55 and has_chk,
        {"n_files": ci.get("n_files"), "scheduled": ci.get("scheduled_action_files"),
         "code": ci.get("code_files"), "declaration": ci.get("declaration_correction")},
        "두 파일이 창 안에 잡히고 SHA-256 기록")

    hc = o.get("healthcheck_54") or {}
    ok_ops = all(k in o and "error" not in (o.get(k) or {}) for k in
                 ("p1_prod_stall", "p2_gap", "p3_replica_budget", "p4_fetchlog",
                  "p5_direct_read", "p6_shadow_signals"))
    chk("V15", "3시장 6대 문제 실측 + healthcheck 54 정정",
        ok_ops and hc.get("sum") == 54 and hc.get("items") == 54,
        {"ops_ok": ok_ops, "healthcheck": {"items": hc.get("items"), "counts": hc.get("counts"),
                                            "sum": hc.get("sum"), "정정": (hc.get("정정") or {}).get("실제")},
         "p4_delta": {k: (o.get("p4_fetchlog", {}).get(k) or {}).get("delta") for k in ("UP", "KR", "US")},
         "p3": {k: (o.get("p3_replica_budget") or {}).get(k) for k in ("skip_total", "ok_total")}},
        "6개 항목 계산, 판정 합계 54")

    chk("V16", "라이브 샘플 2회 이상(간헐성 실측)",
        len(sample_rows) >= 2,
        {"n_samples": len(sample_rows), "samples": sample_rows[-4:]},
        "최소 2행")

    n_pass = sum(1 for r in rows if r["status"] == "PASS")
    doc = {
        "run_at": datetime.now(KST).isoformat(timespec="seconds"),
        "task": "제67차 트랙A",
        "items": rows,
        "counts": {"PASS": n_pass, "FAIL": len(rows) - n_pass, "total": len(rows)},
        "all_pass": n_pass == len(rows),
        "inputs": [str((WORK / n).relative_to(WS)) for n in
                   ("gen3_results.json", "sqlite_results.json", "ops_results.json", "live_samples.jsonl")],
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    for r in rows:
        print("%s %-4s %s" % (r["status"], r["id"], r["name"]))
    print(json.dumps(doc["counts"], ensure_ascii=False))
    print("wrote", OUT.relative_to(WS))
    return 0 if doc["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
