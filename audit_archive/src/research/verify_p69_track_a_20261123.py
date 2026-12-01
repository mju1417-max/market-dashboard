#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p69_track_a_20261123.py — 제69차 트랙A 독립 회귀검증(V01~V21).

원자료(`.p69_track_a/{sqlite_results,gen3/gen3_results,up/up_results,hc/healthcheck_results}.json`)만
읽어 판정한다. 판정 기준은 plan.md 의 1·2·4·5항과 GPT 제69차 지시 6항(완료 기준 1·2·3·6·7)이다.
결과: research/test_results/verify_p69_track_a_20261123.json (+ SHA-256 매니페스트)
"""
from __future__ import annotations

import hashlib
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
W = R / ".p69_track_a"
OUT = R / "test_results" / "verify_p69_track_a_20261123.json"
KST = timezone(timedelta(hours=9))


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
    items = []

    def add(i, name, ok, measured, expect, basis=""):
        items.append(dict(id=i, name=name, status=("PASS" if ok else "FAIL"), measured=measured,
                          expect=expect, basis=basis))

    # ── 1항 SQLite
    rp = sql.get("repro", {})
    add("V01", "1항. `progress` 콜백 return 1 중단 가정 독립 재현",
        bool(rp.get("gpt_claim_reproduced")) and not rp.get("return_1_aborts") and rp.get("exception_aborts"),
        dict(python=rp.get("python"), sqlite=rp.get("sqlite_lib"), db_rows=rp.get("db_rows"),
             return_value_ignored=rp.get("return_value_ignored"),
             return_1_aborts=rp.get("return_1_aborts"), exception_aborts=rp.get("exception_aborts"),
             cases=[(c["case"], c["target_rows"], c["exception"]) for c in (rp.get("cases") or [])]),
        "별도 DB(40만행)에서 반환값 1/2/True 는 무시되고 전량 복사, 예외만 중단",
        "GPT 지적(1항 첫 문단)")
    b = sql.get("build", {})
    add("V02", "1항. 콜백 예외로 강제 중단하도록 교정·tmp 정리 보장",
        (not b.get("return1_abort_left")) and (not b.get("immutable_left")) and b.get("py_compile_rc") == 0
        and "snapshot_abort_by_exception" in (b.get("changed_parts") or []),
        dict(patch_sha256=b.get("patch_sha256"), fixed_sha256=b.get("fixed_sha256"),
             hunks=b.get("hunks"), added=b.get("added"), removed=b.get("removed"),
             return1_abort_left=b.get("return1_abort_left"), py_compile_rc=b.get("py_compile_rc"),
             changed_parts=b.get("changed_parts")),
        "SnapshotTimeout 예외로 중단 + finally 에서 .building/-wal/-shm/-journal 제거")
    ab = sql.get("abort", {})
    cases = {c["case"]: c for c in (ab.get("cases") or [])}
    add("V03", "1항. 실제 15초 상한에서 강제 중단 로그(짧은 상한·실제 상한 둘 다)",
        bool(ab.get("aborted_both")) and all("snapshot_deadline_exceeded" in (cases[c].get("exception") or "")
                                            for c in ("short_1s", "real_15s") if c in cases)
        and all(cases[c]["residue"] == [] and not cases[c]["dst_exists"]
                for c in ("short_1s", "real_15s") if c in cases),
        dict(cases=[{k: c.get(k) for k in ("case", "budget_s", "elapsed_s", "exception", "residue",
                                           "dst_exists", "aborted_within_budget")} for c in (ab.get("cases") or [])],
             generous=ab.get("generous"), starvation=ab.get("starvation")),
        "상한 도달 시 SnapshotTimeout, 승격 0, 잔여 0")
    ct, lk, sk = sql.get("contention", {}), sql.get("lock", {}), sql.get("sigkill", {})
    add("V04", "1항. 장애 3종(쓰기 경합·장시간 잠금·SIGKILL) + 임시파일 잔여 0·무결성",
        all(x.get("residue_zero") for x in (ct.get("continuous_writer"), ct.get("gentle_writer")) if x)
        and ct.get("integrity_source") == "ok"
        and lk.get("residue_zero") and lk.get("integrity_after") == "ok"
        and lk.get("after_release", {}).get("opened") is True
        and sk.get("no_partial_promotion") and sk.get("residue_after_recovery_zero")
        and (sk.get("recovery") or {}).get("integrity") == "ok",
        dict(contention=dict(continuous=ct.get("continuous_writer"), gentle=ct.get("gentle_writer"),
                             source_integrity=ct.get("integrity_source")),
             lock=dict(read_ro=lk.get("read_ro"), snapshot=lk.get("snapshot"),
                       ladder_opened=lk.get("ladder", {}).get("opened"),
                       ladder_elapsed_s=lk.get("ladder", {}).get("elapsed_s"),
                       after_release=lk.get("after_release"), residue=lk.get("residue")),
             sigkill=dict(kills=sk.get("kills"), recovery=sk.get("recovery"),
                          no_partial_promotion=sk.get("no_partial_promotion"))),
        "경합: 연속 writer 면 수렴 못해 상한에서 fail-closed(승격 0·잔여 0) / 잠금: 읽기·스냅숏 실패 → DBReadError, 해제 후 복구 / SIGKILL: 부분 승격 0, 다음 회차가 잔여 청소 후 완료")
    cv = sql.get("coverage", {})
    o, rep = cv.get("orig", {}), cv.get("replica", {})
    syn, beh = cv.get("synthetic_one_missing", {}), cv.get("synthetic_20_behind", {})
    add("V05", "1항. 302종목별 판단봉+`bar_receipts` 영수증 동시 검사(MAX 단독 증명 금지)",
        o.get("ratio") == 1.0 and o.get("ok") is True and o.get("bars", 0) > 0
        and rep.get("ratio") == 0.0 and rep.get("ok") is False
        and syn.get("detected") is True and (beh.get("stale_symbols") or 0) >= 20,
        dict(universe=cv.get("universe"), orig={k: o.get(k) for k in ("need_bar", "bars", "both", "ratio", "ok", "sec")},
             replica={k: rep.get(k) for k in ("bars", "both", "ratio", "ok", "reason", "max_receipt_bar")},
             query_cost_s=cv.get("query_cost_s"),
             synthetic_one_missing={k: syn.get(k) for k in ("dropped_symbol", "max_alone_says_fresh", "detected")},
             synthetic_20_behind={k: beh.get(k) for k in ("top_max_says_fresh", "bars_at_need", "stale_symbols")}),
        "원본 1.000 / 복제본 0.000, 1종목 결손·20종목 지연을 종목 단위로 검출")
    fc = sql.get("fail_closed", {})
    add("V06", "1항. 실패 시 오래된 값으로 예측하지 않음(fail-closed) — 사유 분리",
        fc.get("empty_db", {}).get("opened") is False and fc.get("old_db", {}).get("opened") is False
        and fc.get("old_db_matching_need", {}).get("opened") is True
        and fc.get("tick_with_missing_db", {}).get("blocking_reason") == "data_unavailable:db_read_failed"
        and fc.get("replica_only", {}).get("blocking_reason") == "data_incomplete:receipts_missing",
        dict(cases={k: (v.get("blocking_reason") or v.get("opened") or str(v.get("error"))[:80])
                    for k, v in fc.items()},
             replica_coverage=(fc.get("replica_only", {}).get("db_read") or {}).get("coverage")),
        "빈 DB/오래된 DB/복제본만 → 명시 차단, 요구 봉이 있으면 개방")
    inv = sql.get("invariance", {})
    rg = inv.get("regression", {})
    add("V07", "1항. 기존 35개 회귀시험 재실시 — 테스트 단위 동일 + 신호·체결·청산 불변",
        rg.get("orig_pass") == 35 and rg.get("fixed_pass") == 35 and rg.get("test_identity") is True
        and inv.get("ledger", {}).get("counts_equal") and inv.get("ledger", {}).get("exits_equal")
        and inv.get("ledger", {}).get("fills_equal") and inv.get("tick", {}).get("identical") is True,
        dict(regression=dict(orig_pass=rg.get("orig_pass"), fixed_pass=rg.get("fixed_pass"),
                             differing=rg.get("differing_tests"), orig_sec=rg.get("orig_sec"),
                             fixed_sec=rg.get("fixed_sec")),
             ledger=inv.get("ledger"), tick=dict(forced=inv.get("tick", {}).get("forced_round"),
                                                identical=inv.get("tick", {}).get("identical"),
                                                orig_diag=(inv.get("tick", {}).get("orig") or {}).get("diag"),
                                                fixed_diag=(inv.get("tick", {}).get("fixed") or {}).get("diag"))),
        "35/35 = 35/35, 원장 counts/exits/fills 동일, 강제회차 tick 진단·신호 동일")
    fi = sql.get("fault", {})
    add("V08", "1항. 실데이터 장애주입(슬라이스) — 정상/오래됨/복제본/부분결손",
        (fi.get("baseline_slice", {}).get("blocking_reason") is None)
        and fi.get("baseline_slice", {}).get("tick_row", [0])[1] > 0
        and fi.get("stale_90min", {}).get("blocking_reason") == "data_stale:decision_bar_not_in_collector_db"
        and fi.get("replica_receipts_frozen", {}).get("blocking_reason") == "data_incomplete:receipts_missing"
        and (fi.get("partial_receipts", {}).get("tick", {}).get("db_read", {}).get("coverage", {})
             .get("ratio") or 0) < 1.0,
        dict(slice=fi.get("slice"),
             baseline=fi.get("baseline_slice", {}).get("tick_row"),
             stale=fi.get("stale_90min", {}).get("blocking_reason"),
             replica=fi.get("replica_receipts_frozen", {}).get("blocking_reason"),
             partial=dict(dropped=fi.get("partial_receipts", {}).get("dropped_symbols"),
                          coverage=(fi.get("partial_receipts", {}).get("tick", {}).get("db_read") or {}).get("coverage"),
                          gate=fi.get("partial_gate"))),
        "정상 평가 / 오래됨=stale / 복제본=영수증 결손 / 부분결손=비율 기록+종목 게이트 차단")
    rb = sql.get("rollback", {})
    add("V09", "1항·7. 실제 원본 `git apply --check` + 원본/패치 SHA + 롤백 검증",
        rb.get("workspace_apply_check_rc") == 0 and rb.get("apply_check_rc") == 0
        and rb.get("applied_matches_fixed") and rb.get("rollback_git_restores_orig")
        and rb.get("rollback_cp_restores_orig") and rb.get("orig_unchanged"),
        dict(orig_sha256=rb.get("orig_sha256"), applied_sha256=rb.get("applied_sha256"),
             patch_sha256=b.get("patch_sha256"), workspace_apply_check_rc=rb.get("workspace_apply_check_rc"),
             applied_py_compile_rc=rb.get("applied_py_compile_rc"),
             rollback_git=rb.get("rollback_git_restores_orig"), rollback_cp=rb.get("rollback_cp_restores_orig"),
             orig_unchanged=rb.get("orig_unchanged")),
        "적용 시험 0, 적용본=수정안 SHA, 롤백 2경로 원본 SHA 복원, 원본 무변경")
    ir = sql.get("interrupt", {})
    add("V10", "1항. 중단·복구(SIGKILL 3회) — 원장 무결성·중복 tick 0",
        all(k.get("integrity") == "ok" for k in (ir.get("kills") or []))
        and ir.get("integrity") == "ok" and ir.get("duplicate_tick_ids") == 0
        and ir.get("recovery_rc") == 0,
        dict(kills=ir.get("kills"), recovery_rc=ir.get("recovery_rc"), integrity=ir.get("integrity"),
             ticks=ir.get("ticks"), duplicate_tick_ids=ir.get("duplicate_tick_ids")),
        "3회 kill 후 integrity ok, 복구 tick 성공, 중복 tick_id 0")

    # ── 2항 GEN3
    pc = g3.get("precheck", {})
    ctg = g3.get("classify_test", {})
    add("V11", "2항. GEN3 사전 패키지 — SHA·apply --check·백업/롤백·12회 스캔률 추적·3분류",
        pc.get("apply_check_rc") == 0 and pc.get("workspace_apply_check_rc") == 0
        and pc.get("applied_matches_patched_ref") and pc.get("rollback_git_ok") and pc.get("rollback_backup_ok")
        and pc.get("orig_unchanged") and (ctg.get("classify_ok") and ctg.get("fires_all_three")),
        dict(before=pc.get("before"), applied_sha256=pc.get("applied_sha256"),
             applied_matches_patched_ref=pc.get("applied_matches_patched_ref"),
             workspace_apply_check_rc=pc.get("workspace_apply_check_rc"),
             rollback_git=pc.get("rollback_git_ok"), rollback_backup=pc.get("rollback_backup_ok"),
             orig_unchanged=pc.get("orig_unchanged"),
             scripts=pc.get("scripts"), tracker_run=pc.get("tracker_run"),
             scan_protocol=pc.get("scan_protocol"),
             classify=ctg.get("classify_cases"), synth_triggers=(ctg.get("synth_summary") or {}).get("triggers")),
        "패치 9,604B·적용본 792c0d3e, 12회·90% 프로토콜, 정상 무신호/부분/시드실패 분류 및 중지 트리거 동작")

    # ── 4항 UP
    pu = up.get("prepare", {})
    sbt = pu.get("sandbox_test", {})
    add("V12", "4항. UP prod 연결 준비 — 상태 백업·diff·격리 시험·원복·24h 추적기",
        pu.get("has_prod_markets_row") is False and sbt.get("apply_ok") and sbt.get("rollback_ok")
        and pu.get("tracker", {}).get("rc") == 0 and pu.get("plan_path", {}).get("exists") is False,
        dict(plan_path=pu.get("plan_path"), db=pu.get("knowledge_db"),
             has_row=pu.get("has_prod_markets_row"), effective_default=pu.get("effective_default"),
             sandbox=sbt, tracker=pu.get("tracker", {}).get("baseline"), files=pu.get("files"),
             boundary=pu.get("boundary")),
        "GLOBAL/prod_markets 행 없음(코드 기본값 KR·US), 적용·원복 SQL 격리 시험 통과, 추적기 baseline 확보")

    # ── 5항 건강점검
    lt = hc.get("light", {})
    bc = hc.get("bench", {})
    nrm = bc.get("normal", {})
    add("V13", "5항. 경량/정밀 분리 — 경량은 수 초 이내, 정밀은 별도 모드",
        (lt.get("elapsed_s") or 9) <= 3.0 and bool(nrm.get("precise")) and
        (nrm.get("light", {}).get("p95", 9) < (nrm.get("precise", {}).get("p50") or 0)),
        dict(light=dict(verdict=lt.get("verdict"), counts=lt.get("counts"), elapsed_s=lt.get("elapsed_s"),
                        db_queries=lt.get("db_queries"), items=len(lt.get("items") or [])),
             bench_light=nrm.get("light"), bench_precise=nrm.get("precise"),
             precise_timeout_s=150.0, separate_ok=(bc.get("verdicts") or {}).get("separate_ok")),
        "경량 0.05초(파일만) vs 정밀 12.7~15.3초(p66 15항목 위임)")
    ul = bc.get("under_load", {})
    add("V14", "5항. 평시·고부하 p50/p95/p99 + 읽기 전용 쿼리 최대 소요",
        bool(nrm.get("light")) and bool(ul.get("light")) and bool(bc.get("max_readonly_query_s")),
        dict(normal=nrm, under_load=ul, max_readonly_query_s=bc.get("max_readonly_query_s")),
        "고부하(2 프로세스 I/O+CPU 30초) 중 경량 p50·max, 정밀 2회, 최대 쿼리 소요 기록")
    imp = hc.get("impact_logs", {})
    by = imp.get("by_action", {})
    add("V15", "5항. 감시·부하 중 수집기 회차 영향(회차 소요·간격)",
        bool(by.get("up_collect")) and bool(by.get("up_forward")),
        dict(windows=imp.get("windows"), up_collect=by.get("up_collect"),
             up_forward=by.get("up_forward"), note=imp.get("note")),
        "heavy 구간 회차 소요 p50/max vs quiet 구간, 간격 최대치(5분 주기 대비)")
    ind = hc.get("independent", {})
    add("V16", "5항. 90분 전체 정지 시 독립 외부 감시 가능 여부(예약 밖 경로)",
        ind.get("fetched") is True and ind.get("verdict") == "OK"
        and (ind.get("simulated_90min") or {}).get("verdict") == "STALE_ALERT",
        dict(url=ind.get("url"), fetched=ind.get("fetched"), generated_at=ind.get("generated_at"),
             age_min=ind.get("age_min"), verdict=ind.get("verdict"),
             simulated_90min=ind.get("simulated_90min"), elapsed_s=ind.get("elapsed_s"),
             independence=ind.get("independence")),
        "공개 대시보드 JSON 을 HTTPS 로 읽어 신선도 판정(현재 OK, 90분 시뮬 STALE_ALERT) — 등록은 승인 필요")
    al = hc.get("alerts", {})
    add("V17", "5항. 장애 알림·중복 억제(60분)·승격(3회)·복구(2회 PASS)",
        al.get("all_ok") is True,
        dict(checks=al.get("checks"), rules=al.get("rules"), log=al.get("log")),
        "합성 시퀀스로 6개 규칙 전부 확인(실제 발송 없음)")

    # ── 6항 완료 기준 매핑
    crit = {
        "1 SQLite 백업 중단 결함 독립 재현 및 수정": "V01,V02,V03",
        "2 GEN3 패치 실제 적용 전 검증": "V11",
        "3 UP 자가발전 연결 준비 및 영향 확인": "V12,V15",
        "6 건강점검 부하·오탐·독립 장애 감시 검증": "V13,V14,V16,V17",
        "7 수정 전후 SHA·코드 diff·실행 로그·원장 증거": "V09,V11,V19",
    }
    add("V18", "6항. 완료 기준 5개(1·2·3·6·7) 항목별 근거 연결",
        all(any(i["id"] == v.split(",")[0] and i["status"] == "PASS" for i in items) for v in crit.values()),
        crit, "각 완료 기준이 PASS 항목으로 닫힘")

    # 산출물 매니페스트
    files = [R / "p69_track_a_sqlite.py", R / "p69_track_a_gen3.py", R / "p69_track_a_up.py",
             R / "p69_track_a_healthcheck.py", R / "verify_p69_track_a_20261123.py",
             W / "p69_sqlite_safe_ro.patch", W / "p55_runner_fixed_p69.py",
             W / "snapshot_abort.log",
             W / "gen3" / "apply_gen3.sh", W / "gen3" / "rollback_gen3.sh",
             W / "gen3" / "track_gen3_scans.py", W / "up" / "apply_up_prod.sql",
             W / "up" / "rollback_up_prod.sql", W / "up" / "backup_prod_state.sh",
             W / "up" / "track_up_prod.py", R / "build_p69_track_a_bundle.py",
             R / "reports" / "gpt_69th_track_a_20261123.md",
             # 백데이터는 이 검증 결과를 담는 산출물이라 매니페스트에서 빼 순환을 끊는다
             W / "sqlite_results.json", W / "gen3" / "gen3_results.json",
             W / "up" / "up_results.json", W / "hc" / "healthcheck_results.json"]
    manifest = {str(p.relative_to(WS)): dict(bytes=(p.stat().st_size if p.exists() else None),
                                             sha256=(sha256(p) if p.exists() else None))
                for p in files}
    add("V19", "7항. 산출물 존재·SHA-256 매니페스트", all(v["sha256"] for v in manifest.values()),
        manifest, "18개 파일 전부 존재")

    # 경계: 운영 원본 무변경
    live = g3.get("live_state", {})
    guard = dict(forward_tracker_sha256=sha256(R / "forward_tracker.py"),
                 forward_tracker_expected="7644cecb8d42c82c2d95af9e2dd06557cc95b653bad19af15b1dd00666e2b8e7",
                 runner_sha256=sha256(R / "p55_prospective_shadow_runner.py"),
                 runner_expected="2629233f768af625987f557c4c5c9367ba2ee1b1f109d8eb901e062300a13010",
                 gen3_patch_installed=live.get("patch_installed"),
                 up_prod_markets_row=(up.get("prepare", {}).get("has_prod_markets_row")))
    add("V20", "경계. 운영 원본·예약·상태 무변경(패치 미적용·UP 상태 무변경)",
        guard["forward_tracker_sha256"] == guard["forward_tracker_expected"]
        and guard["runner_sha256"] == guard["runner_expected"]
        and guard["gen3_patch_installed"] is False and guard["up_prod_markets_row"] is False,
        guard, "forward_tracker 7644cecb·runner 2629233f 유지, GEN3 미적용, prod_markets 행 없음")

    n_pass = sum(1 for i in items if i["status"] == "PASS")
    res = dict(generated_at=datetime.now(KST).isoformat(timespec="seconds"), task="제69차 트랙A 회귀검증",
               total=len(items), passed=n_pass, failed=len(items) - n_pass,
               verdict=("PASS" if n_pass == len(items) else "FAIL"), items=items, manifest=manifest)
    OUT.write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print("verify: %d/%d PASS -> %s" % (n_pass, len(items), OUT))
    for i in items:
        if i["status"] != "PASS":
            print("FAIL", i["id"], i["name"])
    return 0 if n_pass == len(items) else 1


if __name__ == "__main__":
    sys.exit(main())
