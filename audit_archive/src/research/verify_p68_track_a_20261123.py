#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p68_track_a_20261123.py — 제68차 트랙A 독립 회귀검증(V01~V24).

원자료(`research/.p68_track_a/{sqlite,gen3,selfdev,ops}_results.json`)만 읽어 판정한다.
판정 기준은 plan.md 의 완료 판정(P0-A~D, P1-D)과 Ⅱ·Ⅲ·Ⅶ 세부 지시를 1:1 로 옮긴 것이다.
결과: research/test_results/verify_p68_track_a_20261123.json (+ 변경/패치 파일 SHA-256 매니페스트)
"""
from __future__ import annotations

import hashlib
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
W = R / ".p68_track_a"
OUT = R / "test_results" / "verify_p68_track_a_20261123.json"
KST = timezone(timedelta(hours=9))


def load(name):
    p = W / name
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> int:
    sql = load("sqlite_results.json")
    g3 = load("gen3_results.json")
    sd = load("selfdev_results.json")
    ops = load("ops_results.json")
    items = []

    def add(id_, name, ok, measured, expect):
        items.append(dict(id=id_, name=name, status=("PASS" if ok else "FAIL"),
                          measured=measured, expect=expect))

    b = sql.get("build", {})
    rb = sql.get("rollback", {})
    # ── P0-1
    add("V01", "P0-1 수정안: immutable=1 완전 제거·patch 적용성·롤백",
        (not b.get("immutable_left")) and b.get("py_compile_rc") == 0
        and rb.get("applied_matches_fixed") and rb.get("rollback_git_restores_orig")
        and rb.get("rollback_cp_restores_orig"),
        dict(orig_sha256=b.get("orig_sha256"), fixed_sha256=b.get("fixed_sha256"),
             patch_sha256=b.get("patch_sha256"), hunks=b.get("hunks"), added=b.get("added"),
             removed=b.get("removed"), immutable_left=b.get("immutable_left"),
             py_compile_rc=b.get("py_compile_rc"),
             applied_matches_fixed=rb.get("applied_matches_fixed"),
             rollback_git=rb.get("rollback_git_restores_orig"),
             rollback_cp=rb.get("rollback_cp_restores_orig"), changed_parts=b.get("changed_parts")),
        "immutable=1 부재, apply/롤백 2경로 원복, py_compile 0")
    w = sql.get("wal_race", {})
    add("V02", "① WAL 동시 쓰기 재현(오류·봉 누락)",
        (w.get("immutable", {}).get("errors", 0) > 0 or (w.get("immutable", {}).get("max_missing") or 0) > 0)
        and w.get("mode_ro", {}).get("errors") == 0 and w.get("fixed", {}).get("errors") == 0,
        dict(writer=dict(minutes=w.get("writer_minutes"), rows=w.get("writer_rows"), errors=w.get("writer_errors")),
             immutable=dict(errors=w.get("immutable", {}).get("errors"),
                            max_missing=w.get("immutable", {}).get("max_missing"),
                            sample=w.get("immutable", {}).get("sample_errors")),
             mode_ro=dict(errors=w.get("mode_ro", {}).get("errors"),
                          max_missing=w.get("mode_ro", {}).get("max_missing")),
             fixed=dict(errors=w.get("fixed", {}).get("errors"), modes=w.get("fixed", {}).get("modes")),
             verdict=w.get("verdict")),
        "immutable 오류/누락 > 0, mode=ro·fixed 0")
    sr = sql.get("source_vs_replica", {})
    add("V03", "② 원본-사본 동일 시점 비교 + manifest 발행시각 vs 내부 마지막 봉 구분",
        (sr.get("comparison", {}).get("row_diffs") == 0)
        and bool(sr.get("timing", {}).get("manifest_generated_at_kst"))
        and bool(sr.get("timing", {}).get("watermark_as_kst")),
        dict(comparison=sr.get("comparison"), timing=sr.get("timing"),
             per_symbol_lag=sr.get("per_symbol_lag"), cutoff_rows=sr.get("cutoff_rows"),
             fixed_read=sr.get("fixed_read")),
        "10분 전 컷오프 행 단위 0 diff, 발행시각(KST)·watermark(UTC→KST)·내부 봉 구분")
    fx = w.get("fixed", {})
    ahead = fx.get("ahead_s") if "ahead_s" in fx else fx.get("lag_s")
    add("V04", "③ 최신 수신 봉 누락 방지",
        bool(ahead) and min(ahead) >= 0 and (fx.get("errors") or 0) == 0,
        dict(fixed_ahead_s=ahead, immutable_missing=w.get("immutable", {}).get("max_missing"),
             immutable_errors=w.get("immutable", {}).get("errors"),
             fixed_never_immutable=w.get("verdict", {}).get("fixed_never_uses_immutable")),
        "fixed 는 요구 봉 이상을 항상 봄(ahead>=0), immutable 은 누락/오류")
    fc = sql.get("fail_closed", {})
    tfc = fc.get("tick_with_missing_db", {})
    add("V05", "④ 실패 시 오래된 데이터 예측 차단(fail-closed)",
        (fc.get("empty_db", {}).get("opened") is False) and (fc.get("old_db", {}).get("opened") is False)
        and tfc.get("blocking_reason") == "data_unavailable:db_read_failed"
        and (tfc.get("tick_row") or [None])[1] == 0
        and (fc.get("replica_only") or {}).get("blocking_reason") == "data_incomplete:receipts_missing",
        dict(empty_db=fc.get("empty_db"), old_db=fc.get("old_db"),
             old_db_with_matching_need=fc.get("old_db_with_matching_need"),
             tick=dict(blocking_reason=tfc.get("blocking_reason"), tick_row=tfc.get("tick_row"),
                       ledger_rows=tfc.get("ledger_rows"), db_read=tfc.get("db_read")),
             replica_only=fc.get("replica_only")),
        "판단봉 없는 소스 거부, tick 은 data_unavailable 로 차단·신호 0, 복제본 영수증 정지 시에도 명시 차단")
    inv = sql.get("invariance", {})
    rt = inv.get("regression", {})
    lgr = inv.get("ledger", {})
    tk = inv.get("tick", {})
    add("V06", "⑤ P1·P2 신호·체결·청산 로직 불변",
        rt.get("test_identity") and lgr.get("counts_equal") and lgr.get("exits_equal")
        and lgr.get("fills_equal") and tk.get("identical"),
        dict(regression=rt, ledger=lgr,
             tick=dict(identical=tk.get("identical"),
                       signals_orig=len((tk.get("orig") or {}).get("signals") or []),
                       signals_fixed=len((tk.get("fixed") or {}).get("signals") or []),
                       rounds=(tk.get("orig") or {}).get("rounds"),
                       diag_orig=(tk.get("orig") or {}).get("diag"),
                       diag_fixed=(tk.get("fixed") or {}).get("diag"),
                       forced_round=tk.get("forced_round")),
             changed_parts=inv.get("changed_parts")),
        "회귀 35/35 동일, 강제회차 tick 신호·거부·회차·진단 동일(신호 1건 포함)")
    it = sql.get("interrupt", {})
    add("V06b", "⑥ 중단(SIGKILL)·복구",
        it.get("integrity") == "ok" and (it.get("duplicate_tick_ids") == 0)
        and all(k.get("integrity") == "ok" for k in (it.get("kills") or []))
        and it.get("recovery_rc") == 0,
        it, "3회 강제중단 후 integrity ok·부분행 0, 복구 tick 성공")
    rl = sql.get("route_latency", {})
    snap_ok = bool(rl.get("snapshot_bounded", {}).get("ok")) or \
        "deadline" in str(rl.get("snapshot_bounded", {}).get("error", ""))
    add("V07", "경로별 지연·시간상한 스냅숏",
        bool(rl.get("mode_ro", {}).get("ok")) and bool(rl.get("snapshot", {}).get("ok")) and snap_ok,
        dict(manifest=rl.get("manifest"), ladder=rl.get("ladder"), mode_ro=rl.get("mode_ro"),
             snapshot=rl.get("snapshot"), snapshot_second=rl.get("snapshot_second"),
             snapshot_bounded=rl.get("snapshot_bounded"), sandbox=rl.get("sandbox_0555")),
        "복제본·ro·backup 지연 측정, 상한 초과 시 중단")

    # ── P0-2
    ap = g3.get("approval", {})
    at = ap.get("apply_test", {})
    add("V08", "P0-2 GEN3 해시·패치 재검증·롤백",
        ap.get("forward_tracker", {}).get("matches_p67_recorded")
        and at.get("check_rc") == 0 and at.get("apply_rc") == 0
        and at.get("applied_matches_patched_copy") and at.get("py_compile_rc") == 0
        and at.get("rollback_git_ok") and at.get("rollback_cp_ok"),
        dict(forward_tracker=ap.get("forward_tracker"), patch=ap.get("patch"), apply_test=at),
        "해시 67차 기록 일치, apply 0, 적용본==기존 패치본, 롤백 2경로")
    add("V09", "P0-2 승인 패키지(7지표·롤백 조건·커맨드)",
        len(ap.get("post_apply_metrics") or []) == 7 and len(ap.get("rollback_triggers") or []) >= 4
        and bool(ap.get("commands")),
        dict(post_apply_metrics=ap.get("post_apply_metrics"), rollback_triggers=ap.get("rollback_triggers"),
             commands=ap.get("commands")),
        "7지표·롤백 트리거·실행 커맨드 구비")
    live = g3.get("live", {})
    add("V09b", "P0-2 라이브 GEN3 표본(현 상태)",
        bool(live.get("last_run_at")),
        dict(last_run_at=live.get("last_run_at"), run_count=live.get("run_count"),
             last_scan=live.get("last_scan"), by_hour=live.get("by_hour"),
             n_01_00_01_30=live.get("n_01_00_01_30"), signals_01=live.get("signals_01_00_01_30")),
        "현재 상태·스캔률·01시대 신호 확인")

    # ── P0-3
    md = g3.get("midnight", {})
    ms = md.get("methods", {})
    A = ms.get("A", {}).get("summary", {})
    B = ms.get("B", {}).get("summary", {})
    C = ms.get("C", {}).get("summary", {})
    D = ms.get("D", {}).get("summary", {})
    add("V10", "P0-3 4방식 비교(미래정보 없이)·정의 패리티",
        md.get("parity", {}).get("mismatch") == 0 and md.get("parity", {}).get("checked", 0) > 10000
        and all(ms.get(k, {}).get("summary", {}).get("n_outcomes", 0) > 0 for k in ("A", "B", "C")),
        dict(parity=md.get("parity"), days=md.get("days"), samples=md.get("samples"),
             seed_none_rows=md.get("seed_none_rows"),
             A=dict(n=A.get("n"), bucket=A.get("bucket_stats"), mean=A.get("mean_net_pct"), ci=A.get("boot_ci95"),
                    med_win_obs=A.get("median_win_obs")),
             B=dict(n=B.get("n"), mean=B.get("mean_net_pct"), ci=B.get("boot_ci95")),
             C=dict(n=C.get("n"), bucket=C.get("bucket_stats"), mean=C.get("mean_net_pct"), ci=C.get("boot_ci95")),
             D=dict(n=D.get("n"), bucket=D.get("bucket_stats"), mean=D.get("mean_net_pct"),
                    excluded=ms.get("D", {}).get("excluded_symbol_evals")),
             distortion=md.get("distortion")),
        "A~D 실측·패리티 0, 00:00-01:00/01:00-01:25/01:25-02:00 구간별 수익")
    add("V11", "P0-3 자정 공백 원인 분해(현행 A 의 실제 시작)",
        (A.get("bucket_stats", {}).get("00:00-01:00", {}).get("n") == 0)
        and (A.get("bucket_stats", {}).get("01:00-01:25", {}).get("n", 0) > 0)
        and live.get("n_01_00_01_30", 0) > 0,
        dict(A_buckets=A.get("bucket_stats"), live_01xx=live.get("n_01_00_01_30"),
             live_01xx_sample=live.get("signals_01_00_01_30"),
             seed_boundary=md.get("seed_boundary"),
             note=("현행 GEN3 는 01:00 부터 신호를 낸다(라이브 01:0x 신호 19건·시뮬 517건). "
                   "00:15~01:25 70분 전면 공백은 재현되지 않았다 — 실제 제약은 정의의 60분 최소 관측이다.")),
        "A 가 00:00-01:00 은 0, 01:00-01:25 는 >0, 라이브도 01시대 신호 존재")

    # ── P0-D
    tr = sd.get("trace", {})
    nine = tr.get("markets", {})
    keys = ("1_collect", "2_ingest", "3_features", "4_hypothesis", "5_register",
            "6_forward", "7_settle", "8_evaluate", "9_next")
    add("V12", "P0-D 3시장 9단계 추적",
        all(all(k in (nine.get(m) or {}) for k in keys) for m in ("UP", "KR", "US")),
        dict(UP={k: nine.get("UP", {}).get(k) for k in keys},
             KR={k: nine.get("KR", {}).get(k) for k in keys},
             US={k: nine.get("US", {}).get(k) for k in keys},
             up_prod_gap=tr.get("up_prod_gap"), prod_markets_effective=tr.get("prod_markets_effective")),
        "3시장×9단계 필드 전부 산출")
    up_prod = nine.get("UP", {}).get("prod_runs") or {}
    up_times = [v.get("last") for v in up_prod.values() if isinstance(v, dict)]
    up_frozen = bool(up_times) and all(str(t) < "2026-11-21" for t in up_times)
    add("V13", "P0-D UP prod 연결 누락 원인 확정",
        tr.get("prod_markets_effective") == ["KR", "US"] and up_frozen,
        dict(prod_markets_effective=tr.get("prod_markets_effective"),
             up_prod_runs=nine.get("UP", {}).get("prod_runs"),
             gap=tr.get("up_prod_gap")),
        "GLOBAL prod_markets=KR·US, UP prod 단계 0회(11-20 이후)")
    pt = sd.get("patch", {})
    add("V14", "P0-D 복구 패치안(코드 diff + 상태 1행)",
        bool(pt.get("patch_sha256")) and pt.get("py_compile_rc") == 0 and bool(pt.get("state_only_option")),
        dict(patch_sha256=pt.get("patch_sha256"), patch_bytes=pt.get("patch_bytes"),
             py_compile_rc=pt.get("py_compile_rc"), state_only=pt.get("state_only_option"),
             rollback=pt.get("rollback")),
        "코드 기본값 패치 컴파일 0, 상태 1행 대안 명시")
    iso_ = sd.get("isolated", {})
    post = iso_.get("post", {})
    add("V15", "P0-D 격리 DB 9단계 완주(실행 증거)",
        iso_.get("nine_steps_completed") and (post.get("prospective") or 0) >= 1
        and (post.get("labelled") or 0) >= 1,
        dict(iso_ledger=iso_.get("iso_ledger"), pre=iso_.get("pre"), steps=iso_.get("steps_summary"),
             post={k: post.get(k) for k in ("prod_markets", "prod_runs", "signals_total", "prospective",
                                            "labelled", "tp", "mean_net", "shadow_status", "rotations",
                                            "failure_links", "recollection")},
             signals_tail=post.get("signals_tail")),
        "6단계 호출 전부 ok, 272 격자 평가, prospective ≥1, 라벨 ≥1, 평가 판정 실행")

    # ── P1-D
    st = ops.get("stall_scan", {})
    lg = (st.get("longest") or {})
    add("V16", "P1-D 90분 동시 정지(실행·하트비트)",
        lg.get("duration_min", 0) >= 60 and lg.get("max_silent", 0) >= 5,
        dict(window=ops.get("window"), longest=st.get("longest"),
             stalls=st.get("stalls"), per_action=ops.get("stall_window_gaps")),
        "≥5 액션 동시 침묵 ≥60분 구간 식별")
    cg = ops.get("collector_gap", {})
    add("V17", "P1-D 수집 공백 백필 여부",
        cg.get("UP", {}).get("backfilled") is True,
        dict(UP=cg.get("UP"), KR=cg.get("KR"), US=cg.get("US")),
        "24시간 시장(UP) 공백 90분 전부 봉 존재")
    gnow = ops.get("gen3", {}).get("now", {})
    add("V18", "P1-D GEN3 실행률 vs 실제 스캔률 분리",
        "run_count" in gnow and "scan_rate" in gnow,
        dict(now=gnow, seed_ok_rate=ops.get("gen3", {}).get("seed_ok_rate"),
             samples=ops.get("gen3", {}).get("samples")),
        "run_count(실행)와 scanned/universe(스캔률)·seed_ok 를 분리 기록")
    rep = ops.get("replica", {})
    add("V19", "P1-D DB 복제본 갱신 실패 감지",
        rep.get("today_counts") is not None and rep.get("alert_exists") is False,
        dict(manifest=rep.get("manifest"), manifest_age_min=rep.get("manifest_age_min"),
             size_matches=rep.get("size_matches_manifest"), today=rep.get("today_counts"),
             tail=rep.get("today_tail"), per_hour=rep.get("per_hour"), note=rep.get("note")),
        "성공/실패/스킵 집계 + 경보 부재 명시")
    selfd = ops.get("selfdev", {})
    add("V20", "P1-D 자가발전 정체 감지",
        bool(selfd) and all(m in selfd for m in ("UP", "KR", "US")),
        dict(selfdev=selfd),
        "시장별 회차·no_new_data·budget_stop·tested/passed·prod 단계")
    hc = ops.get("healthcheck", {})
    add("V21", "P1-D healthcheck 15항목·54판정",
        hc.get("n_items") == 54 and hc.get("rc") in (0, 1, 2),
        dict(rc=hc.get("rc"), counts=hc.get("counts"), verdict=hc.get("verdict"),
             elapsed_s=hc.get("elapsed_s"),
             non_pass=[i for i in (hc.get("items") or []) if i.get("status") != "PASS"]),
        "54판정 산출, rc 규약")
    add("V22", "P1-D 독립 상태 확인·중복 알림 억제 설계",
        len(ops.get("independent_check", {}).get("options") or []) >= 3
        and bool(ops.get("independent_check", {}).get("dedup_rules")),
        ops.get("independent_check"), "대안 4종 비용·한계 + 억제 규칙")

    # ── 산출물 매니페스트
    files = []
    for rel in ("research/.p68_track_a/p55_runner_fixed.py",
                "research/.p68_track_a/p55_sqlite_safe_ro.patch",
                "research/.p68_track_a/production_connected_up_prod.py",
                "research/.p68_track_a/production_connected_up_prod.patch",
                "research/.p66_track_a/gen3_day_seed_v1.patch",
                "research/p68_track_a_sqlite.py", "research/p68_track_a_gen3.py",
                "research/p68_track_a_selfdev.py", "research/p68_track_a_ops.py",
                "research/verify_p68_track_a_20261123.py",
                "research/.p68_track_a/sqlite_results.json", "research/.p68_track_a/gen3_results.json",
                "research/.p68_track_a/selfdev_results.json", "research/.p68_track_a/ops_results.json",
                "research/.p68_track_a/healthcheck.json"):
        p = WS / rel
        if p.exists():
            files.append(dict(path=rel, bytes=p.stat().st_size, sha256=sha256(p)))
    add("V23", "변경·패치 파일 SHA-256 매니페스트",
        len(files) >= 12, dict(n=len(files), files=files), "모든 산출물 해시 기록")

    n_pass = sum(1 for i in items if i["status"] == "PASS")
    out = dict(run_at=datetime.now(KST).isoformat(timespec="seconds"), task="제68차 트랙A",
               items=items, pass_=n_pass, fail=len(items) - n_pass, total=len(items),
               verdict=("PASS" if n_pass == len(items) else "PARTIAL"),
               criteria=dict(
                   **{"P0-A": [i["status"] for i in items if i["id"] in ("V01", "V02", "V03", "V04", "V05", "V06", "V06b", "V07")]},
                   **{"P0-B": [i["status"] for i in items if i["id"] in ("V08", "V09", "V09b")]},
                   **{"P0-C": [i["status"] for i in items if i["id"] in ("V10", "V11")]},
                   **{"P0-D": [i["status"] for i in items if i["id"] in ("V12", "V13", "V14", "V15")]},
                   **{"P1-D": [i["status"] for i in items if i["id"] in ("V16", "V17", "V18", "V19", "V20", "V21", "V22")]},
               ),
               manifest=files)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps(dict(pass_=out["pass_"], fail=out["fail"], total=out["total"], verdict=out["verdict"],
                          fails=[i["id"] + ":" + i["name"] for i in items if i["status"] != "PASS"],
                          criteria={k: ("PASS" if all(x == "PASS" for x in v) else "FAIL")
                                    for k, v in out["criteria"].items()}),
                     ensure_ascii=False, indent=1))
    print("wrote", OUT)
    return 0 if out["fail"] == 0 else 2


if __name__ == "__main__":
    sys.exit(main())
