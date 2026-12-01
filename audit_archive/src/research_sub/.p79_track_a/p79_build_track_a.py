#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 Track A 산출물 빌더 — verify JSON · 백데이터 bundle · 보고서 md.

입력(실측): research/.p79_track_a/out/verify_track_a.json (독립 시험 11종),
            research/.p79_track_a/out/feature_equivalence.json,
            scheduled-actions/🔬-p78-shadow-전진/ (정의·러너·동결버전·원장)
"""
import datetime
import hashlib
import json
import os
import sqlite3
import subprocess
import sys

WS = "<WORKSPACE>"
ACT = f"{WS}/scheduled-actions/🔬-p78-shadow-전진"
WORK = f"{WS}/research/.p79_track_a"
KST = datetime.timezone(datetime.timedelta(hours=9))
NOW = datetime.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def files_under(root, pats=(".py", ".sh", ".md", ".json")):
    out = []
    for dp, _, fns in os.walk(root):
        for fn in sorted(fns):
            if not fn.endswith(pats):
                continue
            p = os.path.join(dp, fn)
            rel = os.path.relpath(p, WS)
            out.append(dict(path=rel, sha256=sha(p), bytes=os.path.getsize(p)))
    return sorted(out, key=lambda x: x["path"])


def ledger_summary(db):
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    d = {}
    d["ticks"] = [dict(zip(("tick_id", "run_at", "market", "round_no", "session_state", "n_symbols",
                            "n_symbols_loaded", "n_symbols_scanned", "n_bars", "n_pattern_candidates",
                            "n_scored", "n_signals", "n_blocked_receipt", "n_blocked_cooldown",
                            "n_blocked_slot", "n_open_evaluated", "n_settled", "n_open_remaining",
                            "n_pending", "n_expired", "elapsed_ms", "note"), r))
                     for r in con.execute(
                         "SELECT tick_id,run_at,market,round_no,session_state,n_symbols,n_symbols_loaded,"
                         "n_symbols_scanned,n_bars,n_pattern_candidates,n_scored,n_signals,"
                         "n_blocked_receipt,n_blocked_cooldown,n_blocked_slot,n_open_evaluated,n_settled,"
                         "n_open_remaining,n_pending,n_expired,elapsed_ms,note FROM ticks "
                         "ORDER BY round_no, market")]
    d["signals"] = [dict(zip(("sig_id", "symbol", "pattern", "score", "threshold", "bar_start_ts",
                              "bar_confirm_ts", "first_received_ts", "calc_done_ts", "sim_entry_ts",
                              "entry_receipt_ts", "entry_px", "entry_delay_sec", "delayed_recovery",
                              "gate", "status", "status_note"), r))
                    for r in con.execute(
                        "SELECT sig_id,symbol,pattern,score,threshold,bar_start_ts,bar_confirm_ts,"
                        "first_received_ts,calc_done_ts,sim_entry_ts,entry_receipt_ts,entry_px,"
                        "entry_delay_sec,delayed_recovery,gate,status,status_note FROM signals "
                        "ORDER BY bar_start_ts")]
    d["exits"] = [dict(zip(("sig_id", "exit_ts", "exit_px", "entry_px", "reason", "hold_min",
                            "net_pct", "net_after_cost", "recomputed_pct", "ambiguous"), r))
                  for r in con.execute("SELECT sig_id,exit_ts,exit_px,entry_px,reason,hold_min,net_pct,"
                                       "net_after_cost,recomputed_pct,ambiguous FROM exits")]
    d["notified"] = [dict(zip(("id", "kind", "market", "sent_at", "attempts"), r))
                     for r in con.execute("SELECT id,kind,market,sent_at,attempts FROM notified")]
    d["cursors"] = [dict(zip(("market", "n", "min_ts", "max_ts"), r)) for r in con.execute(
        "SELECT market,COUNT(*),MIN(last_bar_ts),MAX(last_bar_ts) FROM cursors GROUP BY market")]
    r = con.execute("SELECT MAX(ABS(net_pct-recomputed_pct)) FROM exits").fetchone()
    d["exit_arith_max_abs_diff"] = r[0]
    con.close()
    return d


def main():
    tests = json.load(open(f"{WORK}/out/verify_track_a.json", encoding="utf-8"))
    feq = json.load(open(f"{WORK}/out/feature_equivalence.json", encoding="utf-8"))
    for m, v in feq["markets"].items():
        v["pass_"] = (max(v["feature_keys_over_1e9"].values() or [0.0]) <= 1e-6
                      and v["pattern_flag_mismatch"] == 0)
    led = ledger_summary(f"{ACT}/state/p78_shadow.db")
    vers = [dict(name=os.path.basename(p), sha256=sha(p), path=p)
            for p in sorted(os.path.join(ACT, "runner", "versions", f)
                            for f in os.listdir(f"{ACT}/runner/versions"))]
    action_files = files_under(ACT)
    # check 결과는 미리 저장한 파일을 읽는다(빌더가 check 를 다시 돌려 원장/텔레그램을 건드리지 않도록).
    ct_path = f"{WORK}/out/check_test.json"
    check_test = (json.load(open(ct_path, encoding="utf-8")) if os.path.exists(ct_path)
                  else {"data": {"note": "check 미실행"}})

    test_ids = [t["id"] for t in tests["tests"]]
    verify = {
        "generated_kst": NOW,
        "round": "P79",
        "track": "A",
        "scope": "P78 Shadow 결함 3종(2항 A·B·C) 수정 + 독립 시험 4종 + 미국 정규장 밖 재신호 방지 + "
                 "임시 원장 실제 쓰기 연속 회차 + scheduled-actions/🔬-p78-shadow-전진 배치",
        "env": dict(python=sys.version.split()[0], platform="linux",
                    runner="scheduled-actions/🔬-p78-shadow-전진/runner/p79_shadow.py",
                    frozen_versions=[v["name"] for v in vers]),
        "total": tests["total"] + 1,
        "passed": tests["passed"] + (1 if all(v["pass_"] for v in feq["markets"].values()) else 0),
        "failed": tests["failed"] + (0 if all(v["pass_"] for v in feq["markets"].values()) else 1),
        "tests": tests["tests"],
        "feature_equivalence": feq,
        "test_ids": test_ids + ["F1"],
        "action_definition": {
            "path": "scheduled-actions/🔬-p78-shadow-전진",
            "schedule": "interval 5m",
            "files": action_files,
            "versions": vers,
            "check_sh": dict(quiet_exit=1, alert_exit=2, max_sec_arg=38, timeout=52),
            "register_command": "scheduled-action register scheduled-actions/🔬-p78-shadow-전진 --allow-unproven",
            "register_note": "check 는 항상 quiet(exit 1) 설계이므로 fired 증명이 없다. 등록은 "
                             "`--allow-unproven` 로 하고, 등록 시 실행되는 dry check(exit 1)로 정상 확인한다.",
            "check_test": check_test.get("data", {}),
        },
        "live_ledger": led,
        "limits": [
            "UP 수집기 지연(실측 5~7분)이 진입 유효시간 300초를 넘기면 EXPIRED_NO_FILL 로 정직하게 남는다"
            " (실데이터 R 시험에서 2건, action 원장에서도 1건). 유효시간 상향 여부는 별도 판단 필요.",
            "미국 정규장(09:30-16:00 ET) 밖에는 신규 봉 스캔을 하지 않는다(세션 게이트) — 휴장 회차는 "
            "n_bars=0 정상 회차로 기록된다.",
            "한 회차가 60초 상한에 걸리면 시장별 순환 커서(scan_state)로 다음 회차에 이어서 처리한다"
            " (신호 누락 없음, 지연은 delayed_recovery 로 표기).",
        ],
        "boundary": dict(real_orders=0, collectors_modified=0, frozen_strategy_modified=0,
                         knowledge_db_modified=0, market_db_mode="ro + PRAGMA query_only=ON",
                         writes="action state/ only", telegram=(
                             "신규 예측(슬롯 통과)·신규 확정 청산만, notified(id) 중복 가드, "
                             "머리표 [전진검증 중 · 실험 후보 (비거래)], AI 호출 0")),
    }
    out_v = f"{WS}/research/test_results/verify_p79_track_a_20261123.json"
    json.dump(verify, open(out_v, "w"), ensure_ascii=False, indent=1)

    def cnt(k, key="n_bars"):
        return sum(t[key] for t in led["ticks"] if t["market"] == k)

    bundle = {
        "round": "P79", "track": "A", "generated_kst": NOW,
        "title": "P78 Shadow 결함 3종 수정·독립 검증·실제 쓰기 연속 회차·예약 배치",
        "summary": dict(
            tests_total=verify["total"], tests_passed=verify["passed"], tests_failed=verify["failed"],
            live_rounds={m: sum(1 for t in led["ticks"] if t["market"] == m) for m in ("UP", "KR", "US")},
            live_bars={m: cnt(m) for m in ("UP", "KR", "US")},
            live_signals=len(led["signals"]), live_exits=len(led["exits"]),
            live_notified=len([n for n in led["notified"] if n["sent_at"]]),
            exit_arith_max_abs_diff=led["exit_arith_max_abs_diff"],
            us_session_test=[t for t in tests["tests"] if t["id"] == "S5"][0]["pass_"],
            feature_equivalence_pass=all(v["pass_"] for v in feq["markets"].values()),
        ),
        "defect_fix": {
            "2A_settlement": dict(
                fixed=["PENDING_ENTRY 만 조회 → OPEN 매 회차 재평가",
                       "NOT_MATURED 인데 유한 손익이면 SETTLED → 미성숙은 OPEN 유지, 유효 세션종료/120분에서만 확정",
                       "exits.exit_px 가 진입가로 저장되던 결함 → 실제 청산가(TP가격/SL가격/관측 종가) + 재계산 일치",
                       "동일봉 TP·SL 동시 → AMBIGUOUS_ORDER + 보수 SL(net_alt 병기)"],
                tests=["S1", "S1-DB", "S2", "S3", "S4"]),
            "2B_clock": dict(
                fixed=["5개 시각(bar_start/bar_confirm/first_received/calc_done/sim_entry) 기록",
                       "판단·수신 전에 지나간 시가 금지: receipt∈(calc_done, calc_done+300] 첫 봉만 사용"
                       " (그 봉이 calc_done 이후 시작이면 시가, 이미 시작된 봉이면 수신시각 종가)",
                       "시장 세션 필터 + 시장 수준 세션 게이트 + 커서 + 신선도 4중 방어로 정규장 밖 재신호 차단"],
                tests=["S5"]),
            "2C_repeat": dict(
                fixed=["--state 를 원장 경로로 강제 통일(쓰는 원장=검사하는 원장)",
                       "종목별 커서 이후 신규 확정봉 순차 처리 + delayed_recovery 표기",
                       "시장·전략 3슬롯 + 종목 60분 쿨다운",
                       "sig_id 결정키 + 커서/신호 동일 트랜잭션 + notified 가드 → 중복·재시작 부풀림 0",
                       "시장별 시간 배분 + 순환 커서로 60초 상한 준수"],
                tests=["S6", "S7", "S8", "R"]),
        },
        "tests": tests["tests"],
        "feature_equivalence": feq,
        "action": verify["action_definition"],
        "live_ledger": led,
        "telegram": dict(header="[전진검증 중 · 실험 후보 (비거래)]", dedupe="notified(id) sent_at IS NOT NULL",
                         trigger="new signal(gate=OK) 또는 new exit", silent_rounds="무신호 회차 발송 0",
                         cost="AI 호출 0(파이썬 직송)", test="S9", live_sent=len([n for n in led["notified"] if n["sent_at"]])),
        "boundary": verify["boundary"],
        "limits": verify["limits"],
        "next": ["등록 후 5분 tick 누적: 신규 예측/확정 청산 표본 100건 시점에서 순수익 CI 확인",
                 "UP 수집기 지연이 진입 유효시간(300초)을 넘기는 비율 측정 → 유효시간 정책 별도 승인",
                 "청산 규칙 재설계·선정효과 이질성은 트랙 B 결과와 합쳐 판단"],
        "files": dict(
            report="research/reports/gpt_79th_track_a_20261123.md",
            bundle="research/evaluation_summaries/gpt_79th_track_a_20261123.json",
            verify="research/test_results/verify_p79_track_a_20261123.json",
            action="scheduled-actions/🔬-p78-shadow-전진",
            runner="scheduled-actions/🔬-p78-shadow-전진/runner/p79_shadow.py",
            source_copy="research/.p79_track_a/p79_shadow.py"),
    }
    out_b = f"{WS}/research/evaluation_summaries/gpt_79th_track_a_20261123.json"
    json.dump(bundle, open(out_b, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(dict(verify=out_v, bundle=out_b, summary=bundle["summary"]), ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
