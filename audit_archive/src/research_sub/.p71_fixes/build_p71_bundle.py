#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제71차 백데이터 조립 — 로그/원장 실측을 하나의 JSON으로 묶는다.

산출: research/evaluation_summaries/gpt_71st_code_fixes_20261123.json
"""
import json
import sys
from collections import Counter
from pathlib import Path

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import p70_track_b_common as C      # noqa: E402
import p71_ledger_ext as EX         # noqa: E402


def jl(name):
    return C.jload(ROOT / ".p71_fixes" / "logs" / name) or {}


def main():
    con = C.db_open()
    EX.ensure_schema(con)
    led = {
        "predictions": con.execute("select count(*) from predictions").fetchone()[0],
        "predictions_by_source": dict(con.execute("select source, count(*) from predictions group by 1")),
        "outcomes": con.execute("select count(*) from outcomes").fetchone()[0],
        "outcomes_by_horizon": dict(con.execute("select horizon, count(*) from outcomes group by 1")),
        "outcomes_tsl": con.execute("select count(*) from outcomes_tsl").fetchone()[0],
        "status": dict(con.execute("select status, count(*) from prediction_status group by 1")),
        "status_reason_data_stale": dict(con.execute(
            "select reason, count(*) from prediction_status where status='DATA_STALE' group by 1")),
        "history_rows": con.execute("select count(*) from status_history").fetchone()[0],
        "history_dup_groups": con.execute(
            "select count(*) from (select pred_id,horizon,status,reason,at,count(*) c from status_history "
            "group by 1,2,3,4,5 having c>1)").fetchone()[0],
        "pred_touch_rows": con.execute("select count(*) from pred_touch").fetchone()[0],
        "tpsl_touch_class": dict(con.execute("select touch_class, count(*) from outcomes_tsl group by 1")),
        "tpsl_path_status": dict(con.execute("select path_status, count(*) from outcomes_tsl group by 1")),
        "hit5": dict(con.execute("select case when hit5 is null then 'NULL' else cast(hit5 as text) end, "
                                 "count(*) from outcomes group by 1")),
    }
    cur = con.execute(
        "select pred_id,market,symbol,fill_ts,fill_price,tp_thr,sl_thr,tp_ts,sl_ts,touch_class,hit5,"
        "net_pct_close,net_pct_tsl_cons,legacy_tp_first,legacy_sl_first,legacy_hit5 from outcomes_tsl "
        "where changed_touch=1")
    ccols = [d[0] for d in cur.description]
    ch = [dict(zip(ccols, r)) for r in cur.fetchall()]
    # 제71차 코드로 실제 원장에 돌린 LIVE 회차 2회(P1-A 실운영 증거)
    cur = con.execute("select tick_id, market, status, n_pred, n_dup, detail_json, started_at, total_ms "
                     "from ticks order by started_at desc limit 2")
    tcols = [d[0] for d in cur.description]
    live_ticks = [dict(zip(tcols, r)) for r in cur.fetchall()]
    for t in live_ticks:
        try:
            dj = json.loads(t.get("detail_json") or "{}")
            t["retry"] = dj.get("n_retry")
            t["alias"] = dj.get("n_alias")
        except Exception:                              # noqa: BLE001
            pass
        t.pop("detail_json", None)
    con.close()

    recomp = jl("p0a_p1c_recompute.json")
    rs = recomp.get("summary") or {}
    p1a = jl("p1a_history_dedup.json")
    p1b = jl("p1b_state_atomic.json")
    e2e = jl("e2e_pipeline.json")
    e2e2 = jl("e2e_forced_maturity.json")
    p1c = jl("p1c_incomplete_bars.json")
    mig = jl("state_migration.json")
    plan = jl("audit_package_plan.json")
    ver = C.jload(ROOT / "test_results" / "verify_p71_code_fixes_20261123.json") or {}

    out = {
        "meta": {"title": "GPT 제71차 코드결함 4건(P0-A·P1-A·P1-B·P1-C) 수정 및 전수 재계산",
                 "generated_at": C.now_kst(), "directive": "#13594 제71차 2항·4항",
                 "scope": "research/p70_track_b_confirm.py · p70_track_b_live_fast.py · p70_track_b_state.py "
                          "· p70_track_a_common.py(식별규약) + 신규 p71_ledger_ext.py",
                 "boundary": ["운영 수집기·예약(action.md/check.sh) 변경 0",
                              "실거래·자동주문 0 · 동결전략(P1/P2) 무변경",
                              "outcomes(불변) UPDATE/DELETE 0 — 새 필드는 별도 테이블 outcomes_tsl",
                              "외부 전송·GitHub push·업로드 0"]},
        "ledger_state": led,
        "P0A": {
            "defect": "evaluate_one() ④가 `t5 is not None`일 때만 TP/SL을 비교해 TP 이전 손절을 무시",
            "fix": ["모든 진입 이후 봉에서 TP·SL 독립 평가", "첫 발생 순서 보존",
                    "동일봉 동시 발생 → AMBIGUOUS_BOTH + 보수 SL/낙관 TP 별도 필드",
                    "목표 도달과 청산 손익을 분리(종가 보유 수익률과 혼합 금지)"],
            "unit_tests": (C.jload(ROOT / ".p70_track_b" / "p0a_tests.json") or {}),
            "recompute_before": rs.get("before_class"), "recompute_after": rs.get("after_class"),
            "changed_touch_total": rs.get("changed_touch_total"),
            "changed_transitions": rs.get("changed_touch_transitions"),
            "legacy_reproduced": rs.get("legacy_reproduced"),
            "changed_rows": ch,
            "pnl_split": rs.get("pnl_split"),
            "samples": (rs.get("samples") or {}).get("changed", [])[:6],
        },
        "P1A": {
            "defect": "status_history 는 중복 여부와 무관하게 매 회차 INSERT(2예측×4기간×10회 → 80건)",
            "fix": ["최초 삽입 pred_id 에만 최초 상태·이력(원자 선점 pred_status_seed)",
                    "재시도는 pred_touch.touch_count/retry_count 로만 누계",
                    "상태(status,reason) 변경 시에만 이력 1건",
                    "중단·동시 실행 복구: 빠진 (pred,horizon) 만 보충, 선점만 남으면 상태행만 복구",
                    "Track A/B pred_id 규약 통일(canonical_pred_id)"],
            "test": p1a, "live_ticks": live_ticks,
            "ledger_dup_groups": led["history_dup_groups"],
        },
        "P1B": {
            "defect": "save_state() 가 c/o/h/l/tv/n.npy 를 순차 덮어써 SIGKILL 시 세대 혼합 위험",
            "fix": ["세대 임시 디렉터리(.building-*) 전체 기록 + fsync",
                    "배열별 SHA-256·형상·dtype·봉컷오프 기록 후 재검증",
                    "검증 통과분만 gen-<gen> 으로 원자 rename, manifest.json tmp+os.replace 교체",
                    "로드 시 SHA 검증·불완전 세대 자동 복구(복구 기록)",
                    "제70차 레이아웃 호환 로드"],
            "test": p1b,
            "migration": mig.get("by_market"),
        },
        "P1C": {
            "defect": "미완결 봉을 조용히 제외하고 목표 미도달을 0(실패)로 기록",
            "fix": ["5분 격자 전체를 OBSERVED/NO_TRADE/PARTIAL/MISSING/CLOSED 로 분류",
                    "첫 터치 이전 공백 → UNKNOWN_PATH, hit5 NULL(0=실패와 구분)",
                    "종가 확정(CONFIRMED_END)과 경로 완전 관측(COMPLETE_PATH) 분리",
                    "수집소급 한도 내 공백은 DATA_STALE 재시도, 영구 공백만 검열 확정"],
            "now_recompute": {"path_status": rs.get("path_status"), "return_status": rs.get("return_status")},
            "legacy_excluded": (p1c.get("summary") or {}).get("legacy_excluded_rows"),
            "impact": {k: (p1c.get("summary") or {}).get(k) for k in
                       ("legacy_excluded_predictions", "legacy_excluded_sum_bars", "legacy_excluded_by_market",
                        "legacy_excluded_fill_kst_range", "asof_predictions_with_incomplete_path",
                        "asof_unknown_bin_instances", "asof_rows_where_unknown_bin_is_last",
                        "legacy_hit5_false_negative", "r_close_impact", "new_rule_classification",
                        "gap_age_at_confirm_s")},
        },
        "e2e": {"copy_run": e2e, "forced_maturity": e2e2},
        "verify": {"path": "research/test_results/verify_p71_code_fixes_20261123.json",
                   "n_pass": ver.get("n_pass"), "n": ver.get("n"),
                   "fails": [c for c in (ver.get("checks") or []) if not c["pass"]],
                   "ids": [c["id"] for c in (ver.get("checks") or [])]},
        "audit_materials": plan,
    }
    p = ROOT / "evaluation_summaries" / "gpt_71st_code_fixes_20261123.json"
    p.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps({"ledger_state": led, "p0a": {"before": out["P0A"]["recompute_before"],
                                                   "after": out["P0A"]["recompute_after"],
                                                   "changed": out["P0A"]["changed_touch_total"]}},
                     ensure_ascii=False, indent=1))
    print(f"→ {p} ({p.stat().st_size} bytes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
