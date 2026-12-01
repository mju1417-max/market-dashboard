#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p85_track_e/build_e_summary.py — 제85차 트랙E 백데이터(JSON) 생성기.

읽기 전용: 운영 원장(액션 state/rec_live.db)과 검증 결과 JSON만 읽어
`research/evaluation_summaries/gpt_85th_track_e_20261125.json`을 만든다.
"""
from __future__ import annotations

import json
import sqlite3
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("<WORKSPACE>")
KST = timezone(timedelta(hours=9))
DB = ROOT / "scheduled-actions" / "🚀-실시간-추천-발송-연결" / "state" / "rec_live.db"
STATE = DB.parent
OUT = ROOT / "research" / "evaluation_summaries" / "gpt_85th_track_e_20261125.json"
E2E = ROOT / "research" / ".p85_track_e" / "lifecycle_e2e.json"
VERIFY = ROOT / "research" / "test_results" / "verify_p85_track_e_20261125.json"
RELEARN = STATE / "relearn_export.json"


def main():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    q = con.execute
    since = "2026-11-25T07:30:00"
    doc = {}
    doc["meta"] = {
        "track": "85차 트랙E", "issue": "#16933 1~5항",
        "generated_at": datetime.now(KST).isoformat(timespec="seconds"),
        "db": str(DB), "db_mode": "ro",
        "boundary": "실거래·자동주문·D70c·투자금 변경 0 / 운영 텔레그램 실발송 0 / 승인 기준 변경 0",
    }
    doc["conclusions"] = [
        ["1", "후보 기록", "종목명·코드, first_received_ts, 전략 버전, 판단 근거, 검토 가격 범위, 유효시간이 "
                          "후보 1건마다 원장에 남는다(85차 후보 119건 전부).", "EXECUTED"],
        ["2", "준비/자격 분리", "readiness(READY 40·WAITING 79)와 eligibility(자격 0)를 별도 판정. "
                             "자격 미충족 시 11개 조건별 차단 사유를 gate_eval 에 남긴다.", "VERIFIED"],
        ["3", "동일 rec_id 조건변경·철회", "4개 트리거(가격 이탈·상승 근거 약화·하락 위험·데이터 노후)+유효시간 만료. "
                                        "실제 발송된 추천만 알림, 미발송은 내부 기록만. 실데이터 1건(골렘) 발생.", "VERIFIED"],
        ["4", "판단/발송 이중 평가", "판단 시각·발송 시각 각각의 진입 가능가·가정 체결가·지연·비용차감 모의손익·"
                                 "실제 상승·급등·미체결·만료를 dual_time_eval 에 저장(78건).", "VERIFIED"],
        ["5", "실패 6분류·놓친 급등", "6분류 누적 76건(전부 백필, 실시간 0) · 놓친 급등 483사건 귀속. "
                                  "재학습 내보내기 JSON 생성(연구 전용, 자동 적용 금지).", "VERIFIED"],
        ["6", "생애주기 종단", "후보 발견→기준 통과→대기열→모의 서버접수→조건 변경→철회→결과 확정을 "
                            "동일 rec_id 로 연결한 회귀 25/25 PASS.", "VERIFIED"],
        ["7", "실제 예약 회차 연결", "5분 회차 액션을 준비·검증(8회차, 1.6~19.7초). 04시용 시장별 1줄 요약을 "
                                 "state/rec_daily_status.json 으로 생성. 등록은 메인 판단 대기.", "PREPARED"],
        ["8", "실전 발송", "3중 잠금( live_enabled·승인 버전·시장 enabled+게이트 11조건 ) 모두 잠김 → 발송 0. "
                         "트랙C 판정대로 3시장 모두 자격 미달.", "BLOCKED(설계대로)"],
    ]

    doc["candidate_record"] = {
        "n_candidates_85th": q("SELECT COUNT(*) FROM recommendation WHERE recommend_ts>=?", (1795559400,)).fetchone()[0],
        "by_market": dict(q("SELECT market,COUNT(*) FROM recommendation WHERE recommend_ts>=? GROUP BY 1",
                            (1795559400,)).fetchall()),
        "by_tier": dict(q("SELECT tier,COUNT(*) FROM recommendation WHERE recommend_ts>=? GROUP BY 1",
                          (1795559400,)).fetchall()),
        "fields": {
            "symbol_name_item": q("SELECT COUNT(DISTINCT rec_id) FROM rec_item WHERE item_key='symbol_name' "
                                  "AND COALESCE(value,text_value) IS NOT NULL").fetchone()[0],
            "first_received_ts_item": q("SELECT COUNT(DISTINCT rec_id) FROM rec_item WHERE item_key='first_received_ts' "
                                        "AND value IS NOT NULL").fetchone()[0],
            "entry_zone_item": q("SELECT COUNT(DISTINCT rec_id) FROM rec_item WHERE item_key='entry_zone_low' "
                                 "AND value IS NOT NULL").fetchone()[0],
            "valid_sec_item": q("SELECT COUNT(DISTINCT rec_id) FROM rec_item WHERE item_key='valid_sec'").fetchone()[0],
            "rationale_item": q("SELECT COUNT(DISTINCT rec_id) FROM rec_item WHERE item_key='rationale'").fetchone()[0],
        },
        "example": dict(zip(("rec_id", "symbol", "name", "tier", "tier_reason", "first_received_ts",
                             "observed_price", "zone_low", "zone_high", "valid_until", "rationale"),
                            q("SELECT r.rec_id, r.symbol, s.symbol_name, r.tier, r.tier_reason, s.first_received_ts,"
                              " s.observed_px,"
                              " (SELECT value FROM rec_item WHERE rec_id=r.rec_id AND item_key='entry_zone_low'),"
                              " (SELECT value FROM rec_item WHERE rec_id=r.rec_id AND item_key='entry_zone_high'),"
                              " s.valid_until,"
                              " (SELECT COALESCE(value,text_value) FROM rec_item WHERE rec_id=r.rec_id AND item_key='rationale')"
                              " FROM recommendation r JOIN rec_state s ON s.rec_id=r.rec_id"
                              " WHERE r.data_provenance='prospective_shadow' ORDER BY r.recommend_ts DESC LIMIT 1")
                            .fetchone())),
    }

    ce = Counter()
    for (f,) in q("SELECT failing FROM gate_eval WHERE at>=?", (since,)):
        for k in (f or "").split(","):
            if k:
                ce[k] += 1
    doc["readiness_eligibility"] = {
        "readiness": dict(q("SELECT state,COUNT(*) FROM rec_readiness GROUP BY 1").fetchall()),
        "readiness_by_strategy": dict(q("SELECT strategy||'/'||state,COUNT(*) FROM rec_readiness GROUP BY 1").fetchall()),
        "eligibility_true": q("SELECT COUNT(*) FROM gate_eval WHERE at>=? AND eligible=1", (since,)).fetchone()[0],
        "gate_failing_counts": dict(ce.most_common()),
        "gate_required": json.loads((ROOT / "research" / ".p84_track_b" / "rec_send_gate.json")
                                    .read_text(encoding="utf-8")).get("required"),
        "live_lock": {"live_enabled": False, "approved": [],
                      "markets_enabled": {"UP": False, "KR": False, "US": False}},
    }

    doc["condition_events"] = {
        "triggers": ["① 가격 검토 범위 이탈", "② 상승 근거 약화(판단 시점 60분 수익률 대비 -2%p 또는 -5% 이하)",
                     "③ 하락 위험 증가(손절 절반 도달=변경, 손절 도달=철회)", "④ 데이터 노후(허용 절반=변경, 초과=철회)",
                     "⑤ 유효시간 경과(철회)"],
        "precedence": "유효시간 > 하락 위험 > 가격 범위 > 데이터 노후 > 상승 근거 약화",
        "visibility_rule": "원 추천이 실제 발송(SERVER_ACCEPTED/CONFIRMED + message_id)된 경우에만 사용자 알림. "
                           "미발송 후보는 내부 이벤트만(visible_to_user=0).",
        "cooldown_sec": 600,
        "events": [dict(zip(("rec_id", "kind", "reason", "visible", "at"),
                            r)) for r in q("SELECT rec_id,event_kind,reason_code,visible_to_user,at "
                                           "FROM rec_event ORDER BY event_id")],
        "real_example": dict(zip(("rec_id", "symbol", "reason", "last_px", "zone", "message", "visible"),
                                 (lambda r: (r[0], r[1], r[2], r[3], r[4], r[5], r[6]))(
                                     q("SELECT e.rec_id, s.symbol, e.reason_code, s.last_px||'', "
                                       "s.zone_low||'-'||s.zone_high, COALESCE(e.message_kind,'없음'), e.visible_to_user"
                                       " FROM rec_event e JOIN rec_state s ON s.rec_id=e.rec_id "
                                       "ORDER BY e.event_id DESC LIMIT 1").fetchone()))),
    }

    dual = {}
    for prov in ("prospective", "backfill"):
        r = q("SELECT COUNT(*),SUM(judged_fillable),SUM(sent_fillable),SUM(unfilled),SUM(expired) "
              "FROM dual_time_eval WHERE provenance=?", (prov,)).fetchone()
        dual[prov] = dict(n=r[0], judged_fillable=r[1], sent_fillable=r[2], unfilled=r[3], expired=r[4])
    doc["dual_time"] = {
        "basis": "판단=전략 decision epoch, 발송=서버 접수 시각. 가격은 시장 1분봉(당시 관측 가능 봉).",
        "settle_basis_counts": dict(q("SELECT settle_basis,COUNT(*) FROM dual_time_eval GROUP BY 1").fetchall()),
        "by_provenance": dual,
        "example": dict(zip(("rec_id", "judged_fillable", "sent_fillable", "judged_fill_px", "judged_pnl_pct",
                             "actual_max_pct", "settle_basis", "detail"),
                            q("SELECT rec_id,judged_fillable,sent_fillable,judged_fill_px,judged_pnl_pct,"
                              "actual_max_pct,settle_basis,detail_json FROM dual_time_eval "
                              "WHERE provenance='prospective' ORDER BY at DESC LIMIT 1").fetchone())),
        "formula": "가정 체결가 = 유효창 안에서 검토 범위에 닿은 첫 봉의 시가(범위 밖이면 범위 경계), "
                   "모의손익 = (보유기간 종료 종가/체결가-1)*100 - 왕복비용bp/100.",
    }

    fcl = q("SELECT class_code,is_backfill,COUNT(*) FROM failure_class GROUP BY 1,2").fetchall()
    doc["failure_6class"] = {
        "classes": ["종목 선택", "수집 지연", "발송 지연", "가격 이탈·미체결", "진입 후 반전", "청산 판단"],
        "definition": {
            "수집 지연": "신호 대비 최초 수신 지연 >120초",
            "발송 지연": "판단→발송 지연 >300초, 또는 판단 시각엔 체결 가능했으나 발송 시각엔 불가",
            "가격 이탈·미체결": "검토 범위에 닿지 못함/장부 미체결",
            "청산 판단": "목표 도달(mfe≥목표) 후 실현이 목표의 절반 미만(반납)",
            "진입 후 반전": "상승 후 손실 전환(고점≥목표 절반 또는 손절 도달)",
            "종목 선택": "상승 없이 손실(고점<목표 절반, 손절 미도달)",
        },
        "counts": [dict(class_code=c, scope=("backfill" if b else "realtime"), n=n) for c, b, n in fcl],
        "realtime_total": sum(n for _c, b, n in fcl if not b),
        "backfill_total": sum(n for _c, b, n in fcl if b),
        "rule": "백필(is_backfill=1)은 재학습 입력으로만 쓰고 실시간 포착·발송 실적에 소급 계상하지 않는다.",
    }

    ms = q("SELECT market,class_code,COUNT(*) FROM missed_surge WHERE captured=0 GROUP BY 1,2").fetchall()
    doc["missed_surges"] = {
        "window": "최근 24시간(수집 시각 기준)",
        "source": "3시장 surge_patterns.json 고유 사건(같은 종목 30분 병합)",
        "total": q("SELECT COUNT(*) FROM missed_surge").fetchone()[0],
        "captured": q("SELECT COUNT(*) FROM missed_surge WHERE captured=1").fetchone()[0],
        "by_market_class": [dict(market=m, class_code=c, n=n) for m, c, n in ms],
        "attribution": {
            "추천 없음+수신 기록 없음": "종목 선택(감시 대상 아님)",
            "추천 없음+수신 공백>허용": "수집 지연",
            "추천 있음+게이트 차단": "발송 지연(gate_blocked=1)",
            "추천 있음+발송됨": "포착",
        },
        "limit": "급등 감지 로그의 사건 정의(30분 병합)에 의존하며, 미수집 종목은 '종목 선택'으로 귀속된다.",
    }

    rl = json.loads(RELEARN.read_text(encoding="utf-8")) if RELEARN.exists() else {}
    import hashlib
    rl_sha = (hashlib.sha256(RELEARN.read_bytes()).hexdigest() if RELEARN.exists() else None)
    doc["relearn"] = {
        "path": str(RELEARN), "sha256": rl_sha,
        "scope": rl.get("scope"),
        "failure_by_class": rl.get("failure_by_class"),
        "candidate_actions": rl.get("candidate_actions"),
        "note": "개선 후보는 실행 지시가 아니라 **검증 대기 후보**다. 독립 전진검증 통과 전에는 적용하지 않는다.",
    }

    e2e = json.loads(E2E.read_text(encoding="utf-8")) if E2E.exists() else {}
    doc["lifecycle_e2e"] = {
        "passed": e2e.get("passed"), "total": e2e.get("total"), "all_pass": e2e.get("all_pass"),
        "checks": [dict(name=c["name"], ok=c["ok"]) for c in e2e.get("checks") or []],
        "mock_sent": e2e.get("mock_sent"), "tmp": e2e.get("tmp"),
    }

    rounds = []
    for r in q("SELECT round_id,at,trigger,send_mode,status,n_candidates,n_ready,n_eligible,n_sent,"
               "n_changed,n_retracted,elapsed_ms FROM scheduled_round ORDER BY round_id"):
        rounds.append(dict(zip(("round_id", "at", "trigger", "send_mode", "status", "n_candidates",
                                "n_ready", "n_eligible", "n_sent", "n_changed", "n_retracted",
                                "elapsed_ms"), r)))
    ds = json.loads((STATE / "rec_daily_status.json").read_text(encoding="utf-8")) \
        if (STATE / "rec_daily_status.json").exists() else {}
    doc["scheduled_round"] = {
        "action_path": "scheduled-actions/🚀-실시간-추천-발송-연결",
        "registered": False,
        "register_command": "scheduled-action register 'scheduled-actions/🚀-실시간-추천-발송-연결'",
        "schedule": "interval 5m (check.sh, AI 호출 0)",
        "rounds": rounds,
        "totals": {"rounds": len(rounds), "candidates": sum(r["n_candidates"] for r in rounds),
                   "ready": sum(r["n_ready"] for r in rounds),
                   "eligible": sum(r["n_eligible"] for r in rounds),
                   "sent": sum(r["n_sent"] for r in rounds),
                   "elapsed_ms_min": min((r["elapsed_ms"] for r in rounds), default=None),
                   "elapsed_ms_max": max((r["elapsed_ms"] for r in rounds), default=None)},
        "daily_status": {"json": str(STATE / "rec_daily_status.json"),
                         "md": str(STATE / "rec_daily_status.md"),
                         "one_lines": ds.get("one_lines"),
                         "categories": {"보낼 종목 없음": "분석 정상·실시간 후보 0",
                                        "분석 공백": "원장 정체/판독 불가(DATA_GAP)",
                                        "발송 비활성·실패": "후보·자격은 있으나 발송 꺼짐/실패"}},
        "note": ("수동 검증 회차 2건(manual_verify·manual_verify2)은 규칙 수정 전 기록이다. 회차 1의 "
                 "n_retracted=40은 백필 후보 만료 이벤트였고 규칙 수정 후 삭제했다(사용자 알림 0)."),
    }

    doc["boundaries"] = {
        "production_tg_send": 0, "production_ledger_fingerprint":
            __import__("sys").path.insert(0, str(ROOT / "research")) or
            __import__("rec_pipeline").production_ledger_fingerprint(),
        "live_orders": 0, "d70c_changed": False, "capital_changed": False,
        "strategy_rules_changed": False, "approval_thresholds_changed": False,
        "read_only_sources": ["전진 장부 5개", "1분봉 DB 3개(mode=ro)", "급등 감지 로그 3개",
                              "텔레그램 발송 원장"],
    }
    ver = json.loads(VERIFY.read_text(encoding="utf-8")) if VERIFY.exists() else {}
    doc["verification"] = {"path": str(VERIFY), "passed": ver.get("passed"), "total": ver.get("total"),
                           "all_pass": ver.get("all_pass"),
                           "checks": [dict(name=c["name"], ok=c["ok"]) for c in ver.get("checks") or []]}
    doc["files_sha256"] = ver.get("sha256") or {}
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"out": str(OUT), "bytes": OUT.stat().st_size}, ensure_ascii=False))


if __name__ == "__main__":
    main()
