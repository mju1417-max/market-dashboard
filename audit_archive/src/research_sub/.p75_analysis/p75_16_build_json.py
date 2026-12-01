#!/usr/bin/env python3
"""P75 16단계 — 백데이터(existing_data_deep_analysis_20261123.json) 조립."""
import json, os
from datetime import datetime, timezone, timedelta

OUT = "<WORKSPACE>/research/.p75_analysis/out"
DST = "<WORKSPACE>/research/evaluation_summaries/existing_data_deep_analysis_20261123.json"
KST = timezone(timedelta(hours=9))


def L(n):
    p = f"{OUT}/{n}"
    return json.load(open(p)) if os.path.exists(p) else None


cov, cova = L("coverage.json"), L("coverage_archive.json")
decomp, deep, ab = L("decomp.json"), L("deep.json"), L("ab.json")
groups, miss, disc = L("groups.json"), L("miss_analysis.json"), L("disc_econ.json")
recall, alert_ab = L("recall_summary.json"), L("alert_hour_ab.json")
audit = json.load(open("<WORKSPACE>/research/.p76_inbox/outputs/p62_audit.json"))
monitor = L("monitor_audit.json")
shadow = json.load(open("<WORKSPACE>/research/.p75_analysis/p76_shadow_run.json"))
ledger_meta = L("ledger_meta.json")

bundle = {
    "meta": {
        "title": "전시장 기존전략·급등사건 성패분해 & 동일표본 A/B 심층분석 (P75/P76 통합)",
        "built_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "sources_read_only": [
            "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
            "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
            "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
            "research/.p64_long_data/day/*.parquet (90일 공식 1분봉 아카이브)",
            "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_{gen2,gen3,zvol}.json",
            "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_{kr_s16,kr_vcp}.json",
            "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_{gen16,wave}.json",
            "scheduled-actions/🔬-up-shadow-수신정렬-연구/state/{live,v16}_signals.jsonl",
            "research/.p62_causal/executed_ledger.json · blocked_ledger.csv",
            "research/.p61_track_a/frozen_watch_p61.json (동결 WATCH 모델)",
        ],
        "boundaries": dict(operational_change=0, trading=0, orders=0, reservations_modified=0,
                           db_writes_to_sources=0, analysis_mode="sqlite mode=ro + PRAGMA query_only=ON"),
        "definitions": {
            "surge_event": "같은 거래블록(간격 60분 초과 분리) 안에서 시각 t 이후 30분 이내 봉만 사용, "
                           "max(high)/close[t]-1 ≥ 5%, 창 내 봉 ≥5개·창 거래대금 ≥ 유동성 하한, "
                           "종목별 60분 쿨다운 그리디",
            "liquidity_floor": {"UP": "1,000,000 KRW", "KR": "100,000,000 KRW", "US": "1,000,000 USD"},
            "cost": {"basic": "원장 기록 왕복 0.2%", "conservative": "왕복 1.0%(p62 보수형과 동일)"},
            "recall_match": "사건 t 기준 -15분~+5분 내 동일 종목 신호 존재",
        },
    },
    "section_1_coverage": {
        "markets": cov, "archive_90d": cova,
        "ledger_inventory": ledger_meta,
    },
    "section_2_strategy_pnl": {
        "forward_tracks": {k: {"n_closed": v["n_closed"], "basic": v["basic"], "conservative": v["conservative"],
                               "topk": v["topk"]} for k, v in decomp["ledger"].items()},
        "forward_all": decomp["ledger_ALL"],
        "p62_frozen": decomp["p62"],
        "gen3_deep": deep["gen3"],
        "gen3_delay": deep["delay"],
        "gen3_cells": deep["cells"],
        "exit_contrib": deep["exits"],
    },
    "section_3_recall": {
        "recall_at_k": recall,
        "alert_budget_econ": disc["alert_econ"],
        "alert_hour_ab": alert_ab,
        "three_groups": groups,
        "missing_structure": miss,
        "public_monitor_mismatch": {
            "dashboard_snapshot_at": "2026-11-20T19:42:17+09:00",
            "dashboard_surges_ge5": 655,
            "measured_up_surges_ge5": cov["UP"]["events"],
            "dashboard_forward_closed": 329,
            "measured_forward_closed_now": sum(v["n_closed"] for v in decomp["ledger"].values()),
            "note": "공개 대시보드 수치는 분모로 사용 불가(시점·정의 불일치). 본 보고서는 1분봉 DB 직접 산출만 사용.",
        },
    },
    "section_4_discriminants": {
        "auc_ranked": disc["discriminants"], "ranked_keys": disc["ranked_keys"],
        "conclusion": "AUC 0.45~0.52 — 승패를 가르는 단일 결정변수 없음. 최대 이탈 변수도 rng_comp 0.454·ret_30 0.456·turnover 0.460.",
    },
    "section_5_ab": ab,
    "section_6_forward_state": {
        "tracks": {k: {"n_closed": v["n_closed"], "n_open": v["n_open"], "n_pending": v["n_pending"],
                       "stats": v["stats"]} for k, v in ledger_meta.items()},
        "shadow": shadow,
    },
    "p76_package": {
        "unittest": {"ran": 14, "ok": 14, "command": "PYTHONPATH=research/.p76_inbox python3 -m unittest discover -s research/.p76_inbox/tests -v"},
        "p62_audit": audit,
        "monitor_audit": monitor,
        "files": ["research/.p76_inbox/outputs/p62_audit.json", "research/.p76_inbox/outputs/p62_audit.md",
                  "research/.p76_inbox/outputs/up_export_manifest.json", "research/.p76_inbox/outputs/up_1m_2d.csv"],
        "sqlite_ro_export": {m: json.load(open(f"<WORKSPACE>/research/.p76_inbox/outputs/{m}_export_manifest.json"))
                             for m in ("up", "KR", "US")},
        "shadow_registration": {
            "command": "<WORKSPACE>/.venv_research/bin/python <WORKSPACE>/research/.p75_analysis/p76_pwatch50_shadow.py",
            "registered_by_this_task": False,
            "runtime_sec": 8,
            "writes": ["research/.p75_analysis/p76_shadow.db", "research/.p75_analysis/p76_shadow_run.json"],
            "idempotent": True,
        },
    },
    "corrections_found": [
        {"id": "C1", "target": "급등 사건 정의", "before": "다음 30봉(개수) 창",
         "problem": "봉이 성긴 종목에서 30봉이 수 시간을 덮어 가짜 사건 생성(예: KRW-IOTA 43.6→43.6인데 +35%)",
         "after": "시각 기준 30분 창 + 창 내 봉 ≥5 + 거래대금 하한",
         "effect": "UP 2,067→1,242 / KR 4,667→2,066 / US 3,597→985 / 아카이브 11,904→8,169"},
        {"id": "C2", "target": "event_recall 절단", "before": "bars CSV 전 구간을 분모로 사용",
         "problem": "알림 원장이 없는 구간의 사건이 미포착으로 과대 계상",
         "after": "첫 알림+5분 ~ 마지막 알림 구간만 분모", "effect": "live3 +5% 5.5%→45.5%(11건), v16 17.3%→17.4%"},
        {"id": "C3", "target": "p_watch 시점 정렬", "before": "5분 틱 = signal_epoch//300*300",
         "problem": "1분 신호봉을 5분 틱으로 내림 정렬하면 조인이 어긋나 103/542만 매칭",
         "after": "정렬키 명시(tick_pw)", "effect": "542/542 매칭, p_watch≥0.1022 27건"},
    ],
    "blocked": [
        "KR·US 장중 실수신 영수증 알림 스트림 부재 → 사건 단위 Recall@K 산출 불가(전략 신호는 있으나 수신시각 기록 없음)",
        "최신 공개 monitor JSON 미제공(로컬 대시보드 스냅샷은 2026-11-20 19:42) → 대시보드 분모 최신성 검증 불가",
        "호가·체결 깊이 원장 부재 → 진입가능률·슬리피지 실측 불가(0.2%/1.0% 두 비용 가정으로 대체)",
        "p62 후보 887건 전체 행(차단 69 포함)의 특징 텐서는 npz 내부 형식 → 본 분석은 체결 403건 기준",
    ],
}
os.makedirs(os.path.dirname(DST), exist_ok=True)
json.dump(bundle, open(DST, "w"), ensure_ascii=False, indent=1)
print("written", DST, os.path.getsize(DST))
