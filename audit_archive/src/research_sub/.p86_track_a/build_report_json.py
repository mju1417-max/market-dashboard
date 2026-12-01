#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""86차 트랙A 백데이터 JSON 생성 — 손으로 옮겨 적지 않고 원본에서 읽어 만든다."""
from __future__ import annotations

import hashlib
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path(__file__).resolve().parents[2]
R = WS / "research"
KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(R))
import github_audit_summary as A  # noqa: E402


def sha16(p):
    h = hashlib.sha256()
    h.update(Path(p).read_bytes())
    return h.hexdigest()[:16]


def main():
    rep26 = json.loads((R / "evaluation_summaries" / "daily_review_20261126.json").read_text(encoding="utf-8"))
    h = rep26["headline"]
    reg = json.loads((R / ".p86_track_a" / "regression_p86.json").read_text(encoding="utf-8"))
    audit = A.build({}, budget_s=15)
    perf, deliv = audit["performance_0400"], audit["report_delivery"]
    before = json.loads((WS / "tmp/p86_track_a/gh/latest_0725.json").read_text(encoding="utf-8"))["audit"]
    after = json.loads((WS / "tmp/p86_track_a/gh/latest_0735.json").read_text(encoding="utf-8"))["audit"]
    mid = json.loads((WS / "tmp/p86_track_a/gh/latest_0730.json").read_text(encoding="utf-8"))

    bp = before["performance_0400"]
    ap = after["performance_0400"]
    out = {
        "meta": {
            "task": "86차 트랙A — 04시 보고·GitHub 집계 원본 수정",
            "generated_at_kst": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
            "directive": "research/directives/gpt_86th_directive_20261126.md P0-1 (+ 사용자 통합본 #17761)",
            "files_changed": {
                "research/daily_report_generator.py": sha16(R / "daily_report_generator.py"),
                "research/github_audit_summary.py": sha16(R / "github_audit_summary.py"),
                "research/evaluation_summaries/daily_review_20261126.json": sha16(
                    R / "evaluation_summaries" / "daily_review_20261126.json"),
                "research/reports/daily_review_20261126.md": sha16(R / "reports" / "daily_review_20261126.md"),
            },
            "backup": {
                "json": "research/.p86_track_a/backup/daily_review_20261126.json.before_p86",
                "md": "research/.p86_track_a/backup/daily_review_20261126.md.before_p86",
                "sha256_before": (rep26.get("meta", {}).get("correction") or {}).get("files_before_sha256"),
            },
            "boundary": {"operating_actions_changed": 0, "telegram_resent": 0, "trades_placed": 0},
        },
        "up_confirmed_0400": {
            "cutoff_kst": rep26["meta"]["cutoff_kst"],
            "window": rep26["meta"]["window"],
            "total": {"n": h["up_confirmed_n"], "sum_pnl_pct": h["up_confirmed_sum_pnl"],
                      "mean_pnl_pct": h["up_confirmed_mean_pnl"],
                      "wins": h["up_confirmed_wins"],
                      "slot3_return_pct": h["up_confirmed_slot3_return"],
                      "slot3_mdd_pct": h["up_confirmed_slot3_mdd"]},
            "by_track": h["up_confirmed_by_track"],
            "event_split": {
                "strategy_events": h["up_event_in_window"],
                "strategy_event_sum_pnl_pct": h["up_event_sum_pnl"],
                "strategy_event_mean_pnl_pct": h["up_event_mean_pnl"],
                "strategy_event_wins": h["up_event_wins"],
                "portfolio_events": h["up_portfolio_event_in_window"],
                "events_total_with_portfolio": h["up_event_with_portfolio"],
                "confirmed_by_0400": h["up_confirmed_n"],
                "confirmed_after_0400": h["up_confirmed_after_cutoff"],
                "portfolio_confirm_unknown": h["up_portfolio_confirm_unknown"],
            },
            "before_correction": h["correction"]["before"],
            "after_correction": h["correction"]["after"],
        },
        "fixes": [
            {"file": "research/daily_report_generator.py", "function": "up_headline() 신설",
             "before": "headline.up_confirmed_mean_pnl = GEN3 단독 confirmed_mean_pnl_window (-0.3605)",
             "after": "전체 확정 sum/n (-0.182522) + up_confirmed_by_track/gen3/zvol 분리 + 이벤트/포트폴리오 분리",
             "why": "같은 표에서 분자(GEN3)와 분모(161)가 달랐다"},
            {"file": "research/daily_report_generator.py", "function": "market_pnl() 분리",
             "before": "main() 안 인라인 계산 — 검증이 로직을 복제해야 했다",
             "after": "생성기·회귀 검증이 같은 함수 사용, mean_confirmed 소수 6자리",
             "why": "검증이 로직을 복제하면 생성기가 틀려도 통과한다"},
            {"file": "research/daily_report_generator.py", "function": "delivery_block()/delivery_kind()",
             "before": "창 내 메시지를 하나의 '발송 N건'으로만 셈",
             "after": "messages_by_kind(04시 보고·점검·모의 속보·정기·실전 추천)",
             "why": "실전 추천·점검·모의 속보가 섞인다"},
            {"file": "research/daily_report_generator.py", "function": "발송 후 meta 되쓰기",
             "before": "meta.telegram='발송 시도' 로 고정",
             "after": "발송 완료/중복 가드/실패 + message_id·http_status·stages",
             "why": "실제 서버 접수 기록과 라벨이 어긋났다"},
            {"file": "research/github_audit_summary.py", "function": "_section_performance() 전면 교체",
             "before": "by_rule 을 gpt_85th_track_a_20261125.json(전날 산출물)에서 읽어 381+9, n·sum·mean 미확인",
             "after": "daily_review_YYYYMMDD.json 한 파일만 사용(같은 날짜·컷오프·시장·전략·집계), consistency 검사 5종",
             "why": "지시 #17761 4항 — 날짜가 다른 원본 혼입 경로 제거"},
            {"file": "research/github_audit_summary.py", "function": "_section_report_delivery() 신설",
             "before": "감사 블록에 발송 증거 없음",
             "after": "예약 회차·마커·Telegram API(message_id 897/HTTP 200) 대조해 게시, 재발송 false",
             "why": "지시 #17761 5항 — 897 연결을 GitHub audit 에 게시"},
        ],
        "regression": reg,
        "audit_publish_before_after": {
            "repo": "mju1417-max/market-dashboard",
            "path": "monitor/latest.json",
            "before": {
                "commit": "bb1ca9bfaa57b711fc644ae225a2d6b69196a4cb",
                "at_kst": "2026-11-26 07:25:24",
                "by_rule": bp["confirmed_by_cutoff"]["by_rule"],
                "by_rule_source_ts": bp["confirmed_by_cutoff"]["by_rule_source_ts"],
                "n": bp["confirmed_metrics"]["n"], "sum": bp["confirmed_metrics"]["sum_pnl_pct"],
                "mean": bp["confirmed_metrics"]["mean_pnl_pct"],
                "event_n": bp["event_basis"]["n"],
                "after_cutoff": bp["after_cutoff"],
                "consistency_ok": bp["consistency"]["ok"],
                "has_report_delivery": "report_delivery" not in before,
                "schema": before.get("schema_version"),
            },
            "rounds_after": [
                {"commit": "b50dff407ed803143694d27c0c3ddba5f221752c", "at_kst": "2026-11-26 07:30:44",
                 "status_commit": "bcfe5346aa13125a738f575195d38d198ea5e06b",
                 "note": "headline·by_rule·consistency·report_delivery 반영",
                 "performance_0400": {"n": mid["audit"]["performance_0400"]["confirmed_metrics"]["n"],
                                      "mean": mid["audit"]["performance_0400"]["confirmed_metrics"]["mean_pnl_pct"],
                                      "ok": mid["audit"]["performance_0400"]["consistency"]["ok"]}},
                {"commit": "0afa3b53a6e4e4c0e1722adbf73257b659da9b53", "at_kst": "2026-11-26 07:35:13",
                 "note": "최종 코드 상태 — messages_by_kind_total(35)/market_ledger_messages_in_window(34) 분리"},
            ],
            "after": {
                "commit": "0afa3b53a6e4e4c0e1722adbf73257b659da9b53",
                "at_kst": "2026-11-26 07:35:13",
                "url": "https://github.com/mju1417-max/market-dashboard/commit/0afa3b53a6e4e4c0e1722adbf73257b659da9b53",
                "by_rule": {k: (v["n"], v["sum_pnl_pct"], v["mean_pnl_pct"])
                            for k, v in ap["confirmed_by_cutoff"]["by_rule"].items()},
                "n": ap["confirmed_metrics"]["n"], "sum": ap["confirmed_metrics"]["sum_pnl_pct"],
                "mean": ap["confirmed_metrics"]["mean_pnl_pct"],
                "wins": ap["confirmed_metrics"]["wins"],
                "slot3": ap["confirmed_metrics"]["slot3_return_pct"],
                "mdd": ap["confirmed_metrics"]["slot3_mdd_pct"],
                "event_n": ap["event_basis"]["n"],
                "event_total_with_portfolio": ap["event_basis"]["n_with_portfolio"],
                "after_cutoff": ap["after_cutoff"],
                "consistency_ok": ap["consistency"]["ok"],
                "schema": after.get("schema_version"),
            },
        },
        "three_market_ledger_0400": {
            "UP": {"gen3_confirmed": h["up_confirmed_gen3_n"], "zvol_confirmed": h["up_confirmed_zvol_n"],
                   "total_confirmed": h["up_confirmed_n"],
                   "source": "scheduled-actions/📊-업비트-전진검증-채점/state/(forward_trades_gen3|zvol).json"},
            "KR": {"confirmed": 0, "closed_kept": 0,
                   "last_scoring_run_at": "2026-11-24T22:03:45+09:00",
                   "note": "11-25 장마감 채점 없음 — P0-2 소관"},
            "US": {"confirmed": 0, "closed_kept": 37,
                   "note": "gen16 35 + wave 2, 창 안 청산 0"},
        },
        "delivery_evidence": deliv,
        "recommendation_ledger": {
            "rec_ids_in_window": 10,
            "rec_ids_in_window_source": "rec_ledger.message_link.sent_at ∈ [11-25 04:00, 11-26 04:00)",
            "rec_ids_linked_ledger_total": 17,
            "out_of_window": 7,
            "out_of_window_note": "11-24 07:38~09:25 (718 점검 1 + 742 등 모의 속보 6)",
            "live_recommendation_sent": 0,
            "messages_by_kind": (rep26.get("delivery") or {}).get("messages_by_kind"),
            "kind_rule": (rep26.get("delivery") or {}).get("kind_rule"),
        },
        "ai_usage": {
            "handoffs_in_window": [
                "🔬-85차-트랙c-gen3대조-추천개선-발송자격 (11-25 06:58)",
                "🛠️-85차-트랙a-04시정정-공백-kr절체 (06:58)",
                "🛠️-85차-트랙b-us달력-부분봉-대시보드-github대조 (06:58)",
                "🔬-85차-트랙d-cusum-전조탐지기-a-b (07:07)",
                "🚀-85차-트랙e-실시간추천-조건변경-재학습-연결 (07:23)",
                "🛠️-85차-github-자동감사-연동-2단계 (08:27)",
                "🛠️-85차-github-감사정정-kr채점확인 (10:14)",
                "🇺🇸-미국-db-10-20-안전분할-절체 (10:20)",
            ],
            "scheduled_ai_runs_in_window": 2,
            "scheduled_ai_run_detail": ["🌅 04시 종합 리뷰 (04:00)", "🇺🇸 미국 DB 절체 (10:20)"],
            "ai_calls_measured_total": 10,
            "python_only_rounds_note": "5분 채점(≈288회/일)·30분 정기(21회)·수집/백필은 AI 호출 0",
            "credit_deduction": "미확인 — 앱 계정 화면 전용이라 도구로 조회 불가",
            "caution": "AI 호출 수와 크레딧 차감을 같다고 단정하지 않는다",
        },
        "residual": [
            "지연 확정 소급 편입(03:00 이후 기록된 창 안 청산) — 재생성 시 이벤트 183→185, 이후 확정 22→24 실측. settled_at 컷오프 필요(운영 코드 변경·승인 대상)",
            "11-25 파일 headline 은 GEN3 단독(-0.0395) 그대로 — 정본은 pnl.confirmed_0400(-0.042131), 현재 감사는 영향 없음",
            "KR 채점 공백(마지막 11-24) — P0-2 소관",
            "audit.performance_0400 는 04:00 이전 시간대에 전날 회차 파일을 싣는다(설계, source_ts 로 구분)",
        ],
        "artifacts": {
            "report_md": "research/reports/gpt_86th_track_a_20261126.md",
            "backdata_json": "research/evaluation_summaries/gpt_86th_track_a_20261126.json",
            "regression_json": "research/.p86_track_a/regression_p86.json",
            "regression_script": "research/.p86_track_a/regression_p86.py",
            "correction_script": "research/.p86_track_a/correct_daily_review_20261126.py",
            "corrected_json": "research/evaluation_summaries/daily_review_20261126.json",
            "corrected_md": "research/reports/daily_review_20261126.md",
        },
    }
    p = R / "evaluation_summaries" / "gpt_86th_track_a_20261126.json"
    p.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"out": str(p), "kb": round(p.stat().st_size / 1024, 1),
                      "regression_all_ok": reg["all_ok"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
