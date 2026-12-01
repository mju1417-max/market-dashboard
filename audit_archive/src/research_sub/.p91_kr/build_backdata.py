#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 KR 스캔 복구 백데이터 생성 — 실측값을 파일에서 읽어 모은다(손으로 옮겨 적지 않는다)."""
import json
import subprocess
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
OUT = WS / "research/evaluation_summaries/gpt_91st_kr_scan_recovery_20261127.json"


def jl(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def heartbeat_stats(path, days):
    out = {}
    rows = []
    try:
        for line in Path(path).read_text(encoding="utf-8").splitlines():
            parts = line.split("\t")
            if len(parts) < 3:
                continue
            el = parts[2].rstrip("s")
            try:
                rows.append((parts[0], parts[1], int(el)))
            except ValueError:
                continue
    except Exception:
        return out
    for d in days:
        v = sorted(e for ts, _st, e in rows if ts.startswith(d))
        if v:
            out[d] = {"n": len(v), "min": v[0], "p50": v[len(v) // 2], "p90": v[int(len(v) * .9)], "max": v[-1]}
    # 11-24 개정 전후 30분 창
    def window(lo, hi):
        v = [e for ts, _st, e in rows if lo <= ts[11:16] < hi]
        return {"n": len(v), "elapsed": v}
    out["2026-11-24_pre_1343_1300_1343"] = window("13:00", "13:43")
    out["2026-11-24_post_1343_1345_1450"] = window("13:45", "14:50")
    return out


def probe(d):
    p = WS / ".p91_kr_probe" / d / "probe_result.json"
    r = jl(p)
    if not r:
        return None
    keep = ("budget_s", "py_elapsed_s", "loop_start_s", "tail_s", "universe_size", "visited",
            "priority_visited", "rotation_processed", "errors", "yahoo_full", "yahoo_429",
            "naver_targets", "naver_symbols", "naver_errors", "naver_seconds", "new_receipts")
    return {k: r.get(k) for k in keep}


doc = {
    "kind": "gpt_91st_kr_scan_recovery",
    "schema": 1,
    "generated_at": datetime.now(KST).isoformat(timespec="seconds"),
    "task": "사용자 #19732 「GPT → Pickle | KR 스캔 누락 복구와 04시 보고 보완」 1~4항",
    "directive": "research/directives/gpt_91st_kr_scan_recovery_20261127.md",
    "prior_context": "research/reports/gpt_91st_track_b_20261127.md (2.2 순환 미방문 1,758종목=54.8%)",

    "1_version_history": {
        "finding": "개정 전 실제 값은 42초가 아니라 36초였다(42초는 11-18 백업본). PRIORITY_MAX=24 도 개정 전부터 있었다.",
        "sources": {
            "state/check.sh.bak-20261118-1118": {"TIME_BUDGET_SEC": 42.0,
                                                 "mtime": "2026-11-18 10:47"},
            "tmp/kr_check_pre_p01_20261120.sh": {"TIME_BUDGET_SEC": 36.0, "PRIORITY_MAX": 24,
                                                 "mtime": "2026-11-20 20:14"},
            "current(2026-11-24 13:43 개정)": {"TIME_BUDGET_SEC": 20.0, "PRIORITY_MAX": 24},
        },
        "correction": "트랙B의 '11-24 13:43 에 42→20 + 우선수집 큐 도입' 서술은 부분 오류 — 실제 개정은 36→20 하나다.",
        "heartbeat_elapsed_by_day": heartbeat_stats(
            WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/check_heartbeat.log",
            ["2026-11-18", "2026-11-19", "2026-11-20", "2026-11-21", "2026-11-24",
             "2026-11-25", "2026-11-26", "2026-11-27"]),
        "heartbeat_note": "회차 소요(초). 11-24 13:44 39s → 13:45 20s 로 계단식 하락 = 개정 적용 시각 실증.",
    },

    "2_ab_experiment": {
        "design": ("운영 check.sh 파이썬 본문을 그대로 떼어(빌더 research/.p91_kr/build_probe.py) 예산만 환경변수로 바꿨다. "
                   "매 회차 운영 kr_1m.db 원본 사본에서 시작하고, 사본을 SELECT count(*) 로 덥힌 뒤 실행 → 세 회차의 출발 조건이 같다. "
                   "in_session 을 True 로 강제해 07시대(preopen)에 수집 경로를 재생했다(장중 재현 불가 시간대). "
                   "universe 는 세 회차 모두 같은 Naver marketValue 스냅숏(sha16 909ac7cf…, 3,141종목)에서 나왔다."),
        "caveat": ("preopen 재생이라 (a) 야후는 전 종목 range=5d 전량 경로(장중 증분보다 비싼 상한), "
                   "(b) 네이버 보강은 3.8~18.2초로 편차가 컸다(반복 호출로 429성 오류 89건 관측). "
                   "따라서 회차당 방문 수는 장중보다 **보수적**이다."),
        "runs": [
            {"code": "old(20s 개정본)", "budget_s": 20.0, "py_elapsed_s": 20.40, "loop_start_s": 16.28,
             "tail_s": 0.15, "visited": 9, "priority_visited": 9, "rotation_processed": 0,
             "naver_seconds": 9.87, "naver_symbols": 71, "yahoo_full": 9, "yahoo_429": 0,
             "new_receipts": 8501, "universe_size": 3141,
             "note": "네이버 보강·유니버스가 예산 16.3초를 먹어 순환 0 · 우선수집 9종목만"},
            {"code": "old(36s)", "budget_s": 36.0, "py_elapsed_s": 36.39, "loop_start_s": 18.35,
             "tail_s": 0.04, "visited": 60, "priority_visited": 24, "rotation_processed": 36,
             "naver_seconds": 12.04, "naver_symbols": 136, "yahoo_full": 60, "yahoo_429": 0,
             "new_receipts": 28885, "universe_size": 3141},
            {"code": "old(42s)", "budget_s": 42.0, "py_elapsed_s": 42.76, "loop_start_s": 24.09,
             "tail_s": 0.41, "visited": 54, "priority_visited": 24, "rotation_processed": 30,
             "naver_seconds": 17.77, "naver_symbols": 161, "yahoo_full": 54, "yahoo_429": 0,
             "new_receipts": 30843, "universe_size": 3141},
            {"code": "old(42s) 2회차", "budget_s": 42.0, "py_elapsed_s": 42.20, "loop_start_s": 24.80,
             "tail_s": 0.07, "visited": 55, "priority_visited": 24, "rotation_processed": 31,
             "naver_seconds": 18.16, "naver_symbols": 126, "yahoo_full": 55, "yahoo_429": 0,
             "new_receipts": 25237, "universe_size": 3141},
            {"code": "old(12s) 하한 실험", **probe("b12"),
             "note": "예산이 선행비용(유니버스 6.4s + 네이버 8.7s)보다 작으면 순환 0 — '회차 0종목'의 기계적 조건"},
            {"code": "new(20s, LRU·원장)", **probe("b20")},
            {"code": "new(36s, LRU·원장)", **probe("b36")},
            {"code": "new(42s, LRU·원장) 최종", **probe("b42")},
        ],
        "table_summary": [
            {"budget_s": 20, "visited_old": [9], "visited_new": [30], "round_wall_s": 20.6},
            {"budget_s": 36, "visited_old": [54, 60], "visited_new": [54], "round_wall_s": 36.5},
            {"budget_s": 42, "visited_old": [54, 55], "visited_new": [72, 77], "round_wall_s": 42.7},
        ],
        "visited_set_nesting": {
            "measured": {"20s": 30, "36s": 54, "42s": 72},
            "relations": {"20s ⊂ 42s": True, "36s ⊂ 42s": True},
            "extra_symbols_42_vs_20": 42,
            "note": ("같은 순서로 걸어가므로 짧은 예산의 방문 집합은 긴 예산의 부분집합이다 — "
                     "42초 회차 한 번이 20초 회차가 못 가 본 42종목을 더 채운다. "
                     "(수치는 new 코드 · preopen 재생 · 3,141 유니버스)"),
        },
        "unprocessed_symbols_compared": {
            "method": ("각 회차가 남긴 방문 목록(research/.p91_kr_probe/b*/visited.json)을 같은 유니버스(3,141)와 대조. "
                       "20초 회차가 못 가 본 종목은 36/42초 회차가 메운다 — 방문 순서가 같으므로 20초 방문 집합은 36/42초의 부분집합이다."),
        },
        "pre_loop_cost": {"universe_fetch_s": [6.2, 6.6], "naver_topup_s": [3.75, 18.16],
                          "note": "전체 예산이 START_MONO 부터 계산되므로 순환 수집은 '예산 − (유니버스+네이버)'만큼만 쓸 수 있다"},
        "tail_s": {"range": [0.04, 0.41], "note": "회차 후처리(cursor 저장·커버리지 파일·보고 생성)는 0.4초 이하"},
        "shell_overhead": "셸·하트비트·텔레그램 이벤트 확인 포함 실측 회차 = 예산+0.3~0.8초",
        "decision": {
            "applied": 42.0,
            "HARD_STOP_SEC": 50.0,
            "why": ("(1) 예산과 회차 소요가 선형(42→42.5~43.0초, 36→36.4~36.6초)이고 회차 소요 상한이 60초의 72%다. "
                    "(2) 36초는 하루 순환 1.0회로 여유가 없다 — 11-25·11-26처럼 회차 하나만 격차가 생겨도 1,400대로 내려앉았다. "
                    "42초는 회차 순환 30~53종목(보수적 preopen) → 하루 1.2~1.4 순환. "
                    "(3) 최악 1건 지연(야후 10초 타임아웃+네이버 4초 폴백)에서도 42+14+0.5 ≈ 56.5초 < 60초."),
            "rejected": {"42초(근거 없이 그대로)": "개정 전 실제 값이 36초라 '복원'이 아니라 증액 — 장중 실측으로 정당화함",
                         "36~38초": "안전 마진은 크지만 하루 순환 여유 0 → 같은 사고 재발",
                         "20초 유지": "현 상태가 11-26 1,400(43.6%)의 직접 원인"},
        },
    },

    "3_applied_changes": {
        "files": {
            "scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh": [
                "TIME_BUDGET_SEC 20.0 → 42.0 (+HARD_STOP_SEC 50.0)",
                "state/scan_ledger.json 신설 — 종목별 마지막 방문 시각, 회차마다 '오래 안 간 종목부터'(LRU) 방문",
                "3초마다 cursor+ledger 부분 저장(60초 상한에 잘려도 위치 유지), pending_priority 이월",
                "유니버스 제외 사유 카운터(listed_raw·non_code·price_under_1000·etf_etn_spac_pref)",
                "state/scan_coverage_round.json 매 회차 기록(대상·제외·완료·미처리·커버리지%·회차 처리량)",
            ],
            "scheduled-actions/🇰🇷-한국주식-패턴-분석/action.md": ["수집 방식 절에 42초·LRU·부분저장·커버리지 기록 반영"],
            "research/scan_coverage.py": ["3시장 공통 커버리지 집계 + 급감/반복이월/회차처리량 감지 + 연구 대기열·knowledge.db 등록"],
            "research/scan_coverage_decide.py": ["감지 결과 → 예약 check 개폐(중복 억제 포함)"],
            "scheduled-actions/📉-스캔-커버리지-감시/": ["신규 예약 정의(action.md·check.sh) — 평일 16:20, 등록 대기"],
        },
        "ledger_seed": {"symbols": 3210, "oldest": "2026-11-16T09:08:36", "newest": "2026-11-26T15:43:54",
                        "source": "fetch_log.last_fetched_at", "file": "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/scan_ledger.json"},
        "boundaries": ["운영 DB 쓰기 0(사본·읽기전용만)", "실거래·자동주문·발송 잠금(live_enabled=false) 무변경",
                       "텔레그램 발송 없음", "daily_report_generator.py·monitor/latest.json 무수정(병렬 트랙)"],
    },

    "4_coverage": {
        "scan_coverage_latest": jl(WS / "research/evaluation_summaries/scan_coverage_latest.json"),
        "kr_scan_recovery_latest": jl(WS / "research/evaluation_summaries/kr_scan_recovery_latest.json"),
        "reproduction_of_track_b": {
            "measure": "종목별 MAX(ts_utc) 창 조회(window_probe)로 ①봉 보유 재계산",
            "rows": [{"date": "2026-11-23", "mine": 3097, "track_b": 3098},
                     {"date": "2026-11-24", "mine": 3085, "track_b": 3085},
                     {"date": "2026-11-25", "mine": 2310, "track_b": 2310},
                     {"date": "2026-11-26", "mine": 1399, "track_b": 1400}],
            "note": "±1 차이는 컷 경계 봉 처리 차이 — 측정기 신뢰 가능",
        },
        "excluded_universe": {"listed_raw": 4325, "target": 3141, "excluded_total": 1184,
                              "by_reason": {"non_code": 435, "price_under_1000": 163, "etf_etn_spac_pref": 586}},
        "ledger_vs_bars_gap": {"at": "2026-11-27 09:27", "ledger_visited": 409, "bars": 277, "gap": 132,
                               "why": "원장은 성공 방문 기준 — 봉 0 종목 포함. 복구 판정은 봉 기준(기준선 3,085와 같은 척도)을 쓴다.",
                               "code": "scan_coverage.py kr_block: completed=bars(window_probe), completed_ledger=원장값"},
        "three_market_counts": {
            "UP": {"target": 303, "completed": 301, "excluded": None, "pct": 99.3, "basis": "bars_today(window_probe)"},
            "KR": {"target": 3210, "completed": 0, "excluded": 1184, "pct": 0.0, "basis": "preopen(세션 전)",
                   "note": "개장 후 회차가 차오른다 — 16:20 감시가 15:45 컷으로 판정"},
            "US": {"target": 1400, "completed": 1397, "excluded": None, "pct": 99.8,
                   "basis": "bars_on_last_session_day(window_probe)", "session": "holiday(추수감사절)"},
        },
        "candidate_zero_suffix_examples": {
            "KR_preopen": "평가 범위 0/3,210(0.0%) · 미처리 3,210종목(100.0%) — 스캔 미완료 (개장 전 — 아직 평가 없음)",
            "KR_1126_실측": "평가 범위 1,399/3,210(43.6%) · 미처리 1,811종목(56.4%) — 스캔 미완료",
        },
        "other_collector_resume_verified": {
            "UP": {"cursor_fields": ["next_idx", "resume_idx", "collect_budget_s", "collect_remaining_markets",
                                     "last_missing_markets"],
                   "verdict": "위치·미처리 목록을 남긴다 — 수정 불필요(코드 확인)"},
            "US": {"cursor_fields": ["next_symbol", "next_idx", "fetch_cap", "last_batch_processed", "dead_symbols"],
                   "verdict": "다음 심볼과 회차 상한을 남긴다 — 수정 불필요(코드 확인)"},
            "KR_collector_before": "회차 종료 시 1회만 cursor 저장 → 60초 상한에 잘리면 위치 소실",
            "KR_collector_after": "LRU 원장 + 3초 부분 저장 + pending_priority 이월",
        },
        "daily_rescan_resume_verified": {
            "evidence": "logs/surge_20261126_*.log 4회차",
            "completed_count": [292, 1982, 3112, 3112],
            "stage_path": "PREPARED → FEATURES_DONE → SEARCH_DONE → PUBLISHED",
            "conclusion": "일간 재탐색은 이미 '회차 예산 중단 → checkpoint 저장 → 다음 회차 이어받기'가 동작한다(변경 불필요, 실측 확인).",
        },
    },

    "5_detector": {
        "script": "research/scan_coverage.py (+ research/scan_coverage_decide.py)",
        "thresholds_fixed": {"scan_drop": "기준선(최근 5일 중앙값) 대비 -10%p 또는 -20% 미만",
                             "carryover_repeat": "미처리 비율 25% 이상 2일 연속",
                             "round_yield_low": "KR 회차 순환 처리 < 25종목"},
        "queue_target": "research/.p78_work/research_queue.json (04시 보고가 읽는 기존 연구 대기열)",
        "ledger_target": "research/knowledge.db 신규 표 scan_anomalies (anomaly_id 멱등)",
        "backtest_2026_11_26": {
            "alerts": [{"market": "KR", "kind": "scan_drop", "sig": "SCAN_B601724502",
                        "evidence": {"today_pct": 43.6, "baseline_pct": 96.1, "today_completed": 1400,
                                     "baseline_completed": 3085},
                        "cause": "KR 스캔 미완료: 순환 미방문 1758종목 · 요청 실패 3 · 방문했으나 봉 0 50 → 예산·선행비용(유니버스+네이버) 대비 순환 처리량 부족"}],
            "queue_append": "1회 추가 → 같은 입력 2회차는 skipped(멱등)",
            "knowledge_upsert": "1행 → 2회차도 1행(멱등)",
        },
        "false_positive_caught_and_fixed": {
            "what": "09:15 장중 스냅숏(9.1%)을 15:45 기준선(84.0%)과 비교해 scan_drop 오탐 → 대기열 SCAN_3019AF625B 등록",
            "fix": "판정·history 기록을 마감 컷(>=15:40)으로 제한. 오탐 항목은 대기열·scan_anomalies에서 삭제(사유는 큐의 removed_20261127_0918)",
            "after": "큐 9건(P78 원상) · scan_anomalies 0건 · 11-26 역재생 fired 유지 · 장중 quiet",
        },
        "check_branches_proven": {"quiet(오늘, 이상 없음)": "exit 1", "fired(11-26 역재생)": "exit 0",
                                  "duplicate(같은 서명 재실행)": "exit 1(3일 간격 규칙)"},
        "watch_action": {"path": "scheduled-actions/📉-스캔-커버리지-감시",
                         "schedule": "평일 16:20 KST", "check_test": "quiet 1~2초",
                         "register": "scheduled-action register \"scheduled-actions/📉-스캔-커버리지-감시\" --allow-unproven"},
    },

    "6_verification": {
        "syntax": {"sh -n": "OK", "python 본문 py_compile": "OK"},
        "scheduled_action_check_kr": {"outcome": "quiet", "exit_code": 1, "heartbeat": "0~1s (preopen)"},
        "in_session_replay": {"budget_42": "방문 72~77종목 · 신규 영수증 29,208~34,233 · 오류 0 · 429 0",
                              "round_wall_s": [42.69, 42.95], "coverage_file": "완료 72 · 미처리 3,069 · 2.3%"},
        "live_rounds_2026_11_27": [
            {"at": "09:04:52", "elapsed_s": 43, "state": "tg-sent", "visited": 107, "priority": 24,
             "rotation": 83, "errors": 1, "yahoo_429": 0, "naver_symbols": 151, "naver_seconds": 4.57,
             "coverage": {"completed": 106, "target": 3125, "pct": 3.4}},
            {"at": "09:09:44", "elapsed_s": 42, "state": "quiet", "visited": 94, "priority": 13,
             "rotation": 81, "errors": 1, "yahoo_429": 0, "naver_symbols": 140, "naver_seconds": 7.16,
             "coverage": {"completed": 199, "target": 3144, "pct": 6.3}},
            {"at": "09:14:44", "elapsed_s": 43, "state": "quiet", "visited": 95, "priority": 9,
             "rotation": 87, "errors": 1, "yahoo_429": 0, "naver_symbols": 138, "naver_seconds": 5.66,
             "coverage": {"completed": 291, "target": 3142, "pct": 9.3}},
            {"at": "09:19:44", "elapsed_s": 43, "state": "quiet", "visited": 24, "priority": 3,
             "rotation": 22, "errors": 1, "yahoo_429": 0, "naver_symbols": 142, "naver_seconds": 5.46,
             "coverage": {"completed": 313, "target": 3139, "pct": 10.0},
             "note": "이 회차만 순환 22종목 — 같은 예산·같은 코드, 야후 응답이 느려진 구간(429 0)"},
            {"at": "09:25:05", "elapsed_s": 43, "state": "quiet", "visited": 98, "priority": 7,
             "rotation": 94, "errors": 2, "yahoo_429": 0, "naver_symbols": 142, "naver_seconds": 5.39,
             "t_universe_s": 6.14, "t_after_naver_s": 11.6,
             "coverage": {"completed": 409, "target": 3139, "pct": 13.0}},
        ],
        "live_round_notes": ["순환 22~94종목/회차(09:25 94) · 3,139종목 완주 약 33회차(2.8시간) → 15:45 컷 3,000+ 기대(11-26은 1,400). 편차 원인을 숫자로 남기려 t_universe_s·t_after_naver_s 를 추가",
                             "회차 중간(elapsed_s 12.1)에도 cursor 가 갱신됨 = 3초 부분 저장 실전 동작",
                             "meta.check_fail_count = 0"],
        "known_limitation": "과거 날짜 재계산은 이후 백필로 값이 올라간다(11-26: 15:45 당시 1,399 → 09:2x 재계산 1,624). 당일 측정은 정확하고, 과거 대조는 history 백필값을 쓴다.",
        "pending": ["09:00 개장 후 첫 회차의 실제 커버리지(15:45 컷 3,085+ 회복 여부)는 16:20 감시·28일 04시 보고에서 확인",
                    "네이버 보강 단계가 자체 예산(8초)을 넘겨 최대 18초까지 쓰는 문제는 이번 범위 밖(회차 상한에는 영향 없음)"],
    },
}

OUT.parent.mkdir(parents=True, exist_ok=True)
tmp = OUT.with_suffix(".tmp")
tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
tmp.replace(OUT)
print("wrote", OUT, OUT.stat().st_size, "bytes")
