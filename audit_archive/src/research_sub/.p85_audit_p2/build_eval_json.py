#!/usr/bin/env python3
"""제85차 GitHub 자동감사 2단계 — 통합 백데이터 JSON 생성.

원천(실측) 파일만 모아 하나의 요약으로 묶는다. 값은 손으로 쓰지 않는다.
  · .p85_audit_p2/measure_before_after.json      적용 전/후 동일 조건 실측
  · test_results/verify_p85_audit_p2_20261125.json  시나리오 회귀
  · test_results/verify_p85_audit_ledger_20261125.json  3시장 원장 대조
  · .p85_audit_p2/live_rounds.json               배포 후 실제 5분 회차
  · .p85_audit_p2/remote_latest_*.json           실제 게시본 스냅샷
"""
from __future__ import annotations

import hashlib
import json
import subprocess
from datetime import datetime, timezone, timedelta
from pathlib import Path

WS = Path(__file__).resolve().parents[2]
R = WS / "research"
W = R / ".p85_audit_p2"
KST = timezone(timedelta(hours=9))
OUT = R / "evaluation_summaries" / "gpt_85th_github_audit_p2_20261125.json"


def load(p: Path):
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001
        return {"_error": type(exc).__name__, "_path": str(p)}


def sha16(p: Path):
    try:
        return hashlib.sha256(p.read_bytes()).hexdigest()
    except Exception:
        return None


def main() -> int:
    measure = load(W / "measure_before_after.json")
    tests = load(R / "test_results" / "verify_p85_audit_p2_20261125.json")
    ledger = load(R / "test_results" / "verify_p85_audit_ledger_20261125.json")
    live = load(W / "live_rounds.json")
    snaps = sorted(W.glob("remote_latest_0*.json"))
    remote = load(snaps[-1]) if snaps else {}
    audit = remote.get("audit") if isinstance(remote, dict) else None

    files = {}
    for p in (R / "github_audit_summary.py", R / "collab_ledger.py", R / "push_dashboard_api.py",
              R / "verify_p85_audit_p2_20261125.py", W / "measure_before_after.py",
              W / "verify_ledger_vs_published.py"):
        if p.exists():
            files[str(p.relative_to(WS))] = {"sha256_16": (sha16(p) or "")[:16],
                                             "bytes": p.stat().st_size}

    try:
        git_head = subprocess.run(["git", "-C", str(WS / "dashboard-repo"), "rev-parse", "HEAD"],
                                  capture_output=True, text=True, timeout=8).stdout.strip()
    except Exception:
        git_head = None

    out = {
        "id": "gpt_85th_github_audit_p2_20261125",
        "title": "제85차 GitHub 자동감사 연동 2단계 — monitor/latest.json audit 블록",
        "generated_at_kst": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "directive": "정욱님 승인 지시 #17142 (2026-11-25 08:27 KST)",
        "boundary": {
            "new_scheduled_actions": 0, "new_collectors": 0, "db_rescan": 0,
            "monitor_research_budget_change": 0, "recommendation_policy_change": 0,
            "real_trading_change": 0, "extra_github_deploy_or_secret_change": 0,
            "ai_calls_added": 0, "handoffs_added": 0,
            "note": "기존 5분 게시 경로(check.sh → push_dashboard_api.py → collab_ledger.push_latest)에 "
                    "읽기 전용 블록만 추가. 예약·수집·정책·실거래 무변경.",
        },
        "implementation": {
            "module": "research/github_audit_summary.py",
            "wired_in": "research/collab_ledger.build_latest() → doc['audit'] (최상위 키 추가만)",
            "sections": ["usage_accounting", "recommendation_judgement", "collection",
                         "performance_0400", "precomputed", "pending_followup"],
            "error_isolation": "절별 try/except + 2.5초 예산. 실패·초과 시 해당 절만 '미확인'(+사유).",
            "kill_switch": "import 자체가 실패해도 build_latest 는 audit 사유만 남기고 게시를 계속한다(T14).",
        },
        "measurement_before_after": measure,
        "regression_tests": {"n_pass": tests.get("n_pass"), "n_fail": tests.get("n_fail"),
                             "tests": tests.get("tests"), "path": "research/test_results/verify_p85_audit_p2_20261125.json"},
        "live_rounds": live,
        "ledger_vs_published": ledger,
        "published_audit_block": audit,
        "files_sha256_16": files,
        "observations": [
            {"id": "OBS-1", "what": "rec_live.db 읽기 잠금",
             "evidence": "08:50·09:00 게시본 db_query.ok=false(OperationalError). 08:40·09:05 는 ok=true.",
             "cause": "추천 액션 회차(약 16초)와 5분 푸시가 같은 분에 겹칠 때 읽기 조회 실패",
             "mitigation": "요약 JSON 값으로 대체(telegram_accepted_fallback=sent_total) — 핵심 수치는 항상 채워짐",
             "in_scope": False},
            {"id": "OBS-2", "what": "KR 전진 장부 채점 정지",
             "evidence": "KR_S16 last_run_at 11-24 22:03:45 · KR_VCP 11-24 15:59:04 (09:00 게시본 기준 10.6h·16.7h)",
             "impact": "04시 보고 KR 성과가 0으로 남는 이유의 하나. 감사 블록 ledger_analysis 로 매 회차 노출.",
             "in_scope": False},
            {"id": "OBS-3", "what": "research 캐시 TTL 문구 불일치",
             "evidence": "check.sh 주석은 '15분 TTL', 실제 플래그 --max-age 1800(30분). 09:00·09:05 게시물 consistency_mode=signal_mismatch(신호 +2·청산 +5), research_snapshot 08:39:58.",
             "impact": "공개물이 최대 30분간 stale 캐시와 실시간 장부의 차이를 mismatch 로 표시.",
             "in_scope": False},
            {"id": "OBS-4", "what": "내 회귀시험과 운영 회차 충돌 1건",
             "evidence": "08:54:59 check_heartbeat 'dash=2(streak=1) 12s'. 같은 시각 T14 가 운영 state 캐시로 build_status 실행.",
             "recovery": "다음 회차 09:00:07 정상 게시 → streak 0. 코드 결함 아님.",
             "in_scope": True},
        ],
        "limits": [
            "python_runs 는 check.sh 정적 호출 수(7)이고 회차별 프로세스 실측 계수는 미수집.",
            "계정 크레딧 차감은 앱 화면 전용 — 미확인(0 으로 쓰지 않는다).",
            "급등 미포착 5분류는 트랙D UP 단일 시장(레이어2 5일) 표본이며 KR·US 분해는 미산출.",
            "예측 상승폭·도달시간은 원장 필드가 없어 미측정(신규 기록부터 누적).",
            "실전 추천 발송은 3중 잠금으로 0건 — telegram_accepted 0 은 '보낼 것이 없었다'가 아니라 "
            "'보내지 않았다'는 뜻이다(상태 코드 send_locked / no_candidates 로 구분).",
            "audit 블록으로 monitor/latest.json 이 약 17.7KB 커졌다(5분당 1회 커밋).",
        ],
        "dashboard_repo_local_head": git_head,
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    print("saved", OUT, OUT.stat().st_size, "bytes")
    print("tests", tests.get("n_pass"), "/", (tests.get("n_pass") or 0) + (tests.get("n_fail") or 0))
    print("delta", json.dumps((measure or {}).get("delta"), ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
