#!/usr/bin/env python3
"""82차 트랙B 백데이터 생성 — research/evaluation_summaries/gpt_82nd_track_b_20261124.json

보고서의 표·수치를 그대로 담는다(보고서와 1:1 대조 가능). 모든 값은 실측 스냅샷 또는
검증 파일(verify_p82_track_b_20261124.json)에서 온다.
"""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RK = WS / "research"
TB = RK / ".p82_track_b"
KST = timezone(timedelta(hours=9))
OUT = RK / "evaluation_summaries/gpt_82nd_track_b_20261124.json"


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default if default is not None else {}


def p78_block():
    db = WS / "scheduled-actions/🔬-p78-shadow-전진/state/p78_shadow.db"
    c = sqlite3.connect("file:%s?mode=ro" % db, uri=True)
    c.row_factory = sqlite3.Row
    rows = [dict(r) for r in c.execute(
        "select sig_id,exit_ts,reason,net_after_cost,origin,settled_at from exits")]
    # 04시 보고의 P78 블록은 **UP 원장 6건**이었다(수동 4 + 예약 2, 둘 다 UP).
    #   US는 ANVS(04:14)·IREN(04:44)부터가 04:04 이후 사건 → 다음 구간으로 분리한다.
    def mkt(r):
        parts = str(r["sig_id"]).split("|")
        return parts[1] if len(parts) > 1 else "?"

    pre = [r for r in rows if mkt(r) == "UP"]
    post = [r for r in rows if mkt(r) != "UP"]
    def agg(sel):
        n = len(sel)
        s = sum(float(r["net_after_cost"]) for r in sel)
        return dict(n=n, sum_pct=round(s, 4), avg_pct=round(s / n, 4) if n else None,
                    symbols=[r["sig_id"].split("|")[2] for r in sel],
                    reasons=[r["reason"] for r in sel])
    by_origin = {}
    for o in ("manual_test", "scheduled_auto"):
        by_origin[o] = agg([r for r in pre if r["origin"] == o])
    notes = [dict(r) for r in c.execute(
        "select msg_id,ts,n_signals,n_exits,n_expired,api_ok from notify_log order by ts")]
    pre_notes = [r for r in notes if r["ts"] < "2026-11-24 04:00"]
    c.close()
    return {
        "window": "P78 가동(2026-11-23 22:28)~04:30 보고 시각 · UP 6건(수동 4·예약 2)",
        "us_split": "US는 ANVS(04:14:16)·IREN(04:44:36)·CBRS·MPT·CNDT = 다음 구간",
        "marginal_note": "예약 2건의 settled_at 은 04:04:07(보고 생성 직전 회차)",
        "settled_before_0400": agg(pre),
        "by_origin": by_origin,
        "settled_after_0400_next_window": agg(post),
        "notify_log_before_0400": {"messages": len(pre_notes),
                                   "signal_rows": sum(int(r["n_signals"] or 0) for r in pre_notes),
                                   "expired_rows": sum(int(r["n_expired"] or 0) for r in pre_notes),
                                   "server_fail": sum(1 for r in pre_notes if not r["api_ok"]),
                                   "note": "04시 보고의 '알림 10건'은 이 로그로 재현되지 않음(정의 고정 필요)"},
        "anvs_iren": {"excluded_from_0400": True,
                      "reason": "청산 04:14:16·04:44:36 — 04:04 이후 사건",
                      "next_window": True},
        "fill_basis": "BAR_MOCK (분봉 가정 체결)",
    }


def outage_block():
    acts = {}
    for hb in (WS / "scheduled-actions").glob("*/state/check_heartbeat.log"):
        ts = [l[:19] for l in hb.read_text(errors="replace").splitlines()
              if l[:19].startswith("2026-11-24")]
        if not ts:
            continue
        gap = None
        for a, b in zip(ts, ts[1:]):
            da = datetime.strptime(a, "%Y-%m-%d %H:%M:%S")
            db = datetime.strptime(b, "%Y-%m-%d %H:%M:%S")
            if (db - da).total_seconds() > 900:
                gap = dict(last_before=a, first_after=b, minutes=int((db - da).total_seconds() / 60))
        if gap:
            acts[hb.parent.parent.name] = gap
    gaps = [g["minutes"] for g in acts.values()]
    return {"per_action": acts,
            "gap_range_min": [min(gaps), max(gaps)] if gaps else None,
            "verdict": {"ai_calls_in_gap": 0, "quota_deduction": "미확인(플랫폼 API 미제공)",
                        "quiet_check_after_exhaustion": "불가(실측 — 7개 액션 전부 실행 없음)"},
            "survival_options": [
                {"id": "A", "name": "GitHub Actions cron", "cost_usd": "0(공개 저장소) / 비공개는 5분 주기 8,640분·월(무료 2,000분 초과)",
                 "needs": "저장소 쓰기 + TELEGRAM_BOT_TOKEN/CHAT_ID 시크릿", "note": "플랫폼 1분봉 DB를 못 쓰므로 외부 수집 필요"},
                {"id": "B", "name": "최저가 VPS cron", "cost_usd": "월 4~6달러", "needs": "SSH·(선택)도메인",
                 "note": "완전 독립·지연 없음, 데이터는 별도 저장 → 원장 합치기 필요"},
                {"id": "C", "name": "플랫폼 유지+백필", "cost_usd": "0", "needs": "없음",
                 "note": "생존 불가(3시간 공백은 영구 손실)"}]}


def usage_block():
    since = datetime(2026, 11, 24, 4, 0, tzinfo=KST).timestamp()
    quiet, per = 0, {}
    for hb in (WS / "scheduled-actions").glob("*/state/check_heartbeat.log"):
        for l in hb.read_text(errors="replace").splitlines():
            try:
                t = datetime.strptime(l[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST).timestamp()
            except ValueError:
                continue
            if t >= since:
                quiet += 1
                per[hb.parent.parent.name] = per.get(hb.parent.parent.name, 0) + 1
    runs = []
    for d in (WS / "scheduled-actions").glob("*/runs/*"):
        try:
            if d.stat().st_mtime >= since:
                runs.append({"at": datetime.fromtimestamp(d.stat().st_mtime, KST).strftime("%H:%M"),
                             "action": d.parent.parent.name})
        except OSError:
            pass
    ho = []
    for d in (WS / "handoffs").iterdir():
        try:
            if d.stat().st_mtime >= since:
                ho.append({"at": datetime.fromtimestamp(d.stat().st_mtime, KST).strftime("%H:%M"),
                           "name": d.name})
        except OSError:
            pass
    sends = 0
    for led in (WS / "scheduled-actions").glob("*/state/telegram_delivery.jsonl"):
        for line in led.read_text(encoding="utf-8", errors="replace").splitlines():
            try:
                if json.loads(line).get("ok"):
                    sends += 1
            except Exception:
                continue
    return {
        "period": "2026-11-24 04:00~07:50 KST",
        "daily_reset_kst": "04:00(정욱님 규칙, 플랫폼 API 미제공)",
        "remaining_user_reported_pct": 50,
        "per_task_deduction": "미확인(플랫폼이 작업별 차감량을 노출하지 않음)",
        "quiet_python_rounds": {"n": quiet, "by_action": per, "cost_won": 0},
        "ai_scheduled_runs": {"n": len(runs), "items": runs},
        "ai_handoffs": {"n": len(ho), "items": sorted(ho, key=lambda x: x["at"])},
        "telegram_sends_server_accepted": sends,
        "dedupe_actions": [
            "30분 보고 message_id: 프록시 재계산 → 원장 1회 기록",
            "자가발전: 정상 회차 no_new_data 로 재평가 반복 제거",
            "04시 보고: Python 집계(.daily_review_*/) 재사용 + AI 1회 검수·발송",
        ],
        "no_usage_watchdog_action_added": True,
    }


def main():
    verify = load(RK / "test_results/verify_p82_track_b_20261124.json")
    gen3 = load(TB / "gen3_exit_audit.json")
    corr = load(TB / "report_correction.json")
    mig = load(TB / "migrate_applied.json")
    out = {
        "brief": "82차 트랙B — UP 원장 보존·청산가 정체·자가발전 패치·텔레그램 message_id·04시 정정·크레딧 추적",
        "generated_at": datetime.now(KST).isoformat(timespec="seconds"),
        "snapshot_kst": "2026-11-24 07:25~07:50",
        "status_8stage": {
            "up_closed_archive": ["CODE_CHANGED", "PRODUCTION_DEPLOYED", "EXECUTION_VERIFIED"],
            "gen3_exit_price": ["HISTORICAL_EVALUATED"],
            "auto_researcher": ["CODE_CHANGED", "PRODUCTION_DEPLOYED", "EXECUTION_VERIFIED"],
            "telegram_message_id": ["CODE_CHANGED", "PRODUCTION_DEPLOYED", "EXECUTION_VERIFIED"],
            "report_correction": ["HISTORICAL_EVALUATED"],
            "credit_outage": ["DIAGNOSED"],
            "improvement_validated": [],
        },
        "up_ledger": {
            "patch": "research/forward_tracker.py CLOSED_KEEP 절단 → truncate_closed() 단일화 + 아카이브",
            "archive_path": "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_closed_archive.jsonl",
            "archive": (verify.get("ledger") or {}).get("archive"),
            "reconcile": (verify.get("ledger") or {}).get("reconcile"),
            "migration": (verify.get("ledger") or {}).get("migration"),
            "migration_report_gen3": next((t for t in (mig.get("tracks") or [])
                                           if t.get("track") == "UPBIT_GEN3"), None),
            "recovery_source": "research/evaluation_summaries/gpt_forward_failure_learning_20261121.json (ledger_16, 593행)",
            "recovery_validation": {"compared_ids": 303, "identical": 303, "differs": 0},
            "pre_patch_unrecovered": {"n": 0, "reason": "개별 ID 전부 복원 가능"},
            "tests": (verify.get("tests") or {}).get("ft_archive"),
        },
        "gen3_exit_audit": {
            "n_settled": gen3.get("summary", {}).get("n_settled"),
            "buckets": {k: gen3.get("summary", {}).get(k) for k in
                        ("AT_OR_AFTER_MATURITY", "EARLY_<=5min", "EARLY_>5min")},
            "price_states": gen3.get("price_states"),
            "recompute": gen3.get("recompute"),
            "available_at_settle": gen3.get("available_at_settle"),
            "fillability": gen3.get("fillability"),
            "policy": {"GEN3": "TP/SL 50%/50%(사실상 미사용) · 120분 시간청산 전용 · 왕복 0.2%",
                       "P78": "TP 2% / SL 1.5% / 60분(별도 원장)"},
            "compared_to_report": {"report_n": 570, "report_early": 457, "report_over5min": 189},
        },
        "auto_researcher": {
            "patches_applied": ["watermarks: TEXT min/max + 형식 검사·캐시 + CAST 폴백",
                                "check.sh: 평가 우선 회차(34s/46s/timeout 50)"],
            "patch_rejected": {"name": "ar_watermarks_devhash.patch layer-0(행수·최대시각 단락)",
                               "reason": "행 수·최대시각이 그대로인 값 정정을 놓친다(시험 T6a). 기존 Layer-1 지문이 이미 18특징 합계로 정정을 탐지(T5b)"},
            "streak_ended": {"last_completed_before": "2026-11-23 02:08",
                             "gap_rounds": 75, "gap_tested0_lines": 54},
            "first_round_after": (verify.get("execution") or {}).get("first_completed_round_after_patch"),
            "rotation_status": (verify.get("execution") or {}).get("rotation_status"),
            "engine": (verify.get("execution") or {}).get("engine"),
            "tests": (verify.get("tests") or {}).get("ar_watermark"),
        },
        "telegram": {
            "delivery_ledger": "scheduled-actions/📊-업비트-전진검증-채점/state/telegram_delivery.jsonl",
            "rec_ledger_db": "scheduled-actions/📊-업비트-전진검증-채점/state/rec_ledger.db",
            "mock_test": (verify.get("tests") or {}).get("tg_messageid"),
            "link_test": (verify.get("tests") or {}).get("rec_message_link"),
            "real_send_evidence": {"count": 1, "message_id": "718", "server_accepted": True,
                                   "terminal_received": "unmeasured", "user_read": "unmeasured",
                                   "refs": [{"rec_id": "049cde527406b6df4a98",
                                             "trade_id": "UPBIT_GEN3-00727", "symbol": "KRW-OPEN"}],
                                   "chain_verified": True},
            "periodic_report_disabled": {"directive": "#15737 (30분 보고 제외)",
                                         "kept": ["체결·청산 속보", "급등 속보", "일일결산", "04시 종합 보고",
                                                  "장애·정지 감시", "아침 브리핑/06:00 검수팩", "POSID 새 소식"],
                                         "flag_for_manual": "--periodic",
                                         "test": (verify.get("tests") or {}).get("no_periodic")},
        },
        "report_correction": {
            "window": corr.get("window"),
            "total": corr.get("total"),
            "by_strategy": corr.get("by_strategy"),
            "portfolio_3slot": {k: v for k, v in (corr.get("portfolio_3slot") or {}).items()
                                if k != "trade_ids"},
            "portfolio_3slot_trade_id_count": len((corr.get("portfolio_3slot") or {}).get("trade_ids") or []),
            "mdd_gap_pp": round(abs(3.6022 - 3.501), 4),
            "mdd_note": "내 재현 −3.6022 vs 보고 3.501 — 슬롯 회수 순서 가정 차이로 추정(미확정)",
            "p78": p78_block(),
        },
        "credit_outage": outage_block(),
        "usage": usage_block(),
        "files": {
            "report": "research/reports/gpt_82nd_track_b_20261124.md",
            "verify": "research/test_results/verify_p82_track_b_20261124.json",
            "backdata": "research/evaluation_summaries/gpt_82nd_track_b_20261124.json",
        },
    }
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"out": str(OUT),
                      "p78_pre": out["report_correction"]["p78"]["settled_before_0400"],
                      "usage_quiet": out["usage"]["quiet_python_rounds"]["n"],
                      "outage": out["credit_outage"]["gap_range_min"]}, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
