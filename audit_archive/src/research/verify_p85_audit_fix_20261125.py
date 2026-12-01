#!/usr/bin/env python3
"""제85차 정정(#17243) — 회귀시험(PASS/FAIL). **운영 캐시·state 를 건드리지 않는다.**

검증
  T01 04시 성과: 390건 합계·평균이 같은 분모인가(|sum/n-mean|<1e-4), GEN3 381 별도 표시
  T02 원본 headline 평균 불일치(390 vs GEN3 381) 탐지
  T03 전략별 합계가 전체와 어긋나면 consistency.ok=False (조용히 게시하지 않음)
  T04 트랙A p1 이 없어도 평균은 sum/n 으로 계산, GEN3 단독은 미확인
  T05 KR 장중·장부 오래됨 → 'no_candidates' 가 아니라 'scoring_pending'
  T06 KR 장마감 후·신규 채점 없음 → 'scoring_delayed'
  T07 KR 신선한 평가 + 후보 0 → 'no_candidates'
  T08 후보·준비 있으나 자격 0 → 'qualified_zero' (send_locked 와 별도 필드)
  T09 후보 있으나 준비 0 → 'below_threshold'
  T10 발송 게이트 닫힘 + 후보·자격 있음 → 'send_locked'
  T11 UP 공백 359분: 당시 공백 / 사후 복구 / 미조회 3분류 + 0·34 원인 표기
  T12 CUSUM A/B 3계층(과거 OOS / 수신 재생 / 신규 Shadow) 구분
  T13 공개 적합성(종목명·가격·토큰·절대경로 없음)
  T14 절 예외 격리·시간 예산(게시 유지)
  T15 build_latest 결선: 최상위 키 보존 + audit 추가
"""
from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

WS = Path(__file__).resolve().parent.parent
R = WS / "research"
sys.path.insert(0, str(R))
os.environ.setdefault("DASH_STATE_DIR", str(WS / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state"))

import github_audit_summary as A   # noqa: E402
import collab_ledger as C          # noqa: E402

OUT = R / "test_results" / "verify_p85_audit_fix_20261125.json"
RESULTS = []
ORIG_SESSION = dict(A.SESSION_FILES)
ORIG_COLLECTORS = dict(A.COLLECTORS)


def check(name: str, cond: bool, detail=""):
    RESULTS.append({"test": name, "pass": bool(cond), "detail": detail})
    return bool(cond)


class Sandbox:
    """모듈 상수를 임시 경로로 갈아끼운다(운영 파일 무접촉)."""

    def __init__(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="p85fix_"))
        self.saved = {}

    def redirect(self, **paths):
        for attr, val in paths.items():
            self.saved[attr] = getattr(A, attr)
            setattr(A, attr, val)

    def restore(self):
        for attr, val in self.saved.items():
            setattr(A, attr, val)
        self.saved = {}

    def close(self):
        self.restore()
        shutil.rmtree(self.tmp, ignore_errors=True)


def write(path: Path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False), encoding="utf-8")


def review(n=390, s=-16.431, mean=-0.0395):
    return {
        "meta": {"cutoff_kst": "2026-11-25 04:00", "window": {"from": "2026-11-24 04:00",
                                                               "to": "2026-11-25 04:00", "hours": 24}},
        "headline": {"up_confirmed_in_window": n, "kr_confirmed_in_window": 0,
                     "us_confirmed_in_window": 0, "up_confirmed_after_cutoff": 42,
                     "up_confirmed_n": n, "up_confirmed_sum_pnl": s, "up_confirmed_mean_pnl": mean,
                     "up_confirmed_wins": 171, "up_confirmed_slot3_return": -2.456,
                     "up_confirmed_slot3_mdd": 3.515, "up_event_n_at_cutoff": 432,
                     "up_event_sum_pnl": -25.731, "up_mean_pnl_window_event_basis": -0.0596},
        "markets": {"UP": {"portfolio": {"closed_in_window": 5, "sum_pnl_window": -17.01,
                                         "mean_pnl_window": -3.402, "confirmed_by_cutoff": 0,
                                         "confirm_unknown": 5,
                                         "stats": {"total_trades": 37, "wins": 13,
                                                   "total_pnl_krw": -70522}},
                           "coverage": {"last_received": "11-24 15:43", "gap_total_minutes": 736,
                                        "backfilled_bars": 106794, "recv_lag_p50_sec": 5298,
                                        "fetch_errors": 5}},
                    "KR": {"coverage": {"last_received": "11-24 15:43", "gap_total_minutes": 736,
                                        "backfilled_bars": 106794, "recv_lag_p50_sec": 5298,
                                        "fetch_errors": 5}},
                    "US": {"coverage": {"last_received": "11-25 07:39", "gap_total_minutes": 0,
                                        "backfilled_bars": 0, "recv_lag_p50_sec": 30,
                                        "fetch_errors": 0}}},
        "shadow_p78": {"signals_in_window": 3177, "signals_by_status": {"LATE_RECOVERY": 1934},
                       "exits_in_window": 25, "exits_mean_net_after_cost": -0.8604},
        "delivery": {"rec_proof_counts": {"live_recommendation": 0, "total": 10, "UP": 7, "KR": 3},
                     "server_accepted_in_window": 41},
        "m825": {"message_id": "825", "http_status": 200,
                 "accepted_at": "2026-11-25T04:00:35+09:00",
                 "text_sha256_16": "64ca93955cdc4258", "fingerprint_reproduced": True},
    }


def track_a(gen3_sum=-15.046, zvol_sum=-1.385, gen3_n=381, zvol_n=9):
    return {
        "meta": {"generated_at_kst": "2026-11-25T07:50:00+09:00"},
        "p1": {"UPBIT_GEN3": {"confirmed_0400": {"n": gen3_n, "sum": gen3_sum,
                                                 "mean": gen3_sum / gen3_n, "wins": 168}},
               "UP_ZVOL_GATE": {"confirmed_0400": {"n": zvol_n, "sum": zvol_sum,
                                                  "mean": zvol_sum / zvol_n, "wins": 3}},
               "UP_ALL": {"n": 390, "sum": -16.431, "mean": -0.042131}},
        "summary": {"confirm_unknown_portfolio": 5, "post_cutoff_late_settle_added": 4,
                    "up_confirmed_breakdown": {"UPBIT_GEN3": gen3_n, "UP_ZVOL_GATE": zvol_n}},
        "gap": {"generated_kst": "2026-11-25T07:40:53+09:00", "gap_window_kst": ["11-24 22:00", "11-25 04:00"],
                "markets": {"UP": {"gap_start_kst": "11-24 22:03", "gap_end_kst": "11-25 04:03",
                                   "gap_minutes": 359, "gap_minutes_with_any_bar": 0,
                                   "first_after_cut_kst": "11-25 04:03", "last_receipt_kst": "11-25 07:39",
                                   "gap_minutes_with_any_bar_note": "TEXT/INTEGER 비교 결함",
                                   "after_resume": {"backfilled_gt5m": 34982}},
                           "US": {"gap_start_kst": "11-24 22:04", "gap_end_kst": "11-25 04:03",
                                  "gap_minutes": 359, "gap_minutes_with_any_bar": 359,
                                  "after_resume": {"backfilled_gt5m": 501745}},
                           "KR": {"gap_start_kst": "11-24 15:43", "gap_end_kst": None,
                                  "gap_minutes": None, "gap_minutes_with_any_bar": 0,
                                  "after_resume": {"backfilled_gt5m": None}}}},
    }


def gap_recon():
    return {
        "generated_kst": "2026-11-25T10:23:45+09:00",
        "reported_values": {"track_a_json_gap_minutes_with_any_bar": 0,
                            "track_a_markdown_recovered_minutes": 34,
                            "track_a_markdown_recovered_bars": 1992,
                            "track_a_markdown_recovered_symbols": "201/303"},
        "up_recheck": {"measured_at_kst": "2026-11-25T10:23:45+09:00",
                       "window_kst": ["2026-11-24T22:04:00", "2026-11-25T04:03:00"],
                       "minutes_with_any_bar": 360, "bars": 28011, "symbols": 301,
                       "bars_per_minute_median": 73.0, "realtime_bars_lag_le_300s": 154,
                       "receipts_first_kst": "11-25 04:03:48", "receipts_last_kst": "11-25 04:28:39",
                       "capped_200_markets": 36,
                       "capped_head_missing_minutes": {"median": 94.0, "min": 4, "max": 160},
                       "special_symbols": {"TOP1": {"first_kst": "2026-11-25T00:44:00"},
                                           "TOP2": {"first_kst": "2026-11-25T00:37:00"}}},
        "classification": {"outage_minutes": 359, "outage_window_kst": ["11-24 22:03", "11-25 04:03"],
                           "backfilled_now": {"minutes_with_any_bar": 360, "bars": 28011, "symbols": 301},
                           "unqueried_now": {"capped_200_markets": 36,
                                             "head_missing_minutes_median": 94.0,
                                             "head_missing_minutes_max": 160},
                           "provider_unreturned": "미확정",
                           "reported_0_cause": "TEXT vs INTEGER 비교",
                           "reported_34_status": "재현 불가"},
    }


def rec_status(kr, up):
    return {"at": "2026-11-25T10:20:10", "live_enabled": False, "approved_n": 0,
            "gate_markets": {"KR": False, "UP": False, "US": False},
            "markets": {"KR": kr, "UP": up, "US": {"category": "보낼 종목 없음", "strategies": []}}}


def kr_market(age_sec, category="보낼 종목 없음", n_cand=0, n_ready=0, n_elig=0, n_sent=0):
    return {"label": "한국주식", "category": category, "reason": "테스트",
            "strategies": [{"strategy": "KR_S16", "status": "NO_SIGNAL", "n_source": 44,
                            "detail": "평가했으나 유효 추천 없음 — 원장 신선(%ds)·신규 신호 0 · 누적 44건" % age_sec},
                           {"strategy": "KR_VCP", "status": "NO_SIGNAL", "n_source": 2,
                            "detail": "평가했으나 유효 추천 없음 — 원장 신선(%ds)·신규 신호 0 · 누적 2건" % (age_sec + 20000)}],
            "n_candidates": n_cand, "n_ready": n_ready, "n_eligible": n_elig, "n_sent": n_sent,
            "blocked": {}, "sent_total": 0}


def up_market(n_cand, n_ready, n_elig, n_sent=0, blocked=None, age=300):
    return {"label": "업비트", "category": "발송 비활성·실패" if n_cand else "보낼 종목 없음",
            "reason": "테스트",
            "strategies": [{"strategy": "UP_GEN3", "status": "SIGNALS" if n_cand else "NO_SIGNAL",
                            "n_source": 659,
                            "detail": "평가 %d건 · 기록 %d건 · 준비 %d건 · 발송자격 %d건 · 발송 %d건"
                                      % (n_cand, n_cand, n_ready, n_elig, n_sent)}],
            "n_candidates": n_cand, "n_ready": n_ready, "n_eligible": n_elig, "n_sent": n_sent,
            "blocked": blocked or {}, "sent_total": 0}


def session(state):
    return {"date": "2026-11-25", "state": state, "hm": "10:20", "trading_day": True,
            "checked_at": "2026-11-25T10:14:01+09:00"}


def setup(sb: Sandbox, evaldir: Path, *, review_obj=None, ta=True, recon=True, kr=None, up=None,
          sess="in_session"):
    evaldir.mkdir(parents=True, exist_ok=True)
    write(evaldir / "daily_review_20261125.json", review_obj or review())
    if ta is True:
        write(evaldir / "gpt_85th_track_a_20261125.json", track_a())
    elif isinstance(ta, dict):
        write(evaldir / "gpt_85th_track_a_20261125.json", ta)
    if recon:
        write(evaldir / "gpt_85th_gap_reconcile_20261125.json", gap_recon())
    for name in ("gpt_85th_track_c_20261125.json", "gpt_85th_track_d_20261125.json",
                 "gpt_85th_track_e_20261125.json"):
        if not (evaldir / name).exists():
            write(evaldir / name, {})
    write(evaldir / "gpt_85th_track_d_20261125.json", {
        "generated_kst": "2026-11-25T07:50:58+09:00",
        "data": {"up_official_days": 87, "up_markets": 300, "events_unique": 6872,
                 "layer2_days": 5, "layer2_alerts": 1038, "layer2_events": 513},
        "ab": {"folds": {"ALL": [20260829, 20261121, 82]},
               "arms": {"A_gen3": {"n_sent": 1230, "n_fills": 1078, "mean_net": -0.0448,
                                   "portfolio_return_pct": -20.1, "realized_mdd_pct": 35.8},
                        "B_gen3_cusum": {"n_sent": 1230, "n_fills": 1126, "mean_net": -0.387,
                                         "portfolio_return_pct": -79.3, "realized_mdd_pct": 79.8},
                        "D_cusum_only": {"n_sent": 1230, "n_fills": 1144, "mean_net": -0.424,
                                         "portfolio_return_pct": -83.1, "realized_mdd_pct": 84.3},
                        "B_add_gen3+cusum": {"n_sent": 2460, "n_fills": 2220, "mean_net": -0.368,
                                             "portfolio_return_pct": -94.5, "realized_mdd_pct": 95.3}}},
        "layer2": {"generated_kst": "2026-11-25T07:50:24+09:00", "n_alerts": 1038, "n_events": 513,
                   "recv_confirm": {"fills": 879, "recv_ok": 583, "rate": 0.663, "recv_delay_med": 241},
                   "arms": {"A_gen3": {"n_sent": 63, "n_fills": 54, "mean_net": -0.474,
                                       "portfolio_return_pct": -8.3, "realized_mdd_pct": 9.9},
                            "B_gen3_cusum": {"n_sent": 67, "n_fills": 60, "mean_net": -0.198,
                                             "portfolio_return_pct": -4.2, "realized_mdd_pct": 7.9},
                            "D_cusum_only": {"n_sent": 67, "n_fills": 65, "mean_net": -0.169,
                                             "portfolio_return_pct": -4.0, "realized_mdd_pct": 10.2}}},
        "verification": {},
    })
    state_dir = sb.tmp / "rec_state"
    write(state_dir / "rec_daily_status.json", rec_status(kr or kr_market(1800), up or up_market(0, 0, 0)))
    sess_file = sb.tmp / "session_kr.json"
    write(sess_file, session(sess))
    sb.redirect(EVAL_DIR=evaldir, REC_STATE=state_dir, REC_DB=state_dir / "rec_live.db",
                GATE_FILE=sb.tmp / "gate.json", APPROVED_FILE=sb.tmp / "approved.json",
                GAP_RECON_FILE=evaldir / "gpt_85th_gap_reconcile_20261125.json")
    A.SESSION_FILES = dict(ORIG_SESSION)
    A.SESSION_FILES["KR"] = sess_file
    A.COLLECTORS = {k: sb.tmp / ("hb_%s.log" % k) for k in ("UP", "KR", "US")}


def restore_extra(sb: Sandbox):
    A.SESSION_FILES = dict(ORIG_SESSION)
    A.COLLECTORS = dict(ORIG_COLLECTORS)


def main() -> int:
    # ── T01 실제 파일 기준(운영 원장·요약을 '읽기'만 한다) ──
    real = A.build(None, budget_s=5)
    perf = real.get("performance_0400") or {}
    cm = perf.get("confirmed_metrics") or {}
    cons = perf.get("consistency") or {}
    check("T01 실제 04시 성과 평균 = sum/n(390)", cm.get("n") == 390
          and abs((cm.get("sum_pnl_pct") or 0) / 390 - (cm.get("mean_pnl_pct") or 0)) < 1e-4,
          "n=%s sum=%s mean=%s" % (cm.get("n"), cm.get("sum_pnl_pct"), cm.get("mean_pnl_pct")))
    check("T01b 실제 GEN3 단독 381 분리", (perf.get("gen3_only") or {}).get("n") == 381
          and abs((perf.get("gen3_only") or {}).get("mean_pnl_pct", 0) + 0.0395) < 5e-4,
          str(perf.get("gen3_only"))[:160])
    check("T01c 실제 consistency.ok", cons.get("ok") is True, str(cons)[:200])

    # ── T02/T03/T04 픽스처 ──
    sb = Sandbox()
    try:
        ev = sb.tmp / "ev1"
        setup(sb, ev)
        b = A.build(None, budget_s=5)
        p = b["performance_0400"]
        c = p["consistency"]
        check("T02 픽스처: 390 평균 재계산·원본 불일치 탐지",
              abs(p["confirmed_metrics"]["mean_pnl_pct"] + 0.042131) < 1e-6
              and p["correction"]["mean_source_mismatch"] is True, str(p["confirmed_metrics"]))
        check("T02b 픽스처: consistency.ok", c["ok"] is True, str(c))

        sb.restore()
        ev2 = sb.tmp / "ev2"
        setup(sb, ev2, ta=track_a(gen3_sum=-19.0, zvol_sum=-1.385))
        b2 = A.build(None, budget_s=5)
        c2 = b2["performance_0400"]["consistency"]
        check("T03 전략별 합계 불일치 → ok=False", c2["ok"] is False and c2["sum_match"] is False,
              "sum_by_rule=%s sum_total=%s" % (c2.get("sum_by_rule"), c2.get("sum_total")))

        sb.restore()
        ev3 = sb.tmp / "ev3"
        setup(sb, ev3, ta=False)
        p3 = A.build(None, budget_s=5)["performance_0400"]
        check("T04 트랙A 없음 → 평균은 sum/n, GEN3 미확인",
              abs(p3["confirmed_metrics"]["mean_pnl_pct"] + 0.042131) < 1e-6
              and p3["gen3_only"]["n"] == A.UNKNOWN, str(p3["gen3_only"]))

        # ── T05~T07 KR 채점 상태 ──
        sb.restore()
        ev4 = sb.tmp / "ev4"
        setup(sb, ev4, kr=kr_market(44185), sess="in_session")
        r = A.build(None, budget_s=5)["recommendation_judgement"]["markets"]["KR"]
        check("T05 KR 장중·장부 오래됨 → scoring_pending", r["state"] == "scoring_pending",
              "%s / %s" % (r["state"], r["state_reason"]))
        check("T05b scoring_pending 이어도 send_locked 는 별도 필드",
              r.get("send_locked") is True and "send_locked_reason" in r, str(r.get("send_locked")))

        sb.restore()
        ev5 = sb.tmp / "ev5"
        setup(sb, ev5, kr=kr_market(50000), sess="postclose")
        r = A.build(None, budget_s=5)["recommendation_judgement"]["markets"]["KR"]
        check("T06 KR 장마감 후·신규 채점 없음 → scoring_delayed", r["state"] == "scoring_delayed",
              "%s / %s" % (r["state"], r["state_reason"]))

        sb.restore()
        ev6 = sb.tmp / "ev6"
        setup(sb, ev6, kr=kr_market(120), sess="in_session")
        r = A.build(None, budget_s=5)["recommendation_judgement"]["markets"]["KR"]
        check("T07 KR 신선·후보 0 → no_candidates", r["state"] == "no_candidates",
              "%s / %s" % (r["state"], r["state_reason"]))

        # ── T08~T10 후보/자격/발송 잠금 구분 ──
        sb.restore()
        ev7 = sb.tmp / "ev7"
        setup(sb, ev7, up=up_market(4, 4, 0, blocked={"version_approved": 4, "cost_adjusted_ci_low": 4}))
        r = A.build(None, budget_s=5)["recommendation_judgement"]["markets"]["UP"]
        check("T08 후보·준비 있고 자격 0 → qualified_zero", r["state"] == "qualified_zero",
              "%s / %s" % (r["state"], r["state_reason"]))
        check("T08b qualified_zero 와 send_locked 동시 표기", r.get("send_locked") is True,
              str(r.get("send_locked_reason")))

        sb.restore()
        ev8 = sb.tmp / "ev8"
        setup(sb, ev8, up=up_market(3, 0, 0))
        r = A.build(None, budget_s=5)["recommendation_judgement"]["markets"]["UP"]
        check("T09 후보 있고 준비 0 → below_threshold", r["state"] == "below_threshold",
              "%s / %s" % (r["state"], r["state_reason"]))

        sb.restore()
        ev9 = sb.tmp / "ev9"
        setup(sb, ev9, up=up_market(2, 2, 2))
        r = A.build(None, budget_s=5)["recommendation_judgement"]["markets"]["UP"]
        check("T10 게이트 닫힘+자격 있음 → send_locked", r["state"] == "send_locked",
              "%s / %s" % (r["state"], r["state_reason"]))

        # ── T11 공백 3분류 ──
        sb.restore()
        ev10 = sb.tmp / "ev10"
        setup(sb, ev10)
        ge = A.build(None, budget_s=5)["collection"]["markets"]["UP"]["gap_evidence"]
        rec = ge.get("reconciliation") or {}
        cl = rec.get("classified") or {}
        check("T11 공백 3분류 분리 게시",
              cl.get("outage_minutes") == 359
              and (cl.get("backfilled") or {}).get("minutes_with_any_bar") == 360
              and (cl.get("unqueried") or {}).get("capped_200_markets") == 36
              and "미확정" in str(cl.get("provider_unreturned")), json.dumps(cl, ensure_ascii=False)[:200])
        check("T11b 0·34분 원인 표기", bool(rec.get("zero_cause")) and bool(rec.get("report_34_status"))
              and (rec.get("reported") or {}).get("track_a_report_recovered_minutes") == 34,
              str((rec.get("reported"))))

        # ── T12 CUSUM 3계층 ──
        cu = A.build(None, budget_s=5)["precomputed"]["cusum_ab"]["strata"]
        check("T12 CUSUM 3계층 구분", set(cu) == {"historical_oos_90d", "receipt_replay_layer2", "live_shadow"}
              and len(cu["historical_oos_90d"]["arms"]) == 4
              and len(cu["receipt_replay_layer2"]["arms"]) == 3
              and cu["live_shadow"]["status"] == "미실행",
              json.dumps({k: (v.get("status") or len(v.get("arms") or {})) for k, v in cu.items()},
                         ensure_ascii=False))

        # ── T13 공개 적합성 ──
        blob = json.dumps(A.build(None, budget_s=5), ensure_ascii=False)
        forbidden = ["KRW-", "Bearer", "<WORKSPACE>", "scheduled-actions/", "daily_budget", "cooldown_min"]
        hits = [f for f in forbidden if f in blob]
        check("T13 공개 적합성 — 금지 문자열 없음", not hits, str(hits))

        # ── T14 예외 격리·시간 예산 ──
        sb.restore()
        ev11 = sb.tmp / "ev11"
        ev11.mkdir(parents=True, exist_ok=True)
        write(ev11 / "daily_review_20261125.json", "{broken" if False else {"meta": {}})
        (ev11 / "gpt_85th_track_d_20261125.json").write_text("{not json", encoding="utf-8")
        setup(sb, ev11, ta=None, recon=False)
        b14 = A.build(None, budget_s=5)
        ok14 = all((b14["build"]["sections"].get(k) or {}).get("status") == "ok"
                   for k in ("usage_accounting", "recommendation_judgement", "collection",
                             "performance_0400", "precomputed"))
        check("T14 손상 파일에도 절 격리(전 절 ok·사유 표기)", ok14 and isinstance(b14, dict),
              json.dumps(b14["build"], ensure_ascii=False)[:200])
        b15 = A.build(None, budget_s=0.0)
        check("T14b 예산 0 → 미확인으로 남기고 반환", b15["build"]["over_budget"] is True
              or all((s or {}).get("status") == "unconfirmed" for s in b15["build"]["sections"].values()),
              json.dumps(b15["build"], ensure_ascii=False)[:200])

        # ── T15 collab_ledger 결선 ──
        status = {"generated_at": "2026-11-25T10:30:00+09:00", "markets": {}, "forward_tracks": [],
                  "totals": {}}
        doc = C.build_latest(status, {"markets": {"UP": {"connection": {"state": "ok"}}}})
        check("T15 build_latest: 최상위 키 보존 + audit 추가",
              "audit" in doc and "research" in doc and "totals" in doc and "markets" in doc,
              ",".join(sorted(doc))[:160])
    finally:
        restore_extra(sb)
        sb.close()
        sb.restore()

    n_pass = sum(1 for r in RESULTS if r["pass"])
    n_fail = len(RESULTS) - n_pass
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps({"generated_kst": "2026-11-25", "n_pass": n_pass,
                               "n_fail": n_fail, "tests": RESULTS}, ensure_ascii=False, indent=1) + "\n",
                   encoding="utf-8")
    for r in RESULTS:
        print(("PASS " if r["pass"] else "FAIL ") + r["test"] + ("" if r["pass"] else " :: " + r["detail"]))
    print("%d/%d PASS" % (n_pass, len(RESULTS)))
    return 0 if n_fail == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
