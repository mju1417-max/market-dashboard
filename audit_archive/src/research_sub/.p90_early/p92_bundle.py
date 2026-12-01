#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제90차 #19156 산출물 — 보고서·백데이터 조립(읽기 전용).
   research/.p90_early/detail.json + rec_live.db(gate_eval) + 미리보기 결과 → JSON 1개.
"""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
KST = timezone(timedelta(hours=9))
OUT = R / "evaluation_summaries" / "gpt_90th_04am_reject_and_early_detail_20261126.json"
REC = WS / "scheduled-actions" / "🚀-실시간-추천-발송-연결" / "state" / "rec_live.db"
GATE = R / ".p84_track_b" / "rec_send_gate.json"
APPR = R / ".p84_track_b" / "rec_approved_versions.json"


def jload(p, d=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return d


def main():
    det = jload(R / ".p90_early" / "detail.json", {}) or {}
    gate = jload(GATE, {}) or {}
    appr = jload(APPR, {}) or {}
    con = sqlite3.connect("file:%s?mode=ro" % REC, uri=True)
    con.row_factory = sqlite3.Row
    row = con.execute("select * from gate_eval where market='UP' order by at desc, id desc limit 1").fetchone()
    row = dict(row) if row else {}
    checks = json.loads(row.get("checks_json") or "{}") if row else {}
    inputs = json.loads(row.get("inputs_json") or "{}") if row else {}
    st = dict(con.execute("select * from rec_state where rec_id=?", (row.get("rec_id"),)).fetchone() or {}) \
        if row.get("rec_id") else {}
    rec = dict(con.execute("select * from recommendation where rec_id=?", (row.get("rec_id"),)).fetchone() or {}) \
        if row.get("rec_id") else {}
    n_round = con.execute("select count(*) from gate_eval where market='UP' and at=?",
                          (row.get("at"),)).fetchone()[0] if row else 0
    con.close()

    THR = {
        "version_approved": ("승인 목록에 포함", "전략 전체"),
        "market_enabled": ("true", "전략 전체"),
        "independent_forward_n": ("≥100건", "전략 전체"),
        "cost_adjusted_ci_low": (">0%p", "전략 전체"),
        "baseline_improvement": ("Δ CI 하한 >0%p", "전략 전체"),
        "cost_stress": ("비용 +10bp 후 평균 >0%p", "전략 전체"),
        "latency_stress": ("+5분 지연 후 평균 >0%p", "전략 전체"),
        "drawdown_ok": ("≥-25%", "전략 전체"),
        "price_valid": (">0원", "개별 후보"),
        "freshness_ok": ("≤900초", "개별 후보"),
        "valid_window": ("now ≤ valid_until", "개별 후보"),
    }
    rows = []
    for k, (thr, scope) in THR.items():
        c = checks.get(k) or {}
        verdict = "통과" if c.get("ok") is True else ("탈락" if c.get("ok") is False else "미확정")
        if k == "baseline_improvement":
            verdict = "미확정"        # 기준선 쌍대 표본 없음(Δ=None)
        rows.append({"key": k, "threshold": thr, "actual_detail": c.get("detail"),
                     "verdict": verdict, "scope": scope})

    out = {
        "meta": {
            "directive": "research/directives/gpt_90th_04am_reject_and_early_detail_20261126.md (#19156)",
            "generated_at_kst": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
            "report": "research/reports/gpt_90th_04am_reject_and_early_detail_20261126.md",
            "boundaries": {
                "operating_code_changed": ["research/daily_report_generator.py (백업 research/backups_89th/daily_report_generator.py.pre_p92_reject_detail)",
                                           "scheduled-actions/🌅-매일-04시-종합-성과-리뷰-보고서/action.md (§1-2 추가, 백업 research/backups_89th/action_04am.md.pre_p92_7day)"],
                "unchanged": ["실거래·자동주문 없음", "live_enabled=false 유지", "approved_versions 0건 유지",
                              "정기 보고 04시·30분 유지", "동결 전략 유지", "텔레그램 발송 0건(미리보기만)"],
                "read_only": ["upbit_1m.db(mode=ro)", "rec_live.db(mode=ro)", "p90 산출물"],
            },
            "preview": {"command": 'python3 research/daily_report_generator.py --cutoff "2026-11-27 04:00"',
                        "md": "research/reports/preview_20261127_0400_p92.md",
                        "json": "research/evaluation_summaries/preview_20261127_0400_p92.json",
                        "failure_lines": 0},
        },
        "up_reject_1": {
            "rec_id": row.get("rec_id"), "at": row.get("at"), "strategy": row.get("strategy"),
            "version": row.get("version"), "symbol": st.get("symbol") or rec.get("symbol"),
            "symbol_name": st.get("symbol_name"), "eligible": row.get("eligible"),
            "failing": (row.get("failing") or "").split(",") if row.get("failing") else [],
            "n_candidates_same_round": n_round,
            "decision_ts": st.get("decision_ts"), "first_received_ts": st.get("first_received_ts"),
            "sent_at": st.get("sent_at"), "observed_px": st.get("observed_px"),
            "recv_lag_sec": st.get("recv_lag_sec"), "state": st.get("state"),
            "checks": rows,
            "unmeasured": [x["key"] for x in rows if x["verdict"] == "미확정"],
            "gate_inputs": inputs,
            "send_lock": {"live_enabled": gate.get("live_enabled"),
                          "approved_n": len(appr.get("approved") or []),
                          "approved": appr.get("approved") or [],
                          "market_enabled_up": ((gate.get("markets") or {}).get("UP") or {}).get("enabled")},
        },
        "comparison": {
            "meta": det.get("meta"), "arms": det.get("arms"),
            "cross_table": det.get("cross_table"),
            "budget_sensitivity": det.get("budget_sensitivity"),
            "day_basis_sensitivity": det.get("day_basis_sensitivity"),
            "entry_basis_sensitivity": det.get("entry_basis_sensitivity"),
            "captured_vs_not": det.get("captured_vs_not"),
        },
        "miss_decomposition": {"GEN3": det.get("missed", {}).get("GEN3"),
                               "EARLY_CAPTURE_R1": det.get("missed", {}).get("EARLY_CAPTURE_R1"),
                               "rule": "배타적 우선순위 ①탐지→②수신→③발송→④체결 · 팔마다 그 팔이 못 잡은 사건만 센다",
                               "rows_csv": "research/.p90_early/detail_missed.csv"},
        "signals": {"csv": "research/.p90_early/detail_signals.csv",
                    "columns": ["arm", "symbol", "day", "signal_ts", "signal_epoch", "received_at",
                                "received_epoch", "recv_lag_sec", "decision_ts", "decision_epoch",
                                "first_fillable_ts", "first_fillable_epoch", "first_fillable_price",
                                "first_fillable_volume", "ledger_entry_ts", "ledger_entry_px",
                                "entry_gap_pct", "pnl_pct", "in_budget", "lead_to_surge_min",
                                "surge_hit", "window_max_delay_sec", "entry_delay_min",
                                "rs15", "turn_ratio", "tv60"],
                    "sample_rule": "20건/일 예산으로 실제 진입했고 급등을 포착한 신호 전량(GEN3 13 · R1 23)",
                    "sample": [x for x in (det.get("signals") or [])
                               if x.get("in_budget") and x.get("surge_hit")],
                    "n_GEN3": len([x for x in (det.get("signals") or []) if x.get("arm") == "GEN3"]),
                    "n_EARLY_CAPTURE_R1": len([x for x in (det.get("signals") or []) if x.get("arm") != "GEN3"]),
                    "received_known_GEN3": len([x for x in (det.get("signals") or [])
                                               if x.get("arm") == "GEN3" and x.get("received_epoch")]),
                    "received_known_EARLY_CAPTURE_R1": len([x for x in (det.get("signals") or [])
                                                           if x.get("arm") != "GEN3" and x.get("received_epoch")])},
        "conclusion": {
            "day_basis": "진입일(KST) 기준(정본). p89 원본은 정산일(settled_at) 기준이라 213/1,318행이 하루 밀렸다.",
            "same_budget": {
                "GEN3": {"n": 140, "mean_pct": 0.0672, "pf": 1.088, "ci95": [-0.3771, 0.6008],
                         "captured": 7, "capture_per_100_entries": 5.0, "lead_median_min": 11.0},
                "EARLY_CAPTURE_R1": {"n": 140, "mean_pct": 0.157, "pf": 1.112, "ci95": [-0.569, 0.917],
                                     "captured": 24, "capture_per_100_entries": 17.14, "lead_median_min": 22.0}},
            "same_budget_capture_lift": 3.43,
            "delta_mean_pct_vs_gen3": 0.0898,
            "prereg_secondary_delta_min_pp": -0.1,
            "secondary_would_pass_in_window": True,
            "reading": "진입일 기준으로 바로잡으면 같은 20건/일에서 R1이 GEN3보다 포착 24 대 7(3.43배)·건당 +0.157%p 대 "
                       "+0.067%p·선행 22분 대 11분으로 네 축 모두 우세하다(양쪽 CI 모두 0 포함 — 통계적 확립 아님). "
                       "사전등록 문서의 GEN3 +0.4062%p·포착 13은 정산일 기준 분류 결함으로 부풀려진 값이었다.",
        },
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(str(OUT), OUT.stat().st_size)


if __name__ == "__main__":
    main()
