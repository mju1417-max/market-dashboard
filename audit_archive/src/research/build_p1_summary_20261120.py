#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/build_p1_summary_20261120.py — 29차 P1 구조화 요약 생성

`research/p1_standard_metrics_20261120.json`(표준 지표 실측)과
`research/evaluation_summaries/p1_three_market_e2e_20261120.json`(격리 e2e 28검사)을 합쳐
GPT 29차 Ⅴ장 공통 스키마의 시장별 필드 + P1 결론을 담은 JSON을 만든다.
운영 DB는 mode=ro로 한 번씩만 읽어 봉 수/최신 시각을 채운다.
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import json
import sqlite3
from pathlib import Path

HERE = Path(__file__).resolve().parent
WS = HERE.parent
KST = _dt.timezone(_dt.timedelta(hours=9))
OUT = HERE / "evaluation_summaries/gpt_29th_p1_summary_20261120.json"
DB = {
    "UP": WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
    "KR": WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
    "US": WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
}
DEMO = {"UP": "https://github.com/mju1417-max/market-dashboard", "KR": "", "US": ""}


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=10)
    c.execute("pragma query_only=1")
    return c


def db_info(market):
    c = ro(DB[market])
    sym = "market" if market == "UP" else "symbol"
    n, t0, t1 = c.execute(f"select count(*),min(ts_kst),max(ts_kst) from candles_1m").fetchone()
    u = c.execute(f"select count(distinct {sym}) from candles_1m").fetchone()[0]
    c.close()
    return dict(candle_count=int(n), universe=int(u), first_ts=t0, data_cutoff=t1)


def code_sha():
    h = hashlib.sha256()
    for f in ("market_common.py", "market_adapters.py", "verify_three_market_e2e.py",
              "p1_standard_metrics_20261120.py"):
        h.update((HERE / f).read_bytes())
    return h.hexdigest()[:16]


def main():
    met = json.loads((HERE / "p1_standard_metrics_20261120.json").read_text())
    e2e = json.loads((HERE / "evaluation_summaries/p1_three_market_e2e_20261120.json").read_text())
    sha = code_sha()
    g3, g2, us = met["gen3"], met["gen2"], met["us"]
    st = g3["stats_file"]
    wv = us["wave"]["trades"][0]
    now = _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S%z")

    markets = {}
    last_complete = {"UP": "2026-11-19", "KR": "2026-11-20", "US": "2026-11-19"}
    gen = {"UP": "UPBIT_GEN3/GEN2", "KR": "KR_S16/KR_VCP", "US": "US_GEN16/US_WAVE_RANK"}
    for m in ("UP", "KR", "US"):
        info = db_info(m)
        r = e2e["runs"][m]
        sh = r.get("shadow") or {}
        markets[m] = dict(
            data_cutoff=info["data_cutoff"], last_complete_session=last_complete[m],
            candle_count=info["candle_count"], universe=info["universe"],
            source_id=r["adapter"].get("source_id"),
            collector_errors=None, collector_errors_status="not_measured(track A 소유)",
            calibration_status="not_measured(표본 부족)",
            generation_id=gen[m],
            research_status=("e2e_connected_no_validated_candidate" if not r.get("promoted")
                             else "e2e_connected_promoted_but_hold_negative"),
            last_success=now, last_error_type=None, last_error_at=None,
            candidate_count=int(r["n_dev_pass"]), frozen_count=1 if r.get("frozen") else 0,
            shadow_signals_measured=int(sh.get("n") or 0), shadow_signals_estimated=None,
            labelled=int(sh.get("n_unlab") or 0),
            TP=int(sh.get("tp") or 0), FP=int(sh.get("fp") or 0),
            censored=int((sh.get("n") or 0) - (sh.get("n_unlab") or 0)),
            calibration=None,
            uplift_vs_baseline=sh.get("lift"),
            price_gain_error=(g3["magnitude"] if m == "UP" else us["magnitude"] if m == "US" else None),
            latency=dict(upbit_decision_lag_sec=g3["entry"]["mean_decision_lag"] if m == "UP" else None,
                         us_recv_lag_sec=[t["decision_lag_sec"] for t in us["trades"]] if m == "US" else None),
            code_sha=sha,
            p1_e2e=dict(days=r["days"], candidates=r["n_candidates"], events=r["n_events"],
                        controls=r["n_controls"], base_rate=r["base_rate"],
                        hypotheses=r["n_hypotheses"], dev_pass=r["n_dev_pass"],
                        frozen=r["frozen"], frozen_conditions=r["frozen_conditions"],
                        promoted=r.get("promoted"), promotion_note=r.get("promotion_note"),
                        dev_metrics=r.get("dev_metrics"), val_metrics=r.get("val_metrics"),
                        hold_shadow=sh),
        )

    summary = dict(
        id="gpt29-p1", generated_at=now, track="B", instruction="#8429 Ⅳ장 P1-1~P1-4",
        scope=dict(
            completed=["P1-3 공통 인터페이스·시장별 어댑터", "P1-4 3시장 격리 e2e 1순환",
                       "P1-1 UPBIT_GEN3·GEN2 표준 지표", "P1-2 US_GEN16·WAVE_RANK 사전포착/늦은 관측"],
            not_touched=["운영 스케줄", "KR_S16", "KR_VCP", "strategy_lab", "generation_rotation",
                         "monitor/latest.json", "수집기 check.sh"],
            no_live_orders=True,
        ),
        verification=dict(checks_total=e2e["checks_total"], checks_pass=e2e["checks_pass"],
                          all_pass=e2e["all_pass"], elapsed_sec=e2e["elapsed_sec"],
                          script="research/verify_three_market_e2e.py",
                          summary_path="research/evaluation_summaries/p1_three_market_e2e_20261120.json"),
        markets=markets,
        upbit_gen3=dict(
            snapshot=dict(signals=st["signals_detected"], entries=st["entries"], no_fill=st["no_fill"],
                          closed=st["n_closed"], wins=st["wins"], losses=st["losses"],
                          sum_pnl_pct=st["sum_pnl_pct"], analyzed_n=g3["n_closed"],
                          run_count=g3["run_count"],
                          note="지시서 298건은 19:45 스냅숏, 20:30 기준 304청산"),
            portfolio=g3["portfolio"], raw_signal=g3["raw_signal"], entry=g3["entry"],
            recall=g3["recall"], magnitude=g3["magnitude"], cost_sensitivity=g3["cost_sensitivity"],
            clusters=g3["clusters"], by_day=g3["by_day"], subgroups=g3["subgroups"],
            window_coverage=g3["window_coverage"], late_observation=g3["late_observation"],
            leakage=g3["leakage"],
            decomposition=dict(raw_fwd_ret_pct=round(g3["raw_signal"]["mean_fwd_ret"] * 100, 3),
                               entry_slippage_pct=round(g3["entry"]["mean_slip"] * 100, 3),
                               roundtrip_cost_pct=0.20,
                               expected_net_pct=round(g3["raw_signal"]["mean_fwd_ret"] * 100
                                                      - g3["entry"]["mean_slip"] * 100 - 0.20, 3),
                               actual_net_pct=g3["portfolio"]["mean_pnl"]),
            recommendation="legacy_comparator: 승격·알림 금지, 관찰 유지. 지정가(신호봉 종가) 진입 변형만 신규 OOS로 검증",
        ),
        upbit_gen2=dict(
            run_count=g2["run_count"], signals_detected=g2["signals_detected"], rule=g2["rule"],
            feasibility=g2["feasibility"], density_split=g2["density_split"],
            last_scan=g2["last_scan"], verdict=g2["verdict"],
            recommendation="dormant(definition_infeasible): 시간 기준 60분 창으로 평가기 개정 전까지 신호 0. 개정은 트랙 A/후속 소유",
        ),
        us_gen16=dict(
            stats=us["stats"], n_signals=us["n_signals"], n_no_fill=us["n_no_fill"],
            n_closed=us["n_closed"], portfolio=us["portfolio"], raw_signal=us["raw_signal"],
            judgement_counts=us["judgement_counts"], precision=us["precision"], recall=us["recall"],
            lead_sec=us["lead_sec"], cluster_ci=us["cluster_ci"], magnitude=us["magnitude"],
            leakage=us["leakage"], trades=us["trades"],
            recommendation="observe_only: 표본 10·사전포착 0·정밀도 CI 1.6~58.4% → 승격 근거 없음",
        ),
        us_wave_rank=dict(n=1, trade=wv,
                          verdict="late_observation",
                          detail=dict(decision_gain_pct=round(wv["decision_gain"] * 100, 2),
                                      event_lead_sec=wv["lead_sec"], recv_lag_sec=wv["decision_lag_sec"],
                                      fwd_max_pct=round(wv["fwd_max"] * 100, 2),
                                      captured_pct=wv["pnl"],
                                      capture_ratio=round(wv["pnl"] / (wv["fwd_max"] * 100), 3)),
                          recommendation="observe_only: '사전포착 성공'으로 인용 금지. 수집 지연(466s) 개선은 트랙 A"),
        recommendations=[
            dict(id="R1", target="UPBIT_GEN3", action="legacy_comparator",
                 reason="비용 0에서도 건당 -0.027%, +5% 도달 7.0%, 재현율 9.3%, 손실 주원인=진입 슬리피지 0.378%"),
            dict(id="R2", target="UPBIT_GEN2", action="dormant(definition_infeasible)",
                 reason="조건 성립 22,335 bar-minute 중 61봉 연속 창 0건 — 평가기 게이트와 유동성 밴드의 교집합 공집합"),
            dict(id="R3", target="US_GEN16/US_WAVE_RANK", action="observe_only",
                 reason="사전포착 0건, 늦은 관측 3건, WAVE 1건은 +5% 사건 46초 뒤 판단"),
            dict(id="R4", target="공통엔진(30차)", action="extend",
                 reason="유니버스 50→150종목, 지평 30/60/120분, 진입 지연 명시, Bonferroni→FDR. 승격 문턱은 유지"),
        ],
        limits=[
            "e2e는 50종목·8~10일 표본 — 시장 전체 성능으로 일반화 금지",
            "GEN3 19건(6.2%)은 120분 창 관측봉 부족으로 지표 제외(삭제 아님)",
            "실주문·실거래 없음(전진검증·모의 시뮬만)",
            "collector_errors는 트랙 A 소유 영역이라 null(not_measured)",
        ],
        artifacts=dict(
            report="research/gpt_29th_p1_report_20261120.md",
            summary="research/evaluation_summaries/gpt_29th_p1_summary_20261120.json",
            e2e_summary="research/evaluation_summaries/p1_three_market_e2e_20261120.json",
            metrics_json="research/p1_standard_metrics_20261120.json",
            modules=["research/market_common.py", "research/market_adapters.py",
                     "research/verify_three_market_e2e.py", "research/p1_standard_metrics_20261120.py"],
            isolated_dir="research/.p1_e2e_test/",
        ),
    )
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(summary, ensure_ascii=False, indent=1))
    print("→", OUT, OUT.stat().st_size, "bytes")


if __name__ == "__main__":
    main()
