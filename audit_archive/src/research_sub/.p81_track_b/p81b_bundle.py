#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P81 트랙B — 백데이터(gpt_81st_track_b_20261124.json) 조립."""
import json

BASE = "<WORKSPACE>/research/.p81_track_b"
OUT = "<WORKSPACE>/research/evaluation_summaries/gpt_81st_track_b_20261124.json"


def jl(p):
    with open(p, encoding="utf-8") as f:
        return json.load(f)


def main():
    den = jl(f"{BASE}/out/denominator.json")
    us = jl(f"{BASE}/us_snapshot_manifest.json")
    dry = jl(f"{BASE}/dryrun_04h_data.json")
    ver = jl("<WORKSPACE>/research/test_results/verify_p81_track_b_20261124.json")

    markets = {}
    for mk, v in den["markets"].items():
        f = v["five_metrics"]
        b, g = v["variants"]["V0_baseline"], v["variants"]["V1_lowsurge"]
        markets[mk] = dict(
            scope=dict(candidates_fixed=v["n_candidates_fixed"], n_days=v["n_days"],
                       day_first=v["day_first"], day_last=v["day_last"],
                       folds=v["folds"], cost_pct=v["cost_pct"]),
            denominators=dict(baseline=b["denominators"], filter=g["denominators"]),
            scorecard=g["scorecard"],
            five_metrics=dict(
                m1_net_delta_per_kept_fill_pct=f["m1_net_delta_per_kept_fill"],
                m1_losses_avoided_pct=f["m1_losses_avoided"],
                m1_profits_missed_pct=f["m1_profits_missed"],
                m1_net_delta_pct=f["m1_net_delta"],
                m2_mean_delta_per_fill_pct=f["m2_mean_delta_per_fill"],
                m2_base_mean_pct=f["m2_base_mean"], m2_filter_mean_pct=f["m2_filt_mean"],
                m3_sum_delta_pct=f["m3_sum_delta_pct"],
                m3_per_candidate_fixed_pct=f["m3_per_candidate_fixed"],
                m3_base_per_candidate_pct=f["m3_base_per_candidate"],
                m4_per_alert_base_pct=f["m4_per_alert_base"],
                m4_per_alert_filter_pct=f["m4_per_alert_filt"],
                m4_per_alert_delta_pct=f["m4_per_alert_delta"],
                m5_equity_base=f["m5_equity_base"], m5_equity_filter=f["m5_equity_filt"],
                m5_return_base_pct=f["m5_pnl_capital_base"], m5_return_filter_pct=f["m5_pnl_capital_filt"],
                m5_realized_mdd_base_pct=f["m5_realized_mdd_base"],
                m5_realized_mdd_filter_pct=f["m5_realized_mdd_filt"],
                m5_mtm_mdd_base_pct=f["m5_mtm_mdd_base"], m5_mtm_mdd_filter_pct=f["m5_mtm_mdd_filt"],
                m5_fills_base=f["m5_fills_base"], m5_fills_filter=f["m5_fills_filt"],
            ),
            portfolio=dict(baseline=b["portfolio"], filter=g["portfolio"]),
            reproduction_check=v["reproduction_check"],
        )
    out = dict(
        report="research/reports/gpt_81st_track_b_20261124.md",
        directive="research/directives/gpt_81st_directive_20261124.md §3 (①②③④)",
        generated=den["generated"],
        boundary=dict(isolated="research/.p81_track_b/", readonly_db="mode=ro + PRAGMA query_only=ON",
                      telegram_sent=0, real_trading=0, schedule_changed=0, p80_p78_untouched=True),
        deliverable_B=dict(three_market_table=markets, us_snapshot=us),
        deliverable_D_04h=dict(
            action="scheduled-actions/🌅-매일-04시-종합-성과-리뷰-보고서/action.md",
            action_backup="research/.p81_track_b/backup/action_04h.md",
            action_backup_sha256="e8e73d537dfee36f0a6f8485eb7310d2649129b6477f1a10dac444db94be849a",
            added_section="## 2-1. 표준 성과표 필수 규격",
            dryrun_report="research/.p81_track_b/dryrun_04h_report.md",
            dryrun_fields=dict(present=dry["n_present"], checks=dry["n_checks"], spec_ok=dry["spec_ok"]),
            dryrun_rows=dry["rows"], telegram=dry["telegram"],
            live_send_evidence=dict(server_accept="직전 발송 스냅샷 기록 범위만 확인",
                                    device_receipt="미확인", user_read="미확인",
                                    message_count="미측정(발송 원장·message_id 없음)"),
            next_scheduled_run="2026-11-24 04:00 KST (대기, 이번 작업에서 변경 없음)",
        ),
        verification=dict(path="research/test_results/verify_p81_track_b_20261124.json",
                          n_tests=ver["n_tests"], n_pass=ver["n_pass"], n_fail=ver["n_fail"]),
        findings=[
            "제80차가 기록한 'US 백필 때문에 6,815→6,688'은 데이터로 지지되지 않는다. 수신시각 재구성 시 GEN3 변화 0건, 전체 48행뿐.",
            "2차 스캔(6,688·67,783)은 고정 사본에서 샤드 8/8 행수까지 100% 재현.",
            "1차 원장은 2차 스캔이 덮어써 소멸, 00:11:20 코드 이전 버전 백업 없음 → 잔차 127건(전체 941행)은 '당시 관측 여부 미확인'.",
            "UP +0.0988%p는 유지 체결 8,672로 나눈 값이며, 같은 필터의 3슬롯 포트폴리오는 −79.98%→−75.75%로 여전히 큰 손실.",
            "KR·US는 ①·③이 플러스여도 ②(체결당)·④(알림당)가 마이너스 — 필터가 나쁜 쪽을 남겼다.",
            "UP BIT_GEN3 장부 stats.n_closed(584)/sum(+82.719)와 레코드(571/+90.158)가 불일치(13건, 7.44%p).",
            "텔레그램 메시지 수·message_id·단말 수신·열람은 파이프라인이 기록하지 않아 04시 양식의 해당 칸은 현재 '미측정/미확인'.",
        ],
    )
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1, default=str)
    print("saved", OUT, "size", __import__("os").path.getsize(OUT))


if __name__ == "__main__":
    main()
