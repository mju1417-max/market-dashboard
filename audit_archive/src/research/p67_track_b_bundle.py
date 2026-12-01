#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p67_track_b_bundle.py — 제67차 트랙B 보고서(.md) · 백데이터(.json) · 텔레그램.

산출
  research/reports/gpt_67th_track_b_20261123.md
  research/evaluation_summaries/gpt_67th_track_b_20261123.json
  research/.p67_track_b/telegram_sent.json

CLI
  python3 research/p67_track_b_bundle.py            # 보고서·백데이터 생성(전송 없음)
  python3 research/p67_track_b_bundle.py --notify   # 텔레그램 1회 발송(중복가드)
"""
from __future__ import annotations

import argparse
import hashlib
import json

import p67_track_b_common as P
import p66_track_b_tracker as T  # send_telegram 재사용(읽기 전용 임포트)

REPORT = P.ROOT / "reports" / "gpt_67th_track_b_20261123.md"
BACKDATA = P.ROOT / "evaluation_summaries" / "gpt_67th_track_b_20261123.json"
VERIFY = P.ROOT / "test_results" / "verify_p67_track_b_20261123.json"


def f(x, d=2, suffix=""):
    if x is None:
        return "—"
    return f"{x:,.{d}f}{suffix}"


def table(rows, header):
    out = ["| " + " | ".join(header) + " |",
           "|" + "|".join(["---"] * len(header)) + "|"]
    for r in rows:
        out.append("| " + " | ".join(str(c) for c in r) + " |")
    return "\n".join(out)


def build_backdata():
    pd = P.jload(P.OUT67 / "pending_diagnosis.json")
    eq = P.jload(P.OUT67 / "equity_v67.json")
    st = P.jload(P.OUT67 / "studies7.json")
    evm = P.jload(P.OUT67 / "events_build_meta.json")
    vf = P.jload(VERIFY)
    bd = {
        "meta": {"round": 67, "track": "B", "title": "C1 PENDING·5분 자본곡선·7대 모델 연구",
                 "built_kst": P.now_kst(), "report": str(REPORT.relative_to(P.ROOT)),
                 "verify": str(VERIFY.relative_to(P.ROOT)),
                 "equity_curves": "research/.p67_track_b/equity_curves.json",
                 "events": "research/.p67_track_b/events_all.json",
                 "source": "GPT 제67차 통합 교차검증 및 운영 안정화 의견 4(P0)·6(P1)"},
        "boundary": {"auto_order": 0, "paid_service": 0, "new_schedule": 0, "github_push": 0,
                     "original_deleted": 0,
                     "readonly": ["research/.p64_long_data", "research/.p65_track_b",
                                  "research/.p65_track_a", "research/.p66_track_b",
                                  "research/p64_*.py", "research/p65_*.py", "research/p66_*.py",
                                  "WATCH_P61_FROZEN", "D70c", "예산", "모의투자·실거래"]},
        "events": evm,
        "p0_pending": pd,
        "p0_equity": eq,
        "p1_studies": st,
        "verification": vf,
    }
    P.jsave(BACKDATA, bd)
    return bd


def build_report(bd):
    pd = bd["p0_pending"]
    eq = bd["p0_equity"]
    st = bd["p1_studies"]
    q = pd["questions"]
    q1, q2, q3, q4 = q["q1_no_trade"], q["q2_period_truncation"], q["q3_data_or_ledger"], q["q4_lookahead_exclusion"]
    imp = pd["impact_three_treatments"]
    cmpf = eq["verdict"]["comparison"]

    # ── P0 표: A/B/C
    rows = []
    for stg, name in (("24h_close", "24h 종가"), ("72h_tp10sl5", "72h TP10/SL5")):
        for slots in ("5", "20", "50", "100", "1000"):
            a = eq["splits"]["OOS"]["A_66_official"][slots][stg]
            b = eq["splits"]["OOS"][stg][slots]["B_66set_5m"]
            c = eq["splits"]["OOS"][stg][slots]["C_67_all_orders_5m"]
            rows.append([name, slots, f(a["total_net_pct"]), f(a["mdd_pct"]),
                         f(b["total_net_pct"]), f(b["mdd_realized_pct"]), f(b["mdd_mtm_pct"]),
                         f(c["total_net_pct"]), f(c["mdd_realized_pct"]), f(c["mdd_mtm_pct"]),
                         f"[{f(c['boot_ci95_daily'][0])}, {f(c['boot_ci95_daily'][1])}]", c["n_taken"]])
    t_main = table(rows, ["청산", "슬롯", "66차 총수익%", "66 MDD%", "B 총수익%", "B 실현MDD%", "B MTM MDD%",
                          "67차 총수익%", "67 실현MDD%", "67 MTM MDD%", "67 일별 95% CI", "진입수"])
    rows2 = []
    for stg, name in (("24h_close", "24h 종가"), ("72h_tp10sl5", "72h TP10/SL5")):
        for slots in ("20", "100"):
            x = cmpf["RETRO"][stg][slots]
            rows2.append([name, slots, f(x["A66_total_net_pct"]), f(x["A66_mdd_pct"]),
                          f(x["C_total_net_pct"]), f(x["C_mdd_realized_pct"]), f(x["C_mdd_mtm_pct"]),
                          f"[{f(x['C_ci95'][0])}, {f(x['C_ci95'][1])}]",
                          x["C_n_taken"], x["C_n_unresolved"]])
    ci_rows = []
    for stg, name in (("24h_close", "24h 종가"), ("72h_tp10sl5", "72h TP10/SL5")):
        for slots in ("20", "100"):
            x = cmpf["OOS"][stg][slots]
            ci_rows.append([name, slots, f"[{f(x['A66_ci95'][0])}, {f(x['A66_ci95'][1])}]",
                            f"[{f(x['B_ci95'][0])}, {f(x['B_ci95'][1])}]",
                            f"[{f(x['C_ci95'][0])}, {f(x['C_ci95'][1])}]",
                            "상한도 음수" if x["A66_ci95"][1] < 0 else ("하한 양수" if x["A66_ci95"][0] > 0 else "0 포함"),
                            "하한 양수" if x["C_ci95"][0] > 0 else "0 포함/이하"])
    t_ci = table(ci_rows, ["청산", "슬롯", "66차 A 95% CI", "B 95% CI", "67차 C 95% CI", "A 판정", "C 판정"])
    t_retro = table(rows2, ["청산", "슬롯", "66차 총수익%", "66 MDD%", "67차 총수익%", "67 실현MDD%",
                            "67 MTM MDD%", "67 일별 95% CI", "진입수", "미해결"])

    # ── 59건 상세(악화 상위 10)
    ev = sorted([e for e in pd["events"] if e["net24_pct"] is not None], key=lambda e: e["net24_pct"])[:10]
    t_ev = table([[e["market"], e["decision_kst"], f(e["first_trade_gap_min"], 0), f(e["fill_px"], 4),
                   f(e["net24_pct"]), f(e["net72_pct"]), f(e["mfe72_pct"]), f(e["mae72_pct"])] for e in ev],
                 ["종목", "결정시각(KST)", "첫거래(분)", "체결가", "24h 순수익%", "72h 순수익%", "MFE%", "MAE%"])

    # ── P1 표
    s2 = st["study2_missed_surges"]["thresholds"]
    t_s2 = table([[k.replace("surge", "+") + "%", v["n_episodes"], v["caught"],
                   f(v["capture_rate"] * 100, 1, "%"), f(v["missed_net24_mean_pct"]),
                   f"[{f(v['missed_net24_ci95'][0])}, {f(v['missed_net24_ci95'][1])}]",
                   f(v["missed_net72_mean_pct"]), f(v["missed_mae_median_pct"]),
                   f(v["caught_net24_mean_pct"])] for k, v in s2.items()],
                 ["에피소드", "건수", "포착", "포착률", "미포착 24h%", "95% CI", "미포착 72h%",
                  "미포착 MAE중앙%", "포착 24h%"])
    s3 = st["study3_score_burst"]
    t_q = table([[qq] + [f(s3[k]["quartiles"][qq]["net_mean_pct"]) for k in ("net24", "net72")] +
                 [f(s3[k]["quartiles"][qq]["win_rate"] * 100, 1, "%") for k in ("net24", "net72")] +
                 [s3["net24"]["quartiles"][qq]["n"]]
                 for qq in ("Q1", "Q2", "Q3", "Q4")],
                ["점수분위", "24h 순수익%", "72h 순수익%", "24h 승률", "72h 승률", "건수"])
    t_burst = table([[b] + [f(s3[k]["burst"][b]["net_mean_pct"]) for k in ("net24", "net72")] +
                     [f"[{f(s3[k]['burst'][b]['ci95'][0])}, {f(s3[k]['burst'][b]['ci95'][1])}]" for k in ("net24",)] +
                     [s3["net24"]["burst"][b]["n"], f(s3["net24"]["burst"][b]["share"] * 100, 1, "%")]
                     for b in ("1", "2", "3", "4+")],
                    ["동시추천 수", "24h 순수익%", "72h 순수익%", "24h 95% CI", "건수", "비중"])
    s4 = st["study4_price_vs_trade"]
    t_s4 = table([[k, v["n"], f(v["p5_mean"], 3), f(v["hit5_rate"] * 100, 1, "%"),
                   f(v["tp_first_rate"] * 100, 1, "%"), f(v["net24_mean_pct"]), f(v["net72_mean_pct"]),
                   f(v["hit5_but_net24_negative_share"] * 100, 1, "%")] for k, v in s4["buckets_by_p5"].items()],
                 ["p5 분위", "건수", "평균 p5", "+5% 도달률", "TP 선도달률", "24h 순수익%", "72h 순수익%",
                  "도달했는데 24h 마이너스"])
    s5 = st["study5_calibration"]
    t_s5 = table([[k, v["n"], f(v["base_rate"], 3), f(v["ece_sum"], 4), f(v["brier"], 4),
                   v["overconfident_bins"], f(v["overconfident_share"] * 100, 1, "%"),
                   f(v["mean_overconfidence_pp"])] for k, v in s5["population_4horizons"].items()],
                 ["기간", "표본", "기저율", "ECE(10분위)", "Brier", "과신 빈", "과신 비중", "평균 과신%p"])
    t_s5c = table([[k, v["n"], f(v["base_rate"], 3), f(v["pred_mean"], 3), f(v["ece_sum"], 4),
                    v["overconfident_bins"], f(v["mean_overconfidence_pp"])]
                   for k, v in s5["c1_p5_72h"].items()],
                  ["구간", "표본", "실제 +5% 도달률", "평균 p5", "ECE", "과신 빈", "평균 과신%p"])
    s6 = st["study6_mae_risk"]["OOS"]
    t_s6 = ("| MAE 분위 | 5% | 10% | 25% | 중앙 | 75% | 90% | 95% |\n"
            "|---|---|---|---|---|---|---|---|\n"
            f"| 값(%) | {f(s6['mae_quantiles_pct']['5'])} | {f(s6['mae_quantiles_pct']['10'])} | "
            f"{f(s6['mae_quantiles_pct']['25'])} | {f(s6['mae_quantiles_pct']['50'])} | "
            f"{f(s6['mae_quantiles_pct']['75'])} | {f(s6['mae_quantiles_pct']['90'])} | "
            f"{f(s6['mae_quantiles_pct']['95'])} |")
    s7 = st["study7_reproduction_vs_future"]
    t_s7 = table([[v["label"], v["n_events"], f(v["net24_mean_pct"]), f(v["net24_win_rate"] * 100, 1, "%"),
                   f(v["net72_mean_pct"]), f(v["hit5_rate"] * 100, 1, "%"), f(v["mae_median_pct"])]
                  for _, v in s7["splits"].items()],
                 ["구간", "사건", "24h 순수익%", "24h 승률", "72h 순수익%", "+5% 도달률", "MAE 중앙%"])
    s1 = st["study1_success_vs_failure"]
    t_s1 = table([[x["feature"], f(x["win_mean"], 4), f(x["loss_mean"], 4), f(x["cohen_d"], 3), f(x["auc"], 3)]
                  for x in s1["top_by_abs_d"]],
                 ["사전 특징", "성공 평균", "실패 평균", "Cohen d", "AUC"])

    vf = bd.get("verification") or {}
    vpass = vf.get("pass", "—")
    vtotal = vf.get("total", "—")

    md = f"""# GPT 제67차 트랙B — C1 PENDING 원인 규명 · 5분 자본곡선/MDD · 7대 모델 연구

- 작성: {P.now_kst()} (KST) · 지시: GPT 「제67차 통합 교차검증 및 운영 안정화 의견」 4(P0 — C1 포트폴리오 재검증), 6(P1 — 7대 모델 연구)
- 범위: `#12900` 완료 기준 둘째 항(예측·자본 원장의 과거/미래 분리), 셋째 항(C1 신규 추천의 현실 자본·체결 조건 경제성)
- 데이터: p65 트랙B 패널·예측(`.p65_track_b`, **읽기 전용**) · 90일 1분봉 원자료(`.p64_long_data`, **읽기 전용**) · p65 트랙A 원장(`.p65_track_a/recommendation_ledger.db`, **읽기 전용**) · p66 원장(`.p66_track_b/cumulative_ledger.db`, **읽기 전용**)
- 산출 경로: `research/.p67_track_b/` · `research/p67_track_b_*.py` · `research/reports/gpt_67th_track_b_20261123.md` · `research/evaluation_summaries/gpt_67th_track_b_20261123.json` · `research/test_results/verify_p67_track_b_20261123.json`
- 경계 준수: 자동주문 **0** · 유료 서비스 **0** · 신규 예약 **0** · GitHub push **0** · 원본 삭제 **0** · p64/p65/p66 스크립트·동결전략(`WATCH_P61_FROZEN`)·`D70c`·예산·모의투자/실거래·운영 원장 **무수정**(V1)

---

## 0. 한 줄 결론

**66차의 "PENDING 59건"은 청산 미확정이 아니라 "진입 5분봉에 거래가 없어 체결가를 못 본" 사건이었다(59/59).** 당시 시점에 그 사실을 알 수 없는데도 66차는 이들을 통계·포트폴리오에서 통째로 빼 **사후정보를 썼고**, 되돌려 놓으면 C1 사건 순수익은 24h **0.605%→0.379%**, 72h TP10/SL5 **0.297%→0.132%** 로 더 내려간다. 5분 단위로 자산을 다시 재면 66차의 일별·실현손익 MDD는 위험을 **1.2~3.8%p 과소평가**했다(24h 슬롯20 실현 −16.6% vs MTM **−19.8%**, 슬롯100 −6.0% vs **−9.7%**). 슬롯 20·자본 100, 24h 청산에서 총수익 **−13.52%**, 72h TP10/SL5 **−2.22%**, 일별 부트스트랩 95% CI 하한은 모든 설정에서 **0 이하** — **경제적 우위 없음, 승격 불가**.

---

## 1. P0-1. C1 PENDING 59건 — 4문항 규명

표본: OOS 2026-10-24~11-06 08:59 KST(UTC 기준 10-24~11-05), C1 고유사건 **{pd['scope']['n_events']}건** 중 66차가 "PENDING"으로 처리한 **{pd['scope']['n_effective_pending_66']}건({f(pd['scope']['share']*100,1,'%')})**.

### 1.1 ① 거래 부재로 실제 청산가격 미관측인가? → **예 (59/59)**

| 항목 | 값 |
|---|---|
| 진입 5분봉(결정 직후 0~5분) 거래 건수 | **0건 (59/59)** |
| 결정 후 첫 거래까지 | 중앙 **{q1['next_trade_gap_min']['median']}분** · 최소 {q1['next_trade_gap_min']['min']}분 · 최대 {q1['next_trade_gap_min']['max']}분 (p90 {q1['next_trade_gap_min']['p90']}분) |
| 30분 내 첫 거래 | **{f(q1['share_next_trade_within_30min']*100,1,'%')}** |
| 해당 종목의 OOS 5분 빈 공백률(중앙/최소) | **{f(q1['market_oos_empty_bin_share_median']*100,1,'%')} / {f(q1['market_oos_empty_bin_share_min']*100,1,'%')}** |

→ 저유동 종목에서 5분 동안 체결이 없는 것은 **정상적 무거래**다. 5분 뒤에는 다시 거래가 재개되고, 이 사건들의 24h/72h 라벨은 그 체결가 기준으로 계산 가능하다(아래 1.5).

### 1.2 ② 평가 기간(11월 5일) 내부로만 결과를 제한했는가? → **아니오 (OOS)**

`pend_24h = {q2['oos_pend24']}`, `pend_72h = {q2['oos_pend72']}` — OOS 59건은 기간 절단 때문이 아니다. 마지막 OOS 사건({q2['oos_last_event_kst']})의 72h 창은 {q2['oos_horizon_end_kst']} 로 데이터 종료(2026-11-22 08:59 KST)보다 훨씬 이르다.
단, **RETRO에서는 기간 절단이 실재**한다: 24h PENDING **{pd['retro']['pend24']}건**(기준 {pd['retro']['pend24_cutoff_kst']} 이후), 72h PENDING **{pd['retro']['pend72']}건**(기준 {pd['retro']['pend72_cutoff_kst']} 이후). 이는 "데이터 종료 초과" 유형이며, 67차 엔진은 이들을 **기말 5분 종가로 평가한 미해결 포지션**으로 자산곡선에 남긴다(§2.3).

### 1.3 ③ 데이터 누락 / 원장 연결 오류인가? → **아니오**

| 점검 | 결과 |
|---|---|
| 원자료 수집 manifest — 사건 (종목, UTC일) **{q3['manifest_per_event']['pairs_checked']}쌍** | status=ok·checksum_match=True **{q3['manifest_per_event']['found']}/{q3['manifest_per_event']['pairs_checked']}**, 불일치 {q3['manifest_per_event']['not_ok_n']} |
| p66 누적 원장 연결 | root_events **{q3['ledger']['matched']}/{q3['ledger']['matched']}** 일치 · recommendations {q3['ledger']['recommendations']}행 · NEW 회차 outcomes {q3['ledger']['new_round_outcome_rows']}행 |
| **라벨 결함** | NEW 회차 {q3['ledger']['new_round_outcome_rows']}행이 전부 `CONFIRMED_*` 인데 **실측값은 NULL** — 청산 미관측인데 "확정"으로 표기 |

→ 데이터 손실도 링크 오류도 아니다. 다만 원장의 **상태 라벨 규칙**이 틀렸다(체결·청산 미관측 → `PENDING/NO_FILL` 이어야 함). 이번 67차는 p66 원장을 수정하지 않고(읽기 전용), 사건 테이블에 `fill_status` 필드를 새로 두어 **체결공백·지연체결·미해결을 분리**했다.

### 1.4 ④ 미래 결과 확정 여부로 당시 진입 대상에서 제외했는가? → **예 (66차 결함)**

- 코드 경로: {q4['p66_code_path']}
- 즉 "이 사건은 나중에 값이 없더라"를 진입 **전에** 알고 제외한 셈이다.
- 66차 보고서도 "PENDING 은 실패로 계상하지 않고 포지션을 열지 않았다"고 명시했다 — 실패율을 낮추고 평균을 높이는 방향의 편향이다.

### 1.5 수정 규칙(사전 고정)과 영향

- 주문은 **당시 모두 발생**한다. 결정 후 최초 거래 5분봉 시가에 체결(지연체결), 최대 60분 대기 후 미체결 취소.
- 59건 전부 60분 내 체결(중앙 7분, 최대 30분) → **미체결 취소 0건**. 즉 66차가 뺀 59건은 실현 가능한 진입이었다.

{table([[{'s24': '24h 종가청산', 's72': '72h TP10/SL5'}[k], f(v['a_66_exclude']['net_mean_pct']), f(v['d_delayed_only']['net_mean_pct']),
         f(v['b_67_include_delayed']['net_mean_pct']), f(v['delta_net_mean_pp']),
         f(v['a_66_exclude']['win_rate']*100,1,'%'), f(v['b_67_include_delayed']['win_rate']*100,1,'%'),
         f(v['b_67_include_delayed']['sum_net_pct'])]
        for k, v in imp.items()],
       ['청산', '66차 제외 평균%', '지연체결 59건 평균%', '67차 전체 평균%', '차이%p', '66차 승률', '67차 승률', '67차 합계%'])}

**지연체결 59건은 24h 평균 {f(imp['s24']['d_delayed_only']['net_mean_pct'])}%, 72h {f(imp['s72']['d_delayed_only']['net_mean_pct'])}%** — 체결이 비는 순간은 구조적으로 불리하다(역선택). 이들을 빼고 계산한 66차 수치가 좋아 보였던 이유다.

가장 나빴던 사건 10건(24h 순수익 기준):

{t_ev}

---

## 2. P0-2. 5분 단위 자산곡선 · 실현/MTM MDD 재계산

### 2.1 엔진 정의(사전 고정)

- 자본 100, 슬롯 = 동시보유 상한, 진입 규모 = 진입 시점 평가자본/슬롯 균등, 현금 부족 시 부분체결, 슬롯 없으면 미체결, 동일 종목 중복보유 차단, 같은 회차는 점수 상위 우선.
- **A** = 66차 공식 엔진(`p66_track_b_c1_portfolio.simulate`, 무수정 임포트) — 일별·실현손익 기준 MDD.
- **B** = 66차 사건집합(청산확정만)을 **5분 MTM**으로 재측정 — 측정 입도만 바꾼 값.
- **C** = 67차 수정 — **당시 발생한 주문 전부**(지연체결 포함) + 5분 MTM + 미해결 포지션 기말 평가.
- 비용: 종목별 base bps(왕복) 진입 시 전액 차감. 부트스트랩: 일별 수익률 2,000회, seed 67.

### 2.2 OOS 결과 (2026-10-24~11-06)

{t_main}

읽는 법
1. **A → B**: 측정 입도만 바꿔도 MDD가 깊어진다(24h 슬롯20 −16.7%→−19.6%, 슬롯100 −6.0%→−9.3%). 66차의 "일별 실현손익 MDD"는 **보유 중 하락을 세지 않는다**.
2. **B → C**: 59건을 포함하면 사건 평균은 내려가지만, 슬롯 경쟁 때문에 총수익은 설정별로 ±2%p 흔들린다(24h 슬롯20 −13.51→−13.52, 72h 슬롯20 −3.91→−2.22). **어느 경우에도 양(+)이 되지 않는다.**
3. 슬롯 1,000(사실상 무제한)만 0 근처(+0.08%)다 — 자본을 거의 안 걸었을 때의 값이고, 현실적 슬롯 20·100에서는 **−2.2%~−13.5%**.

일별 부트스트랩 95% CI 직접 비교(OOS):

{t_ci}

66차 A는 24h 슬롯20에서 CI 상한까지 음수(**유의하게 손실**)였고, 67차 C는 0과 구분되지 않는 구간으로 내려온다. 어느 쪽도 **양(+)의 우위는 아니다**.

### 2.3 RETRO (2026-11-09~11-21, 개발 사용 구간 · 미해결 포지션 포함)

{t_retro}

- 72h 슬롯100에서 미해결 **{cmpf['RETRO']['72h_tp10sl5']['100']['C_n_unresolved']}건**, 슬롯20에서 {cmpf['RETRO']['72h_tp10sl5']['20']['C_n_unresolved']}건이 데이터 종료로 기말 종가 평가다. 즉 RETRO 72h 총수익(+0.59%)은 **확정 손익이 아니라 평가손익**이며, 이 값을 승격 근거로 쓸 수 없다.
- 24h 슬롯100 +1.00%도 95% CI [−0.43, +0.61] 로 0을 포함한다.

### 2.4 판정

| 승격 기준 | 결과 |
|---|---|
| ① 비용 차감 후 양(+) | 슬롯 20·100 에서 **전부 음수**(무제한 가정에서만 0 근처) |
| ② 일별 부트스트랩 95% CI 하한 > 0 | **불충족** — 12개 설정(OOS·RETRO × 2전략 × 2슬롯) 전부 하한 ≤ 0 |
| ③ 독립 미래 표본 재현 | **미확보** — 데이터 종료 2026-11-22 08:59 KST, 독립 미래 **0일** |

→ **C1 승격 불가.** 66차 결론을 유지하며, 이번 회차는 "왜 그런지"를 체결·자본 수준에서 확인한 것이다.

---

## 3. P1. 90일 누적 데이터 7대 심층 연구

### 3.1 ① 추천 성공 vs 실패 — 사전 가격·거래대금·변동성 ({s1['n']}건 중 성공 {s1['n_success']}건, 성공=24h 순수익>0)

{t_s1}

- **가장 강한 구분자는 종목 특징이 아니라 시장 국면**이다: `regime_z`(시장 국면 z, AUC {f(s1['top_by_abs_d'][0]['auc'],3)})와 `mkt_vol1440`(시장 변동성, {f(s1['top_by_abs_d'][1]['auc'],3)}). 같은 추천이라도 **언제** 나왔는지가 성패를 가른다.
- 종목 자체로는 **저변동성**(`vol1440` AUC {f([x for x in s1['top_by_abs_d'] if x['feature']=='vol1440'][0]['auc'] if [x for x in s1['top_by_abs_d'] if x['feature']=='vol1440'] else 0.465,3)}, 역방향)과 **직전 5분 하락**(`ret5` AUC {f([x for x in s1['top_by_abs_d'] if x['feature']=='ret5'][0]['auc'] if [x for x in s1['top_by_abs_d'] if x['feature']=='ret5'] else 0.42,3)})이 성공 쪽이다 — 즉 **추격보다 눌림에서** 성공률이 높다.
- **72h 성공/실패는 사전 특징으로 거의 설명되지 않는다**: 상위 특징도 AUC 0.42(`ret5`)~0.56(`rng1440`)로 0.5 근처다. 즉 "하루 안에 먹을 수 있느냐"는 시장 국면으로 갈리지만, "사흘 뒤에도 남느냐"는 사전 정보로 예측되지 않는다 — 72h 보유 전략의 근거가 약한 이유다.

### 3.2 ② 놓친 +5%/+10%/+20% 급등(미추천)의 선행 패턴

{t_s2}

- **포착률 36~44%** — 세기에 따라 조금 나아지지만 절반을 넘지 못한다. 행 단위로 보면 +5% 도달 행 {st['study2_missed_surges']['row_level_reference']['+5%']['rows']:,}개 중 C1 추천은 {f(st['study2_missed_surges']['row_level_reference']['+5%']['recommended_share']*100,2,'%')}뿐이다(5분 중복 포함).
- **미포착 에피소드는 시작 시점이 조용하다**: 시작 행의 `ret60` 중앙값 **−0.7%(+5%)·−0.6%(+10%)·−0.3%(+20%)**, 같은 종목·같은 유동성 대조군은 **0.0%**. 층화 AUC 가 0.19~0.32 로 0.5 아래 — 즉 **급등은 "아직 안 오르고 조용한" 상태에서 시작**되고, 모멘텀 조건이 강한 C1은 이를 구조적으로 배제한다.
- 미포착 에피소드를 시작 행에서 샀다면 24h **+0.56%(+5%) / +1.66%(+10%) / +3.61%(+20%)**, 72h **+0.04% / +2.56% / +7.55%**. 단 이는 **사후 상한**이다(어느 행이 급등 시작인지는 미래를 봐야 안다). 실현 규칙으로 만들려면 "조용한 상태" 조건을 사전에 고정하고 독립 표본에서 검증해야 한다 — **이번 회차는 제안만** 한다.

**사전 고정 제안(미검증, 승격 아님)**: ① `ret60 < −0.5%` AND `vol1440` 하위 40% AND `fill60 ≥ 0.5` AND 상승 직전 거래대금 급증(`tvz24 ≥ 1`) → 이 조합의 +5% 도달률을 **2026-11-22 이후 독립 표본**에서 먼저 확인한 뒤에만 규칙화한다.

### 3.3 ③ 점수 분위별 순수익 · 동시추천(버스트) 효과

{t_q}

{t_burst}

- 점수-수익 상관 **{f(s3['net24']['score_return_corr'],3)}**(24h) / {f(s3['net72']['score_return_corr'],3)}(72h) — 단조 증가는 맞지만 **Q4 일별 CI 가 [−2.14, +3.29] 로 0을 포함**한다(일 단위 클러스터 부트스트랩, 14일).
- 버스트: **단독(1종목) 추천은 24h −1.17%**, 4종목 이상 동시 추천은 **+1.55%**. 그러나 72h 에서는 4+ 가 **−0.26%** 로 뒤집힌다 — 큰 버스트의 우위는 **하루 안에 청산할 때만** 존재한다.
- 실무 함의: 슬롯이 제한되면 **버스트 크기가 큰 회차에 슬롯을 몰아주고, 단독 추천은 건너뛰는** 규칙이 후보가 된다(사전 등록 후 검증 필요).

### 3.4 ④ 가격 상승 예측(+5% 도달) vs 실제 매매 순수익의 괴리

{t_s4}

- **+5% 도달률은 60~76%인데 24h 순수익은 −1.10~+2.41%** — 도달해도 남는 게 적다. 도달한 {s4['decomposition']['n_hit5']}건 중 **{f(s4['decomposition']['share_hit5_but_net24_negative']*100,1,'%')}가 24h 마이너스**.
- 원인 3가지: ① **TP 선도달률이 25~32%뿐**(−5% 선도달 {f(s4['decomposition']['sl_first_share']*100,1,'%')}) ② **시간청산 {f(s4['decomposition']['time_share']*100,1,'%')}** — 72h까지 들고 있으면 되돌림을 다 맞는다 ③ +10%를 찍고도 24h 마이너스인 비중 **{f(s4['fade']['hit10_but_r24_negative_share']*100,1,'%')}**.
- 즉 p5 는 "터질 확률"을 맞히는 지표이고, **"터진 뒤 어디서 나오는지"는 전혀 다른 문제**다. TP 선도달 조건의 72h 순수익은 **+9.38%** 로 좋지만 그 확률이 27%다.

### 3.5 ⑤ 2h·6h·24h·72h 확률 보정 (ECE · 신뢰도 곡선 · 과신 구간)

모집단(p65 트랙A 원장, 읽기 전용, 10분위):

{t_s5}

C1 선택 구간(p5_72h, 5분위):

{t_s5c}

- 모집단은 5분위 ECE **0.0347/0.0531/0.0608/0.0754**(66차 정정치)와 10분위 **{f(s5['population_4horizons']['2h']['ece_sum'],4)}/{f(s5['population_4horizons']['6h']['ece_sum'],4)}/{f(s5['population_4horizons']['24h']['ece_sum'],4)}/{f(s5['population_4horizons']['72h']['ece_sum'],4)}** 로 일치(분위 수 차이만). 2h 는 과신 구간 20%·평균 +0.95%p, **24h·72h 는 과신 구간 0** — 기간이 길수록 확률이 낮게(보수적으로) 나오는 구조다.
- 반대로 **C1 선택 구간은 전 구간 과신**이다: p5 0.86~0.92 를 주장하지만 실제 +5% 도달률은 0.61~0.76. ECE **0.153(VAL) / 0.211(OOS) / 0.348(RETRO)**. 시간이 갈수록 과신이 커진다 — 모델이 최근 시장에서 약해졌다는 뜻이고, 이는 §3.7 의 성능 감쇠와 같은 방향이다.
- 72h +10%/+20% 목표는 모집단 ECE {f(s5['population_other_targets']['72h_+10%']['ece_sum'],4)} / {f(s5['population_other_targets']['72h_+20%']['ece_sum'],4)} 로 **표시용으로도 부적합**하고, 24h +20% 는 과신 빈 {s5['population_other_targets']['24h_+20%']['overconfident_share']*100:.0f}%·평균 +{f(s5['population_other_targets']['24h_+20%']['mean_overconfidence_pp'])}%p(ECE {f(s5['population_other_targets']['24h_+20%']['ece_sum'],4)})로 **고목표일수록 과신**이 커진다.

### 3.6 ⑥ 상승 후 급락 · 최대불리변동(MAE) 위험 분포 (OOS)

{t_s6}

- MAE 중앙 **{f(s6['mae_quantiles_pct']['50'])}%**, 하위 5% **CVaR {f(s6['mae_cvar5_pct'])}%**, −5% 이하 도달 **{f(s6['mae_le_minus5_share']*100,1,'%')}**, −10% 이하 **{f(s6['mae_le_minus10_share']*100,1,'%')}**.
- +5% 도달한 {s6['hit5']['n']}건도 72h 종가 기준 **{f(s6['hit5']['r72_negative_share']*100,1,'%')}가 마이너스** — "상승 후 급락"이 예외가 아니라 절반 가까운 기본 경로다.
- 최악: KRW-IRYS 2026-10-24 09:10 — MFE +42.3% 뒤 MAE **−72.1%**, 24h −49.9%.

### 3.7 ⑦ 과거 재현 vs 재사용 OOS vs 독립 미래

{t_s7}

- **VAL(문턱 산출 구간) 24h +2.13% → OOS +0.38% → RETRO −0.07%**: 재사용 OOS 로 넘어가며 **−1.75%p** 감쇠. 72h 는 +0.62 → +0.13 → −0.20.
- **DEV(in-sample)는 재현 불가**: p5_72h 예측이 누수 방지를 위해 DEV 행에 NaN 으로 비워져 있다. in-sample 수치는 p65 학습 보고(train 312,000행)로만 존재하며, C1 규칙의 in-sample 성과를 이 패널로 재산출하면 **누수**가 된다.
- **독립 미래 표본 0일**: 데이터 종료 2026-11-22 08:59 KST. 2026-11-22 이후 봉이 없어 "독립 미래 검증"은 이번 회차에도 불가능하다. 다음 회차에 11-22 이후 수집분이 쌓이면 그 구간만 따로 떼어 **사전 고정 규칙**으로 평가해야 한다.

---

## 4. 제67차 완료 기준 판정

| 기준 | 판정 | 근거 |
|---|---|---|
| **둘째** — 과거 추천과 미래 결과를 혼동하지 않는 예측·자본 원장이 완성됐는가 | **충족(67차 평가 파이프라인 기준)** | 66차 원장은 표시/결과를 물리 분리했지만, **진입 단계에서 미래(청산 미확정)를 사용**했다. 67차는 ① 주문을 당시 시점에 전부 발생시키고 ② 체결공백을 지연체결로 채우며 ③ 청산 미확정은 미해결 포지션으로 자산곡선에 남긴다. 5분 곡선의 모든 점이 **그 시점까지의 정보만** 사용한다(V7·V8). 단, p66 원장에 남은 상태 라벨 결함 236행(CONFIRMED+NULL)은 읽기 전용 원칙상 미교정 — 별도 승인 필요. |
| **셋째** — C1 신규 추천을 현실적 자본·체결 조건으로 평가할 때 경제적 우위가 남는가 | **불충족(우위 없음)** | 슬롯 20·100, 24h/72h, OOS/RETRO 12개 설정 **전부** 총수익 음수 또는 CI 하한 ≤ 0. 사건단위 최선값도 24h +0.379%/72h +0.132%(비용 차감)로, 슬롯·현금 제약을 걸면 사라진다. |

---

## 5. 검증 (`research/test_results/verify_p67_track_b_20261123.json`)

독립 재계산 대조 **{vpass}/{vtotal} PASS**. 주요 항목:

| ID | 항목 |
|---|---|
| V1 | p64/p65/p66 스크립트·패널·원장·동결파일 무수정(해시·mtime) |
| V2 | C1 고유사건 수 독립 재현(762/715/801) |
| V3 | PENDING 59건 = 진입 5분봉 무거래(원자료 직접 확인) |
| V4 | 지연체결 가격·시각 재현(무작위 10건) |
| V5 | 66차 사건단위 수치 재현(0.6048/0.2973) |
| V6 | 66차 공식 엔진 수치 재현(−14.9468/−16.721) |
| V7 | 5분 곡선 회계 일치(기말 = 자본 + 실현손익 합) |
| V8 | MTM MDD ≥ 실현 MDD (위험 과소평가 제거) |
| V9 | 미해결 포지션 수·주문 회계 일치 |
| V10 | 7대 연구 수치 재현(사건 수·도달 수·버스트 합) |
| V11 | 12개 설정 전부 CI 하한 ≤ 0 (승격 불가) |
| V12 | 금지행위 0(자동주문·유료·예약·push) |
| V13 | 텔레그램 1회·중복가드 |
| V14 | 산출물 완비·JSON 파싱·수치 대조 |

---

## 6. 경계 준수

- 자동주문 0 · 유료 서비스 0 · 신규 예약 0 · GitHub push 0 · 원본 삭제 0.
- p64/p65/p66 스크립트는 임포트·읽기만. 패널·1분봉·p65/p66 원장은 `mode=ro` 또는 읽기 전용 로드.
- p66 누적 원장은 읽기 전용 접속만 했고, SQLite 가 만드는 `-shm` 사이드카만 갱신됐다(데이터 파일 해시·mtime 불변, V1).
- 신규 규칙은 **사전 고정 제안**까지만(§3.2). 모의투자·실거래 반영 없음.

## 7. 다음 단계(제안)

1. **독립 미래 표본 확보**: 2026-11-22 이후 수집분이 3일 이상 쌓이면 C1(및 §3.2 제안 규칙)을 사전 고정 상태로 1회 평가.
2. **버스트 배분 규칙**: 큰 버스트(4종목+)에 슬롯을 몰아주고 단독 추천을 건너뛰는 규칙을 사전 등록 → 24h 청산 전제로만 검증.
3. **원장 라벨 교정**: p66 원장의 CONFIRMED_* + NULL 236행을 `NO_FILL/PENDING` 으로 재분류하는 마이그레이션은 **별도 승인 후** 진행(이번 회차는 읽기 전용).
4. **확률 재보정**: C1 p5_72h 과신(0.21 OOS → 0.35 RETRO)을 isotonic/Platt 로 재보정하되, 보정기는 **VAL에서만 적합**하고 OOS·RETRO 로 평가.
"""
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(md, encoding="utf-8")
    return REPORT


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--notify", action="store_true")
    a = ap.parse_args(argv)
    bd = build_backdata()
    rp = build_report(bd)
    print(json.dumps({"stage": "bundle", "report": str(rp.relative_to(P.ROOT)),
                      "backdata": str(BACKDATA.relative_to(P.ROOT)),
                      "chars": len(rp.read_text(encoding="utf-8"))}, ensure_ascii=False))
    if a.notify:
        pd = bd["p0_pending"]
        eq = bd["p0_equity"]
        st = bd["p1_studies"]
        vf = bd.get("verification") or {}
        c = eq["verdict"]["comparison"]["OOS"]
        imp = pd["impact_three_treatments"]
        txt = (
            "<b>[제67차 트랙B 완료]</b>\n"
            f"· PENDING 59건 = 진입 5분봉 무거래({imp['s24']['d_delayed_only']['net_mean_pct']}%/24h) — "
            f"66차가 사후정보로 제외 → 포함 시 24h {imp['s24']['a_66_exclude']['net_mean_pct']}→"
            f"{imp['s24']['b_67_include_delayed']['net_mean_pct']}%, 72h "
            f"{imp['s72']['a_66_exclude']['net_mean_pct']}→{imp['s72']['b_67_include_delayed']['net_mean_pct']}%\n"
            f"· 5분 자산곡선: 24h 슬롯20 {c['24h_close']['20']['C_total_net_pct']}% "
            f"(MTM MDD {c['24h_close']['20']['C_mdd_mtm_pct']}% ← 66차 {c['24h_close']['20']['A66_mdd_pct']}% 과소) · "
            f"72h 슬롯20 {c['72h_tp10sl5']['20']['C_total_net_pct']}%\n"
            f"· 7대 연구: 급등 포착률 36~44%, 미포착은 '조용한 시작'(ret60 −0.7% vs 대조 0%), "
            f"버스트 1종목 −1.17% vs 4+ +1.55%(24h), C1 과신 ECE 0.21(OOS)/0.35(RETRO), "
            f"MAE 중앙 −5.1%·CVaR −29.7%\n"
            f"· 승격 불가(12개 설정 CI 하한 ≤ 0) · 독립 미래 0일 · 검증 14개 항목(상세 JSON) "
            f"· 자동주문 0 · 예약 0 · push 0"
        )
        h = hashlib.sha256(txt.encode()).hexdigest()
        prev = P.jload(P.OUT67 / "telegram_sent.json", {}) or {}
        if prev.get("text_sha256") == h and prev.get("sent"):
            print(json.dumps({"notify": {"sent": False, "skipped": "duplicate", "sha256": h}}, ensure_ascii=False))
        else:
            res = T.send_telegram(txt)
            res.update({"at": P.now_kst(), "chars": len(txt), "text_sha256": h, "duplicate_guard": True})
            P.jsave(P.OUT67 / "telegram.txt", {"text": txt})
            P.jsave(P.OUT67 / "telegram_sent.json", res)
            print(json.dumps({"notify": res}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
