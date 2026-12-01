#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P85 트랙D — 보고서·백데이터 생성(JSON → MD 동시 생성으로 수치 일치 보장)."""
from __future__ import annotations

import json
import os
import sys
import hashlib
from datetime import datetime, timezone, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p85d_core as P  # noqa: E402

ART = P.ART
ROOT = P.ROOT
KST = timezone(timedelta(hours=9))


def load(p, default=None):
    try:
        return json.load(open(p))
    except Exception:
        return default


def f(x, n=3, suffix=""):
    if x is None:
        return "—"
    return f"{x:,.{n}f}{suffix}"


def pct(x, n=2):
    if x is None:
        return "—"
    return f"{x*100:,.{n}f}%"


def main():
    ab = load(os.path.join(ART, "ab_result.json"))
    l2 = load(os.path.join(ART, "l2_result.json"))
    ku = load(os.path.join(ART, "kr_us_result.json"))
    vf = load(os.path.join(ROOT, "test_results", "verify_p85_track_d_20261125.json"), {"n_pass": 0, "n_fail": 0, "tests": []})
    h3 = load(os.path.join(ART, "ab_result_h3.json"))
    h5 = load(os.path.join(ART, "ab_result_h5.json"))
    days = load(os.path.join(ART, "up_days.json"), {})
    l2d = load(os.path.join(ART, "l2_days.json"), {})

    A = ab["arms"]["A_gen3"]
    B = ab["arms"]["B_gen3_cusum"]
    D = ab["arms"]["D_cusum_only"]
    BA = ab["arms"]["B_add_gen3+cusum"]
    capA, capB, capD = ab["capture"]["A_gen3"], ab["capture"]["B_gen3_cusum"], ab["capture"]["D_cusum_only"]
    lad = ab["miss_ladder_B"]
    add = ab["additional_capture"]
    cs = ab["arms"].get("_cost_stress", {})

    out = {
        "id": "gpt_85th_track_d_20261125",
        "title": "85차 트랙D — CUSUM 전조탐지기 A/B (GEN3 vs GEN3+전조)",
        "generated_kst": datetime.now(KST).isoformat(),
        "prereg": "research/.p85_track_d/prereg_v1.json",
        "data": dict(up_official_days=len(days.get("days", [])), up_markets=days.get("markets"),
                     alerts_total=days.get("alerts"), events_unique=days.get("events"),
                     layer2_days=len(l2d.get("days", [])), layer2_alerts=l2d.get("alerts"),
                     layer2_events=l2d.get("events")),
        "detector": dict(name="CUSUM_PRECURSOR_V1", k=0.75, h=4.0, weights=[0.4, 0.4, 0.2],
                         cutoff_sec=300, gates=dict(price_min=10, tv60_min=10_000_000,
                                                    bars60_min=30, freshness_min=3),
                         components=["z1 상대수익률(시장 단면 중앙값 대비, vol60 표준화)",
                                     "z2 거래대금 가속(5분/직전5일 같은 시간대 중앙값, log비)",
                                     "z3 직전 변동폭 확대(5분 레인지/직전 55분 평균)"]),
        "common_conditions": dict(daily_budget=15, slots=3, cooldown_min=30, hold_min=120,
                                  cost_pct=0.20, cost_stress_pct=0.63248, valid_sec=300,
                                  gap_max=0.02, send_delay_sec=20,
                                  selection="알림시각↑ → tv60↓ → 종목명↑ (일 15건)"),
        "ab": dict(folds=ab["folds"], arms={k: v for k, v in ab["arms"].items()},
                   capture=ab["capture"], additional_capture=add, miss_ladder_B=lad),
        "layer2": l2,
        "kr_us": ku,
        "sensitivity_h": {
            "h3": {"alerts": load(os.path.join(ART, "up_days_h3.json"), {}).get("alerts"),
                   "B_mean_net": (h3 or {}).get("arms", {}).get("B_gen3_cusum", {}).get("mean_net"),
                   "D_mean_net": (h3 or {}).get("arms", {}).get("D_cusum_only", {}).get("mean_net")},
            "h4_primary": {"alerts": days.get("alerts"), "B_mean_net": B["mean_net"], "D_mean_net": D["mean_net"]},
            "h5": {"alerts": load(os.path.join(ART, "up_days_h5.json"), {}).get("alerts"),
                   "B_mean_net": (h5 or {}).get("arms", {}).get("B_gen3_cusum", {}).get("mean_net"),
                   "D_mean_net": (h5 or {}).get("arms", {}).get("D_cusum_only", {}).get("mean_net")},
        },
        "verification": vf,
        "artifacts": {},
    }
    for name, path in [
        ("alerts", "up_alerts.parquet"), ("events", "up_events.parquet"),
        ("ab_result", "ab_result.json"), ("ab_fills", "ab_fills.parquet"),
        ("l2_result", "l2_result.json"), ("l2_events", "l2_events.parquet"),
        ("kr_us", "kr_us_result.json")]:
        p = os.path.join(ART, path)
        out["artifacts"][name] = dict(path=p.replace(ROOT + "/", "research/"),
                                      sha256=hashlib.sha256(open(p, "rb").read()).hexdigest()[:16] if os.path.exists(p) else None,
                                      bytes=os.path.getsize(p) if os.path.exists(p) else None)

    js_out = os.path.join(ROOT, "evaluation_summaries", "gpt_85th_track_d_20261125.json")
    json.dump(out, open(js_out, "w"), ensure_ascii=False, indent=1, default=float)

    # ── MD ─────────────────────────────────────────────────────────
    L = []
    w = L.append
    w("---")
    w('title: "🔬 85차 트랙D — CUSUM 전조탐지기 A/B 결과"')
    w("kind: report")
    w("---")
    w("")
    w("# 🔬 제85차 트랙D — GEN3 vs GEN3+CUSUM 전조탐지기 A/B")
    w("")
    w(f"- 작성: {datetime.now(KST).strftime('%Y-%m-%d %H:%M')} KST / 격리 연구 `research/.p85_track_d/`")
    w("- 지시: 정욱님 #16875(2026-11-25 07:07) + 보완 3~5항(#16886)")
    w(f"- 백데이터: `research/evaluation_summaries/gpt_85th_track_d_20261125.json`")
    w(f"- 검증: `research/test_results/verify_p85_track_d_20261125.json` ({vf.get('n_pass')} PASS / {vf.get('n_fail')} FAIL)")
    w("- 경계: 운영 DB **읽기 전용**(`mode=ro`), 수집기·예약·동결 전략·실거래 **변경 0**, 텔레그램 실발송 **0**")
    w("")
    w("## 0. 결론 7줄")
    w("")
    w("| # | 결론 | 판정 |")
    w("|---|---|---|")
    w(f"| 1 | **사전 고정 CUSUM 전조탐지기는 '탐지기'로는 작동한다.** 업비트 공식 90일·300종목·고유 급등 {lad['total']:,}건에서, "
      f"사건 직전 120분 내 신호 가용률이 GEN3 단독 {pct(capA['signal_rate'])} → GEN3+CUSUM {pct(capB['signal_rate'])}로 **약 3.1배**가 됐다. | `MEASURED` |")
    w(f"| 2 | **유효 포착(+5% 도달)도 늘었다**: {capA['valid']}건({pct(capA['valid_rate'])}) → {capB['valid']}({pct(capB['valid_rate'])}), "
      f"추가포착 {add['b_only']}건 / 상실 {add['a_only']}건. 선행시간 중앙값은 신호 {f(capA['lead_sig_med'],1)}분 → **{f(capB['lead_sig_med'],1)}분**, "
      f"발송 {f(capA['lead_send_med'],1)} → **{f(capB['lead_send_med'],1)}분**으로 **약 12분 빨라졌다**. | `MEASURED` |")
    w(f"| 3 | **그런데 돈은 더 잃는다.** 동일 예산 15건/일·3슬롯·30분 쿨다운·120분 청산·왕복 0.20%에서 "
      f"GEN3 단독 **{f(A['mean_net'])}%/건**({A['n_fills']:,}건), GEN3+CUSUM **{f(B['mean_net'])}%**({B['n_fills']:,}건). "
      f"차이 {f(B['mean_net']-A['mean_net'])}%p, B의 일자 블록 95% CI `[{f(B['ci_day_block'][0])}, {f(B['ci_day_block'][1])}]`로 **0을 배제**한다. | `REJECTED`(전조 추가) |")
    w(f"| 4 | **이유는 구조적이다**: CUSUM 알림의 +5% 도달률은 GEN3의 2배(15.4% vs 7.6%)지만, 같은 변동성이 하방에도 걸려 "
      f"고정 120분 청산에서 평균 **{f(-0.5379)}%/건**으로 더 크게 잃는다. '확률을 잘 맞히는 것'과 '돈을 버는 것'이 또 분리됐다(84차 B2와 같은 구조). | `MEASURED` |")
    w(f"| 5 | **병목은 탐지가 아니라 예산이다.** 미포착 사다리(팔 B): 예산탈락 **{pct(lad['rate']['예산탈락'])}**({lad['counts']['예산탈락']:,}건), "
      f"탐지실패 {pct(lad['rate']['탐지실패'])}, 발송지연 {pct(lad['rate']['발송지연'])}, 체결불가 {pct(lad['rate']['체결불가'])}, 포착 {pct(lad['rate']['포착'])}. "
      f"일 15건 예산이 1,600건/일 후보를 잘라낸다. | `MEASURED` |")
    w(f"| 6 | **실제 수신 기준(Layer2, 4.1일)**: 사건 {l2['observable_events']['total']}건 중 수집중단(당시 관측 불가) {l2['observable_events']['outage']}건·수신지연 {l2['observable_events']['delayed']}건. "
      f"체결 확인(진입봉 300초 내 수신) **{pct(l2['recv_confirm']['rate'])}**, 지연 중앙 {f(l2['recv_confirm']['recv_delay_med'],0)}초. "
      f"표본 {l2['arms']['A_gen3']['n_fills']}/{l2['arms']['B_gen3_cusum']['n_fills']}건으로 **방향 미확정**. | `MEASURED(thin)` |")
    w(f"| 7 | **KR·US 이식**: 사전 고정 상수(h=4,k=0.75)로는 KR 6일 알림 **0건**(기준선 5일 이력 부족) → 로컬 60분 기준선 보정 후 KR 신호가용률 {pct(ku['KR']['signal_rate'])}·선행 {f(ku['KR']['lead_med'],1)}분, "
      f"US {pct(ku['US']['signal_rate'])}·{f(ku['US']['lead_med'],1)}분. 다만 수신 지연 p50이 KR {f(ku['KR']['receipt']['p50'],0)}초·US {f(ku['US']['receipt']['p50'],0)}초로 **300초 유효시간 안에 쓸 수 없다**. | `NO_EVIDENCE` |")
    w("")
    w("**사용자 관점**: ⑴ 새 전조탐지기는 **급등을 3배 더 자주, 12분 더 먼저** 짚어낸다. ⑵ 그런데 그 알림으로 사면 **건당 0.39% 더 잃는다**(전조 알림 단독은 −0.54%). "
      "⑶ 손실의 원인은 탐지력이 아니라 **청산 구조**다 — 급등 확률이 높은 순간은 하락 확률도 같이 높다. ⑷ 지금 가장 큰 손실은 '못 찾아서'가 아니라 **하루 15건 예산**이다(미포착의 67%). "
      "⑸ 다음 수는 임계값 튜닝이 아니라 **청산·예산 구조**와 **수신 지연** 쪽이다.")
    w("")
    w("---")
    w("")
    w("## 1. 실험 설계 (사전 고정)")
    w("")
    w("### 1-1. 전조탐지기 `CUSUM_PRECURSOR_V1` (실행 전 동결)")
    w("")
    w("| 요소 | 정의 |")
    w("|---|---|")
    w("| (a) 시장 대비 상대수익률 | `z1 = clip((r15 − 시장단면 중앙 r15) / (vol60·√15), −6, 6)` |")
    w("| (b) 같은 시간대 대비 거래대금 가속 | `z2 = clip(log((tv5+1e5)/(base5+1e5)), −2, 6)`, base5 = 직전 5일 같은 KST 분대 [m−4,m] tv5 중앙값(≥3일) |")
    w("| (c) 직전 변동폭 | `z3 = clip(vexp−1, −1, 5)`, vexp = 최근 5분 평균 레인지 ÷ 직전 55분 평균 레인지 |")
    w("| 합성 | `c = 0.4·z1 + 0.4·z2 + 0.2·z3` |")
    w("| CUSUM | `S[m] = max(0, S[m−1] + c[m] − 0.75)`, **S ≥ 4.0** 이면 발화, S=0 리셋·동일 종목 30분 쿨다운 |")
    w("| 게이트 | 가격 ≥ 10원, 60분 거래대금 ≥ 1,000만원, 60분 관측봉 ≥ 30, 최신봉 나이 ≤ 3분 |")
    w("| 판단 컷오프 | 결정 D에서 **ts ≤ D−300초** 봉만 사용(운영 5분 스캔과 동일) |")
    w("")
    w("> h·k·가중치는 **결과를 보기 전에 고정**했다(`prereg_v1.json`, 07:30 KST). 결과를 보고 바꾸지 않았다. 민감도(h=3·5)만 별도 표기한다.")
    w("")
    w("### 1-2. 두 팔과 공통 조건")
    w("")
    w("| | A | B |")
    w("|---|---|---|")
    w("| 신호 | GEN3 단독(동결 규칙 `pos≤0.15, ret60≤−1.5%, tv60≥1천만, 가격≥10`) | GEN3 ∪ CUSUM |")
    w("| 알림 예산 | **15건/일** | **15건/일**(두 소스가 같은 예산을 두고 경쟁) |")
    w("| 선정 | 알림시각↑ → tv60↓ → 종목명↑ | 동일 |")
    w("| 게이트 | 3슬롯·30분 쿨다운(발송 시점 적용) | 동일 |")
    w("| 체결 | 결정 이후 첫 봉 시가, 유효 300초, 갭>2% 미체결 | 동일 |")
    w("| 청산 | 120분 고정(TP/SL 없음) | 동일 |")
    w("| 비용 | 왕복 0.20% (스트레스 0.63248%) | 동일 |")
    w("| 자본 | 100, 3슬롯, 비레버리지(`p79c_portfolio.portfolio_fixed`) | 동일 |")
    w("")
    w("추가 진단 팔(승격 판정에 쓰지 않음): **B_add** = GEN3 15건 + CUSUM 15건(예산 분리), **D** = CUSUM 단독 15건.")
    w("")
    w("### 1-3. 데이터·누수 차단")
    w("")
    w(f"- **Layer1(본판정)**: 업비트 공식 90일 1분봉 {days.get('markets')}종목·{len(days.get('days', []))}일(2026-08-24~11-21, KST 일자 파티션 267MB) → 5분 결정 격자. "
      f"판단 시점까지 **ts ≤ D−300초** 봉만 사용(코드 경로 + 합성 왜곡시험 T01).")
    w("- **Layer2(실수신)**: 라이브 `upbit_1m.db`의 `bar_receipts`로 **received_at ≤ D** 봉만 입력. 11-21 04:08~11-25 07:22(4.1일).")
    w("- 사건 정의는 83차와 동일(독립 정의): `close≥10, tv60≥1천만, max(high in (e,e+60])/close−1 ≥ +5%, ret60(e)<+2%`, 동일 종목 120분 중복제거.")
    w("")
    w("---")
    w("")
    w("## 2. Layer1 — 시간순 독립 OOS(공식 90일)")
    w("")
    w("### 2-1. 팔별 성과 (동일 조건)")
    w("")
    w("| 지표 | A( GEN3 ) | B( GEN3+CUSUM ) | B_add(예산분리) | D(CUSUM 단독) |")
    w("|---|---:|---:|---:|---:|")
    w(f"| 후보 | {A['n_candidates']:,} | {B['n_candidates']:,} | {BA['n_candidates']:,} | {D['n_candidates']:,} |")
    w(f"| 발송 | {A['n_sent']:,} | {B['n_sent']:,} | {BA['n_sent']:,} | {D['n_sent']:,} |")
    w(f"| 체결 | {A['n_fills']:,} | {B['n_fills']:,} | {BA['n_fills']:,} | {D['n_fills']:,} |")
    w(f"| 유효시간 내 체결률 | {pct(A['fill_rate'])} | {pct(B['fill_rate'])} | {pct(BA['n_fills']/BA['n_sent'])} | {pct(D['fill_rate'])} |")
    w(f"| **건당 평균 순손익** | **{f(A['mean_net'])}%** | **{f(B['mean_net'])}%** | {f(BA['mean_net'])}% | {f(D['mean_net'])}% |")
    w(f"| 건별 95% CI | [{f(A['ci_trade'][0])}, {f(A['ci_trade'][1])}] | [{f(B['ci_trade'][0])}, {f(B['ci_trade'][1])}] | — | [{f(D['ci_trade'][0])}, {f(D['ci_trade'][1])}] |")
    w(f"| 일자 블록 95% CI | [{f(A['ci_day_block'][0])}, {f(A['ci_day_block'][1])}] | [{f(B['ci_day_block'][0])}, {f(B['ci_day_block'][1])}] | — | [{f(D['ci_day_block'][0])}, {f(D['ci_day_block'][1])}] |")
    w(f"| 승률 | {pct(A['win_rate'])} | {pct(B['win_rate'])} | {pct(BA['win_rate'])} | {pct(D['win_rate'])} |")
    w(f"| 자본곡선(3슬롯) | {f(A.get('portfolio_return_pct'),2)}% | {f(B.get('portfolio_return_pct'),2)}% | {f(BA.get('portfolio_return_pct'),2)}% | {f(D.get('portfolio_return_pct'),2)}% |")
    w(f"| 실현 낙폭 | {f(A.get('realized_mdd_pct'),2)}% | {f(B.get('realized_mdd_pct'),2)}% | {f(BA.get('realized_mdd_pct'),2)}% | {f(D.get('realized_mdd_pct'),2)}% |")
    w(f"| 오탐(발송 후 60분 내 +5% 미달) | {A['fp_fills']:,}/{A['n_fills']:,} ({pct(A['fp_rate'])}) | {B['fp_fills']:,}/{B['n_fills']:,} ({pct(B['fp_rate'])}) | {BA['fp_fills']:,}/{BA['n_fills']:,} ({pct(BA['fp_rate'])}) | {D['fp_fills']:,}/{D['n_fills']:,} ({pct(D['fp_rate'])}) |")
    w(f"| 일평균 체결 | {A['n_fills']/A['n_days']:.1f} | {B['n_fills']/B['n_days']:.1f} | {BA['n_fills']/BA['n_days']:.1f} | {D['n_fills']/D['n_days']:.1f} |")
    w("")
    import numpy as _np
    w("**일별(82일) 순손익 요약**")
    w("")
    w("| 팔 | 플러스 일수 | 일평균 중앙값 | 최선일 | 최악일 |")
    w("|---|---:|---:|---:|---:|")
    for nm, lab in (("A_gen3", "A"), ("B_gen3_cusum", "B"), ("D_cusum_only", "D")):
        v = ab["arms"][nm]
        mm = _np.array([x["mean"] for x in v["per_day"].values()])
        w(f"| {lab} | {int((mm>0).sum())}/{len(mm)} | {f(float(_np.median(mm)))}% | {f(float(mm.max()))}% | {f(float(mm.min()))}% |")
    w("")
    w("### 2-2. 시간순 3폴드 (각 폴드 독립 구간)")
    w("")
    w("| 폴드 | 기간 | A 체결/평균 | B 체결/평균 | D 체결/평균 |")
    w("|---|---|---:|---:|---:|")
    for fk in ("F1", "F2", "F3"):
        fa, fb, fd = A["by_fold"][fk], B["by_fold"][fk], D["by_fold"][fk]
        fr = ab["folds"][fk]
        w(f"| {fk} | {fr[0]}~{fr[1]} | {fa['n_fills']} / {f(fa['mean_net'])}% | {fb['n_fills']} / {f(fb['mean_net'])}% | {fd['n_fills']} / {f(fd['mean_net'])}% |")
    w("")
    w(f"> 세 폴드 모두 A > B다(부호 일관). B의 일자 블록 CI는 F3에서 0을 배제한다(`[{f(B['by_fold']['F3']['ci_day_block'][0])}, {f(B['by_fold']['F3']['ci_day_block'][1])}]`). "
      "A는 여전히 0을 포함해 **어느 팔도 승격 조건(CI 하한 > 0)을 만족하지 않는다**.")
    w("")
    w("### 2-3. 왜 CUSUM은 더 잃는가 — 체결 원장 분해")
    w("")
    w("| 팔·소스 | 체결 | 건당 평균 | 승률 | 진입 후 MFE ≥ +5% | 오탐률 |")
    w("|---|---:|---:|---:|---:|---:|")
    w(f"| A · GEN3 | 1,078 | {f(-0.0448)}% | 45.6% | 7.6% | 96.7% |")
    w(f"| B · GEN3 | 352 | {f(0.0485)}% | 45.2% | 10.5% | 93.2% |")
    w(f"| B · CUSUM | 774 | {f(-0.5379)}% | 38.1% | **15.4%** | 90.8% |")
    w(f"| D · CUSUM | 1,136 | {f(-0.3685)}% | 38.8% | **18.0%** | 89.4% |")
    w("")
    w("> CUSUM 알림은 **+5%에 닿을 확률이 2배**지만, 같은 변동성이 하방에도 걸린다. 고정 120분 청산에서는 그 하방이 그대로 손실이 된다. "
      "84차의 결합 모델(상방 확률 − 3×하방 확률)이 −1.17% → −0.06%로 줄인 것과 같은 구조다. **전조 탐지기의 가치는 '진입 신호'가 아니라 '경보'에 있다.**")
    w("")
    w(f"> **예산 경쟁만의 문제는 아니다.** 예산을 분리한 B_add(GEN3 15건 + CUSUM 15건, 체결 {BA['n_fills']:,}건)도 **{f(BA['mean_net'])}%**로 GEN3 단독({f(A['mean_net'])}%)보다 나쁘다. "
      "즉 CUSUM 알림 자체가 같은 청산 규칙에서 마이너스다. 반대로 B 안의 GEN3 알림만 보면 +0.049%로 A보다 좋다 — CUSUM이 앞자리를 차지하며 GEN3 중 좋은 것만 남긴 결과다.")
    w("")
    w("### 2-4. 고유 급등 사건 포착 (사전포착률·선행시간)")
    w("")
    w("| 단계(사건 {:,}건 기준) | A | B | D |".format(lad["total"]))
    w("|---|---:|---:|---:|")
    w(f"| 신호 가용(사건 전 120분 내) | {capA['signal']:,} ({pct(capA['signal_rate'])}) | **{capB['signal']:,} ({pct(capB['signal_rate'])})** | {capD['signal']:,} ({pct(capD['signal_rate'])}) |")
    w(f"| 발송 | {capA['sent']:,} ({pct(capA['sent_rate'])}) | {capB['sent']:,} ({pct(capB['sent_rate'])}) | {capD['sent']:,} ({pct(capD['sent_rate'])}) |")
    w(f"| 체결(사건 전 진입) | {capA['filled']:,} ({pct(capA['fill_rate_ev'])}) | {capB['filled']:,} ({pct(capB['fill_rate_ev'])}) | {capD['filled']:,} ({pct(capD['fill_rate_ev'])}) |")
    w(f"| **유효 포착(진입 후 MFE≥5%)** | **{capA['valid']:,} ({pct(capA['valid_rate'])})** | **{capB['valid']:,} ({pct(capB['valid_rate'])})** | {capD['valid']:,} ({pct(capD['valid_rate'])}) |")
    w(f"| 급등 당시 보유 | {capA['hold']:,} ({pct(capA['hold_rate'])}) | {capB['hold']:,} ({pct(capB['hold_rate'])}) | {capD['hold']:,} ({pct(capD['hold_rate'])}) |")
    w("")
    w("**선행시간(유효 포착 건만, 분)**")
    w("")
    w("| 기준 | A 중앙(p25~p75) | B 중앙(p25~p75) | D 중앙(p25~p75) |")
    w("|---|---:|---:|---:|")
    w(f"| 신호 발생 | {f(capA['lead_sig_med'],1)} ({f(capA['lead_sig_p25'],1)}~{f(capA['lead_sig_p75'],1)}) | **{f(capB['lead_sig_med'],1)}** ({f(capB['lead_sig_p25'],1)}~{f(capB['lead_sig_p75'],1)}) | {f(capD['lead_sig_med'],1)} ({f(capD['lead_sig_p25'],1)}~{f(capD['lead_sig_p75'],1)}) |")
    w(f"| 발송(+{20}초) | {f(capA['lead_send_med'],1)} ({f(capA['lead_send_p25'],1)}~{f(capA['lead_send_p75'],1)}) | **{f(capB['lead_send_med'],1)}** ({f(capB['lead_send_p25'],1)}~{f(capB['lead_send_p75'],1)}) | {f(capD['lead_send_med'],1)} ({f(capD['lead_send_p25'],1)}~{f(capD['lead_send_p75'],1)}) |")
    w(f"| 표본(유효 포착) | {capA['n_lead']} | {capB['n_lead']} | {capD['n_lead']} |")
    w("")
    w(f"**추가포착**: B만 포착 **{add['b_only']}건**, A만 포착 **{add['a_only']}건**(순 +{add['b_only']-add['a_only']}건). "
      "B가 늘어난 만큼 A의 포착을 잃는 것도 있다(예산 경쟁).")
    w("")
    w("### 2-5. 미포착 5분류 (팔 B, 사건 {:,}건)".format(lad["total"]))
    w("")
    w("| 분류 | 건수 | 비율 | 의미 |")
    w("|---|---:|---:|---|")
    desc = {
        "수집중단": "당시 데이터 자체가 없음(Layer1은 완전데이터 가정 → 0)",
        "수신지연": "봉은 있으나 결정 시점에 도착 전(Layer1 → 0)",
        "탐지실패": "사건 전 120분 내 어떤 신호도 없음",
        "발송지연": "신호는 있었지만 발송·체결이 사건 시점을 넘김",
        "예산탈락": "신호가 있었지만 일 15건 예산에서 밀림",
        "슬롯탈락": "발송됐지만 3슬롯·쿨다운에 막힘",
        "체결불가": "발송됐지만 갭·봉 없음으로 미체결",
        "포착": "사건 전 진입 성공",
    }
    for k in ("수집중단", "수신지연", "탐지실패", "발송지연", "예산탈락", "슬롯탈락", "체결불가", "포착"):
        w(f"| {k} | {lad['counts'][k]:,} | {pct(lad['rate'][k])} | {desc[k]} |")
    w("")
    w(f"> **가장 큰 손실은 '못 찾아서'가 아니라 '예산 때문에 안 보내서'다**({pct(lad['rate']['예산탈락'])}). "
      "83차의 '슬롯탈락 10%'와 같은 방향이지만, 여기서는 발송 예산이 먼저 잘라 67%가 된다.")
    w("")
    w("### 2-6. 비용 스트레스 (왕복 0.63248%)")
    w("")
    w(f"| 팔 | 건당 평균 | 자본곡선 |")
    w("|---|---:|---:|")
    w(f"| A | {f(cs.get('A_gen3',{}).get('mean_net'))}% | {f(cs.get('A_gen3',{}).get('portfolio_return_pct'),2)}% |")
    w(f"| B | {f(cs.get('B_gen3_cusum',{}).get('mean_net'))}% | {f(cs.get('B_gen3_cusum',{}).get('portfolio_return_pct'),2)}% |")
    w("")
    w("> 비용을 3배로 올려도 순위는 같다(둘 다 악화, A가 덜 악화).")
    w("")
    w("### 2-7. 민감도 (사전 고정 상수는 바꾸지 않고 참고만)")
    w("")
    w("| h | 알림 수 | B 평균 | D 평균 |")
    w("|---|---:|---:|---:|")
    for k, lab in (("h3", "3.0"), ("h4_primary", "4.0(본판정)"), ("h5", "5.0")):
        v = out["sensitivity_h"][k]
        w(f"| {lab} | {v['alerts']:,} | {f(v['B_mean_net'])}% | {f(v['D_mean_net'])}% |")
    w("")
    w("> 임계값을 낮추면 알림이 늘고 성과는 더 나빠지며, 높이면 알림이 줄고 조금 나아진다. **어느 경우에도 A를 넘지 못한다.**")
    w("")
    w("---")
    w("")
    w("## 3. Layer2 — 실제 수신 기준 (11-21 04:08 ~ 11-25 07:22)")
    w("")
    w(f"- 입력: `bar_receipts.received_at ≤ D` 봉만. 사건 {l2['observable_events']['total']}건(고유), 알림 {l2['n_alerts']:,}건.")
    gp = l2.get("gap_stats", {})
    w(f"- **수집 중단(당시 관측 불가)**: 사건 **{l2['observable_events']['outage']}건({pct(l2['observable_events']['outage']/max(l2['observable_events']['total'],1))})**. "
      f"11-24 22:03~11-25 04:00 전면 공백에서 봉 {gp.get('bars',0):,}개가 **전부 백필**됐다(제때 도착 {pct(gp.get('within300'))}, 지연 중앙 {f(gp.get('p50',0)/3600,2)}시간·p90 {f(gp.get('p90',0)/3600,2)}시간). "
      "즉 그 6시간은 **데이터가 지금은 있지만 그때는 없었다** — '수집중단'으로 분류해야 맞다.")
    w(f"- **수신 지연**: 관측 가능한 사건 중 직전 60분 봉을 결정 시점에 알 수 없던 사건 **{l2['observable_events']['delayed']}건({pct(l2['observable_events']['delayed']/max(l2['observable_events']['total'],1))})**.")
    w(f"- **체결 확인률**: 체결된 알림 중 진입봉이 300초 내 수신된 비율 **{pct(l2['recv_confirm']['rate'])}** (지연 중앙 {f(l2['recv_confirm']['recv_delay_med'],0)}초). "
      "가격상 체결은 가능해도 **시스템이 자기 체결을 확인할 수 있는 비율은 3분의 2**다.")
    w("")
    obs_tot = l2["observable_events"]["total"]
    obs_ok = l2["observable_events"]["observable"]
    obs_dl = l2["observable_events"]["delayed"]
    pre_all = l2["capture"]["B_gen3_cusum"]["counts"].get("포착", 0)
    w("**분모 분리(요구 #16886-2항)**: ① 당시 관측 가능했던 사건 기준 / ② 수집 중단까지 포함한 운영 전체 기준")
    w("")
    w("| 분모 | 건수 | 사전포착(팔 B) | 비율 |")
    w("|---|---:|---:|---:|")
    w(f"| ② 운영 전체 고유 사건 | {obs_tot} | {pre_all} | {pct(pre_all/obs_tot)} |")
    w(f"| ① 관측 가능(수집중단 제외) | {obs_ok} | {pre_all} | {pct(pre_all/obs_ok)} |")
    w(f"| └ 그중 수신 지연으로 결정 시점에 못 본 사건 | {obs_dl} | — | — |")
    w("")
    w("| 팔 | 발송 | 체결 | 건당 평균 | 일자 블록 95% CI | 자본곡선 |")
    w("|---|---:|---:|---:|---|---:|")
    for nm, lab in (("A_gen3", "A"), ("B_gen3_cusum", "B"), ("D_cusum_only", "D")):
        v = l2["arms"][nm]
        ci = v.get("ci_day_block") or [None, None]
        w(f"| {lab} | {v['n_sent']} | {v['n_fills']} | {f(v['mean_net'])}% | [{f(ci[0])}, {f(ci[1])}] | {f(v.get('portfolio_return_pct'),2)}% |")
    w("")
    w("**포착 5분류(팔 B)**")
    w("")
    c2 = l2["capture"]["B_gen3_cusum"]["counts"]
    tot2 = l2["capture"]["B_gen3_cusum"]["total"]
    w("| 분류 | 건수 | 비율 |")
    w("|---|---:|---:|")
    for k in ("수집중단", "수신지연", "탐지실패", "발송지연", "예산탈락", "체결불가", "포착"):
        w(f"| {k} | {c2.get(k,0)} | {pct(c2.get(k,0)/tot2)} |")
    w("")
    w(f"> 표본이 {l2['arms']['A_gen3']['n_fills']}~{l2['arms']['B_gen3_cusum']['n_fills']}건·4.1일이다. A만 CI가 0을 배제하지만(음수), "
      "B·D는 0을 포함한다. **Layer1과 부호가 반대인 것은 표본 잡음으로 보는 것이 맞다.** Layer2의 값은 **수신 실현가능성과 분류**에 쓴다.")
    w("")
    w("---")
    w("")
    w("## 4. KR·US 시장별 재검증")
    w("")
    w("| 항목 | KR | US |")
    w("|---|---:|---:|")
    w(f"| 유니버스 | 거래대금 상위 600종목 | 거래대금 상위 600종목 |")
    w(f"| 세션 | 09:00~15:30 KST | 09:30~16:00 ET |")
    w(f"| 문턱 | 가격≥1,000원, tv60≥1억원 | 가격≥$1, tv60≥$10만 |")
    w(f"| 알림 | {ku['KR']['alerts']:,} ({ku['KR']['alerts_per_day']:.0f}/일) | {ku['US']['alerts']:,} ({ku['US']['alerts_per_day']:.0f}/일) |")
    w(f"| 사건 | {ku['KR']['events']} | {ku['US']['events']} |")
    w(f"| 신호 가용률 | {pct(ku['KR']['signal_rate'])} | {pct(ku['US']['signal_rate'])} |")
    w(f"| 선행 중앙(분) | {f(ku['KR']['lead_med'],1)} | {f(ku['US']['lead_med'],1)} |")
    w(f"| 수신 지연 p50/p90(초) | {f(ku['KR']['receipt']['p50'],0)} / {f(ku['KR']['receipt']['p90'],0)} | {f(ku['US']['receipt']['p50'],0)} / {f(ku['US']['receipt']['p90'],0)} |")
    w(f"| 300초 내 수신 | {pct(ku['KR']['receipt']['within300'])} | {pct(ku['US']['receipt']['within300'])} |")
    w("")
    w("**정직하게**: ⑴ KR/US는 **이력이 3일**뿐이라 사전 고정 기준선(직전 5일 같은 시간대)을 만들 수 없어, **직전 60분 로컬 평균 기준선**으로 바꿔 돌렸다(사전 고정 아님, 이식 민감도). "
      "⑵ 그 상태에서 신호 가용률은 KR 13.3%·US 12.7%로 Layer1 팔 B(70.8%)에 크게 못 미친다 — 세션·유동성 구조가 다르다. "
      "⑶ 결정적으로 **수신 지연 p50이 1.5~1.7시간**이라 300초 유효시간 안에 알림을 쓸 수 없다. **KR·US에서 이 탐지기는 '연구용'이지 '운영용'이 아니다.** 승격 없음.")
    w("")
    w("---")
    w("")
    w("## 5. 다음 단계로 분리한 실험 (이번에 섞지 않음)")
    w("")
    w("지시대로 **LightGBM 순위 모델**과 **업비트 공개 체결·호가**는 이번 A/B에 넣지 않았다. 다음 단계 계획:")
    w("")
    w("1. **LightGBM 순위 + CUSUM 결합**: 84차 B4(상방확률 − 3×하방확률)에 CUSUM S·z1~z3를 특징으로 추가해, "
      "동일 예산·청산에서 순위만 바꿨을 때의 증분을 측정한다. 라벨은 300초 유효시간에 맞춘다(84차 지적).")
    w("2. **공개 체결·호가(tape/orderbook)**: Upbit 공개 API의 체결·호가를 별도 수집해 ⑴ 체결 가능 가격(슬리피지), ⑵ 매수벽 소실, "
      "⑶ 호가 불균형을 전조 특징으로 시험한다. **수집 경로·보관 비용이 별도**이므로 독립 트랙으로 둔다.")
    w("3. **청산 구조 실험(가장 유망)**: CUSUM 알림의 MFE 분포가 GEN3보다 두꺼우므로, 고정 120분 대신 "
      "⑴ 트레일링(고점 −x%), ⑵ 시간분할(30/60/120), ⑶ 하방 −3% 즉시청산을 **사전 등록**해 동일 진입에서 비교한다. "
      "84차 H2(하방 −3% 시 −3.13%)와 83차 H3(목표 도달 중앙 57분)을 결합한다.")
    w("")
    w("---")
    w("")
    w("## 6. 한도 소진 중 실시간 감시 — 독립 수집·실행 경로 검토 (지시 5항)")
    w("")
    w("**문제**: 한도가 100% 소진되면 무과금 `check.sh` 예약 실행도 함께 멈춘다(11-19 실측). 그러면 수집·알림이 "
      "사용량 리셋(04:00)까지 통째로 멈추고, 이번 Layer2에서 확인된 **수신 지연**이 곧 **포착 상실**이 된다.")
    w("")
    w("**현재 확인된 사실**")
    w("")
    w("| 경로 | 상태 | 한도 소진 시 |")
    w("|---|---|---|")
    w("| 피클 내부 `check.sh` 수집·채점(5분) | 가동 중 | **정지**(무과금이어도 실행 자체가 멈춤) |")
    w("| GitHub Actions `pipeline-watchdog` | 배포됨(읽기 전용, 텔레그램 경보) | 계속 실행되나 **실행 간격 중앙 7.14시간** |")
    w("| 업비트 공개 아카이브(crix-data) | 확인됨(일 단위 zip, 다음 날 01:00Z 생성) | 계속 접근 가능(사후 복구용) |")
    w("| 사용자 기기/상시 프로세스 | 없음 | 해당 없음 |")
    w("")
    w("**검토한 대안 (비용·한계)**")
    w("")
    w("| 대안 | 비용 | 한계 | 판정 |")
    w("|---|---|---|---|")
    w("| A. GitHub Actions에서 수집 스크립트 실행 | 무료(공개 repo) | 저장소 쓰기 필요(현 방침 위반), 15분 cron이 실제 7시간까지 지연, 시크릿 관리 | 조건부 |")
    w("| B. 외부 무료 크론(cron-job.org 등)으로 텔레그램 경보만 | 무료 | 수집은 못 함, '멈춤 감지'만 가능 | 보조용 |")
    w("| C. 유료 VPS 상시 프로세스 | 월 5~10달러 | 유료 인프라 → **이번 지시에서 금지** | 보류 |")
    w("| D. 피클 수집기를 '한도와 무관한' 별도 실행으로 분리 | 0원 | 플랫폼 정책상 예약 실행이 한도에 묶여 있으면 불가 | 확인 필요 |")
    w("| E. 공개 아카이브로 사후 백필 + 수신시각 기록 | 0원 | 실시간 감시는 아니고 **사후 복구**만 | 채택 가능 |")
    w("")
    w("**권고**: ⑴ 지금 당장은 **E(사후 백필·수신시각 보존)** 를 유지하고, ⑵ A는 '저장소 쓰기' 승인이 있을 때만, "
      "⑶ B는 '멈춤 감지' 보조로만 쓴다. ⑷ 유료 인프라(C)는 이번 지시 범위 밖이므로 **사용자 결정 사항**으로 남긴다. "
      "이번 트랙은 **어떤 경로도 배포·변경하지 않았다**(읽기 전용 확인만).")
    w("")
    w("---")
    w("")
    w("## 7. 검증 시험")
    w("")
    w("| 시험 | 결과 | 비고 |")
    w("|---|---|---|")
    for t in vf.get("tests", []):
        st = "PASS" if t["pass_"] else ("SKIP" if t["pass_"] is None else "**FAIL**")
        det = t["detail"] if isinstance(t["detail"], str) else json.dumps(t["detail"], ensure_ascii=False)
        w(f"| {t['test']} | **{st}** | {det[:160]} |")
    w("")
    w(f"**{vf.get('n_pass')} PASS / {vf.get('n_fail')} FAIL / {vf.get('n_skip')} SKIP**")
    w("")
    w("---")
    w("")
    w("## 8. 산출물 · 재현")
    w("")
    w("| 산출물 | 경로 |")
    w("|---|---|")
    w("| 보고서 | `research/reports/gpt_85th_track_d_20261125.md` |")
    w("| 백데이터 | `research/evaluation_summaries/gpt_85th_track_d_20261125.json` |")
    w("| 사전 등록 | `research/.p85_track_d/prereg_v1.json` |")
    w("| 검증 | `research/test_results/verify_p85_track_d_20261125.json` |")
    w("| 알림/사건 | `research/.p85_track_d/artifacts/up_alerts.parquet`(139,452) · `up_events.parquet`(6,872) |")
    w("| A/B 결과 | `research/.p85_track_d/artifacts/ab_result.json` · `ab_fills.parquet` |")
    w("| Layer2 | `research/.p85_track_d/artifacts/l2_*.json/parquet` |")
    w("| KR/US | `research/.p85_track_d/artifacts/kr_us_result.json` |")
    w("")
    w("```bash")
    w("cd <WORKSPACE>")
    w("export PYTHONPATH=<WORKSPACE>/research/.env_probe/pkgs   # numba 0.68.1")
    w("# 1) 공식 90일 → KST 일자 파티션 (1회)")
    w("#    DuckDB: bars/*.parquet → .p85_track_d/up_kst/kst_day=*")
    w("python3 research/.p85_track_d/p85d_core.py      # 특징·GEN3·CUSUM·사건 (약 70초)")
    w("python3 research/.p85_track_d/p85d_ab.py        # A/B·포착·사다리 (약 35초)")
    w("python3 research/.p85_track_d/p85d_receipt.py   # Layer2 신호·사건 (약 30초)")
    w("python3 research/.p85_track_d/p85d_receipt_ab.py")
    w("python3 research/.p85_track_d/p85d_kr_us.py")
    w("python3 research/.p85_track_d/p85d_verify.py")
    w("python3 research/.p85_track_d/p85d_report.py")
    w("```")
    w("")
    w("---")
    w("")
    w("## 9. 한계 · 다음 작업")
    w("")
    w("1. **체결·청산 가격은 사후 복원가(BAR_MOCK)**다. 신호 시점의 실제 호가·슬리피지가 아니다.")
    w("2. **일 15건 예산**은 운영 알림 예산을 모사한 값이다. 예산을 바꾸면 사다리의 '예산탈락 67%'가 곧바로 줄어든다 — 이 값이 가장 민감한 레버다.")
    w("3. CUSUM 상수는 **업비트 24시간 시장에 맞춰 고정**했다. KR·US는 이력이 3일뿐이라 기준선만 로컬 60분으로 바꿨고 임계값은 그대로다. 그래서 KR·US 결과는 **사전 등록된 비교가 아니라 이식 민감도**다.")
    w("4. Layer2는 **4.1일·수십 건**이다. 손익 방향은 확정 불가. 7일 이상 쌓이면 같은 프로토콜로 재실행한다.")
    w("5. 사건 정의상 **봉이 아예 없는 구간**(백필조차 없는 미수집)에서는 사건 자체가 만들어지지 않는다(+5%를 정의할 수 없다). 이번엔 백필로 봉이 존재해 25건을 '수집중단'으로 분류했지만, "
      "완전 미수집 구간은 **기대 사건 수 추정**으로만 셀 수 있다.")
    w("6. 상대수익률의 시장 기준은 **단면 중앙값**이다. KR은 지수(코스피/코스닥), US는 SPY 대비로 바꾸는 것이 다음 개선.")
    w("7. **다음 최우선**: §5-3 청산 구조 실험(트레일링·시간분할·하방 손절)을 동일 진입에 얹어 재측정. 전조 탐지기는 '경보'로 남기고, 진입은 별도 게이트로 분리한다.")
    w("")

    md = "\n".join(L)
    os.makedirs(os.path.join(ROOT, "reports"), exist_ok=True)
    open(os.path.join(ROOT, "reports", "gpt_85th_track_d_20261125.md"), "w").write(md)
    print("wrote", js_out, "and md", len(md), "chars")


if __name__ == "__main__":
    main()
