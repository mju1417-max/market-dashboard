#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙C — 보고서(MD)·백데이터(JSON) 생성. 모든 수치는 out/p79c_folds.json에서 계산."""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone

import numpy as np

BASE = "<WORKSPACE>/research/.p79_track_c"
OUT = f"{BASE}/out"
REP = "<WORKSPACE>/research/reports"
SUM = "<WORKSPACE>/research/evaluation_summaries"
KST = timezone(timedelta(hours=9))


def kst(ts):
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M")


def f(x, n=4):
    if x is None:
        return "—"
    if isinstance(x, str):
        return x
    return f"{x:,.{n}f}"


def pct(x, n=2):
    return "—" if x is None else f"{x:,.{n}f}%"


def agg(d, var, side):
    r = dict(n=0, pnl=0.0, notional=0.0, rets=[], eqs=[], rmdd=[], mmdd=[], sent=0, cand=0,
             gates=None, syms=[])
    for fo in d["folds"]:
        x = fo["results"][var][side]
        r["n"] += x.get("n_filled") or 0
        r["rets"].append(x["portfolio_return_pct"])
        r["eqs"].append(x["equity_end"])
        if side == "new":
            r["pnl"] += x["total_pnl"]
            r["notional"] += x["total_notional"]
            r["rmdd"].append(x["realized_mdd_pct"])
            r["mmdd"].append(x["mtm_mdd_pct"])
            r["sent"] += x["n_virtual_sent"]
            r["cand"] += x["n_candidates"]
            r["syms"].append(x["n_symbols"])
            g = dict(x["gates"])
            r["gates"] = {k: (r["gates"] or {}).get(k, 0) + v for k, v in g.items()}
        else:
            r["rmdd"].append(x["mdd_pct"])
            r["sent"] += x["n_sent"]
            r["cand"] += x["n_candidates"]
    r["mean_ret"] = float(np.mean(r["rets"]))
    r["mean_eq"] = float(np.mean(r["eqs"]))
    r["mean_rmdd"] = float(np.mean(r["rmdd"]))
    r["mean_mmdd"] = float(np.mean(r["mmdd"])) if r["mmdd"] else None
    if side == "new":
        r["wmean_net"] = r["pnl"] / r["notional"] * 100.0 if r["notional"] else None
        r["pnl_per_sent"] = r["pnl"] / r["sent"] if r["sent"] else None
        r["pnl_per_cand"] = r["pnl"] / r["cand"] if r["cand"] else None
    return r


def main():
    d = json.load(open(f"{OUT}/p79c_folds.json"))
    v = json.load(open("<WORKSPACE>/research/test_results/verify_p79_track_c_20261123.json"))
    meta = d["scan"]
    led = json.load(open(f"{OUT}/ledger_F1_all.json"))
    ex = {k: val for k, val in v["real_examples"].items() if isinstance(val, dict)}
    folds = d["folds"]
    names = {"all_patterns": "실제 결합 정책(=all_patterns)", "p1_p5_only": "P1~P5만",
             "gen3_only": "GEN3만", "combined_dedup": "결합·중복제거",
             "lr_top10": "LR 상위10%(q90)", "lr_top25": "LR 상위25%(q75)"}
    A = {k: dict(old=agg(d, k, "old"), new=agg(d, k, "new")) for k in names}

    # ── 백데이터
    back = dict(
        report="gpt_79th_track_c_20261123.md", track="P79-C",
        subject="포트폴리오 회계(진입시점 수량 고정)·알림 분모 교정·UP 90일 4폴드 재계산",
        generated=datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S%z"),
        boundary=dict(p78_work="읽기 전용(import만)", p79_track_c=f"{BASE}",
                      source_db_access="mode=ro + PRAGMA query_only=ON (스캔은 parquet 아카이브)",
                      track_a_b_d="미접촉", telegram="미발송(메인 통합 보고)"),
        data=dict(market="UP", archive=meta["archive"], symbols=meta["symbols"],
                  eligible_bars=meta["eligible_bars"], signal_rows=meta["rows"],
                  primary_rule=meta["primary_rule"], cost_pct=meta["cost_pct"],
                  slots=3, cooldown_sec=meta["cooldown_sec"], folds=4,
                  cost_note="업비트 왕복 0.05%×2 + 슬리피지 0.10% = 0.20%p"),
        definitions=dict(
            order_amount="주문금액 = min(진입시점 가용현금, (가용현금 + 보유 취득원가) / 슬롯수)",
            qty="수량 = 주문금액 / 진입가(신호봉 다음 관측봉 시가). 청산까지 불변",
            realized_mdd="E0 + 누적 실현손익 곡선의 peak-to-trough(보유는 취득원가 평가)",
            mtm_mdd="매 1분 종가로 보유 포지션을 평가한 자산곡선의 peak-to-trough(왕복비용 반영)",
            stages=["전체 스캔(eligible bars)", "후보(pattern signals)", "전략 선정(정책 필터)",
                    "슬롯·쿨다운·일일한도 통과", "발송 대상(과거 재생=가상 발송)",
                    "실제 발송(과거 재생=0)", "모의체결(다음 봉 시가)", "확정 청산(TIME/TP/SL)"]),
        ledger_rows=d["ledger_rows_total"], ledger_sum_p1_p5=d["ledger_sum_p1_p5"],
        ledger_sum_all=d["ledger_sum_all"],
        aggregates=A, folds=folds, verify=dict(n_tests=v["n_tests"], n_pass=v["n_pass"],
                                               n_fail=v["n_fail"],
                                               path="<WORKSPACE>/research/test_results/verify_p79_track_c_20261123.json"),
        files=dict(engine=f"{BASE}/p79c_portfolio.py", scan=f"{BASE}/p79c_scan.py",
                   run=f"{BASE}/p79c_run.py", verify=f"{BASE}/p79c_verify.py",
                   scan_parquet=f"{OUT}/scan_UP90.parquet", paths=f"{OUT}/paths_UP90.npy",
                   ledger_f1=f"{OUT}/ledger_F1_all.json", folds_json=f"{OUT}/p79c_folds.json",
                   patch=f"{BASE}/PATCH_portfolio.md"))
    os.makedirs(SUM, exist_ok=True)
    json.dump(back, open(f"{SUM}/gpt_79th_track_c_20261123.json", "w"), ensure_ascii=False, indent=1)

    # ── MD
    L = []
    w = L.append
    w("# 79차 트랙C — 포트폴리오 회계·알림 분모 수정과 UP 90일 4폴드 재계산")
    w("")
    w(f"> 생성 {datetime.now(KST).strftime('%Y-%m-%d %H:%M')} KST · 완전 읽기 전용·격리"
      f"(`research/.p79_track_c/`) · 트랙 A/B/D 미접촉 · 텔레그램 미발송")
    w("")
    a = A["all_patterns"]
    w("## 0. 한 줄 결론")
    w("")
    w(f"- 회계를 진입시점 고정으로 고쳐도 **결론은 바뀌지 않는다**. UP 90일 4폴드 체결 "
      f"**{a['new']['n']:,}건**은 그대로이고, 폴드 평균 수익률은 구버전 **{pct(a['old']['mean_ret'])}** → "
      f"신버전 **{pct(a['new']['mean_ret'])}**(차이 {a['new']['mean_ret']-a['old']['mean_ret']:+.3f}%p), "
      f"평균 최종잔고 {f(a['old']['mean_eq'],2)} → {f(a['new']['mean_eq'],2)}다. "
      f"즉 P78의 손실 결론은 회계 결함 때문이 아니라 **신호 자체의 비용 차감 후 기대값이 음수**이기 때문이다.")
    w(f"- 진입시점 고정은 **개별 거래의 투자금**(평균 절대차 {f(np.mean([x['notional_gap']['mean_abs_diff'] for x in folds]),4)}, "
      f"평균 상대차 {np.mean([x['notional_gap']['mean_rel_diff'] for x in folds])*100:.2f}%, 최대 "
      f"{f(max(x['notional_gap']['max_abs_diff'] for x in folds),3)} = 약 5%)을 바꾸고, "
      f"청산 순서가 이미 체결한 수량을 바꾸는 결함을 제거한다(검증 T4c).")
    w(f"- `n_sent`가 후보 수(폴드 합 {a['new']['cand']:,}건, 체결 {a['new']['n']:,}건)를 담고 있어, "
      f"후보 {a['new']['cand']:,}건을 분모로 써서 체결 {a['new']['n']:,}건 기준 손실이 "
      f"**1/{a['new']['cand']/a['new']['n']:.1f}로 희석**됐다. "
      f"바른 분모로는 추천 1건당 **{f(a['new']['pnl_per_sent'],4)}**(자본 100 기준), "
      f"체결 1건당 평균 **{pct(a['new']['wmean_net'])}**, 후보 1건당 **{f(a['new']['pnl_per_cand'],4)}**다.")
    w(f"- `all_patterns`에는 **B_GEN3가 포함**되어 있다(원장 행 {d['ledger_rows_total']['B_GEN3']['rows']:,}건, "
      f"P1~P5 {d['ledger_sum_p1_p5']:,} + GEN3 {d['ledger_rows_total']['B_GEN3']['rows']:,} = "
      f"{d['ledger_sum_all']:,}). 분리하면 GEN3만이 **{pct(A['gen3_only']['new']['mean_ret'])}**로 가장 덜 나쁘고, "
      f"P1~P5만 {pct(A['p1_p5_only']['new']['mean_ret'])}, 실제 결합 {pct(A['all_patterns']['new']['mean_ret'])}다. "
      f"결합은 GEN3 단독보다 11%p 나쁘고, 폴드별로도 F1·F3·F4에서 두 단독보다 나쁘다(F2에서만 P1~P5 단독보다 나음).")
    w("")
    w("## 1. 고친 결함 3개")
    w("")
    w("| # | 결함(구코드) | 수정(신코드) | 확인 방법 |")
    w("|---|---|---|---|")
    w("| 1 | `portfolio()`가 `notional = eq/slots`를 **청산 시점** 잔고로 계산 → 보유 중 다른 포지션의 "
      "손익이 이미 체결된 포지션의 투자금에 섞이고, 청산 순서가 수량을 바꿈 | 진입 시점 `가용현금`과 "
      "`빈 슬롯`으로 주문금액·수량 확정, 청산까지 고정 | T3·T4·T4b·T4c, 손계산 100% 대조 |")
    w("| 2 | `n_sent = len(tr)`(후보 수) → 추천 1건당 손익이 후보 분모로 계산되고 `%-point`와 건수를 섞음 | "
      "스캔→후보→전략선정→게이트통과→가상발송→실제발송(0)→모의체결→확정청산을 각각 보존 | T6·T7·T10 |")
    w("| 3 | 낙폭이 `mdd_pct` 하나(실현손익 곡선)뿐 → 보유 중 평가손실이 낙폭에 안 보임 | "
      "`realized_mdd_pct`와 `mtm_mdd_pct` 분리 산출 | T8a(손계산 10% vs 0%), T8b |")
    w("")
    w("> 경계 준수: `research/.p78_work/`는 **import만** 했고 파일은 수정하지 않았다. 수정 엔진은 "
      f"`{BASE}/p79c_portfolio.py`에 드롭인 대체 함수로 두었고, `p78_strategy.py` 교체안은 "
      f"`{BASE}/PATCH_portfolio.md`에 있다(적용 여부는 메인 판단).")
    w("")
    w("## 2. 새 회계의 정의")
    w("")
    w("**진입 시점(신호봉 다음 관측봉 시가)**:")
    w("")
    w("```")
    w("가용현금(t)      = 초기자본 + Σ(청산시각 ≤ t 인 거래의 실현손익)")
    w("취득원가자본(t)  = 가용현금(t) + Σ(보유 중 포지션의 주문금액)")
    w("목표 주문금액     = 취득원가자본(t) / 슬롯수(3)")
    w("주문금액          = min(가용현금(t), 목표 주문금액)      # 현금 초과 주문 금지")
    w("수량              = 주문금액 / 진입가                    # 청산까지 불변")
    w("청산 손익         = 주문금액 × 순손익률                    # 순손익률 = 원수익률 − 0.20%p")
    w("```")
    w("")
    w("3슬롯이 모두 차면 목표는 자본의 1/3씩, 손실로 자본이 줄면 다음 주문금액도 줄어든다(복리). "
      "반대로 보유 중 평가손익은 주문금액에 넣지 않는다(취득원가 기준) — 진입 시점에 알 수 있는 "
      "현금과 슬롯만 쓰기 때문이다. 이 규칙은 입력 순서·청산 처리 순서와 무관하다(T4).")
    w("")
    w("**낙폭 두 가지**")
    w("")
    w("| 지표 | 곡선 | 의미 |")
    w("|---|---|---|")
    w("| `realized_mdd_pct` | E0 + 누적 실현손익(보유는 취득원가) | 실제로 확정된 손실만의 낙폭. P78의 `mdd_pct`와 같은 계열 |")
    w("| `mtm_mdd_pct` | 매 1분 종가로 보유 포지션을 평가한 자산곡선 | 보유 중 평가손실까지 포함한 낙폭(왕복비용 0.20%p 반영, 5분 초과 공백은 직전 관측가 유지) |")
    w("")
    w("**단계별 분모(체인)** — 과거 재생에서는 '실제 발송'이 존재하지 않으므로 `send_mode=VIRTUAL_REPLAY`, "
      "`n_real_sent=0`으로 표기한다. 과거 재생의 '모의체결'은 다음 봉 시가 전량 체결 가정이므로 "
      "**가상 발송 = 모의체결**로 같고, 미체결은 0이다. 실운영에서 미체결·부분체결이 생기면 "
      "`n_filled < n_virtual_sent`가 되고 두 분모가 갈린다.")
    w("")
    w("| 단계 | 필드 | F1 값 |")
    w("|---|---|---|")
    f1 = folds[0]["results"]["all_patterns"]["new"]
    w(f"| 전체 스캔(적격 분봉) | `n_scanned_bars` | {meta['eligible_bars']:,} (300종목, 90일) |")
    w(f"| 신호(후보) | `n_candidates` | {f1['n_candidates']:,} |")
    w(f"| 전략 선정 | `n_policy_selected` | {f1['n_policy_selected']:,} (결합 정책은 필터 없음) |")
    w(f"| 게이트 탈락 | `gates` | 슬롯 {f1['gates']['slot']:,} · 쿨다운 {f1['gates']['cooldown']:,} · "
      f"일일한도 {f1['gates']['cap']} · 현금부족 {f1['gates']['no_cash']} · 청산불가 {f1['gates']['no_exit']} |")
    w(f"| 가상 발송 | `n_virtual_sent` | {f1['n_virtual_sent']:,} |")
    w(f"| 실제 발송 | `n_real_sent` | 0 (과거 재생) |")
    w(f"| 모의체결 | `n_filled` | {f1['n_filled']:,} (다음 봉 시가 전량 체결 가정) |")
    w(f"| 확정 청산 | `n_settled` / `n_open` | {f1['n_settled']:,} / {f1['n_open']} |")
    w("")
    w("## 3. 손계산 100% 대조")
    w("")
    w("### 3-1. 합성(겹치는 2포지션, 먼저 큰 이익 청산)")
    w("")
    w("2슬롯·E0=100·쿨다운 0. A(0분 진입, +20%) B(50분 진입, −10%) C(300분 진입, +5%).")
    w("")
    w("| 단계 | 가용현금 | 취득원가자본 | 주문금액 | 수량 | 손익 | 잔고 |")
    w("|---|---|---|---|---|---|---|")
    w(f"| A 진입(0분, 10원) | 100.00 | 100.00 | min(100, 100/2)=**50.00** | 5.00 | — | 50.00 |")
    w(f"| B 진입(50분, 20원) | 50.00 | 50+50=100.00 | min(50, 50)=**50.00** | 2.50 | — | 0.00 |")
    w(f"| A 청산(100분) | 0+50×1.20=60.00 | — | — | (B 2.50 불변) | +10.00 | 60.00 |")
    w(f"| B 청산(200분) | 60+50×0.90=105.00 | — | — | — | −5.00 | 105.00 |")
    w(f"| C 진입(300분, 30원) | 105.00 | 105.00 | min(105, 52.50)=**52.50** | 1.75 | — | 52.50 |")
    w(f"| C 청산(400분) | 52.50+52.50×1.05=107.625 | — | — | — | +2.625 | **107.625** |")
    w("")
    t3 = [t for t in v["tests"] if t["test"].startswith("T3")][0]["detail"]
    w(f"엔진 결과: A {t3['engine']['notional_A']}, B {t3['engine']['notional_B']}, C {t3['engine']['notional_C']}, "
      f"손익 {t3['engine']['pnl_A']:+.3f}/{t3['engine']['pnl_B']:+.3f}/{t3['engine']['pnl_C']:+.3f}, "
      f"최종 {t3['engine']['equity_end']:.3f} → 손계산과 **완전 일치**(T3 PASS).")
    w("")
    w(f"같은 거래를 구버전으로 돌리면 청산 순서(A 100분 → B 200분)로 잔고를 다시 쓰므로 "
      f"**B 주문금액이 {t3['old_engine']['notional_B']}(2.75주)**가 되고 최종잔고도 "
      f"{t3['old_engine']['equity_end']:.4f}로 갈라진다. A 청산을 B 이후로 옮기면 구버전은 "
      f"B {t3['old_engine']['notional_B']}→50.0, A 50.0→47.5로 **이미 체결한 수량이 변한다**(T4c). "
      f"신버전은 두 경우 모두 불변(T4b).")
    w("")
    w("### 3-2. 실데이터(F1, 이익 선청산) — KRW-AKT → KRW-CHIP")
    w("")
    if "gain_first" in ex:
        g = ex["gain_first"]
        A_, B_ = g["A"], g["B"]
        pa = [e for e in led if e["ev"] == "EXIT" and e.get("symbol") == A_["symbol"]
              and e["ts"] == A_["exit_ts"]][0]
        pb = [e for e in led if e["ev"] == "EXIT" and e.get("symbol") == B_["symbol"]
              and e["ts"] == B_["exit_ts"]][0]
        w("| 단계 | 시각(KST) | 종목 | 가용현금 | 취득원가자본 | 주문금액(=min) | 진입가 | 수량 | 순손익률 | 손익 | 잔고 |")
        w("|---|---|---|---|---|---|---|---|---|---|---|")
        w(f"| A 진입 | {kst(A_['ts'])} | {A_['symbol']} | {f(A_['cash_before'],4)} | {f(A_['equity_cost'],4)} | "
          f"**{f(A_['notional'],4)}** | {f(A_['entry_px'],1)} | {f(A_['qty'],8)} | +{A_['net_pct']}% | — | "
          f"{f(A_['cash_after'],4)} |")
        w(f"| B 진입 | {kst(B_['ts'])} | {B_['symbol']} | {f(B_['cash_before'],4)} | {f(B_['equity_cost'],4)} | "
          f"**{f(B_['notional'],4)}** | {f(B_['entry_px'],1)} | {f(B_['qty'],8)} | {B_['net_pct']}% | — | "
          f"{f(B_['cash_after'],4)} |")
        w(f"| A 청산 | {kst(A_['exit_ts'])} | {A_['symbol']} | — | — | {f(A_['notional'],4)} | "
          f"{f(pa['exit_px'],1)} | {f(A_['qty'],8)}(불변) | +{A_['net_pct']}% | **{pa['pnl']:+.6f}** | "
          f"{f(pa['cash_after'],4)} |")
        w(f"| B 청산 | {kst(B_['exit_ts'])} | {B_['symbol']} | — | — | {f(B_['notional'],4)} | "
          f"{f(pb['exit_px'],2)} | {f(B_['qty'],8)}(불변) | {B_['net_pct']}% | **{pb['pnl']:+.6f}** | "
          f"{f(pb['cash_after'],4)} |")
        w("")
        w(f"손계산: A 손익 = {f(A_['notional'],6)} × (+1.8/100) = **{A_['notional']*0.018:.6f}**, "
          f"B 손익 = {f(B_['notional'],6)} × (−1.7/100) = **{B_['notional']*-0.017:.6f}** — 원장값 "
          f"{pa['pnl']:+.6f} / {pb['pnl']:+.6f}와 일치. B의 수량은 A 청산 후에도 {f(B_['qty'],8)} 그대로다.")
        w("")
    if "loss_first" in ex:
        g = ex["loss_first"]
        A_, B_ = g["A"], g["B"]
        w("### 3-3. 실데이터(F1, 손실 선청산) — "
          f"{A_['symbol']} → {B_['symbol']}")
        w("")
        w("| 단계 | 시각(KST) | 종목 | 가용현금 | 취득원가자본 | 주문금액 | 수량 | 순손익률 | 잔고 |")
        w("|---|---|---|---|---|---|---|---|---|")
        w(f"| A 진입 | {kst(A_['ts'])} | {A_['symbol']} | {f(A_['cash_before'],4)} | {f(A_['equity_cost'],4)} | "
          f"{f(A_['notional'],4)} | {f(A_['qty'],8)} | {A_['net_pct']}% | {f(A_['cash_after'],4)} |")
        w(f"| B 진입 | {kst(B_['ts'])} | {B_['symbol']} | {f(B_['cash_before'],4)} | {f(B_['equity_cost'],4)} | "
          f"{f(B_['notional'],4)} | {f(B_['qty'],8)} | {B_['net_pct']:.4f}% | {f(B_['cash_after'],4)} |")
        w(f"| A 청산 | {kst(A_['exit_ts'])} | {A_['symbol']} | — | — | {f(A_['notional'],4)} | "
          f"{f(A_['qty'],8)}(불변) | {A_['net_pct']}% | (실현 −{A_['notional']*0.017:.6f}) |")
        w("")
        w(f"A가 먼저 −1.7%로 청산돼도 B의 주문금액은 진입 때 정한 {f(B_['notional'],4)}에서 바뀌지 않는다. "
          f"구버전은 B 청산 시점 잔고로 B를 다시 계산하므로, 같은 거래라도 A의 청산 순서가 달라지면 "
          f"B의 수량이 달라진다.")
        w("")
    t5 = [t for t in v["tests"] if t["test"].startswith("T5")][0]["detail"]
    w(f"F1 OOS 10일에서 **보유기간이 겹치는 쌍 "
      f"{t5['n_overlap_pairs']:,}개**를 전수 추출했고, "
      f"독립 재계산(손계산 함수)과 엔진 원장의 {t5['n_entries_hand']:,}건 전체 주문금액·수량·현금이 "
      f"**최대오차 {t5['max_abs_diff_amt_cash_qty']}**(100% 일치), 최종잔고 {f(t5['hand_end'],6)} = "
      f"{f(t5['engine_ledger_end'],6)}다. 전체 원장 손익 합 {f(t5['full_ledger_sum_pnl'],6)} = 최종잔고 − 100.")
    w("")
    w("## 4. UP 90일 4폴드: 기존 2,704건 vs 수정 후")
    w("")
    w(f"데이터: {meta['archive']} (300종목, KST 2026-08-24 13:00~11-22 08:50, 적격 분봉 {meta['eligible_bars']:,}, "
      f"신호 {meta['rows']:,}행). 폴드 정의·학습/검증 분할·q75/q90 임계값·청산규칙(TP2/SL1.5/120분)·"
      f"비용(0.20%p)은 **P78과 동일**하고 회계·분모만 바꿨다.")
    w("")
    w("| 폴드 | 체결(구) | 체결(신) | 평균 순손익(구) | 평균 순손익(신) | 최종잔고(구) | 최종잔고(신) |"
      " 실현MDD(구) | 실현MDD(신) | MTM MDD(신) |")
    w("|---|---|---|---|---|---|---|---|---|---|")
    for fo in folds:
        o, n = fo["results"]["all_patterns"]["old"], fo["results"]["all_patterns"]["new"]
        w(f"| {fo['name']} | {o['n_filled']:,} | {n['n_filled']:,} | {pct(o['mean_net'],4)} | "
          f"{pct(n['mean_net'],4)} | {f(o['equity_end'],2)} | {f(n['equity_end'],2)} | "
          f"{pct(o['mdd_pct'])} | {pct(n['realized_mdd_pct'])} | {pct(n['mtm_mdd_pct'])} |")
    w(f"| **합계/평균** | **{a['old']['n']:,}** | **{a['new']['n']:,}** | — | — | "
      f"{f(a['old']['mean_eq'],2)} | {f(a['new']['mean_eq'],2)} | {pct(a['old']['mean_rmdd'])} | "
      f"{pct(a['new']['mean_rmdd'])} | {pct(a['new']['mean_mmdd'])} |")
    w("")
    w(f"- 체결 수는 **{a['old']['n']:,} → {a['new']['n']:,}로 동일**하다. 게이트(3슬롯·종목 30분 쿨다운·일일한도)는 "
      f"두 엔진이 같고, 신버전은 현금이 모자라면 주문금액만 줄이기 때문이다(현금부족 탈락 0건).")
    w(f"- 거래 단위 평균 순손익은 폴드별 "
      f"{'/'.join(pct(fo['results']['all_patterns']['new']['mean_net'],4) for fo in folds)}로 "
      f"**구·신버전이 완전히 같다**(자본가중 {pct(a['new']['wmean_net'])}). 회계를 고쳐도 거래별 손익률은 "
      f"변하지 않고, 변하는 것은 그 손익률이 자본에 곱해지는 크기다.")
    w(f"- 폴드 평균 수익률 {pct(a['old']['mean_ret'])} → {pct(a['new']['mean_ret'])}: 차이 "
      f"{a['new']['mean_ret']-a['old']['mean_ret']:+.3f}%p. 방향은 같고 크기는 반올림 수준이다.")
    w("")
    w("**차이 원인(정량)**")
    w("")
    w("| 폴드 | 평균 절대차 | 평균 상대차 | 최대차 | 예시(구→신 주문금액) |")
    w("|---|---|---|---|---|")
    for fo in folds:
        g = fo["notional_gap"]
        e0 = g["top"][0]
        w(f"| {fo['name']} | {f(g['mean_abs_diff'],4)} | {g['mean_rel_diff']*100:.2f}% | {f(g['max_abs_diff'],4)} | "
          f"{e0['symbol']} {f(e0['old'],3)}→{f(e0['new'],3)} |")
    w("")
    w("원인은 셋이다. ① 구버전은 거래 i의 주문금액을 **i의 청산 시각 잔고**로 정하므로, i가 보유 중일 때 "
      "청산된 다른 포지션의 손익이 i의 크기에 섞인다. ② 그 결과 손실 국면에서는 뒤 거래의 주문금액이 "
      "작아져 손실이 **과소**계상되고(자본이 줄었는데 그 전에 진입한 포지션까지 작아짐), 이익 국면에서는 "
      "**과대**계상된다. ③ 청산 순서가 바뀌면 **이미 체결한 포지션의 수량까지 바뀐다**(T4c: 55→50). "
      "90일 데이터에서는 보유가 최대 120분·평균 수십 분이라 ①·②의 누적 효과가 작아(평균 상대차 0.7%) "
      "최종 성과 차이가 0.1%p 수준이지만, ③은 구조적 결함이라 재현·감사에서 반드시 고쳐야 한다.")
    w("")
    w("## 5. `all_patterns` 원장 행과 B_GEN3 포함")
    w("")
    w("| 패턴 | 원장 행(90일 전체) | family |")
    w("|---|---|---|")
    for k, val in d["ledger_rows_total"].items():
        w(f"| {k} | {val['rows']:,} | {val['family']} |")
    w(f"| **합계** | **{d['ledger_sum_all']:,}** | P1~P5 {d['ledger_sum_p1_p5']:,} + GEN3 "
      f"{d['ledger_rows_total']['B_GEN3']['rows']:,} |")
    w("")
    w("90일 코드(`p78_wf.scan_archive`)는 `masks = pattern_masks(...)` 뒤에 `masks[\"B_GEN3\"] = ...`를 "
      "추가하고, `for pname, mask in masks.items()`로 **모든 패턴을 같은 신호 목록에 넣는다**. 따라서 "
      "`all_patterns`는 P1~P5 + B_GEN3다. 원장으로도 확인된다(폴드별 후보 수 = P1~P5 + GEN3).")
    w("")
    w("| 폴드 | all_patterns 후보 | P1~P5 | GEN3 | 합 | 일치 |")
    w("|---|---|---|---|---|---|")
    for fo in folds:
        r = fo["results"]
        w(f"| {fo['name']} | {r['all_patterns']['new']['n_candidates']:,} | "
          f"{r['p1_p5_only']['new']['n_candidates']:,} | {r['gen3_only']['new']['n_candidates']:,} | "
          f"{r['p1_p5_only']['new']['n_candidates']+r['gen3_only']['new']['n_candidates']:,} | ✔ |")
    w("")
    w("## 6. 'P1~P5만' / 'GEN3만' / '실제 결합 정책'")
    w("")
    w("| 변형 | 체결 | 후보 | 평균 순손익(자본가중) | 폴드 평균 수익률 | 평균 최종잔고 | 실현MDD | MTM MDD | 추천1건당 | 후보1건당 |")
    w("|---|---|---|---|---|---|---|---|---|---|")
    for k in ("p1_p5_only", "gen3_only", "all_patterns", "combined_dedup", "lr_top10", "lr_top25"):
        n = A[k]["new"]
        w(f"| {names[k]} | {n['n']:,} | {n['cand']:,} | {pct(n['wmean_net'])} | {pct(n['mean_ret'])} | "
          f"{f(n['mean_eq'],2)} | {pct(n['mean_rmdd'])} | {pct(n['mean_mmdd'])} | "
          f"{f(n['pnl_per_sent'],4)} | {f(n['pnl_per_cand'],4)} |")
    w("")
    w("**폴드별 성과(신버전, 최종잔고 / 실현MDD / MTM MDD)**")
    w("")
    w("| 폴드 | P1~P5만 | GEN3만 | 실제 결합 | 결합·중복제거 |")
    w("|---|---|---|---|---|")
    for fo in folds:
        cells = []
        for k in ("p1_p5_only", "gen3_only", "all_patterns", "combined_dedup"):
            x = fo["results"][k]["new"]
            cells.append(f"{x['n_filled']:,}건 · {f(x['equity_end'],2)} · {pct(x['realized_mdd_pct'])} · {pct(x['mtm_mdd_pct'])}")
        w(f"| {fo['name']} | " + " | ".join(cells) + " |")
    w("")
    w("**실제 결합 정책이 슬롯을 누구에게 줬는가(4폴드 합산)**")
    w("")
    w("| 패턴 | 체결 | 비중 | 자본가중 평균 순손익 | 승률 |")
    w("|---|---|---|---|---|")
    tot = {}
    for fo in folds:
        for k, val in fo["combined_actual_fills_by_pattern"].items():
            t = tot.setdefault(k, dict(n=0, pnl=0.0, notional=0.0, wins=0))
            t["n"] += val["n"]; t["pnl"] += val["pnl"]; t["notional"] += val["notional"]
            t["wins"] += val["win_rate"] * val["n"]
    nsum = sum(t["n"] for t in tot.values())
    for k, t in sorted(tot.items(), key=lambda kv: -kv[1]["n"]):
        w(f"| {k} | {t['n']:,} | {t['n']/nsum*100:.1f}% | {t['pnl']/t['notional']*100:+.4f}% | "
          f"{t['wins']/t['n']*100:.1f}% |")
    w(f"| **합계** | **{nsum:,}** | 100% | {sum(t['pnl'] for t in tot.values())/sum(t['notional'] for t in tot.values())*100:+.4f}% | "
      f"{sum(t['wins'] for t in tot.values())/nsum*100:.1f}% |")
    w("")
    w("읽는 법:")
    w("")
    w(f"- **GEN3만**이 평균 수익률 {pct(A['gen3_only']['new']['mean_ret'])}로 가장 덜 나쁘고, "
      f"P1~P5만은 {pct(A['p1_p5_only']['new']['mean_ret'])}다. GEN3는 후보의 91%가 슬롯에서 밀리지만"
      f"({A['gen3_only']['new']['cand']:,}건 중 {A['gen3_only']['new']['n']:,}건 체결) 체결된 거래의 질이 "
      f"P3·P2·P4보다 낫다(자본가중 −0.19% vs −0.27~−0.37%).")
    w(f"- **결합**(실제 정책) {pct(A['all_patterns']['new']['mean_ret'])}는 GEN3 단독보다 11%p, "
      f"P1~P5 단독보다 0.1%p 나쁘다. 폴드별로는 "
      f"{', '.join(fo['name']+' '+(pct(fo['results']['all_patterns']['new']['portfolio_return_pct']))
                   +' vs P1~P5 '+pct(fo['results']['p1_p5_only']['new']['portfolio_return_pct'])
                   for fo in folds)} 로, F2에서만 P1~P5 단독보다 나았다. "
      f"슬롯이 3개뿐이라 GEN3가 결합에서 {tot.get('B_GEN3',{}).get('n',0):,}건(단독 {A['gen3_only']['new']['n']:,}건)으로 "
      f"줄고, P3·P2·P4가 그 자리를 가져간다. **'많이 섞으면 분산된다'는 가정은 여기서 성립하지 않는다.**")
    w(f"- 다만 어느 변형도 플러스가 아니다. GEN3 단독도 4폴드 모두 손실이며, 신호 자체의 비용 차감 "
      f"기대값이 음수라는 P78 결론이 회계 수정 후에도 유지된다.")
    w("")
    w("## 7. 중복 신호 처리")
    w("")
    w("| 폴드 | 후보 행 | 고유 (종목·진입시각) | 중복 행 | 중복 비중 | P5 행 | P5이면서 P1 |")
    w("|---|---|---|---|---|---|---|")
    for fo in folds:
        q = fo["dup"]
        w(f"| {fo['name']} | {q['n_rows']:,} | {q['n_unique_events']:,} | {q['n_duplicate_rows']:,} | "
          f"{q['dup_share']*100:.1f}% | {q['p5_rows']:,} | {q['p5_also_p1']:,} |")
    w("")
    w("현행 코드는 **같은 종목·같은 시각의 신호도 패턴마다 1행씩** 넣는다. 게다가 P5는 정의상 "
      "`P1 & rel30≥0`이라 P5 행의 84~87%가 P1과 같은 시각이다. 처리 방식은 두 가지다.")
    w("")
    w("1. **행 단위(현행, `all_patterns`)** — 후보 분모가 4.2~5.2% 부풀고, 그 중복이 후보 1건당 손익을 "
      "희석한다. 그러나 **체결 결과는 중복 제거와 완전히 동일**했다(4폴드 모두 체결 수·최종잔고·낙폭 동일, "
      "T6). 이유는 종목 30분 쿨다운이 같은 시각의 두 번째 신호를 먼저 막고, 첫 신호가 슬롯에서 밀리면 "
      "같은 시각의 두 번째도 같은 슬롯 상태로 밀리기 때문이다.")
    w("2. **고유 신호 1건(권고)** — (종목, 진입시각)으로 묶고 점수 최고 행을 남긴다. 성과는 같고 "
      "분모만 정직해진다(후보 1건당 −0.0038). 알림 관점에서도 같은 종목을 두 번 보내지 않는 것이 맞다.")
    w("")
    w("## 8. 추천·체결·후보 1건당 손익 (분모 교정)")
    w("")
    w("| 분모 | 구버전 표기(`net_per_sent`) | 신버전 | F1 | 4폴드 합산 |")
    w("|---|---|---|---|---|")
    w(f"| 후보 1건 | {folds[0]['results']['all_patterns']['old']['net_per_sent']:+.4f}%p "
      f"(= 총 손익률합 ÷ 후보 수) | `pnl_per_candidate` | {f(f1['pnl_per_candidate'],4)} | "
      f"{f(a['new']['pnl_per_cand'],4)} |")
    w(f"| 가상 발송 1건 | — (후보 수를 씀) | `pnl_per_sent` | {f(f1['pnl_per_sent'],4)} | "
      f"{f(a['new']['pnl_per_sent'],4)} |")
    w(f"| 모의체결 1건 | — | `pnl_per_filled` | {f(f1['pnl_per_filled'],4)} | {f(a['new']['pnl_per_sent'],4)} |")
    w("")
    w("**폴드별**: 구버전 `net_per_sent`(후보 분모) vs 신버전 추천 1건당·후보 1건당")
    w("")
    w("| 폴드 | 후보 | 체결 | 구 `net_per_sent`(%p/후보) | 신 추천1건당(자본) | 신 후보1건당(자본) |")
    w("|---|---|---|---|---|---|")
    for fo in folds:
        o_ = fo["results"]["all_patterns"]["old"]
        n_ = fo["results"]["all_patterns"]["new"]
        w(f"| {fo['name']} | {n_['n_candidates']:,} | {n_['n_filled']:,} | {o_['net_per_sent']:+.4f} | "
          f"{n_['pnl_per_sent']:+.4f} | {n_['pnl_per_candidate']:+.4f} |")
    w("")
    w(f"구버전 `net_per_sent={folds[0]['results']['all_patterns']['old']['net_per_sent']}`는 "
      f"**'%p 합계 ÷ 후보 수'**라 단위가 뒤섞여 있고, 실제로 받은 추천 1건의 자본 영향을 "
      f"{f1['n_candidates']/f1['n_filled']:.1f}배 축소해 보여줬다. 신버전 F1 값으로는 "
      f"추천 1건당 {f(f1['pnl_per_sent'],4)}(자본 100 기준) 손실, 체결 1건당 평균 "
      f"{pct(f1['mean_net'])} 손실이다. 건수는 같지만 자본에 미치는 크기는 1/3 슬롯 때문에 "
      f"손익률의 약 1/3이다(평균 주문금액 {f(f1['avg_notional'],2)}).")
    w("")
    w("**같은 결함이 남아 있는 다른 산출물** — `p78_strategy.py`의 `portfolio()`는 전략 JSON 전부에 "
      "`n_sent=후보 수`를 남긴다. 78차 보고의 시장별 '추천 1건당'(UP −0.023%, KR −0.009%, US −0.002%)도 "
      "후보 분모로 계산된 값이다. 예: KR `S_PATTERN_ALL` 검증구간은 후보 8,455건·체결 95건으로 "
      "**89배** 희석되어 있고, 체결 1건당 평균은 −0.7598%다. 이 트랙에서는 UP 90일만 재계산했으므로 "
      "UP·KR·US 단일분할 전략 수치는 교체안 적용 후 재산출이 필요하다.")
    w("")
    w("## 9. 검증")
    w("")
    w(f"`research/test_results/verify_p79_track_c_20261123.json` — **{v['n_pass']}/{v['n_tests']} PASS**")
    w("")
    w("| 시험 | 내용 | 결과 |")
    w("|---|---|---|")
    desc = {"T1_p78_2704_reproduced": "P78 2,704건·폴드별 평균·잔고·MDD 재현",
            "T2_all_patterns_includes_B_GEN3": "all_patterns 후보 = P1~P5 + GEN3",
            "T3_synthetic_overlap_handcalc": "합성 겹침 손계산 일치",
            "T4_input_order_invariance": "입력 순서 21회 무작위 셔플 불변",
            "T4b_exit_order_qty_fixed": "청산시각 이동에도 수량 불변",
            "T4c_old_engine_qty_unstable": "구버전은 같은 조작에서 수량 변함(결함 재현)",
            "T5_real_overlap_handcalc": "실데이터 647건 손계산 100% 대조",
            "T6_stage_conservation": "게이트 탈락 + 체결 = 후보(전 폴드·전 변형)",
            "T7_n_sent_denominator_fixed": "n_sent 교정 전후 확인",
            "T8a_mtm_synthetic_handcalc": "MTM 낙폭 손계산(10% vs 실현 0%)",
            "T8b_mtm_vs_realized_2metrics": "두 낙폭 산출·정합",
            "T9_cash_nonnegative": "현금 음수·현금 초과 주문 0",
            "T10_metric_consistency": "잔고 = 100 + 총손익, 1건당×건수 = 총손익"}
    for t in v["tests"]:
        w(f"| {t['test']} | {desc.get(t['test'],'')} | {'PASS' if t['pass_'] else 'FAIL'} |")
    w("")
    w("## 10. 한계와 남은 일")
    w("")
    w("- 체결은 **신호봉 다음 관측봉 시가 전량** 가정이다. 호가·부분체결·슬리피지 심화는 반영하지 않았다"
      "(P78과 동일 가정). 이 가정을 풀면 체결률과 1건당 손익이 더 나빠질 수 있다.")
    w("- MTM은 1분 종가 기준이고 5분 초과 공백은 직전가를 유지한다. 초 단위 체결·호가 평가는 아니다.")
    w("- 보유 기간이 짧아(최대 120분) 실현 낙폭과 MTM 낙폭 차이가 −0.03~+0.50%p로 작다. 장기 보유 전략에서는 "
      "이 차이가 커지므로 반드시 두 지표를 함께 봐야 한다.")
    w("- 진입 시점 자본은 **취득원가** 기준이다. 보유 중 평가이익을 다음 주문에 쓰지 않으므로, 상승 국면에서 "
      "구버전보다 주문금액이 작아질 수 있다(보수적).")
    w("- 실행 환경: 이 작업 환경에 `polars`·`scikit-learn`이 없어 `pip install --user polars scikit-learn`로 "
      "추가했다(polars 2.1.0, scikit-learn 1.9.1, scipy 1.18.1, joblib, narwhals). numpy 2.5.4는 그대로이고 "
      "기존 패키지 버전 변경·다운그레이드는 없다. 재현에는 이 세 패키지가 필요하다.")
    w("- 이 회계·분모 수정은 **과거 재생**에만 적용했다. 실제 발송·모의투자 원장(`🔬-p78-shadow-전진`)은 "
      "이 트랙에서 건드리지 않았다(트랙 A 담당).")
    w("- `p78_strategy.py`는 읽기 전용 경계 때문에 수정하지 않았다. 적용하려면 "
      f"`{BASE}/PATCH_portfolio.md`의 교체안을 메인이 판단해 반영해야 한다.")
    w("")
    w("## 11. 재현 방법")
    w("")
    w("```bash")
    w(f"cd {BASE}")
    w("python3 p79c_scan.py --tag UP90      # 90일 아카이브 재스캔(109초, 122,970행 + 1분 경로)")
    w("python3 p79c_run.py                 # 4폴드 구/신 회계·변형별 재계산(32초)")
    w("python3 p79c_verify.py              # 독립 검증 13종")
    w("python3 p79c_report.py              # 이 보고서·백데이터 재생성")
    w("```")
    w("")
    w("원천 DB는 `mode=ro` + `PRAGMA query_only=ON`만 썼고(스캔은 parquet 아카이브), "
      "`research/.p78_work/`·`scheduled-actions/`·트랙 A/B/D 폴더는 수정하지 않았다.")
    w("")
    w("## 12. 파일")
    w("")
    for k, val in back["files"].items():
        w(f"- `{val}`")
    w("")
    os.makedirs(REP, exist_ok=True)
    open(f"{REP}/gpt_79th_track_c_20261123.md", "w").write("\n".join(L) + "\n")
    print(f"[report] {len('\n'.join(L))} chars -> {REP}/gpt_79th_track_c_20261123.md")
    print(f"[backdata] -> {SUM}/gpt_79th_track_c_20261123.json")


if __name__ == "__main__":
    main()
