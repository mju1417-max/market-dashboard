#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P103-8 — 백데이터 JSON 조립. READ-ONLY (쓰기는 산출물 파일 1개)."""
from __future__ import annotations

import json
import os
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = "<WORKSPACE>/research/evaluation_summaries/gpt_99th_90d_conditional_exit_20261128.json"
sys.path.insert(0, HERE)


def j(name):
    return json.load(open(os.path.join(HERE, name)))


def main():
    disc = j("disc.json")
    rules = j("rules2.json")
    diag = j("diag.json")
    oracle = j("oracle.json")
    book = j("book.json")
    e2 = j("rules_e2.json")
    delta = j("delta.json")

    # 경로 × 정책 표
    from evaluate2 import Sim, build, load, SPLIT
    D = load(); sim = Sim(D); P = sim.P
    r120, mfe120, mae120 = P["r_120"], P["mfe_120"], P["mae_120"]
    R = (mfe120 >= 2.0) & (r120 < 0.5 * mfe120)
    F = (~R) & (mfe120 < 2.0) & (r120 <= -1.5)
    Dd = (~R) & (~F) & (mae120 <= -1.0) & (r120 >= 0.5)
    N = ~(R | F | Dd)
    pol = {"fixed60": dict(kind="fixed", hold=60), "fixed120": dict(kind="fixed", hold=120),
           "fixed240": dict(kind="fixed", hold=240), "fixed1440": dict(kind="fixed", hold=1440),
           "trail12": dict(kind="trail", trail=12.0), "Ct_x-2": dict(kind="ext", x=-2.0, mode="trail", trail=12.0),
           "Ct_x0": dict(kind="ext", x=0.0, mode="trail", trail=12.0),
           "A_k30_a2_b1": dict(kind="cut", k=30, a=2.0, b=1.0)}
    nets = {k: build(sim, r)[0] for k, r in pol.items()}
    oos = sim.day >= SPLIT
    pathpol = {}
    for nm, m in (("R", R), ("F", F), ("D", Dd), ("N", N), ("ALL", np.ones(sim.n, bool))):
        pathpol[nm] = {k: dict(all=round(float(np.nanmean(nets[k][m])), 3),
                               oos=round(float(np.nanmean(nets[k][m & oos])), 3)) for k in pol}

    # 핵심 규칙만 남긴 규칙표
    keep = ["fixed60", "fixed120", "fixed240", "fixed480", "fixed720", "fixed1440",
            "trail8", "trail12", "trail20", "A_k30_a2", "A_k30_a2_b1", "A_k60_a2.5",
            "B_k45_g1.5_d1", "Bp_k45_g1.5_d1", "C_z0_h1440", "Ct_z0", "Ct_x-2", "Ct_x0",
            "Ct_y10", "D_k60_a4_x-1_t"]
    rule_tbl = {}
    for k in keep:
        e = rules["rules"][k]
        rule_tbl[k] = dict(family=e["family"], rule=e["rule"], IS=e["IS"], OOS=e["OOS"],
                           hold_oos=e["hold_oos"], matched_oos=e["matched_oos"],
                           cond_alpha_oos=e["cond_alpha_oos"],
                           delta_vs_120=delta.get(k))

    # 조기 청산 회계(아낀/놓친) — OOS
    b120 = build(sim, dict(kind="fixed", hold=120))[0]
    acc = {}
    for nm, ru in (("A_k30_a2_b1", dict(kind="cut", k=30, a=2.0, b=1.0)),
                   ("A_k30_a2", dict(kind="cut", k=30, a=2.0)),
                   ("A_k60_a2.5", dict(kind="cut", k=60, a=2.5)),
                   ("B_k45_g1.5_d1", dict(kind="lock", k=45, g=1.5, d=1.0))):
        nn = build(sim, ru)[0]
        d = b120 - nn
        for tag, msk in (("IS", ~oos), ("OOS", oos)):
            dd = d[msk]
            acc.setdefault(nm, {})[tag] = dict(
                n_cut=int((np.abs(dd) > 1e-9).sum()),
                saved=round(float(-dd[dd < 0].sum()), 1),
                missed=round(float(dd[dd > 0].sum()), 1),
                net=round(float((nn[msk] - b120[msk]).sum()), 1),
                win_cut=int((dd < 0).sum()), lose_cut=int((dd > 0).sum()), same=int((dd == 0).sum()),
                tail_n=int((nn[msk] <= -3).sum()), tail_sum=round(float(nn[msk][nn[msk] <= -3].sum()), 1),
                tail_n_base=int((b120[msk] <= -3).sum()),
                tail_sum_base=round(float(b120[msk][b120[msk] <= -3].sum()), 1))

    out = {
        "meta": dict(
            title="90일 보유 경로 · 조건부 청산 vs 120분 만기",
            generated_kst="2026-11-28",
            engine="research/.p103_path/ (build_paths.py · build_e1_mat.py · analyze_paths.py · evaluate2.py · "
                   "diag.py · oracle.py · book.py · eval_e2.py · delta.py)",
            data="research/.p100/grid_UP90.npz (업비트 공식 90일 1분봉, 91일 × 1440분 × 120종목)",
            days=[20689, 20779], n_days=91, split_day=20744,
            IS="day < 20744 (55일)", OOS="day >= 20744 (36일)",
            cost_rt_pct=0.1999,
            entry_rules=dict(
                E1="24h 고점 대비 -10% 이하 + 종목당 1440분 1회 (p101 채택 후보와 동일) — n=1,583",
                E2="당일 레인지 하단 15% & 60분 수익률 <= -1.5% + 종목당 120분 쿨다운 (현행 GEN3 눌림 재현) — n=17,679"),
            execution="진입=신호 t+5분 이후 첫 실제 봉 종가(10분 내 미체결 제외). 청산=목표시각 이후 첫 실제 봉 종가. "
                      "트레일=실제 high/low, 레벨 관통 시 레벨가(갭은 봉 종가) 체결.",
            reads_only="DB·원장·예약·실거래 쓰기 0건, AI 추가 호출 0회(파이썬 단독)"),
        "labels": disc["labels"],
        "label_defs": dict(
            R="mfe120 >= +2.0% & r120 < 0.5*mfe120 (상승 후 반납)",
            F="not R & mfe120 < +2.0% & r120 <= -1.5% (회복 실패)",
            D="not R,F & mae120 <= -1.0% & r120 >= +0.5% (눌림 후 회복)",
            N="나머지(중립)", priority="R > F > D"),
        "path_outcome_by_horizon": diag,
        "discriminators": dict(
            auc=disc["auc"], thresholds_IS_to_OOS=disc["thr"], quantiles=disc["quant"],
            logit=disc["logit"]),
        "oracle_ceiling": oracle,
        "path_x_policy": pathpol,
        "cut_accounting": acc,
        "policy_table": rule_tbl,
        "n_rules_tested": rules["meta"]["n_rules"],
        "family_selection": rules["selected"],
        "is_best_all": rules["is_best_all"],
        "oos_best_all": rules["oos_best_all"],
        "book_3slot": book,
        "E2_live_gen3": dict(meta=e2["meta"], baselines={k: e2["rules"][k] for k in
                                                        ("fixed60", "fixed120", "fixed240", "fixed480", "fixed720", "fixed1440", "trail12")},
                             selected=e2["selected"]),
        "limitations": [
            "관측 91일 = 사실상 하나의 시장 국면(업비트 OOS 동일가중 -24.2%). 다른 국면에서 부호 유지 미확인.",
            "3경로 라벨은 120분 창의 결과로 정의했다. 따라서 F(회복 실패)의 1440분 회복은 '120분에 낮은 값으로 선택된' 조건화 효과를 일부 포함한다.",
            "E1 표본은 이미 24h 고점 대비 -10% 딥 상태라 평균회귀 성향이 강한 모집단이다. 다른 진입에는 그대로 옮겨지지 않는다.",
            "252개 규칙을 훑었고 IS 최고를 OOS로 옮기는 방식이다. 다중검정 위험이 있으므로 family 별 OOS 분포(share_pos)를 함께 봐야 한다.",
            "체결 가정은 1분봉 종가·레벨 체결이다. 트레일은 레벨가 체결로 낙관적이며, 추가 슬리피지 1%p/2%p에서 순수익이 선형으로 줄어든다(p101 스트레스 +2.14/+1.14).",
            "미국·한국은 90일 창이 없어(17일·14일) 이 설계로 비교하지 않았다.",
            "전진(포워드) 검증 없음. p101 과 동일하게 Shadow 전진이 필요하다.",
        ],
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    json.dump(out, open(OUT, "w"), ensure_ascii=False, indent=1, default=str)
    print("wrote", OUT, round(os.path.getsize(OUT) / 1024, 1), "KB")


if __name__ == "__main__":
    main()
