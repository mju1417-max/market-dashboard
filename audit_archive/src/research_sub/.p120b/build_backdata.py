#!/usr/bin/env python3
"""P120b — 백데이터 조립: research/evaluation_summaries/p120_causal_reverify_20261201.json"""
import json
import os
import sys

import numpy as np

BASE = "<WORKSPACE>/research/.p120b/"
P120 = "<WORKSPACE>/research/.p120/"
SA = "<WORKSPACE>/scheduled-actions/"
OUT = "<WORKSPACE>/research/evaluation_summaries/p120_causal_reverify_20261201.json"

DS = [("hourly", "KR"), ("hourly", "US"), ("hourly", "UP"),
      ("daily", "KR"), ("daily", "US"), ("daily", "UP")]
INV = {f"{ds}_{mk}": json.load(open(P120 + f"invariance_{ds}_{mk}.json")) for ds, mk in DS}

CAND_META = {
    "A": ("KR 1h 급락반등 규칙 ∩ MLP알파 봉단위 1%", "shadow"),
    "B": ("KR 1h MLP알파 봉단위 1% 단독(P120 'KR pass4')", "reject"),
    "C": ("KR 일봉 HGB분류 상위 1%", "daily-ok"),
    "D": ("KR 일봉 급락갭완화 ∩ HGB분류 1%(n<50 판정불가)", "observe"),
    "E": ("US 일봉 HGB분류 상위 2%", "shadow"),
    "K1": ("KR 1h MLP분류 5%", "reject"),
    "K2": ("KR 일봉 MLP분류 1%", "daily-ok"),
    "K3": ("KR 일봉 MLP회귀 5%", "daily-ok"),
    "K4": ("KR 일봉 MLP알파 5%", "daily-ok"),
    "K5": ("KR 일봉 HGB알파 1%", "daily-ok"),
    "U1": ("US 일봉 MLP분류 1%", "reject"),
    "U2": ("US 일봉 HGB알파 20%", "daily-ok"),
    "U3": ("US 일봉 MLP알파 20%", "daily-ok"),
    "U4": ("US 1h MLP알파 1%", "reject"),
    "U5": ("US 1h HGB분류 1%", "reject"),
    "P1": ("UP 일봉 HGB분류 2%", "reject"),
    "P2": ("UP 일봉 MLP알파 5%", "reject"),
    "P3": ("UP 1h HGB알파 1%", "reject"),
}


def summ(s):
    if not s or not s.get("n"):
        return None
    p = s.get("portfolio") or {}
    return dict(n=s["n"], mean=s.get("mean"), ci_lo=s.get("ci_lo"), ci_hi=s.get("ci_hi"),
                win_rate=s.get("win_rate"), days=s.get("days"), per_day=s.get("per_day"),
                mean_ex_top5=s.get("mean_ex_top5"), pf=s.get("pf"), median=s.get("median"),
                avg_win=s.get("avg_win"), avg_loss=s.get("avg_loss"), p05=s.get("p05"),
                worst=s.get("worst"), frac_le10=s.get("frac_le10"),
                portfolio=dict(ret=p.get("ret"), mdd=p.get("mdd"), trades=p.get("trades"))
                if p else None, quarterly=s.get("quarterly"))


def gates(s):
    if not s or not s.get("n"):
        return dict(G1=False, G2=False, G3=False, G4=False, PASS=False)
    g1 = s["mean"] > 0
    g2 = s.get("ci_lo") is not None and s["ci_lo"] > 0
    g3 = s.get("mean_ex_top5") is not None and s["mean_ex_top5"] > 0
    g4 = bool((s.get("portfolio") or {}).get("ret", 0) > 0)
    return dict(G1=bool(g1), G2=bool(g2), G3=bool(g3), G4=bool(g4), PASS=bool(all((g1, g2, g3, g4))))


def main():
    out = dict(
        id="p120_causal_reverify_20261201",
        date="2026-12-01",
        title="P120 봉 단위 인과 재검증 — 일별 횡단면 누수 제거 후 재평가",
        origin=dict(
            finding_from="research/reports/p123_symbolic_gp_discovery_20261201.md §2.1",
            issue="P120 eval120.rank_pct 가 day(=ts//86400) 단위로 횡단면 상위 p%를 골라, "
                  "1시간봉에서 앞 봉의 순위가 같은 날 뒤 봉 점수로 결정됐다(미래참조).",
            scope="P120 후보 18개 + 개발그리드 재선택(6 데이터셋) + Shadow 러너 인과성 감사"),
        method=dict(
            scores="P120 wf_{ds}_{mk}.npz 재사용(재학습 없음) — 피처·모델·체결·비용·청산 P120과 동일",
            modes=dict(day="P120 원 방식(같은 날 횡단면, 1h는 누수)",
                       ts="봉 단위 횡단면(같은 ts) — 1h의 순수 인과 기준, 일봉은 day와 동일",
                       abs="개발 블록 학습창 분포의 상위 p% 절대 임계값 — 인과",
                       p120slice="final120.py 방식(전체 구간 평가 후 day로 잘라 OOS) — P120 보고값 재현용"),
            stats=("일(day) 블록 부트스트랩 95% CI 2,000회 · 상위5일 제외 · 5슬롯 FIFO(배분 순서는 해당 모델 점수, "
                   "규칙 단독은 mlp_clf 점수) · 분기 · 비용 +0.3%p 엄격 · 시장중립 초과"),
            causality="특징 절단불변성(P120 inv120, 재확인) + 선택 as-of 일치율(같은 봉까지만 알 때 top p%가 유지되는가)",
        ),
        data=dict(datasets={f"{ds}_{mk}": dict(invariance=INV[f"{ds}_{mk}"]) for ds, mk in DS}),
    )

    cands = []
    for ds, mk in DS:
        rev = json.load(open(BASE + f"rev_{ds}_{mk}.json"))
        asof = json.load(open(BASE + f"asof_{ds}_{mk}.json"))
        out["data"]["datasets"][f"{ds}_{mk}"].update(
            rows=rev["rows"], market=mk, dataset=ds, cost=rev["cost"], split_day=rev["split_day"],
            daily_key_check=rev.get("daily_key_check"),
            selection_set_diff=rev["leak"], asof_select=asof["models"],
            build_seconds=rev["build_seconds"])
        out["data"]["datasets"][f"{ds}_{mk}"]["grid_picks"] = {
            mode: [{k: p.get(k) for k in ("model", "p", "H", "TP", "devA", "devB", "score",
                                          "n", "mean", "ci_lo", "ci_hi", "mean_ex_top5")}
                   | dict(portfolio=(p.get("portfolio") or {}).get("ret"),
                          mdd=(p.get("portfolio") or {}).get("mdd")) for p in rev.get("picks", {}).get(mode, [])]
            for mode in ("day", "ts")}
        out["data"]["datasets"][f"{ds}_{mk}"]["rules"] = [
            {k: r.get(k) for k in ("rule", "H", "TP", "n", "mean", "ci_lo", "ci_hi", "win_rate",
                                   "mean_ex_top5")} | dict(portfolio=(r.get("portfolio") or {}).get("ret"),
                                                          mdd=(r.get("portfolio") or {}).get("mdd"))
            for r in rev["rules"]]
        for c in rev["candidates"]:
            row = dict(id=c["id"], name=CAND_META[c["id"]][0], tag=CAND_META[c["id"]][1],
                       dataset=ds, market=mk, model=c["model"], p=c["p"], H=c["H"], TP=c["TP"],
                       rule_conds=c.get("conds") or [], shadow=(c.get("shadow") or None))
            for mode in ("day", "ts", "abs"):
                row[f"{mode}_dev"] = summ(c.get(f"{mode}_dev"))
                row[f"{mode}_oos"] = summ(c.get(f"{mode}_oos"))
                row[f"{mode}_oos_gates"] = gates(c.get(f"{mode}_oos"))
                if c.get(f"{mode}_oos_p120slice"):
                    row[f"{mode}_oos_p120slice"] = c[f"{mode}_oos_p120slice"]
                if c.get(f"{mode}_oos_strict"):
                    row[f"{mode}_oos_strict30bp"] = c[f"{mode}_oos_strict"]
                    row[f"{mode}_oos_excess"] = c[f"{mode}_oos_excess"]
            # 판정: 봉 단위 인과 기준
            row["verdict_ts"] = ("표본부족(n<50, 관찰)" if c["id"] == "D" else
                                 ("통과" if row["ts_oos_gates"]["PASS"] else
                                  ("경계(CI 0 포함)" if row["ts_oos"] and row["ts_oos"]["mean"] > 0
                                   else "탈락")))
            row["inflation_pctp"] = (None if not (row["day_oos"] and row["ts_oos"])
                                     else round(100 * (row["day_oos"]["mean"] - row["ts_oos"]["mean"]), 3))
            cands.append(row)
    out["candidates"] = cands

    # P120 원 보고값(대조)
    fin = json.load(open(P120 + "final120.json"))
    out["p120_reported"] = [dict(name=x["name"], model=x["model"], p=x["p"], H=x["H"], TP=x["TP"],
                                 oos=dict(n=x["oos"]["n"], mean=x["oos"]["mean"], ci_lo=x["oos"]["ci_lo"],
                                          ci_hi=x["oos"]["ci_hi"], win_rate=x["oos"]["win_rate"],
                                          mean_ex_top5=x["oos"]["mean_ex_top5"],
                                          portfolio=x["oos"]["portfolio"]),
                                 gates=x["gates"], PASS5=x["PASS5"]) for x in fin]

    # 상세(A/E)
    det = json.load(open(BASE + "detail_A_E.json")) if os.path.exists(BASE + "detail_A_E.json") else {}
    out["detail"] = det
    if os.path.exists(BASE + "inv_selection.json"):
        out["selection_truncation_invariance"] = json.load(open(BASE + "inv_selection.json"))

    # Shadow 감사
    kr = json.load(open(SA + "🕒-kr-시간봉-스윙-shadow/state/kr_1h_swing_shadow.json"))
    krs = json.load(open(SA + "🕒-kr-시간봉-스윙-shadow/state/selftest.json"))
    dy = json.load(open(SA + "🌟-3시장-일봉-스윙-통합-shadow/state/swing_shadow.json"))
    dys = json.load(open(SA + "🌟-3시장-일봉-스윙-통합-shadow/state/selftest.json"))
    out["shadow_audit"] = dict(
        kr_1h=dict(
            action="scheduled-actions/🕒-kr-시간봉-스윙-shadow",
            rule="KR_INDEXDIP_MLP_A",
            rank_definition="runner/kr_1h_swing_shadow.py p120_rank_pct(sc, keys) — keys=채점 봉의 ts. "
                            "한 회차에 한 봉씩 채점하므로 그룹이 곧 '같은 봉 시각'이다.",
            causal=True,
            evidence=dict(selftest_p120_rank=krs["checks"]["p120_rank"],
                          selftest_model_parity=dict(feat_max_abs_diff=krs["checks"]["p120"]["feat_max_abs_diff"],
                                                     score_max_abs_diff=krs["checks"]["p120"]["score_max_abs_diff"],
                                                     causality=krs["checks"]["p120"]["causality"],
                                                     pass_=krs["checks"]["p120"]["pass_"]),
                          pool="최소 5종목 · pct=r/(N-1) · pct≥0.99 · 절대 점수 문턱 없음"),
            live=dict(started_at=kr["stats"]["started_at"], forward_days=kr["stats"]["forward_days"],
                      n_sig=kr["stats"]["rules"]["KR_INDEXDIP_MLP_A"]["n_sig"],
                      n_closed=kr["stats"]["rules"]["KR_INDEXDIP_MLP_A"]["n_closed"],
                      maturity=kr["stats"]["maturity"]["state"],
                      latest_bar=kr["stats"]["latest_confirmed_kst"],
                      coverage=kr["stats"]["coverage"],
                      last_status=kr["last_status"]),
            note="가동 중인 러너는 봉 단위 순위라 미래참조 없음. 문제는 러너가 아니라 "
                 "P120 원 보고의 OOS 수치(+3.39%)와 action.md·04시 보고가 인용하는 기준값이다."),
        daily_3m=dict(
            action="scheduled-actions/🌟-3시장-일봉-스윙-통합-shadow",
            rule="US_HGB_E",
            rank_definition="runner/swing_shadow.py p120_rank_pct — keys=날짜 ordinal. 일봉은 "
                            "(종목,날짜)가 1봉이므로 '일 단위' = '봉 단위'다(재검증에서 선택셋 완전 동일 확인).",
            causal=True,
            evidence=dict(daily_key_check=json.load(open(BASE + "rev_daily_US.json"))["daily_key_check"],
                          asof_select=json.load(open(BASE + "asof_daily_US.json"))["models"],
                          selftest_p120_rank=dys["checks"].get("p120_rank"),
                          pass_=dys.get("pass_")),
            live=dict(started_at=dy["stats"]["started_at"], forward_days=dy["stats"]["forward_days"],
                      n_sig=dy["stats"]["rules"]["US_HGB_E"]["n_sig"],
                      n_closed=dy["stats"]["rules"]["US_HGB_E"]["n_closed"],
                      maturity=dy["stats"]["maturity"]["state"],
                      coverage=dy["coverage"], last_status=dy["last_status"]),
            note="누수 없음. E의 P120 수치는 일봉이므로 재계산해도 동일하다(±1건 경계효과)."),
    )

    # 판정 요약
    def find(cid, mode="ts"):
        r = next(x for x in cands if x["id"] == cid)
        return r[f"{mode}_oos"], r[f"{mode}_oos_gates"]
    a_oos, a_g = find("A")
    b_oos, b_g = find("B")
    e_oos, e_g = find("E")
    a_p120 = next(x for x in out["p120_reported"] if x["name"].startswith("A "))
    out["verdict"] = dict(
        A=dict(keep=True,
               p120=dict(n=a_p120["oos"]["n"], mean=a_p120["oos"]["mean"], ci_lo=a_p120["oos"]["ci_lo"],
                         ci_hi=a_p120["oos"]["ci_hi"], ex5=a_p120["oos"]["mean_ex_top5"],
                         port=a_p120["oos"]["portfolio"]["ret"], mdd=a_p120["oos"]["portfolio"]["mdd"]),
               causal=dict(n=a_oos["n"], mean=a_oos["mean"], ci_lo=a_oos["ci_lo"], ci_hi=a_oos["ci_hi"],
                           ex5=a_oos["mean_ex_top5"], port=a_oos["portfolio"]["ret"],
                           mdd=a_oos["portfolio"]["mdd"]),
               inflation_pctp=round(100 * (a_p120["oos"]["mean"] - a_oos["mean"]), 3),
               reason="봉 단위에서도 5게이트 유지 · 18조합 플래토 전부 CI 하한>0 · 규칙 단독(+1.99%) 대비 유지"),
        B=dict(keep=False, causal=dict(n=b_oos["n"], mean=b_oos["mean"], ci_lo=b_oos["ci_lo"],
                                       ci_hi=b_oos["ci_hi"]),
               reason="P123 예측대로 CI 하한이 0 아래로 내려감(G2 탈락). 단독 후보 근거 소멸"),
        E=dict(keep=True, causal=dict(n=e_oos["n"], mean=e_oos["mean"], ci_lo=e_oos["ci_lo"],
                                      ci_hi=e_oos["ci_hi"]),
               reason="일봉은 선택 단위가 같아 수치 불변(누수 없음). 3분할 전 구간 양수"),
        shadow_runners_have_future_leak=False,
        code_change_needed=False,
        doc_fix_needed=True,
        selection_unit=dict(
            KR_INDEXDIP_MLP_A=dict(research="day(같은 날, 누수)", shadow="ts(같은 봉 시각, 인과)",
                                   match=False,
                                   note="운영은 올바른 정의. 연구 수치(+3.39%)만 부풀려짐 → 문서 정정 필요"),
            US_HGB_E=dict(research="day(=봉, 일봉)", shadow="date(=봉, 일봉)", match=True,
                          note="누수 없음, 수치 불변"),
            KR_pass4_mlp_alpha_p1=dict(research="day(누수)", shadow="미등록", match=None,
                                       note="탈락 — 등록 금지"),
        ),
    )

    json.dump(out, open(OUT, "w"), ensure_ascii=False, indent=1, default=float)
    print("wrote", OUT, os.path.getsize(OUT), "bytes")


if __name__ == "__main__":
    main()
