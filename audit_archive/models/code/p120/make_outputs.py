#!/usr/bin/env python3
"""P120 6단계 — 기계판독 요약(evaluation_summaries) 조립."""
import json

import lib120 as P

S18 = "<WORKSPACE>/research/evaluation_summaries/"
S19 = "<WORKSPACE>/research/reports/"


def strip_none(x):
    if isinstance(x, dict):
        return {k: strip_none(v) for k, v in x.items()}
    if isinstance(x, list):
        return [strip_none(v) for v in x]
    if isinstance(x, float) and (x != x or x in (float("inf"), float("-inf"))):
        return None
    if hasattr(x, "item"):
        return strip_none(x.item())
    return x


def slim(s, keys):
    return {k: s.get(k) for k in keys if k in s}


def main():
    out = dict(
        round="P120",
        title="3시장 장기 일봉·1h 봉 MLP(신경망)·HGB(트리) 스윙 공식 발굴",
        date="2026-11-29",
        goal="UP·KR·US 상승 전 포착→대응 가능한 시점 알림→비용 차감 후 수익 반복(실전 성공률 100% 근접)",
        protocol=dict(
            data=["research/.p118/daily_bars.db (일봉, mode=ro)", "research/.p119/bars.db (1h, mode=ro)"],
            features="P118 34개(일봉)·P119 34개(1h) 인과 특징 재사용",
            split="전반 65% 개발 / 후반 35% OOS",
            walk_forward="개발·OOS 각 4블록, 블록마다 '그 블록 시작 이전' 데이터만으로 재학습(엠바고 일봉 15일·1h 3일)",
            label=dict(daily="H10 내 +5% 도달(분류) / H10·TP5% 설계 수익·당일중립(회귀)",
                       hourly="H72 내 +10% 도달(분류) / H72·TP10% 설계 수익·당일중립(회귀)"),
            models=["MLPClassifier(64,32)", "MLPRegressor(64,32)", "MLPRegressor(64,32)+당일중립 타깃",
                    "HistGradientBoostingClassifier", "HistGradientBoostingRegressor(당일중립)"],
            selection="개발 구간에서만 모델·상위 p%(1·2·5·10·20)·선택방식(일별 횡단면 순위/절대 임계값)·청산 4종 선택(전·후반 평균의 최솟값)",
            selection_primary_mode="일별 횡단면 상위 p% (절대 임계값은 점수 분포 이동으로 선택률이 1%→최대 11.4%로 표류)",
            costs={"KR": 0.0025, "US": 0.0015, "UP": 0.0045},
            fill_filters=["다음 시가 갭 > +5% 제외", "진입봉 가격고정(시=고=저) 제외",
                          "진입봉 거래량 < 신호봉 20% 제외", "신호봉 몸통 +25% 이상 제외"],
            gates=["① 비용차감 평균>0", "② 일 블록 95% CI 하한>0", "③ 상위 5일 제외>0",
                   "④ 5슬롯 FIFO 포트폴리오>0", "⑤ 미래봉 교란 불변성 PASS"],
            ai_calls=0,
        ),
        datasets={}, invariance={}, finalists=[], deployables=[],
    )

    for ds in ("daily", "hourly"):
        for mk in ("KR", "US", "UP"):
            e = json.load(open(P.BASE + f"eval_{ds}_{mk}.json"))
            w = json.load(open(P.BASE + f"wf_{ds}_{mk}.json"))
            key = f"{ds}_{mk}"
            out["datasets"][key] = dict(
                split_day=e["split_day"], base_rate=e["base_rate"], grid=len(e["grid"]),
                models={k: dict(auc_dev=v["auc_dev"], auc_oos=v["auc_oos"], corr_oos=v["corr_oos"],
                                sel_rate_oos=v["sel_rate_oos"]) for k, v in e["models"].items()},
                blocks=[dict(tag=b["tag"], k=b["k"], train_rows=b["train_rows"],
                             block_rows=b["block_rows"], skipped=b["skipped"]) for b in w["blocks"]],
                picks=[dict(model=s["model"], mode=s["mode"], p=s["p"], H=s["H"], TP=s["TP"],
                            dev_mean=s.get("devA") and float((s["devA"] + s["devB"]) / 2),
                            oos=slim(s, ["n", "mean", "ci_lo", "ci_hi", "mean_ex_top5", "win_rate",
                                         "pf", "median", "per_day", "days"]),
                            portfolio=s.get("portfolio"), portfolio_liq=s.get("portfolio_liq"),
                            gates=s["gates"], pass4=s["pass4"]) for s in e["oos"]],
                rules=[dict(rule=r["rule"], kind=r["kind"], H=r["H"], TP=r["TP"],
                            n=r.get("n"), mean=r.get("mean"), ci_lo=r.get("ci_lo"),
                            ci_hi=r.get("ci_hi"), mean_ex_top5=r.get("mean_ex_top5"),
                            portfolio=r.get("portfolio")) for r in e["rules"]],
                controls=[dict(feature=c["feature"], p=c["p"], n=c["n"], mean=c["mean"],
                               ci_lo=c["ci_lo"], mean_ex_top5=c["mean_ex_top5"]) for c in e["controls"]],
            )
            try:
                out["invariance"][key] = json.load(open(P.BASE + f"invariance_{ds}_{mk}.json"))
            except FileNotFoundError:
                pass

    for r in json.load(open(P.BASE + "final120.json")):
        out["finalists"].append(dict(
            name=r["name"], market=r["mk"], dataset=r["ds"], model=r["model"], p=r["p"],
            conds=[list(c) for c in r["conds"]], H=r["H"], TP=r["TP"],
            dev=slim(r["dev"], ["n", "mean", "ci_lo", "ci_hi", "mean_ex_top5", "win_rate"]),
            oos=slim(r["oos"], ["n", "mean", "ci_lo", "ci_hi", "mean_ex_top5", "win_rate", "pf",
                                "median", "days", "per_day", "quarterly", "portfolio", "portfolio_liq"]),
            strict_plus_30bp=slim(r["oos_strict30"], ["n", "mean", "ci_lo", "ci_hi"]),
            excess=r["excess"], loss=r["loss"], symbols=r["symbols"],
            plateau=r["plateau"], gates=r["gates"], PASS5=r["PASS5"],
            judgeable=bool(r["oos"]["n"] >= 50)))

    out["deployables"] = json.load(open(P.BASE + "models/index.json"))
    out["conclusion"] = dict(
        pass5_candidates=["A KR1h 규칙∩MLP알파 p1 (+3.39%/건, n=406) — 최우선",
                          "B KR1h MLP알파 p1 단독 (+0.79%/건, n=1658, 비용+0.3%p시 CI 0포함)",
                          "C KR일봉 HGB분류 p1 (+1.79%/건, n=393, MDD -56%로 필터 전용)",
                          "E US일봉 HGB분류 p2 (+2.03%/건, n=470)"],
        observation_only=["D KR일봉 급락갭∩HGB p1 (+4.55%/건, n=21) — 표본 부족, 판정 불가"],
        fail_markets=["UP 일봉·UP 1h·US 1h 전 모델 기각(5게이트 중 ①~④ 탈락)", "US 일봉은 상위 2%(HGB)·상위 20%(알파)만 통과"],
        key_findings=[
            "결합 시너지가 단독보다 크다: KR 1h 시장급락 반등규칙 +1.99% → ∩모델 상위1% +3.39%",
            "예측력과 수익은 다르다: US 1h HGB AUC 0.82·목표도달률 27.6%(기저 4.0%)인데 건당 +0.22%(CI 0)",
            "단일 특징 통제를 이긴다: KR 일봉 top1% 단일특징 최대 +1.24%(CI 0포함) vs 모델 +1.75%",
            "손절은 전 후보에서 역효과(5/8/10% 전부 악화) — 5슬롯 분산으로 관리",
        ],
        not_yet=["생존편향 미제거", "OOS 1개년", "실시간 체결·미체결 미검증"],
    )
    path = S18 + "p120_long_horizon_mlp_swing_20261129.json"
    json.dump(strip_none(out), open(path, "w"), ensure_ascii=False, indent=1)
    print("wrote", path, len(json.dumps(out)))


if __name__ == "__main__":
    main()
