#!/usr/bin/env python3
"""P121 기계판독 요약 조립 → research/evaluation_summaries/p121_us_1h_mlp_swing_20261130.json"""
import json

BASE = "<WORKSPACE>/research/.p121/"
OUT = "<WORKSPACE>/research/evaluation_summaries/p121_us_1h_mlp_swing_20261130.json"

ev = json.load(open(BASE + "eval121_US.json"))
evr = json.load(open(BASE + "eval121r_US.json"))
fin = json.load(open(BASE + "final121.json"))
det = json.load(open(BASE + "detail_alpha4810.json"))
wf = json.load(open(BASE + "wf121_US.json"))
inv = json.load(open(BASE + "invariance_hourly_US.json"))

KEYS = ("n", "mean", "ci_lo", "ci_hi", "mean_ex_top5", "win_rate", "pf", "portfolio",
        "portfolio_liq", "quarterly", "days", "p05", "worst")


def slim(s):
    o = {k: s.get(k) for k in KEYS if k in s}
    if isinstance(o.get("portfolio"), dict):
        o["portfolio"] = {k: o["portfolio"].get(k) for k in ("trades", "ret", "mdd")}
    if isinstance(o.get("portfolio_liq"), dict):
        o["portfolio_liq"] = {k: o["portfolio_liq"].get(k) for k in ("trades", "ret", "mdd")}
    if isinstance(o.get("quarterly"), dict):
        o["quarterly"] = {k: round(v["mean"], 4) for k, v in o["quarterly"].items()}
    return o


expanding = []
for p in ev["oos"]:
    expanding.append(dict(model=p["model"], p=p["p"], dip=p["dip"], H=p["H"], TP=p["TP"],
                          family=p["family"], dev_score=p["dev_score"], devA=p["devA"], devB=p["devB"],
                          gates=p["gates"], pass5=p["pass5"], oos=slim(p)))
rolling = []
for p in evr["oos"]:
    rolling.append(dict(model=p["model"], p=p["p"], dip=p["dip"], H=p["H"], TP=p["TP"],
                        dev_score=p["dev_score"], gates=p["gates"], pass5=p["pass5"], oos=slim(p)))
finalists = []
for r in fin:
    finalists.append(dict(name=r["name"], family=r["family"], dev=slim(r["dev"]), oos=slim(r["oos"]),
                          strict30=slim(r["oos_strict30"]), excess=r["excess"],
                          anatomy=r["anatomy"], loss=r["loss"], symbols=r["symbols"],
                          top_symbols=r["top_symbols"][:5],
                          plateau_pos=r["plateau_pos"], plateau_n=r["plateau_n"]))

alpha_detail = {k: dict(summary=slim(v["summary"]), strict=slim(v["strict"]),
                        excess=dict(n=v["excess"].get("n"), mean=v["excess"].get("mean"),
                                    ci_lo=v["excess"].get("ci_lo"), ci_hi=v["excess"].get("ci_hi")))
                for k, v in det.items()}

dip = {
    "days_dev": {"-0.02": 65, "-0.03": 26, "-0.04": 12},
    "days_oos": {"-0.02": 34, "-0.03": 13, "-0.04": 3},
    "all_symbols_H72TP10": {
        "dev": {"-0.02": dict(n=66502, mean=0.0067, ex5=-0.0001),
                "-0.03": dict(n=25170, mean=0.0190, ex5=0.0030),
                "-0.04": dict(n=13557, mean=0.0349, ex5=0.0091)},
        "oos": {"-0.02": dict(n=35974, mean=-0.0020, ex5=-0.0110),
                "-0.03": dict(n=12915, mean=-0.0072, ex5=-0.0283),
                "-0.04": dict(n=2803, mean=0.0132, ex5=0.0132)}}}

quarterly_edge = {
    "hgb72_5_p2_bar_72h_tp10": {
        "dev_excess": [0.0035, 0.0118, 0.0122, 0.0071, 0.0067, 0.0102, -0.0376],
        "oos": [dict(start="2025-11", n=2068, cand=0.0158, base=0.0027, excess=0.0131),
                dict(start="2026-02", n=2595, cand=0.0081, base=-0.0016, excess=0.0096),
                dict(start="2026-05", n=2420, cand=-0.0022, base=0.0004, excess=-0.0025),
                dict(start="2026-08", n=2609, cand=-0.0131, base=-0.0035, excess=-0.0096),
                dict(start="2026-11", n=581, cand=-0.0272, base=-0.0071, excess=-0.0201)]}}

gate_counts = {"G1": 28, "G2": 0, "G3": 13, "G4": 26, "G5": 30, "total": 30}

out = dict(
    task="P121 US 1시간봉 신경망(MLP·HGB) 스윙 추가 발굴",
    date="2026-11-30", cost_roundtrip=0.0015, cost_bps=15,
    data=dict(db="research/.p119/bars.db (mode=ro)", market="US", interval="1h",
              rows=1448696, symbols=293, timestamps=5072, first="2024-01-02", last="2026-11-27",
              dev="2024-01-02~2025-11-19 (474일)", oos="2025-11-20~2026-11-27 (256일)",
              base_rate_hit_72h_tp10=dict(dev=0.0304, oos=0.0401)),
    protocol=dict(split_frac=0.65, blocks="개발 4 + OOS 4 (블록별 WF 재학습, 엠바고 3일)",
                  label="분류=목표도달, 회귀=설계손익, 알파=당일 횡단면 평균 차감",
                  heads_new=["hgb45", "hgb72_5", "hgb48_10", "mlp45", "reg45", "alpha45", "alpha4810"],
                  heads_p120=["mlp_clf", "mlp_reg", "mlp_alpha", "hgb_clf", "hgb_alpha"],
                  ensembles=["ens_clf", "ens_alpha", "ens45"],
                  ranking=["bar: 같은 ts 횡단면 백분위(브리프 문구)", "day: 같은 날 횡단면 백분위(P120 방식)"],
                  selection="개발 전반·후반 평균의 최솟값, 반쪽 각 100건·합계 300건 이상",
                  oos_evaluations=len(expanding) + len(rolling)),
    models_auc=ev["models"],
    expanding_picks=expanding, rolling_picks=rolling, finalists=finalists,
    alpha4810_detail=alpha_detail, dip_regime=dip, quarterly_edge=quarterly_edge,
    gate_counts=gate_counts,
    controls=[c for c in ev["controls"] if c["kind"] == "feat"],
    invariance=inv,
    verdict=dict(pass5_strict_bar=0,
                 pass5_p120_day_ranking=1,
                 candidate="alpha4810 p1 · 일별 횡단면 상위1% · 72h · TP+10%",
                 numbers_p120_day=dict(n=1424, days=252, mean=0.0071, ci_lo=0.0001, ci_hi=0.0136,
                                       mean_ex_top5=0.0042, portfolio_ret=0.62, mdd=-0.40,
                                       strict30=0.0041, quarters="4/5 양수"),
                 numbers_bar=dict(n=1322, mean=0.0041, ci_lo=-0.0016, ci_hi=0.0097, g2=False),
                 deployment="보류 — 전진(Shadow) 확인 전 배포 금지",
                 model_file="research/.p121/models/p121_us1h_alpha4810.joblib"),
)
json.dump(out, open(OUT, "w"), ensure_ascii=False, indent=1, default=float)
print("wrote", OUT, "finalists", len(finalists), "picks", len(expanding), len(rolling))
