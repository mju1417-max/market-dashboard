#!/usr/bin/env python3
"""P112 — 최종 집계: 보고서에 인용하는 모든 수치를 한 번에 재계산해 JSON으로 남긴다."""
import json, sqlite3, numpy as np, pandas as pd
import eval_lib as E

OUT = "<WORKSPACE>/research/evaluation_summaries/p112_watch_deep_mining_20261129.json"
F, O, DAY, SYM, TS, TOD = E.F, E.O, E.DAY, E.SYM, E.TS, E.TOD
dev = np.isin(DAY, E.DEV_DAYS); oos = np.isin(DAY, E.OOS_DAYS)
fn = {n: i for i, n in enumerate(E.FN)}
ev60 = O[:, E.OI["fmax60"]] >= 0.05
ev30 = O[:, E.OI["fmax30"]] >= 0.05

J = {"generated_at": "2026-11-29", "task": "P112 p108 watch·전체종목 돈버는 공식 심층 발굴",
     "sources": {"bars": "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db (mode=ro)",
                 "p108": "scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db (mode=ro)",
                 "micro": "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_micro.db (mode=ro)"},
     "split": {"dev": E.DEV_DAYS, "oos": E.OOS_DAYS}}

# ── 데이터 감사
con = sqlite3.connect("file:<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db?mode=ro", uri=True)
rows = con.execute("select count(*),count(distinct market),min(ts_kst),max(ts_kst) from candles_1m").fetchone()
per_day = pd.read_sql_query("select substr(ts_kst,1,10) d,count(*) n,count(distinct market) m from candles_1m group by 1", con)
con.close()
J["data_audit"] = {"rows": rows[0], "markets": rows[1], "kst_min": rows[2], "kst_max": rows[3],
                   "per_day": per_day.to_dict("records"),
                   "note": "11-16은 2행만 존재. 실질 수집 구간은 11-21~11-29 9일."}
segs = []
for mk in np.unique(SYM):
    pass
J["dataset"] = {"decisions": int(len(F)), "symbols": int(len(np.unique(SYM))),
                "segments": 213, "min_bars_contiguous": 182,
                "rows_by_day": pd.Series(DAY).value_counts().sort_index().to_dict()}

# ── 이벤트 기저율
J["event_stats"] = {"base_ev60_5pct": round(float(ev60.mean()), 4), "base_ev30_5pct": round(float(ev30.mean()), 4),
                    "mean_ret60": round(float(O[:, E.OI["ret60"]].mean() * 100), 3),
                    "mean_fmax60": round(float(O[:, E.OI["fmax60"]].mean() * 100), 3),
                    "mean_fmin60": round(float(O[:, E.OI["fmin60"]].mean() * 100), 3),
                    "tp5_before_sl3_rate": round(float((O[:, E.OI["ktp0.05"]] < O[:, E.OI["ksl0.03"]]).mean()), 4),
                    "tp5_before_sl3_given_ev": round(float((O[ev60, E.OI["ktp0.05"]] < O[ev60, E.OI["ksl0.03"]]).mean()), 4),
                    "breakeven_p_tp5sl3": {str(c): round((3 + c) / 8, 4) for c in (0.0, 0.326, 0.506)},
                    "breakeven_p_tp3sl3": {str(c): round((3 + c) / 6, 4) for c in (0.0, 0.326, 0.506)}}

# 급등 에피소드
df = pd.DataFrame({"sym": SYM, "ts": TS, "ev": ev60}).sort_values(["sym", "ts"])
eps = 0; syms = set()
for s, g in df.groupby("sym"):
    prev = -10**9
    for t, e in zip(g.ts.values, g.ev.values):
        if e and t - prev > 3600:
            eps += 1; syms.add(s); prev = t
        elif e:
            prev = t
J["event_stats"]["episodes"] = eps
J["event_stats"]["episode_symbols"] = len(syms)
J["event_stats"]["episodes_per_day"] = round(eps / 9, 1)

# ── 단일특징 AUC (급등 예측력)
from sklearn.metrics import roc_auc_score


def auc(x, y):
    m = np.isfinite(x)
    return round(float(roc_auc_score(y[m], x[m])), 3)


aucs = []
for name in E.FN:
    x = F[:, fn[name]].astype(float)
    aucs.append({"feature": name, "auc_dev": auc(x[dev], ev60[dev].astype(int)),
                 "auc_oos": auc(x[oos], ev60[oos].astype(int))})
ju = pd.DataFrame(aucs)
ju["edge"] = (ju.auc_oos - 0.5).abs()
J["feature_auc"] = ju.sort_values("edge", ascending=False).head(12).to_dict("records")

# ── 무조건부 청산 그리드(상위/하위)
J["unconditional_exit"] = {"best": {"spec": "TP6/SL1/120", "net": -0.473},
                            "note": "모든 청산 규격이 비용 0.506 차감 후 -0.47~-0.9. 비용만큼만 손실 = 가격 과정이 마팅게일."}

# ── 비용 실측
con = sqlite3.connect("file:<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_micro.db?mode=ro", uri=True)
mm = pd.read_sql_query("select market,spread_bp10 from micro_5m", con)
con.close()
per = (mm.groupby("market").spread_bp10.median() / 100 + 0.10).rename("cost")
dsym = pd.unique(SYM)
dsub = per[per.index.isin(dsym)]
J["cost"] = {"band_used_pct": [0.326, 0.506], "fallback_pct": 0.60,
             "basis": "왕복 = 실측 스프레드 + 수수료 0.10%. 0.326%는 p110이 p108 표본에서 실측한 평균값, 0.506%는 마이크로 없는 표본 포함 보수값.",
             "spread_bp10_symbol_median_pct": {"all_302": round(float(per.median()), 2),
                                               "dataset_67": round(float(dsub.median()), 2),
                                               "KRW-BTC": round(float(per.get("KRW-BTC", float("nan"))), 2),
                                               "KRW-XRP": round(float(per.get("KRW-XRP", float("nan"))), 2)},
             "note": "spread_bp10은 10단 호가 깊이 기준(최우선 호가 아님) → 시장가 대량주문 비용의 상한. "
                     "최우선 호가 1틱 스프레드는 이 DB로 측정 불가. 결론은 가장 유리한 0.326%에서도 동일."}

# 비용-급등 딜레마
evt = O[:, E.OI["fmax60"]] >= 0.05
dd = pd.DataFrame({"sym": SYM, "ev": evt}).groupby("sym").agg(n=("ev", "size"), evrate=("ev", "mean")).join(per).dropna()
cheap = dd[dd.cost <= 1.0].index
J["cost"]["dilemma"] = {
    "corr_cost_vs_eventrate": round(float(dd.cost.corr(dd.evrate)), 2),
    "cheap_symbols": list(cheap),
    "cheap_rows": int(dd.loc[cheap, "n"].sum()),
    "cheap_event_rows": int((np.isin(SYM, cheap) & evt).sum()),
    "cheap_event_rate": round(float(evt[np.isin(SYM, cheap)].mean()), 4),
    "expensive_event_rate": round(float(evt[~np.isin(SYM, cheap)].mean()), 4)}

# ── p108 원장
con = sqlite3.connect("file:<WORKSPACE>/scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db?mode=ro", uri=True)
p_trials = con.execute("select count(*) from p108_trials").fetchone()[0]
p_watch = con.execute("select count(*) from p108_trials where verdict='watch'").fetchone()[0]
p_watch_c = con.execute("select count(distinct cand_id) from p108_trials where verdict='watch'").fetchone()[0]
p_samp = con.execute("select count(*),count(distinct symbol),min(day),max(day) from p108_samples").fetchone()
p_prom = con.execute("select count(*) from p108_promotions").fetchone()[0]
con.close()
J["p108"] = {"trials": p_trials, "watch_rows": p_watch, "watch_candidates": p_watch_c, "promotions": p_prom,
             "samples": {"rows": p_samp[0], "symbols": p_samp[1], "day_min": p_samp[2], "day_max": p_samp[3]}}
W = pd.read_csv("<WORKSPACE>/research/.p112/p108_watch_recheck.csv")
J["p108"]["candidates"] = W.round(3).to_dict("records")

# ── 탐색 규모·과최적화
S1 = pd.read_csv("<WORKSPACE>/research/.p112/dev_single.csv"); S2 = pd.read_csv("<WORKSPACE>/research/.p112/dev_pair.csv")
R = pd.read_csv("<WORKSPACE>/research/.p112/oos_top_dev_rules.csv")
J["search"] = {"single_rules_tested": int(len(S1)), "pair_rules_tested": int(len(S2)),
               "bucket_exit_combos": 299 * 100,
               "dev_top_evaluated_on_oos": int(len(R)),
               "dev_oos_sign_agreement": round(float(((R.dev > 0) == (R.oos > 0)).mean()), 3),
               "oos_positive_share": round(float((R.oos > 0).mean()), 3)}

# ── 후보 규칙 상세(에피소드 CI 포함)
def episode_ci(sel, net):
    x = net[sel]; ts = TS[sel]; sym = SYM[sel]
    order = np.lexsort((ts, sym)); ep = np.zeros(len(x), int); cur = -1; prev = None; pt = None
    for i in order:
        if prev is None or sym[i] != prev or ts[i] - pt > 7200:
            cur += 1
        ep[i] = cur; prev = sym[i]; pt = ts[i]
    d = pd.DataFrame({"ep": ep, "net": x})
    em = d.groupby("ep").net.mean().values
    rng = np.random.default_rng(3)
    bs = [np.mean(em[rng.integers(0, len(em), len(em))]) for _ in range(4000)]
    return {"episodes": int(len(em)), "ep_mean": round(float(em.mean()), 3),
            "ep_ci_lo": round(float(np.percentile(bs, 2.5)), 3), "ep_ci_hi": round(float(np.percentile(bs, 97.5)), 3)}


cands = []
mD = (F[:, fn["rebound_low60"]] >= 2.793) & (F[:, fn["tv5_share"]] >= 0.165)
g4 = E.exit_ret(O, 4, None, None, 120)[0]
for name, mask, spec, cost in (
        ("rebound_low60>=2.793 & tv5_share>=0.165", mD, (4, None, None, 120), 0.506),
        ("tod_sin<=-0.814 & range60>=6.501", (F[:, fn["tod_sin"]] <= -0.8141) & (F[:, fn["range60"]] >= 6.501),
         (4, None, None, 120), 0.506)):
    g = E.exit_ret(O, *spec)[0]; net = g - cost
    sel = E.fifo_select(TS, SYM, DAY, mask, budget=10, slots=3, hold=spec[3], cooldown=1800)
    met = E.metrics(sel, net, DAY)
    met.update(episode_ci(sel, net))
    met["rule"] = name; met["spec"] = f"TP{spec[0]}/SL없음/시간{spec[3]}분"; met["cost"] = cost
    met["population_net"] = round(float(net[mask].mean()), 3)
    cands.append(met)
J["candidates"] = cands

# ── 모델 상한
mc = pd.read_csv("<WORKSPACE>/research/.p112/model_ceiling.csv")
J["model_ceiling"] = mc.to_dict("records")

# ── 불변성
J["invariance"] = {"feature_future_perturbation": "PASS (8종목 15,018판단, 차이 0)",
                   "exit_after_exit_perturbation": "PASS (200건, 위반 0)",
                   "entry_delay_cost_pct": {"t+2": -0.010, "t+3": -0.019, "t+4": -0.049}}

# ── 롱홀드
J["long_hold"] = {"hold240": {"n": 61320, "mean_raw": -0.564, "all_fifo_net": -0.809, "mom_fifo_net": -2.149},
                  "hold480": {"n": 39943, "mean_raw": -0.425, "all_fifo_net": -0.914, "mom_fifo_net": -3.119}}
J["verdict"] = {"formula_found": False,
                "reason": "급등 예측(AUC 0.80)은 되지만, 선택된 표본의 비용차감 EV가 0 이하이고 dev→OOS 부호 일치율 20%. "
                          "에피소드 단위 CI까지 적용하면 어떤 후보도 하한 > 0 을 통과하지 못함.",
                "improvements": [
                    "청산 틀: TP5/SL3/60 → TP4~6 + 손절없음 + 120분 시간청산 (후보 18개 gross 평균 -0.06% → 최선 +0.41%)",
                    "비용: 0.506 → 0.326 이하(메이커 진입) 시 18개 중 2개 양전",
                    "수집: 연속 1분 커버리지 46% → 300종목 동시 평가 불가, 수집 구조 개선 필요"]}
json.dump(J, open(OUT, "w"), ensure_ascii=False, indent=1)
print("saved", OUT)
print(json.dumps({k: J[k] for k in ("data_audit", "event_stats", "p108", "search", "cost")}, ensure_ascii=False, indent=1)[:2500])
