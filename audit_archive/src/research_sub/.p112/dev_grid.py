#!/usr/bin/env python3
"""P112 2단계 — DEV 전용 격자 탐색(단일·2조건 × 청산 14종). OOS는 건드리지 않는다.
산출: dev_grid.csv (dev 순위), 이후 상위 후보만 OOS 1회 평가."""
import itertools, json, numpy as np, pandas as pd
import eval_lib as E, rule_eval as R

F, DAY = E.F, E.DAY
dev = np.isin(DAY, E.DEV_DAYS)
fn = {n: i for i, n in enumerate(E.FN)}

# 조건 후보: (표현, 마스크)
FEATS = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "vol_ratio", "z_vol", "tv5_share",
         "dist_high60", "range_pos", "cs_rank60", "rel_ret60", "sd1m60", "log_tv60",
         "breadth15", "btc_ret60", "range60", "rebound_low60", "ret_from_open", "accel",
         "up_frac", "prior15", "tod_sin", "tod_cos", "consec_up"]
conds = []
for f in FEATS:
    x = F[:, fn[f]].astype(np.float64)
    q = np.nanquantile(x[dev], [0.1, 0.25, 0.5, 0.75, 0.9])
    for i, qq in enumerate(q):
        pct = [10, 25, 50, 75, 90][i]
        conds.append((f"{f}>={qq:.4g}", x >= qq, f, "hi", pct))
        conds.append((f"{f}<={qq:.4g}", x <= qq, f, "lo", pct))
# 유동성 바닥
conds.append(("log_tv60>=9.0", F[:, fn["log_tv60"]] >= 9.0, "log_tv60", "hi", 0))

SPECS = {"H30": (None, None, None, 30), "H60": (None, None, None, 60), "H120": (None, None, None, 120),
         "TP2SL3_60": (2, 3, None, 60), "TP3SL3_60": (3, 3, None, 60), "TP5SL3_60": (5, 3, None, 60),
         "TP2TR3_120": (2, None, 3, 120), "TP3TR3_120": (3, None, 3, 120), "TP5TR3_120": (5, None, 3, 120),
         "TP2TR3_60": (2, None, 3, 60), "TP3TR3_60": (3, None, 3, 60), "TP5TR3_60": (5, None, 3, 60),
         "TP3H120": (3, None, None, 120), "TP5H120": (5, None, None, 120)}


def eval_mask(mask, spec, cost):
    g, hb, cd = E.exit_ret(E.O, *spec)
    net = g - cost
    sel = E.fifo_select(E.TS, E.SYM, E.DAY, mask, budget=10, slots=3, hold=spec[3], cooldown=1800)
    if len(sel) < 10:
        return None
    d = np.isin(DAY[sel], E.DEV_DAYS)
    if d.sum() < 15:
        return None
    m = E.metrics(sel[d], net, DAY)
    return m, net, sel


rows = []
for name, m, f, d, pct in conds:
    for sname, spec in SPECS.items():
        r = eval_mask(m, spec, 0.506)
        if not r:
            continue
        met = r[0]
        rows.append(dict(cond=name, feature=f, dirn=d, pct=pct, spec=sname, n=met["n"],
                         mean=met["mean_net"], med=met["median_net"], win=met["win"],
                         ci_lo=met["ci_lo"], ci_hi=met["ci_hi"], posdays=met["n_pos_days"],
                         ndays=met["n_days"], top3x=met.get("top3_excl_mean")))
G = pd.DataFrame(rows)
G.to_csv("<WORKSPACE>/research/.p112/dev_grid.csv", index=False)
print("rows", len(G), "conds", len(conds), "specs", len(SPECS))
pd.set_option("display.width", 250); pd.set_option("display.max_rows", 100)
print(G[(G.n >= 25)].sort_values("mean", ascending=False).head(30).to_string(index=False))
