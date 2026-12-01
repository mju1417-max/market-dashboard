#!/usr/bin/env python3
"""P112 5단계 — DEV 전용 2조건 격자 → 상위 후보 OOS 1회 평가(다중비교 기록)."""
import numpy as np, pandas as pd
import eval_lib as E

F, O, DAY, TS, SYM = E.F, E.O, E.DAY, E.TS, E.SYM
dev = np.isin(DAY, E.DEV_DAYS); oos = np.isin(DAY, E.OOS_DAYS)
fn = {n: i for i, n in enumerate(E.FN)}
FEATS = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "vol_ratio", "z_vol", "tv5_share",
         "dist_high60", "range_pos", "cs_rank60", "rel_ret60", "sd1m60", "log_tv60",
         "breadth15", "btc_ret60", "range60", "rebound_low60", "ret_from_open", "up_frac",
         "prior15", "consec_up", "tod_sin"]
EX = {"TP4N_120": (4, None, None, 120), "TP4N_60": (4, None, None, 60), "TP5SL3_60": (5, 3, None, 60),
      "TP3SL1.5_60": (3, 1.5, None, 60), "H60": (None, None, None, 60), "TP2N_120": (2, None, None, 120)}
GR = {k: E.exit_ret(O, *v)[0] for k, v in EX.items()}

# 1조건 후보
atoms = {}
for f in FEATS:
    x = F[:, fn[f]].astype(np.float64)
    q = np.nanquantile(x[dev], [0.1, 0.25, 0.75, 0.9])
    atoms[f"{f}>={q[3]:.4g}"] = x >= q[3]
    atoms[f"{f}<={q[0]:.4g}"] = x <= q[0]
    atoms[f"{f}>={q[2]:.4g}"] = x >= q[2]
    atoms[f"{f}<={q[1]:.4g}"] = x <= q[1]


def run(mask, sn, cost=0.506):
    spec = EX[sn]
    g = GR[sn]
    net = g - cost
    sel = E.fifo_select(TS, SYM, DAY, mask, budget=10, slots=3, hold=spec[3], cooldown=1800)
    if len(sel) < 10:
        return None
    d = np.isin(DAY[sel], E.DEV_DAYS)
    if d.sum() < 25:
        return None
    m = E.metrics(sel[d], net, DAY)
    return m, sel, net


rows = []
for an, am in atoms.items():
    for sn in EX:
        r = run(am, sn)
        if r:
            m = r[0]
            rows.append(dict(rule=an, spec=sn, n=m["n"], mean=m["mean_net"], win=m["win"],
                             ci_lo=m["ci_lo"], posdays=m["n_pos_days"], top3x=m.get("top3_excl_mean")))
S = pd.DataFrame(rows).sort_values("mean", ascending=False)
S.to_csv("<WORKSPACE>/research/.p112/dev_single.csv", index=False)
print("단일조건 시험 수", len(S))
top_atoms = list(dict.fromkeys(S.head(40).rule))[:18]
print("상위 원자 조건", len(top_atoms))

# 2조건(상위 원자끼리, 같은 특징 제외)
rows2 = []
for i in range(len(top_atoms)):
    for j in range(i + 1, len(top_atoms)):
        a, b = top_atoms[i], top_atoms[j]
        fa = a.split(">=")[0].split("<=")[0]; fb = b.split(">=")[0].split("<=")[0]
        if fa == fb:
            continue
        m2 = atoms[a] & atoms[b]
        if m2.sum() < 200:
            continue
        for sn in EX:
            r = run(m2, sn)
            if r:
                m = r[0]
                rows2.append(dict(rule=f"{a} & {b}", spec=sn, n=m["n"], mean=m["mean_net"],
                                  win=m["win"], ci_lo=m["ci_lo"], posdays=m["n_pos_days"],
                                  top3x=m.get("top3_excl_mean")))
S2 = pd.DataFrame(rows2).sort_values("mean", ascending=False)
S2.to_csv("<WORKSPACE>/research/.p112/dev_pair.csv", index=False)
print("2조건 시험 수", len(S2))
pd.set_option("display.width", 250); pd.set_option("display.max_rows", 40)
print(S2.head(20).to_string(index=False))
