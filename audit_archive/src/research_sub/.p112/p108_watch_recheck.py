#!/usr/bin/env python3
"""P112 — p108 watch 18개 후보를 9일 전체 표본에서 재평가(청산 규격 비교 포함)."""
import json, numpy as np, pandas as pd
import eval_lib as E

F, O, DAY, TS, SYM = E.F, E.O, E.DAY, E.TS, E.SYM
fn = {n: i for i, n in enumerate(E.FN)}
C = {
 "74bbecbed5b9bdd7": [("dist_high60", "<=", -3.6072), ("ret15", ">=", 1.1964)],
 "5a122b1408ea0a33": [("dist_high60", "<=", -3.6072), ("ret60", ">=", 0.9804)],
 "415b15bf8d34c102": [("ret60", ">=", 3.1746), ("prior15", ">=", 1.2121)],
 "ca691a1d8d227cac": [("ret60", ">=", 3.1746), ("ret5", ">=", 0.6873)],
 "eeff079baf81e62a": [("ret60", ">=", 3.1746), ("ret1_sum5", ">=", 0.6849)],
 "8ccd0ffb3059f205": [("ret_from_open", ">=", 5.4181), ("ret60", ">=", 6.5240)],
 "7853ae5a3a4cbab0": [("dist_high60", "<=", -2.2381), ("ret30", ">=", 4.0752)],
 "9c8d0f0b21d24cfb": [("dist_high60", "<=", -2.2381), ("ret60", ">=", 3.1746)],
 "be0c3fc3f7918202": [("dist_high60", "<=", -2.2416), ("ret60", ">=", 1.0204), ("ret15", ">=", 1.2121)],
 "85cf60c56503ed51": [("dist_high60", "<=", -1.2048), ("ret60", ">=", 1.0204), ("ret15", ">=", 1.2121)],
 "3d2eeb9258182f5b": [("ret60", ">=", 6.6202), ("tv5_share", ">=", 0.029664)],
 "9e16c93c716584d3": [("ret60", ">=", 6.6202), ("ret1", ">=", 8.3333)],
 "a6a674de6426cd53": [("ret60", ">=", 3.2313), ("tv5_share", ">=", 0.029664)],
 "83b3a5d4443f3c1b": [("ret60", ">=", 3.2313), ("ret15", ">=", 0.3057)],
 "988887d42f1dd9cd": [("dist_high60", "<=", -2.2416), ("ret60", ">=", 1.0204), ("ret5", ">=", 0.7022)],
 "eca3fd1b7ff99274": [("ret60", ">=", 3.2313), ("ret5", ">=", 0.7022)],
 "eb01c96596f062a3": [("ret60", ">=", 3.2313), ("ret1_sum5", ">=", 0.6997)],
 "e00a8f3a7f69b376": [("ret60", ">=", 3.2313), ("prior15", ">=", 1.2318)],
}
NAME = {"74bbecbed5b9bdd7": "저고점-3.6%&15분+1.2%", "5a122b1408ea0a33": "저고점-3.6%&60분+1%",
        "415b15bf8d34c102": "60분+3.2%&직전15분+1.2%", "ca691a1d8d227cac": "60분+3.2%&5분+0.69%",
        "eeff079baf81e62a": "60분+3.2%&1분합5+0.68%", "8ccd0ffb3059f205": "당일+5.4%&60분+6.5%",
        "7853ae5a3a4cbab0": "저고점-2.2%&30분+4.1%", "9c8d0f0b21d24cfb": "저고점-2.2%&60분+3.2%",
        "be0c3fc3f7918202": "저고점-2.2%&60분+1%&15분+1.2%", "85cf60c56503ed51": "저고점-1.2%&60분+1%&15분+1.2%",
        "3d2eeb9258182f5b": "60분+6.6%&TV점유3%", "9e16c93c716584d3": "60분+6.6%&1분+8.3%",
        "a6a674de6426cd53": "60분+3.2%&TV점유3%", "83b3a5d4443f3c1b": "60분+3.2%&15분+0.3%",
        "988887d42f1dd9cd": "저고점-2.2%&60분+1%&5분+0.7%", "eca3fd1b7ff99274": "60분+3.2%&5분+0.7%",
        "eb01c96596f062a3": "60분+3.2%&1분합5+0.7%", "e00a8f3a7f69b376": "60분+3.2%&직전15분+1.2%"}


def mask_of(conds):
    m = np.ones(len(F), bool)
    for f, op, thr in conds:
        x = F[:, fn[f]].astype(np.float64)
        m &= (x >= thr) if op == ">=" else (x <= thr)
    return m


def pop_metrics(m, spec, cost=0.506):
    g, _, cd = E.exit_ret(O, *spec)
    net = g - cost
    o = dict(n=int(m.sum()), mean=round(float(net[m].mean()), 3), win=round(float((net[m] > 0).mean()), 3),
             ev60=round(float((O[m, E.OI["fmax60"]] >= 0.05).mean()), 3),
             tp=round(float((cd[m] == "tp").mean()), 3), sl=round(float((cd[m] == "sl").mean()), 3))
    return o


rows = []
for cid, conds in C.items():
    m = mask_of(conds)
    r = {"cand": cid, "name": NAME[cid], "n_sig": int(m.sum())}
    for sn, spec in (("TP5SL3_60", (5, 3, None, 60)), ("H60", (None, None, None, 60)),
                     ("TP4N_120", (4, None, None, 120)), ("TP2N_60", (2, None, None, 60))):
        p = pop_metrics(m, spec)
        r[f"{sn}_mean"] = p["mean"]; r[f"{sn}_win"] = p["win"]
        if sn == "TP5SL3_60":
            r["ev60"] = p["ev60"]; r["tp_rate"] = p["tp"]; r["sl_rate"] = p["sl"]
    # 3일 OOS(p108 창과 동일 11-27~29)
    last3 = np.isin(DAY, ["2026-11-27", "2026-11-28", "2026-11-29"])
    g, _, _ = E.exit_ret(O, 5, 3, None, 60)
    r["tp5sl3_last3"] = round(float((g - 0.506)[m & last3].mean()), 3) if (m & last3).any() else None
    g4, _, _ = E.exit_ret(O, 4, None, None, 120)
    r["tp4n120_last3"] = round(float((g4 - 0.506)[m & last3].mean()), 3) if (m & last3).any() else None
    rows.append(r)
D = pd.DataFrame(rows)
pd.set_option("display.width", 250); pd.set_option("display.max_rows", 40)
print(D.to_string(index=False))
D.to_csv("<WORKSPACE>/research/.p112/p108_watch_recheck.csv", index=False)
print("\n요약: TP5SL3_60 평균 %.3f / H60 평균 %.3f / 양수 후보 %d/%d" %
      (D.TP5SL3_60_mean.mean(), D.H60_mean.mean(), (D.TP4N_120_mean > 0).sum(), len(D)))
