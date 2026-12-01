#!/usr/bin/env python3
"""P118 7단계 — 최종 후보 손실분포·슬롯 포트폴리오 시뮬레이션."""
import json
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p118")
import lib118 as L
import mine as M

F = M.F
CANDS = {
    "KR:KR_DROPGAP_M": ("KR", [("r5", "<=", -0.075), ("rs5", ">=", -0.03), ("gap1", ">=", 0.01)]),
    "KR:KR_DROPGAP_S": ("KR", [("r5", "<=", -0.05), ("rs5", ">=", -0.05), ("gap1", ">=", 0.005)]),
    "KR:KR_BREAK60": ("KR", [("hh60", ">=", -0.005), ("vratio5", ">=", 1.2), ("c_ma20", ">", 0.0)]),
    "US:US_DROPGAP": ("US", [("r5", "<=", -0.05), ("rs5", ">=", -0.05), ("gap1", ">=", 0.02)]),
    "UP:UP_BREAK60": ("UP", [("hh60", ">=", -0.03), ("vratio5", ">=", 1.6), ("c_ma20", ">", 0.0), ("idx_ma60", ">", 0.0)]),
    "UP:UP_BREAK60_strict": ("UP", [("hh60", ">=", -0.03), ("vratio5", ">=", 2.0), ("c_ma20", ">", 0.0), ("idx_ma60", ">", 0.0)]),
}


def mask_of(Fm, conds):
    m = np.ones(len(Fm), bool)
    for f, op, th in conds:
        col = Fm[:, F[f]]
        m &= np.isfinite(col) & ((col <= th) if op == "<=" else (col >= th))
    return m


def run(mk, conds, H=10, TP=0.05, slots=5):
    z = np.load(L.BASE + f"feat_{mk}.npz")
    Fm, E, HI, LO, CL, OP = z["F"], z["E"], z["HI"], z["LO"], z["CL"], z["OP"]
    day, sym = z["day"], z["sym"]
    val = Fm[:, F["liq20"]]
    dv, d1, d2, ov, split, mid = M.split_masks(day)
    gross, eks, valid, hit = L.outcomes(E, HI, LO, CL, OP, H, TP, None)
    net = gross - L.COST[mk]
    m = mask_of(Fm, conds) & valid & np.isfinite(gross)
    th = M.thin(m & ov, eks, sym, day)
    x = net[th]
    q = np.percentile(x, [1, 5, 25, 50, 75, 95, 99]).round(4)
    wins, losses = x[x > 0], x[x < 0]
    lossdist = dict(worst=float(x.min()), p1=float(q[0]), p5=float(q[1]), median=float(np.median(x)),
                    p95=float(q[5]), best=float(x.max()), avg_win=float(wins.mean()) if len(wins) else None,
                    avg_loss=float(losses.mean()) if len(losses) else None,
                    n_loss_gt5=float((x <= -0.05).mean()), n_loss_gt10=float((x <= -0.10).mean()))
    # 슬롯 포트폴리오: 진입일마다 거래대금 상위 slots개, 동시 보유 slots
    idx = np.flatnonzero(th)
    days = np.unique(day[ov])
    di = {int(d): i for i, d in enumerate(days)}
    equity = np.ones(len(days))
    open_pos = []  # (exit_row, ret)
    by_day = {}
    for i in idx:
        by_day.setdefault(int(day[i]), []).append(i)
    for t, d in enumerate(days):
        realized = sum(r for (exd, r) in open_pos if exd == d)
        open_pos = [p for p in open_pos if p[0] > d]
        free = slots - len(open_pos)
        if free > 0 and int(d) in by_day:
            cands = sorted(by_day[int(d)], key=lambda i: -val[i])[:free]
            for i in cands:
                k = int(eks[i]) if np.isfinite(eks[i]) else 1
                j = i + max(k, 1)
                exd = int(day[j]) if j < len(day) and sym[j] == sym[i] else int(day[i])
                open_pos.append((exd, net[i]))
        equity[t] = (equity[t - 1] if t else 1.0) * (1 + realized / slots)
    peak = np.maximum.accumulate(equity)
    mdd = float((equity / peak - 1).min())
    days_n = len(days)
    cagr = float(equity[-1] ** (252 / days_n) - 1) if days_n > 0 else np.nan
    return dict(n=int(len(x)), mean=float(x.mean()), win=float((x > 0).mean()),
                loss_dist=lossdist, total_ret=float(equity[-1] - 1), mdd=mdd, cagr=cagr,
                slots=slots, days=days_n, trades_per_day=float(len(x) / days_n))


def sl_variant(mk, conds, H=10, TP=0.05, SL=0.08):
    z = np.load(L.BASE + f"feat_{mk}.npz")
    Fm, E, HI, LO, CL, OP = z["F"], z["E"], z["HI"], z["LO"], z["CL"], z["OP"]
    day, sym = z["day"], z["sym"]
    dv, d1, d2, ov, split, mid = M.split_masks(day)
    gross, eks, valid, hit = L.outcomes(E, HI, LO, CL, OP, H, TP, SL)
    net = gross - L.COST[mk]
    m = mask_of(Fm, conds) & valid & np.isfinite(gross)
    th = M.thin(m & ov, eks, sym, day)
    x = net[th]
    return dict(n=int(len(x)), mean=float(x.mean()), win=float((x > 0).mean()),
                worst=float(x.min()), p5=float(np.percentile(x, 5)),
                ci=L.boot_ci(x, day[th]))


if __name__ == "__main__":
    out = {}
    for key, (mk, conds) in CANDS.items():
        for sl in (0.08, 0.10):
            r = sl_variant(mk, conds, SL=sl)
            out[f"{key}_SL{int(sl*100)}"] = r
            print(f"SL {key} sl{sl}: n={r['n']} mean={r['mean']:+.4f} win={r['win']:.3f} worst={r['worst']:.3f} p5={r['p5']:.3f} ci=({r['ci'][1]:+.4f},{r['ci'][2]:+.4f})", flush=True)
    for key, (mk, conds) in CANDS.items():
        for H in (5, 10):
            r = run(mk, conds, H=H)
            out[f"{key}_H{H}"] = r
            print(f"{key} H{H}: n={r['n']} mean={r['mean']:+.4f} win={r['win']:.3f} total={r['total_ret']:+.2f} "
                  f"mdd={r['mdd']:.3f} cagr={r['cagr']:+.2f} t/d={r['trades_per_day']:.2f}", flush=True)
            print("   loss", {k: round(v, 4) if isinstance(v, float) else v for k, v in r["loss_dist"].items()}, flush=True)
    json.dump(out, open(L.BASE + "portfolio.json", "w"), ensure_ascii=False, indent=1, default=float)
