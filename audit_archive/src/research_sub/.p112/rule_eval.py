#!/usr/bin/env python3
"""P112 규칙 평가기 — 마스크 → FIFO(일예산·슬롯·쿨다운) → 청산/비용 → 일블록 CI + 내성."""
import numpy as np, pandas as pd
import eval_lib as E


def run_rule(mask, spec, cost=0.506, slots=3, budget=10, cooldown=1800, hold=None):
    tp, sl, tr, hd = spec
    hold = hold or hd
    g, hb, cd = E.exit_ret(E.O, tp, sl, tr, hd)
    net = g - cost
    sel = E.fifo_select(E.TS, E.SYM, E.DAY, mask, budget=budget, slots=slots, hold=hold, cooldown=cooldown)
    dev = np.isin(E.DAY[sel], E.DEV_DAYS)
    oos = np.isin(E.DAY[sel], E.OOS_DAYS)
    out = {"n_sel": int(len(sel)), "n_dev": int(dev.sum()), "n_oos": int(oos.sum())}
    for tag, s in (("all", np.ones(len(sel), bool)), ("dev", dev), ("oos", oos)):
        m = E.metrics(sel[s], net, E.DAY)
        out[tag] = m
    return out, sel, net


def show(name, out):
    a, d, o = out["all"], out["dev"], out["oos"]
    print(f"{name}: sel={out['n_sel']} (dev {out['n_dev']}, oos {out['n_oos']})")
    for tag, m in (("ALL", a), ("DEV", d), ("OOS", o)):
        if m.get("n", 0):
            print(f"  {tag}: n={m['n']} mean={m['mean_net']:+.3f} med={m['median_net']:+.3f} win={m['win']:.3f} "
                  f"CI=[{m['ci_lo']},{m['ci_hi']}] posdays={m['n_pos_days']}/{m['n_days']} "
                  f"top3x={m.get('top3_excl_mean')} bestdayx={m.get('best_day_excl_mean')}")
            print(f"       days={m['days']}")
