"""P107 step5: portfolio simulation of candidate rules + hour-block bootstrap CI.
Rules are chosen on the IS period only (quantile edges from IS); OOS is untouched until scoring.
"""
import os, json
import numpy as np
import pandas as pd

BASE = os.path.dirname(os.path.abspath(__file__))
SPLIT = int(pd.Timestamp('2026-11-28 08:30', tz='Asia/Seoul').timestamp())
PURGE = 3600
FEE_BP = 10.0
RNG = np.random.default_rng(20261129)


def load():
    d = pd.read_pickle(os.path.join(BASE, 'dataset.pkl'))
    d = d[~d.is_stable].copy()
    d['spread_bp_f'] = d.spread_bp.fillna(d.spread_bp.median())
    d['cost_taker'] = (d.spread_bp_f + FEE_BP) / 1e4
    d['cost_maker'] = FEE_BP / 1e4
    d['hour'] = (d.ts // 3600)
    d['seg'] = np.where(d.ts < SPLIT - PURGE, 'IS', np.where(d.ts >= SPLIT, 'OOS', 'purge'))
    return d


def simulate(df, cond, score, H, tp, sl, K=1, cooldown=None, cost='cost_taker', fresh=300):
    """Chronological book: at most K new entries per bucket, one open position per market."""
    cooldown = cooldown or H
    m = df[(df.stale_s <= fresh) & df[f'rule_{H}_{tp}_{sl}'].notna() & (df[f'nbar_{H}'] >= max(6, H // 300))]
    s = m[cond(m)].copy()
    col = f'rule_{H}_{tp}_{sl}'
    trades = []
    last_entry = {}
    for ts, g in s.groupby('ts', sort=True):
        g = g[g.ts - g.market.map(last_entry).fillna(-10 ** 9) >= cooldown]
        if len(g) == 0:
            continue
        g = g.assign(sc=score(g)).sort_values('sc', ascending=False).head(K)
        for _, r in g.iterrows():
            trades.append(dict(ts=int(ts), hour=int(ts // 3600), market=r.market, seg=r.seg,
                               raw=float(r[col]), cost=float(r[cost]),
                               net=float(r[col] - r[cost]), fmax=float(r[f'fmax_{H}'] - r[cost]),
                               spread=float(r.spread_bp_f), px=float(r.px)))
            last_entry[r.market] = ts
    return pd.DataFrame(trades)


def boot_ci(x, hours, n=2000):
    if len(x) < 5:
        return (np.nan, np.nan)
    uh = np.unique(hours)
    idx = {h: np.where(hours == h)[0] for h in uh}
    means = []
    for _ in range(n):
        pick = RNG.choice(uh, size=len(uh), replace=True)
        vals = np.concatenate([x[idx[h]] for h in pick])
        means.append(vals.mean())
    return float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))


def summarize(tr):
    if len(tr) == 0:
        return dict(n=0)
    lo, hi = boot_ci(tr.net.values, tr.hour.values)
    return dict(n=int(len(tr)), markets=int(tr.market.nunique()), hours=int(tr.hour.nunique()),
                mean_net=float(tr.net.mean()), med_net=float(tr.net.median()),
                win=float((tr.net > 0).mean()), sum_net=float(tr.net.sum()),
                ci_lo=lo, ci_hi=hi, mean_raw=float(tr.raw.mean()), mean_cost_bp=float(tr.cost.mean() * 1e4),
                mean_fmax=float(tr.fmax.mean()))


def rules_factory(isd):
    q = lambda f, x: float(isd[f].quantile(x))
    E = {f: {p: q(f, p) for p in (0.3, 0.5, 0.7, 0.8, 0.9)} for f in
         ['vol_30m', 'log_n_trades', 'nbar_30m', 'log_turn_30m', 'dist_hi24', 'spread_bp',
          'log_bid_depth', 'cs_log_bid_depth', 'cs_log_bar5', 'buy_ratio', 'cs_buy_ratio',
          'ret_15m', 'pos_24h', 'log_px', 'z_buy_ratio']}
    rules = {
        'A_activity_tight': (
            lambda d: (d.nbar_30m >= E['nbar_30m'][0.8]) & (d.spread_bp_f <= E['spread_bp'][0.7]),
            lambda g: -g.spread_bp_f + 1e-6 * g.nbar_30m),
        'B_activity_vol': (
            lambda d: (d.vol_30m >= E['vol_30m'][0.8]) & (d.log_n_trades >= E['log_n_trades'][0.8]),
            lambda g: g.vol_30m.rank() + g.log_n_trades.rank()),
        'C_dip_active': (
            lambda d: (d.dist_hi24 <= E['dist_hi24'][0.3]) & (d.vol_30m >= E['vol_30m'][0.7]),
            lambda g: -g.dist_hi24.rank() + g.vol_30m.rank()),
        'D_bidwall': (
            lambda d: (d.cs_log_bar5 >= E['cs_log_bar5'][0.8]) & (d.cs_log_bid_depth >= 0.7),
            lambda g: g.cs_log_bar5),
        'E_buyflow': (
            lambda d: (d.cs_buy_ratio >= E['cs_buy_ratio'][0.8]) & (d.z_buy_ratio >= E['z_buy_ratio'][0.5]),
            lambda g: g.z_buy_ratio),
        'F_tight_vol': (
            lambda d: (d.spread_bp_f <= 20) & (d.vol_30m >= E['vol_30m'][0.7]),
            lambda g: g.vol_30m.rank() - 0.01 * g.spread_bp_f),
        'G_composite': (
            lambda d: (d.nbar_30m >= E['nbar_30m'][0.5]) & (d.spread_bp_f <= E['spread_bp'][0.8]),
            lambda g: (g.vol_30m.rank() + g.log_n_trades.rank() + g.nbar_30m.rank()
                       - 2 * g.dist_hi24.rank() + g.log_bid_depth.rank() - g.spread_bp_f.rank())),
    }
    return rules, E


def main():
    d = load()
    isd = d[d.seg == 'IS']
    rules, E = rules_factory(isd)
    out = []
    for name, (cond, score) in rules.items():
        for H, tp, sl in [(1800, 3, 1), (3600, 5, 2)]:
            for K in [1, 3]:
                tr = simulate(d, cond, score, H, tp, sl, K=K)
                s_is = summarize(tr[tr.seg == 'IS'])
                s_oos = summarize(tr[tr.seg == 'OOS'])
                s_all = summarize(tr)
                rec = dict(rule=name, H=H, tp=tp, sl=sl, K=K,
                           is_n=s_is.get('n'), is_net=s_is.get('mean_net'), is_ci=(s_is.get('ci_lo'), s_is.get('ci_hi')),
                           oos_n=s_oos.get('n'), oos_net=s_oos.get('mean_net'), oos_ci=(s_oos.get('ci_lo'), s_oos.get('ci_hi')),
                           oos_win=s_oos.get('win'), oos_fmax=s_oos.get('mean_fmax'), oos_cost=s_oos.get('mean_cost_bp'),
                           all_net=s_all.get('mean_net'))
                out.append(rec)
                print(f"{name:18s} H={H} tp={tp} sl={sl} K={K} | IS n={s_is.get('n',0):4d} net={s_is.get('mean_net',np.nan):+.4f} [{s_is.get('ci_lo',np.nan):+.4f},{s_is.get('ci_hi',np.nan):+.4f}]"
                      f" | OOS n={s_oos.get('n',0):4d} net={s_oos.get('mean_net',np.nan):+.4f} [{s_oos.get('ci_lo',np.nan):+.4f},{s_oos.get('ci_hi',np.nan):+.4f}] win={s_oos.get('win',np.nan)}")
    df = pd.DataFrame(out)
    df.to_pickle(os.path.join(BASE, 'rule_results.pkl'))
    json.dump(E, open(os.path.join(BASE, 'is_edges.json'), 'w'), indent=1)


if __name__ == '__main__':
    main()
