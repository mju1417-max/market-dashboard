"""P107 step5-final: rule book -> trade table -> exit variants, market-relative alpha, bootstrap CI."""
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
    d['hour'] = d.ts // 3600
    d['seg'] = np.where(d.ts < SPLIT - PURGE, 'IS', np.where(d.ts >= SPLIT, 'OOS', 'purge'))
    for H in [900, 1800, 3600, 7200]:
        d[f'mkt_fend_{H}'] = d.groupby('ts')[f'fend_{H}'].transform('median')
        d[f'mkt_fmax_{H}'] = d.groupby('ts')[f'fmax_{H}'].transform('median')
    return d


def select_trades(d, cond, score, H, tp, sl, K, cooldown=None, fresh=300, extra=None):
    cooldown = cooldown or H
    m = d[(d.stale_s <= fresh) & d[f'rule_{H}_{tp}_{sl}'].notna() & (d[f'nbar_{H}'] >= max(6, H // 300))]
    s = m[cond(m)]
    if extra is not None:
        s = s[extra(s)]
    picked = []
    last = {}
    for ts, g in s.groupby('ts', sort=True):
        g = g[g.ts - g.market.map(last).fillna(-10 ** 9) >= cooldown]
        if len(g) == 0:
            continue
        g = g.assign(sc=score(g)).sort_values('sc', ascending=False).head(K)
        for mk in g.market.values:
            last[mk] = ts
            picked.append((int(ts), mk))
    return pd.DataFrame(picked, columns=['ts', 'market'])


def exits(tr, H, tp_sl_pairs, tp_only):
    """add exit-variant return columns"""
    out = tr.copy()
    for (tp, sl) in tp_sl_pairs:
        out[f'x_sl_{tp}_{sl}'] = out[f'rule_{H}_{tp}_{sl}']
        tt = out[f'ttp_{H}_{tp}_{sl}']
        out[f'x_tponly_{tp}'] = np.where(tt.notna(), tp / 100.0, out[f'fend_{H}'])
    out['x_hold'] = out[f'fend_{H}']
    return out


def boot_ci(x, hours, n=2000):
    ok = np.isfinite(x)
    x, hours = x[ok], hours[ok]
    if len(x) < 5:
        return (np.nan, np.nan), (np.nan, np.nan)
    uh = np.unique(hours)
    idx = {h: np.where(hours == h)[0] for h in uh}
    means, ppos = [], []
    for _ in range(n):
        pick = RNG.choice(uh, size=len(uh), replace=True)
        v = np.concatenate([x[idx[h]] for h in pick])
        means.append(v.mean()); ppos.append((v > 0).mean())
    return (float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))), \
           (float(np.percentile(ppos, 2.5)), float(np.percentile(ppos, 97.5)))


def summarize(tr, col, rel=False):
    if len(tr) == 0:
        return {}
    x = tr[col].values
    ci, _ = boot_ci(x, tr.hour.values)
    return dict(n=int(len(tr)), n_market=int(tr.market.nunique()), n_hour=int(tr.hour.nunique()),
                mean=float(np.nanmean(x)), med=float(np.nanmedian(x)),
                win=float(np.nanmean(x > 0)), ci_lo=ci[0], ci_hi=ci[1],
                sum=float(np.nansum(x)))


def factory(isd):
    q = lambda f, p: float(isd[f].quantile(p))
    E = {f: {p: q(f, p) for p in (0.3, 0.5, 0.7, 0.8, 0.9)} for f in
         ['vol_30m', 'log_n_trades', 'nbar_30m', 'log_turn_30m', 'dist_hi24', 'spread_bp',
          'cs_log_bid_depth', 'cs_log_bar5', 'cs_buy_ratio', 'pos_24h', 'z_buy_ratio']}
    rules = {
        'A_activity_tight': ((lambda d: (d.nbar_30m >= E['nbar_30m'][0.8]) & (d.spread_bp_f <= E['spread_bp'][0.7])),
                             (lambda g: -g.spread_bp_f + 1e-6 * g.nbar_30m.fillna(0))),
        'B_activity_vol': ((lambda d: (d.vol_30m >= E['vol_30m'][0.8]) & (d.log_n_trades >= E['log_n_trades'][0.8])),
                           (lambda g: g.vol_30m.rank() + g.log_n_trades.rank())),
        'C_dip_active': ((lambda d: (d.dist_hi24 <= E['dist_hi24'][0.3]) & (d.vol_30m >= E['vol_30m'][0.7])),
                         (lambda g: -g.dist_hi24.rank() + g.vol_30m.rank())),
        'D_bidwall': ((lambda d: (d.cs_log_bar5 >= E['cs_log_bar5'][0.8])),
                      (lambda g: g.cs_log_bar5)),
        'E_buyflow': ((lambda d: (d.cs_buy_ratio >= E['cs_buy_ratio'][0.8]) & (d.z_buy_ratio >= 0.5)),
                      (lambda g: g.z_buy_ratio)),
        'F_tight_vol': ((lambda d: (d.spread_bp_f <= 20) & (d.vol_30m >= E['vol_30m'][0.7])),
                        (lambda g: g.vol_30m.rank() - 0.01 * g.spread_bp_f)),
        'G_composite': ((lambda d: (d.nbar_30m >= E['nbar_30m'][0.5]) & (d.spread_bp_f <= E['spread_bp'][0.8])),
                        (lambda g: (g.vol_30m.rank() + g.log_n_trades.rank() + g.nbar_30m.rank()
                                    - 2 * g.dist_hi24.rank() + g.log_bid_depth.rank()))),
    }
    return rules, E


def main():
    d = load()
    isd = d[d.seg == 'IS']
    rules, E = factory(isd)
    idx = d.set_index(['ts', 'market'])
    rows = []
    detail = {}
    for name, (cond, score) in rules.items():
        for H, pairs in [(1800, [(3, 1)]), (3600, [(3, 1), (5, 2)]), (7200, [(5, 2)])]:
            tp, sl = pairs[-1]
            for K in [1, 3]:
                pk = select_trades(d, cond, score, H, tp, sl, K)
                if len(pk) == 0:
                    continue
                tr = idx.loc[list(map(tuple, pk.values))].reset_index()
                tr['hour'] = tr.ts // 3600
                tr['seg'] = np.where(tr.ts < SPLIT - PURGE, 'IS', np.where(tr.ts >= SPLIT, 'OOS', 'purge'))
                tr = exits(tr, H, pairs, None)
                tr['cost_taker'] = (tr.spread_bp_f + FEE_BP) / 1e4
                tr['cost_maker'] = FEE_BP / 1e4
                for (tp_, sl_) in pairs:
                    tr[f'net_taker_{tp_}'] = tr[f'x_sl_{tp_}_{sl_}'] - tr.cost_taker
                    tr[f'net_maker_{tp_}'] = tr[f'x_sl_{tp_}_{sl_}'] - tr.cost_maker
                    tr[f'exc_taker_{tp_}'] = tr[f'x_sl_{tp_}_{sl_}'] - tr[f'mkt_fend_{H}'] - tr.cost_taker
                for tp_ in [p[0] for p in pairs]:
                    tr[f'net_tponly_{tp_}'] = tr[f'x_tponly_{tp_}'] - tr.cost_taker
                    tr[f'exc_tponly_{tp_}'] = tr[f'x_tponly_{tp_}'] - tr[f'mkt_fend_{H}'] - tr.cost_taker
                tr['exc_hold'] = tr['x_hold'] - tr[f'mkt_fend_{H}'] - tr.cost_taker
                tr['net_hold'] = tr['x_hold'] - tr.cost_taker
                for seg in ['IS', 'OOS', 'ALL']:
                    t = tr if seg == 'ALL' else tr[tr.seg == seg]
                    if len(t) == 0:
                        continue
                    rec = dict(rule=name, H=H, K=K, seg=seg, tp=tuple(p[0] for p in pairs))
                    for tp_ in [p[0] for p in pairs]:
                        for kind in ['net_taker', 'net_maker', 'net_tponly', 'exc_taker', 'exc_tponly']:
                            col = f'{kind}_{tp_}'
                            s = summarize(t, col)
                            rec[f'{kind}{tp_}_mean'] = s['mean']; rec[f'{kind}{tp_}_ci'] = (s['ci_lo'], s['ci_hi'])
                            rec[f'{kind}{tp_}_n'] = s['n']; rec[f'{kind}{tp_}_win'] = s['win']
                    s = summarize(t, 'net_hold'); rec['net_hold_mean'] = s['mean']; rec['net_hold_ci'] = (s['ci_lo'], s['ci_hi'])
                    s = summarize(t, 'exc_hold'); rec['exc_hold_mean'] = s['mean']; rec['exc_hold_ci'] = (s['ci_lo'], s['ci_hi'])
                    rows.append(rec)
                detail[f'{name}|{H}|K{K}'] = tr
    r = pd.DataFrame(rows)
    r.to_pickle(os.path.join(BASE, 'final_results.pkl'))
    keep = ['rule', 'H', 'K', 'seg', 'net_taker3_mean', 'net_taker3_ci', 'exc_taker3_mean', 'exc_taker3_ci',
            'net_tponly3_mean', 'exc_tponly3_mean', 'exc_hold_mean', 'exc_hold_ci', 'net_hold_mean']
    print(r[keep].round(4).to_string(index=False))
    json.dump({'edges': E}, open(os.path.join(BASE, 'is_edges.json'), 'w'), indent=1)
    pd.to_pickle(detail, os.path.join(BASE, 'trade_detail.pkl'))


if __name__ == '__main__':
    main()
