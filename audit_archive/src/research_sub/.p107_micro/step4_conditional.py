"""P107 step4: conditional economics for IS-defined candidate conditions (with costs)."""
import os
import numpy as np
import pandas as pd

BASE = os.path.dirname(os.path.abspath(__file__))
SPLIT = int(pd.Timestamp('2026-11-28 08:30', tz='Asia/Seoul').timestamp())
PURGE = 3600
FEE = 10.0 / 1e4


def load():
    d = pd.read_pickle(os.path.join(BASE, 'dataset.pkl'))
    d = d[~d.is_stable].copy()
    d['cost'] = d.spread_bp.fillna(50) / 1e4 + FEE
    d['seg'] = np.where(d.ts < SPLIT - PURGE, 'IS', np.where(d.ts >= SPLIT, 'OOS', 'purge'))
    d['fresh'] = d.stale_s <= 300
    return d


def stats(s, H, tp, sl):
    col = f'rule_{H}_{tp}_{sl}'
    x = s[col]
    m = x.notna()
    x = x[m]
    cost = s.cost[m]
    net = x - cost
    nb = s[f'nbar_{H}'][m]
    ok = nb >= max(6, H // 300)
    x, net = x[ok], net[ok]
    if len(x) == 0:
        return None
    return dict(n=len(x), n_mkt=s.market[m][ok].nunique(),
                p_tp=float((x == tp / 100).mean()), p_sl=float((x == -sl / 100).mean()),
                raw=float(x.mean()), net=float(net.mean()),
                net_med=float(net.median()), win=float((net > 0).mean()),
                cost_bp=float(cost[ok].mean() * 1e4),
                fmax_net=float((s[f'fmax_{H}'][m][ok] - cost[ok]).mean()),
                ev5=float((s[f'fmax_{H}'][m][ok] >= 0.05).mean()))


def main():
    d = load()
    base = d[d.fresh].copy()
    isd, oos = base[base.seg == 'IS'], base[base.seg == 'OOS']
    print('IS rows', len(isd), 'OOS rows', len(oos))

    # IS quantile edges for the candidate features
    qs = [0.5, 0.7, 0.8, 0.9]
    edges = {}
    for f in ['vol_30m', 'log_n_trades', 'log_turn_30m', 'nbar_30m', 'log_bid_depth', 'dist_hi24',
              'pos_24h', 'spread_bp', 'ret_15m', 'cs_log_bid_depth', 'cs_log_bar5', 'cs_buy_ratio',
              'buy_ratio', 'd_buy_ratio', 'z_buy_ratio', 'log_px', 'stale_s', 'ret_60m']:
        edges[f] = {q: float(isd[f].quantile(q)) for q in qs}
    print(json_dump(edges))

    conds = {}
    for f in edges:
        for q in qs:
            v = edges[f][q]
            conds[f'{f}>={v:.6g}'] = base[f] >= v
            conds[f'{f}<={v:.6g}'] = base[f] <= v

    # two-way combos among top AUC features (activity + distance)
    top = ['vol_30m', 'log_n_trades', 'nbar_30m', 'dist_hi24', 'cs_log_bid_depth', 'spread_bp']
    for i, f1 in enumerate(top):
        for f2 in top[i + 1:]:
            for q in [0.7, 0.8]:
                c1v = edges[f1][q]
                c2v = edges[f2][q]
                conds[f'{f1}>={c1v:.4g} & {f2}<={c2v:.4g}'] = (base[f1] >= c1v) & (base[f2] <= c2v)
                conds[f'{f1}>={c1v:.4g} & {f2}>={c2v:.4g}'] = (base[f1] >= c1v) & (base[f2] >= c2v)

    rows = []
    for name, mask in conds.items():
        s_is = isd[mask[isd.index]]
        s_oos = oos[mask[oos.index]]
        if len(s_is) < 150:
            continue
        for H, tp, sl in [(900, 3, 1), (1800, 3, 1), (1800, 5, 2), (3600, 5, 2), (3600, 3, 1)]:
            a = stats(s_is, H, tp, sl); b = stats(s_oos, H, tp, sl)
            if a is None or b is None:
                continue
            rows.append(dict(cond=name, H=H, tp=tp, sl=sl,
                             is_n=a['n'], is_net=a['net'], is_ptp=a['p_tp'], is_psl=a['p_sl'],
                             is_ev5=a['ev5'], is_fmax=a['fmax_net'], is_cost=a['cost_bp'],
                             oos_n=b['n'], oos_net=b['net'], oos_ptp=b['p_tp'], oos_psl=b['p_sl'],
                             oos_ev5=b['ev5'], oos_fmax=b['fmax_net']))
    r = pd.DataFrame(rows)
    r.to_csv(os.path.join(BASE, 'cond_grid.csv'), index=False)
    print('\nTop by IS net (n>=150 IS):')
    print(r.sort_values('is_net', ascending=False).head(25).round(4).to_string(index=False))
    print('\nTop by IS fmax_net:')
    print(r.sort_values('is_fmax', ascending=False).head(15).round(4).to_string(index=False))


def json_dump(o):
    import json
    return json.dumps(o, ensure_ascii=False)


if __name__ == '__main__':
    main()
