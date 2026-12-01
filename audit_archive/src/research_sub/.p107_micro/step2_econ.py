"""P107 step2a: economics by decile (IS fit / OOS check) — net of measured spread + 10bp fee."""
import os
import numpy as np
import pandas as pd

BASE = os.path.dirname(os.path.abspath(__file__))
FEE_BP = 10.0
SPLIT = int(pd.Timestamp('2026-11-28 08:30', tz='Asia/Seoul').timestamp())
PURGE = 3600


def load(fresh=300, nbar_min=6):
    d = pd.read_pickle(os.path.join(BASE, 'dataset.pkl'))
    d['dt'] = pd.to_datetime(d.ts, unit='s') + pd.Timedelta(hours=9)
    d = d[(~d.is_stable) & d.fmax.notna() & (d.stale_s <= fresh) & (d.nbar_fwd >= nbar_min)].copy()
    d['cost'] = (d.spread_bp.fillna(50) + FEE_BP) / 1e4
    d['net_ideal'] = d.fmax - d.cost
    d['net_fend'] = d.fend - d.cost
    d['net_rule'] = d.rule_ret - d.cost
    d['net_down'] = d.fmin - d.cost
    d['seg'] = np.where(d.ts < SPLIT - PURGE, 'IS', np.where(d.ts >= SPLIT, 'OOS', 'purge'))
    return d


def deciles(d, feat, seg='IS', q=10):
    x = d[d.seg == seg][feat]
    try:
        edges = np.unique(np.quantile(x[np.isfinite(x)], np.linspace(0, 1, q + 1)))
    except Exception:
        return None
    if len(edges) < 3:
        return None
    return edges


def main():
    d = load()
    print(d.groupby('seg').agg(n=('ts', 'size'), buckets=('ts', 'nunique'),
                               net_ideal=('net_ideal', 'mean'), net_rule=('net_rule', 'mean'),
                               net_fend=('net_fend', 'mean'), cost_bp=('cost', lambda s: s.mean() * 1e4)).round(4).to_string())
    feats = ['vol_30m', 'log_n_trades', 'log_turn_30m', 'nbar_30m', 'nbar_5m', 'stale_s', 'tick_span_s',
             'cs_log_bid_depth', 'log_bid_depth', 'dist_hi24', 'pos_24h', 'ret_5m', 'ret_15m', 'ret_30m',
             'ret_60m', 'cs_log_bar5', 'cs_buy_ratio', 'buy_ratio', 'cs_size5_imb', 'spread_bp',
             'cs_log_spread', 'vol_ratio_30_60', 'turn_accel', 'log_px', 'z_log_bar5', 'd_buy_ratio']
    for f in feats:
        e = deciles(d, f, 'IS')
        if e is None:
            continue
        row = {}
        for seg in ['IS', 'OOS']:
            s = d[d.seg == seg]
            b = pd.cut(s[f], bins=e, labels=False, include_lowest=True)
            g = s.groupby(b).agg(n=('ts', 'size'), ideal=('net_ideal', 'mean'),
                                 rule=('net_rule', 'mean'), fend=('net_fend', 'mean'),
                                 ideal5=('net_ideal', lambda x: (x >= 0.05).mean()))
            row[seg] = g
        print(f'\n### {f}  (edges IS: {np.round(e,3)})')
        out = pd.concat({k: v for k, v in row.items()}, axis=1)
        print(out.round(4).to_string())


if __name__ == '__main__':
    main()
