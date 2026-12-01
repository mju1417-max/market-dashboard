"""P107 step 1: IS-only univariate separation (no thresholds chosen on OOS)."""
import os
import numpy as np
import pandas as pd

BASE = os.path.dirname(os.path.abspath(__file__))
import pandas as _pd
SPLIT_IS_END = int(_pd.Timestamp('2026-11-28 08:30', tz='Asia/Seoul').timestamp())
PURGE = 3600

FEATS = [
    'cs_log_bar5', 'cs_buy_ratio', 'cs_depth_imb', 'cs_size5_imb', 'cs_netbuy_norm',
    'cs_log_spread', 'cs_log_bid_depth', 'cs_conc_diff',
    'z_log_bar5', 'z_buy_ratio', 'z_depth_imb', 'z_netbuy_norm',
    'd_log_bar5', 'd_buy_ratio', 'd_depth_imb', 'd_netbuy_norm', 'd_size5_imb', 'd_log_spread',
    'log_bar5', 'buy_ratio', 'depth_imb', 'size5_imb', 'netbuy_norm', 'spread_bp',
    'log_n_trades', 'tick_span_s', 'log_bid_depth', 'conc_diff', 'log_spread',
    'ret_5m', 'ret_15m', 'ret_30m', 'ret_60m', 'ret_180m',
    'rel_ret_15m', 'rel_ret_30m', 'vol_30m', 'vol_5m', 'vol_ratio_30_60', 'turn_accel',
    'log_turn_30m', 'log_turn_24h', 'pos_24h', 'dist_hi24', 'log_px', 'stale_s',
    'btc_ret_30m', 'btc_ret_60m', 'mkt_breadth_up', 'breadth_bar5', 'breadth_buy', 'breadth_depth',
]


def load():
    d = pd.read_pickle(os.path.join(BASE, 'dataset.pkl'))
    d['dt'] = pd.to_datetime(d.ts, unit='s') + pd.Timedelta(hours=9)
    d['fresh'] = d.stale_s <= 300
    d['y3'] = (d.fmax >= 0.03).astype(float)
    d['y5'] = (d.fmax >= 0.05).astype(float)
    d['yneg'] = (d.fmin <= -0.02).astype(float)
    return d


def auc(x, y):
    m = np.isfinite(x) & np.isfinite(y)
    x, y = x[m], y[m]
    if len(x) < 50 or y.sum() < 10:
        return np.nan, 0
    r = pd.Series(x).rank().values
    n1 = y.sum(); n0 = len(y) - n1
    return (r[y == 1].sum() - n1 * (n1 + 1) / 2) / (n1 * n0), int(len(x))


def main():
    d = load()
    base = d[d.fresh & d.fmax.notna() & ~d.is_stable]
    isd = base[base.ts < SPLIT_IS_END - PURGE]
    oos = base[base.ts >= SPLIT_IS_END + PURGE]
    print('fresh rows', len(base), 'IS', len(isd), 'OOS', len(oos))
    print('IS event rate y3 %.4f y5 %.4f' % (isd.y3.mean(), isd.y5.mean()))
    print('IS buckets', isd.ts.nunique(), 'OOS buckets', oos.ts.nunique())
    rows = []
    for f in FEATS:
        if f not in d.columns:
            continue
        a3, n = auc(isd[f].values, isd.y3.values)
        a5, _ = auc(isd[f].values, isd.y5.values)
        rows.append((f, a3, a5, n, isd[f].median()))
    r = pd.DataFrame(rows, columns=['feat', 'auc3', 'auc5', 'n', 'med'])
    r['d3'] = r.auc3 - 0.5
    r = r.sort_values('d3', key=lambda s: s.abs(), ascending=False)
    print(r.round(4).to_string())
    r.to_csv(os.path.join(BASE, 'is_auc.csv'), index=False)

    # decile event-rate table for the strongest features
    for f in r.feat.head(12):
        x = isd[f].values; y = isd.y3.values
        m = np.isfinite(x)
        try:
            q = pd.qcut(pd.Series(x[m]), 10, labels=False, duplicates='drop')
        except Exception:
            continue
        t = pd.DataFrame({'q': q, 'y': y[m]}).groupby('q').agg(n=('y', 'size'), rate=('y', 'mean'),
                                                             y5=('y', lambda s: np.nan))
        rate5 = pd.DataFrame({'q': q, 'y': isd.y5.values[m]}).groupby('q').y.mean()
        t['y5'] = rate5
        print('\n==', f)
        print(t.round(4).T.to_string())


if __name__ == '__main__':
    main()
