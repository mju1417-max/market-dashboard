"""P107 step3: market-relative (cross-sectional excess) label scan + decile economics."""
import os
import numpy as np
import pandas as pd

BASE = os.path.dirname(os.path.abspath(__file__))
SPLIT = int(pd.Timestamp('2026-11-28 08:30', tz='Asia/Seoul').timestamp())
PURGE = 3600
FEE_BP = 10.0


def load():
    d = pd.read_pickle(os.path.join(BASE, 'dataset.pkl'))
    d['dt'] = pd.to_datetime(d.ts, unit='s') + pd.Timedelta(hours=9)
    d = d[~d.is_stable].copy()
    d['cost'] = (d.spread_bp.fillna(50) + FEE_BP) / 1e4
    for H in [900, 1800, 3600, 7200]:
        med = d.groupby('ts')[f'fend_{H}'].transform('median')
        d[f'exc_fend_{H}'] = d[f'fend_{H}'] - med
        medm = d.groupby('ts')[f'fmax_{H}'].transform('median')
        d[f'exc_fmax_{H}'] = d[f'fmax_{H}'] - medm
    d['seg'] = np.where(d.ts < SPLIT - PURGE, 'IS', np.where(d.ts >= SPLIT, 'OOS', 'purge'))
    return d


FEATS = ['cs_log_bar5', 'cs_buy_ratio', 'cs_depth_imb', 'cs_size5_imb', 'cs_netbuy_norm',
         'cs_log_spread', 'cs_log_bid_depth', 'cs_conc_diff', 'log_bar5', 'buy_ratio',
         'depth_imb', 'size5_imb', 'netbuy_norm', 'spread_bp', 'log_n_trades', 'tick_span_s',
         'log_bid_depth', 'z_log_bar5', 'z_buy_ratio', 'z_depth_imb', 'z_netbuy_norm',
         'd_log_bar5', 'd_buy_ratio', 'd_depth_imb', 'd_netbuy_norm', 'd_size5_imb',
         'ret_5m', 'ret_15m', 'ret_30m', 'ret_60m', 'rel_ret_15m', 'rel_ret_30m',
         'vol_30m', 'vol_5m', 'turn_accel', 'log_turn_30m', 'log_turn_24h', 'pos_24h',
         'dist_hi24', 'log_px', 'nbar_30m', 'nbar_5m', 'stale_s', 'breadth_bar5', 'breadth_buy',
         'vol_ratio_30_60']


def auc(x, y):
    m = np.isfinite(x) & np.isfinite(y)
    x, y = x[m], y[m]
    if len(x) < 100 or y.sum() < 8:
        return np.nan, 0
    r = pd.Series(x).rank().values
    n1 = y.sum(); n0 = len(y) - n1
    return (r[y == 1].sum() - n1 * (n1 + 1) / 2) / (n1 * n0), int(len(x))


def main():
    d = load()
    base = d[(d.stale_s <= 300) & d.exc_fmax_3600.notna()]
    isd = base[base.seg == 'IS']
    print('IS rows', len(isd), 'exc_fmax3600>=5%% rate', round((isd.exc_fmax_3600 >= 0.05).mean(),4))
    rows = []
    for lab, y in [('exc5_3600', (isd.exc_fmax_3600 >= 0.05).astype(float)),
                   ('exc3_3600', (isd.exc_fmax_3600 >= 0.03).astype(float)),
                   ('excpos_3600', (isd.exc_fend_3600 > 0).astype(float)),
                   ('exc5_7200', (isd.exc_fmax_7200 >= 0.05).astype(float))]:
        for f in FEATS:
            a, n = auc(isd[f].values, y.values)
            rows.append((lab, f, a, n))
    r = pd.DataFrame(rows, columns=['label', 'feat', 'auc', 'n'])
    r['d'] = (r.auc - 0.5).abs()
    for lab in r.label.unique():
        s = r[r.label == lab].sort_values('d', ascending=False).head(12)
        print('\n==', lab)
        print(s[['feat', 'auc', 'n']].round(4).to_string(index=False))

    # decile economics on cross-sectional excess (H=3600)
    s = isd[isd.fmax_3600.notna() & (isd.nbar_3600 >= 12)]
    print('\nIS rows with H3600 label', len(s))
    for f in ['log_n_trades', 'tick_span_s', 'vol_30m', 'dist_hi24', 'cs_log_bid_depth', 'pos_24h',
              'ret_15m', 'rel_ret_15m', 'log_turn_30m', 'cs_buy_ratio', 'buy_ratio']:
        try:
            q = pd.qcut(s[f], 10, labels=False, duplicates='drop')
        except Exception:
            continue
        g = pd.DataFrame({'q': q, 'exc': s.exc_fend_3600, 'abs': s.fend_3600 - s.cost,
                          'excmax': s.exc_fmax_3600, 'ev': (s.exc_fmax_3600 >= 0.05).astype(float)}).groupby('q').agg(
            n=('exc', 'size'), exc=('exc', 'mean'), abs_net=('abs', 'mean'),
            excmax=('excmax', 'mean'), ev5=('ev', 'mean'))
        print(f'\n-- {f}')
        print(g.round(4).T.to_string())


if __name__ == '__main__':
    main()
