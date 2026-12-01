"""P107 step2b: horizon x TP/SL grid economics, IS/OOS, deciles of key features."""
import os
import numpy as np
import pandas as pd

BASE = os.path.dirname(os.path.abspath(__file__))
FEE_BP = 10.0
SPLIT = int(pd.Timestamp('2026-11-28 08:30', tz='Asia/Seoul').timestamp())
PURGE = 3600
HS = [900, 1800, 3600, 7200]
TPS = [(3, 1), (5, 2), (10, 3)]


def load(fresh=300):
    d = pd.read_pickle(os.path.join(BASE, 'dataset.pkl'))
    d['dt'] = pd.to_datetime(d.ts, unit='s') + pd.Timedelta(hours=9)
    d = d[(~d.is_stable) & (d.stale_s <= fresh)].copy()
    d['cost_taker'] = (d.spread_bp.fillna(50) + FEE_BP) / 1e4
    d['cost_maker'] = FEE_BP / 1e4
    d['seg'] = np.where(d.ts < SPLIT - PURGE, 'IS', np.where(d.ts >= SPLIT, 'OOS', 'purge'))
    return d


def grid(d):
    rows = []
    for H in HS:
        for tp, sl in TPS:
            col = f'rule_{H}_{tp}_{sl}'
            nb = d[f'nbar_{H}'] >= max(6, H // 300)
            for seg in ['IS', 'OOS']:
                s = d[(d.seg == seg) & nb & d[col].notna()]
                if len(s) == 0:
                    continue
                rows.append(dict(H=H, tp=tp, sl=sl, seg=seg, n=len(s),
                                 mean_raw=s[col].mean(),
                                 win=(s[col] > 0).mean(),
                                 net_taker=(s[col] - s.cost_taker).mean(),
                                 net_maker=(s[col] - s.cost_maker).mean(),
                                 fmax=(s[f'fmax_{H}'] - s.cost_taker).mean(),
                                 fend=(s[f'fend_{H}'] - s.cost_taker).mean()))
    return pd.DataFrame(rows)


def decile_grid(d, feats, H, tp, sl, seg):
    col = f'rule_{H}_{tp}_{sl}'
    s = d[(d.seg == seg) & (d[f'nbar_{H}'] >= max(6, H // 300)) & d[col].notna()]
    out = []
    for f in feats:
        x = s[f]
        try:
            q = pd.qcut(x, 10, labels=False, duplicates='drop')
        except Exception:
            continue
        g = pd.DataFrame({'q': q, 'net': s[col] - s.cost_taker, 'netm': s[col] - s.cost_maker,
                          'raw': s[col]}).groupby('q').agg(n=('net', 'size'), taker=('net', 'mean'),
                                                           maker=('netm', 'mean'), raw=('raw', 'mean'))
        out.append((f, g))
    return out


if __name__ == '__main__':
    d = load()
    g = grid(d)
    print(g.round(4).to_string())
    feats = ['vol_30m', 'log_n_trades', 'log_turn_30m', 'nbar_30m', 'tick_span_s', 'log_bid_depth',
             'cs_log_bid_depth', 'dist_hi24', 'pos_24h', 'log_px', 'cs_log_bar5', 'buy_ratio',
             'cs_buy_ratio', 'ret_5m', 'ret_15m', 'ret_30m', 'ret_60m', 'spread_bp', 'stale_s']
    for H, tp, sl in [(3600, 5, 2), (7200, 5, 2), (3600, 10, 3)]:
        print(f'\n===== H={H} TP={tp} SL={sl} (IS deciles)')
        for f, gg in decile_grid(d, feats, H, tp, sl, 'IS'):
            if gg.taker.tail(2).mean() > -0.005 or gg.taker.max() > 0:
                print(f'-- {f}')
                print(gg.round(4).T.to_string())
