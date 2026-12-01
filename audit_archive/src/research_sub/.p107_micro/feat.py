"""P107 feature builder (rigorous): only bars CLOSED (bar_ts+60 <= t_judge) and RECEIVED
(avail <= t_judge) are used. Price = close of the newest such bar."""
import numpy as np
import pandas as pd


def _last_avail_idx(hi, av, j):
    """hi: count of closed bars; pick largest idx<hi with av[idx]<=j."""
    idx = hi - 1
    for _ in range(80):
        bad = (idx >= 0) & (av[np.clip(idx, 0, None)] > j)
        if not bad.any():
            break
        idx = np.where(bad, idx - 1, idx)
    return idx


def candle_features(keys, bars):
    """keys: DataFrame(market, judge). bars: sorted by (market, bar_ts)."""
    out_cols = ['px', 'stale_s', 'ret_5m', 'ret_15m', 'ret_30m', 'ret_60m', 'ret_180m',
                'turn_5m', 'turn_30m', 'turn_60m', 'turn_24h', 'hi_24h', 'lo_24h',
                'vol_30m', 'vol_5m', 'nbar_30m', 'nbar_5m']
    res = {c: np.full(len(keys), np.nan) for c in out_cols}
    key_idx = np.arange(len(keys))
    km = keys['market'].values
    kj = keys['judge'].values.astype(np.int64)
    bm = bars['market'].values
    bt = bars['bar_ts'].values.astype(np.int64)
    av = bars['avail'].values.astype(np.int64)
    close = bars['close'].values.astype(float)
    high = bars['high'].values.astype(float)
    low = bars['low'].values.astype(float)
    turn = (bars['close'].values.astype(float) * bars['volume'].values.astype(float))

    markets = pd.unique(bm)
    for mk in markets:
        kidx = key_idx[km == mk]
        if len(kidx) == 0:
            continue
        bidx = np.where(bm == mk)[0]
        if len(bidx) == 0:
            continue
        B = slice(bidx[0], bidx[-1] + 1)
        bt_, av_ = bt[B], av[B]
        clo_ = close[B]; hi_ = high[B]; lo_ = low[B]; tn_ = turn[B]
        j = kj[kidx]
        hi = np.searchsorted(bt_, j - 60, side='right')
        i0 = _last_avail_idx(hi, av_, j)
        valid = i0 >= 0
        px = np.where(valid, clo_[np.clip(i0, 0, None)], np.nan)
        res['px'][kidx] = px
        res['stale_s'][kidx] = np.where(valid, j - (bt_[np.clip(i0, 0, None)] + 60), np.nan)
        for off, name in [(300, '5m'), (900, '15m'), (1800, '30m'), (3600, '60m'), (10800, '180m')]:
            h2 = np.searchsorted(bt_, j - 60 - off, side='right')
            i2 = _last_avail_idx(h2, av_, j)
            p = np.where(i2 >= 0, clo_[np.clip(i2, 0, None)], np.nan)
            res['ret_' + name][kidx] = px / p - 1.0
        for i, k in enumerate(kidx):
            jj = j[i]
            h = hi[i]
            if h <= 0:
                continue
            for W, name in [(300, '5m'), (1800, '30m'), (3600, '60m'), (86400, '24h')]:
                lo_ix = np.searchsorted(bt_, jj - 60 - W, side='right')
                if h <= lo_ix:
                    continue
                avail_mask = av_[lo_ix:h] <= jj
                if not avail_mask.any():
                    continue          # no bar we had received inside the window -> unknown, not zero
                cc = clo_[lo_ix:h]
                if name == '24h':
                    res['hi_24h'][k] = hi_[lo_ix:h][avail_mask].max()
                    res['lo_24h'][k] = lo_[lo_ix:h][avail_mask].min()
                res['turn_' + name][k] = tn_[lo_ix:h][avail_mask].sum()
                if name in ('5m', '30m'):
                    res['nbar_' + name][k] = float(avail_mask.sum())
                    if avail_mask.sum() >= 3:
                        lc = np.log(cc[avail_mask])
                        res['vol_' + name][k] = float(np.diff(lc).std())
    return pd.DataFrame({c: res[c] for c in out_cols})
