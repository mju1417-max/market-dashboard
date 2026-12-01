"""P107 multi-horizon forward labels (true future bars; entry = px at judge)."""
import numpy as np
import pandas as pd

HORIZONS = [900, 1800, 3600, 7200]
TPSLS = [(0.03, -0.015), (0.05, -0.02), (0.10, -0.03)]


def labels_multi(keys, bars, horizons=HORIZONS, tpsls=TPSLS):
    km = keys['market'].values; kj = keys['judge'].values.astype(np.int64); px = keys['px'].values
    bm = bars['market'].values
    bt = bars['bar_ts'].values.astype(np.int64)
    be = (bt + 60).astype(np.int64)
    bc = bars['close'].values.astype(float)
    bh = bars['high'].values.astype(float)
    bl = bars['low'].values.astype(float)
    n = len(keys)
    out = {}
    for H in horizons:
        out[f'fmax_{H}'] = np.full(n, np.nan)
        out[f'fmin_{H}'] = np.full(n, np.nan)
        out[f'fend_{H}'] = np.full(n, np.nan)
        out[f'nbar_{H}'] = np.zeros(n)
        for tp, sl in tpsls:
            out[f'rule_{H}_{int(tp*100)}_{int(abs(sl)*100)}'] = np.full(n, np.nan)
            out[f'ttp_{H}_{int(tp*100)}_{int(abs(sl)*100)}'] = np.full(n, np.nan)
    starts, ends = {}, {}
    for mk in np.unique(bm):
        idx = np.where(bm == mk)[0]; starts[mk] = idx[0]; ends[mk] = idx[-1] + 1
    hmax = max(horizons)
    for i in range(n):
        mk = km[i]
        if mk not in starts:
            continue
        s, e = starts[mk], ends[mk]
        a0 = s + np.searchsorted(be[s:e], kj[i], side='right')
        bmax = s + np.searchsorted(be[s:e], kj[i] + hmax, side='right')
        if bmax - a0 < 2:
            continue
        p = px[i]
        if not np.isfinite(p) or p <= 0:
            continue
        for H in horizons:
            b = s + np.searchsorted(be[s:e], kj[i] + H, side='right')
            if b - a0 < 2:
                continue
            c = bc[a0:b]; h = bh[a0:b]; l = bl[a0:b]
            out[f'fmax_{H}'][i] = c.max() / p - 1.0
            out[f'fmin_{H}'][i] = c.min() / p - 1.0
            out[f'fend_{H}'][i] = c[-1] / p - 1.0
            out[f'nbar_{H}'][i] = b - a0
            hi = h / p - 1.0; lo = l / p - 1.0
            for tp, sl in tpsls:
                it = np.where(hi >= tp)[0]; il = np.where(lo <= sl)[0]
                tt = it[0] if len(it) else 10 ** 9
                tl = il[0] if len(il) else 10 ** 9
                key = f'rule_{H}_{int(tp*100)}_{int(abs(sl)*100)}'
                if tt == 10 ** 9 and tl == 10 ** 9:
                    out[key][i] = out[f'fend_{H}'][i]
                elif tl <= tt:      # stop wins ties (pessimistic)
                    out[key][i] = sl
                else:
                    out[key][i] = tp
                out[f'ttp_{H}_{int(tp*100)}_{int(abs(sl)*100)}'][i] = tt if tt < 10**9 else np.nan
    return pd.DataFrame(out)
