"""P107 common: loaders + look-ahead-safe feature/label builder.
One implementation is used by the dataset build AND by the invariance test."""
import os, sqlite3
import numpy as np
import pandas as pd

BASE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(BASE, '..', '..', 'scheduled-actions', '📈-업비트-모의투자-분석', 'state')
MICRO = f"file:{os.path.join(STATE,'upbit_micro.db')}?mode=ro"
C1M = f"file:{os.path.join(STATE,'upbit_1m.db')}?mode=ro"

STABLE = {'KRW-USDT', 'KRW-USDC', 'KRW-USDS', 'KRW-USDE', 'KRW-USDG', 'KRW-PYUSD', 'KRW-EURC', 'KRW-JPYC', 'KRW-BUSD', 'KRW-DAI'}


def load_micro():
    c = sqlite3.connect(MICRO, uri=True); c.execute('pragma temp_store=MEMORY')
    m = pd.read_sql_query('select market, ts, bar_top5_bp, bar_all_bp, spread_bp10, bid_depth5_krw,'
                          ' bid_conc5_bp, ask_depth5_krw, ask_conc5_bp, bid_size5, ask_size5,'
                          ' bid_size1, ask_size1, buy_ratio_bp, net_buy_krw, n_trades, tick_span_s'
                          ' from micro_5m', c)
    c.close()
    m['avail'] = m['ts'] + 60          # conservative: run_ts-bucket_ts max observed 58s
    return m.sort_values(['market', 'ts']).reset_index(drop=True)


def load_bars():
    c = sqlite3.connect(C1M, uri=True); c.execute('pragma temp_store=MEMORY')
    q = ("select market, ts_utc, high, low, close, volume, trade_price from candles_1m "
         "where ts_utc >= '2026-11-25T00:00:00'")
    k = pd.read_sql_query(q, c)
    r = pd.read_sql_query('select market, bar_ts, received_at from bar_receipts', c)
    c.close()
    k['bar_ts'] = ((pd.to_datetime(k.ts_utc) - pd.Timestamp('1970-01-01')) // pd.Timedelta('1s')).astype('int64')
    k = k.merge(r, on=['market', 'bar_ts'], how='left')
    k['avail'] = np.where(k.received_at.notna(), k.received_at, k['bar_ts'] + 150)
    k['bar_end'] = k['bar_ts'] + 60
    k['turnover'] = k['trade_price'] * k['volume']
    return k.sort_values(['market', 'bar_ts']).reset_index(drop=True)


# ------------------------------------------------------------------ micro features
def micro_features(m):
    """All columns use only the row itself and EARLIER buckets (ts ascending)."""
    m = m.copy()
    m['bar5'] = m.bar_top5_bp / 1e4
    m['barall'] = m.bar_all_bp / 1e4
    m['log_bar5'] = np.log(m.bar5.clip(lower=0.02))
    m['log_barall'] = np.log(m.barall.clip(lower=0.02))
    m['spread_bp'] = m.spread_bp10 / 10.0
    m['log_spread'] = np.log(m.spread_bp.clip(lower=0.5))
    m['log_bid_depth'] = np.log(m.bid_depth5_krw.clip(lower=1))
    m['log_ask_depth'] = np.log(m.ask_depth5_krw.clip(lower=1))
    m['depth_imb'] = m.log_bid_depth - m.log_ask_depth
    m['conc_diff'] = (m.bid_conc5_bp - m.ask_conc5_bp) / 1e4
    m['size5_imb'] = np.log((m.bid_size5.fillna(0) + 1e-3) / (m.ask_size5.fillna(0) + 1e-3))
    m['size1_imb'] = np.log((m.bid_size1.fillna(0) + 1e-3) / (m.ask_size1.fillna(0) + 1e-3))
    m['buy_ratio'] = m.buy_ratio_bp / 1e4
    m['netbuy_norm'] = m.net_buy_krw / (m.bid_depth5_krw.fillna(1) + m.ask_depth5_krw.fillna(0) + 1)
    m['log_n_trades'] = np.log1p(m.n_trades.fillna(0))

    m = m.sort_values(['market', 'ts']).reset_index(drop=True)
    m['dt'] = pd.to_datetime(m['ts'], unit='s')
    g = m.groupby('market', sort=False)
    base_cols = ['log_bar5', 'log_barall', 'log_spread', 'depth_imb', 'conc_diff', 'buy_ratio',
                 'netbuy_norm', 'log_bid_depth', 'log_ask_depth', 'size5_imb', 'size1_imb']
    for c in base_cols:
        m['d_' + c] = m[c] - g[c].shift(1)

    for col in ['log_bar5', 'buy_ratio', 'depth_imb', 'netbuy_norm', 'size5_imb', 'log_spread']:
        r = m.groupby('market', sort=False).rolling('1800s', on='dt')[col]
        m['rm_' + col] = r.mean().values
        m['rs_' + col] = r.std().values
    for col in ['log_bar5', 'buy_ratio', 'depth_imb', 'netbuy_norm']:
        m['z_' + col] = (m[col] - m['rm_' + col]) / m['rs_' + col].replace(0, np.nan)

    cs_cols = ['log_bar5', 'buy_ratio', 'depth_imb', 'size5_imb', 'netbuy_norm', 'log_spread',
               'log_bid_depth', 'conc_diff']
    for col in cs_cols:
        m['cs_' + col] = m.groupby('ts')[col].rank(pct=True)

    agg = m.groupby('ts').agg(breadth_bar5=('log_bar5', 'median'),
                              breadth_buy=('buy_ratio', 'mean'),
                              breadth_depth=('depth_imb', 'median'),
                              n_obs=('market', 'size'))
    m = m.merge(agg, left_on='ts', right_index=True, how='left')
    return m.sort_values(['market', 'ts']).reset_index(drop=True)


# ------------------------------------------------------------- candle features (asof on avail)
def _asof_idx(keys, bars, offset):
    """Index of the latest bar with avail <= (judge - offset) for each key row (-1 if none)."""
    km = keys['market'].values; kj = keys['judge'].values - offset
    bm = bars['market'].values; ba = bars['avail'].values
    idx = np.full(len(keys), -1, dtype=np.int64)
    for mk in np.unique(km):
        kk = np.where(km == mk)[0]
        bb = np.where(bm == mk)[0]
        if len(bb) == 0:
            continue
        a = ba[bb]
        pos = np.searchsorted(a, kj[kk], side='right') - 1
        ok = pos >= 0
        idx[kk[ok]] = bb[pos[ok]]
    return idx


def _asof(keys, bars, val, offset):
    i = _asof_idx(keys, bars, offset)
    v = bars[val].values.astype(float)
    out = np.where(i >= 0, v[np.clip(i, 0, None)], np.nan)
    be = bars['bar_end'].values.astype(float)
    av = bars['avail'].values.astype(float)
    return out, np.where(i >= 0, be[np.clip(i, 0, None)], np.nan), np.where(i >= 0, av[np.clip(i, 0, None)], np.nan)


def candle_features(judges, bars):
    from feat import candle_features as _cf
    return _cf(judges, bars)


def _old_candle_features(judges, bars):
    """judges: DataFrame(market, judge, ts). Returns per-judge candle features using only bars
    with avail <= judge. `bars` must be sorted by (market, bar_ts); queries run on an avail-sorted
    copy because received_at is not monotonic in bar_ts."""
    keys = judges[['market', 'judge']].reset_index(drop=True).copy()
    bars_a = bars.sort_values(['market', 'avail'], kind='stable').reset_index(drop=True)
    feats = _candle_features(keys, bars_a)
    return feats


def _candle_features(keys, bars):
    keys['_i'] = np.arange(len(keys))
    feats = {}
    p0, end0, av0 = _asof(keys, bars, 'close', 0)
    feats['px'] = p0
    feats['stale_s'] = keys['judge'].values - end0
    for off, name in [(300, '5m'), (900, '15m'), (1800, '30m'), (3600, '60m'), (10800, '180m'), (86400, '24h')]:
        p, _, _ = _asof(keys, bars, 'close', off)
        feats['ret_' + name] = p0 / p - 1.0
    for off, name in [(300, 'turn_5m'), (1800, 'turn_30m'), (3600, 'turn_60m'), (86400, 'turn_24h')]:
        feats[name] = _window_sum(keys, bars, 'turnover', off, 0)
    feats['hi_24h'] = _window_max(keys, bars, 'high', 86400)
    feats['lo_24h'] = _window_min(keys, bars, 'low', 86400)
    feats['vol_30m'] = _window_std(keys, bars, 'close', 1800)
    feats['vol_5m'] = _window_std(keys, bars, 'close', 300)
    feats['nbar_30m'] = _window_count(keys, bars, 1800)
    feats['nbar_5m'] = _window_count(keys, bars, 300)
    return pd.DataFrame(feats)


def _win_bounds(keys, bars, window):
    """for each key: indices into bars array [lo, hi) of bars with avail in (judge-window, judge]"""
    out_lo = np.empty(len(keys), dtype=np.int64); out_hi = np.empty(len(keys), dtype=np.int64)
    order = np.argsort(keys['market'].values, kind='stable')
    km = keys['market'].values; kj = keys['judge'].values
    bm = bars['market'].values; ba = bars['avail'].values
    bstart = {}; 
    for mk in np.unique(bm):
        idx = np.where(bm == mk)[0]
        bstart[mk] = (idx[0], idx[-1] + 1)
    for i in range(len(keys)):
        mk = km[i]
        if mk in bstart:
            s, e = bstart[mk]
            a = ba[s:e]
            out_lo[i] = s + np.searchsorted(a, kj[i] - window, side='right')
            out_hi[i] = s + np.searchsorted(a, kj[i], side='right')
        else:
            out_lo[i] = 0; out_hi[i] = 0
    return out_lo, out_hi


def _window_sum(keys, bars, col, window, lag=0):
    lo, hi = _win_bounds(keys, bars, window)
    v = np.nan_to_num(bars[col].values.astype(float))
    cs = np.concatenate([[0.0], np.cumsum(v)])
    return cs[hi] - cs[lo]


def _window_count(keys, bars, window):
    lo, hi = _win_bounds(keys, bars, window)
    return (hi - lo).astype(float)


def _window_max(keys, bars, col, window):
    lo, hi = _win_bounds(keys, bars, window)
    v = bars[col].values.astype(float)
    return np.array([v[a:b].max() if b > a else np.nan for a, b in zip(lo, hi)])


def _window_min(keys, bars, col, window):
    lo, hi = _win_bounds(keys, bars, window)
    v = bars[col].values.astype(float)
    return np.array([v[a:b].min() if b > a else np.nan for a, b in zip(lo, hi)])


def labels(keys, bars, horizon=1800, tp=0.03, sl=-0.015):
    """Forward outcomes using bars that close AFTER judge (true future data, labels only).
    Entry price = last close known at judge (returned as px).
    """
    km = keys['market'].values; kj = keys['judge'].values; px = keys['px'].values
    bm = bars['market'].values; bb = bars['bar_end'].values
    bclose = bars['close'].values.astype(float); bhigh = bars['high'].values.astype(float)
    blow = bars['low'].values.astype(float)
    starts = {}; ends = {}
    for mk in np.unique(bm):
        idx = np.where(bm == mk)[0]; starts[mk] = idx[0]; ends[mk] = idx[-1] + 1
    n = len(keys)
    fmax = np.full(n, np.nan); fmin = np.full(n, np.nan); fend = np.full(n, np.nan)
    rule_ret = np.full(n, np.nan); t_tp = np.full(n, np.nan); t_sl = np.full(n, np.nan)
    nb = np.zeros(n)
    for i in range(n):
        mk = km[i]
        if mk not in starts:
            continue
        s, e = starts[mk], ends[mk]
        a = s + np.searchsorted(bb[s:e], kj[i], side='right')
        b = s + np.searchsorted(bb[s:e], kj[i] + horizon, side='right')
        if b - a < 3:
            continue
        c = bclose[a:b]; h = bhigh[a:b]; l = blow[a:b]
        nb[i] = b - a
        fmax[i] = c.max() / px[i] - 1.0
        fmin[i] = c.min() / px[i] - 1.0
        fend[i] = c[-1] / px[i] - 1.0
        it = np.where(h / px[i] - 1.0 >= tp)[0]
        il = np.where(l / px[i] - 1.0 <= sl)[0]
        t_tp[i] = it[0] if len(it) else np.nan
        t_sl[i] = il[0] if len(il) else np.nan
        # pessimistic first-touch: stop wins ties within the same bar
        if np.isnan(t_tp[i]) and np.isnan(t_sl[i]):
            rule_ret[i] = fend[i]
        elif np.isnan(t_sl[i]) or (not np.isnan(t_tp[i]) and t_tp[i] < t_sl[i]):
            rule_ret[i] = tp
        else:
            rule_ret[i] = sl
    return pd.DataFrame(dict(fmax=fmax, fmin=fmin, fend=fend, nbar_fwd=nb, rule_ret=rule_ret,
                             t_tp=t_tp, t_sl=t_sl))


def _window_std(keys, bars, col, window):
    lo, hi = _win_bounds(keys, bars, window)
    v = bars[col].values.astype(float)
    out = np.full(len(keys), np.nan)
    for i, (a, b) in enumerate(zip(lo, hi)):
        if b - a >= 3:
            r = np.diff(np.log(v[a:b]))
            out[i] = r.std()
    return out
