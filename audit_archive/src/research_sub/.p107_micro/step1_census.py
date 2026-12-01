"""P107 step1: surge-event census (+3%/+5% within 30 min, close-based) and event-aligned
pre-onset vs control comparison (IS period only)."""
import os, json
import numpy as np
import pandas as pd
import common as C

BASE = os.path.dirname(os.path.abspath(__file__))
KST = pd.Timedelta(hours=9)
FWD = 1800
NEAR = 3600          # control must be >= 60 min away from any onset
SPLIT = int(pd.Timestamp('2026-11-28 08:30', tz='Asia/Seoul').timestamp())


def episode_onsets(close, ts, thr=0.03, fwd=FWD, merge=300):
    """close/ts arrays of one market (sorted by ts). Returns onset epochs."""
    n = len(ts)
    if n < 5:
        return np.array([])
    flag = np.zeros(n, dtype=bool)
    j = 0
    for i in range(n):
        # bars with ts in (ts[i], ts[i]+fwd]
        if j < i + 1:
            j = i + 1
        while j < n and ts[j] <= ts[i] + fwd:
            j += 1
        if j - (i + 1) >= 3 and close[i + 1:j].max() / close[i] - 1.0 >= thr:
            flag[i] = True
    idx = np.where(flag)[0]
    if len(idx) == 0:
        return np.array([])
    onsets = []
    cluster = [idx[0]]
    for a, b in zip(idx[:-1], idx[1:]):
        if ts[b] - ts[a] <= merge:
            cluster.append(b)
        else:
            onsets.append(ts[cluster[0]]); cluster = [b]
    onsets.append(ts[cluster[0]])
    onsets = np.array(onsets)
    keep = [onsets[0]]
    for t in onsets[1:]:
        if t - keep[-1] >= NEAR:
            keep.append(t)
    return np.array(keep)


def census(bars):
    rows = []
    per = {}
    for mk, g in bars.groupby('market'):
        g = g.sort_values('bar_ts')
        per[mk] = (g['bar_ts'].values.astype(np.int64), g['close'].values.astype(float),
                   g['volume'].values.astype(float), (g['close'].values * g['volume'].values))
    out = {}
    for thr, lab in [(0.03, 'e3'), (0.05, 'e5')]:
        ev = []
        for mk, (ts, cl, vol, tn) in per.items():
            on = episode_onsets(cl, ts, thr=thr)
            for t in on:
                ev.append((mk, int(t)))
        out[lab] = pd.DataFrame(ev, columns=['market', 'onset'])
    return out, per


def main():
    d = pd.read_pickle(os.path.join(BASE, 'dataset.pkl'))
    bars = C.load_bars()
    d['dt'] = pd.to_datetime(d.ts, unit='s') + KST
    ev, per = census(bars)
    t0, t1 = d.ts.min(), d.ts.max()
    rep = {}
    for lab, e in ev.items():
        e['dt'] = pd.to_datetime(e.onset, unit='s') + KST
        inwin = e[(e.onset >= t0) & (e.onset <= t1)]
        isd = inwin[inwin.onset < SPLIT]
        oos = inwin[inwin.onset >= SPLIT]
        print(lab, 'all windows', len(e), '| in micro window', len(inwin),
              'IS', len(isd), 'OOS', len(oos), '| markets', inwin.market.nunique())
        print('   top markets:', inwin.market.value_counts().head(6).to_dict())
        rep[lab] = dict(all=len(e), in_window=len(inwin), is_n=len(isd), oos_n=len(oos),
                        markets=inwin.market.value_counts().to_dict(),
                        by_hour=inwin.groupby(inwin.dt.dt.strftime('%m-%d %H')).size().to_dict())
        e.to_pickle(os.path.join(BASE, f'episodes_{lab}.pkl'))

    # ---- event-aligned comparison on the snapshot just before onset
    def aligned(lab, max_gap=900):
        e = ev[lab]
        onsets = {}
        for mk, t in zip(e.market.values, e.onset.values):
            onsets.setdefault(mk, []).append(t)
        rows = []
        for mk, arr in onsets.items():
            arr = np.array(sorted(arr))
            dd = d[d.market == mk]
            for t in arr:
                cand = dd[(dd.ts <= t) & (dd.ts >= t - max_gap)]
                if len(cand) == 0:
                    continue
                r = cand.iloc[np.argmax(cand.ts.values)]
                rows.append((mk, t, int(r.ts)))
        return pd.DataFrame(rows, columns=['market', 'onset', 'ts'])

    FEATS = ['cs_log_bar5', 'cs_buy_ratio', 'cs_depth_imb', 'cs_size5_imb', 'cs_netbuy_norm',
             'cs_log_spread', 'cs_log_bid_depth', 'cs_conc_diff', 'log_bar5', 'buy_ratio',
             'depth_imb', 'size5_imb', 'netbuy_norm', 'spread_bp', 'log_n_trades', 'tick_span_s',
             'log_bid_depth', 'conc_diff', 'z_log_bar5', 'z_buy_ratio', 'z_depth_imb',
             'z_netbuy_norm', 'd_log_bar5', 'd_buy_ratio', 'd_depth_imb', 'd_netbuy_norm',
             'd_size5_imb', 'ret_5m', 'ret_15m', 'ret_30m', 'ret_60m', 'rel_ret_15m', 'rel_ret_30m',
             'vol_30m', 'vol_5m', 'turn_accel', 'log_turn_30m', 'log_turn_24h', 'pos_24h',
             'dist_hi24', 'log_px', 'nbar_30m', 'nbar_5m', 'stale_s', 'breadth_bar5', 'breadth_buy']

    al = {}
    for lab in ['e3', 'e5']:
        a = aligned(lab)
        a['dt'] = pd.to_datetime(a.ts, unit='s') + KST
        a.to_pickle(os.path.join(BASE, f'aligned_{lab}.pkl'))
        al[lab] = a

    base = d[d.fmax.notna() & ~d.is_stable].copy()
    res = {}
    for lab in ['e3', 'e5']:
        a = al[lab]
        a_is = a[a.ts < SPLIT - 3600]
        onsets_by_mkt = {mk: np.sort(g.ts.values) for mk, g in a.groupby('market')}
        # control: same market, >= 60min from any onset of the corresponding label, IS only
        cells = []
        for mk, g in base[base.ts < SPLIT - 3600].groupby('market'):
            on = onsets_by_mkt.get(mk)
            if on is None or len(on) == 0:
                continue
            ts = g.ts.values
            dist = np.min(np.abs(ts[:, None] - on[None, :]), axis=1)
            c = g[dist >= NEAR]
            cells.append(c)
        ctrl = pd.concat(cells) if cells else base.iloc[0:0]
        ev_rows = base.merge(a_is[['market', 'ts']], on=['market', 'ts'], how='inner')
        print(f'\n== {lab}: pre-onset snapshots IS {len(ev_rows)} (markets {ev_rows.market.nunique()}), controls {len(ctrl)}')
        rows = []
        for f in FEATS:
            x1 = ev_rows[f].values; x0 = ctrl[f].values
            m1 = np.isfinite(x1); m0 = np.isfinite(x0)
            if m1.sum() < 10 or m0.sum() < 50:
                continue
            r = pd.Series(np.concatenate([x1[m1], x0[m0]])).rank().values
            n1, n0 = m1.sum(), m0.sum()
            auc = (r[:n1].sum() - n1 * (n1 + 1) / 2) / (n1 * n0)
            rows.append((f, auc, np.median(x1[m1]), np.median(x0[m0]), n1, n0,
                         float(np.mean(x1[m1] > np.median(x0[m0])))))
        rr = pd.DataFrame(rows, columns=['feat', 'auc', 'med_ev', 'med_ctrl', 'n_ev', 'n_ctrl', 'frac_above_ctrl_med'])
        rr['d'] = rr.auc - 0.5
        rr = rr.sort_values('d', key=lambda s: s.abs(), ascending=False)
        print(rr.round(3).head(25).to_string())
        res[lab] = dict(n_ev=len(ev_rows), n_ctrl=len(ctrl), auc=rr.set_index('feat').auc.round(4).to_dict())
    json.dump({'census': rep, 'aligned': res}, open(os.path.join(BASE, 'step1_summary.json'), 'w'),
              ensure_ascii=False, indent=1, default=str)


if __name__ == '__main__':
    main()
