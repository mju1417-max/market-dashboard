"""P107 final numbers: one pass that recomputes every number used in the report/JSON."""
import os, json
import numpy as np
import pandas as pd
import common as C
from step1_census import census, episode_onsets
from step3_excess import auc
from step5_final import load as load_f, factory, select_trades, boot_ci, SPLIT, PURGE, FEE_BP

BASE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(BASE, 'final_numbers.json')


def main():
    d = load_f()
    d['dt'] = pd.to_datetime(d.ts, unit='s') + pd.Timedelta(hours=9)
    bars = C.load_bars()
    micro = C.load_micro()
    R = {}

    # ---------- 1. sample
    both5 = micro[micro.bid_size5.notna()].ts.nunique()
    R['sample'] = dict(
        extraction_kst=pd.Timestamp.now(tz='Asia/Seoul').strftime('%Y-%m-%d %H:%M:%S'),
        micro_first=pd.to_datetime(micro.ts.min(), unit='s').tz_localize('UTC').tz_convert('Asia/Seoul').strftime('%Y-%m-%d %H:%M'),
        micro_last=pd.to_datetime(micro.ts.max(), unit='s').tz_localize('UTC').tz_convert('Asia/Seoul').strftime('%Y-%m-%d %H:%M'),
        buckets=int(micro.ts.nunique()), rows=int(len(micro)), markets=int(micro.market.nunique()),
        buckets_both5=int(both5), rows_both5=int(micro.bid_size5.notna().sum()),
        rows_both5_first=pd.to_datetime(micro.loc[micro.bid_size5.notna(), 'ts'].min(), unit='s').tz_localize('UTC').tz_convert('Asia/Seoul').strftime('%Y-%m-%d %H:%M'),
        tick_rows=int(micro.buy_ratio_bp.notna().sum()),
        candle_bars_in_window=int(((bars.bar_ts >= micro.ts.min()) & (bars.bar_ts <= micro.ts.max())).sum()),
        gap_hours=7.8,
        is_split_kst=pd.Timestamp(SPLIT, unit='s', tz='UTC').tz_convert('Asia/Seoul').strftime('%Y-%m-%d %H:%M'),
        fresh300_rows=int((d.stale_s <= 300).sum()), fresh120_rows=int((d.stale_s <= 120).sum()),
        stale_median_s=int(d.stale_s.median()),
    )

    # ---------- 2. census
    ev, per = census(bars)
    t0, t1 = micro.ts.min(), micro.ts.max()
    cen = {}
    for lab, e in ev.items():
        e = e.copy()
        inwin = e[(e.onset >= t0) & (e.onset <= t1)]
        cen[lab] = dict(all=len(e), in_window=len(inwin),
                        is_n=int((inwin.onset < SPLIT).sum()), oos_n=int((inwin.onset >= SPLIT).sum()),
                        markets=inwin.market.value_counts().to_dict(),
                        top_markets=inwin.market.value_counts().head(8).to_dict())
        e.to_pickle(os.path.join(BASE, f'episodes_{lab}.pkl'))
    R['census'] = cen

    # unique pre-onset snapshots
    def aligned(lab, max_gap=900):
        onsets = {}
        for mk, t in zip(ev[lab].market.values, ev[lab].onset.values):
            onsets.setdefault(mk, []).append(t)
        rows = []
        for mk, arr in onsets.items():
            dd = d[d.market == mk]
            for t in np.array(sorted(arr)):
                cand = dd[(dd.ts <= t) & (dd.ts >= t - max_gap)]
                if len(cand):
                    r = cand.iloc[np.argmax(cand.ts.values)]
                    rows.append((mk, int(t), int(r.ts)))
        return pd.DataFrame(rows, columns=['market', 'onset', 'ts'])
    al = {lab: aligned(lab) for lab in ['e3', 'e5']}
    for lab, a in al.items():
        a.to_pickle(os.path.join(BASE, f'aligned_{lab}.pkl'))
    R['aligned'] = {k: dict(n=len(v), n_is=int((v.ts < SPLIT - 3600).sum()), n_oos=int((v.ts >= SPLIT).sum()),
                            markets=int(v.market.nunique())) for k, v in al.items()}

    # ---------- 3. signature: pre-onset vs control
    FEATS = ['nbar_30m', 'log_n_trades', 'log_turn_30m', 'vol_30m', 'tick_span_s', 'stale_s',
             'dist_hi24', 'pos_24h', 'log_px', 'log_bid_depth', 'cs_log_bid_depth', 'cs_log_bar5',
             'log_bar5', 'cs_buy_ratio', 'buy_ratio', 'netbuy_norm', 'cs_size5_imb', 'size5_imb',
             'spread_bp', 'ret_5m', 'ret_15m', 'ret_30m', 'ret_60m', 'rel_ret_15m', 'z_buy_ratio',
             'd_buy_ratio', 'turn_accel', 'breadth_buy', 'tick_span_s']
    sig = {}
    base = d[d.fmax.notna()]
    for lab in ['e3', 'e5']:
        a = al[lab]
        onsets_by = {mk: np.sort(g.ts.values) for mk, g in a.groupby('market')}
        cells = []
        for mk, g in base.groupby('market'):
            on = onsets_by.get(mk)
            if on is None or not len(on):
                continue
            dist = np.min(np.abs(g.ts.values[:, None] - on[None, :]), axis=1)
            cells.append(g[dist >= 3600])
        ctrl = pd.concat(cells) if cells else base.iloc[0:0]
        evr = base.merge(a[['market', 'ts']], on=['market', 'ts'], how='inner')
        tab = {}
        for f in FEATS:
            x1, x0 = evr[f].values, ctrl[f].values
            m1, m0 = np.isfinite(x1), np.isfinite(x0)
            if m1.sum() < 8 or m0.sum() < 50:
                continue
            r = pd.Series(np.concatenate([x1[m1], x0[m0]])).rank().values
            n1, n0 = m1.sum(), m0.sum()
            auc_v = (r[:n1].sum() - n1 * (n1 + 1) / 2) / (n1 * n0)
            tab[f] = dict(auc=round(float(auc_v), 3), med_ev=float(np.nanmedian(x1[m1])),
                          med_ctrl=float(np.nanmedian(x0[m0])), n_ev=int(n1))
        sig[lab] = dict(n_ev=int(len(evr)), n_ctrl=int(len(ctrl)),
                        feats=dict(sorted(tab.items(), key=lambda kv: -abs(kv[1]['auc'] - 0.5))))
    R['signature'] = sig

    # ---------- 4. lift table for a few interpretable conditions (full / IS / OOS)
    isd = d[d.seg == 'IS']
    q = lambda f, p: float(isd[f].quantile(p))
    E = {'vol80': q('vol_30m', .8), 'vol70': q('vol_30m', .7), 'nt80': q('log_n_trades', .8),
         'nt70': q('log_n_trades', .7), 'nbar80': q('nbar_30m', .8), 'nbar50': q('nbar_30m', .5),
         'dist30': q('dist_hi24', .3), 'dist10': q('dist_hi24', .1), 'sp70': q('spread_bp', .7),
         'bar80': q('cs_log_bar5', .8), 'bu80': q('cs_buy_ratio', .8)}
    conds = {
        'ALL (기준선)': lambda x: x.ts > 0,
        f"활동량 상위20% (nbar≥{E['nbar80']:.0f})": lambda x: x.nbar_30m >= E['nbar80'],
        '변동성 상위20%': lambda x: x.vol_30m >= E['vol80'],
        '체결건수 상위20%': lambda x: x.log_n_trades >= E['nt80'],
        '24h고가 -3% 이하': lambda x: x.dist_hi24 <= E['dist30'],
        '24h고가 -10% 이상 아래': lambda x: x.dist_hi24 <= E['dist10'],
        '활동량20% + 스프레드 하위70%': lambda x: (x.nbar_30m >= E['nbar80']) & (x.spread_bp <= E['sp70']),
        '변동성20% + 체결건수20%': lambda x: (x.vol_30m >= E['vol80']) & (x.log_n_trades >= E['nt80']),
        '24h고가-10% & 변동성70%': lambda x: (x.dist_hi24 <= E['dist10']) & (x.vol_30m >= E['vol70']),
        '매수벽 상위20%': lambda x: x.cs_log_bar5 >= E['bar80'],
        '체결매수우위 상위20%': lambda x: x.cs_buy_ratio >= E['bu80'],
    }
    lift = {}
    for nm, f in conds.items():
        m = d.stale_s <= 300
        row = {}
        for seg in ['IS', 'OOS', 'ALL']:
            s = d[m & f(d)] if seg == 'ALL' else d[m & f(d) & (d.seg == seg)]
            row[seg] = dict(n=int(len(s)),
                            up3_60=float((s.fmax_3600 >= 0.03).mean()),
                            up5_60=float((s.fmax_3600 >= 0.05).mean()),
                            up3_30=float((s.fmax_1800 >= 0.03).mean()),
                            dn3_60=float((s.fmin_3600 <= -0.03).mean()),
                            fmax60=float(s.fmax_3600.mean()), fend60=float(s.fend_3600.mean()),
                            cost_bp=float((s.spread_bp.fillna(50) + FEE_BP).mean()))
        lift[nm] = row
    R['lift'] = dict(edges=E, table=lift)

    # ---------- 5. robustness: fully verifiable entry (stale<=120)
    sub = d[(d.stale_s <= 120) & d.fmax_3600.notna()]
    R['robust_fresh120'] = {seg: dict(n=int(len(s)),
                                      up3=float((s.fmax_3600 >= 0.03).mean()),
                                      hi_act_up3=float((s[s.vol_30m >= s.vol_30m.quantile(.8)].fmax_3600 >= 0.03).mean()),
                                      hi_act_fend=float(s[s.vol_30m >= s.vol_30m.quantile(.8)].fend_3600.mean()),
                                      fend=float(s.fend_3600.mean()))
                            for seg, s in [(k, v) for k, v in sub.groupby('seg')] if seg in ('IS', 'OOS')}

    json.dump(R, open(OUT, 'w'), ensure_ascii=False, indent=1, default=str)
    print(json.dumps({k: (v if k in ('sample', 'census', 'aligned', 'robust_fresh120') else '...') for k, v in R.items()},
                     ensure_ascii=False, indent=1, default=str))


if __name__ == '__main__':
    main()
