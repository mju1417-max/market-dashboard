"""Build the P107 cross-section dataset (features at t_judge + forward labels)."""
import os, sys
import numpy as np
import pandas as pd
import common as C
from labels import labels_multi

BASE = os.path.dirname(os.path.abspath(__file__))
HORIZON = 1800   # 30 min forward


def build(micro=None, bars=None, judges=None, horizon=HORIZON, tp=0.03, sl=-0.015):
    if micro is None:
        micro = C.load_micro()
    if bars is None:
        bars = C.load_bars()
    m = C.micro_features(micro)
    if judges is not None:
        m = m[m.ts.isin(judges)].reset_index(drop=True)
    m['judge'] = m['ts'] + 60
    keys = m[['market', 'judge']].copy()
    cf = C.candle_features(keys, bars)
    keys['px'] = cf['px'].values
    lab = labels_multi(keys, bars)
    out = pd.concat([m.reset_index(drop=True), cf.reset_index(drop=True), lab.reset_index(drop=True)], axis=1)
    return out


def add_market_state(df):
    """Market-wide / BTC state at each judge time (uses same candle features)."""
    # BTC & market aggregates from the row-level features already computed
    btc = df[df.market == 'KRW-BTC'][['ts', 'ret_15m', 'ret_30m', 'ret_60m']].rename(
        columns={'ret_15m': 'btc_ret_15m', 'ret_30m': 'btc_ret_30m', 'ret_60m': 'btc_ret_60m'})
    df = df.merge(btc, on='ts', how='left')
    g = df.groupby('ts')
    df['mkt_ret_15m'] = g['ret_15m'].transform('median')
    df['mkt_ret_30m'] = g['ret_30m'].transform('median')
    df['mkt_breadth_up'] = g['ret_15m'].transform(lambda s: (s > 0).mean())
    df['mkt_vol_med'] = g['vol_30m'].transform('median')
    df['mkt_turn_med'] = g['turn_30m'].transform('median')
    df['rel_ret_15m'] = df['ret_15m'] - df['mkt_ret_15m']
    df['rel_ret_30m'] = df['ret_30m'] - df['mkt_ret_30m']
    df['vol_ratio_30_60'] = df['vol_5m'] / df['vol_30m'].replace(0, np.nan)
    df['turn_accel'] = df['turn_5m'] / (df['turn_30m'] / 6.0).replace(0, np.nan)
    df['pos_24h'] = (df['px'] - df['lo_24h']) / (df['hi_24h'] - df['lo_24h']).replace(0, np.nan)
    df['dist_hi24'] = df['px'] / df['hi_24h'] - 1.0
    df['log_px'] = np.log(df['px'].clip(lower=1e-9))
    df['log_turn_30m'] = np.log1p(df['turn_30m'].fillna(0))
    df['log_turn_24h'] = np.log1p(df['turn_24h'].fillna(0))
    return df


if __name__ == '__main__':
    df = build()
    df = add_market_state(df)
    df['is_stable'] = df.market.isin(C.STABLE)
    df['fmax'] = df['fmax_1800']
    df['fmin'] = df['fmin_1800']
    df['fend'] = df['fend_1800']
    df['rule_ret'] = df['rule_1800_3_1']
    df['nbar_fwd'] = df['nbar_1800']
    df.to_pickle(os.path.join(BASE, 'dataset.pkl'))
    print('rows', len(df), 'buckets', df.ts.nunique(), 'markets', df.market.nunique())
    print('px notna', df.px.notna().sum(), 'fmax notna', df.fmax.notna().sum())
    print('stale_s pct', np.nanpercentile(df.stale_s, [10, 50, 90, 99]))
    print('events fmax>=3%', (df.fmax >= 0.03).sum(), '>=5%', (df.fmax >= 0.05).sum())
    for H in [900,1800,3600,7200]:
        print(H, 'rows', df[f'fmax_{H}'].notna().sum(), 'y3', round((df[f'fmax_{H}']>=0.03).mean(),4), 'y5', round((df[f'fmax_{H}']>=0.05).mean(),4))
