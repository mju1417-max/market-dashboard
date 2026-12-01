"""P107 prep: build look-ahead-safe cross-section dataset from upbit_micro.db + upbit_1m.db.

Read-only access to operating DBs (copies in memory / pandas). Writes only under research/.p107_micro/.
"""
import sqlite3, os, sys, json
import numpy as np
import pandas as pd

BASE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(BASE, '..', '..', 'scheduled-actions', '📈-업비트-모의투자-분석', 'state')
MICRO = f"file:{os.path.join(STATE,'upbit_micro.db')}?mode=ro"
C1M = f"file:{os.path.join(STATE,'upbit_1m.db')}?mode=ro"

def con(uri):
    c = sqlite3.connect(uri, uri=True)
    c.execute('pragma temp_store=MEMORY')
    return c

def load_micro():
    c = con(MICRO)
    m = pd.read_sql_query('select * from micro_5m', c)
    runs = pd.read_sql_query('select run_ts, bucket_ts, elapsed_ms, n_ob, n_tick_ok from micro_runs', c)
    c.close()
    # snapshot availability: conservative upper bound = bucket minute + 60s (run_ts-bucket_ts max 58s observed)
    m['avail'] = m['ts'] + 60
    return m, runs

def load_candles():
    c = con(C1M)
    q = ("select market, ts_utc, open, high, low, close, volume, trade_price from candles_1m "
         "where ts_utc >= '2026-11-26T00:00:00'")
    k = pd.read_sql_query(q, c)
    r = pd.read_sql_query('select market, bar_ts, received_at from bar_receipts', c)
    c.close()
    k['bar_ts'] = (pd.to_datetime(k.ts_utc) - pd.Timestamp('1970-01-01')) // pd.Timedelta('1s')
    k['bar_ts'] = k['bar_ts'].astype('int64')
    k = k.merge(r, on=['market', 'bar_ts'], how='left')
    # fallback availability when no receipt row: bar close + 90s (conservative)
    k['avail'] = np.where(k.received_at.notna(), k.received_at, k.bar_ts + 60 + 90)
    return k

if __name__ == '__main__':
    m, runs = load_micro()
    k = load_candles()
    print('micro rows', len(m), 'candles rows', len(k))
    print('micro buckets', m.ts.nunique(), 'markets', m.market.nunique())
    span = m.ts.max() - m.ts.min()
    print('span hours', span / 3600)
    for c in ['bid_size5', 'ask_size5', 'ask_depth5_krw', 'buy_ratio_bp']:
        print(c, m[c].notna().sum(), 'buckets with any', m.loc[m[c].notna(), 'ts'].nunique())
    print('candle markets', k.market.nunique())
    cov = k[(k.ts_utc >= '2026-11-27T11:40:00')].groupby('market').size().sort_values()
    print(cov.describe().round(1).to_string())
    print('markets >=1500 bars in window:', (cov >= 1500).sum(), '>=1000:', (cov >= 1000).sum(), '>=700:', (cov >= 700).sum())
    k.to_pickle(os.path.join(BASE, 'candles.pkl'))
    m.to_pickle(os.path.join(BASE, 'micro.pkl'))
    runs.to_pickle(os.path.join(BASE, 'runs.pkl'))
