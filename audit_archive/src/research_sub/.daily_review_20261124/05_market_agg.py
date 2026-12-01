"""3시장 1분봉 누적·최근24시간 급등(+5%/30분) 사건 집계 — 읽기 전용.
출력: research/.daily_review_20261124/market_agg.json
"""
import sqlite3, json, time, sys
import numpy as np
import pandas as pd

WS = '<WORKSPACE>'
W = 30            # 급등 판정 창(분) — surge_miner.W_SURGE
TH = 0.05         # +5%
DAY0 = '2026-11-23T04:00:00'   # 최근 24시간 시작(KST)
DAY1 = '2026-11-24T04:00:00'   # 끝(exclusive)
YDAY = '2026-11-23'            # 어제(부검 대상)

SOURCES = [
    ('UP', 'main', f'{WS}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db', 'market'),
    ('KR', 'main', f'{WS}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db', 'symbol'),
    ('US', 'main', f'{WS}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db', 'symbol'),
    ('US', 'archive', f'{WS}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/us_1m_full_20261109_20261124.db', 'symbol'),
]

def load(path, symcol):
    con = sqlite3.connect(f'file:{path}?mode=ro', uri=True)
    con.execute('PRAGMA query_only=ON')
    q = f'select {symcol}, ts_kst, open, high, low, close, volume from candles_1m order by {symcol}, ts_kst'
    df = pd.read_sql_query(q, con)
    con.close()
    df.columns = ['sym', 'ts', 'open', 'high', 'low', 'close', 'vol']
    df['ts'] = df['ts'].astype(str).str.slice(0, 19)
    return df

def surge_events(g):
    """symbol별 forward-30분 고점 기준 +5% 사건. 반환: (이벤트시작 마스크, rise_pct, fmax)"""
    h = g['high'].to_numpy(dtype=float)
    c = g['close'].to_numpy(dtype=float)
    n = len(h)
    if n < 2:
        return np.zeros(n, bool), np.zeros(n), np.zeros(n)
    rev = h[::-1]
    fmax = pd.Series(rev).rolling(W + 1, min_periods=1).max().to_numpy()[::-1]
    with np.errstate(divide='ignore', invalid='ignore'):
        rise = np.where(c > 0, fmax / c - 1.0, np.nan)
    hit = np.isfinite(rise) & (rise >= TH)
    # 이벤트 시작만 남긴다(직전 30봉 내 사건이 있으면 같은 사건의 연속)
    out = np.zeros(n, bool)
    last = -10**9
    for i in np.flatnonzero(hit):
        if i - last > W:
            out[i] = True
        last = i
    return out, rise, fmax

def process(mkt, tag, path, symcol):
    t0 = time.time()
    df = load(path, symcol)
    print(f'[{mkt}/{tag}] loaded {len(df):,} rows {time.time()-t0:.1f}s', flush=True)
    df['date'] = df['ts'].str.slice(0, 10)
    res = dict(market=mkt, tag=tag, bars=int(len(df)), symbols=int(df['sym'].nunique()),
               min_ts=df['ts'].min(), max_ts=df['ts'].max(),
               dates=[df['ts'].min()[:10], df['ts'].max()[:10]])
    ev_rows = []
    ev_mask = np.zeros(len(df), bool)
    rise_all = np.zeros(len(df))
    # 종목 단위 벡터 연산
    idx_groups = df.groupby('sym', sort=False).indices
    for sym, idx in idx_groups.items():
        g = df.iloc[idx]
        m, rise, fmax = surge_events(g)
        ev_mask[idx] = m
        rise_all[idx] = rise
    df['surge'] = ev_mask
    df['rise30'] = rise_all
    res['surge_events_total'] = int(df['surge'].sum())
    res['surge_rate_pct_of_bars'] = round(float(df['surge'].mean() * 100), 3)
    res['surge_symbols_total'] = int(df.loc[df['surge'], 'sym'].nunique())
    # 일자별
    per_day = df.groupby('date').agg(bars=('ts', 'size'), syms=('sym', 'nunique'),
                                     surge=('surge', 'sum')).reset_index()
    res['per_day'] = per_day.tail(12).to_dict('records')
    # 최근 24시간
    w = df[(df['ts'] >= DAY0) & (df['ts'] < DAY1)]
    res['last24h'] = dict(bars=int(len(w)), symbols=int(w['sym'].nunique()),
                          surge_events=int(w['surge'].sum()),
                          surge_symbols=int(w.loc[w['surge'], 'sym'].nunique()),
                          bars_by_market_date=w.groupby('date').size().to_dict())
    # 어제(2026-11-23) TOP 10 — 같은 종목 내 최대 30분 상승률
    y = df[df['date'] == YDAY]
    if len(y):
        top = (y.groupby('sym').agg(max_rise=('rise30', 'max'), bars=('ts', 'size'))
                 .sort_values('max_rise', ascending=False).head(15).reset_index())
        rows = []
        for r in top.itertuples():
            gg = y[y['sym'] == r.sym]
            i = int(np.nanargmax(gg['rise30'].to_numpy()))
            b = gg.iloc[i]
            rows.append(dict(symbol=r.sym, max_rise_pct=round(float(r.max_rise) * 100, 2),
                             event_ts=str(b['ts']), close=float(b['close']),
                             open_day=float(gg['open'].iloc[0]),
                             close_day=float(gg['close'].iloc[-1]),
                             day_move_pct=round(float(gg['close'].iloc[-1] / gg['open'].iloc[0] - 1) * 100, 2),
                             day_high_pct=round(float(gg['high'].max() / gg['open'].iloc[0] - 1) * 100, 2),
                             bars=int(r.bars), vol_krw=float((gg['close'] * gg['vol']).sum())))
        res['yesterday_top'] = rows
        res['yesterday'] = dict(bars=int(len(y)), symbols=int(y['sym'].nunique()),
                                surge_events=int(y['surge'].sum()))
    print(f'[{mkt}/{tag}] done {time.time()-t0:.1f}s  events={res["surge_events_total"]:,}', flush=True)
    return res

out = []
for mkt, tag, path, symcol in SOURCES:
    try:
        out.append(process(mkt, tag, path, symcol))
    except Exception as e:
        print('ERR', mkt, tag, e, flush=True)
        out.append(dict(market=mkt, tag=tag, error=str(e)))
json.dump(out, open(f'{WS}/research/.daily_review_20261124/market_agg.json', 'w'), ensure_ascii=False, indent=1)
print('saved')
