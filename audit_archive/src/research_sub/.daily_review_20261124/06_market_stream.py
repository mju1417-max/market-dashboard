"""3시장 급등(+5%/30분) 집계 — 스트리밍(메모리 안전) 읽기 전용.
출력: research/.daily_review_20261124/market_agg2.json
"""
import sqlite3, json, time
import numpy as np
from collections import defaultdict

WS = '<WORKSPACE>'
W, TH = 30, 0.05
DAY0, DAY1, YDAY = '2026-11-23T04:00:00', '2026-11-24T04:00:00', '2026-11-23'

SOURCES = [
    ('UP', 'main', f'{WS}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db', 'market'),
    ('KR', 'main', f'{WS}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db', 'symbol'),
    ('US', 'main', f'{WS}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db', 'symbol'),
    ('US', 'archive', f'{WS}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/us_1m_full_20261109_20261124.db', 'symbol'),
]


def flush_symbol(sym, rows, acc):
    """rows: list of (ts, open, high, low, close, vol)"""
    if not rows:
        return
    n = len(rows)
    ts = [r[0][:19] for r in rows]
    op = np.array([r[1] for r in rows], dtype=float)
    hi = np.array([r[2] for r in rows], dtype=float)
    lo = np.array([r[3] for r in rows], dtype=float)
    cl = np.array([r[4] for r in rows], dtype=float)
    vo = np.array([r[5] for r in rows], dtype=float)
    acc['bars'] += n
    acc['symbols'].add(sym)
    # forward 30분 고점 = max(high[i+1 .. i+30]) — surge_miner.gain30 과 동일(현재 봉 제외)
    from numpy.lib.stride_tricks import sliding_window_view
    if n >= 2:
        pad = np.concatenate([hi, np.full(W, -np.inf)])
        win = sliding_window_view(pad, W + 1)[:n][:, 1:]
        fmax = win.max(axis=1)
    else:
        fmax = hi.copy()
    with np.errstate(divide='ignore', invalid='ignore'):
        rise = np.where(cl > 0, fmax / cl - 1.0, np.nan)
    hit = np.isfinite(rise) & (rise >= TH)
    ev = np.zeros(n, bool)
    last = -10**9
    for i in np.flatnonzero(hit):
        if i - last > W:
            ev[i] = True
        last = i
    # 일자 집계
    dates = np.array([t[:10] for t in ts])
    for d in np.unique(dates):
        acc['per_day'][d]['bars'] += int((dates == d).sum())
        acc['per_day'][d]['syms'].add(sym)
        acc['per_day'][d]['surge'] += int((ev & (dates == d)).sum())
    # 최근 24시간
    tsa = np.array(ts)
    in24 = (tsa >= DAY0) & (tsa < DAY1)
    acc['h24_bars'] += int(in24.sum())
    if in24.any():
        acc['h24_syms'].add(sym)
    acc['h24_surge'] += int((ev & in24).sum())
    if (ev & in24).any():
        acc['h24_surge_syms'].add(sym)
    # 어제 TOP 후보
    y = dates == YDAY
    if y.any() and np.isfinite(rise[y]).any():
        idxs = np.flatnonzero(y)
        k = idxs[int(np.nanargmax(rise[idxs]))]
        day_open = op[idxs][0]
        acc['top'].append(dict(symbol=sym, max_rise_pct=round(float(rise[k]) * 100, 2),
                               event_ts=ts[k], close=float(cl[k]),
                               day_open=float(day_open), day_close=float(cl[idxs][-1]),
                               day_move_pct=round(float(cl[idxs][-1] / day_open - 1) * 100, 2),
                               day_high_pct=round(float(hi[idxs].max() / day_open - 1) * 100, 2),
                               bars=int(len(idxs)),
                               turnover=float(np.nansum(cl[idxs] * vo[idxs]))))
    if sym == acc.get('_first_sym'):
        pass


def process(mkt, tag, path, symcol):
    t0 = time.time()
    con = sqlite3.connect(f'file:{path}?mode=ro', uri=True)
    con.execute('PRAGMA query_only=ON')
    cur = con.execute(f'select {symcol}, ts_kst, open, high, low, close, volume from candles_1m order by {symcol}, ts_kst')
    acc = dict(bars=0, symbols=set(), per_day=defaultdict(lambda: dict(bars=0, syms=set(), surge=0)),
               h24_bars=0, h24_syms=set(), h24_surge=0, h24_surge_syms=set(), top=[])
    cur_sym, rows = None, []
    mn = mx = None
    for sym, ts, o, h, l, c, v in cur:
        ts = str(ts)[:19]
        if ts < CONFIG_FLOOR:
            continue
        if mn is None or ts < mn:
            mn = ts
        if mx is None or ts > mx:
            mx = ts
        if sym != cur_sym:
            if cur_sym is not None:
                flush_symbol(cur_sym, rows, acc)
            cur_sym, rows = sym, []
        rows.append((ts, o, h, l, c, v))
    if cur_sym is not None:
        flush_symbol(cur_sym, rows, acc)
    con.close()
    per_day = {d: dict(bars=v['bars'], syms=len(v['syms']), surge=v['surge']) for d, v in acc['per_day'].items()}
    per_day = dict(sorted(per_day.items()))
    top = sorted(acc['top'], key=lambda x: -x['max_rise_pct'])[:15]
    res = dict(market=mkt, tag=tag, bars=acc['bars'], symbols=len(acc['symbols']),
               min_ts=mn, max_ts=mx,
               per_day=per_day,
               last24h=dict(bars=acc['h24_bars'], symbols=len(acc['h24_syms']),
                            surge_events=acc['h24_surge'], surge_symbols=len(acc['h24_surge_syms'])),
               yesterday_top=top,
               elapsed_s=round(time.time() - t0, 1))
    print(f'[{mkt}/{tag}] bars={acc["bars"]:,} syms={len(acc["symbols"])} y_top={len(top)} {res["elapsed_s"]}s', flush=True)
    return res


CONFIG_FLOOR = '1970-01-01T00:00:00'
if __name__ == '__main__':
    out = []
    for mkt, tag, path, symcol in SOURCES:
        try:
            out.append(process(mkt, tag, path, symcol))
        except Exception as e:
            import traceback; traceback.print_exc()
            out.append(dict(market=mkt, tag=tag, error=repr(e)))
    json.dump(out, open(f'{WS}/research/.daily_review_20261124/market_agg2.json', 'w'), ensure_ascii=False, indent=1)
    print('def: event = max(high[t+1..t+30]) / close[t] - 1 >= 5%, 종목별 30분 쿨다운 그리디 dedupe')
    print('saved')
