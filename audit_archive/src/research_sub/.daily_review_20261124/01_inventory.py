import sqlite3, json, os

WS = '<WORKSPACE>'
DBS = {
    'UP': f'{WS}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db',
    'KR': f'{WS}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db',
    'US': f'{WS}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db',
}
out = {}
for k, p in DBS.items():
    con = sqlite3.connect(f'file:{p}?mode=ro', uri=True)
    con.execute('PRAGMA query_only=ON')
    cols = [r[1] for r in con.execute('PRAGMA table_info(candles_1m)')]
    symcol = 'market' if k == 'UP' else 'symbol'
    cnt = con.execute('select count(*) from candles_1m').fetchone()[0]
    sym = con.execute(f'select count(distinct {symcol}) from candles_1m').fetchone()[0]
    mn, mx = con.execute('select min(ts_kst), max(ts_kst) from candles_1m').fetchone()
    fetch = list(con.execute('select status, count(*) from fetch_log group by 1'))
    out[k] = dict(path=p, cols=cols, rows=cnt, symbols=sym, min_kst=mn, max_kst=mx,
                  fetch_status=fetch, size_mb=round(os.path.getsize(p)/1048576, 1))
    con.close()
print(json.dumps(out, ensure_ascii=False, indent=1))
