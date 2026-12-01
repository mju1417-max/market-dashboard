import sqlite3, json
WS='<WORKSPACE>'
S={'UP':(f'{WS}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db','market'),
   'KR':(f'{WS}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db','symbol'),
   'US':(f'{WS}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db','symbol')}
for m,(p,k) in S.items():
    con=sqlite3.connect(f'file:{p}?mode=ro',uri=True); con.execute('PRAGMA query_only=ON')
    a=con.execute("select count(*),count(distinct %s) from candles_1m where ts_kst>='2026-11-23T04:00:00' and ts_kst<'2026-11-24T00:00:00'"%k).fetchone()
    b=con.execute("select count(*),count(distinct %s) from candles_1m where ts_kst>='2026-11-24T00:00:00' and ts_kst<'2026-11-24T04:00:00'"%k).fetchone()
    tot=con.execute("select count(*) from candles_1m where ts_kst>='2026-11-23T04:00:00' and ts_kst<'2026-11-24T04:00:00'").fetchone()[0]
    print(m,'11-23 04~24:',a,'11-24 00~04:',b,'window total',tot)
    con.close()
