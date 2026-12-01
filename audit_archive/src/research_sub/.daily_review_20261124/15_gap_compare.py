import sqlite3, json
WS='<WORKSPACE>'
UP=f'{WS}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db'
US=f'{WS}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db'
def q(p,s):
    con=sqlite3.connect(f'file:{p}?mode=ro',uri=True); r=con.execute(s).fetchall(); con.close(); return r
print('UP 11-23 01~03:', q(UP,"select substr(ts_kst,1,13) h,count(*) from candles_1m where ts_kst>='2026-11-23T01:00:00' and ts_kst<'2026-11-23T04:00:00' group by 1 order by 1"))
print('UP 11-22 01~03:', q(UP,"select substr(ts_kst,1,13) h,count(*) from candles_1m where ts_kst>='2026-11-22T01:00:00' and ts_kst<'2026-11-22T04:00:00' group by 1 order by 1"))
print('UP 11-24 01~04:', q(UP,"select substr(ts_kst,1,13) h,count(*) from candles_1m where ts_kst>='2026-11-24T01:00:00' and ts_kst<'2026-11-24T04:00:00' group by 1 order by 1"))
print('US 11-23 01~03:', q(US,"select substr(ts_kst,1,13) h,count(*) from candles_1m where ts_kst>='2026-11-23T01:00:00' and ts_kst<'2026-11-23T04:00:00' group by 1 order by 1"))
print('US 11-24 hourly:', q(US,"select substr(ts_kst,1,13) h,count(*) from candles_1m where ts_kst>='2026-11-23T23:00:00' group by 1 order by 1"))
print('UP 11-24 00~04 symbol coverage:', q(UP,"select substr(ts_kst,1,13) h,count(distinct market) from candles_1m where ts_kst>='2026-11-24T00:00:00' group by 1 order by 1"))
print('US 11-24 00~04 symbol coverage:', q(US,"select substr(ts_kst,1,13) h,count(distinct symbol) from candles_1m where ts_kst>='2026-11-24T00:00:00' group by 1 order by 1"))
