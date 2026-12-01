"""운영 DB 키(종목, epoch) 내보내기 — 아카이브와 중복 제거 계산용. 쓰기 없음(원천 mode=ro)."""
import sqlite3, gzip, csv
import pandas as pd

WS='<WORKSPACE>'
def export(path, keycol, out):
    con=sqlite3.connect(f'file:{path}?mode=ro',uri=True); con.execute('PRAGMA query_only=ON')
    cur=con.execute(f'select {keycol}, ts_kst from candles_1m')
    n=0
    with gzip.open(out,'wt',newline='') as f:
        w=csv.writer(f)
        w.writerow(['sym','epoch'])
        for sym,ts in cur:
            ep=int(pd.Timestamp(str(ts)[:19], tz='Asia/Seoul').timestamp())
            w.writerow([sym,ep]); n+=1
    con.close()
    print(out,n)

export(f'{WS}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db','market',f'{WS}/research/.daily_review_20261124/keys_UP.csv.gz')
export(f'{WS}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db','symbol',f'{WS}/research/.daily_review_20261124/keys_US.csv.gz')
