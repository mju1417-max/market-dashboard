"""US 아카이브 키 내보내기 + 중복 제거(duckdb)."""
import sqlite3, gzip, csv, duckdb, json
WS='<WORKSPACE>'; D=f'{WS}/research/.daily_review_20261124'
ARC=f'{WS}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/us_1m_full_20261109_20261124.db'
con=sqlite3.connect(f'file:{ARC}?mode=ro',uri=True); con.execute('PRAGMA query_only=ON')
n=0
with gzip.open(f'{D}/keys_US_arc.csv.gz','wt',newline='') as f:
    w=csv.writer(f); w.writerow(['sym','epoch'])
    for sym,ts in con.execute('select symbol, ts_utc from candles_1m'):
        w.writerow([sym,int(ts)]); n+=1
con.close()
print('archive keys', n)

d=duckdb.connect(); d.execute('PRAGMA threads=4')
d.execute(f"create or replace view a as select * from read_csv_auto('{D}/keys_US_arc.csv.gz')")
d.execute(f"create or replace view m as select * from read_csv_auto('{D}/keys_US.csv.gz')")
ov=d.execute("select count(*) from a join m using(sym, epoch)").fetchone()[0]
print('overlap', ov)
print('archive total', d.execute("select count(*), count(distinct sym) from a").fetchone())
print('main total', d.execute("select count(*), count(distinct sym) from m").fetchone())
json.dump(dict(archive_total=n, overlap=ov, main_total=d.execute("select count(*) from m").fetchone()[0]),
          open(f'{D}/us_dedupe.json','w'), ensure_ascii=False, indent=1)
