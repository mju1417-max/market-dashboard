"""아카이브 중복 제거 + 90일 UP 급등사건 집계 (duckdb, 읽기 전용)."""
import duckdb, json
from collections import defaultdict
WS='<WORKSPACE>'
D=f'{WS}/research/.daily_review_20261124'
ARC=f'{WS}/research/.p64_long_data/bars/*.parquet'
con=duckdb.connect()
con.execute("PRAGMA threads=4")
out={}

con.execute(f"create or replace view upmain as select * from read_csv_auto('{D}/keys_UP.csv.gz')")
print('UP main keys', con.execute("select count(*), count(distinct sym) from upmain").fetchone())
ov=con.execute(f"select count(*) from upmain m join read_parquet('{ARC}') a on a.market=m.sym and a.ts=m.epoch").fetchone()[0]
tot=con.execute(f"select count(*), count(distinct market), min(ts), max(ts) from read_parquet('{ARC}')").fetchone()
print('UP archive', tot, 'overlap', ov)
out['UP_archive']=dict(bars=tot[0], symbols=tot[1], min_epoch=tot[2], max_epoch=tot[3], overlap_with_main=ov)

con.execute(f"""
create or replace table up_surge as
select market, ts, close,
       max(high) over (partition by market order by ts rows between 1 following and 30 following) as fmax
from read_parquet('{ARC}')
""")
ev=con.execute("select market, ts from up_surge where fmax is not null and close>0 and fmax/close-1 >= 0.05 order by market, ts").fetchall()
by=defaultdict(list)
for m,t in ev: by[m].append(t)
uniq=0
for m,ts in by.items():
    last=-10**12
    for t in ts:
        if t-last>1800:
            uniq+=1; last=t
out['UP_archive'].update(surge_raw_hit_bars=len(ev), surge_events_dedup=uniq, surge_symbols=len(by))
print('UP archive surge raw', len(ev), 'unique', uniq, 'symbols', len(by))
per=con.execute(f"select strftime(to_timestamp(ts) + interval 9 hour, '%Y-%m-%d') d, count(*) bars from read_parquet('{ARC}') group by 1 order by 1").fetchall()
out['UP_archive']['per_day']={d:int(n) for d,n in per}
json.dump(out, open(f'{D}/archive_dedupe.json','w'), ensure_ascii=False, indent=1)
print('saved')
