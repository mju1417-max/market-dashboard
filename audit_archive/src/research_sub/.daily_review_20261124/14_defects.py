"""조용한 결함 증거 수집: 수집 공백, LATE 규모, 원장 불일치, 지연 분포."""
import sqlite3, json, datetime
from collections import Counter
WS='<WORKSPACE>'
def q1(path, sql, args=()):
    con=sqlite3.connect(f'file:{path}?mode=ro',uri=True); con.execute('PRAGMA query_only=ON')
    r=con.execute(sql,args).fetchall(); con.close(); return r
UP=f'{WS}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db'
US=f'{WS}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db'
KR=f'{WS}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db'
out={}
# UP 04:00~04:07 및 00:52~04:02 공백
out['UP_gap']=q1(UP,"select sum(case when ts_kst>='2026-11-24T01:00:00' and ts_kst<'2026-11-24T04:00:00' then 1 else 0 end) as gap_bars, count(*) total, max(ts_kst) from candles_1m")
out['UP_min_per_hour']=q1(UP,"select substr(ts_kst,1,13) h, count(*) from candles_1m where ts_kst>='2026-11-23T22:00:00' group by 1 order by 1")
out['US_gap']=q1(US,"select sum(case when ts_kst>='2026-11-24T01:00:00' and ts_kst<'2026-11-24T04:00:00' then 1 else 0 end), count(*), max(ts_kst) from candles_1m")
# 최초수신 NULL, 지연
out['UP_receipt_null']=q1(UP,"select sum(case when received_at is null then 1 else 0 end), count(*) from bar_receipts")
out['UP_receipt_lag']=q1(UP,"select count(*), avg(received_at-bar_ts), max(received_at-bar_ts) from bar_receipts where received_at-bar_ts>600")
# 섀도 원장 LATE/actionable
P=f'{WS}/scheduled-actions/🔬-p78-shadow-전진/state/p78_shadow.db'
out['shadow_status']=q1(P,"select market,status,count(*) from signals group by 1,2")
out['shadow_actionable']=q1(P,"select market,actionable,count(*) from signals group by 1,2")
out['shadow_late']=q1(P,"select market,min(late_sec),avg(late_sec),max(late_sec),count(*) from signals where status='LATE_RECOVERY' group by 1")
out['shadow_notify']=q1(P,"select msg_id,ts,n_signals,n_exits,n_expired,api_ok,err from notify_log order by ts")
out['shadow_ticks']=q1(P,"select market,count(*),sum(n_signals),sum(n_settled),sum(n_expired),sum(n_pending),sum(n_pattern_candidates),sum(n_scored) from ticks group by 1")
# KR db size vs 512MB
import os
out['db_sizes']={p: round(os.path.getsize(p)/1048576,1) for p in (UP,KR,US)}
o=dict(out)
o['UP_gap']=[list(map(str,x)) for x in out['UP_gap']]
o['UP_min_per_hour']=[list(map(str,x)) for x in out['UP_min_per_hour']]
o['US_gap']=[list(map(str,x)) for x in out['US_gap']]
json.dump(o, open(f'{WS}/research/.daily_review_20261124/defects.json','w'), ensure_ascii=False, indent=1)
print(json.dumps(o, ensure_ascii=False, indent=1))
