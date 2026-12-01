# 검증 스냅숏 재생성(19차): 복사 후 대량 삭제 대신 필요한 구간만 INSERT ... SELECT.
import sqlite3, time, json, sys
sys.path.insert(0,'<WORKSPACE>/research')
OP="scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
T1=1795017600; T2=1795032000; FLOOR=1794754800
KST_OFF=9*3600
def ts(e): return time.strftime('%Y-%m-%dT%H:%M:%S', time.gmtime(e))
src=sqlite3.connect(f"file:{OP}?mode=ro",uri=True)
ddl=src.execute("select sql from sqlite_master where name='candles_1m'").fetchone()[0]
for name,upto in (('snap_full',None),('snap_t1',T1),('snap_t2',T2)):
    dst=sqlite3.connect(f"research/.ar_test/{name}.db")
    dst.execute("pragma journal_mode=OFF"); dst.execute("pragma synchronous=OFF")
    dst.execute(ddl)
    q="insert into candles_1m select * from src.candles_1m where ts_utc>=? and ts_utc<=?"
    hi = ts(upto) if upto else '2099-01-01T00:00:00'
    dst.execute("attach database ? as src", (OP,))
    dst.execute(q, (ts(FLOOR), hi))
    dst.commit()
    n,mn,mx=dst.execute("select count(*),min(ts_utc),max(ts_utc) from candles_1m").fetchone()
    print(name,n,mn,mx,flush=True)
    dst.execute("detach database src"); dst.close()
marker=json.load(open('research/.ar_test/snap_meta.json'))
marker.update(dict(t1=T1,t2=T2,floor=FLOOR,op_mx=src.execute("select max(ts_utc) from candles_1m").fetchone()[0],
                   built_at=time.strftime("%Y-%m-%d %H:%M:%S")))
open('research/.ar_test/snap_meta.json','w').write(json.dumps(marker))
print('marker',marker)
