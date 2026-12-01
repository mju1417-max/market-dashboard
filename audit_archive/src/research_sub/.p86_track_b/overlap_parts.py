import sqlite3, time, json, datetime
SA="<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive"
parts=["us_1m_hist_pre20261116_20261124T150733.db","us_1m_hist_pre20261119_20261124T145053.db","us_1m_hist_pre20261120_20261125T103246.db"]
KST=datetime.timezone(datetime.timedelta(hours=9))
t0=time.time()
res={}
for i in range(len(parts)):
    con=sqlite3.connect("file:%s/%s?mode=ro&immutable=1"%(SA,parts[i]),uri=True,timeout=120)
    con.execute("pragma temp_store=memory"); con.execute("pragma cache_size=-150000")
    for j in range(i+1,len(parts)):
        con.execute("attach database ? as n",("file:%s/%s?mode=ro&immutable=1"%(SA,parts[j]),))
        n=con.execute("select count(*) from main.candles_1m x where exists(select 1 from n.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)").fetchone()[0]
        res["%s x %s"%(parts[i],parts[j])]=n
        print(parts[i][-30:],'x',parts[j][-30:],'=',n, round(time.time()-t0,1), flush=True)
        con.execute("detach database n")
    con.close()
json.dump(res,open('part_part_overlap.json','w'),ensure_ascii=False,indent=1)
print(res, 'total',sum(res.values()))
