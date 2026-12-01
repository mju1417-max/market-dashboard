import sqlite3, json, os, time, datetime, sys
sys.path.insert(0,'<WORKSPACE>/research')
import us_history
KST=datetime.timezone(datetime.timedelta(hours=9))
SA="<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
LIVE=SA+"/us_1m.db"
SNAP="<WORKSPACE>/research/.p86_track_b/live_snap2.db"
src=sqlite3.connect("file:%s?mode=ro"%LIVE,uri=True,timeout=120)
dst=sqlite3.connect(SNAP); src.backup(dst); dst.close(); src.close()
live=sqlite3.connect("file:%s?mode=ro"%SNAP,uri=True)
live_bars,lsize=live.execute("select count(*), (select 1) from candles_1m").fetchone()
live.close()
parts=[str(p) for p in us_history.history_files()]
sig=[[p, os.path.getsize(p), int(os.path.getmtime(p))] for p in parts]
arch=0
drop=0
con=sqlite3.connect("file:%s?mode=ro"%SNAP,uri=True,timeout=180)
for p in parts:
    con.execute("attach database ? as h",("file:%s?mode=ro"%p,))
    n=con.execute("select count(*) from h.candles_1m").fetchone()[0]
    d=con.execute("select count(*) from h.candles_1m x where exists(select 1 from main.candles_1m m where m.symbol=x.symbol and m.ts_utc=x.ts_utc)").fetchone()[0]
    arch+=n; drop+=d
    con.execute("detach database h")
con.close()
# part-part duplicates
pp=sum(json.load(open('<WORKSPACE>/research/.p86_track_b/part_part_overlap.json')).values())
view=us_history.connect_us(live=SNAP).execute("select count(*) from candles_1m_all").fetchone()[0]
total_dup=drop+pp
union=live_bars+arch-total_dup
print('live',live_bars,'arch',arch,'live_part',drop,'part_part',pp,'dup',total_dup,'union',union,'view',view)
assert union==view, 'union != view'
detail={"live_part_overlap":drop,"part_part_overlap":pp,"duplicate_rows_total":total_dup,
        "live_bars":live_bars,"archive_bars":arch,"unified_bars":union,"unified_view_bars":view,
        "live_snapshot":os.path.basename(SNAP),"note":"라이브↔부품 6행 + 부품↔부품 12행(11-18 ET 애프터장, 심볼 개명 포함) = 18행 중복 제거. view(candles_1m_all)와 일치 확인."}
checked=datetime.datetime.now(KST).strftime('%Y-%m-%dT%H:%M:%S')
for cache_p in ["<WORKSPACE>/scheduled-actions/📊-업비트-전진검증-채점/state/candle_bars_cache.json","<WORKSPACE>/research/candle_bars_cache.json"]:
    try: cache=json.load(open(cache_p))
    except Exception: cache={}
    cache["us_overlap"]={"signature":sig,"rows":total_dup,"checked_at":checked,
                         "method":"exact_union_incl_part_part","detail":detail}
    cache.pop("us_history",None)
    tmp=cache_p+".tmp"
    open(tmp,'w').write(json.dumps(cache,ensure_ascii=False))
    os.replace(tmp,cache_p)
    print('wrote',cache_p)
json.dump({"checked_at":checked,"live_bars":live_bars,"archive_bars":arch,"live_part_overlap":drop,
           "part_part_overlap":pp,"duplicate_total":total_dup,"unified":union,"view":view,
           "live_snapshot":SNAP},open('union_final.json','w'),ensure_ascii=False,indent=1)
