import sqlite3, json, collections, statistics as st, datetime
con=sqlite3.connect('kr_copy.db'); con.execute("PRAGMA temp_store=MEMORY")
events=json.load(open('<WORKSPACE>/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/surge_patterns.json'))['surges']
# reference minute = the previous scan snapshot; use detected_at floored to 5 min (scan cadence) minus 5 min
def ref_of(det):
    dt=datetime.datetime.fromisoformat(det)
    flo=dt.replace(minute=(dt.minute//5)*5, second=0, microsecond=0)
    return flo-datetime.timedelta(minutes=5)
pairs=collections.Counter()
for e in events:
    r=ref_of(e['detected_at']); pairs[(r.strftime('%Y-%m-%d'), r.strftime('%H:%M'))]+=1
print('distinct (date,ref) pairs', len(pairs))
# prev-day close cache
def prev_close(sym, date):
    row=con.execute("select close from candles_1m where symbol=? and ts_kst<? order by ts_kst desc limit 1",(sym,date+'T00:00:00')).fetchone()
    return row[0] if row else None
results=[]
cache={}
for e in events:
    r=ref_of(e['detected_at']); date=r.strftime('%Y-%m-%d'); hm=r.strftime('%H:%M')
    key=(date,hm)
    if key not in cache:
        rows=con.execute("""select symbol, sum(close*volume) tv, count(*) n, max(ts_kst) mx,
                                   (select close from candles_1m c2 where c2.symbol=c1.symbol and c2.ts_kst=? order by ts_kst desc limit 1) lastc
                            from candles_1m c1 where ts_kst>=? and ts_kst<? group by symbol""",
                          (date+'T09:00:00', date+'T09:00:00', r.strftime('%Y-%m-%dT%H:%M:%S'))).fetchall()
        cache[key]=rows
    rows=cache[key]
    nbars=390.0
    turn=[]; mov=[]
    for sym,tv,n,mx,lastc in rows:
        if not tv: continue
        norm=tv*(nbars/n) if n else tv
        turn.append((sym,norm,tv,n))
        pc=prev_close(sym,date)
        if pc and lastc:
            mov.append((sym,(lastc/pc-1)*100))
    turn.sort(key=lambda x:-x[1]); mov.sort(key=lambda x:-x[1])
    trank={x[0]:i+1 for i,x in enumerate(turn)}
    mrank={x[0]:i+1 for i,x in enumerate(mov)}
    sym=e['code']; ysym=e['code']+('.KQ' if e['market']=='KOSDAQ' else '.KS')
    results.append({'code':e['code'],'name':e['name'],'market':e['market'],'detected_at':e['detected_at'],
        'jump':e['jump_pct_since_prev'],'pre_chg':e['pre_day_chg_pct'],
        'turn_rank':trank.get(ysym),'mov_rank':mrank.get(ysym),
        'universe':len(turn),'turn_pct':(trank.get(ysym)/len(turn)*100 if trank.get(ysym) else None),
        'mov_pct':(mrank.get(ysym)/len(mov)*100 if mrank.get(ysym) else None)})
# snapshot sanity
import statistics
print('cached pairs', len(cache))
def share(tops):
    tN,mN=tops
    inside=[r for r in results if (r['turn_rank'] and r['turn_rank']<=tN) or (r['mov_rank'] and r['mov_rank']<=mN)]
    return len(inside)/len(results)*100, len(inside)
out={'events':len(results),'splits':{},'detail':results}
for tN,mN in ((34,14),(100,90),(135,55),(190,60),(150,120)):
    p,n=share((tN,mN))
    out['splits'][f'{tN}+{mN}']={'pct_inside':round(p,1),'n_inside':n,'n_outside':len(results)-n}
print(json.dumps(out['splits'],ensure_ascii=False,indent=1))
json.dump(out,open('watch_coverage.json','w'),ensure_ascii=False,indent=1)
