#!/usr/bin/env python3
"""Read-only event-driven 1-minute-bar prospective ranking backtest.
CSV columns: symbol,ts,open,high,low,close,volume (UTC ISO timestamp or epoch seconds).
No execution at same bar as decision. Research only, not a trading engine.
"""
import argparse, csv, datetime as dt, json, math
from collections import defaultdict

def epoch(s):
    try: return int(float(s))
    except ValueError: return int(dt.datetime.fromisoformat(s.replace('Z','+00:00')).timestamp())

def load(path):
    out=defaultdict(list)
    with open(path, newline='',encoding='utf-8-sig') as f:
        for row in csv.DictReader(f):
            sym=row['symbol']; t=epoch(row['ts'])
            o,h,l,c,v=(float(row[k]) for k in ('open','high','low','close','volume'))
            if not all(math.isfinite(x) for x in (o,h,l,c,v)) or min(o,h,l,c)<=0 or v<0 or h<max(o,c,l) or l>min(o,c,h): raise ValueError(f'invalid OHLCV {sym} {t}')
            out[sym].append((t,o,h,l,c,v))
    for sym,rows in out.items():
        rows.sort()
        if len({r[0] for r in rows})!=len(rows): raise ValueError('duplicate symbol timestamp '+sym)
    return out

def run(bars, topk=3, lookback=30, horizon=60, threshold=.05, fee_bps=20, slip_bps=15, cooldown=60, stride=5):
    """Signal at close of minute t, entry at next observed minute OPEN only if t+60.
    Outcome uses subsequent bar highs for hit; exit at horizon bar CLOSE.
    No overlapping positions in same symbol, no ex-post selection.
    """
    idx={sym:{r[0]:i for i,r in enumerate(rows)} for sym,rows in bars.items()}
    times=sorted({t for rows in bars.values() for t,*_ in rows})
    events=[]; last={}; stats={'decision_times':0,'candidates_scored':0,'no_next_bar':0,'incomplete_horizon':0}
    for t in times:
        if (t//60)%stride: continue
        ranked=[]
        for sym,rows in bars.items():
            i=idx[sym].get(t)
            if i is None or i<lookback: continue
            window=rows[i-lookback:i+1]
            if any(window[j+1][0]-window[j][0]!=60 for j in range(len(window)-1)): continue
            if t-last.get(sym,-10**20)<max(cooldown,horizon)*60: continue
            prev=window[:-1]; now=window[-1]
            prior_turn=sum(r[4]*r[5] for r in prev)/lookback
            if prior_turn<=0: continue
            turn=now[4]*now[5]
            momentum=now[4]/window[0][4]-1
            vol_ratio=turn/prior_turn
            # Fixed, predeclared score. No outcome-derived tuning.
            score=math.log1p(vol_ratio)+max(-.5,min(.5,momentum))*4
            ranked.append((score,sym,i,vol_ratio,momentum))
            stats['candidates_scored']+=1
        if not ranked: continue
        stats['decision_times']+=1
        ranked.sort(key=lambda z:(-z[0],z[1]))
        for score,sym,i,vr,mom in ranked[:topk]:
            rows=bars[sym]
            if i+1>=len(rows) or rows[i+1][0]!=t+60:
                stats['no_next_bar']+=1; continue
            # Horizon: exactly horizon 1-min bars after decision, no silent gaps.
            if i+horizon>=len(rows) or any(rows[j][0]!=t+(j-i)*60 for j in range(i+1,i+horizon+1)):
                stats['incomplete_horizon']+=1; continue
            entry=rows[i+1][1]
            future=rows[i+1:i+horizon+1]
            first_hit=next((j+1 for j,r in enumerate(future) if r[2]>=entry*(1+threshold)),None)
            exit_price=future[-1][4]
            net=(exit_price/entry-1)*100-(fee_bps+slip_bps)*2/100
            events.append({'symbol':sym,'decision_ts':t,'entry_ts':t+60,'exit_ts':t+horizon*60,'score':round(score,7),'volume_ratio':round(vr,5),'momentum':round(mom,6),'entry':entry,'exit':exit_price,'hit':int(first_hit is not None),'first_hit_min':first_hit,'net_pct':round(net,6)})
            last[sym]=t
    n=len(events); hits=sum(e['hit'] for e in events)
    return {'config':{'topk':topk,'lookback':lookback,'horizon':horizon,'threshold':threshold,'fee_bps':fee_bps,'slip_bps':slip_bps,'cooldown':cooldown,'stride':stride},'stats':{**stats,'trades':n,'hits':hits,'precision_at_k':hits/n if n else None,'avg_net_pct':sum(e['net_pct'] for e in events)/n if n else None,'total_net_pct_points':sum(e['net_pct'] for e in events)},'events':events}

def main():
    p=argparse.ArgumentParser();p.add_argument('--csv',required=True);p.add_argument('--out',required=True)
    p.add_argument('--topk',type=int,default=3);p.add_argument('--lookback',type=int,default=30);p.add_argument('--horizon',type=int,default=60);p.add_argument('--threshold',type=float,default=.05);p.add_argument('--fee-bps',type=float,default=20);p.add_argument('--slip-bps',type=float,default=15);p.add_argument('--cooldown',type=int,default=60);p.add_argument('--stride',type=int,default=5)
    a=p.parse_args()
    if min(a.topk,a.lookback,a.horizon,a.cooldown,a.stride)<1 or a.threshold<=0 or a.fee_bps<0 or a.slip_bps<0: p.error('invalid arguments')
    result=run(load(a.csv),a.topk,a.lookback,a.horizon,a.threshold,a.fee_bps,a.slip_bps,a.cooldown,a.stride)
    with open(a.out,'w',encoding='utf-8') as f:json.dump(result,f,ensure_ascii=False,indent=2)
    print(json.dumps(result['stats'],ensure_ascii=False))
if __name__=='__main__':main()
