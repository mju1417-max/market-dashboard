#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""1~3항 차이분: 1,429 분해 · 39건 대조 · 특징 · 민감도 (읽기 전용)."""
import json, pandas as pd, numpy as np
from datetime import timezone, timedelta
KST=timezone(timedelta(hours=9))
df=pd.read_pickle('trades.pkl')
CAP=pd.Timestamp('2026-11-26 21:30:14',tz=KST)
S2A=pd.Timestamp('2026-11-26 11:10:07',tz=KST)
S3A=pd.Timestamp('2026-11-26 17:50:23',tz=KST)
out={}
def st(sub):
    s=sub.pnl_pct
    if len(sub)==0: return dict(n=0)
    gains=s[s>0]; losses=s[s<=0]
    aw=float(gains.mean()) if len(gains) else None
    al=float(losses.mean()) if len(losses) else None
    return dict(n=int(len(sub)), wins=int((s>0).sum()), losses=int((s<=0).sum()),
                win_rate=round(100*float((s>0).mean()),2),
                sum_pct=round(float(s.sum()),3), mean_pct=round(float(s.mean()),4),
                median_pct=round(float(s.median()),4),
                avg_win=round(aw,4) if aw is not None else None,
                avg_loss=round(al,4) if al is not None else None,
                pf=round(float(gains.sum()/-losses.sum()),3) if losses.sum()<0 else None,
                payoff=round(aw/-al,3) if (aw is not None and al not in (None,0)) else None,
                max_win=round(float(s.max()),3), max_loss=round(float(s.min()),3),
                std_pct=round(float(s.std()),4))

# 1) snapshot decomposition
snap=df[df.settled_eff<=CAP]
out['snapshot']={'cap_kst':str(CAP),'total':st(snap)}
for b in ['GEN3','ZVOL','GEN2']:
    out['snapshot'][b]=st(snap[snap.book==b])
# GEN2: entries 0 - record explicitly from ledger stats
g2=json.load(open('ro/forward_trades_gen2.json'))
out['snapshot']['GEN2_ledger_note']={'entries':g2.get('stats',{}).get('entries',0),'signals':g2.get('stats',{}).get('signals',0),
   'closed_in_dataset':int((snap.book=='GEN2').sum()),'note':'GEN2 규칙 미발화 — 실현된 청산 0건(분해 불가, 0으로 채우지 않음)'}
# per-strategy tags inside GEN3
gz=snap[snap.book=='GEN3']
out['snapshot']['GEN3_exit_reason']=gz.groupby('exit_reason').apply(lambda d: st(d), include_groups=False).to_dict() if 'exit_reason' in gz else None

# today (11-26) snapshot portion
today=snap[snap.settled_eff>=pd.Timestamp('2026-11-26 00:00',tz=KST)]
out['snapshot']['today_only']=st(today)
out['snapshot']['today_by_book']={b:st(today[today.book==b]) for b in ['GEN3','ZVOL']}

# 2) evening 39
e=df[(df.settled_eff>S3A)&(df.settled_eff<=CAP)].sort_values('num')
out['evening39']={'stat':st(e),'ids':[e.id.iloc[0],e.id.iloc[-1]],'num_range':[int(e.num.min()),int(e.num.max())],
  'contiguous':bool((e.num.max()-e.num.min()+1)==len(e)),
  'settled_range':[str(e.settled_eff.min()),str(e.settled_eff.max())],
  'exit_range':[str(e.exit_kst.min()),str(e.exit_kst.max())]}
# independent recompute of pnl from prices
e2=e.copy()
e2['pnl_recalc']=(e2.exit_price.astype(float)/e2.entry_price.astype(float)-1)*100-0.10
e2['diff']=(e2.pnl_pct-e2.pnl_recalc)
out['evening39']['recalc']={'max_abs_diff':round(float(e2['diff'].abs().max()),4),
   'median_abs_diff':round(float(e2['diff'].abs().median()),4),
   'n_over_0.005':int((e2['diff'].abs()>0.005).sum())}
cols=['num','id','symbol','entry_kst','exit_kst','settled_eff','entry_price','exit_price','signal_bar_close','pnl_pct','pnl_recalc','gap_pct','mfe_pct','mae_pct','ledger_label','exit_reason']
rows=[]
for _,r in e2.iterrows():
    d={}
    for c in cols:
        if c in ('entry_kst','exit_kst','settled_eff'): d[c]=str(r[c])[5:16]
        else: d[c]=r[c] if not isinstance(r[c],(np.floating,np.integer)) else round(float(r[c]),4)
    rows.append(d)
out['evening39']['rows']=rows

# nested blocks vs earlier audit
for name,(lo,hi) in {'d24_old':(1388,1411),'new15':(1412,1426)}.items():
    sub=e[(e.num>=lo)&(e.num<=hi)]
    out['evening39'][name]=st(sub)

# 3) segments inside the 1,429 snapshot
gz_all=snap
segs={'S1_morning':gz_all[gz_all.settled_eff<S2A],
      'S2_afternoon':gz_all[(gz_all.settled_eff>=S2A)&(gz_all.settled_eff<=S3A)],
      'S3_evening39':gz_all[gz_all.settled_eff>S3A]}
out['segments']={k:st(v) for k,v in segs.items()}
out['segments']['S1_by_book']={b:st(segs['S1_morning'][segs['S1_morning'].book==b]) for b in ['GEN3','ZVOL']}
out['segments']['S2_by_book']={b:st(segs['S2_afternoon'][segs['S2_afternoon'].book==b]) for b in ['GEN3','ZVOL']}
out['segments']['S3_by_book']={b:st(segs['S3_evening39'][segs['S3_evening39'].book==b]) for b in ['GEN3','ZVOL']}
# exhaustive search for 15/79/39 split
todayg=snap[snap.settled_eff>=pd.Timestamp('2026-11-26 00:00',tz=KST)].sort_values('settled_eff').reset_index(drop=True)
hits=[]
for i in range(1,len(todayg)):
    a=todayg.iloc[:i]
    if abs(len(a)-15)<=0 and True:
        rest=todayg.iloc[i:]
        # find j such that rest[:j] has 79
        if len(rest)>=79:
            b=rest.iloc[:79]; c=rest.iloc[79:]
            if len(c)==39:
                hits.append(dict(i=i,s1=st(a),s2=st(b),s3=st(c)))
out['segments']['exhaustive_15_79_39']=hits
# any 15-window matching 15건 definitions
w15=[]
for i in range(0,len(todayg)-14):
    sub=todayg.iloc[i:i+15]
    w15.append(dict(start=str(sub.settled_eff.iloc[0])[5:16],end=str(sub.settled_eff.iloc[-1])[5:16],
                    wins=int(sub.win.sum()),sum_pct=round(float(sub.pnl_pct.sum()),3)))
out['segments']['windows15_today']=w15
out['segments']['windows15_matching_plus']=[w for w in w15 if w['sum_pct']>0]

# 4) sensitivity for 39
def sens(sub):
    sub=sub.sort_values('pnl_pct',ascending=False).reset_index(drop=True)
    d={'base':st(sub)}
    for k in [1,3,5,10]:
        if len(sub)>k: d[f'top{k}_excl']=st(sub.iloc[k:])
    d['top5']=[{'id':r.id,'symbol':r.symbol,'pnl_pct':round(float(r.pnl_pct),3)} for _,r in sub.head(5).iterrows()]
    return d
out['sens39']=sens(e)
out['sens_all']=sens(snap)
out['sens_gen3']=sens(snap[snap.book=='GEN3'])
out['sens_zvol']=sens(snap[snap.book=='ZVOL'])
out['sens_s1']=sens(segs['S1_morning']); out['sens_s2']=sens(segs['S2_afternoon'])

# 5) symbol concentration for 39 + snapshot
def conc(sub):
    t=sub.groupby('symbol').agg(n=('pnl_pct','size'),wins=('win','sum'),sum_pct=('pnl_pct','sum')).sort_values('sum_pct',ascending=False)
    pos=t[t.sum_pct>0]
    tot=float(pos.sum_pct.sum())
    sh={}
    for k in [1,3,5,10]:
        sh[f'top{k}_share_pct']=round(float(pos.sum_pct.head(k).sum()/tot*100),1) if tot>0 else None
    return dict(rows=[dict(symbol=i,**{k:(round(float(v),3) if k!='n' and k!='wins' else int(v)) for k,v in r.items()}) for i,r in t.iterrows()],
                pos_symbols=int(len(pos)),pos_sum=round(tot,3),
                neg_symbols=int((t.sum_pct<=0).sum()),neg_sum=round(float(t[t.sum_pct<=0].sum_pct.sum()),3),
                shares=sh, top1=t.index[0] if len(t) else None)
out['conc39']=conc(e)
out['conc_snap']=conc(snap)
out['conc_s1']=conc(segs['S1_morning']); out['conc_s2']=conc(segs['S2_afternoon'])

json.dump(out,open('p1.json','w'),ensure_ascii=False,indent=1,default=str)
print(json.dumps({k:out['snapshot'][k] for k in ['cap_kst','total','GEN3','ZVOL']},ensure_ascii=False,indent=1))
print('evening39',json.dumps(out['evening39']['stat'],ensure_ascii=False))
print('recalc',out['evening39']['recalc'],out['evening39']['ids'],out['evening39']['num_range'],out['evening39']['contiguous'])
print('new15',json.dumps(out['evening39']['new15'],ensure_ascii=False),'old24',json.dumps(out['evening39']['d24_old'],ensure_ascii=False))
print('segs',json.dumps(out['segments'],ensure_ascii=False)[:1200])
print('sens39',json.dumps({k:v for k,v in out['sens39'].items() if k!='top5'},ensure_ascii=False,indent=1))
print('conc39',json.dumps({k:v for k,v in out['conc39'].items() if k!='rows'},ensure_ascii=False))
