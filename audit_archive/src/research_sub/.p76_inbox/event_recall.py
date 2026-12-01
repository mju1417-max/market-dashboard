#!/usr/bin/env python3
"""Distinct 1m surge episodes vs predeclared alerts; research labels never use future as feature.
Event anchors: first bar with HIGH >= (min LOW in prior `lookback` complete bars)*(1+threshold).
Historical results are retrospective until collector-receipt evidence is present.
"""
from __future__ import annotations
import argparse
import csv
import json
from collections import defaultdict
from pathlib import Path
from statistics import median
from baseline.p75_rank_forward import load as load_bars, epoch

def extract_events(bars, threshold=.05, lookback=30, cooldown=60):
    events=[]
    for sym,rows in bars.items():
        last=-10**19
        for i in range(lookback,len(rows)):
            t=rows[i][0]
            if t-last<cooldown*60: continue
            window=rows[i-lookback:i+1]
            if any(window[j+1][0]-window[j][0]!=60 for j in range(lookback)): continue
            lo=min(r[3] for r in window[:-1]); hi=rows[i][2]
            if lo<=0: continue
            gain=hi/lo-1
            if gain>=threshold:
                events.append({'symbol':sym,'event_ts':t,'reference_low':lo,'onset_high':hi,'rise_pct':round(gain*100,4)})
                last=t
    return sorted(events,key=lambda x:(x['event_ts'],x['symbol']))

def read_alerts(path):
    with open(path,encoding='utf-8-sig',newline='') as f: raw=list(csv.DictReader(f))
    alerts=[]
    for r in raw:
        t=epoch(r['decision_ts']); s=r['symbol']; score=float(r['score'])
        rc=r.get('first_received_ts') or r.get('quote_received_at')
        created=r.get('actual_created_ts') or r.get('actual_created_at')
        receipt=epoch(rc) if rc else None
        creation=epoch(created) if created else None
        # A receipt later than decision is not proof of causality; reject from strict set.
        verified=receipt is not None and creation is not None and receipt<=t and creation<=t
        alerts.append({'symbol':s,'decision_ts':t,'score':score,'source':r.get('source','UNKNOWN'),
                       'receipt_ts':receipt,'created_ts':creation,'verified':verified})
    return alerts

def from_p75_json(path):
    j=json.loads(Path(path).read_text(encoding='utf-8'))
    return [{'symbol':x['symbol'],'decision_ts':int(x['decision_ts']),'score':float(x['score']),
             'source':'P75_RETROSPECTIVE_TRADE_SELECTED','receipt_ts':None,'created_ts':None,'verified':False}
            for x in j['events']]

def evaluate(events, alerts, topk=3, min_lead_min=5, max_lead_min=60, strict_receipt=False):
    if topk<=0 or min_lead_min<0 or max_lead_min<min_lead_min: raise ValueError('invalid parameters')
    n_all=len(alerts); byround=defaultdict(list)
    for a in alerts:
        if strict_receipt and not a['verified']: continue
        byround[a['decision_ts']].append(a)
    selected=[]
    for t,as_ in sorted(byround.items()):
        unique={}
        for a in sorted(as_,key=lambda a:(-a['score'],a['symbol'],a['source'])):
            unique.setdefault(a['symbol'],a)
        selected.extend(list(unique.values())[:topk])
    bysym=defaultdict(list)
    for a in selected: bysym[a['symbol']].append(a)
    matched_alerts=set(); matched_events=[]; misses=[]
    for ev in events:
        t=ev['event_ts']; ss=bysym.get(ev['symbol'],[])
        before=[a for a in ss if min_lead_min*60<=t-a['decision_ts']<=max_lead_min*60]
        if before:
            best=min(before,key=lambda a:(a['decision_ts'],-a['score']))
            matched_alerts.add((best['symbol'],best['decision_ts']))
            matched_events.append({**ev,'first_signal_ts':best['decision_ts'],'lead_min':round((t-best['decision_ts'])/60,2),'source':best['source']})
        else: misses.append(ev)
    # A signal matching any event counts once for alert precision; one event may match many signals.
    selected_keys={(a['symbol'],a['decision_ts']) for a in selected}
    return {'n_events':len(events),'unique_events_captured':len(matched_events),
            'recall_at_k':round(len(matched_events)/len(events),6) if events else None,
            'n_alert_rows':n_all,'n_alerts_selected_unique':len(selected_keys),
            'n_alerts_verified':sum(a['verified'] for a in selected),
            'n_matched_alerts':len(matched_alerts),'n_unmatched_alerts':len(selected_keys)-len(matched_alerts),
            'lead_median_min':median([e['lead_min'] for e in matched_events]) if matched_events else None,
            'topk':topk,'min_lead_min':min_lead_min,'max_lead_min':max_lead_min,
            'strict_receipt':strict_receipt,'evidence_status':'PROSPECTIVE_RECEIPT_FILTERED' if strict_receipt else 'RETROSPECTIVE_DIAGNOSTIC',
            'event_definition':'First >=threshold rise in bar high vs min previous lookback bar lows, nonoverlapping cooldown',
            'matched_events':matched_events[:200], 'missed_events':misses[:200],
            'limits':'All-data event labels for retrospective research, not causal proof of a historical purchase. Compare to contemporaneous full-universe opportunity set; 1m OHLC cannot resolve intrabar TP/SL.'}

def main():
    p=argparse.ArgumentParser();p.add_argument('--bars-csv',required=True)
    g=p.add_mutually_exclusive_group(required=True);g.add_argument('--alerts-csv');g.add_argument('--p75-json')
    p.add_argument('--topk',type=int,default=3);p.add_argument('--threshold',type=float,default=.05)
    p.add_argument('--lookback',type=int,default=30);p.add_argument('--cooldown',type=int,default=60)
    p.add_argument('--min-lead-min',type=int,default=5);p.add_argument('--max-lead-min',type=int,default=60)
    p.add_argument('--strict-receipt',action='store_true');p.add_argument('--out',required=True)
    a=p.parse_args()
    if not (0<a.threshold<2) or min(a.lookback,a.cooldown,a.topk)<1:p.error('invalid parameters')
    bars=load_bars(a.bars_csv)
    events=extract_events(bars,a.threshold,a.lookback,a.cooldown)
    alerts=read_alerts(a.alerts_csv) if a.alerts_csv else from_p75_json(a.p75_json)
    out=evaluate(events,alerts,a.topk,a.min_lead_min,a.max_lead_min,a.strict_receipt)
    out['bars_symbols']=len(bars);out['baseline_survivorship_warning']=bool(a.p75_json)
    Path(a.out).write_text(json.dumps(out,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps({k:out[k] for k in ('n_events','unique_events_captured','recall_at_k','n_alerts_verified')},ensure_ascii=False))
if __name__=='__main__': main()
