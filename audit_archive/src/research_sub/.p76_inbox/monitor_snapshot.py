#!/usr/bin/env python3
"""Safety-gated dashboard cross-market monitor. Consumes local JSON snapshots; read-only."""
import argparse,json
from pathlib import Path

def inspect(status,monitor,prior=None):
    findings=[];m=monitor.get('markets',{})
    track_rows={t.get('track'):t for t in status.get('forward_tracks',[])}
    for code, key in [('UP','upbit'),('KR','kr'),('US','us')]:
        x=m.get(key,{})
        if not x: findings.append({'market':code,'type':'MISSING_MARKET_MONITOR'});continue
        pros=x.get('research_shadow_signals_prospective')
        if pros==0: findings.append({'market':code,'type':'ZERO_PROSPECTIVE_SHADOW_SIGNALS'})
        if x.get('dev_pass')==0 and x.get('hypotheses_tested',0):findings.append({'market':code,'type':'ZERO_DEV_PASS','tested':x['hypotheses_tested']})
        if code=='KR' and x.get('forward_entries') and x.get('forward_closed')==0:findings.append({'market':code,'type':'NO_CLOSED_SIM_TRADES'})
        if x.get('collector_errors',0)>0:findings.append({'market':code,'type':'COLLECTOR_ERRORS','n':x['collector_errors']})
        con=x.get('connection',{});status_rot=con.get('rotation',{}).get('status')
        if status_rot in ('budget_stop','ingest_partial','error'):findings.append({'market':code,'type':'RESEARCH_ROTATION_NOT_COMPLETE','value':status_rot})
        # Monitor points are accounting percentages, NOT a compounded portfolio return.
        if x.get('forward_closed',0)>0:
            avg=x.get('forward_sum_pnl_pct',0)/x['forward_closed']
            findings.append({'market':code,'type':'SIM_COMPLETED_MEAN','closed':x['forward_closed'],'net_mean_pct':round(avg,5),
                             'note':'Sum of per-trade % points / closed count; not portfolio return'})
    if prior:
        old=prior.get('markets',{})
        for key in ('upbit','kr','us'):
            v=m.get(key,{});p=old.get(key,{})
            for k in ('forward_closed','research_shadow_signals_prospective','dev_pass','val_pass'):
                if k in v and k in p and v[k]!=p[k]:
                    findings.append({'market':key,'type':'CHANGED_'+k.upper(),'before':p[k],'after':v[k]})
    return {'status_at':status.get('generated_at'),'monitor_at':monitor.get('generated_at'),
            'findings':findings,'note':'Status from public dashboard can lag actual DB; follow up directly on change; no DB / receipt proof from JSON.'}

def main():
    a=argparse.ArgumentParser();a.add_argument('--status',required=True);a.add_argument('--monitor',required=True)
    a.add_argument('--previous-monitor');a.add_argument('--out',required=True);z=a.parse_args()
    read=lambda p:json.loads(Path(p).read_text(encoding='utf-8'))
    r=inspect(read(z.status),read(z.monitor),read(z.previous_monitor) if z.previous_monitor else None)
    Path(z.out).write_text(json.dumps(r,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps({'findings':len(r['findings'])},ensure_ascii=False))
if __name__=='__main__':main()
