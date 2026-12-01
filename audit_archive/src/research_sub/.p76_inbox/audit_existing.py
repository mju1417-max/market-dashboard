#!/usr/bin/env python3
"""Read-only causal/risk/cost audit of the existing P62 executed + blocked ledger.
No trading, no broker connection, no database mutation. DEV-only diagnostic filters.
"""
from __future__ import annotations
import argparse
import csv
import json
import math
import random
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from statistics import mean, median

NUMERIC = ('h','net_full_pct','net_light_pct','net_gross_pct','cost_full_pct','cost_light_pct','p_watch','offset','mfe_pct','mae_pct')

def read_csv(path):
    with open(path, encoding='utf-8-sig', newline='') as f:
        rows=list(csv.DictReader(f))
    if not rows: raise ValueError('empty ledger')
    return rows

def percentile(xs,p):
    a=sorted(xs)
    if not a: return None
    z=(len(a)-1)*p; i=int(z); j=min(i+1,len(a)-1)
    return a[i]*(j-z)+a[j]*(z-i)

def dates_audit(rows):
    problems=[]; missing=0
    for r in rows:
        try:
            decision=datetime.fromisoformat(r['decision_at_kst']); entry=datetime.fromisoformat(r['entry_at_kst']); exit_=datetime.fromisoformat(r['exit_at_kst'])
            cand=datetime.fromisoformat(r['cand_t_kst']); h=int(r['h'])
            if not (cand <= decision <= entry < exit_): problems.append({'pid':r.get('pid'),'reason':'timestamp_not_causal'})
            if abs((exit_-entry).total_seconds()/60-h)>1.1: problems.append({'pid':r.get('pid'),'reason':'horizon_mismatch'})
            if (entry-decision).total_seconds()<0: problems.append({'pid':r.get('pid'),'reason':'entry_before_decision'})
        except (ValueError,TypeError,KeyError):
            missing+=1
    return {'problems':problems[:50], 'problems_total':len(problems), 'invalid_rows':missing,'receipt_verification':'UNAVAILABLE_IN_P62_LEDGER'}

def cluster_bootstrap_ci(rows, B=2000, seed=76):
    by=defaultdict(list)
    for r in rows: by[r['day']].append(float(r['net_full_pct']))
    if len(by)<5: return {'ci95':None,'days':len(by),'reason':'less_than_5_unique_days'}
    keys=list(by); rng=random.Random(seed); vals=[]
    for _ in range(B):
        sample=[v for _day in (rng.choice(keys) for _ in keys) for v in by[_day]]
        vals.append(mean(sample))
    return {'ci95':[round(percentile(vals,.025),5),round(percentile(vals,.975),5)],'days':len(by),'method':'day_cluster_bootstrap'}

def group_stats(rows):
    if not rows: return {'n':0}
    a=[float(r['net_full_pct']) for r in rows]; gross=[float(r['net_gross_pct']) for r in rows]
    costs=[float(r['cost_full_pct']) for r in rows]
    top=sorted(a,reverse=True)[:5]
    cutoff=sorted(a,reverse=True)[5:] if len(a)>5 else []
    over=sum(top); total=sum(a)
    return {'n':len(a),'days':len({r['day'] for r in rows}),
            'net_mean_pct':round(mean(a),5),'net_median_pct':round(median(a),5),
            'gross_mean_pct':round(mean(gross),5),'cost_mean_pct':round(mean(costs),5),
            'win_rate':round(sum(x>0 for x in a)/len(a),5),
            'net_sum_pct_points':round(total,5),'best5_sum_pct_points':round(over,5),
            'without_best5_mean_pct':round(mean(cutoff),5) if cutoff else None,
            'p10_pct':round(percentile(a,.1),5), 'p90_pct':round(percentile(a,.9),5),
            'daily_means':{k:round(mean([float(r['net_full_pct']) for r in rows if r['day']==k]),5) for k in sorted({r['day'] for r in rows})},
            **cluster_bootstrap_ci(rows)}

def diagnostic_filter(rows, h):
    """No future calibration: thresholds learned ONLY on DEV. Not a portfolio backtest.
    Evaluate VAL then OOS, which chronologically follow DEV for P62.
    """
    dev=[r for r in rows if r['block']=='DEV' and int(r['h'])==h]
    if len(dev)<10: return {'status':'INSUFFICIENT_DEV'}
    p50=percentile([float(r['p_watch']) for r in dev],.5)
    p75=percentile([float(r['p_watch']) for r in dev],.75)
    off50=percentile([float(r['offset']) for r in dev],.5)
    defs={'pwatch_ge_dev_median':lambda r:float(r['p_watch'])>=p50,
          'pwatch_ge_dev_q75':lambda r:float(r['p_watch'])>=p75,
          'pwatch_ge_dev_median_and_offset_le_dev_median':lambda r:float(r['p_watch'])>=p50 and float(r['offset'])<=off50}
    out={'status':'EXPLORATORY_FILTERING_EXECUTED_TRADES_ONLY',
         'thresholds_from_DEV_only':{'p_watch_median':round(p50,7),'p_watch_q75':round(p75,7),'offset_median':off50},'variants':{}}
    for name,pred in defs.items():
        sub={}
        for block in ('DEV','VAL','OOS'):
            orig=[r for r in rows if r['block']==block and int(r['h'])==h]
            filt=[r for r in orig if pred(r)]
            sub[block]={'baseline_n':len(orig), 'kept_n':len(filt),
                        'baseline_mean_pct':round(mean(float(r['net_full_pct']) for r in orig),5) if orig else None,
                        'kept_mean_pct':round(mean(float(r['net_full_pct']) for r in filt),5) if filt else None,
                        'kept_days':len({r['day'] for r in filt})}
        out['variants'][name]=sub
    out['limitation']='Cannot resimulate freed cash/re-entry/queue from executed-only ledger; no promotion permitted.'
    return out

def analyze(executed, blocked):
    rows=read_csv(executed); blocked_rows=read_csv(blocked)
    ids=[r['pid'] for r in rows]; duplicates=len(ids)-len(set(ids))
    cost_errors=[]
    for r in rows:
        try:
            d=abs(float(r['net_gross_pct'])-float(r['cost_full_pct'])-float(r['net_full_pct']))
            if d>0.00021: cost_errors.append({'pid':r['pid'],'delta_pct':round(d,6)})
        except (ValueError,KeyError):cost_errors.append({'pid':r.get('pid'),'reason':'missing_cost'})
    out={'source':'P62 executed_ledger.csv + blocked_ledger.csv','total_executed':len(rows),'total_blocked':len(blocked_rows),
         'pid_duplicates':duplicates,'cost_identity_errors':cost_errors[:25],'cost_identity_error_total':len(cost_errors),
         'temporal':dates_audit(rows),'groups':{},'blocked':{},'dev_only_diagnostic_filters':{},
         'safety':'Research audit, not verified live/forward economics; trading & frozen strategies unchanged.'}
    for block in sorted({r['block'] for r in rows}):
        out['groups'][block]={}
        for h in sorted({int(r['h']) for r in rows if r['block']==block}):
            sub=[r for r in rows if r['block']==block and int(r['h'])==h]
            out['groups'][block][str(h)]=group_stats(sub)
    counts=Counter((r['block'],r['h'],r['reason']) for r in blocked_rows)
    for (block,h,reason),n in sorted(counts.items()):
        out['blocked'].setdefault(block,{}).setdefault(str(h),{})[reason]=n
    for h in sorted({int(r['h']) for r in rows}):
        out['dev_only_diagnostic_filters'][str(h)]=diagnostic_filter(rows,h)
    return out

def markdown(out):
    s=['# GPT 독립 감사: 기존 P62 모의매매 원장','',
       f"- 실제 원장 분석: 체결 {out['total_executed']}건, 진입 차단 {out['total_blocked']}건",
       f"- 비용 항등식 이상 {out['cost_identity_error_total']}건, 시간순서 이상 {out['temporal']['problems_total']}건, 고유 ID 중복 {out['pid_duplicates']}건",
       '- 수신 영수증 부재: 실제 당시 체결 가능성은 이 원장만으로 증명되지 않음','',
       '| 구간 | 보유기간 | 거래 | 비용차감 평균 | 중앙값 | 상위5 제외 평균 | 고유 일수 |',
       '|---|---:|---:|---:|---:|---:|---:|']
    for b,gs in out['groups'].items():
        for h,g in gs.items():
            w=g['without_best5_mean_pct']; w='' if w is None else f'{w:+.3f}%'
            s.append(f"| {b} | {h}분 | {g['n']} | {g['net_mean_pct']:+.3f}% | {g['net_median_pct']:+.3f}% | {w} | {g['days']} |")
    s.extend(['','## 다음 행동','- DEV/VAL/OOS 성적이 상충하면 자동 전략 승격 금지',
              '- 진입/청산 가격은 최초 실측 수신시각 이후의 실제 호가·체결 가능한 가격으로 대조',
              '- DEV 기준 가설은 기존 전체 후보 원장에서 별도 Shadow A/B로 실행해야 함: 이 파일의 필터 성적은 매도가능 자본·재진입을 재현하지 못함',
              '- 동일 종목/시간의 복수 보유기간은 독립 급등 사건으로 집계 금지',
              '- 시간순과 고유 사건별 평가, 비용·슬리피지 분리, 단일일/상위 수익 집중도를 보고',
              '- 모든 구간의 고유일 5일 미만: 통계적 신뢰구간 승격 게이트를 보류',''])
    return '\n'.join(s)

def main():
    p=argparse.ArgumentParser();p.add_argument('--executed',required=True);p.add_argument('--blocked',required=True)
    p.add_argument('--out-json',required=True);p.add_argument('--out-md',required=True);a=p.parse_args()
    res=analyze(a.executed,a.blocked)
    Path(a.out_json).write_text(json.dumps(res,ensure_ascii=False,indent=2),encoding='utf-8')
    Path(a.out_md).write_text(markdown(res),encoding='utf-8')
    print(json.dumps({k:res[k] for k in ('total_executed','total_blocked','pid_duplicates','cost_identity_error_total')},ensure_ascii=False))
if __name__=='__main__':main()
