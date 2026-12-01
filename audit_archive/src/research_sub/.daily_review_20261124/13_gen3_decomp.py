"""UP GEN3 전진원장 분해 — 워터폴·시간대·유동성·슬리피지·상위제외·24시간."""
import json, math, statistics as st
from collections import defaultdict
from datetime import datetime, timedelta, timezone
WS='<WORKSPACE>'; KST=timezone(timedelta(hours=9))
P=f'{WS}/scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json'
d=json.load(open(P))
closed=[t for t in d['closed'] if t.get('pnl_pct') is not None and t.get('exit_ts')]

def mean(xs): return sum(xs)/len(xs) if xs else None
def ci95(xs):
    if len(xs)<3: return None
    m=mean(xs); sd=st.pstdev(xs); se=sd/math.sqrt(len(xs))
    return (round(m-1.96*se,4), round(m+1.96*se,4))

res={}
res['n']=len(closed)
pnl=[t['pnl_pct'] for t in closed]
mfe=[t.get('mfe_pct') for t in closed if t.get('mfe_pct') is not None]
mae=[t.get('mae_pct') for t in closed if t.get('mae_pct') is not None]
res['sum_pnl_pct']=round(sum(pnl),3); res['mean_pnl_pct']=round(mean(pnl),4); res['ci95']=ci95(pnl)
res['wins']=sum(1 for x in pnl if x>0); res['win_rate']=round(res['wins']/len(pnl)*100,2)
res['mean_mfe_pct']=round(mean(mfe),3); res['mean_mae_pct']=round(mean(mae),3)
res['mfe_pos_pct']=round(sum(1 for x in mfe if x>0)/len(mfe)*100,1)
res['retention']=round(mean([t['pnl_pct']/t['mfe_pct'] for t in closed if t.get('mfe_pct') and t['mfe_pct']>0.5])*100,1)
# 워터폴(진입 기준): MFE → 진입지연(신호종가→진입가) → 비용 → 실현
delay=[ (t['entry_price']/t['signal_bar_close']-1)*100 for t in closed if t.get('entry_price') and t.get('signal_bar_close')]
res['mean_delay_move_pct']=round(mean(delay),4)
res['median_entry_delay_sec']=st.median([t.get('entry_delay_sec') for t in closed if t.get('entry_delay_sec') is not None])
res['mean_cost_pct']=round(mean([t.get('roundtrip_cost_pct') for t in closed if t.get('roundtrip_cost_pct') is not None]),3)
res['mean_gross_pct']=round(mean([t['pnl_pct']+ (t.get('roundtrip_cost_pct') or 0) for t in closed]),4)
res['giveback_from_mfe_pct']=round(res['mean_mfe_pct']-res['mean_gross_pct'],3)
# 청산사유
rs=defaultdict(list)
for t in closed: rs[t.get('exit_reason')].append(t['pnl_pct'])
res['by_exit']={k:dict(n=len(v),mean=round(mean(v),3)) for k,v in rs.items()}
# 시간대(KST 시)
h=defaultdict(list)
for t in closed:
    hh=datetime.fromisoformat(str(t['entry_ts'])[:19]).hour
    h[hh].append(t['pnl_pct'])
res['by_hour']={f'{k:02d}':dict(n=len(v),mean=round(mean(v),3)) for k,v in sorted(h.items())}
# 유동성 분위
tv=sorted([t.get('liquidity_turnover_60m') or 0 for t in closed])
qs=[tv[int(len(tv)*q)] for q in (0.25,0.5,0.75)]
def qb(x):
    if x is None: return 'na'
    if x<qs[0]: return 'Q1(<%s)'%f'{qs[0]/1e6:.0f}M'
    if x<qs[1]: return 'Q2'
    if x<qs[2]: return 'Q3'
    return 'Q4(>%s)'%f'{qs[2]/1e6:.0f}M'
lq=defaultdict(list)
for t in closed: lq[qb(t.get('liquidity_turnover_60m'))].append(t['pnl_pct'])
res['by_liquidity']={k:dict(n=len(v),mean=round(mean(v),3)) for k,v in sorted(lq.items())}
res['liquidity_q_cuts_mkrw']=[round(q/1e6,1) for q in qs]
# 슬리피지 스트레스
res['slippage_stress']={f'+{bp}bp': round(mean([x-bp/100 for x in pnl]),4) for bp in (0,10,20,50)}
# 상위 제외 착시 제거
srt=sorted(pnl, reverse=True)
res['exclude_top']={f'top{k}': dict(mean=round(mean(srt[k:]),4), ci95=ci95(srt[k:]) if len(srt)>k+2 else None, n=len(srt)-k) for k in (0,1,3,5)}
# 최근 24시간
now=datetime.now(KST); cut=(now-timedelta(hours=24)).replace(tzinfo=None)
h24=[t for t in closed if datetime.fromisoformat(t['exit_ts'])>=cut]
res['last24h']=dict(n=len(h24), mean=round(mean([t['pnl_pct'] for t in h24]),4) if h24 else None,
                    sum=round(sum(t['pnl_pct'] for t in h24),3) if h24 else None,
                    wins=sum(1 for t in h24 if t['pnl_pct']>0))
# 진입 지연 분포
dl=[t.get('recv_lag_sec') for t in closed if t.get('recv_lag_sec') is not None]
res['recv_lag_sec']=dict(median=st.median(dl), p90=sorted(dl)[int(len(dl)*0.9)], max=max(dl))
json.dump(res, open(f'{WS}/research/.daily_review_20261124/gen3_decomp.json','w'), ensure_ascii=False, indent=1)
print(json.dumps(res, ensure_ascii=False, indent=1))
