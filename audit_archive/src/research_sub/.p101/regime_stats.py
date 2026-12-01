import numpy as np, json, sys
sys.path.insert(0,'.')
import p101_core2 as C
m=C.Mkt('UP90'); meta=json.load(open('out/meta.json'))['UP90']; split=meta['split_day']
D=m.n_days
first=np.full((D,m.S),np.nan); last=np.full((D,m.S),np.nan)
for s in range(m.S):
    o=m.sym(s); Cc=o['close']; K=o['keep']
    for dd in range(D):
        seg=np.flatnonzero(K[dd*1440:(dd+1)*1440])
        if len(seg): first[dd,s]=Cc[dd*1440+seg[0]]; last[dd,s]=Cc[dd*1440+seg[-1]]
r=np.diff(np.log(last),axis=0); r=np.where(np.isfinite(r),r,0.0); ewr=np.r_[0.0,r.mean(axis=1)]
days=m.days
np.savez('out/ewr_UP90.npz', days=days, ewr=ewr)
d=np.load('out/deep_UP90.npz'); is_=d['day']<split
di=np.searchsorted(days, d['day'].astype(int))
er=ewr[di]
print('EW 일간 수익 분포 p10/50/90: %.2f / %.2f / %.2f'%(np.percentile(ewr[1:],10)*100,np.median(ewr[1:])*100,np.percentile(ewr[1:],90)*100))
for lab,mask in (('시장 상승일(EW>0)',er>0),('시장 하락일(EW<=0)',er<=0)):
    for p in ('hold480','hold1440','tr12'):
        print('%-16s %-9s IS %+0.2f (n%d) OOS %+0.2f (n%d) win %.2f'%(lab,p,np.nanmean(d[p][mask&is_]),int((mask&is_).sum()),np.nanmean(d[p][mask&~is_]),int((mask&~is_).sum()),np.nanmean(d[p][mask&~is_]>0)))
# OOS 일별 수익 vs 시장
print('\nOOS 일별 (상위 8일)')
x=d['hold1440'][~is_]; dd=d['day'][~is_]
u,inv=np.unique(dd,return_inverse=True)
s=np.bincount(inv,weights=x)
o=np.argsort(-s)[:8]
for i in o:
    dii=np.searchsorted(days,int(u[i]))
    print('  day %d  n=%d  평균 %+0.1f  시장EW %+0.2f%%'%(u[i],int((dd==u[i]).sum()), s[i]/max((dd==u[i]).sum(),1), ewr[dii]*100))
