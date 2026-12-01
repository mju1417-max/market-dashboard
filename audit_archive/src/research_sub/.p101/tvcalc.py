import numpy as np, json, sys
sys.path.insert(0,'.')
import p101_core2 as C
m=C.Mkt('UP90')
d=np.load('out/deep_UP90.npz')
out=np.full(len(d['sym']),np.nan)
cache={}
for i,(s,t) in enumerate(zip(d['sym'].astype(int),d['t'].astype(int))):
    if s not in cache:
        o=m.sym(s); cache={s:o}
    o=cache[s]
    out[i]=float(o['tv'][max(0,t-59):t+1].sum())
np.savez('out/deep_UP90_extra.npz', tv60=out)
print('done', np.percentile(out[np.isfinite(out)],[10,50,90]))
