#!/usr/bin/env python3
import numpy as np, os, sys, json, collections
mkt=sys.argv[1]; tags=sys.argv[2].split(",")
pre="<WORKSPACE>/research/.p114/"
def cat(nm): return np.concatenate([np.load(f"{pre}{t}_{nm}.npy",mmap_mode="r") for t in tags])
sym=cat("sym"); ts=cat("ts"); o=cat("o"); h=cat("h"); l=cat("l"); c=cat("c"); v=cat("v")
n=len(sym); print("concat",n,flush=True)
key=sym.astype(np.int64)*2_000_000_000+ts
_,keep=np.unique(key,return_index=True); del key
keep=np.sort(keep); print("dup",n-len(keep),flush=True)
sym,ts,o,h,l,c,v=sym[keep],ts[keep],o[keep],h[keep],l[keep],c[keep],v[keep]
del keep
order=np.lexsort((ts,sym)); sym,ts,o,h,l,c,v=sym[order],ts[order],o[order],h[order],l[order],c[order],v[order]
del order
np.save(pre+mkt+"_sym.npy",sym); np.save(pre+mkt+"_ts.npy",ts)
for nm,a in [("o",o),("h",h),("l",l),("c",c),("v",v)]: np.save(pre+mkt+"_"+nm+".npy",a)
names=json.load(open(pre+f"symmap_{mkt.lower()}.json"))
nl=sorted(names.items(), key=lambda x:x[1])
np.save(pre+mkt+"_names.npy",np.array([s for s,i in nl],dtype="U20"))
print(mkt,"merged",len(sym),"symbols",len(nl),flush=True)
# census
kst=(ts+9*3600); day=(kst//86400); tod=(kst%86400)//60
ud,dc=np.unique(day,return_counts=True)
print("days:",[(str(np.datetime64(int(d),'D')),int(x)) for d,x in zip(ud,dc)],flush=True)
