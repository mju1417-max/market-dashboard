import numpy as np, json, datetime
z=np.load('.p57_track_b/ops_bars.npz')
mks=sorted({k.split('|')[0] for k in z.files})
print(len(mks))
# check alignment & gaps
gaps=[]
for mk in mks:
    t=z[mk+'|t']
    d=np.diff(t)
    gaps.append((np.mean(d!=60), len(t)))
g=np.array([x[0] for x in gaps]); print('mean non60 gap frac', g.mean(), 'max', g.max())
print('bars total', sum(x[1] for x in gaps))
t=z['KRW-BTC|t']
print('t0', datetime.datetime.fromtimestamp(int(t[0]), datetime.timezone(datetime.timedelta(hours=9))))
print('tN', datetime.datetime.fromtimestamp(int(t[-1]), datetime.timezone(datetime.timedelta(hours=9))))
print('mod60', set((t%60).tolist()))
print('mod300 counts', len(set((t%300).tolist())))
