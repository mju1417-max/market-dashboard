import json,sys,time,resource,sqlite3
sys.path.insert(0,'<WORKSPACE>/research')
import importlib.util
spec=importlib.util.spec_from_file_location('m', '<WORKSPACE>/research/p46_up_shadow_causality_and_models.py')
m=importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
db='<WORKSPACE>/research/.p49_pk/bench/bench.db'
m.connect_ro=lambda path=db: sqlite3.connect('file:%s?mode=ro'%path, uri=True, timeout=30)
t0=time.time()
m.stage_live(max_rounds=1, top_k=3, state_out='<WORKSPACE>/research/.p49_pk/bench/state_pk', quiet=True)
dt=time.time()-t0
hwm=0
for line in open('/proc/self/status'):
    if line.startswith('VmHWM:'): hwm=int(line.split()[1])
print(json.dumps(dict(seconds=round(dt,2), peak_rss_kb=hwm)))
