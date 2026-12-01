import json,sys,time
sys.path.insert(0,'<WORKSPACE>/research')
import p70_track_a_common as C
import p70_track_a_live as L
d=json.load(open(sys.argv[1]))
con=C.live_open(d['db'])
half=d['rows']
rest=d['rest']
st=L.emit_rows(con,d['market'],d['model_version'],half,'sigkill-half')
print('HALF',st['n_new'],flush=True)
L.emit_rows(con,d['market'],d['model_version'],rest,'sigkill-rest',pause_s=60)
print('DONE',flush=True)
