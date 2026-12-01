import json,sys
sys.path.insert(0,'<WORKSPACE>/research')
import p70_track_a_common as C
import p70_track_a_live as L
d=json.load(open(sys.argv[1]))
con=C.live_open(d['db'])
st=L.emit_rows(con,d['market'],d['model_version'],d['rows'],'conc-'+sys.argv[2])
print(json.dumps(st),flush=True)
