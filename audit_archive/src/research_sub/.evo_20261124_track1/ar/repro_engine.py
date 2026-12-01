import json, sys, time
sys.path.insert(0, '<WORKSPACE>/research')
import auto_researcher as AR
budget = float(sys.argv[1])
db = sys.argv[2]
t0=time.monotonic()
out = AR.run_one("UP", db, budget, log=lambda *a: None)
out["wall_s"]=round(time.monotonic()-t0,2)
print(json.dumps({k:out.get(k) for k in ("status","new_rows","panel_total","tested","passed","sec","sec_ingest","sec_eval","ingest_done","budget_skipped_eval","note","split_rolled","run_key")}, ensure_ascii=False, default=str))
