import json, sys, time, importlib.util
spec=importlib.util.spec_from_file_location("ar_patched","<WORKSPACE>/research/.evo_20261124_track1/ar/ar_patched.py")
AR=importlib.util.module_from_spec(spec); spec.loader.exec_module(AR)
budget=float(sys.argv[1]); db=sys.argv[2]
t0=time.monotonic()
out=AR.run_one("UP", db, budget, log=lambda *a: None)
out["wall_s"]=round(time.monotonic()-t0,2)
print(json.dumps({k:out.get(k) for k in ("status","new_rows","tested","passed","sec","sec_ingest","sec_eval","ingest_done","run_key","note")}, ensure_ascii=False, default=str))
