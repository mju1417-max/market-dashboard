import cProfile, pstats, io, sys, json, time
sys.path.insert(0,'<WORKSPACE>/research')
import auto_researcher as AR
# fresh copy of run_key state: use the current copy (run already completed 272 → will be no_new_data).
pr=cProfile.Profile(); pr.enable()
out=AR.run_one("UP","<WORKSPACE>/research/.evo_20261124_track1/ar/ledger.db",38,log=lambda *a:None)
pr.disable()
print(json.dumps({k:out.get(k) for k in ("status","new_rows","tested","sec","sec_ingest","sec_eval")}, ensure_ascii=False))
s=io.StringIO(); ps=pstats.Stats(pr,stream=s).sort_stats('cumulative'); ps.print_stats(18); print(s.getvalue()[:3500])
