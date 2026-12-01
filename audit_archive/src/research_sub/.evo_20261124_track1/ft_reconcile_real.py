import importlib.util, json, os
HERE=os.path.dirname(os.path.abspath(__file__))
spec=importlib.util.spec_from_file_location("ft", os.path.join(HERE,"ft_patched.py"))
FT=importlib.util.module_from_spec(spec); spec.loader.exec_module(FT)
FT.ARCHIVE_DIR=os.path.join(HERE,"ftstate")
st,_=FT.load_state(__import__("pathlib").Path(os.path.join(HERE,"ftstate","forward_trades_gen3.json")),
                   "UPBIT_GEN3", "2026-11-18T17:29:11")
rep=FT.reconcile_state(st)
# 1회성 이관 시드: 이미 사라진 확정 21건(ids 1~21, 합 -21.1498)을 명시하면 닫힌다
st2=json.loads(json.dumps(st))
st2["stats"]["settled_dropped_n"]=21
st2["stats"]["settled_dropped_sum_pnl_pct"]=-21.1498
rep2=FT.reconcile_state(st2)
print(json.dumps({"current":rep,"after_migration_seed":rep2}, ensure_ascii=False, indent=1))
json.dump({"current":rep,"after_migration_seed":rep2}, open(os.path.join(HERE,"ft_reconcile_real.json"),"w"), ensure_ascii=False, indent=1)
