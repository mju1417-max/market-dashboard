
import importlib.util, os, sqlite3, sys
sys.path.insert(0, "<WORKSPACE>/research")
spec = importlib.util.spec_from_file_location("vcrash", "<WORKSPACE>/research/p55_prospective_shadow_runner.py")
R = importlib.util.module_from_spec(spec); spec.loader.exec_module(R)
db, dec, target = sys.argv[1], float(sys.argv[2]), sys.argv[3]
con = sqlite3.connect(db, timeout=20)
orig_one, orig_ev = R._process_one_exit, R.add_event
R._process_one_exit = lambda *a, **k: orig_one(*a, **k)
def ev(con_, eid, kind, payload):
    if eid == target and str(kind).startswith("exit"):
        os._exit(9)
    return orig_ev(con_, eid, kind, payload)
R.add_event = ev
at = dec + 3700.0
bk = lambda p: dict(best_bid=p, best_ask=p * 1.001, bid_vwap=p, ask_vwap=p * 1.001, bid_fill_krw=2e6,
                    ask_fill_krw=2e6, bid_fillable_1m=True, ask_fillable_1m=True, spread_pct=0.1, levels=30,
                    bids=[(p, 20000.0)], asks=[(p * 1.001, 1e9)], observed_at=int(at - 1), received_at=at,
                    source="upbit_public_ws_orderbook30")
R._process_exits(con, R._open_positions(con), {"KRW-VC1": bk(110.0), "KRW-VC2": bk(220.0)}, at, "v", "tvc")
con.commit()
print("no_crash")
