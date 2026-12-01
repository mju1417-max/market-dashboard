
import importlib.util, json, os, sqlite3, sys
sys.path.insert(0, "<WORKSPACE>/research")
spec = importlib.util.spec_from_file_location("p56crash", "<WORKSPACE>/research/p55_prospective_shadow_runner.py")
R = importlib.util.module_from_spec(spec); spec.loader.exec_module(R)
db, dec = sys.argv[1], float(sys.argv[2])
con = sqlite3.connect(db, timeout=20)
orig_one, orig_ev = R._process_one_exit, R.add_event
def one(con_, p, books, now, run_id, tick_id, round_iso, diag):
    return orig_one(con_, p, books, now, run_id, tick_id, round_iso, diag)
def ev(con_, event_id, kind, payload):
    if event_id == sys.argv[3] and str(kind).startswith("exit"):
        os._exit(9)          # 커밋 없이 프로세스 즉사(크래시)
    return orig_ev(con_, event_id, kind, payload)
R._process_one_exit, R.add_event = one, ev
at = dec + 3700.0
books = {"KRW-CR1": dict(best_bid=110.0, best_ask=110.1, bid_vwap=110.0, ask_vwap=110.1, bid_fill_krw=2e6,
                         ask_fill_krw=2e6, bid_fillable_1m=True, ask_fillable_1m=True, spread_pct=0.1,
                         levels=30, bids=[(110.0, 20000.0)], asks=[(110.1, 1e9)], observed_at=int(at - 1),
                         received_at=at, source="upbit_public_ws_orderbook30"),
         "KRW-CR2": dict(best_bid=220.0, best_ask=220.1, bid_vwap=220.0, ask_vwap=220.1, bid_fill_krw=2e6,
                         ask_fill_krw=2e6, bid_fillable_1m=True, ask_fillable_1m=True, spread_pct=0.1,
                         levels=30, bids=[(220.0, 20000.0)], asks=[(220.1, 1e9)], observed_at=int(at - 1),
                         received_at=at, source="upbit_public_ws_orderbook30")}
R._process_exits(con, R._open_positions(con), books, at, "p56", "tk-p56-crash")
con.commit()
print("no_crash")
