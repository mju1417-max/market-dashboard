import sys, time, json
sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
sys.path.insert(0, "<WORKSPACE>/research/.p79_track_a")
import numpy as np
import p78_common as C
import p79_feat as F

m = sys.argv[1] if len(sys.argv) > 1 else "UP"
mode = "full" if m in ("UP", "KR") else "regular"
store = C.load_store(m, mode, cutoff=C.CUTOFF_TS)
print(m, "symbols", len(store), flush=True)
idx = C.market_index(store)
look = C.MktLookup(idx)
rng = np.random.default_rng(79)
worst = {}
n_checked = 0
flag_mismatch = 0
t0 = time.time()
syms = list(store)[:120]
for s in syms:
    d = store[s]
    fv = C.features(d)
    ms = d["c"].size
    cand = [ms - 1, ms - 2, ms - 7, max(ms - 120, 0), 300, 250, 240, 241]
    cand += list(rng.integers(240, ms, 6))
    m30, m60 = look.at(d["ts"])
    fv["mkt_med30"], fv["mkt_med60"] = m30, m60
    fv["rel30"] = fv["ret_30"] - m30
    flags = C.pattern_masks(fv, d["c"], C.MARKETS[m]["turnover_floor"], None)
    for i in cand:
        i = int(min(max(i, 0), ms - 1))
        fa = F.features_at(d, i, float(m30[i]), float(m60[i]))
        for k in C.FEATURE_COLS + ["ret_3", "close_pos_15", "range_comp_5_60", "hi60_prev",
                                   "lo60_prev10", "hi240_val", "vm60", "vm2", "turnover_15"]:
            a, b = fv[k][i], fa[k]
            if not (np.isfinite(a) or np.isfinite(b)):
                continue
            diff = abs(float(a) - float(b)) / max(1.0, abs(float(a)))
            if not np.isfinite(diff) or diff > 1e-9:
                worst[k] = max(worst.get(k, 0.0), diff if np.isfinite(diff) else 9e9)
        fa = F.features_at(d, i, float(m30[i]), float(m60[i]))
        pf = F.pattern_flags_at(fa, float(d["c"][i]), C.MARKETS[m]["turnover_floor"])
        for p in F.PATTERNS:
            if bool(pf[p]) != bool(flags[p][i]):
                flag_mismatch += 1
        n_checked += 1
print("checked", n_checked, "indices in %.1fs" % (time.time() - t0))
print("worst rel diff:", json.dumps({k: round(v, 12) for k, v in sorted(worst.items(), key=lambda x: -x[1])[:12]}))
print("feature keys with mismatch:", len(worst), "pattern mismatches:", flag_mismatch)
