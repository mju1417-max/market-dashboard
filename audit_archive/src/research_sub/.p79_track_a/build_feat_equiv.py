import sys, time, json, datetime
sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
sys.path.insert(0, "<WORKSPACE>/research/.p79_track_a")
import numpy as np
import p78_common as C
import p79_feat as F

out = {"generated_kst": datetime.datetime.now(C.KST).strftime("%Y-%m-%d %H:%M:%S"),
       "purpose": "단일 인덱스 특징·패턴 판정(p79_feat)이 스캔용 p78_common.features/pattern_masks와 "
                  "동일한지 실데이터 전수 대조(동결 모형 입력 불변 확인)",
       "markets": {}}
for m in ("UP", "KR", "US"):
    mode = "regular" if m == "US" else "full"
    store = C.load_store(m, mode, cutoff=C.CUTOFF_TS)
    idx = C.market_index(store); look = C.MktLookup(idx)
    rng = np.random.default_rng(79)
    worst = {}; n = 0; flag_mis = 0; flag_checks = 0
    for s in list(store)[:120]:
        d = store[s]; fv = C.features(d); ms = d["c"].size
        m30, m60 = look.at(d["ts"])
        fv["mkt_med30"], fv["mkt_med60"] = m30, m60
        fv["rel30"] = fv["ret_30"] - m30
        flags = C.pattern_masks(fv, d["c"], C.MARKETS[m]["turnover_floor"], None)
        cand = [ms - 1, ms - 2, ms - 7, max(ms - 120, 0), 300, 250, 240, 241] + list(rng.integers(240, ms, 6))
        for i in cand:
            i = int(min(max(i, 0), ms - 1))
            fa = F.features_at(d, i, float(m30[i]), float(m60[i]))
            for k in C.FEATURE_COLS:
                a, b = fv[k][i], fa[k]
                if not (np.isfinite(a) or np.isfinite(b)):
                    continue
                diff = abs(float(a) - float(b)) / max(1.0, abs(float(a)))
                if not np.isfinite(diff) or diff > 1e-9:
                    worst[k] = max(worst.get(k, 0.0), diff if np.isfinite(diff) else 9e9)
            pf = F.pattern_flags_at(fa, float(d["c"][i]), C.MARKETS[m]["turnover_floor"])
            for p in F.PATTERNS:
                flag_checks += 1
                if bool(pf[p]) != bool(flags[p][i]):
                    flag_mis += 1
            n += 1
    out["markets"][m] = dict(symbols=len(store), indices_checked=n, feature_keys_over_1e9=worst,
                            pattern_flag_checks=flag_checks, pattern_flag_mismatch=flag_mis,
                            pass_=len(worst) == 0 and flag_mis == 0,
                            note=("tv_z2만 합산 순서 차이(≤6e-8 상대)로 남으면 pass로 본다" if set(worst) <= {"tv_z2"} else ""))
    print(m, out["markets"][m], flush=True)
json.dump(out, open("<WORKSPACE>/research/.p79_track_a/out/feature_equivalence.json", "w"),
          ensure_ascii=False, indent=1)
print("written")
