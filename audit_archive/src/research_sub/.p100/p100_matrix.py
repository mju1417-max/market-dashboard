#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p100 매트릭스 드라이버 — 시장×변형×진입지연을 한 프로세스에서 실행하고 통합 JSON 저장."""
import json, os, sys, time
import numpy as np
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p100_core as C

RUNS = [("lag", 5), ("mild", 5), ("deep", 5), ("lag", 1), ("lag", 10)]
OUT = os.path.dirname(os.path.abspath(__file__))

def main(mkts):
    allres = {}
    p = os.path.join(OUT, "matrix.json")
    if os.path.exists(p):
        allres = json.load(open(p))
    for m in mkts:
        t0 = time.time()
        g = C.load(m); F = C.features(g)
        cfg = C.cfg_for(m); ms = C.liq_set(g, cfg["liq_top"]); maps = C.corr_maps(g, F, cfg, ms)
        print(f"[{m}] grid {g['C'].shape} liq {len(ms)} ({time.time()-t0:.0f}s)", flush=True)
        allres.setdefault(m, {})
        for var, lag in RUNS:
            key = f"{var}_lag{lag}"
            t1 = time.time()
            res, R, ev, *_ = C.run(m, lag=lag, variant=var, g=g, F=F, maps=maps, ms=ms)
            allres[m][key] = res
            if key == "lag_lag5":
                np.savez_compressed(os.path.join(OUT, f"events_{m}.npz"), ev=ev,
                                    **{k: v for k, v in R.items() if isinstance(v, np.ndarray) and len(v) == len(ev)})
            print(f"   {key}: n={res['n_events']} ({time.time()-t1:.0f}s)", flush=True)
            json.dump(allres, open(p, "w"), ensure_ascii=False, indent=1, default=str)
        print(f"[{m}] done {time.time()-t0:.0f}s", flush=True)

if __name__ == "__main__":
    main(sys.argv[1:] or ["UP", "KR", "US"])
