#!/usr/bin/env python3
"""P118 2단계 — 특징 행렬·전방 결과 캐시 + 사건 전수 집계(역추출 기반)."""
import json
import sys
import time

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p118")
import lib118 as L

IDX = {"UP": "KRW-BTC", "KR": "^KS11", "US": "^GSPC"}


def main(mk):
    t0 = time.time()
    con = __import__("sqlite3").connect(f"file:{L.DB}?mode=ro", uri=True)
    if mk == "UP":
        idxmap = {r[0]: r[1] for r in con.execute("select date,close from bars where market='UP' and symbol='KRW-BTC'")}
    else:
        idxmap = L.index_series(con, IDX[mk])
    con.close()
    d = L.build_features(mk, IDX[mk], idx_map=idxmap)
    np.savez(L.BASE + f"feat_{mk}.npz", **{k: v for k, v in d.items() if k != "names"}, names=d["names"])
    F = d["F"]
    print(mk, "rows", len(F), "features", F.shape[1], "sec", round(time.time() - t0, 1), flush=True)
    print(" coverage", {L.FEATS[j]: round(float(np.isfinite(F[:, j]).mean()), 3) for j in range(L.NF)}, flush=True)
    # 사건 전수 집계: 진입(익일 시가) 후 H일 내 +5/+10% 도달
    E, HI = d["E"], d["HI"]
    cen = {}
    valid_entry = np.isfinite(E)
    for H in L.HORIZONS:
        hh = np.nanmax(HI[:, :H], axis=1)
        fin = np.isfinite(hh)
        for tp in (0.05, 0.10, 0.15):
            hit = valid_entry & fin & (hh / E - 1 >= tp)
            cen[f"H{H}_tp{int(tp*100)}"] = int(hit.sum())
    json.dump(cen, open(L.BASE + f"census_{mk}.json", "w"), indent=1)
    print(" census", cen, flush=True)


if __name__ == "__main__":
    for mk in (sys.argv[1:] or ["UP", "KR", "US"]):
        main(mk)
