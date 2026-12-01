#!/usr/bin/env python3
"""6차 수치 재현 확인 — 같은 창(11-15~11-18 23:04)에서 18.4%/81.8% 가 나오는가."""
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import core7 as K

H2_S = K.kst(2026, 11, 15, 0, 0)
H2_E = K.kst(2026, 11, 18, 23, 4)      # 6차 eval 실행 시점 스냅샷
DAY = 86400

t0 = time.monotonic()
tracks = {"S1": 5e7, "GEN3": 1e7, "VOL3X": 5e7, "ACCEL": 5e7}
ev_count = {"all": 0, "d60": 0, "d15": 0}
ev_by_sym = {"d60": {}, "d15": {}}
sig = {r: {} for r in tracks}
nsym = 0
for sym, a in K.load_symbols():
    nsym += 1
    ev, gap = K.find_events(a)
    for e, f in ev:
        if not (H2_S <= e <= H2_E):
            continue
        ev_count["all"] += 1
        for k in ("d60", "d15"):
            if f[k]:
                ev_count[k] += 1
                ev_by_sym[k].setdefault(sym, []).append(e)
    for r, fl in tracks.items():
        idx, meta = K.signals(a, r, fl)
        s = K.to_signals(a, idx, meta["strength"], K.EVENT_COOLDOWN)
        s = [(t, st) for t, st in s if H2_S <= t <= H2_E]
        if s:
            sig[r][sym] = s

out = {"symbols": nsym, "events": ev_count, "detectors": {}}
for r in tracks:
    n = sum(len(v) for v in sig[r].values())
    tp = sum(K.tp_hits([t for t, _ in v], ev_by_sym["d60"].get(s, []))
             for s, v in sig[r].items())
    rec = sum(K.recall_events([t for t, _ in v], ev_by_sym["d60"].get(s, []))
              for s, v in sig[r].items())
    n60 = sum(len(v) for v in ev_by_sym["d60"].values())
    out["detectors"][r] = {
        "signals": n, "signals_per_day": round(n / 4.0, 1),
        "tp": tp, "precision_pct": round(100.0 * tp / n, 2) if n else None,
        "recall_pct": round(100.0 * rec / n60, 2) if n60 else None,
        "fp_per_day": round((n - tp) / 4.0, 1),
    }
print(json.dumps(out, ensure_ascii=False, indent=1))
print("elapsed %.1fs" % (time.monotonic() - t0))
