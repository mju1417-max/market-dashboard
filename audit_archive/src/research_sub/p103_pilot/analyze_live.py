#!/usr/bin/env python3
"""P103 라이브 분석: 수신 지연·초단위 리드랙·바이낸스 급변 후 업비트 도달시간."""
import json, glob, numpy as np, statistics as st
from pathlib import Path

files = sorted(glob.glob("data/live/live_*.json"))
out = {"files": files, "per_file": [], "pooled": {}}
buckets_all = {}
for f in files:
    d = json.loads(Path(f).read_text())
    syms = d["syms"]; m2b = {m: b for m, b in syms}; b2m = {b: m for m, b in syms}
    bn = {}; up = {}
    lat_bn, lat_up = [], []
    for side, sym, now, exch, p in d["rec"]:
        if side == "bn":
            bn.setdefault(sym, []).append((now, exch, p)); lat_bn.append(now-exch)
        else:
            up.setdefault(sym, []).append((now, exch, p)); lat_up.append(now-exch)
    t0 = min(r[2] for r in d["rec"]); t1 = max(r[2] for r in d["rec"])
    grid = np.arange(t0, t1, 1.0)
    pf = {"file": f, "span_s": round(t1-t0,1), "n_bn": sum(len(v) for v in bn.values()), "n_up": sum(len(v) for v in up.values()),
          "lat_bn_ms": {"p50": round(float(np.percentile(lat_bn,50))*1000,1), "p90": round(float(np.percentile(lat_bn,90))*1000,1),
                        "mean": round(float(np.mean(lat_bn))*1000,1)} if lat_bn else None,
          "lat_up_ms": {"p50": round(float(np.percentile(lat_up,50))*1000,1), "p90": round(float(np.percentile(lat_up,90))*1000,1),
                        "mean": round(float(np.mean(lat_up))*1000,1)} if lat_up else None,
          "lat_bn_clock_note": "now(exch_event)=로컬수신-거래소이벤트, 시계오차 포함"}
    pf["sym_counts"] = {m: [len(bn.get(b, [])), len(up.get(m, []))] for m, b in syms}
    # 초당 마지막가격
    series = {}
    for m, b in syms:
        def ff(rows):
            rows = sorted(rows, key=lambda r: r[0])
            if len(rows) < 20: return None
            ts = np.array([r[0] for r in rows]); px = np.array([r[2] for r in rows])
            idx = np.searchsorted(ts, grid, side="right") - 1
            v = np.where(idx >= 0, px[np.clip(idx, 0, len(px)-1)], np.nan)
            return v
        a = ff(bn.get(b, [])); u = ff(up.get(m, []))
        if a is not None and u is not None: series[m] = (a, u)
    # 1초 수익률 리드랙
    lc = {}
    for L in range(-3, 16):
        X, Y = [], []
        for m, (a, u) in series.items():
            ra = np.diff(np.log(a)); ru = np.diff(np.log(u))
            if L >= 0: X.append(ra[:len(ra)-L] if L else ra); Y.append(ru[L:])
            else: X.append(ra[-L:]); Y.append(ru[:len(ru)+L])
        X = np.concatenate(X); Y = np.concatenate(Y); k = np.isfinite(X)&np.isfinite(Y)
        lc[L] = round(float(np.corrcoef(X[k], Y[k])[0,1]),4)
    pf["lag_corr_1s"] = {str(k): v for k, v in lc.items()}
    # 이벤트: 바이낸스 5초 급변 → 업비트 도달시간
    reach = {0.5: [], 0.8: []}
    ev_list = []
    for m, (a, u) in series.items():
        n = len(grid)
        for i in range(5, n-31):
            mv = np.log(a[i]/a[i-5])
            if abs(mv) < 0.0025: continue
            # 20초 전 대비 이미 이동한 양
            base = u[i-5]
            if not np.isfinite(base) or base <= 0: continue
            prof = []
            for k in range(1, 21):
                r = np.log(u[i+k]/base)
                prof.append(r)
            if not all(np.isfinite(prof)): continue
            final = prof[-1]
            if abs(final) < 0.001: continue
            hit = {}
            for frac in reach:
                tgt = frac*final
                hit[frac] = next((k for k, r in enumerate(prof, 1) if (r*tgt > 0 and abs(r) >= abs(tgt))), None)
                if hit[frac] is not None: reach[frac].append(hit[frac])
            ev_list.append({"m": m, "i": i, "bn_move": round(float(mv)*100,3), "up_20s": round(float(final)*100,3),
                            "ratio": round(float(final/mv),3), "hit50": hit[0.5], "hit80": hit[0.8]})
    pf["n_events"] = len(ev_list)
    if ev_list:
        rat = [e["ratio"] for e in ev_list]
        pf["event_ratio_med"] = round(float(np.median(rat)),3)
        pf["reach_50_med_s"] = float(np.median(reach[0.5])) if reach[0.5] else None
        pf["reach_80_med_s"] = float(np.median(reach[0.8])) if reach[0.8] else None
        pf["reach_50_never_pct"] = round(100*(1-len(reach[0.5])/len(ev_list)),1)
        pf["events_sample"] = sorted(ev_list, key=lambda e: -abs(e["bn_move"]))[:8]
    out["per_file"].append(pf)
    for m, v in series.items(): buckets_all.setdefault(m, []).append(v)

Path("data/live_analysis.json").write_text(json.dumps(out, ensure_ascii=False, indent=1))
for pf in out["per_file"]:
    print(json.dumps({k: v for k, v in pf.items() if k != "sym_counts"}, ensure_ascii=False, indent=1)[:2200])
    print("sym_counts", pf["sym_counts"])
