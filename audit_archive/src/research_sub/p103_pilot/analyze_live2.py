#!/usr/bin/env python3
"""P103 라이브 분석 2: 거래 단위 이벤트로 '바이낸스 급변 → 업비트 반영' 초 단위 측정."""
import json, glob, numpy as np
from pathlib import Path
files = sorted(glob.glob("data/live/live_*.json"))
allrec = []
syms = None
for f in files:
    d = json.loads(Path(f).read_text()); syms = d["syms"]; allrec += d["rec"]
m2b = {m: b for m, b in syms}; b2m = {b: m for m, b in syms}
bn, up = {}, {}
for side, sym, now, exch, p in allrec:
    if side == "bn": bn.setdefault(sym, []).append((exch, now, p))
    else: up.setdefault(sym, []).append((exch, now, p))
for k in bn: bn[k].sort()
for k in up: up[k].sort()

res = {"files": len(files), "n_rec": len(allrec)}
lat_bn = np.array([(now-exch) for side, s, now, exch, p in allrec if side == "bn"])
lat_up = np.array([(now-exch) for side, s, now, exch, p in allrec if side == "up"])
res["recv_minus_exch_ms"] = {"bn_p50": round(float(np.percentile(lat_bn,50))*1000,1), "bn_p90": round(float(np.percentile(lat_bn,90))*1000,1),
    "up_p50": round(float(np.percentile(lat_up,50))*1000,1), "up_p90": round(float(np.percentile(lat_up,90))*1000,1),
    "note": "로컬시계-거래소이벤트시각. 두 값의 차이는 시계오차가 상쇄된 상대 지연"}

def up_at(sym, t):
    """t 시각 직전(≤t) 마지막 업비트 체결가"""
    rows = up.get(sym, [])
    i = np.searchsorted([r[0] for r in rows], t, side="right")-1
    return rows[i][2] if i >= 0 else None

ev = []
for b, rows in bn.items():
    m = b2m.get(b)
    if not m or m not in up: continue
    U = up[m]
    for i in range(1, len(rows)-1):
        t_prev, _, p_prev = rows[i-1]; t, _, p = rows[i]
        if p_prev <= 0: continue
        mv = np.log(p/p_prev)
        if abs(mv) < 0.0015: continue          # 0.15% 이상 단일 체결 급변
        base = up_at(m, t_prev)               # 급변 직전 업비트 가격
        if not base or base <= 0: continue
        # 급변 직후 업비트 가격들
        j = np.searchsorted([r[0] for r in U], t, side="right")
        first = U[j] if j < len(U) else None
        out = {"m": m, "t": t, "bn_move_pct": round(float(mv)*100,3)}
        if first:
            out["first_gap_s"] = round(float(first[0]-t),3)
            out["first_refl"] = round(float(np.log(first[2]/base)/mv),3)
        for lab, sec in (("1s",1),("3s",3),("10s",10),("30s",30),("60s",60)):
            k = np.searchsorted([r[0] for r in U], t+sec, side="right")-1
            if k >= 0 and U[k][0] >= t-30:
                out[lab] = round(float(np.log(U[k][2]/base)/mv),3)
        if "first_refl" in out: ev.append(out)

res["n_events"] = len(ev)
def agg(key):
    v = np.array([e[key] for e in ev if key in e and np.isfinite(e[key])])
    if not len(v): return None
    return {"n": int(len(v)), "p25": round(float(np.percentile(v,25)),3), "median": round(float(np.median(v)),3),
            "p75": round(float(np.percentile(v,75)),3), "mean": round(float(v.mean()),3), "share_ge_0.8": round(float((v>=0.8).mean()*100),1)}
res["reflected_fraction_of_bn_move"] = {k: agg(k) for k in ("first_refl","1s","3s","10s","30s","60s")}
res["first_gap_s"] = agg("first_gap_s")
res["by_symbol"] = {}
for m in sorted(set(e["m"] for e in ev)):
    vs = [e.get("30s") for e in ev if e["m"] == m and e.get("30s") is not None]
    res["by_symbol"][m] = {"n": len(vs), "median_refl_30s": round(float(np.median(vs)),3) if vs else None}
res["events_top"] = sorted(ev, key=lambda e: -abs(e["bn_move_pct"]))[:12]
Path("data/live_analysis2.json").write_text(json.dumps(res, ensure_ascii=False, indent=1))
print(json.dumps({k: v for k, v in res.items() if k not in ("events_top","by_symbol")}, ensure_ascii=False, indent=1))
print("by_symbol", json.dumps(res["by_symbol"], ensure_ascii=False))
print("top", json.dumps(res["events_top"][:6], ensure_ascii=False))
