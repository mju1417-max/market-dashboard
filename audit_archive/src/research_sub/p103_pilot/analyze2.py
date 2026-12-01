#!/usr/bin/env python3
"""P103 분석 2: 기준선 보정 급변 반응·역방향 대조·김프 조건부·비용."""
import json, numpy as np
from pathlib import Path
D = Path("data")
uni = json.loads((D/"universe.json").read_text())["universe"]
ob = json.loads((D/"orderbook_snapshot.json").read_text())
fx = json.loads((D/"fx.json").read_text()); ECB = float(fx["frankfurter"]["rates"]["2026-11-27"]["KRW"])
usdt = {int(r[0]): float(r[2]) for r in json.loads((D/"usdtkrw_1m.json").read_text())}
R = {}
for u in uni:
    d = json.loads((D/"sym"/f"{u['market']}.json").read_text())
    U = {int(r[0]): r for r in d["up"]}; B = {int(r[0]): r for r in d["bn"]}
    ts = sorted(set(U) & set(B))
    if len(ts) < 1000: continue
    arr = lambda i: np.array([U[t][i] for t in ts])
    R[u["market"]] = dict(ts=np.array(ts), o=arr(1), h=arr(2), l=arr(3), c=arr(4),
                          bo=np.array([B[t][1] for t in ts]), bc=np.array([B[t][4] for t in ts]),
                          bq=np.array([B[t][6] for t in ts]), bv=np.array([B[t][5] for t in ts]))
print("syms", len(R))

# 기준선: 전 종목·전 시각의 k분 전방 로그수익률 분포
H = [1,2,3,5,10,15,30,60]
base = {k: [] for k in H}
for m, d in R.items():
    c = d["c"]
    for k in H:
        if len(c) > k: base[k].append(np.log(c[k:]/c[:-k]))
base = {k: np.concatenate([x[np.isfinite(x)] for x in v]) for k, v in base.items()}
base_mean = {k: float(v.mean()*100) for k, v in base.items()}

def events(d, thr, look=3, gap=5, side="bn_up"):
    c = d["bc"] if side.startswith("bn") else d["c"]
    ret = np.full(len(c), np.nan)
    ret[look:] = np.log(c[look:]/c[:-look])
    ev, last = [], -10**9
    for i in range(look+1, len(c)-70):
        ok = (ret[i] >= thr) if side.endswith("up") else (ret[i] <= -thr)
        if ok and i-last >= gap: ev.append(i); last = i
    return ev

out = {"baseline_fwd_pct": base_mean, "n_by_horizon": {str(k): int(len(v)) for k, v in base.items()}, "studies": {}}

# ① 바이낸스 급등 → 업비트 (기준선 대비 초과)
for thr in (0.005, 0.010, 0.020):
    agg = {k: [] for k in H}
    n = 0
    for m, d in R.items():
        for i in events(d, thr, side="bn_up"):
            if i+61 >= len(d["c"]): continue
            entry = d["o"][i+1]; n += 1
            for k in H: agg[k].append(np.log(d["c"][i+k]/entry))
    st = {"n": n}
    for k in H:
        v = np.array(agg[k]); v = v[np.isfinite(v)]
        st[f"t+{k}"] = {"gross_pct": round(float(v.mean()*100), 4), "excess_vs_base_pct": round(float(v.mean()*100 - base_mean[k]), 4),
                        "median_pct": round(float(np.median(v)*100), 4), "n": int(len(v)),
                        "t_stat": round(float(v.mean()/(v.std(ddof=1)/np.sqrt(len(v)))), 2) if len(v) > 2 else None}
    out["studies"][f"bn_up_{thr}"] = st

# ② 바이낸스 급락 → 업비트 (숏 불가·참고)
for thr in (0.010, 0.020):
    agg = {k: [] for k in H}; n = 0
    for m, d in R.items():
        for i in events(d, thr, side="bn_dn"):
            if i+61 >= len(d["c"]): continue
            entry = d["o"][i+1]; n += 1
            for k in H: agg[k].append(np.log(d["c"][i+k]/entry))
    st = {"n": n}
    for k in H:
        v = np.array(agg[k]); v = v[np.isfinite(v)]
        st[f"t+{k}"] = {"gross_pct": round(float(v.mean()*100),4), "excess_vs_base_pct": round(float(v.mean()*100-base_mean[k]),4), "n": int(len(v))}
    out["studies"][f"bn_dn_{thr}"] = st

# ③ 역방향: 업비트 급등 → 바이낸스 (인과 방향 대조)
for thr in (0.010, 0.020):
    agg = {k: [] for k in H}; n = 0
    for m, d in R.items():
        for i in events(d, thr, side="up_up"):
            if i+61 >= len(d["c"]): continue
            entry = d["bo"][i+1]  # 바이낸스 다음 분 시가
            n += 1
            for k in H: agg[k].append(np.log(d["bc"][i+k]/entry))
    st = {"n": n}
    for k in H:
        v = np.array(agg[k]); v = v[np.isfinite(v)]
        st[f"t+{k}"] = {"gross_pct": round(float(v.mean()*100),4), "excess_vs_base_pct": round(float(v.mean()*100-base_mean[k]),4), "n": int(len(v))}
    out["studies"][f"up_up_{thr}"] = st

# ④ 김프(환율 제거) 조건부: 급등 직전 프리미엄 수준 → 이후 업비트 수익
for thr in (0.010,):
    buckets = {"prem_z<-1": [], "|z|<=1": [], "prem_z>1": []}
    for m, d in R.items():
        p = d["c"]/(d["bc"]*np.array([usdt.get(t, ECB) for t in d["ts"]]))-1
        p = np.where(np.isfinite(p), p, np.nan)
        mu = np.nanmean(p); sd = np.nanstd(p)
        if not sd: continue
        for i in events(d, thr, side="bn_up"):
            if i+31 >= len(d["c"]): continue
            z = (p[i]-mu)/sd; e = d["o"][i+1]
            r5 = np.log(d["c"][i+5]/e)*100
            k = "prem_z<-1" if z < -1 else ("prem_z>1" if z > 1 else "|z|<=1")
            buckets[k].append(r5)
    out["studies"][f"premium_cond_{thr}"] = {k: {"n": len(v), "mean_t5_pct": round(float(np.mean(v)),4) if v else None} for k, v in buckets.items()}

# ⑤ 프리미엄 자체의 예측력(전 종목 pooled): dP(1h) → 다음 1h
dp_all, fwd_all, prem_lvl = [], [], []
for m, d in R.items():
    p = d["c"]/(d["bc"]*np.array([usdt.get(t, ECB) for t in d["ts"]]))-1
    for i in range(60, len(p)-60):
        if not np.isfinite(p[i]) or not np.isfinite(p[i-60]): continue
        dp_all.append(p[i]-p[i-60]); fwd_all.append(np.log(d["c"][i+60]/d["c"][i]))
dp_all = np.array(dp_all); fwd_all = np.array(fwd_all)
q = np.percentile(dp_all, [10,25,50,75,90])
bucket = np.digitize(dp_all, q)
out["premium_dp_fwd60"] = {f"q{i}": {"n": int((bucket==i).sum()), "mean_fwd60_pct": round(float(fwd_all[bucket==i].mean()*100),4)} for i in range(5)}
out["premium_corr_dp_fwd"] = round(float(np.corrcoef(dp_all, fwd_all)[0,1]),4)
out["n_pairs"] = int(len(dp_all))

# ⑥ 비용: 호가 스프레드
spr_up = []; spr_bn = []
for u in uni:
    m = u["market"]; o = ob["up"].get(m); b = ob["bn"].get(u["bn"])
    if o: spr_up.append((o["ask"]-o["bid"])/o["bid"]*1e4)
    if b: spr_bn.append((b["ask"]-b["bid"])/b["bid"]*1e4)
spr_up = np.array(spr_up); spr_bn = np.array(spr_bn)
out["spread_bp"] = {"up_p25": round(float(np.percentile(spr_up,25)),1), "up_median": round(float(np.median(spr_up)),1),
    "up_p75": round(float(np.percentile(spr_up,75)),1), "up_p90": round(float(np.percentile(spr_up,90)),1),
    "bn_median": round(float(np.median(spr_bn)),1), "bn_p75": round(float(np.percentile(spr_bn,75)),1),
    "n": len(spr_up), "fx_ecb": ECB, "usdtkrw_median": round(float(np.median(list(usdt.values()))),1)}
# 명목 30종목 기준
top = [p["market"] for p in sorted(json.loads((D/"analysis1.json").read_text())["per_symbol"], key=lambda x: -x["up_quote_24h"])[:30]]
s30 = [ (ob["up"][m]["ask"]-ob["up"][m]["bid"])/ob["up"][m]["bid"]*1e4 for m in top if m in ob["up"]]
b30 = []
for u in uni:
    if u["market"] in top and u["bn"] in ob["bn"]:
        b30.append((ob["bn"][u["bn"]]["ask"]-ob["bn"][u["bn"]]["bid"])/ob["bn"][u["bn"]]["bid"]*1e4)
out["spread_bp_top30"] = {"up_median": round(float(np.median(s30)),1), "bn_median": round(float(np.median(b30)),1), "n": len(s30)}
Path("data/analysis2.json").write_text(json.dumps(out, ensure_ascii=False, indent=1))
print(json.dumps({k: v for k, v in out.items() if k != "studies"}, ensure_ascii=False, indent=1))
for k, st in out["studies"].items():
    print("\n##", k, "n", st.get("n"))
    for h in H:
        if f"t+{h}" in st: print("  ", f"t+{h}", st[f"t+{h}"])
