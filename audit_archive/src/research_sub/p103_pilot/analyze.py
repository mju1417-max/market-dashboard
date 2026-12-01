#!/usr/bin/env python3
"""P103 분석: 바이낸스→업비트 선행 시차·김프 괴리·비용차감 기대수익 실측."""
import json, math, statistics as st
from pathlib import Path
import numpy as np

D = Path("data")
uni = json.loads((D/"universe.json").read_text())["universe"]
ob = json.loads((D/"orderbook_snapshot.json").read_text())
fx = json.loads((D/"fx.json").read_text())
usdt = {int(r[0]): float(r[2]) for r in json.loads((D/"usdtkrw_1m.json").read_text())}
ECB = float(fx["frankfurter"]["rates"]["2026-11-27"]["KRW"])

def load(m):
    d = json.loads((D/"sym"/f"{m}.json").read_text())
    return d["up"], d["bn"]

def lr(a,b):
    return math.log(b/a)

R = {}
per_sym = []
for u in uni:
    m = u["market"]
    up, bn = load(m)
    U = {int(r[0]): r for r in up}
    B = {int(r[0]): r for r in bn}
    ts = sorted(set(U) & set(B))
    if len(ts) < 1000: continue
    o = np.array([U[t][1] for t in ts]); c = np.array([U[t][4] for t in ts])
    bo = np.array([B[t][1] for t in ts]); bc = np.array([B[t][4] for t in ts])
    bq = np.array([B[t][6] for t in ts]); bv = np.array([B[t][5] for t in ts])
    uv = np.array([U[t][6] for t in ts])
    r_up = np.diff(np.log(c), prepend=np.nan)
    r_bn = np.diff(np.log(bc), prepend=np.nan)
    # 시장내재 환율 (KRW-USDT) 시계열 정렬, 없으면 ECB
    fxr = np.array([usdt.get(t, np.nan) for t in ts])
    prem = c/(bc*np.where(np.isnan(fxr), ECB, fxr)) - 1     # 코인 고유 프리미엄(환율 제거)
    prem_ecb = c/(bc*ECB) - 1
    o_up = ob["up"].get(m, {}); o_bn = ob["bn"].get(u["bn"], {})
    if o_up:
        spr = (o_up["ask"]-o_up["bid"])/o_up["bid"]
    else: spr = np.nan
    R[m] = dict(ts=ts, o=o, c=c, bo=bo, bc=bc, r_up=r_up, r_bn=r_bn, prem=prem, prem_ecb=prem_ecb,
                bq=bq, bv=bv, uv=uv, spr=spr, bn=u["bn"], base=u["base"], price=c[-1])
    per_sym.append(dict(market=m, bn=u["bn"], n_min=len(ts),
        up_last=float(c[-1]), bn_last=float(bc[-1]), ecb_prem=float(np.nanmean(prem_ecb)),
        usdtkrw=float(np.nanmedian(fxr)), prem_med=float(np.nanmedian(prem)),
        prem_sd=float(np.nanstd(prem)), spr_bp=float(spr*1e4) if spr==spr else None,
        bn_spread_bp=float((o_bn["ask"]-o_bn["bid"])/o_bn["bid"]*1e4) if o_bn else None,
        up_quote_24h=u["up_acc_24h"]))

print("symbols", len(R))

def zs(x):
    x = np.asarray(x, float); s = np.nanstd(x)
    return (x-np.nanmean(x))/s if s > 0 else x*0

# ── 1) 동시 상관 · 리드랙 (1분 로그수익률)
lags = list(range(-3, 16))
lag_corr = {}
pool_bn = np.concatenate([zs(R[m]["r_bn"][1:]) for m in R])
for L in lags:
    xs, ys = [], []
    for m in R:
        rb, ru = R[m]["r_bn"], R[m]["r_up"]
        if L >= 0: xs.append(rb[1:len(rb)-L] if L else rb[1:]); ys.append(ru[1+L:])
        else: xs.append(rb[1-L:]); ys.append(ru[1:len(ru)+L])
    xs = np.concatenate(xs); ys = np.concatenate(ys)
    ok = np.isfinite(xs) & np.isfinite(ys)
    lag_corr[L] = float(np.corrcoef(xs[ok], ys[ok])[0,1])
print("lagcorr", {k: round(v,4) for k,v in lag_corr.items()})

# ── 2) 캡처율: 바이낸스 3분 급등 을 같은 분/다음 분에 업비트가 얼마나 따라갔나
def shock_events(m, thr=0.010, look=3, gap=5):
    d = R[m]; c = d["c"]; ts = d["ts"]
    rb3 = np.array([np.nan]*len(c))
    rb3[look:] = np.log(c[look:]*0+1)*0 + np.log(d["bc"][look:]/d["bc"][:-look])
    ev = []
    last = -10**9
    for i in range(look+1, len(c)-70):
        if rb3[i] >= thr and i-last >= gap:
            ev.append(i); last = i
    return ev, rb3

rows = []
for thr in (0.005, 0.010, 0.020):
    agg = {k: [] for k in (1,2,3,5,10,15,30,60)}
    cap_same, cap_next, pre_cap = [], [], []
    for m in R:
        ev, rb3 = shock_events(m, thr)
        d = R[m]
        for i in ev:
            if i+61 >= len(d["c"]): continue
            up_o = d["o"][i+1]; bmove = np.log(d["bc"][i]/d["bc"][i-3])
            if up_o <= 0: continue
            base_up = d["c"][i]
            cap_same.append((d["c"][i]/d["o"][i]-1)/bmove if bmove else np.nan)   # 같은 분 업비트 반응
            cap_next.append((up_o/base_up-1)/bmove if bmove else np.nan)          # 다음 분 시가 갭
            pre_cap.append((base_up/d["c"][i-3]-1)/bmove if bmove else np.nan)    # 이미 3분 동조
            for k in agg:
                agg[k].append(np.log(d["c"][i+k]/up_o))
    res = {"thr": thr, "n_events": len(agg[1])}
    for k, v in agg.items():
        v = np.array(v); v = v[np.isfinite(v)]
        res[f"t+{k}"] = {"mean_pct": round(float(v.mean()*100),4), "median_pct": round(float(np.median(v)*100),4),
                         "hit_gt_0": round(float((v>0).mean()*100),1), "hit_gt_0.3": round(float((v>0.003).mean()*100),1)}
    res["cap_same_min_med"] = round(float(np.nanmedian(cap_same)),3)
    res["cap_next_open_med"] = round(float(np.nanmedian(cap_next)),3)
    res["cap_pre_3m_med"] = round(float(np.nanmedian(pre_cap)),3)
    rows.append(res)

# ── 3) 프리미엄 조건부
prem_stats = []
allret = {}
for m in R:
    d = R[m]
    p = d["prem"]
    med = np.nanmedian(p)
    # 1시간 전 대비 프리미엄 변화 → 다음 60분 업비트 수익
    dp = np.array([p[i]-p[i-60] if i>=60 else np.nan for i in range(len(p))])
    fwd = np.array([np.log(d["c"][i+60]/d["c"][i]) if i+60 < len(d["c"]) else np.nan for i in range(len(p))])
    ok = np.isfinite(dp) & np.isfinite(fwd)
    q = np.nanpercentile(dp[ok], [10,25,50,75,90])
    buckets = {"dP<=p10": [], "p10~p25": [], "p25~p75": [], "p75~p90": [], "dP>=p90": []}
    for i in np.where(ok)[0]:
        v = dp[i]
        b = ("dP<=p10" if v<=q[0] else "p10~p25" if v<=q[1] else "p25~p75" if v<=q[3] else "p75~p90" if v<=q[4] else "dP>=p90")
        buckets[b].append(fwd[i])
    prem_stats.append({"market": m, "prem_med_pct": round(float(med)*100,3), "prem_sd_pct": round(float(np.nanstd(p))*100,3),
        "fwd60_by_dP": {k: (round(float(np.mean(v))*100,4) if v else None) for k,v in buckets.items()},
        "q": [round(float(x),6) for x in q]})

# ── 4) 비용
cost = {}
for m in R:
    d = R[m]
    if d["spr"] == d["spr"]:
        cost[m] = {"spread_bp": round(float(d["spr"])*1e4,2), "roundtrip_cost_pct": round(float(d["spr"])*100+0.10,3)}
  
out = {"asof": ob["asof"], "ecb_usdkrw": ECB, "n_symbols": len(R),
       "per_symbol": per_sym, "lag_corr": {str(k): round(v,4) for k,v in lag_corr.items()},
       "shock_study": rows, "premium_conditional": prem_stats, "cost": cost}
(D/"analysis1.json").write_text(json.dumps(out, ensure_ascii=False, indent=1))
print(json.dumps({"lag":out["lag_corr"],"shock":[ {k:v for k,v in r.items() if k!="thr"} | {"thr":r["thr"]} for r in rows]}, ensure_ascii=False, indent=1)[:3000])
