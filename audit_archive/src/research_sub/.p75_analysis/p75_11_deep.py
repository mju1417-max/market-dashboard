#!/usr/bin/env python3
"""P75 11단계 — 손실 원인 심층 분해(원본 1분봉 기반 반사실 실험 포함).

① GEN3 120분 고정청산의 구조: MFE/MAE 분포, '실현 대비 최대 기회' 반납량
② 동일 진입가·동일 비용에서 청산정책만 바꾼 반사실(TP/SL·트레일·보유단축)
③ 진입 지연(수신·확인 지연)이 만드는 가격 손실 실측(신호봉 종가 대비 실제 진입가)
④ 시간대 × 유동성 × 변동성 3중 교차에서 손실이 어디에 몰리는지
⑤ ZVOL/GEN16 청산사유별 손익 기여
출력: out/deep.json
"""
import json, sqlite3
from datetime import datetime, timezone, timedelta
import numpy as np
import polars as pl

ROOT = "<WORKSPACE>"; OUT = f"{ROOT}/research/.p75_analysis/out"
UP = f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
rng = np.random.default_rng(7611)


def rom(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True); c.execute("PRAGMA query_only=ON"); return c


def ci(x, n=2000):
    x = np.asarray([v for v in x if v is not None and np.isfinite(v)], float)
    if len(x) < 3:
        return [None, None]
    m = rng.choice(x, (n, len(x))).mean(axis=1)
    return [round(float(np.percentile(m, 2.5)), 4), round(float(np.percentile(m, 97.5)), 4)]


def st(x):
    x = np.asarray([v for v in x if v is not None and np.isfinite(v)], float)
    if not len(x):
        return dict(n=0)
    return dict(n=int(len(x)), mean=round(float(x.mean()), 4), median=round(float(np.median(x)), 4),
                sum=round(float(x.sum()), 3), win=round(float((x > 0).mean()), 4), ci95=ci(x))


def mdd(x):
    eq = np.cumsum(np.asarray(x, float)); peak = np.maximum.accumulate(eq)
    return round(float((eq - peak).min()), 3) if len(eq) else None


lt = pl.read_parquet(f"{OUT}/ledger_trades.parquet")
up = lt.filter((pl.col("market") == "UP") & pl.col("pnl_pct").is_not_null())
rows = up.to_dicts()
c = rom(UP)
bars_cache = {}


def bars(sym):
    if sym not in bars_cache:
        rr = c.execute("select ts_utc,high,low,close from candles_1m where market=? order by ts_utc", (sym,)).fetchall()
        ts = np.array([int(datetime.strptime(x[0][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp()) for x in rr], np.int64)
        bars_cache[sym] = (ts, np.array([x[1] for x in rr], float), np.array([x[2] for x in rr], float),
                           np.array([x[3] for x in rr], float))
    return bars_cache[sym]


def path(sym, entry_epoch, minutes=120):
    ts, h, l, cl = bars(sym)
    i = int(np.searchsorted(ts, entry_epoch))
    j = int(np.searchsorted(ts, entry_epoch + minutes * 60, side="right"))
    if i >= len(ts):
        return None
    return ts, h, l, cl, i, j


def simulate_tpsl(sym, entry_epoch, entry_px, tp, sl, minutes, cost):
    p = path(sym, entry_epoch, minutes)
    if not p:
        return None
    ts, h, l, cl, i, j = p
    for k in range(i, min(j, len(ts))):
        if l[k] <= entry_px * (1 + sl / 100):      # 같은 봉 내 동시 도달은 손절 우선(보수적)
            return sl - cost
        if h[k] >= entry_px * (1 + tp / 100):
            return tp - cost
    if j - 1 < len(ts) and j - 1 >= i:
        return (cl[j - 1] / entry_px - 1) * 100 - cost
    return None


deep = {"gen3": {}, "exits": {}, "delay": {}, "cells": {}}

# ① MFE/MAE 구조
g3 = [r for r in rows if r["track"] == "UPBIT_GEN3"]
mfe = np.array([r.get("mfe_pct") if r.get("mfe_pct") is not None else np.nan for r in g3], float)
mae = np.array([r.get("mae_pct") if r.get("mae_pct") is not None else np.nan for r in g3], float)
pnl = np.array([r["pnl_pct"] for r in g3], float)
give_back = mfe - pnl
deep["gen3"]["n"] = len(g3)
deep["gen3"]["mfe"] = dict(q={str(q): round(float(np.nanpercentile(mfe, q)), 3) for q in (10, 25, 50, 75, 90, 95)},
                           share_ge5=round(float(np.nanmean(mfe >= 5)), 4),
                           share_ge3=round(float(np.nanmean(mfe >= 3)), 4))
deep["gen3"]["mae"] = dict(q={str(q): round(float(np.nanpercentile(mae, q)), 3) for q in (10, 25, 50, 75, 90, 5)},
                           share_le_m3=round(float(np.nanmean(mae <= -3)), 4),
                           share_le_m5=round(float(np.nanmean(mae <= -5)), 4))
deep["gen3"]["give_back"] = dict(median=round(float(np.nanmedian(give_back)), 3),
                                 mean=round(float(np.nanmean(give_back)), 3),
                                 share_ge2=round(float(np.nanmean(give_back >= 2)), 4),
                                 among_mfe5=dict(n=int(np.nansum(mfe >= 5)),
                                                 mean_pnl=round(float(np.nanmean(pnl[mfe >= 5])), 3),
                                                 median_give_back=round(float(np.nanmedian(give_back[mfe >= 5])), 3)))
deep["gen3"]["realized"] = st(pnl.tolist())
# ② 청산정책 반사실(동일 진입가·동일 비용 0.2%)
pol = {}
for name, tp, sl, mins in [("TP5/SL3/120", 5, -3, 120), ("TP3/SL1.5/60", 3, -1.5, 60),
                           ("TP2/SL1/30", 2, -1, 30), ("TP4/SL2/120", 4, -2, 120),
                           ("SL3/120(손절만)", 99, -3, 120), ("보유30분", 99, -99, 30),
                           ("보유60분", 99, -99, 60)]:
    vals = []
    for r in g3:
        if r.get("entry_ts_epoch") is None and r.get("entry_ts") is None:
            continue
        ep = r.get("entry_ts_epoch")
        if not ep:
            ep = int(datetime.strptime(r["entry_ts"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
        px = r.get("entry_price")
        if not px:
            continue
        if name.startswith("보유"):
            p = path(r["symbol"], int(ep), mins)
            if not p:
                continue
            ts, h, l, cl, i, j = p
            if j - 1 < len(ts):
                vals.append((cl[j - 1] / px - 1) * 100 - 0.2)
        else:
            v = simulate_tpsl(r["symbol"], int(ep), px, tp, sl, mins, 0.2)
            if v is not None:
                vals.append(v)
    pol[name] = st(vals) | {"mdd": mdd(vals)}
deep["gen3"]["policy_counterfactual"] = pol

# ③ 진입 지연 손실: 신호봉 종가 대비 실제 진입가
dl = []
for r in g3:
    if not r.get("entry_price"):
        continue
    if "signal_bar_close" in r and r["signal_bar_close"]:
        dl.append((r["entry_price"] / r["signal_bar_close"] - 1) * 100)
# 원장에 signal_bar_close 없으면 DB에서 신호봉 종가 조회
if not dl:
    for r in g3:
        if not r.get("entry_price") or not r.get("signal_epoch"):
            continue
        ts, h, l, cl = bars(r["symbol"])
        i = int(np.searchsorted(ts, int(r["signal_epoch"])))
        if i < len(ts):
            dl.append((r["entry_price"] / cl[i] - 1) * 100)
dl = np.array(dl, float)
lag = np.array([r.get("recv_lag_sec") if r.get("recv_lag_sec") is not None else np.nan for r in g3], float)
ok = np.isfinite(dl) & np.isfinite(lag)
deep["delay"] = dict(n=int(ok.sum()),
                     entry_vs_signalbar_close_median=round(float(np.nanmedian(dl)), 3),
                     entry_vs_signalbar_close_mean=round(float(np.nanmean(dl)), 3),
                     share_worse=round(float(np.nanmean(dl > 0)), 4),
                     corr_lag_vs_entrypremium=round(float(np.corrcoef(lag[ok], dl[ok])[0, 1]), 4) if ok.sum() > 10 else None,
                     by_lag={})
for lo, hi, lab in [(0, 180, "<=3분"), (180, 300, "3-5분"), (300, 600, "5-10분"), (600, 10**9, ">10분")]:
    m = ok & (lag >= lo) & (lag < hi)
    if m.sum():
        deep["delay"]["by_lag"][lab] = dict(n=int(m.sum()), median_entry_premium=round(float(np.median(dl[m])), 3),
                                            mean_pnl=round(float(np.nanmean(pnl[m])), 3),
                                            win=round(float(np.nanmean(pnl[m] > 0)), 3))

# ④ 시간대 × 유동성 × 변동성
def cell(r):
    h = None
    if r.get("signal_epoch"):
        h = datetime.fromtimestamp(int(r["signal_epoch"]), timezone(timedelta(hours=9))).hour
    hb = "09-12" if h is not None and 9 <= h < 13 else ("20-23" if h is not None and 20 <= h < 24 else "기타")
    tv = r.get("turnover_60m") or 0
    tb = "TV<5억" if tv < 5e8 else ("5-20억" if tv < 2e9 else ">=20억")
    dr = r.get("day_range_pct") or 0
    vb = "range<5%" if dr < 5 else ("5-10%" if dr < 10 else ">=10%")
    return f"{hb}|{tb}|{vb}"


cells = {}
for r in g3:
    cells.setdefault(cell(r), []).append(r["pnl_pct"])
deep["cells"] = {k: st(v) for k, v in sorted(cells.items(), key=lambda kv: -len(kv[1]))}

# ⑤ 청산사유별 기여(ZVOL/GEN16)
for tr in ("UP_ZVOL_GATE", "US_GEN16"):
    sub = [r for r in lt.to_dicts() if r["track"] == tr and r["pnl_pct"] is not None]
    by = {}
    for r in sub:
        by.setdefault(r.get("exit_reason") or "NA", []).append(r["pnl_pct"])
    deep["exits"][tr] = {k: st(v) for k, v in by.items()}
    deep["exits"][tr + "_total"] = st([r["pnl_pct"] for r in sub])

json.dump(deep, open(f"{OUT}/deep.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps({k: deep["gen3"][k] for k in ("n", "give_back")}, ensure_ascii=False))
print("policy:", json.dumps({k: {kk: v[kk] for kk in ("n", "mean", "median", "win", "ci95", "mdd")} for k, v in pol.items()}, ensure_ascii=False))
print("delay:", json.dumps(deep["delay"], ensure_ascii=False)[:600])
print("exits:", json.dumps(deep["exits"], ensure_ascii=False)[:500])
