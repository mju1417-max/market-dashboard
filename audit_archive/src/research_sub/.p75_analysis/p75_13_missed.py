#!/usr/bin/env python3
"""P75 13단계 — 미포착 급등의 구조(왜 놓쳤는가) + 시간대 손실의 원인 진단."""
import json
from datetime import datetime, timezone, timedelta
import numpy as np
import polars as pl

OUT = "<WORKSPACE>/research/.p75_analysis/out"
KST = timezone(timedelta(hours=9))
lt = pl.read_parquet(f"{OUT}/ledger_trades.parquet")
ev = pl.read_parquet(f"{OUT}/surges_UP.parquet")
tr = pl.read_parquet(f"{OUT}/trades_feat.parquet")
g3 = lt.filter((pl.col("track") == "UPBIT_GEN3") & pl.col("signal_epoch").is_not_null()).to_dicts()

COVER = 1794960000   # 2026-11-18 10:40 KST 근방(원장 가동 시작)
ev = ev.filter(pl.col("ts") >= COVER)
sig = {}
for r in g3:
    sig.setdefault(r["symbol"], []).append(int(r["signal_epoch"]))
rows = ev.to_dicts()
capt, miss = [], []
for e in rows:
    ss = sig.get(e["symbol"], [])
    (capt if any(e["ts"] - 900 <= s <= e["ts"] + 300 for s in ss) else miss).append(e)


def med(rs, k):
    v = [r[k] for r in rs if r.get(k) is not None and np.isfinite(r[k])]
    return round(float(np.median(v)), 4) if v else None


out = {"n_events": len(rows), "n_captured": len(capt), "n_missed": len(miss),
       "feature_medians": {k: dict(captured=med(capt, k), missed=med(miss, k))
                           for k in ("gain30", "ret_5", "ret_15", "ret_30", "ret_60", "volx_5", "volx_15",
                                     "rng_comp", "atr_pct_60", "upper_wick_5", "close_pos_5", "dist_hi60",
                                     "rel_str30", "turnover_60", "mkt_medret_30")}}

# 미포착 사건의 상태 분해: 이미 오르던 중 vs 조용한 바닥에서 출발
def bucket(r):
    r15 = r.get("ret_15"); vx = r.get("volx_5")
    if r15 is None or vx is None:
        return "NA"
    if r15 > 1 and vx >= 1.5:
        return "①이미 급등중(모멘텀)"
    if r15 > 1:
        return "②완만한 상승"
    if r15 < -1:
        return "③눌림/하락 후 반등"
    return "④횡보(조용한 바닥)"


def dist(rs):
    d = {}
    for r in rs:
        d.setdefault(bucket(r), []).append(r)
    return {k: dict(n=len(v), share=round(len(v) / len(rs), 4),
                    median_gain30=med(v, "gain30"), median_turnover=med(v, "turnover_60"))
            for k, v in sorted(d.items())}


out["missing_state_mix"] = dist(miss)
out["captured_state_mix"] = dist(capt)
# 시간대·유동성 분해
for k, lab in (("hour_kst", "시간대"), ("turnover_60", "거래대금")):
    if k == "hour_kst":
        d = {}
        for r in miss:
            d.setdefault(int(r["hour_kst"]), []).append(r["gain30"])
        out["missed_by_hour"] = {str(h): dict(n=len(v), median_gain30=round(float(np.median(v)), 3))
                                 for h, v in sorted(d.items())}
    else:
        qs = np.percentile([r["turnover_60"] for r in miss if r.get("turnover_60")], [25, 50, 75, 90])
        out["missed_turnover_quantiles"] = [round(float(q), 0) for q in qs]

# 시간대 손실 원인: GEN3 신호의 시간대별 거래대금·변동성·수신지연
g3f = tr.filter(pl.col("market") == "UP").to_dicts()
byh = {}
for r in g3f:
    if r.get("pnl") is None:
        continue
    h = int(r.get("bar_hour_kst") or 0)
    byh.setdefault(h, []).append(r)
hours = {}
for h, v in sorted(byh.items()):
    hours[str(h)] = dict(n=len(v), mean_pnl=round(float(np.mean([x["pnl"] for x in v])), 3),
                         win=round(float(np.mean([x["pnl"] > 0 for x in v])), 3),
                         median_ret30=med(v, "ret_30"), median_volx5=med(v, "volx_5"),
                         median_turnover=med(v, "turnover_60"), median_relstr=med(v, "rel_str30"),
                         median_rng=med(v, "atr_pct_60"))
out["gen3_hour_profile"] = hours

# 09-13시 vs 그 외 비교(두 전략 교차검증용 원자료)
def block_stats(rs):
    a = [r["pnl"] for r in rs if r.get("pnl") is not None and 9 <= int(r.get("bar_hour_kst") or 0) < 13]
    b = [r["pnl"] for r in rs if r.get("pnl") is not None and not (9 <= int(r.get("bar_hour_kst") or 0) < 13)]
    return dict(n_9_13=len(a), mean_9_13=round(float(np.mean(a)), 3) if a else None,
                n_other=len(b), mean_other=round(float(np.mean(b)), 3) if b else None)
out["gen3_9_13_vs_other"] = block_stats(g3f)
p62 = json.load(open("<WORKSPACE>/research/.p62_causal/executed_ledger.json"))
p30 = [dict(pnl=r["net_full_pct"], bar_hour_kst=int(r["entry_at_kst"][11:13])) for r in p62
       if r.get("h") == 30 and r.get("net_full_pct") is not None]
out["p62h30_9_13_vs_other"] = block_stats(p30)

json.dump(out, open(f"{OUT}/miss_analysis.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps({k: out[k] for k in ("n_events", "n_captured", "n_missed", "missing_state_mix",
                                      "gen3_9_13_vs_other", "p62h30_9_13_vs_other")}, ensure_ascii=False, indent=1))
print("feature_medians", json.dumps(out["feature_medians"], ensure_ascii=False)[:800])
