#!/usr/bin/env python3
"""P75 12단계 — 동일 표본 A/B(필터 후보) + 무작위 부분표본 대조(거래 수 감소 착시 가드).

A(기준선) = UPBIT_GEN3 120분 고정청산 실제 체결 (원장 그대로, 비용 = 원장 0.2% / 보수 1.0%)
B(후보)   = A 에서 사전 정의 필터를 적용한 동일 표본 부분집합 (진입가·청산가·비용 동일)
가드      = B 의 표본 크기와 같은 무작위 부분표본 2,000회의 평균 분포 → B 평균의 백분위
자본재배치 = 3슬롯·1백만원 가상 자본으로 시간순 시뮬레이션(차단 거래의 슬롯이 후속 거래로 넘어감)
출력: out/ab.json
"""
import json
from datetime import datetime, timezone, timedelta
import numpy as np
import polars as pl

OUT = "<WORKSPACE>/research/.p75_analysis/out"
rng = np.random.default_rng(20261123)
KST = timezone(timedelta(hours=9))


def st(x):
    x = np.asarray([v for v in x if v is not None and np.isfinite(v)], float)
    if len(x) < 2:
        return dict(n=int(len(x)), mean=None)
    m = rng.choice(x, (2000, len(x))).mean(axis=1)
    eq = np.cumsum(x); peak = np.maximum.accumulate(eq)
    return dict(n=int(len(x)), mean=round(float(x.mean()), 4), median=round(float(np.median(x)), 4),
                sum=round(float(x.sum()), 3), win=round(float((x > 0).mean()), 4),
                ci95=[round(float(np.percentile(m, 2.5)), 4), round(float(np.percentile(m, 97.5)), 4)],
                mdd=round(float((eq - peak).min()), 3), sd=round(float(x.std(ddof=1)), 4))


def subset_pvalue(all_x, sub_x, n_draw=2000):
    """B 평균이 '같은 크기 무작위 부분표본'보다 얼마나 극단인지(단측 p)."""
    n = len(sub_x)
    all_x = np.asarray(all_x, float)
    idx = np.argsort(rng.random((n_draw, len(all_x))), axis=1)[:, :n]
    draws = all_x[idx].mean(axis=1)
    return dict(p_one_sided=round(float((draws >= float(np.mean(sub_x))).mean()), 4),
                random_mean_p50=round(float(np.percentile(draws, 50)), 4),
                random_mean_p95=round(float(np.percentile(draws, 95)), 4))


lt = pl.read_parquet(f"{OUT}/ledger_trades.parquet")
tr = pl.read_parquet(f"{OUT}/trades_feat.parquet")
pw = pl.read_parquet(f"{OUT}/gen3_pwatch.parquet")

g3 = lt.filter((pl.col("track") == "UPBIT_GEN3") & pl.col("pnl_pct").is_not_null())
g3 = g3.join(tr.filter(pl.col("market") == "UP").select(
    ["symbol", "t", "ret_5", "ret_15", "ret_30", "ret_60", "volx_5", "volx_15", "rng_comp",
     "atr_pct_60", "upper_wick_5", "dist_hi60", "rel_str30", "turnover_60"]),
    left_on=["symbol", "signal_epoch"], right_on=["symbol", "t"], how="left")
g3 = g3.with_columns(((pl.col("signal_epoch") // 300) * 300).alias("tick_pw"))
g3 = g3.join(pw.select(["market", "tick", "p_watch"]).rename({"market": "symbol"}),
             left_on=["symbol", "tick_pw"], right_on=["symbol", "tick"], how="left")
rows = g3.to_dicts()
for r in rows:
    r["hour"] = datetime.fromtimestamp(int(r["signal_epoch"]), KST).hour if r.get("signal_epoch") else None
    r["pnl_cons"] = r["pnl_pct"] - 0.8 if r["pnl_pct"] is not None else None

A = rows
x = np.array([r["pnl_pct"] for r in A], float)

FILTERS = {
    "B1_추격금지(ret30<=-0.5%)": lambda r: r.get("ret_30") is not None and r["ret_30"] <= -0.5,
    "B2_변동성압축(rng_comp<=0.25)": lambda r: r.get("rng_comp") is not None and r["rng_comp"] <= 0.25,
    "B3_손실시간대제외(09-12,20-22 KST)": lambda r: r.get("hour") is not None and not (9 <= r["hour"] < 13 or 20 <= r["hour"] < 23),
    "B3a_09-13시만제외": lambda r: r.get("hour") is not None and not (9 <= r["hour"] < 13),
    "B4_P76_PWATCH50(p>=0.1022)": lambda r: r.get("p_watch") is not None and r["p_watch"] >= 0.1022,
    "B5_수신지연<=180s": lambda r: r.get("recv_lag_sec") is not None and r["recv_lag_sec"] <= 180,
    "B6_소액거래대금제외(TV<5억)": lambda r: (r.get("turnover_60") or 0) < 5e8,
    "B7_복합(B1&B3)": lambda r: (r.get("ret_30") is not None and r["ret_30"] <= -0.5)
                              and (r.get("hour") is not None and not (9 <= r["hour"] < 13 or 20 <= r["hour"] < 23)),
    "B9_09-13시&저변동(range<5%)만제외": lambda r: not ((r.get("hour") is not None and 9 <= r["hour"] < 13) and (r.get("day_range_pct") or 0) < 5),
    "B10_고변동(range>=10%)만": lambda r: (r.get("day_range_pct") or 0) >= 10,
    "B8_복합(B1&B4)": lambda r: (r.get("ret_30") is not None and r["ret_30"] <= -0.5)
                              and (r.get("p_watch") is not None and r["p_watch"] >= 0.1022),
}

ab = {"A_baseline": dict(basic=st(x), conservative=st([r["pnl_cons"] for r in A]),
                         symbols=len({r["symbol"] for r in A})),
      "sample": dict(n_rows=len(A), note="UPBIT_GEN3 120분 고정청산 실제 체결. 비용 기본 0.2%(원장), 보수 1.0%"),
      "arms": {}}

# 자본 재배치 시뮬레이터(3슬롯·1백만원·동시보유 한도)
def simulate(rows_sub, slots=3, slot_krw=1_000_000):
    evs = []
    for r in rows_sub:
        if not r.get("entry_ts") or not r.get("exit_ts"):
            continue
        e = int(r["entry_ts_epoch"]) if r.get("entry_ts_epoch") else int(datetime.strptime(r["entry_ts"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
        x_ = int(r["exit_ts_epoch"]) if r.get("exit_ts_epoch") else int(datetime.strptime(r["exit_ts"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
        evs.append((e, x_, r["pnl_pct"]))
    evs.sort()
    free_at = [0.0] * slots
    taken = 0; realized = []
    for e, x_, p in evs:
        j = min(range(slots), key=lambda k: free_at[k])
        if free_at[j] <= e:
            free_at[j] = x_; taken += 1; realized.append(p)
    eq = np.cumsum(realized); peak = np.maximum.accumulate(eq)
    return dict(n_available=len(evs), n_taken=taken, sum_pnl_pct=round(float(np.sum(realized)), 3),
                mean_pct=round(float(np.mean(realized)), 4) if realized else None,
                mdd_pct_points=round(float((eq - peak).min()), 3) if len(eq) else None)

ab["A_baseline"]["capital_sim"] = simulate(A)
for name, fn in FILTERS.items():
    sub = [r for r in A if fn(r)]
    if len(sub) < 10:
        ab["arms"][name] = dict(n=len(sub), note="표본 부족")
        continue
    sx = np.array([r["pnl_pct"] for r in sub], float)
    d = dict(basic=st(sx), conservative=st([r["pnl_cons"] for r in sub]),
             keep_rate=round(len(sub) / len(A), 4),
             vs_random=subset_pvalue(x, sx),
             capital_sim=simulate(sub),
             delta_mean=round(float(sx.mean() - x.mean()), 4),
             delta_sum=round(float(sx.sum() - x.sum()), 3))
    # 연속성: 날짜별 부호
    byday = {}
    for r in sub:
        day = r["entry_ts"][:10] if r.get("entry_ts") else "NA"
        byday.setdefault(day, []).append(r["pnl_pct"])
    d["by_day"] = {k: dict(n=len(v), mean=round(float(np.mean(v)), 3)) for k, v in sorted(byday.items())}
    d["days_positive"] = f"{sum(1 for v in byday.values() if np.mean(v) > 0)}/{len(byday)}"
    ab["arms"][name] = d

json.dump(ab, open(f"{OUT}/ab.json", "w"), ensure_ascii=False, indent=1)
print("A:", ab["A_baseline"]["basic"], ab["A_baseline"]["capital_sim"])
for k, v in ab["arms"].items():
    if v.get("basic"):
        print(f"{k:42s} n={v['basic']['n']:4d} mean={v['basic']['mean']:+.3f} ci={v['basic']['ci95']} "
              f"WR={v['basic']['win']:.3f} p_rand={v['vs_random']['p_one_sided']:.3f} days+={v['days_positive']} "
              f"cap={v['capital_sim']['n_taken']}/{v['capital_sim']['sum_pnl_pct']}")
