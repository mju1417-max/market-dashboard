#!/usr/bin/env python3
"""P75 8단계 — 3군 비교(성공/실패/미포착) + 승패 결정변수(AUC·효과크기·분위 손익).

성공/실패: 전진 원장 closed(pnl 기준) + 신호봉 특징(trades_feat.parquet)
미포착   : 급등 사건 원장(surges_<M>.parquet) 중, 같은 시장 원장이 실제 가동 중이던 구간에서
           해당 종목 신호(±매칭창)가 전혀 없던 사건
출력: out/groups.json
"""
import json, numpy as np
import polars as pl

OUT = "<WORKSPACE>/research/.p75_analysis/out"
MATCH_BEFORE, MATCH_AFTER = 900, 300   # 사건 t 기준 -15분 ~ +5분 신호 매칭

tr = pl.read_parquet(f"{OUT}/trades_feat.parquet")
lt = pl.read_parquet(f"{OUT}/ledger_trades.parquet")

FEATS = ["ret_5", "ret_15", "ret_30", "ret_60", "volx_5", "volx_15", "rng_comp",
         "atr_pct_60", "upper_wick_5", "close_pos_5", "dist_hi60", "rel_str30", "turnover_60"]

# 원장 가동 구간(시장별) — 신호가 존재할 수 있었던 시점
COVER = {"UP": ("2026-11-18T10:54:59", None), "KR": ("2026-11-18T19:37:16", None), "US": ("2026-11-17T21:41:27", None)}


def summarize(df, label, extra=None):
    out = dict(label=label, n=len(df))
    if not len(df):
        return out
    for f in FEATS:
        if f in df.columns:
            v = df[f].drop_nulls().to_numpy()
            v = v[np.isfinite(v)]
            if len(v):
                out[f] = dict(median=round(float(np.median(v)), 4), mean=round(float(v.mean()), 4),
                              p25=round(float(np.percentile(v, 25)), 4), p75=round(float(np.percentile(v, 75)), 4))
    if "bar_hour_kst" in df.columns:
        h = df["bar_hour_kst"].drop_nulls().to_numpy()
        if len(h):
            hist = np.bincount(h.astype(int), minlength=24)
            out["hour_hist"] = [round(float(x / hist.sum()), 3) for x in hist]
    if extra:
        out.update(extra)
    return out


groups = {}
for mkt in ("UP", "KR", "US"):
    t = tr.filter(pl.col("market") == mkt)
    if not len(t):
        continue
    win = t.filter(pl.col("pnl") > 0)
    loss = t.filter(pl.col("pnl") <= 0)
    ev = pl.read_parquet(f"{OUT}/surges_{mkt}.parquet")
    lo = int(np.datetime64(COVER[mkt][0]).astype("datetime64[s]").astype("int64"))
    # 원장이 가동된 구간의 사건만 대상
    ev = ev.filter(pl.col("ts") >= lo)
    sig_ts = {}
    for r in t.select(["symbol", "t"]).to_dicts():
        sig_ts.setdefault(r["symbol"], []).append(int(r["t"]))
    missed_rows = []
    captured = 0
    for e in ev.to_dicts():
        ss = sig_ts.get(e["symbol"], [])
        if any(e["ts"] - MATCH_BEFORE <= s <= e["ts"] + MATCH_AFTER for s in ss):
            captured += 1
        else:
            missed_rows.append(e)
    miss = pl.DataFrame(missed_rows) if missed_rows else pl.DataFrame()
    groups[mkt] = dict(
        coverage_start_kst=COVER[mkt][0],
        n_signals=int(t.height), n_win=int(win.height), n_loss=int(loss.height),
        n_events_in_cover=int(ev.height), n_events_captured=captured,
        n_events_missed=int(miss.height),
        miss_rate=round(miss.height / ev.height, 4) if ev.height else None,
        success=summarize(win, "성공(수익 거래)"),
        failure=summarize(loss, "실패(손실 거래)"),
        missed=summarize(miss, "미포착(놓친 급등)") if len(miss) else dict(n=0),
    )
    # 미포착 vs 포착사건 특징 차이
    cap_rows = [e for e in ev.to_dicts() if e not in missed_rows]
    for f in FEATS:
        def med(rows):
            v = [r[f] for r in rows if r.get(f) is not None and np.isfinite(r[f])]
            return float(np.median(v)) if v else None
        if f in ev.columns:
            groups[mkt].setdefault("captured_vs_missed", {})[f] = dict(
                captured_median=med(cap_rows), missed_median=med(missed_rows))

json.dump(groups, open(f"{OUT}/groups.json", "w"), ensure_ascii=False, indent=1)
for m, g in groups.items():
    print(m, "signals", g["n_signals"], "events", g["n_events_in_cover"], "captured", g["n_events_captured"],
          "missed", g["n_events_missed"], "miss_rate", g["miss_rate"])
    for k in ("success", "failure", "missed"):
        s = g[k]
        print("  ", k, s.get("n"), {f: (s.get(f) or {}).get("median") for f in ("ret_5", "ret_15", "ret_30", "ret_60", "volx_5", "rng_comp", "dist_hi60", "upper_wick_5")})
