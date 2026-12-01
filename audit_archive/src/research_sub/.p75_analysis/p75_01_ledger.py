#!/usr/bin/env python3
"""P75 1단계 — 기존 전진 원장 정규화(읽기 전용).

운영 파일은 절대 수정하지 않는다. 원장 JSON을 읽어 표준 스키마(parquet)로 모은다.
출력: .p75_analysis/out/ledger_trades.parquet, ledger_summary.json
"""
import json, os, glob
import polars as pl

ROOT = "<WORKSPACE>"
OUT = f"{ROOT}/research/.p75_analysis/out"
os.makedirs(OUT, exist_ok=True)

SA = f"{ROOT}/scheduled-actions"
SRC = {
    "UPBIT_GEN2":   (f"{SA}/📊-업비트-전진검증-채점/state/forward_trades_gen2.json", "UP"),
    "UPBIT_GEN3":   (f"{SA}/📊-업비트-전진검증-채점/state/forward_trades_gen3.json", "UP"),
    "UP_ZVOL_GATE": (f"{SA}/📊-업비트-전진검증-채점/state/forward_trades_zvol.json", "UP"),
    "KR_S16":       (f"{SA}/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_s16.json", "KR"),
    "KR_VCP":       (f"{SA}/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_vcp.json", "KR"),
    "US_GEN16":     (f"{SA}/🇺🇸-미국주식-패턴-분석/state/forward_trades_gen16.json", "US"),
    "US_WAVE_RANK": (f"{SA}/🇺🇸-미국주식-패턴-분석/state/forward_trades_wave.json", "US"),
}

rows = []
meta = {}
for track, (path, mkt) in SRC.items():
    if not os.path.exists(path):
        meta[track] = {"error": "missing"}
        continue
    d = json.load(open(path))
    closed = d.get("closed", []) or []
    open_ = d.get("open", []) or []
    pend = d.get("pending", []) or []
    meta[track] = {
        "market": mkt,
        "forward_started_at": d.get("forward_started_at") or d.get("started_at"),
        "last_run_at": d.get("last_run_at"),
        "n_closed": len(closed), "n_open": len(open_), "n_pending": len(pend),
        "stats": d.get("stats"),
        "rule": d.get("rule"),
    }
    for c in closed:
        m = c.get("metrics") or {}
        pnl = c.get("pnl_pct")
        rows.append(dict(
            track=track, market=mkt, symbol=c.get("symbol"),
            signal_ts=c.get("signal_bar_ts") or c.get("entry_ts"),
            signal_epoch=c.get("signal_bar_epoch") or c.get("entry_ts_epoch"),
            entry_ts=c.get("entry_ts"), exit_ts=c.get("exit_ts"),
            entry_price=c.get("entry_price"), exit_price=c.get("exit_price"),
            pnl_pct=pnl,
            status=c.get("status"),
            exit_reason=c.get("exit_reason"),
            recv_lag_sec=c.get("recv_lag_sec"),
            entry_delay_sec=c.get("entry_delay_sec"),
            entry_after_decision_sec=c.get("entry_after_decision_sec"),
            cost_pct=c.get("roundtrip_cost_pct"),
            mfe_pct=c.get("mfe_pct"), mae_pct=c.get("mae_pct"),
            hold_sec=c.get("hold_sec"),
            ledger_label=c.get("ledger_label"),
            day_range_pct=m.get("day_range_pct"),
            ret_60m_pct=m.get("ret_60m_pct"),
            intraday_pos=m.get("intraday_pos"),
            turnover_60m=m.get("turnover_60m_krw") or c.get("liquidity_turnover_60m"),
            kst_minute_of_day=m.get("kst_minute_of_day"),
            recommendable=c.get("recommendable"),
            hold_days=c.get("hold_days"),
        ))

cols = ["track","market","symbol","signal_ts","signal_epoch","entry_ts","exit_ts","entry_price","exit_price",
        "pnl_pct","status","exit_reason","recv_lag_sec","entry_delay_sec","entry_after_decision_sec",
        "cost_pct","mfe_pct","mae_pct","hold_sec","ledger_label","day_range_pct","ret_60m_pct",
        "intraday_pos","turnover_60m","kst_minute_of_day","recommendable","hold_days"]
df = pl.DataFrame(rows).select([pl.col(c).cast(pl.Float64, strict=False) if c not in
        ("track","market","symbol","signal_ts","entry_ts","exit_ts","status","exit_reason","ledger_label") else pl.col(c)
        for c in cols])
df = df.with_columns(pl.col("signal_epoch").cast(pl.Int64, strict=False))
df.write_parquet(f"{OUT}/ledger_trades.parquet")

print(df.group_by("track").agg(
    pl.len().alias("n"),
    (pl.col("pnl_pct").is_not_null().sum()).alias("n_pnl"),
    pl.col("pnl_pct").mean().round(4).alias("mean_pnl"),
    pl.col("pnl_pct").sum().round(3).alias("sum_pnl"),
    (pl.col("pnl_pct") > 0).sum().alias("wins"),
    pl.col("pnl_pct").median().round(4).alias("median_pnl"),
).sort("track"))
json.dump(meta, open(f"{OUT}/ledger_meta.json","w"), ensure_ascii=False, indent=1)
print("rows", df.height)
