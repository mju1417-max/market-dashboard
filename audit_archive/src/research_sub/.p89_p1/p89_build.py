#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 P1 — 1단계: 원장 스냅숏 고정 + 거래 단위 특징/성과 테이블 구축 (읽기 전용).

- 기준 시점: 2026-11-26 18:20:00 KST (= GPT 89차 지시 접수 시각). settled_at <= 기준시각 만.
- 원장: GEN3(forward_trades_gen3.json + closed archive) 와 ZVOL.
- 1분봉: scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db (mode=ro).
- 산출: research/.p89_p1/trades.parquet, snapshot.json
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
FS = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state")
UP_DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
OUT = os.path.join(WS, "research", ".p89_p1")
KST = timezone(timedelta(hours=9))
CUTOFF = "2026-11-26T18:20:00"
FEE, SLIP = 0.0005, 0.0005
RT = 1 - (1 - FEE) * (1 - SLIP) * (1 - FEE) * (1 - SLIP)
RT_PCT = RT * 100  # 0.1999


def net_pct(entry, exit_):
    return (exit_ * (1 - FEE) * (1 - SLIP)) / (entry * (1 + FEE) * (1 + SLIP)) * 100 - 100


def load_closed(name: str):
    d = json.load(open(os.path.join(FS, name)))
    rows = {t["id"]: t for t in d.get("closed", [])}
    arch = os.path.join(FS, "forward_trades_closed_archive.jsonl")
    if name.endswith("gen3.json") and os.path.exists(arch):
        for line in open(arch):
            line = line.strip()
            if not line:
                continue
            o = json.loads(line)
            rows.setdefault(o["id"], o)
    closed = [t for t in rows.values() if t.get("status") == "closed" and t.get("pnl_pct") is not None]
    return d, closed


def main():
    os.makedirs(OUT, exist_ok=True)
    snap = {"cutoff_kst": CUTOFF, "cost": {"fee": FEE, "slip": SLIP, "roundtrip_pct": round(RT_PCT, 4)}}

    gen3_state, gen3_all = load_closed("forward_trades_gen3.json")
    zvol_state, zvol_all = load_closed("forward_trades_zvol.json")
    gen2_state, gen2_all = load_closed("forward_trades_gen2.json")

    cut_ep = int(datetime.fromisoformat(CUTOFF).replace(tzinfo=KST).timestamp())

    def upto(rows):
        # 기준은 청산 시각(exit_ts_epoch). settled_at 은 정산 지연이 섞여 있어 병기만 한다.
        return [t for t in rows if (t.get("exit_ts_epoch") or 0) <= cut_ep]

    def counts_at(rows, when):
        ep = int(datetime.fromisoformat(when).replace(tzinfo=KST).timestamp())
        return sum(1 for t in rows if (t.get("exit_ts_epoch") or 0) <= ep)

    g3 = upto(gen3_all)
    zv = upto(zvol_all)
    snap["ledger"] = {
        "cutoff_rule": "exit_ts_epoch <= 2026-11-26T18:20:00+09:00 (청산 예정 시각 기준)",
        "GEN3_multi_cutoff": {w: counts_at(gen3_all, w) for w in
                             ("2026-11-26T17:20:00", "2026-11-26T17:40:00", "2026-11-26T18:00:00", "2026-11-26T18:20:00")},
        "GEN3_closed_at_cutoff": len(g3),
        "ZVOL_closed_at_cutoff": len(zv),
        "total_at_cutoff": len(g3) + len(zv),
        "GEN3_closed_now": len(gen3_all),
        "ZVOL_closed_now": len(zvol_all),
        "GEN3_n_closed_field": gen3_state["stats"].get("n_closed"),
        "GEN3_entries": gen3_state["stats"].get("entries"),
        "GEN3_open": len(gen3_state.get("open", [])),
        "GEN3_no_fill": gen3_state["stats"].get("no_fill"),
        "GEN3_by_day_at_cutoff": {},
        "ZVOL_by_day_at_cutoff": {},
        "GEN2_closed": len(gen2_all),
        "GEN2_note": "GEN2는 신호 0건(규칙 미발화)으로 청산 원장이 없다",
    }
    for tag, rows in (("GEN3_by_day_at_cutoff", g3), ("ZVOL_by_day_at_cutoff", zv)):
        cnt = {}
        for t in rows:
            day_ = (t.get("settled_at") or "")[:10]
            cnt[day_] = cnt.get(day_, 0) + 1
        snap["ledger"][tag] = dict(sorted(cnt.items()))

    # ---------- 거래 테이블 ----------
    recs = []
    for t in g3:
        recs.append(dict(t, book="GEN3"))
    for t in zv:
        recs.append(dict(t, book="ZVOL"))
    df = pd.DataFrame(recs)
    keep = ["book", "id", "symbol", "signal_bar_ts", "signal_bar_epoch", "bar_close_epoch", "signal_bar_close",
            "decision_epoch", "entry_ts_epoch", "entry_price", "exit_ts_epoch", "exit_price", "pnl_pct",
            "mfe_pct", "mae_pct", "exit_reason", "hold_sec", "settled_at", "recv_lag_sec",
            "entry_delay_sec", "entry_after_decision_sec", "ledger_label", "net_entry_price"]
    for c in keep:
        if c not in df.columns:
            df[c] = np.nan
    df = df[keep + ["metrics"]].copy()
    met = pd.json_normalize(df["metrics"])
    df = pd.concat([df.drop(columns=["metrics"]).reset_index(drop=True), met.reset_index(drop=True)], axis=1)
    df["settled_at"] = pd.to_datetime(df["settled_at"], format="mixed", errors="coerce")
    df["day_kst"] = df["settled_at"].dt.tz_localize(None).dt.strftime("%Y-%m-%d")
    df["win"] = df["pnl_pct"] > 0
    df["entry_gap_pct"] = (df["entry_price"] / df["signal_bar_close"] - 1) * 100
    df["signal_to_entry_min"] = (df["entry_ts_epoch"] - df["bar_close_epoch"]) / 60.0
    df["decision_to_entry_sec"] = df["entry_ts_epoch"] - df["decision_epoch"]
    df["signal_to_decision_sec"] = df["decision_epoch"] - df["bar_close_epoch"]
    df["hour_kst"] = pd.to_datetime(df["entry_ts_epoch"], unit="s", utc=True).dt.tz_convert(KST).dt.hour
    df["minute_of_day"] = df["kst_minute_of_day"]

    # ---------- 1분봉 ----------
    syms = sorted(df["symbol"].dropna().unique().tolist())
    con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True, timeout=60)
    con.execute("pragma busy_timeout=60000")
    q = f"select market, ts_utc, open, high, low, close, volume from candles_1m where market in ({','.join(['?']*len(syms))})"
    bars = pd.read_sql_query(q, con, params=syms)
    con.close()
    bars["epoch"] = (pd.to_datetime(bars["ts_utc"], utc=True).dt.tz_localize(None).astype("datetime64[s]").astype("int64"))
    bars = bars.sort_values(["market", "epoch"]).reset_index(drop=True)
    snap["bars"] = {"rows": int(len(bars)), "symbols": len(syms),
                    "from": str(bars["ts_utc"].min()), "to": str(bars["ts_utc"].max())}

    # per-symbol numpy for fast lookups
    idx = {}
    for m, g in bars.groupby("market", sort=False):
        ep = g["epoch"].to_numpy()
        idx[m] = (ep, g["open"].to_numpy(), g["high"].to_numpy(), g["low"].to_numpy(), g["close"].to_numpy())

    def bar_at(m, ts):
        """ts 이하 가장 가까운 봉의 (epoch, close, high, low)."""
        if m not in idx:
            return None
        ep, o, h, lo, c = idx[m]
        j = int(np.searchsorted(ep, ts, side="right")) - 1
        if j < 0:
            return None
        return int(ep[j]), float(c[j]), float(h[j]), float(lo[j])

    def window(m, t0, t1):
        if m not in idx:
            return None
        ep, o, h, lo, c = idx[m]
        a = int(np.searchsorted(ep, t0, side="left"))
        b = int(np.searchsorted(ep, t1, side="right"))
        if b <= a:
            return None
        return h[a:b], lo[a:b], c[a:b], ep[a:b]

    rows = []
    for r in df.itertuples(index=False):
        d = r._asdict()
        m = d["symbol"]
        # 반사실: 신호봉 종가 진입, 신호봉+120분 종가 청산
        sig_ep = d.get("signal_bar_epoch")
        if pd.notna(sig_ep) and pd.notna(d.get("signal_bar_close")) and d["signal_bar_close"] > 0:
            e1 = int(sig_ep) + 7200
            sat = bar_at(m, e1 + 60)
            if sat and sat[0] <= e1 + 300:
                d["cf_sigclose_120_net"] = net_pct(d["signal_bar_close"], sat[1])
                d["cf_sigclose_120_px"] = sat[1]
        # 실제 청산가 검증 + 24h/72h 보유
        ent, px = d.get("entry_price"), d.get("exit_price")
        if pd.notna(ent) and pd.notna(px) and ent:
            d["net_check_pct"] = net_pct(ent, px)
        if pd.notna(d.get("entry_ts_epoch")) and pd.notna(ent) and ent:
            for hz, sec in (("24h", 86400), ("72h", 259200)):
                tgt = int(d["entry_ts_epoch"]) + sec
                sat = bar_at(m, tgt)
                if sat and sat[0] >= tgt - 3600:
                    d[f"hold_{hz}_net"] = net_pct(ent, sat[1])
                    d[f"hold_{hz}_mature"] = 1
                    d[f"hold_{hz}_lag_sec"] = tgt - sat[0]
                else:
                    d[f"hold_{hz}_mature"] = 0
                    d[f"hold_{hz}_lag_sec"] = np.nan
        # 120분 경로 MFE/MAE (원장 값 대조용)
        if pd.notna(d.get("entry_ts_epoch")):
            w = window(m, int(d["entry_ts_epoch"]), int(d["entry_ts_epoch"]) + 7200)
            if w:
                h, lo, c, ep = w
                d["mfe_bar_pct"] = (h.max() / ent - 1) * 100 if ent else np.nan
                d["mae_bar_pct"] = (lo.min() / ent - 1) * 100 if ent else np.nan
                d["path_bars"] = len(c)
        rows.append(d)
    td = pd.DataFrame(rows)
    td.to_pickle(os.path.join(OUT, "trades.pkl"))
    snap["trades_table"] = {"rows": int(len(td)), "cols": int(td.shape[1]),
                            "cf_available": int(td["cf_sigclose_120_net"].notna().sum()) if "cf_sigclose_120_net" in td else 0,
                            "hold24_mature": int(td["hold_24h_mature"].sum()) if "hold_24h_mature" in td else 0,
                            "hold72_mature": int(td["hold_72h_mature"].sum()) if "hold_72h_mature" in td else 0}
    if "net_check_pct" in td:
        diff = (td["net_check_pct"] - td["pnl_pct"]).abs()
        snap["ledger_recompute"] = {"max_abs_diff_pp": float(diff.max()), "median_abs_diff_pp": float(diff.median()),
                                    "n": int(diff.notna().sum())}
    json.dump(snap, open(os.path.join(OUT, "snapshot.json"), "w"), ensure_ascii=False, indent=1, default=str)
    print(json.dumps(snap, ensure_ascii=False, indent=1, default=str)[:4000])


if __name__ == "__main__":
    main()
