#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P80 트랙C 공통 — 후보 로드·폴드·포트폴리오(진입시점 고정 회계).
"""
from __future__ import annotations

import glob

import numpy as np
import polars as pl

OUT = "<WORKSPACE>/research/.p80_track_c/out"
COST = {"UP": 0.20, "KR": 0.41, "US": 0.20}
E0, SLOTS, COOLDOWN = 100.0, 3, 1800


def load_cand(market, families=None):
    fs = sorted(glob.glob(f"{OUT}/cand_{market}_s*_*.parquet"))
    d = pl.concat([pl.read_parquet(f) for f in fs], how="diagonal_relaxed")
    if families:
        d = d.filter(pl.col("family").is_in(families))
    return d.sort(["ts", "symbol", "family"])


def load_all(market):
    return load_cand(market)


def folds_for(market, days):
    """시장별 시간순 폴드. UP=3 확장창, KR/US=1 분할(전반 학습/후반 검증)."""
    days = sorted(int(x) for x in days)
    if market == "UP":
        cuts = [(days[:30], days[30:50]), (days[:50], days[50:70]), (days[:70], days[70:])]
        out = []
        for i, (tr, te) in enumerate(cuts):
            out.append(dict(name=f"F{i+1}", train=set(tr), test=set(te)))
        return out
    n = len(days)
    k = max(1, int(round(n * 0.6)))
    return [dict(name="F1", train=set(days[:k]), test=set(days[k:]))]


def day_str(market, dayidx):
    """일 인덱스 → KST 달력 날짜. dayidx = (ts + offset)//86400 이므로 그 자체가 KST 날짜 일수다."""
    from datetime import datetime, timezone
    return datetime.fromtimestamp(int(dayidx) * 86400, timezone.utc).strftime("%Y-%m-%d")


def portfolio(trades, rule="net", slots=SLOTS, cooldown=COOLDOWN, e0=E0, off=0):
    """진입시점 고정 3슬롯 회계(79차 트랙C 수정본과 동일 규칙).

    trades: dict(symbol, entry_ts, exit_ts, net, score, pattern)
    """
    tr = [t for t in trades if t.get("exit_ts") is not None and np.isfinite(t["exit_ts"])
          and np.isfinite(t[rule])]
    tr.sort(key=lambda t: (t["entry_ts"], -t.get("score", 0.0), t["symbol"], str(t.get("pattern", ""))))
    cash = float(e0)
    open_pos = []
    last = {}
    daycnt = {}
    gate = dict(cooldown=0, slot=0, cap=0, no_cash=0)
    fills = []
    peak_eq = e0
    mdd = 0.0
    mdd_mtm = 0.0
    curve = []
    for t in tr:
        ent = t["entry_ts"]
        still = []
        for p in sorted(open_pos, key=lambda x: (x["exit_ts"], x["symbol"])):
            if p["exit_ts"] <= ent:
                cash += p["notional"] * (1.0 + p["net"] / 100.0)
            else:
                still.append(p)
        open_pos = still
        if t["symbol"] in last and ent - last[t["symbol"]] < cooldown:
            gate["cooldown"] += 1
            continue
        if len(open_pos) >= slots:
            gate["slot"] += 1
            continue
        eq_cost = cash + sum(p["notional"] for p in open_pos)
        notional = min(cash, eq_cost / slots)
        if notional <= 1e-9:
            gate["no_cash"] += 1
            continue
        open_pos.append(dict(symbol=t["symbol"], exit_ts=t["exit_ts"], notional=notional,
                             net=t[rule], entry_ts=ent, t=t))
        cash -= notional
        last[t["symbol"]] = ent
        fills.append(open_pos[-1])
    # 자본곡선(실현): 청산 시각 순
    eq = e0
    for p in sorted(fills, key=lambda x: (x["exit_ts"], x["symbol"])):
        eq += p["notional"] * p["net"] / 100.0
        peak_eq = max(peak_eq, eq)
        mdd = max(mdd, (peak_eq - eq) / peak_eq * 100.0)
        curve.append((int(p["exit_ts"]), round(eq, 4)))
    nets = np.array([p["net"] for p in fills], float)
    return dict(n_candidates=len(tr), n_filled=len(fills), skipped=gate,
                mean_net=round(float(nets.mean()), 4) if nets.size else None,
                win_rate=round(float((nets > 0).mean()), 4) if nets.size else None,
                equity_end=round(float(eq), 4), portfolio_return_pct=round(float(eq / e0 - 1) * 100, 3),
                realized_mdd_pct=round(float(mdd), 3),
                n_days=len({(int(p["entry_ts"]) + off) // 86400 for p in fills}),
                mean_notional=round(float(np.mean([p["notional"] for p in fills])), 4) if fills else None)


def boot_ci(x, reps=2000, seed=80):
    x = np.asarray([v for v in x if np.isfinite(v)], float)
    if x.size < 10:
        return [None, None]
    rng = np.random.default_rng(seed)
    m = np.array([x[rng.integers(0, x.size, x.size)].mean() for _ in range(reps)])
    return [round(float(np.percentile(m, 2.5)), 4), round(float(np.percentile(m, 97.5)), 4)]
