#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 — 4단계: 통과/보류 규칙의 신호 단위 상세(사전 포착률·선행시간·예상 상승폭 오차).

- OOS 사건(중복 제거)을 후보 규칙의 신호가 얼마나 앞서 잡는지(기존 전략 포착률과 같은 자로 비교)
- 신호 → +3% 첫 도달까지 걸린 분(선행시간, 패널 lead 열)
- 신호 시점 종가 대비 60분 내 최고가(실현 상승폭) — 1분봉을 그 종목만 다시 읽어 계산
산출: research/.p91/signal_detail.json
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p91")
KS = [2, 3, 5]
EXITS = ["TP2/SL3 h60", "TP3/SL3 h60", "TP5/SL3 h60", "TP5/SL3 h120", "보유60분 종가", "TP2/SL1.5 h60", "TP3/SL1.5 h60"]
FN = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "z_ret15", "pct5", "vol_ratio", "z_vol", "vcontract",
      "range_pos", "dist_high60", "log_tv60", "ret_from_open", "up_frac10", "tv5_share", "prior15", "ret1_sum5"]
XN = ["r1", "r3", "r10", "tv1", "tv3", "tv5", "tv15", "tv30", "log_tv60x", "tvacc", "dist_dh", "daypos"]
SPLIT = {"UP": dict(is_end="2026-11-22", oos_start="2026-11-23"),
         "KR": dict(is_end="2026-11-23", oos_start="2026-11-24"),
         "US": dict(is_end="2026-11-20", oos_start="2026-11-23")}


def dstr_of(day):
    return pd.to_datetime(np.asarray(day) * 86400, unit="s", utc=True).tz_convert("Asia/Seoul").strftime("%Y-%m-%d").to_numpy()


def select_production(rows, sym, ts, day, budget=20, cd=1800):
    rows = np.asarray(rows, dtype=np.int64)
    if len(rows) == 0:
        return rows
    key = sym[rows].astype(np.int64) * 10_000_000 + (ts[rows] // cd)
    _, first = np.unique(key, return_index=True)
    rows = rows[np.sort(first)]
    rows = rows[np.lexsort((ts[rows], day[rows]))]
    d = day[rows]
    start = np.r_[0, np.flatnonzero(np.diff(d) != 0) + 1]
    lens = np.diff(np.r_[start, len(rows)])
    ranks = np.arange(len(rows)) - np.repeat(start, lens)
    return rows[ranks < budget]


def bars_for(mkt, symbols):
    """지정 종목만 1분봉(닫힌 봉) — 읽기 전용."""
    out = {}
    if mkt == "UP":
        con = sqlite3.connect(f"file:{WS}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.replica.db?mode=ro", uri=True)
        q = "select market, CAST(strftime('%s', ts_utc) AS INTEGER), high, low, close from candles_1m where market=?"
        key = "market"
    elif mkt == "KR":
        con = sqlite3.connect(f"file:{WS}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db?mode=ro", uri=True)
        q = "select symbol, ts_utc, high, low, close from candles_1m where symbol=?"
        key = "symbol"
    else:
        sys.path.insert(0, os.path.join(WS, "research"))
        import us_history as UH
        con = UH.connect_us()
        q = "select symbol, ts_utc, high, low, close from candles_1m_all where symbol=?"
        key = "symbol"
    try:
        for s in symbols:
            rows = con.execute(q, (s,)).fetchall()
            if not rows:
                continue
            a = pd.DataFrame(rows, columns=[key, "ts", "h", "l", "c"]).sort_values("ts")
            out[s] = dict(ts=a["ts"].to_numpy(np.int64), h=a["h"].to_numpy(float),
                          l=a["l"].to_numpy(float), c=a["c"].to_numpy(float))
    finally:
        con.close()
    return out


def main(argv):
    V = json.load(open(os.path.join(OUT, "verification.json")))
    detail = {}
    for mkt, mv in V["markets"].items():
        P = np.load(os.path.join(OUT, f"panel_{mkt}.npz"))
        syms = [str(x) for x in P["symbols"]]
        ts, sym, day, lab, lead = P["ts"], P["sym"], P["day"], P["lab"], P["lead"]
        dstr = dstr_of(day)
        FF = np.concatenate([P["F"], P["X"], P["rs60"][:, None], P["rs15"][:, None], P["breadth"][:, None]], 1)
        col = {n: i for i, n in enumerate(FN + XN + ["rs60", "rs15", "breadth"])}
        sp = SPLIT[mkt]
        is_m, oos_m = dstr <= sp["is_end"], dstr >= sp["oos_start"]
        # OOS 사건(중복 제거)
        ev_idx = np.flatnonzero(lab[:, 1] == 1)
        ev_idx = ev_idx[np.lexsort((ts[ev_idx], sym[ev_idx]))]
        last, ev = {}, []
        for i in ev_idx:
            s = int(sym[i])
            if int(ts[i]) - last.get(s, -10 ** 12) >= 7200:
                ev.append(int(i))
                last[s] = int(ts[i])
        ev = np.array(ev, dtype=np.int64)
        ev_oos = ev[oos_m[ev]]
        detail[mkt] = dict(n_events_oos=int(len(ev_oos)), rules=[])
        for r in mv["results"]:
            if r["verdict"] not in ("shadow", "보류"):
                continue
            m = np.ones(len(ts), bool)
            for c, op, thr in r["conds"]:
                v = FF[:, col[c]]
                m &= (v >= thr) if op == ">=" else (v <= thr)
            sel_is = select_production(np.flatnonzero(m & is_m), sym, ts, day)
            sel_oos = select_production(np.flatnonzero(m & oos_m), sym, ts, day)
            # OOS 사건 포착(같은 종목, 사건 anchor 60분 전 ~ 5분 후)
            by = {}
            for i in sel_oos:
                by.setdefault(str(syms[int(sym[i])]), []).append(int(ts[i]))
            cap, leadsig = [], []
            for i in ev_oos:
                s = str(syms[int(sym[i])])
                t = int(ts[i])
                hits = [x for x in by.get(s, []) if t - 3600 <= x <= t + 300]
                cap.append(1 if hits else 0)
                pre = [t - x for x in hits if x <= t]
                if pre:
                    leadsig.append(min(pre) / 60.0)
            cap = np.array(cap) if cap else np.zeros(0, int)
            e = EXITS.index(r["exit"])
            # 실현 상승폭(60분 내 최고가 / 신호 종가 - 1)
            used = sorted({str(syms[int(sym[i])]) for i in np.r_[sel_is, sel_oos]})
            B = bars_for(mkt, used)
            def fwd_max(rows):
                vals = []
                for i in rows:
                    s = str(syms[int(sym[i])])
                    a = B.get(s)
                    if a is None:
                        continue
                    k = int(np.searchsorted(a["ts"], int(ts[i])))
                    if k >= len(a["ts"]) or a["ts"][k] != int(ts[i]):
                        continue
                    seg = slice(k + 1, min(k + 61, len(a["ts"])))
                    if seg.start >= seg.stop:
                        continue
                    ref = a["c"][k]
                    vals.append((a["h"][seg].max() / ref - 1) * 100)
                return vals
            fm_is, fm_oos = fwd_max(sel_is), fwd_max(sel_oos)
            out = dict(conds=r["conds"], exit=r["exit"], verdict=r["verdict"],
                       n_signals_oos=int(len(sel_oos)),
                       signals_per_day_oos=round(len(sel_oos) / max(len(set(dstr[sel_oos])), 1), 2),
                       event_capture_rate_oos=round(float(cap.mean()), 4) if len(cap) else None,
                       n_events_captured=int(cap.sum()) if len(cap) else 0,
                       signal_to_event_lead_median_min=round(float(np.median(leadsig)), 1) if leadsig else None,
                       lead_to_3pct_median_min=round(float(np.median(lead[sel_oos][lead[sel_oos, 1] < 99, 1])), 1)
                       if (len(sel_oos) and (lead[sel_oos, 1] < 99).any()) else None,
                       touch_3pct_rate_oos=round(float((lead[sel_oos, 1] < 99).mean()), 4) if len(sel_oos) else None,
                       fwd_max60_median_is=round(float(np.median(fm_is)), 3) if fm_is else None,
                       fwd_max60_median_oos=round(float(np.median(fm_oos)), 3) if fm_oos else None,
                       net_mean_is=r["IS"].get("mean_net"), net_mean_oos=r["OOS"].get("mean_net"),
                       net_per_day_oos=r["OOS"].get("per_day"))
            detail[mkt]["rules"].append(out)
            print(mkt, r["verdict"], "capture", out["event_capture_rate_oos"], "fwdmax IS/OOS",
                  out["fwd_max60_median_is"], out["fwd_max60_median_oos"], flush=True)
    json.dump(detail, open(os.path.join(OUT, "signal_detail.json"), "w"), ensure_ascii=False, indent=1, default=str)


if __name__ == "__main__":
    main(sys.argv)
