#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 — 3b단계: 기존 전략 포착/누락 해부 (사건 anchor 기준).

- UP : GEN3·ZVOL 전진 원장(pending/open/closed + closed archive)의 실제 진입 기록
- KR/US : 자가발전 원장 knowledge.db `prod_signals`(실제 스캐너가 기록한 신호)
포착 = 같은 종목에서 사건 anchor 60분 전 ~ 5분 후 사이의 진입·신호.
산출: research/.p91/capture.json + verification.json 의 capture 갱신
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys

import numpy as np

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p91")
KS = [2, 3, 5]


def day_labels(day):
    import pandas as pd
    return pd.to_datetime(np.asarray(day) * 86400, unit="s", utc=True).tz_convert(
        "Asia/Seoul").strftime("%Y-%m-%d").to_numpy()


def load_entries(mkt):
    out = []
    if mkt == "UP":
        base = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state")
        for f in ("forward_trades_gen3.json", "forward_trades_zvol.json"):
            p = os.path.join(base, f)
            if not os.path.exists(p):
                continue
            d = json.load(open(p))
            for b in ("pending", "open", "closed"):
                for t in d.get(b) or []:
                    ep = t.get("entry_ts_epoch") or t.get("signal_confirmed_epoch") or t.get("signal_bar_epoch")
                    if ep and t.get("symbol"):
                        out.append((str(t["symbol"]), int(ep)))
        arch = os.path.join(base, "forward_trades_closed_archive.jsonl")
        if os.path.exists(arch):
            seen = set((s, e) for s, e in out)
            for line in open(arch):
                line = line.strip()
                if not line:
                    continue
                try:
                    o = json.loads(line)
                except Exception:
                    continue
                ep = o.get("entry_ts_epoch") or o.get("signal_confirmed_epoch")
                if ep and o.get("symbol") and (str(o["symbol"]), int(ep)) not in seen:
                    out.append((str(o["symbol"]), int(ep)))
                    seen.add((str(o["symbol"]), int(ep)))
    else:
        p = os.path.join(WS, "scheduled-actions", "🔬-자가발전-패턴-연구", "state", "knowledge.db")
        con = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
        try:
            for sym_, bt in con.execute("select symbol, bar_ts from prod_signals where market=?", (mkt,)):
                out.append((str(sym_), int(bt) + 120))
        finally:
            con.close()
    return out


def main(argv):
    cap_all = {}
    V = json.load(open(os.path.join(OUT, "verification.json")))
    for mkt in (argv[1:] or ["UP", "KR", "US"]):
        P = np.load(os.path.join(OUT, f"panel_{mkt}.npz"))
        syms = np.load(os.path.join(OUT, f"symbols_{mkt}.npy"))
        ts, sym, lab, FF = P["ts"], P["sym"], P["lab"], np.concatenate(
            [P["F"], P["X"], P["rs60"][:, None], P["rs15"][:, None], P["breadth"][:, None]], 1)
        dstr = day_labels(P["day"])
        entries = load_entries(mkt)
        by = {}
        for s, ep in entries:
            by.setdefault(s, []).append(ep)
        res = dict(market=mkt, n_entry_records=len(entries),
                   n_entry_symbols=len(by), entry_source=("GEN3+ZVOL 원장" if mkt == "UP" else "knowledge.db prod_signals"))
        for K in KS:
            j = KS.index(K)
            idx = np.flatnonzero(lab[:, j] == 1)
            idx = idx[np.lexsort((ts[idx], sym[idx]))]
            last, ev = {}, []
            for i in idx:
                s = int(sym[i])
                if int(ts[i]) - last.get(s, -10 ** 12) >= 7200:
                    ev.append(int(i))
                    last[s] = int(ts[i])
            ev = np.array(ev, dtype=np.int64)
            cap, lead = [], []
            for i in ev:
                s = str(syms[int(sym[i])])
                t = int(ts[i])
                hits = [x for x in by.get(s, []) if t - 3600 <= x <= t + 300]
                cap.append(1 if hits else 0)
                pre = [t - x for x in hits if x <= t]
                if pre:
                    lead.append(min(pre) / 60.0)
            cap = np.array(cap) if cap else np.array([], dtype=int)
            c1 = ev[cap == 1] if len(ev) else ev
            c0 = ev[cap == 0] if len(ev) else ev

            def med(rows, ci, scale=1.0):
                return round(float(np.median(FF[rows, ci] * scale)), 3) if len(rows) else None
            res[f"+{K}%"] = dict(
                n_events=int(len(ev)), n_captured=int(cap.sum()) if len(cap) else 0,
                capture_rate=round(float(cap.mean()), 4) if len(cap) else None,
                lead_median_min=round(float(np.median(lead)), 1) if lead else None,
                captured_pre=dict(ret15_pct=med(c1, 1, 100), ret60_pct=med(c1, 3, 100),
                                  range_pos=med(c1, 10), dist_high60_pct=med(c1, 12 - 1) if False else med(c1, 11, 100)),
                missed_pre=dict(ret15_pct=med(c0, 1, 100), ret60_pct=med(c0, 3, 100),
                                range_pos=med(c0, 10), dist_high60_pct=med(c0, 11, 100)))
        cap_all[mkt] = res
        print(mkt, {k: (v.get("capture_rate") if isinstance(v, dict) else v) for k, v in res.items() if k.startswith("+")},
              "entries", res["n_entry_records"], "symbols", res["n_entry_symbols"], flush=True)
        if mkt in V.get("markets", {}):
            V["markets"][mkt]["capture"] = res
    json.dump(cap_all, open(os.path.join(OUT, "capture.json"), "w"), ensure_ascii=False, indent=1, default=str)
    json.dump(V, open(os.path.join(OUT, "verification.json"), "w"), ensure_ascii=False, indent=1, default=str)


if __name__ == "__main__":
    main(sys.argv)
