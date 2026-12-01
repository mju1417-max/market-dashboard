#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""101차 대안: 급등 추격 대신 '눌림 대기' 진입 — MAE>MFE 병목을 직접 겨냥.
   탐지 후 현재가 대비 pull% 하락한 첫 봉의 종가(또는 다음 봉 시가)에 진입,
   TP(+x%) / SL(-y%) / 시간 제한. 비용 0.1999% 동일.
"""
from __future__ import annotations
import json, sqlite3, sys, datetime
from pathlib import Path
import numpy as np
ROOT = Path("<WORKSPACE>")
OUT = ROOT / "research" / ".p101c"
UP_DB = ROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
KST = datetime.timezone(datetime.timedelta(hours=9))
COST = 0.1999


def ep(s):
    return int(datetime.datetime.fromisoformat(s).replace(tzinfo=KST).timestamp())


def run(pull=1.0, wait_min=15, tp=1.5, sl=-1.5, hold_min=30):
    ev = json.loads((OUT / "events2_r1.json").read_text(encoding="utf-8"))["events"]
    lo, hi = ep("2026-11-24T00:00:00"), ep("2026-11-29T00:00:00")
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True)
    l = datetime.datetime.fromtimestamp(lo, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    h = datetime.datetime.fromtimestamp(hi, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    bars = {}
    for mk, ts_kst, o, hh, ll, c in con.execute(
            "SELECT market, ts_kst, open, high, low, close FROM candles_1m WHERE ts_utc>=? AND ts_utc<=?"
            " ORDER BY market, ts_utc", (l, h)):
        bars.setdefault(mk, []).append((ep(ts_kst), float(o), float(hh), float(ll), float(c)))
    rows = []
    for e in ev:
        det = e.get("t_detect")
        arr = bars.get(e["symbol"]) or []
        if not det or not arr:
            rows.append(dict(symbol=e["symbol"], fill=False, why="no_detect"))
            continue
        j = next((k for k in range(len(arr)) if arr[k][0] >= det), None)
        if j is None:
            rows.append(dict(symbol=e["symbol"], fill=False, why="no_bar"))
            continue
        ref = arr[j][4]                     # 탐지 시점 종가
        trig = ref * (1 - pull / 100.0)
        k0 = None
        for k in range(j, len(arr)):
            if arr[k][0] - det > wait_min * 60:
                break
            if arr[k][3] <= trig:
                k0 = k
                break
        if k0 is None or k0 + 1 >= len(arr):
            rows.append(dict(symbol=e["symbol"], fill=False, why="no_pullback"))
            continue
        entry = arr[k0 + 1][1]
        entry_ts = arr[k0 + 1][0]
        px, why = None, None
        mfe = mae = 0.0
        for k in range(k0 + 1, len(arr)):
            if arr[k][0] - entry_ts > hold_min * 60:
                break
            mfe = max(mfe, (arr[k][2] / entry - 1) * 100)
            mae = min(mae, (arr[k][3] / entry - 1) * 100)
            if arr[k][2] >= entry * (1 + tp / 100):
                px, why = entry * (1 + tp / 100), "TP"
                break
            if arr[k][3] <= entry * (1 + sl / 100):
                px, why = entry * (1 + sl / 100), "SL"
                break
        if px is None:
            px, why = arr[min(k, len(arr) - 1)][4], "TIME"
        rows.append(dict(symbol=e["symbol"], fill=True, entry_ts=entry_ts, entry=entry, why=why,
                         mfe=mfe, mae=mae, pnl=round((px / entry - 1) * 100 - COST, 4),
                         pull_wait_sec=int(entry_ts - det), start=e["start_ts"]))
    ok = [r for r in rows if r.get("fill")]
    p = [r["pnl"] for r in ok]
    print(f"pull {pull}% wait {wait_min}m tp {tp} sl {sl} hold {hold_min}m: events {len(rows)} fill {len(ok)} "
          f"({round(len(ok)/max(1,len(rows)),3)})")
    if ok:
        sd = float(np.std(p, ddof=1)); ci = 1.96 * sd / np.sqrt(len(p))
        print("  pnl mean", round(float(np.mean(p)), 4), "CI", round(float(np.mean(p)) - ci, 4),
              "~", round(float(np.mean(p)) + ci, 4), "win", round(float(np.mean([x > 0 for x in p])), 3),
              "TP", sum(1 for r in ok if r["why"] == "TP"), "SL", sum(1 for r in ok if r["why"] == "SL"),
              "TIME", sum(1 for r in ok if r["why"] == "TIME"))
        for seg, (s0, s1) in (("IS", (ep("2026-11-25T00:00:00"), ep("2026-11-27T00:00:00"))),
                              ("OOS", (ep("2026-11-27T00:00:00"), ep("2026-11-29T00:00:00")))):
            sub = [r["pnl"] for r in ok if s0 <= r["start"] < s1]
            print(f"   {seg} n={len(sub)} mean={round(float(np.mean(sub)),4) if sub else None}")


if __name__ == "__main__":
    for args in [(1.0, 15, 1.5, -1.5, 30), (1.0, 15, 2.0, -1.5, 30), (1.5, 20, 2.0, -1.5, 30),
                 (0.5, 10, 1.0, -1.0, 20), (1.0, 10, 1.0, -1.0, 20), (2.0, 20, 2.0, -2.0, 40)]:
        run(*args)
