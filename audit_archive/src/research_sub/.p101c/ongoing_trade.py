#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""101차 과업2: '상승 중(진행) 포착' 경로의 비용 차감 손익 실측.
   사건별로 우리가 그 봉을 받은 시각(t_detect) 이후 첫 봉 시가에 진입,
   +3% 목표/−2% 손절/최대 30분 보유. 기존 GEN3 원장과 같은 비용(0.1999%)으로 비교.
"""
from __future__ import annotations
import json, sqlite3, sys, datetime
from pathlib import Path
import numpy as np
ROOT = Path("<WORKSPACE>")
sys.path.insert(0, str(ROOT / "research"))
OUT = ROOT / "research" / ".p101c"
UP_DB = ROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
KST = datetime.timezone(datetime.timedelta(hours=9))
COST = 0.1999


def ep(s):
    return int(datetime.datetime.fromisoformat(s).replace(tzinfo=KST).timestamp())


def iso(e):
    return datetime.datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%dT%H:%M:%S")


def pct(v, p):
    v = sorted(x for x in v if x is not None)
    if not v:
        return None
    return round(v[min(len(v) - 1, max(0, int(round(p / 100 * (len(v) - 1)))))], 4)


def main(hold_min=30, target=3.0, stop=-2.0, tag="r1"):
    ev = json.loads((OUT / "events2_r1.json").read_text(encoding="utf-8"))["events"]
    lo = ep("2026-11-24T00:00:00")
    hi = ep("2026-11-29T00:00:00")
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True)
    lo_utc = datetime.datetime.fromtimestamp(lo, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    hi_utc = datetime.datetime.fromtimestamp(hi, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    bars = {}
    for mk, ts_kst, o, h, l, c in con.execute(
            "SELECT market, ts_kst, open, high, low, close FROM candles_1m"
            " WHERE ts_utc>=? AND ts_utc<=? ORDER BY market, ts_utc", (lo_utc, hi_utc)):
        bars.setdefault(mk, []).append((ep(ts_kst), float(o), float(h), float(l), float(c)))
    for m in bars:
        bars[m].sort()

    rows = []
    for e in ev:
        det = e.get("t_detect")
        arr = bars.get(e["symbol"]) or []
        r = dict(symbol=e["symbol"], start=iso(e["start_ts"]), det=iso(det) if det else None,
                 action_lag=e.get("action_lag_sec"), stage=(e.get("rec") or {}).get("stage", "none"))
        if not det or not arr:
            r["fill"] = False
            rows.append(r)
            continue
        # t_detect 이후 첫 봉(그 시각 이후 '마감'된 봉) 시가 진입
        j = next((k for k in range(len(arr)) if arr[k][0] >= det), None)
        if j is None or arr[j][0] - det > 180:
            r["fill"] = False
            rows.append(r)
            continue
        entry = arr[j][1]
        r["fill"] = True
        r["entry_ts"] = iso(arr[j][0])
        r["entry_px"] = entry
        r["entry_premium_pct"] = round((entry / e["start_px"] - 1.0) * 100.0, 3)   # 이미 올라간 뒤인가
        hi_px, lo_px = entry, entry
        exit_px, why, k = None, None, j
        while k + 1 < len(arr) and arr[k + 1][0] - det <= hold_min * 60:
            k += 1
            hi_px = max(hi_px, arr[k][2])
            lo_px = min(lo_px, arr[k][3])
            up = (arr[k][2] / entry - 1.0) * 100.0
            dn = (arr[k][3] / entry - 1.0) * 100.0
            if up >= target:
                exit_px, why = entry * (1 + target / 100.0), "TARGET"
                break
            if stop is not None and dn <= stop:
                exit_px, why = entry * (1 + stop / 100.0), "STOP"
                break
        if exit_px is None:
            exit_px, why = arr[k][4], "TIME"
        r.update(exit_px=exit_px, why=why, mfe=(hi_px / entry - 1) * 100, mae=(lo_px / entry - 1) * 100,
                 pnl=round((exit_px / entry - 1.0) * 100.0 - COST, 4))
        rows.append(r)
    ok = [r for r in rows if r.get("fill") and r.get("pnl") is not None]
    print(f"hold {hold_min}m target {target} stop {stop}: events {len(rows)} fill {len(ok)}")
    print("진입 가능률", round(len(ok) / len(rows), 4))
    if ok:
        p = [r["pnl"] for r in ok]
        print("pnl_per_trade mean", round(float(np.mean(p)), 4), "median", round(float(np.median(p)), 4),
              "win", round(float(np.mean([x > 0 for x in p])), 4),
              "TARGET", sum(1 for r in ok if r["why"] == "TARGET"), "STOP", sum(1 for r in ok if r["why"] == "STOP"),
              "TIME", sum(1 for r in ok if r["why"] == "TIME"))
        print("mfe p50", pct([r["mfe"] for r in ok], 50), "mae p50", pct([r["mae"] for r in ok], 50))
        print("entry premium(이미 오른 뒤 진입) p50", pct([r["entry_premium_pct"] for r in ok], 50))
        sd = float(np.std(p, ddof=1)) if len(p) > 1 else None
        if sd:
            ci = 1.96 * sd / np.sqrt(len(p))
            print("mean CI95", round(float(np.mean(p)) - ci, 4), "~", round(float(np.mean(p)) + ci, 4))
        for seg, (s0, s1) in (("IS", (ep("2026-11-25T00:00:00"), ep("2026-11-27T00:00:00"))),
                              ("OOS", (ep("2026-11-27T00:00:00"), ep("2026-11-29T00:00:00")))):
            sub = [r["pnl"] for r in ok if s0 <= ep(r["start"]) < s1]
            print(f"  {seg} n={len(sub)} mean={round(float(np.mean(sub)),4) if sub else None} "
                  f"win={round(float(np.mean([x>0 for x in sub])),3) if sub else None}")
    (OUT / ("ongoing_trade_%s.json" % tag)).write_text(json.dumps(dict(
        hold_min=hold_min, target=target, stop=stop, cost=COST, rows=rows), ensure_ascii=False, indent=1),
        encoding="utf-8")


if __name__ == "__main__":
    hm = int(sys.argv[1]) if len(sys.argv) > 1 else 30
    tp = float(sys.argv[2]) if len(sys.argv) > 2 else 3.0
    sl = (None if (len(sys.argv) <= 3 or sys.argv[3] in ("none", "0")) else float(sys.argv[3]))
    main(hm, tp, sl, tag="h%d_t%s_s%s" % (hm, tp, sl))
