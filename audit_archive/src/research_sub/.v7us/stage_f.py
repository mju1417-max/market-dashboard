#!/usr/bin/env python3
"""7차 미국 독립 연구 — Stage F: 유동성 매칭 비교, 사건 커버리지 중복, '이미 오른 뒤' 정량화."""
import json
import pickle
import sqlite3
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

OUT = Path(__file__).resolve().parent
CACHE = OUT / "cache.pkl"
DB = Path("<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db")
ET = 5 * 3600
LEAD_LO, LEAD_HI = 900, 3600
D = lambda d: datetime.fromtimestamp(d * 86400, timezone.utc).strftime("%Y-%m-%d")


def main():
    t0 = time.monotonic()
    c = pickle.load(open(CACHE, "rb"))
    syms = c["symbols"]
    days_all = sorted({int(d) for d in c["day_stats"]})
    W12 = [d for d in days_all if D(d) in ("2026-11-11", "2026-11-12", "2026-11-13", "2026-11-16", "2026-11-17")]
    wset = set(W12)
    evA = {s: np.array(sorted(int(t) for (t, ss, ed, d60, d15) in dd["evA"] if d60), dtype=np.int64)
           for s, dd in syms.items()}
    evB = {s: np.array(sorted(int(t) for (t, ss, ed) in dd["evB"]), dtype=np.int64) for s, dd in syms.items()}
    res = {}

    rulerows = []
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    for s, dd in syms.items():
        sigs = [(r, int(t)) for r in ("ACCEL", "GEN16", "S3") for (t, ss, ed) in dd["sig"][r] if int(ed) in wset]
        if not sigs:
            continue
        a = np.array([[r[0], float(r[1]), float(r[2])] for r in
                      con.execute("SELECT ts_utc, close, volume FROM candles_1m WHERE symbol=? ORDER BY ts_utc", (s,))])
        if not len(a):
            continue
        ts, cc, vv = a[:, 0].astype(np.int64), a[:, 1], a[:, 2]
        idx = {int(t): i for i, t in enumerate(ts)}
        for r, t in sigs:
            i = idx.get(t)
            if i is None or i < 60:
                continue
            rulerows.append(dict(rule=r, s=s, t=t,
                                 turn60=float((cc[i - 60:i + 1] * vv[i - 60:i + 1]).sum()),
                                 prior60=float(cc[i] / cc[i - 60] - 1.0),
                                 already=((float(cc[i] / cc[idx[t - 360]]) - 1.0) if (t - 360) in idx else None)))
    con.close()
    print("signal rows", len(rulerows), "%.1fs" % (time.monotonic() - t0), flush=True)

    def prec(subset, evbook):
        n = tp = 0
        for x in subset:
            ev = evbook.get(x["s"], np.array([], dtype=np.int64))
            n += 1
            if len(ev):
                a = np.searchsorted(ev, x["t"] + LEAD_LO, "left")
                b = np.searchsorted(ev, x["t"] + LEAD_HI, "right")
                tp += int(b > a)
        return dict(signals=n, tp=tp, precision_pct=round(100 * tp / max(n, 1), 2))

    # ---- 유동성 매칭 정밀도 ----
    res["liquidity_matched"] = {}
    for r in ("ACCEL", "GEN16", "S3"):
        for floor in (1e5, 5e5, 1e6, 5e6):
            sub = [x for x in rulerows if x["rule"] == r and x["turn60"] >= floor]
            if len(sub) < 5:
                continue
            res["liquidity_matched"]["%s/floor_%g" % (r, floor)] = dict(A=prec(sub, evA), B=prec(sub, evB))

    # ---- '이미 움직인 폭'(직전 6시간 대비) : 적중 vs 오경보 ----
    f = lambda v: dict(n=len(v), median=round(float(np.median(v)), 2),
                       p25=round(float(np.percentile(v, 25)), 2),
                       p75=round(float(np.percentile(v, 75)), 2),
                       share_above_4pct=round(float((np.array(v) > 4).mean()) * 100, 1)) if v else None
    for defname, evbook in (("A", evA), ("B", evB)):
        tp_al, fp_al = [], []
        for x in rulerows:
            if x["rule"] != "ACCEL" or x["already"] is None:
                continue
            ev = evbook.get(x["s"], np.array([], dtype=np.int64))
            hit = False
            if len(ev):
                a = np.searchsorted(ev, x["t"] + LEAD_LO, "left")
                b = np.searchsorted(ev, x["t"] + LEAD_HI, "right")
                hit = bool(b > a)
            (tp_al if hit else fp_al).append(x["already"] * 100)
        res["already_moved_ACCEL_%s" % defname] = dict(tp=f(tp_al), fp=f(fp_al))

    # ---- 사건 커버리지 (검출기 중복) ----
    def coverage(evbook):
        cover = Counter()
        sigs_by = {s: {r: np.array(sorted(int(t) for (t, ss, ed) in dd["sig"][r] if int(ed) in wset), dtype=np.int64)
                       for r in ("ACCEL", "GEN16", "S3")} for s, dd in syms.items()}
        for s, ev in evbook.items():
            if not len(ev):
                continue
            for e in ev:
                e = int(e)
                if D((e - ET) // 86400) not in set(D(d) for d in W12):
                    continue
                who = []
                for r in ("ACCEL", "GEN16", "S3"):
                    sg = sigs_by[s][r]
                    if len(sg):
                        lo = np.searchsorted(sg, e - LEAD_HI, "left")
                        hi = np.searchsorted(sg, e - LEAD_LO, "right")
                        if hi > lo:
                            who.append(r)
                cover["+".join(who) if who else "none"] += 1
        tot = sum(cover.values())
        return dict(total=tot, counts=dict(cover),
                    any_pct=round(100 * (tot - cover.get("none", 0)) / max(tot, 1), 2))
    res["eventA_coverage_W12"] = coverage(evA)
    res["eventB_coverage_W12"] = coverage(evB)

    # ---- 세션·시간대 분포 ----
    tod = defaultdict(lambda: [0, 0])
    for x in rulerows:
        if x["rule"] != "ACCEL":
            continue
        m = (x["t"] - ET) % 86400
        h = m // 3600
        tod[h][0] += 1
    res["elapsed_s"] = round(time.monotonic() - t0, 1)
    (OUT / "stage_f.json").write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(res, ensure_ascii=False, indent=1)[:5000])


if __name__ == "__main__":
    main()
