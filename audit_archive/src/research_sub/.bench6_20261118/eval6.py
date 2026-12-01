#!/usr/bin/env python3
"""6차 실측: 선행시간 버킷·기준선 비교·시간이동 무작위검정 (읽기 전용)."""
import bisect
import json
import sqlite3
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
OUT = Path(__file__).resolve().parent
DBS = {
    "upbit": dict(path=WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
                  col="market", text=True, tp=True, noise=10.0, session="24h"),
    "kr": dict(path=WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
               col="symbol", text=False, tp=False, noise=1000.0, session="kr"),
    "us": dict(path=WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
               col="symbol", text=False, tp=False, noise=1.0, session="us"),
}
TRACKS = {
    "upbit": {"S1": 5e7, "GEN3": 1e7, "VOL3X": 5e7, "ACCEL": 5e7},
    "kr": {"S3": 5e7, "VOL3X": 5e7, "ACCEL": 5e7},
    "us": {"S3": 1e5, "GEN16": 1e6, "VOL3X": 1e5, "ACCEL": 1e5},
}
COOLDOWN = 1800
PERMS = 30
LEAD_LO, LEAD_HI = 15 * 60, 60 * 60


def kst_midnight(ts):
    return int(datetime.fromtimestamp(ts, KST).replace(hour=0, minute=0, second=0, microsecond=0).timestamp())


def session_ok(ts, session):
    if session == "24h":
        return True
    dt = datetime.fromtimestamp(ts, KST)
    if dt.weekday() >= 5:
        return False
    m = dt.hour * 60 + dt.minute
    if session == "kr":
        return 540 <= m <= 930
    return m >= 23 * 60 + 30 or m <= 360


def day_counts(mkt):
    cfg = DBS[mkt]
    con = sqlite3.connect("file:%s?mode=ro" % cfg["path"], uri=True)
    if cfg["text"]:
        expr = "substr(datetime(replace(substr(ts_utc,1,19),'T',' '),'+9 hours'),1,10)"
    else:
        expr = "strftime('%Y-%m-%d', ts_utc, 'unixepoch', '+9 hours')"
    rows = list(con.execute("SELECT %s d, COUNT(*) FROM candles_1m GROUP BY d ORDER BY d" % expr))
    con.close()
    return {r[0]: r[1] for r in rows if r[0]}


def load_symbols(mkt):
    cfg = DBS[mkt]
    con = sqlite3.connect("file:%s?mode=ro" % cfg["path"], uri=True)
    con.execute("PRAGMA query_only=1")
    cols = "ts_utc, open, high, low, close, volume" + (", trade_price" if cfg["tp"] else "")
    cur = con.execute("SELECT %s, %s FROM candles_1m ORDER BY 1, 2" % (cfg["col"], cols))
    sym, buf = None, []
    for row in cur:
        s = row[0]
        if s != sym:
            if sym is not None and buf:
                yield sym, buf
            sym, buf = s, []
        buf.append(row[1:])
    if sym is not None and buf:
        yield sym, buf
    con.close()


def pack(cfg, rows):
    n = len(rows)
    ts = np.empty(n, dtype=np.int64)
    o = np.empty(n); h = np.empty(n); l = np.empty(n); c = np.empty(n); v = np.empty(n); tp = np.empty(n)
    for i, r in enumerate(rows):
        if cfg["text"]:
            ts[i] = int(datetime.strptime(str(r[0])[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
        else:
            ts[i] = int(float(r[0]))
        o[i], h[i], l[i], c[i], v[i] = float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5])
        tp[i] = float(r[6]) if cfg["tp"] and len(r) > 6 else c[i] * v[i]
    return dict(ts=ts, o=o, h=h, l=l, c=c, v=v, tp=tp)


def rule_idx(rule, a):
    ts, o, h, l, c, v, tp = a["ts"], a["o"], a["h"], a["l"], a["c"], a["v"], a["tp"]
    n = len(ts)
    if rule == "GEN16":
        if n < 121:
            return np.array([], dtype=np.int64)
        i = np.arange(120, n)
        dense = (ts[i] - ts[i - 119]) == 7140
        pvc = np.concatenate([[0.0], np.cumsum(tp)])
        rng = (h - l) / np.maximum(c, 1e-9) * 100.0
        pr = np.concatenate([[0.0], np.cumsum(rng)])
        atr = (pr[i + 1] - pr[i + 1 - 60]) / 60.0
        to_now = pvc[i + 1] - pvc[i + 1 - 60]
        to_prev = pvc[i + 1 - 60] - pvc[i + 1 - 120]
        return i[dense & (atr >= 0.60) & (to_now >= 1e6) & (to_prev > 0) & (to_now >= to_prev)]
    if n < 62:
        return np.array([], dtype=np.int64)
    i = np.arange(60, n)
    dense = (ts[i] - ts[i - 60]) == 3600
    pv = np.concatenate([[0.0], np.cumsum(v)])
    vol60 = (pv[i] - pv[i - 60]) / 60.0
    ok = dense & (vol60 > 0) & (c[i] > 0) & (c[i - 60] > 0)
    if rule in ("S1", "VOL3X"):
        vol5 = (pv[i + 1] - pv[i - 4]) / 5.0
        ok &= vol5 >= 3.0 * vol60
        if rule == "S1":
            ok &= (c[i] / c[i - 5] - 1.0) >= 0.005
            greens = np.zeros(len(i))
            for k in range(5):
                greens += (c[i - k] > o[i - k])
            ok &= greens >= 3
    elif rule == "ACCEL":
        ret5 = c[i] / c[i - 5] - 1.0
        prior15 = c[i - 5] / c[i - 20] - 1.0
        ok &= (ret5 >= 0.02) & (ret5 >= 2.0 * prior15)
    elif rule == "S3":
        ok &= (c[i] / c[i - 60] - 1.0) >= 0.03
        ok &= (c[i - 2] / c[i - 12] - 1.0) <= -0.005
        ok &= (c[i] / c[i - 2] - 1.0) >= 0.006
        ok &= ((v[i - 1] + v[i]) / 2.0) >= 2.5 * vol60
    elif rule == "GEN3":
        day0 = np.array([kst_midnight(int(t)) for t in ts[i]])
        ok &= ((ts[i] - day0) // 60) >= 60
        pos = np.ones(len(i))
        j = 0
        while j < len(i):
            k = j
            while k + 1 < len(i) and day0[k + 1] == day0[j]:
                k += 1
            hh = np.maximum.accumulate(h[i[j:k + 1]])
            ll = np.minimum.accumulate(l[i[j:k + 1]])
            rng = hh - ll
            pos[j:k + 1] = np.where(rng > 0, (c[i[j:k + 1]] - ll) / np.maximum(rng, 1e-9), 1.0)
            j = k + 1
        ok &= pos <= 0.15
        ok &= (c[i] / c[i - 60] - 1.0) <= -0.015
        pvc = np.concatenate([[0.0], np.cumsum(tp)])
        ok &= (pvc[i + 1] - pvc[i + 1 - 60]) >= 1e7
    return i[ok]


def to_signals(a, idx, rule, floor, session):
    if len(idx) == 0:
        return []
    ts, c, v, tp = a["ts"], a["c"], a["v"], a["tp"]
    pv = np.concatenate([[0.0], np.cumsum(tp)])
    turn = pv[idx] - pv[np.maximum(idx - 60, 0)]
    out, last = [], None
    for k, i in enumerate(idx):
        t = int(ts[i])
        if last is not None and t - last < COOLDOWN:
            continue
        if not session_ok(t, session) or turn[k] < floor:
            continue
        out.append(t)
        last = t
    return out


def extract_events(a, noise_floor):
    ts, c = a["ts"], a["c"]
    n = len(ts)
    if n < 7:
        return [], []
    idx_of = {int(t): k for k, t in enumerate(ts)}
    ev, gap, last_ev = [], [], None
    for i in range(1, n):
        if ts[i] - ts[i - 1] > 600:
            prev = c[i - 1]
            if prev > 0 and c[i] / prev - 1.0 >= 0.05 and c[i] >= noise_floor:
                gap.append(int(ts[i]))
            continue
        if c[i] <= 0 or c[i] < noise_floor:
            continue
        ref = None
        for back in (360, 300, 240):
            j = idx_of.get(int(ts[i]) - back)
            if j is not None and c[j] > 0:
                ref = c[j]
                break
        if ref is None:
            continue
        if c[i] / ref - 1.0 < 0.05:
            continue
        if last_ev is not None and ts[i] - last_ev < COOLDOWN:
            continue
        last_ev = int(ts[i])
        evl60 = i >= 60 and (ts[i] - ts[i - 60]) == 3600
        evl15 = i >= 15 and (ts[i] - ts[i - 15]) == 900
        ev.append((int(ts[i]), {"d60": bool(evl60), "d15": bool(evl15)}))
    return ev, gap


def tp_count(sig_ts, ev_ts):
    if not sig_ts or not ev_ts:
        return 0
    ev = np.array(sorted(ev_ts), dtype=np.int64)
    hits = 0
    for t in sig_ts:
        k = bisect.bisect_left(ev, t + LEAD_LO)
        if k < len(ev) and ev[k] <= t + LEAD_HI:
            hits += 1
    return hits


def recall_count(sig_ts, ev_ts):
    if not sig_ts or not ev_ts:
        return 0
    sg = np.array(sorted(sig_ts), dtype=np.int64)
    hit = 0
    for e in ev_ts:
        k = bisect.bisect_right(sg, e - LEAD_LO)
        if k > 0 and sg[k - 1] >= e - LEAD_HI:
            hit += 1
    return hit


def day_of(t):
    return datetime.fromtimestamp(t, KST).strftime("%Y-%m-%d")


def main():
    t0 = time.monotonic()
    res = {"started_kst": datetime.now(KST).isoformat(), "markets": {}}
    rng = np.random.default_rng(20261118)
    for mkt in ("upbit", "kr", "us"):
        cfg = DBS[mkt]
        dc = day_counts(mkt)
        days = sorted(dc)
        cut = max(1, int(round(len(days) * 0.6)))
        h1_days, h2_days = set(days[:cut]), set(days[cut:])
        tracks = TRACKS[mkt]
        sig = {r: {} for r in tracks}          # det -> sym -> [ts]
        ev_by = {w: {k: {} for k in ("d60", "d15")} for w in ("H1", "H2")}
        n_ev_all = {"H1": 0, "H2": 0}
        n_gap = {"H1": 0, "H2": 0}
        spans_by = {}
        nsym = 0
        for sym, rows in load_symbols(mkt):
            nsym += 1
            a = pack(cfg, rows)
            ts = a["ts"]
            spans, s0 = [], int(ts[0])
            for k in range(1, len(ts)):
                if ts[k] - ts[k - 1] > 600:
                    spans.append((s0, int(ts[k - 1])))
                    s0 = int(ts[k])
            spans.append((s0, int(ts[-1])))
            spans_by[sym] = spans
            ev, gap = extract_events(a, cfg["noise"])
            for e, evl in ev:
                w = "H2" if day_of(e) in h2_days else "H1"
                n_ev_all[w] += 1
                for k, f in evl.items():
                    if f:
                        ev_by[w][k].setdefault(sym, []).append(e)
            for g in gap:
                n_gap["H2" if day_of(g) in h2_days else "H1"] += 1
            for r in tracks:
                s = to_signals(a, rule_idx(r, a), r, tracks[r], cfg["session"])
                if s:
                    sig[r][sym] = s
        out = {"symbols": nsym, "H1_days": sorted(h1_days), "H2_days": sorted(h2_days),
               "H1_bars": sum(dc[d] for d in h1_days), "H2_bars": sum(dc[d] for d in h2_days),
               "events_evaluable": {k: {w: sum(len(v) for v in ev_by[w][k].values()) for w in ("H1", "H2")} for k in ("d60", "d15")},
               "events_all": n_ev_all, "gap_events": n_gap, "detectors": {}}
        day_idx = {}
        for d in days:
            day_idx[d] = (datetime.strptime(d, "%Y-%m-%d").replace(tzinfo=KST).timestamp())
        idx_of_day = {v: k for k, v in day_idx.items()}
        def in_days(arr, ds):
            di = np.floor((arr + 9 * 3600) / 86400.0).astype(np.int64)
            allowed = {int((day_idx[d] + 9 * 3600) // 86400) for d in ds}
            return np.isin(di, list(allowed))
        for r in tracks:
            row = {}
            for w in ("H1", "H2"):
                ds = h2_days if w == "H2" else h1_days
                n_sig, by_sym_w = 0, {}
                for sym, sl in sig[r].items():
                    ss = [t for t in sl if day_of(t) in ds]
                    if ss:
                        by_sym_w[sym] = ss
                        n_sig += len(ss)
                nd = len(ds)
                null = np.zeros(PERMS, dtype=np.int64)
                for p in range(PERMS):
                    for sym, ss in by_sym_w.items():
                        shift = int(rng.integers(900, 86400 * 3))
                        sh = np.array(ss, dtype=np.int64) + shift
                        keep = in_days(sh, ds)
                        for s0, e0 in spans_by[sym]:
                            keep |= (sh >= s0) & (sh <= e0)
                        # 세션 조건과 날짜 조건 동시 만족
                        keep = keep & in_days(sh, ds)
                        sh = sh[keep]
                        if len(sh):
                            null[p] += tp_count(list(map(int, sh)), ev_by[w]["d60"].get(sym, []))
                cell = {"signals": n_sig, "signals_per_day": round(n_sig / nd, 1),
                        "tp15_60": 0, "precision_pct": None, "recall_pct": None,
                        "recall_pct_d15": None, "fp_per_day": round(n_sig / nd, 1),
                        "null_tp_mean": round(float(null.mean()), 2),
                        "lift_vs_shift": None, "p_emp": round(float((null >= 0).mean()), 3)}
                if n_sig:
                    tp = sum(tp_count(ss, ev_by[w]["d60"].get(sym, [])) for sym, ss in by_sym_w.items())
                    rec60 = sum(recall_count(ss, ev_by[w]["d60"].get(sym, [])) for sym, ss in by_sym_w.items())
                    rec15 = sum(recall_count(ss, ev_by[w]["d15"].get(sym, [])) for sym, ss in by_sym_w.items())
                    n60 = sum(len(v) for v in ev_by[w]["d60"].values())
                    n15 = sum(len(v) for v in ev_by[w]["d15"].values())
                    cell.update({"tp15_60": tp, "precision_pct": round(100.0 * tp / n_sig, 2),
                                 "recall_pct": round(100.0 * rec60 / n60, 2) if n60 else None,
                                 "recall_pct_d15": round(100.0 * rec15 / n15, 2) if n15 else None,
                                 "fp": n_sig - tp, "fp_per_day": round((n_sig - tp) / nd, 1),
                                 "n_ev_d60": n60, "n_ev_d15": n15})
                    if null.mean() > 0:
                        cell["lift_vs_shift"] = round(tp / float(null.mean()), 2)
                    cell["p_emp"] = round(float((null >= tp).mean()), 3)
                row[w] = cell
            out["detectors"][r] = row
        res["markets"][mkt] = out
        print(mkt, json.dumps(out)[:600], flush=True)
    res["elapsed_s"] = round(time.monotonic() - t0, 1)
    (OUT / "eval6_results.json").write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print("TOTAL %.1fs" % res["elapsed_s"], flush=True)


if __name__ == "__main__":
    main()
