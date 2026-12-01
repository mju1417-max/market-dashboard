#!/usr/bin/env python3
"""7차 업비트 독립 연구 — A단계: 사건·신호·적중 원장·커버리지.

출력: stage_a.json (모든 수치의 원자료)
- 창: H2(11-15 00:00~11-18 23:04, 6차 재현) / POST(11-18 20:01~23:04, 6차가 이미 본 구간)
      / HOLD(11-18 23:16~데이터끝, 6차 이후 미사용)
- 사건: +5% 첫 봉, 쿨다운 30분(6차 정의) 및 60분(이번 정의)
- 신호: S1 · GEN3 · ACCEL · VOL3X, 종목 쿨다운 30/60분
"""
import json
import sys
import time
from datetime import datetime
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import core7 as K

OUT = Path(__file__).resolve().parent
H2_S = K.kst(2026, 11, 15, 0, 0)
H2_E = K.kst(2026, 11, 18, 23, 4)
POST_S = K.kst(2026, 11, 18, 20, 1)
HOLD_S = K.kst(2026, 11, 18, 23, 16)
FLOORS = {"S1": 5e7, "GEN3": 1e7, "VOL3X": 5e7, "ACCEL": 5e7}


def kstr(t):
    return datetime.fromtimestamp(int(t), K.KST).strftime("%Y-%m-%d %H:%M")


t0 = time.monotonic()
ev30, ev60 = {}, {}
sig30 = {r: {} for r in FLOORS}
sig60 = {r: {} for r in FLOORS}
cover = {}
gap_events = []
nsym = 0
DATA_END = 0

for sym, a in K.load_symbols():
    nsym += 1
    ts = a["ts"]
    DATA_END = max(DATA_END, int(ts[-1]))
    e30, gap = K.find_events(a, cooldown=1800)
    e60, _ = K.find_events(a, cooldown=3600)
    if e30:
        ev30[sym] = e30
    if e60:
        ev60[sym] = e60
    gap_events += [(sym, g) for g in gap]
    c = {"bars_total": int(len(ts))}
    for wname, (ws, we) in {"H2": (H2_S, H2_E), "POST": (POST_S, H2_E),
                            "HOLD": (HOLD_S, DATA_END)}.items():
        sel = ts[(ts >= ws) & (ts <= we)]
        c[wname + "_bars"] = int(len(sel))
        if len(sel) > 1:
            c[wname + "_gap_min"] = int(np.diff(sel).max() // 60)
        else:
            c[wname + "_gap_min"] = None
    cover[sym] = c
    for r, fl in FLOORS.items():
        idx, meta = K.signals(a, r, fl)
        if len(idx) == 0:
            continue
        for cd, store in ((1800, sig30), (3600, sig60)):
            s = K.to_signals(a, idx, meta["strength"], cd)
            if s:
                store[r][sym] = s
print("loaded %d symbols, data_end=%s, %.1fs" % (nsym, kstr(DATA_END),
                                                 time.monotonic() - t0), flush=True)

WINDOWS = {"H2": (H2_S, H2_E), "POST": (POST_S, H2_E), "HOLD": (HOLD_S, DATA_END)}


def in_win(t, w):
    s, e = WINDOWS[w]
    return s <= t <= e


def days_in(w):
    s, e = WINDOWS[w]
    return (e - s) / 86400.0


def window_table(evmap, sigmap, w):
    nd = days_in(w)
    ev_w = {s: [e for e, f in v if in_win(e, w) and f["d60"]] for s, v in evmap.items()}
    ev_w = {s: v for s, v in ev_w.items() if v}
    n_ev = sum(len(v) for v in ev_w.values())
    out = {}
    for r in FLOORS:
        rows, tp, rec = [], 0, 0
        ev_hit = set()
        for sym, sl in sigmap[r].items():
            ss = [(t, st) for t, st in sl if in_win(t, w)]
            if not ss:
                continue
            ev = sorted(ev_w.get(sym, []))
            for t, st in ss:
                hit = None
                for e in ev:
                    if t + K.TP_LO <= e <= t + K.TP_HI:
                        hit = e
                        break
                tp += hit is not None
                if hit is not None:
                    ev_hit.add((sym, hit))
                rows.append({"market": sym, "signal_ts": t, "strength": round(st, 3),
                             "hit": hit is not None, "surge_ts": hit,
                             "lead_min": round((hit - t) / 60.0, 1) if hit else None})
            sg = [t for t, _ in ss]
            rec += sum(1 for e in ev
                       if any(e - K.TP_HI <= t <= e - K.TP_LO for t in sg))
        n = len(rows)
        leads = [x["lead_min"] for x in rows if x["hit"]]
        out[r] = {
            "signals": n,
            "signals_per_day": round(n / nd, 1),
            "tp_signals": tp,
            "tp_unique_events": len(ev_hit),
            "precision_pct": round(100.0 * tp / n, 2) if n else None,
            "recall_pct": round(100.0 * rec / n_ev, 2) if n_ev else None,
            "events_evaluable": n_ev,
            "fp_per_day": round((n - tp) / nd, 1),
            "lead_med_min": round(float(np.median(leads)), 1) if leads else None,
            "lead_mean_min": round(float(np.mean(leads)), 1) if leads else None,
            "lead_p25_min": round(float(np.percentile(leads, 25)), 1) if leads else None,
            "_rows": rows,
        }
    return out, n_ev


res = {"meta": {
    "generated_kst": datetime.now(K.KST).isoformat(),
    "symbols": nsym, "data_end_kst": kstr(DATA_END),
    "windows": {w: {"start_kst": kstr(v[0]), "end_kst": kstr(v[1]),
                    "days": round(days_in(w), 3)} for w, v in WINDOWS.items()}},
    "event_counts": {}, "windows": {}}

for nm, em in (("cooldown30", ev30), ("cooldown60", ev60)):
    res["event_counts"][nm] = {
        "all": sum(len(v) for v in em.values()),
        "d60": sum(1 for v in em.values() for e, f in v if f["d60"]),
        "gap_after": len(gap_events),
        "symbols_with_events": len(em),
    }

for w in WINDOWS:
    tbl30, n_ev30 = window_table(ev30, sig30, w)
    tbl60, n_ev60 = window_table(ev60, sig60, w)
    res["windows"][w] = {"events_d60_cd30": n_ev30, "events_d60_cd60": n_ev60,
                         "detectors_cd30": tbl30, "detectors_cd60": tbl60}
    print("%-4s ev30=%d ev60=%d | ACCEL cd60 %s" % (
        w, n_ev30, n_ev60,
        {k: tbl60["ACCEL"][k] for k in ("signals", "tp_signals", "tp_unique_events",
                                        "precision_pct", "recall_pct", "lead_med_min")}),
        flush=True)

# ---------- ACCEL 적중 원장(H2, cd60) ----------
ev_w = {s: [e for e, f in v if in_win(e, "H2") and f["d60"]] for s, v in ev60.items()}
ev_w = {s: v for s, v in ev_w.items() if v}
ledger = []
for sym, sl in sig60["ACCEL"].items():
    ss = [(t, st) for t, st in sl if in_win(t, "H2")]
    if not ss:
        continue
    ev = sorted(ev_w.get(sym, []))
    for t, st in ss:
        hit = None
        for e in ev:
            if t + K.TP_LO <= e <= t + K.TP_HI:
                hit = e
                break
        dup = sum(1 for t2, _ in ss if hit and hit - K.TP_HI <= t2 <= hit - K.TP_LO)
        ledger.append({
            "market": sym, "signal_ts_kst": kstr(t), "signal_ts": t,
            "strength_ret5_pct": round(st, 2),
            "first_received_at": None, "first_received_at_status": "unverified",
            "hit": hit is not None,
            "surge_ts_kst": kstr(hit) if hit else None,
            "actual_lead_min": round((hit - t) / 60.0, 1) if hit else None,
            "dup_signals_on_same_event": dup if hit else None})
res["accel_ledger_h2_cd60"] = ledger

# ---------- ACCEL 파라미터 민감도(H2, cd60) ----------
sens = []
for thr in (0.015, 0.02, 0.025, 0.03):
    for mult in (1.5, 2.0, 2.5):
        n = tp = 0
        for sym, a in K.load_symbols():
            if len(a["ts"]) < 62:
                continue
            i = np.arange(60, len(a["ts"]))
            dense = (a["ts"][i] - a["ts"][i - 60]) == 3600
            ret5 = a["c"][i] / a["c"][i - 5] - 1.0
            pr15 = a["c"][i - 5] / a["c"][i - 20] - 1.0
            pv = np.concatenate([[0.0], np.cumsum(a["tp"])])
            turn = pv[i] - pv[i - 60]
            m = dense & (ret5 >= thr) & (ret5 >= mult * pr15) & (turn >= 5e7) & (a["c"][i] > 0)
            idx = i[m]
            if len(idx) == 0:
                continue
            s = K.to_signals(a, idx, ret5[m] * 100.0, 3600)
            s = [(t, st) for t, st in s if in_win(t, "H2")]
            if not s:
                continue
            ev = sorted(ev_w.get(sym, []))
            n += len(s)
            for t, _ in s:
                if any(t + K.TP_LO <= e <= t + K.TP_HI for e in ev):
                    tp += 1
        sens.append({"ret5_thr_pct": round(thr * 100, 1), "mult": mult, "signals": n,
                     "tp": tp, "precision_pct": round(100.0 * tp / n, 2) if n else None,
                     "signals_per_day": round(n / days_in("H2"), 1)})
res["accel_sensitivity_h2"] = sens
print("sensitivity done", flush=True)

# ---------- 커버리지 ----------
cov_sum = {}
for w, (ws, we) in WINDOWS.items():
    mins = int((we - ws) // 60)
    active = [s for s, c in cover.items() if c.get(w + "_bars", 0) > 0]
    bars = sum(c.get(w + "_bars", 0) for c in cover.values())
    cov_sum[w] = {
        "expected_minutes": mins, "active_symbols": len(active), "bars": bars,
        "coverage_pct": round(100.0 * bars / (len(active) * mins), 2) if active else None,
        "symbols_ge98pct": len([s for s in active
                                if cover[s].get(w + "_bars", 0) >= 0.98 * mins]),
        "symbols_lt50pct": len([s for s in active
                                if cover[s].get(w + "_bars", 0) < 0.5 * mins])}
res["coverage"] = cov_sum
worst = sorted([(c.get("HOLD_bars", 0) / max(1, cov_sum["HOLD"]["expected_minutes"]), s)
                for s, c in cover.items()], key=lambda x: x[0])[:25]
res["coverage"]["HOLD_worst_symbols"] = [
    {"market": s, "bars": cover[s].get("HOLD_bars", 0),
     "expected": cov_sum["HOLD"]["expected_minutes"],
     "coverage_pct": round(100.0 * r, 1),
     "max_gap_min": cover[s].get("HOLD_gap_min")} for r, s in worst]
res["coverage"]["per_symbol"] = cover
res["gap_events_h2"] = [{"market": s, "ts_kst": kstr(t)} for s, t in gap_events
                        if in_win(t, "H2")]

(OUT / "stage_a.json").write_text(json.dumps(res, ensure_ascii=False), encoding="utf-8")
print("elapsed %.1fs" % (time.monotonic() - t0))
