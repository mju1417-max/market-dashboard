#!/usr/bin/env python3
"""7차 업비트 독립 연구 — B단계: 순열검정(5,000회)·오경보 예산 비교·기저율.

Null 모형
  M1 symbol-shift        : 6차 방식(종목별 +15분~+3일 전진 이동). 6차 코드의 실제 동작.
  M2 symbol-day-rotation : (종목, KST일) 안에서 원형 회전 — 일 단위 시장 체제·종목 내 군집 보존.
  M3 market-block-shift  : 시장 전체를 같은 오프셋으로 원형 이동 — 시장 공통 충격·군집 모두 보존.

통계량: TP(15~60분 선행 적중) 신호 수. p = (관측 이상 순열 수 + 1) / (N + 1).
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
NPERM = 5000
RULES = ("S1", "GEN3", "ACCEL")
FLOORS = {"S1": 5e7, "GEN3": 1e7, "ACCEL": 5e7}
CD = 3600
TP_LO_MIN, TP_HI_MIN = K.TP_LO // 60, K.TP_HI // 60

H2_S, H2_E = K.kst(2026, 11, 15, 0, 0), K.kst(2026, 11, 18, 23, 4)
POST_S = K.kst(2026, 11, 18, 20, 1)
HOLD_S = K.kst(2026, 11, 18, 23, 16)
HIST_S, HIST_E = K.kst(2026, 10, 19, 0, 0), K.kst(2026, 11, 14, 23, 59)


def kstr(t):
    return datetime.fromtimestamp(int(t), K.KST).strftime("%Y-%m-%d %H:%M")


def build(db="op"):
    t0 = time.monotonic()
    loader = K.load_symbols() if db == "op" else K.load_symbols_hist()
    D = {}
    gap = []
    for sym, a in loader:
        ev30, g = K.find_events(a, cooldown=1800)
        ev60, _ = K.find_events(a, cooldown=3600)
        gap += [(sym, x) for x in g]
        s = {}
        for r, fl in FLOORS.items():
            idx, meta = K.signals(a, r, fl)
            s[r] = K.to_signals(a, idx, meta["strength"], CD) if len(idx) else []
        ts = a["ts"]
        dense = np.zeros(len(ts), dtype=bool)
        if len(ts) >= 61:
            dense[60:] = (ts[60:] - ts[:-60]) == 3600
        D[sym] = {"ts": ts, "ev60": ev60, "sig": s,
                  "ok60": dense & (a["c"] >= K.NOISE_KRW) & (a["c"] > 0)}
        del ev30
    print("build[%s] %d syms %.1fs" % (db, len(D), time.monotonic() - t0), flush=True)
    return D, gap


def window_struct(D, ws, we):
    win_min = int((we - ws) // 60) + 1
    minutes = np.arange(win_min, dtype=np.int64) * 60 + ws
    ev, sig, look, elig = {}, {r: {} for r in RULES}, {r: {} for r in RULES}, {}
    emask = {}
    for sym, d in D.items():
        ts = d["ts"]
        e = np.array([int(t) for t, f in d["ev60"] if f["d60"] and ws <= t <= we],
                     dtype=np.int64)
        if len(e):
            ev[sym] = np.sort(e)
        ins = (ts >= ws) & (ts <= we)
        mi = ((ts[ins] - ws) // 60).astype(np.int64)
        elig[sym] = np.unique(mi[d["ok60"][ins]])
        m = np.zeros(win_min, dtype=bool)
        m[elig[sym]] = True
        emask[sym] = m
        hit = np.zeros(win_min, dtype=bool)
        if len(e):
            k = np.searchsorted(e, minutes + K.TP_LO, "left")
            ok = k < len(e)
            hit[ok] = e[k[ok]] <= minutes[ok] + K.TP_HI
        hit &= m          # 실제 봉이 있는 분에서만 적중 가능(순열도 같은 조건)
        for r in RULES:
            ss = [(t, st) for t, st in d["sig"][r] if ws <= t <= we]
            if ss:
                sig[r][sym] = ss
                look[r][sym] = hit
    return ev, sig, look, emask, win_min


def tp_at(sig_r, look_r, ws):
    n = tp = 0
    for sym, ss in sig_r.items():
        lk = look_r[sym]
        idx = np.array([(t - ws) // 60 for t, _ in ss], dtype=np.int64)
        ok = (idx >= 0) & (idx < len(lk))
        n += len(ss)
        tp += int(lk[idx[ok]].sum())
    return n, tp


def perm_null(sig_r, look_r, emask, ws, we, kind, rng, nperm=NPERM, evmin=None,
              nperm_recall=800):
    """순열 후에도 '실제 봉이 있는 분'에만 놓이도록 제약. 적중률(TP/놓인 신호)로도 기록.

    evmin: {sym: [급등 분 인덱스]} — 주어지면 순열 하 재현율도 같이 센다.
    """
    win_min = int((we - ws) // 60) + 1
    syms = list(sig_r.keys())
    arr = {s: np.array([(t - ws) // 60 for t, _ in sig_r[s]], dtype=np.int64)
           for s in syms}
    if kind == "M2":
        day, mid, dstart = {}, {}, {}
        for s in syms:
            t = ws + arr[s] * 60
            day[s] = (t + 9 * 3600) // 86400
            mid[s] = ((t + 9 * 3600) % 86400) // 60
            dstart[s] = day[s] * 86400 - 9 * 3600
    null = np.zeros(nperm, dtype=np.int64)
    placed = np.zeros(nperm, dtype=np.int64)
    rec = np.zeros(nperm, dtype=np.int64)
    for p in range(nperm):
        tot = 0
        plc = 0
        cov = 0
        for s in syms:
            if kind == "M1":
                idx = arr[s] + int(rng.integers(900, 86400 * 3)) // 60
            elif kind == "M2":
                uniq = np.unique(day[s])
                newmid = np.empty(len(arr[s]), dtype=np.int64)
                for d in uniq:
                    sel = day[s] == d
                    newmid[sel] = (mid[s][sel] + int(rng.integers(0, 1440))) % 1440
                idx = (dstart[s] + newmid * 60 - ws) // 60
            else:  # M3
                idx = (arr[s] + int(rng.integers(0, win_min))) % win_min
            ok = (idx >= 0) & (idx < win_min)
            idx = idx[ok]
            ok2 = emask[s][idx]
            idx = idx[ok2]
            plc += len(idx)
            tot += int(look_r[s][idx].sum())
            if evmin is not None and p < nperm_recall and len(idx):
                ev = evmin.get(s)
                if ev is not None and len(ev):
                    m = np.zeros(len(ev), dtype=bool)
                    for x in idx:
                        a = np.searchsorted(ev, x + TP_LO_MIN, "left")
                        b = np.searchsorted(ev, x + TP_HI_MIN, "right")
                        if b > a:
                            m[a:b] = True
                    cov += int(m.sum())
        null[p] = tot
        placed[p] = plc
        rec[p] = cov
    rate = np.where(placed > 0, null / np.maximum(placed, 1), np.nan)
    return null, placed, rate, (rec if evmin is not None else None)


def base_rate(look_r, emask, ws, we):
    """무작위 '사용 가능 분'(봉이 있고 60분 연속)이 15~60분 뒤 급등을 맞히는 비율."""
    tot = hit = 0
    for sym, lk in look_r.items():
        em = emask.get(sym)
        if em is None or not em.any():
            continue
        tot += int(em.sum())
        hit += int(lk[em].sum())
    return (hit / tot if tot else None), tot, hit


def evaluate(D, ws, we, nperm=NPERM, label=""):
    ev, sig, look, emask, win_min = window_struct(D, ws, we)
    nd = (we - ws) / 86400.0
    n_ev = sum(len(v) for v in ev.values())
    row = {"label": label, "start_kst": kstr(ws), "end_kst": kstr(we),
           "days": round(nd, 3), "events_d60": n_ev, "symbols": len(D), "detectors": {}}
    for r in RULES:
        if not sig[r]:
            row["detectors"][r] = {"signals": 0}
            continue
        n, tp = tp_at(sig[r], look[r], ws)
        rec = 0
        for sym, evs in ev.items():
            sg = sorted(t for t, _ in sig[r].get(sym, []))
            if sg:
                for e in evs:
                    if any(e - K.TP_HI <= t <= e - K.TP_LO for t in sg):
                        rec += 1
        uniq, leads = set(), []
        for sym, ss in sig[r].items():
            lk = look[r][sym]
            evs = ev.get(sym, np.array([], dtype=np.int64))
            for t, _ in ss:
                idx = (t - ws) // 60
                if 0 <= idx < len(lk) and lk[idx]:
                    k0 = np.searchsorted(evs, t + K.TP_LO, "left")
                    uniq.add((sym, int(evs[k0])))
                    leads.append((evs[k0] - t) / 60.0)
        br, tot_min, hit_min = base_rate(look[r], emask, ws, we)
        prec = 100.0 * tp / n
        cell = {"signals": n, "signals_per_day": round(n / nd, 1), "tp": tp,
                "tp_unique_events": len(uniq), "precision_pct": round(prec, 2),
                "recall_pct": round(100.0 * rec / n_ev, 2) if n_ev else None,
                "lead_med_min": round(float(np.median(leads)), 1) if leads else None,
                "lead_p25_min": round(float(np.percentile(leads, 25)), 1) if leads else None,
                "lead_mean_min": round(float(np.mean(leads)), 1) if leads else None,
                "base_rate_pct": round(100.0 * br, 3) if br else None,
                "lift_vs_base": round(prec / (100.0 * br), 1) if br else None,
                "eligible_minutes": tot_min, "null": {}}
        obs_rate = tp / n
        evmin = {}
        for sym, evs in ev.items():
            evmin[sym] = np.sort(((evs - ws) // 60).astype(np.int64))
        for kind in ("M1", "M2", "M3"):
            null, placed, rate, nrec = perm_null(sig[r], look[r], emask, ws, we, kind, rng,
                                                 nperm, evmin if kind != "M1" else None)
            pv_count = (int((null >= tp).sum()) + 1) / (len(null) + 1)
            pv = (int((rate >= obs_rate).sum()) + 1) / (len(null) + 1)
            cell["null"][kind] = {
                "p_rate": round(pv, 5), "p_count": round(pv_count, 5),
                "n_perm": len(null),
                "null_tp_mean": round(float(null.mean()), 3),
                "null_placed_mean": round(float(placed.mean()), 1),
                "null_rate_pct": round(100.0 * float(np.nanmean(rate)), 2),
                "null_rate_p95_pct": round(100.0 * float(np.nanpercentile(rate, 95)), 2),
                "lift_rate": round(100.0 * obs_rate / (100.0 * float(np.nanmean(rate))), 2)
                if np.nanmean(rate) > 0 else None,
                "kept_frac": round(float(placed.mean()) / max(1, n), 3)}
            if nrec is not None:
                nr = nrec[:min(800, len(nrec))]
                cell["null"][kind]["null_recall_mean_pct"] = (
                    round(100.0 * float(nr.mean()) / n_ev, 2) if n_ev else None)
                cell["null"][kind]["p_recall"] = round(
                    (int((nr >= rec).sum()) + 1) / (len(nr) + 1), 5)
                cell["null"][kind]["n_perm_recall"] = len(nr)
            tests.append({"scope": label, "rule": r, "null": kind, "p": pv,
                          "obs_rate_pct": round(100.0 * obs_rate, 2), "n_perm": len(null)})
        # 오경보 예산
        cell["budget"] = {}
        byday = {}
        for sym, ss in sig[r].items():
            for t, st in ss:
                byday.setdefault(K.day_str(t), []).append((st, sym, t))
        for k in (5, 10, 20):
            picks = []
            for d, lst in byday.items():
                d0 = int(datetime.strptime(d, "%Y-%m-%d").replace(tzinfo=K.KST).timestamp())
                frac = max(0, min(we, d0 + 86400) - max(ws, d0)) / 86400.0
                lst.sort(key=lambda x: -x[0])
                picks += lst[:max(0, int(round(k * frac)))]
            nn = tpk = 0
            evk, lk_leads = set(), []
            for st, sym, t in picks:
                nn += 1
                lk = look[r].get(sym)
                if lk is None:
                    continue
                idx = (t - ws) // 60
                if 0 <= idx < len(lk) and lk[idx]:
                    tpk += 1
                    evs = ev.get(sym, np.array([], dtype=np.int64))
                    k0 = np.searchsorted(evs, t + K.TP_LO, "left")
                    evk.add((sym, int(evs[k0])))
                    lk_leads.append((evs[k0] - t) / 60.0)
            cell["budget"][k] = {
                "alerts": nn, "alerts_per_day": round(nn / nd, 1), "tp": tpk,
                "precision_pct": round(100.0 * tpk / nn, 2) if nn else None,
                "recall_pct": round(100.0 * len(evk) / n_ev, 2) if n_ev else None,
                "lead_med_min": round(float(np.median(lk_leads)), 1) if lk_leads else None}
        row["detectors"][r] = cell
        print("%-12s %-5s n=%-4d tp=%-3d prec=%-6s rec=%-6s lift=%-6s budget=%s" % (
            label, r, n, tp, cell["precision_pct"], cell["recall_pct"],
            cell["lift_vs_base"],
            {k: (v["alerts"], v["precision_pct"], v["recall_pct"])
             for k, v in cell["budget"].items()}), flush=True)
    return row


tests = []
res = {"meta": {"nperm": NPERM, "cooldown_signal_min": 60, "cooldown_event_min": 60,
                "tp_window": "15 ≤ e−t ≤ 60분", "generated_kst":
                datetime.now(K.KST).isoformat()}, "windows": {}}
rng = np.random.default_rng(20261119)

D, gap = build("op")
DATA_END = max(int(d["ts"][-1]) for d in D.values())
res["windows"]["H2"] = evaluate(D, H2_S, H2_E, NPERM, "op/H2")
res["windows"]["HOLD"] = evaluate(D, HOLD_S, DATA_END, 2000, "op/HOLD")
res["windows"]["POST"] = evaluate(D, POST_S, H2_E, NPERM, "op/POST")

DH, gapH = build("hist")
DATA_END_H = max(int(d["ts"][-1]) for d in DH.values())
res["windows"]["H1_EXT"] = evaluate(DH, HIST_S, HIST_E, 2000, "hist/H1_EXT")
res["windows"]["H1_EXT"]["data_end_kst"] = kstr(DATA_END_H)

tests_sorted = sorted(tests, key=lambda x: x["p"])
m = len(tests_sorted)
q_prev = 1.0
for i in range(m - 1, -1, -1):
    q = min(q_prev, tests_sorted[i]["p"] * m / (i + 1))
    tests_sorted[i]["bh_q"] = round(q, 5)
    q_prev = q
for t in tests_sorted:
    t["bonferroni_threshold"] = round(0.05 / m, 6)
    t["pass_bh_0.05"] = bool(t["bh_q"] <= 0.05)
    t["pass_bonferroni"] = bool(t["p"] <= 0.05 / m)
res["tests"] = tests_sorted
res["multiplicity"] = {
    "family_size": m, "family": "규칙 3 × 창 4 × null 3",
    "bonferroni_alpha": round(0.05 / m, 6),
    "n_pass_bh": sum(1 for t in tests_sorted if t["pass_bh_0.05"]),
    "n_pass_bonferroni": sum(1 for t in tests_sorted if t["pass_bonferroni"]),
    "p_min_possible": round(1.0 / (NPERM + 1), 6)}

(OUT / "stage_b.json").write_text(json.dumps(res, ensure_ascii=False), encoding="utf-8")
print("done", json.dumps(res["multiplicity"], ensure_ascii=False))
