#!/usr/bin/env python3
"""7차 미국 독립 연구 — Stage E: 일자별·시장방향 조건부, 미포착 원인 분해, TP 원본 레코드, 홀드아웃."""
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
ISO = lambda t, off=0: datetime.fromtimestamp(int(t) + off, timezone.utc).strftime("%Y-%m-%dT%H:%M")


def load_sym(sym):
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    rows = con.execute("SELECT ts_utc, open, high, low, close, volume FROM candles_1m WHERE symbol=? ORDER BY ts_utc",
                       (sym,)).fetchall()
    con.close()
    if not rows:
        return None
    a = np.array([[r[0]] + [float(x) for x in r[1:]] for r in rows])
    return dict(ts=a[:, 0].astype(np.int64), o=a[:, 1], h=a[:, 2], l=a[:, 3], c=a[:, 4], v=a[:, 5])


def main():
    t0 = time.monotonic()
    c = pickle.load(open(CACHE, "rb"))
    syms = c["symbols"]
    cstat = json.load(open(OUT / "stage_c.json"))
    sstat = cstat["session_market"]
    days_all = sorted({int(d) for d in c["day_stats"]})
    W1 = [d for d in days_all if D(d) in ("2026-11-11", "2026-11-12", "2026-11-13")]
    W2 = [d for d in days_all if D(d) in ("2026-11-16", "2026-11-17")]
    W12 = W1 + W2
    WP = [d for d in days_all if D(d) == "2026-11-18"]
    res = {}
    dd_ts = {s: np.array(sorted(int(t) for (t, ss, ed) in dd["sig"]["ACCEL"]), dtype=np.int64)
             for s, dd in syms.items()}

    # ---------- 1) 일자·세션별 성과 (H1/H2 우열 원인) ----------
    perday = {}
    for r in ("ACCEL", "GEN16", "S3"):
        for d in days_all + [None]:
            pass
    def day_eval(rule, day, ev_kind, sess=None, min_ts=None):
        evbook = {s: np.array(sorted(int(t) for (t, ss, ed, d60, d15) in dd["evA"] if d60), dtype=np.int64)
                  for s, dd in syms.items()} if ev_kind == "A" else \
                 {s: np.array(sorted(int(t) for (t, ss, ed) in dd["evB"]), dtype=np.int64) for s, dd in syms.items()}
        sig_n = tp = 0
        for s, dd in syms.items():
            sel = [(int(t), ss, ed) for (t, ss, ed) in dd["sig"][rule]
                   if (day is None or ed == day) and (sess is None or ss == sess)
                   and (min_ts is None or int(t) >= min_ts) and int(t) + LEAD_HI <= dd["last"]]
            if not sel:
                continue
            ev = evbook.get(s, np.array([], dtype=np.int64))
            for t, ss, ed in sel:
                sig_n += 1
                if len(ev):
                    a = np.searchsorted(ev, t + LEAD_LO, "left"); b = np.searchsorted(ev, t + LEAD_HI, "right")
                    tp += int(b > a)
        return dict(signals=sig_n, tp=tp, precision_pct=round(100 * tp / max(sig_n, 1), 2))

    perday = {}
    for d in days_all:
        key = D(d)
        row = {"et_day": key}
        for r in ("ACCEL", "GEN16", "S3"):
            row[r] = {"A": day_eval(r, d, "A"), "B": day_eval(r, d, "B")}
        row["market_reg"] = sstat.get("%s/reg" % key)
        row["market_pre"] = sstat.get("%s/pre" % key)
        row["market_aft"] = sstat.get("%s/aft" % key)
        perday[key] = row
    res["per_day"] = perday

    # 세션×일자 (ACCEL, 사건 B)
    persess = {}
    for d in W12:
        for s in ("pre", "reg", "aft"):
            persess["%s/%s" % (D(d), s)] = {"ACCEL": day_eval("ACCEL", d, "B", s),
                                            "GEN16": day_eval("GEN16", d, "B", s),
                                            "market": sstat.get("%s/%s" % (D(d), s))}
    res["per_session_day_B"] = persess

    # ---------- 2) 시장 방향 조건부 (세션일 중앙 수익률 부호) ----------
    cond = defaultdict(lambda: dict(signals=0, tp=0, sessions=[]))
    for d in W12:
        for s in ("pre", "reg", "aft"):
            m = sstat.get("%s/%s" % (D(d), s))
            if not m:
                continue
            bucket = "up" if m["median_ret_pct"] > 0.05 else ("down" if m["median_ret_pct"] < -0.05 else "flat")
            for r in ("ACCEL", "GEN16"):
                e = day_eval(r, d, "B", s)
                cell = cond["%s/%s" % (r, bucket)]
                cell["signals"] += e["signals"]; cell["tp"] += e["tp"]
                cell["sessions"].append("%s/%s(%.2f%%)" % (D(d), s, m["median_ret_pct"]))
    res["market_direction_B"] = {k: dict(v, precision_pct=round(100 * v["tp"] / max(v["signals"], 1), 2))
                                 for k, v in cond.items()}

    # ---------- 3) 미포착 원인 분해 (사건 A, W12, ACCEL) ----------
    reason = Counter()
    examples = []
    for s, dd in syms.items():
        evs = [int(t) for (t, ss, ed, d60, d15) in dd["evA"] if d60 and ed in W12]
        if not evs:
            continue
        sg = [int(t) for (t, ss, ed) in dd["sig"]["ACCEL"]]
        if not sg:
            reason["no_signal_ever"] += len(evs)
            continue
        sg = np.array(sorted(sg))
        a = load_sym(s)
        if a is None:
            reason["no_bars"] += len(evs); continue
        ts, cc, vv, oo = a["ts"], a["c"], a["v"], a["o"]
        idx = {int(t): i for i, t in enumerate(ts)}
        for e in evs:
            lo, hi = e - LEAD_HI, e - LEAD_LO
            k0 = np.searchsorted(sg, lo, "left"); k1 = np.searchsorted(sg, hi, "right")
            if k1 > k0:
                reason["captured"] += 1; continue
            # 후보 봉 구간
            cand = [i for i, t in enumerate(ts) if lo <= t <= hi]
            cont = [i for i in cand if i >= 60 and ts[i] - ts[i - 60] == 3600]
            if not cont:
                reason["no_continuity_60m"] += 1; continue
            turn = np.array([float(vv[i - 60:i + 1].sum()) for i in cont])
            liq = [i for i, x in zip(cont, turn) if x >= 1e5]
            if not liq:
                reason["liquidity_floor"] += 1; continue
            pops = [i for i in liq if cc[i] / cc[i - 5] - 1.0 >= 0.02]
            if not pops:
                reason["no_5m_2pct_pop"] += 1; continue
            acc = [i for i in pops if cc[i] / cc[i - 5] - 1.0 >= 2.0 * (cc[i - 5] / cc[i - 20] - 1.0)]
            if not acc:
                reason["accel_2x_failed"] += 1; continue
            reason["cooldown_or_floor_else"] += 1
            if len(examples) < 5:
                examples.append(dict(symbol=s, event=ISO(e), pop_bars=[ISO(int(ts[i])) for i in pops[:3]]))
    res["miss_reasons_A_W12_ACCEL"] = dict(counts=dict(reason), examples=examples,
                                           total=sum(reason.values()))

    # ---------- 4) TP 원본 레코드 (#2) ----------
    def records(rule, days, ev_kind):
        out = []
        evbook = {s: np.array(sorted(int(t) for (t, ss, ed, d60, d15) in dd["evA"] if d60), dtype=np.int64)
                  for s, dd in syms.items()} if ev_kind == "A" else \
                 {s: np.array(sorted(int(t) for (t, ss, ed) in dd["evB"]), dtype=np.int64) for s, dd in syms.items()}
        dset = set(days)
        for s, dd in syms.items():
            sel = [(int(t), ss, ed) for (t, ss, ed) in dd["sig"][rule]
                   if ed in dset and int(t) + LEAD_HI <= dd["last"]]
            if not sel:
                continue
            ev = evbook.get(s, np.array([], dtype=np.int64))
            if not len(ev):
                continue
            linked = {}
            for t, ss, ed in sel:
                a = np.searchsorted(ev, t + LEAD_LO, "left"); b = np.searchsorted(ev, t + LEAD_HI, "right")
                if b <= a:
                    continue
                e = int(ev[a])
                linked.setdefault(e, []).append((t, ss, ed))
            for e, hits in linked.items():
                for t, ss, ed in hits:
                    pre = np.searchsorted(dd_ts.get(s, np.array([], dtype=np.int64)), t)
                    out.append(dict(market="US", symbol=s, session=ss, et_day=D(ed),
                                    signal_ts_utc=ISO(t), signal_ts_et=ISO(t, -ET),
                                    signal_confirmed_at=ISO(t + 60),
                                    first_received_at=None, realtime_status="unverified",
                                    first_received_note="분봉 수신시각 미저장(fetch_log는 종목 최종 수집시각만)",
                                    surge_ts_utc=ISO(e), surge_ts_et=ISO(e, -ET),
                                    actual_lead_min=round((e - t) / 60.0, 1),
                                    pre_signal_data_available="replay: 신호봉 직전 60분 연속 61봉 확보",
                                    dup_signals_on_same_event=len(hits)))
        return out

    res["tp_records"] = {
        "ACCEL_A_W12": records("ACCEL", W12, "A"),
        "ACCEL_B_W12": records("ACCEL", W12, "B"),
        "GEN16_A_W12": records("GEN16", W12, "A"),
        "GEN16_B_W12": records("GEN16", W12, "B"),
    }
    for k in res["tp_records"]:
        res["tp_records"][k] = res["tp_records"][k]

    # ---------- 5) 선행 고지 특성 ----------
    leads = [r["actual_lead_min"] for r in res["tp_records"]["ACCEL_B_W12"]]
    prior = []
    for s, dd in syms.items():
        sel = [(int(t), ss, ed) for (t, ss, ed) in dd["sig"]["ACCEL"] if ed in set(W12)]
        if not sel:
            continue
        a = load_sym(s)
        if a is None:
            continue
        idx = {int(t): i for i, t in enumerate(a["ts"])}
        for t, ss, ed in sel:
            i = idx.get(t)
            if i is not None and i >= 60:
                prior.append(round((a["c"][i] / a["c"][i - 60] - 1.0) * 100, 2))
    prior = np.array(prior) if prior else np.array([0.0])
    res["lead_profile_B_ACCEL"] = dict(
        n=len(leads), median_min=float(np.median(leads)) if leads else None,
        p25=float(np.percentile(leads, 25)) if leads else None,
        p75=float(np.percentile(leads, 75)) if leads else None,
        prior60_return_pct=dict(median=round(float(np.median(prior)), 2),
                                share_above_0=round(float((prior > 0).mean()) * 100, 1),
                                share_above_3=round(float((prior > 3).mean()) * 100, 1),
                                share_below_m2=round(float((prior < -2).mean()) * 100, 1)))
    # 사건 B 연쇄 비율
    cont = fresh = 0
    for s, dd in syms.items():
        ets = sorted(int(t) for (t, ss, ed) in dd["evB"])
        for i, t in enumerate(ets):
            if i and t - ets[i - 1] <= 3600:
                cont += 1
            else:
                fresh += 1
    res["eventB_continuation"] = dict(events=cont + fresh, chained_within_60min=cont,
                                      chained_share_pct=round(100 * cont / max(cont + fresh, 1), 1))

    # ---------- 6) 홀드아웃: 11-18 (부분 세션, 10:00 ET 이후) ----------
    ho = {}
    d18 = [d for d in WP]
    if d18:
        cutoff = d18[0] * 86400 + ET + 10 * 3600
        for r in ("ACCEL", "GEN16"):
            ho["%s_B_all" % r] = day_eval(r, d18[0], "B")
            ho["%s_B_after10" % r] = day_eval(r, d18[0], "B", None, cutoff)
            ho["%s_A_all" % r] = day_eval(r, d18[0], "A")
        ho["note"] = "11-18 ET 세션은 진행 중(데이터 15:09 ET까지)이고 종목별 커버리지가 4시간 창 단위로 거칠어 부분 표본"
    res["holdout_1118"] = ho
    res["elapsed_s"] = round(time.monotonic() - t0, 1)
    (OUT / "stage_e.json").write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: v for k, v in res.items() if k in ("miss_reasons_A_W12_ACCEL", "lead_profile_B_ACCEL",
                                                            "eventB_continuation", "holdout_1118",
                                                            "market_direction_B")}, ensure_ascii=False, indent=1)[:3000])
    print("per-day ACCEL B:", {k: v["ACCEL"]["B"] for k, v in perday.items()})
    print("per-day GEN16 A:", {k: v["GEN16"]["A"] for k, v in perday.items()})
    print("per-day ACCEL A:", {k: v["ACCEL"]["A"] for k, v in perday.items()})
    print("done %.1fs" % res["elapsed_s"])


if __name__ == "__main__":
    main()
