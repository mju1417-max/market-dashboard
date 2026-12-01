#!/usr/bin/env python3
"""7차 미국 독립 연구 — Stage C: ET 세션일 기준 교정 분석.

- 세션: pre 04:00-09:30 / reg 09:30-16:00 / aft 16:00-20:00 (ET, EST 고정)
- 평가 창: W1 = ET 11-11~11-13, W2 = ET 11-16~11-17 (완전 세션), 11-18 = 부분(사후 홀드아웃)
- 사건 A(6차 호환, 4~6시간 전 종가 대비 +5%) / 사건 B(전방정의, 이후 60분 내 +5% 시작점)
- 오경보 예산: ET 거래일당 시간순 5/10/20건
"""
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
LEAD_LO, LEAD_HI = 900, 3600
ET = 5 * 3600
RULES = ("ACCEL", "S3", "GEN16", "VOL3X")
SESS = ("pre", "reg", "aft")
NPERM = 5000
D = lambda d: datetime.fromtimestamp(d * 86400, timezone.utc).strftime("%Y-%m-%d")


def iso(t, off=-ET):
    return datetime.fromtimestamp(int(t) + off, timezone.utc).strftime("%Y-%m-%dT%H:%M")


def session_stats():
    """(etday, session) 별 시장 방향·변동성 (종목 동일가중)."""
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    agg = defaultdict(list)
    cur = con.execute("SELECT symbol, ts_utc, open, high, low, close FROM candles_1m ORDER BY 1,2")
    sym, rows = None, []

    def flush(sym, rows):
        if not rows or len(rows) < 3:
            return
        ts = np.array([r[0] for r in rows], dtype=np.int64)
        o = np.array([r[1] for r in rows]); h = np.array([r[2] for r in rows])
        l = np.array([r[3] for r in rows]); c = np.array([r[4] for r in rows])
        ets = ts - ET
        dd = ets // 86400
        secs = ets % 86400
        for d in np.unique(dd):
            m = dd == d
            for name, a, b in (("pre", 4 * 3600, 9 * 3600 + 1800), ("reg", 9 * 3600 + 1800, 16 * 3600),
                               ("aft", 16 * 3600, 20 * 3600)):
                mm = m & (secs >= a) & (secs < b) & (c > 0)
                if mm.sum() < 3:
                    continue
                cc = c[mm]
                agg[(int(d), name)].append((sym, cc[-1] / cc[0] - 1.0,
                                            (h[mm].max() - l[mm].min()) / cc[0] * 100.0, int(mm.sum())))

    for row in cur:
        if row[0] != sym:
            flush(sym, rows)
            sym, rows = row[0], []
        rows.append(row[1:])
    flush(sym, rows)
    con.close()
    out = {}
    for k, v in agg.items():
        r = np.array([x[1] for x in v])
        out["%s/%s" % (D(k[0]), k[1])] = dict(n_sym=len(v), median_ret_pct=round(float(np.median(r)) * 100, 3),
                                              mean_ret_pct=round(float(r.mean()) * 100, 3),
                                              pct_up=round(float((r > 0).mean()) * 100, 1),
                                              median_range_pct=round(float(np.median([x[2] for x in v])), 2),
                                              median_bars=int(np.median([x[3] for x in v])))
    return out


def main():
    t0 = time.monotonic()
    c = pickle.load(open(CACHE, "rb"))
    syms = c["symbols"]
    sstat = session_stats()
    print("session stats %.1fs" % (time.monotonic() - t0), flush=True)

    evA = {s: np.array(sorted(t for (t, ss, ed, d60, d15) in d["evA"] if d60), dtype=np.int64) for s, d in syms.items()}
    evA_all = {s: np.array(sorted(t for (t, ss, ed, d60, d15) in d["evA"]), dtype=np.int64) for s, d in syms.items()}
    evA_meta = {s: {(t): (ss, ed, d60, d15) for (t, ss, ed, d60, d15) in d["evA"]} for s, d in syms.items()}
    evB = {s: np.array(sorted(t for (t, ss, ed) in d["evB"]), dtype=np.int64) for s, d in syms.items()}
    evB_meta = {s: {(t): (ss, ed) for (t, ss, ed) in d["evB"]} for s, d in syms.items()}

    days_all = sorted({int(d) for d in c["day_stats"]})
    W1 = [d for d in days_all if D(d) in ("2026-11-11", "2026-11-12", "2026-11-13")]
    W2 = [d for d in days_all if D(d) in ("2026-11-16", "2026-11-17")]
    WP = [d for d in days_all if D(d) == "2026-11-18"]
    FULL = W1 + W2
    print("W1", [D(d) for d in W1], "W2", [D(d) for d in W2], "WP", [D(d) for d in WP], flush=True)

    # ---------- 신호 준비 ----------
    sig = {r: defaultdict(list) for r in RULES}     # rule -> sym -> [(t,sess,etday)]
    for s, d in syms.items():
        for r in RULES:
            for (t, sess, ed) in d["sig"][r]:
                sig[r][s].append((int(t), sess, int(ed)))
    for r in RULES:
        for s in sig[r]:
            sig[r][s].sort()

    # ---------- 신호→사건 연결 ----------
    def link(sig_list, ev, sess_only=False):
        """[(t,sess,etday)] + sorted ev → (tp_flags, link_ev)"""
        idx_t = np.array([x[0] for x in sig_list], dtype=np.int64)
        if len(idx_t) == 0 or len(ev) == 0:
            return np.zeros(len(idx_t), bool), [None] * len(idx_t)
        lo = np.searchsorted(ev, idx_t + LEAD_LO, "left")
        hi = np.searchsorted(ev, idx_t + LEAD_HI, "right")
        ok = hi > lo
        link_ev = [int(ev[lo[k]]) if ok[k] else None for k in range(len(idx_t))]
        return ok, link_ev

    res = {"meta": {"built_at_kst": datetime.now(timezone.utc).isoformat(), "db": str(DB),
                    "windows": {"W1_et": [D(d) for d in W1], "W2_et": [D(d) for d in W2],
                                "Wpartial_et": [D(d) for d in WP]},
                    "session_def_et": {"pre": "04:00-09:30", "reg": "09:30-16:00", "aft": "16:00-20:00"},
                    "lead_window_min": [15, 60], "cooldown_min": 30, "price_floor_usd": 1.0},
           "session_market": sstat}

    # ---------- 평가: 규칙 × 창 × 세션 × 사건정의 ----------
    def evaluate(rule, days, ev_kind, sess_filter=None, per_day=False):
        evbook = evA if ev_kind == "A" else evB
        out = dict(signals=0, tp=0, tp_events=set(), n_events=0, censored=0, per_day={},
                   records=[], dup=Counter(), no_ev_sym=0)
        days_set = set(days)
        for s, lst in sig[rule].items():
            sel = [x for x in lst if x[2] in days_set and (sess_filter is None or x[1] == sess_filter)]
            if not sel:
                continue
            # 우측 절단(신호 후 60분이 데이터 밖)은 오경보에서 제외
            keep = [x for x in sel if x[0] + LEAD_HI <= syms[s]["last"]]
            cens = len(sel) - len(keep)
            out["censored"] += cens
            if not keep:
                continue
            ok, lnk = link(keep, evbook.get(s, np.array([], dtype=np.int64)))
            for k, x in enumerate(keep):
                d = x[2]
                st = out["per_day"].setdefault(D(d), dict(signals=0, tp=0))
                st["signals"] += 1
                out["signals"] += 1
                if ok[k]:
                    st["tp"] += 1
                    out["tp"] += 1
                    out["tp_events"].add((s, lnk[k]))
                    out["records"].append(dict(symbol=s, signal_ts_utc=iso(x[0], 0), signal_ts_et=iso(x[0]),
                                               session=x[1], et_day=D(d), surge_ts_utc=iso(lnk[k], 0),
                                               lead_min=round((lnk[k] - x[0]) / 60.0, 1)))
            dups = Counter(lnk[k] for k in range(len(keep)) if ok[k] and lnk[k] is not None)
            out["dup"].update(dups)
        ev_days = set(D(d) for d in days)
        for s, ev in evbook.items():
            if s not in sig[rule] and s not in syms:
                continue
            for t in ev:
                if D((int(t) - ET) // 86400) in ev_days:
                    meta = evA_meta[s][int(t)] if ev_kind == "A" else evB_meta[s][int(t)]
                    sess = meta[0]
                    if sess_filter and sess != sess_filter:
                        continue
                    out["n_events"] += 1
        # recall: 사건별 선행신호 존재
        rec = 0
        for s, lst in sig[rule].items():
            sel = np.array([x[0] for x in lst if x[2] in days_set and (sess_filter is None or x[1] == sess_filter)],
                           dtype=np.int64)
            if not len(sel):
                continue
            ev = evbook.get(s)
            if ev is None or not len(ev):
                continue
            for t in ev:
                t = int(t)
                if D((t - ET) // 86400) not in ev_days:
                    continue
                meta = evA_meta[s][t] if ev_kind == "A" else evB_meta[s][t]
                if sess_filter and meta[0] != sess_filter:
                    continue
                lo = np.searchsorted(sel, t - LEAD_HI, "left")
                hi = np.searchsorted(sel, t - LEAD_LO, "right")
                if hi > lo:
                    rec += 1
        sig_n = max(out["signals"], 1)
        out["recall_hits"] = rec
        out["precision_pct"] = round(100.0 * out["tp"] / sig_n, 2)
        out["recall_pct"] = round(100.0 * rec / out["n_events"], 2) if out["n_events"] else None
        out["fp_per_etday"] = round((out["signals"] - out["tp"]) / max(len(days), 1), 1)
        out["signals_per_etday"] = round(out["signals"] / max(len(days), 1), 1)
        out["unique_tp_events"] = len(out["tp_events"])
        out["dup_signals_per_tp_event"] = round(out["signals"] and
                                               sum(out["dup"].values()) / max(len(out["dup"]), 1), 2)
        for k in ("tp_events", "dup", "records"):
            out.pop(k) if k == "tp_events" else None
        return out

    ev_summary = {}
    for ev_kind in ("A", "B"):
        # 사건 모집단
        for wname, days in (("W1", W1), ("W2", W2), ("W12", FULL), ("WP", WP)):
            ds = set(D(d) for d in days)
            for sk, sv in (("all", None),) + tuple((x, x) for x in SESS):
                n = 0
                for s, ev in (evA if ev_kind == "A" else evB).items():
                    for t in ev:
                        t = int(t)
                        if D((t - ET) // 86400) in ds:
                            meta = evA_meta[s][t] if ev_kind == "A" else evB_meta[s][t]
                            if sv is None or meta[0] == sv:
                                n += 1
                ev_summary["%s/%s/%s" % (ev_kind, wname, sk)] = n
    res["event_population"] = ev_summary

    evals = {}
    for ev_kind in ("A", "B"):
        for wname, days in (("W1", W1), ("W2", W2), ("W12", FULL), ("WP", WP)):
            for r in RULES:
                key = "%s/%s/%s" % (ev_kind, wname, r)
                evals[key] = evaluate(r, days, ev_kind)
            for sk in SESS:
                evals["%s/%s/%s/ACCEL_%s" % (ev_kind, wname, "sess", sk)] = evaluate("ACCEL", days, ev_kind, sk)
                evals["%s/%s/%s/GEN16_%s" % (ev_kind, wname, "sess", sk)] = evaluate("GEN16", days, ev_kind, sk)
    res["evaluations"] = evals

    # ---------- 오경보 예산 5/10/20 ----------
    budget = {}
    for ev_kind in ("A", "B"):
        for wname, days in (("W12", FULL), ("W2", W2)):
            for r in ("ACCEL", "GEN16", "S3"):
                byday = defaultdict(list)
                for s, lst in sig[r].items():
                    for x in lst:
                        if x[2] in set(days) and x[0] + LEAD_HI <= syms[s]["last"]:
                            byday[D(x[2])].append((x[0], s))
                for N in (5, 10, 20, None):
                    tp = n = 0
                    for d, items in byday.items():
                        items.sort()
                        take = items if N is None else items[:N]
                        for t, s in take:
                            ev = (evA if ev_kind == "A" else evB).get(s, np.array([], dtype=np.int64))
                            a = np.searchsorted(ev, t + LEAD_LO, "left")
                            b = np.searchsorted(ev, t + LEAD_HI, "right")
                            n += 1
                            tp += int(b > a)
                    budget["%s/%s/%s/budget_%s" % (ev_kind, wname, r, N)] = dict(
                        alarms=n, tp=tp, precision_pct=round(100 * tp / max(n, 1), 2),
                        alarms_per_day=round(n / max(len(days), 1), 1))
    res["budget"] = budget

    # ---------- 사건 중복·지속 분석 (사건 A 결함 정량화) ----------
    # 사건 A 중 '직전 60분 내 이미 +5% 상태였던 연속 사건' vs '새 상승' 비율
    cont = fresh = 0
    for s, ev in evA_all.items():
        if not len(ev):
            continue
        ets = np.array(sorted(int(t) for t in ev))
        for i, t in enumerate(ets):
            # 같은 종목의 직전 사건이 60분 이내면 '연속'
            if i > 0 and t - ets[i - 1] <= 3600:
                cont += 1
            else:
                fresh += 1
    res["eventA_continuation"] = dict(events=cont + fresh, chained_within_60min=cont, fresh=fresh,
                                      chained_share_pct=round(100 * cont / max(cont + fresh, 1), 1))
    # 사건 A 발생 60분 전 대비 실제 추가 상승폭
    rises = []
    for s, d in syms.items():
        pass
    res["elapsed_s"] = round(time.monotonic() - t0, 1)
    (OUT / "stage_c.json").write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print("done %.1fs" % res["elapsed_s"], flush=True)
    for k in ("A/W12/ACCEL", "A/W12/GEN16", "A/W12/S3", "A/W12/VOL3X", "A/W1/ACCEL", "A/W1/GEN16",
              "A/W2/ACCEL", "A/W2/GEN16", "B/W12/ACCEL", "B/W12/GEN16", "B/W12/S3", "B/W2/ACCEL", "B/W2/GEN16"):
        v = evals[k]
        print(k, dict(signals=v["signals"], tp=v["tp"], prec=v["precision_pct"], n_ev=v["n_events"],
                      recall=v["recall_pct"], fp_day=v["fp_per_etday"], uniq=v["unique_tp_events"]), flush=True)


if __name__ == "__main__":
    main()
