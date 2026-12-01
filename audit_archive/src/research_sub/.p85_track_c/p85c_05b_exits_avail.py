#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""85차 트랙C 4항 — 수신 가용성 제약을 넣은 5/15/30/60/120분 청산 + 사전등록 동적 규칙 비교.

수정 전(v1) 결과는 exit_rules_study_v1_lookahead.json 에 보존(백필 봉 사용 = 미래정보 누수).
사전등록: prereg_exit_rules_v1.json + prereg_exit_rules_v1a_amendment.json (실행 전 작성)
"""
import json, numpy as np, datetime as dt, statistics, random, glob, hashlib, sqlite3, os

ART = "<WORKSPACE>/research/.p85_track_c/artifacts"
FROZ = "<WORKSPACE>/research/.p85_track_c/frozen"
PREREG = "<WORKSPACE>/research/.p85_track_c/prereg_exit_rules_v1.json"
AMEND = "<WORKSPACE>/research/.p85_track_c/prereg_exit_rules_v1a_amendment.json"
UPDB = "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
KST = dt.timezone(dt.timedelta(hours=9))
SLOTS, E0 = 3, 100.0
FEE, SLIP = 0.0005, 0.0005
GRACE = 600

def ep(s):
    s = s.replace("T", " ")[:19]
    if len(s) == 16: s += ":00"
    return int(dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST).timestamp())
def iso(e): return dt.datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%d %H:%M:%S")

bars = dict(np.load(ART + "/bars_cache.npz"))
TS = {k: v[:, 0].astype(np.int64) for k, v in bars.items()}
# first receipt time per (symbol, bar)
con = sqlite3.connect("file:" + UPDB + "?mode=ro", uri=True)
RECV = {}
for m, b, r in con.execute("select market,bar_ts,received_at from bar_receipts"):
    RECV.setdefault(m, {})[b] = min(r, RECV.get(m, {}).get(b, 1 << 62))

d = json.load(open(sorted(glob.glob(FROZ + "/gen3_*.json"))[-1]))
arc = [json.loads(l) for l in open(sorted(glob.glob(FROZ + "/archive_*.jsonl"))[-1])]
rows = {r["id"]: dict(r, _src="archive") for r in arc}
for r in d["closed"]: rows[r["id"]] = dict(r, _src="live")

entries = []
for r in rows.values():
    if not r.get("entry_ts_epoch") or not r.get("entry_price") or not r.get("net_entry_price"): continue
    entries.append({"id": r["id"], "symbol": r["symbol"], "entry": r["entry_ts_epoch"],
                    "entry_price": float(r["entry_price"]), "net_entry": float(r["net_entry_price"])})
entries.sort(key=lambda x: (x["entry"], x["symbol"]))

def idx_ge(sym, t):
    return int(np.searchsorted(TS[sym], t, side="left"))

def available_exit(e, hmin):
    """t_H 이후 최초로 't_H+GRACE초까지 수신된' 봉의 종가."""
    sym = e["symbol"]; a = bars[sym]; ts = TS[sym]; rec = RECV.get(sym, {})
    t = e["entry"] + hmin * 60
    i = idx_ge(sym, t)
    while i < len(a) and ts[i] <= t + 3600:  # 1시간까지만 탐색
        rv = rec.get(int(ts[i]))
        if rv is not None and rv <= t + GRACE:
            return float(a[i, 4]), int(ts[i]), rv
        i += 1
    return None

def net_pct(e, px):
    return (px * (1 - FEE) * (1 - SLIP) / e["net_entry"] - 1) * 100

def path_stats(e, hmin):
    """가용 봉(수신이 hmin 시점까지 이뤄진 봉)만으로 MFE/MAE — 시간 내 실제로 알 수 있었던 가격 경로."""
    sym = e["symbol"]; a = bars[sym]; ts = TS[sym]; rec = RECV.get(sym, {})
    i0 = idx_ge(sym, e["entry"]); t_end = e["entry"] + hmin * 60
    hi = lo = None
    for i in range(i0, len(a)):
        if ts[i] > t_end: break
        rv = rec.get(int(ts[i]))
        if rv is None or rv > t_end + GRACE: continue
        hi = float(a[i, 2]) if hi is None else max(hi, float(a[i, 2]))
        lo = float(a[i, 3]) if lo is None else min(lo, float(a[i, 3]))
    if hi is None: return None, None
    return (hi / e["entry_price"] - 1) * 100, (lo / e["entry_price"] - 1) * 100

def rule_dynamic(e, kind, maxmin=120):
    sym = e["symbol"]; a = bars[sym]; ts = TS[sym]; rec = RECV.get(sym, {})
    ne = e["net_entry"]; i0 = idx_ge(sym, e["entry"]); t_end = e["entry"] + maxmin * 60
    if kind == "SL15_TP30_MAX120":
        sl, tp = ne * (1 - 0.015), ne * (1 + 0.03)
        peak = ne
        for i in range(i0, len(a)):
            t = int(ts[i])
            if t > t_end: break
            rv = rec.get(t)
            if rv is None or rv > t_end + GRACE: continue
            o, h, l, c = a[i, 1], a[i, 2], a[i, 3], a[i, 4]
            # 봉을 알게 된 시각 기준으로만 판정(그 전 가격으로 체결했다고 가정하지 않는다)
            if l <= sl: return sl, t, "SL", rv
            if h >= tp: return tp, t, "TP", rv
    elif kind == "TRAIL20_MAX120":
        peak = ne
        for i in range(i0, len(a)):
            t = int(ts[i])
            if t > t_end: break
            rv = rec.get(t)
            if rv is None or rv > t_end + GRACE: continue
            c = float(a[i, 4]); peak = max(peak, c); line = peak * (1 - 0.02)
            if c <= line and t > e["entry"]: return line, t, "TRAIL", rv
    else:
        raise ValueError(kind)
    v = available_exit(e, maxmin)
    if v is None: return None
    return v[0], v[1], "expiry", v[2]

res = {}
for e in entries:
    for h in (5, 15, 30, 60, 120):
        v = available_exit(e, h)
        mfe, mae = path_stats(e, h)
        res.setdefault(f"H{h}", []).append({"id": e["id"], "symbol": e["symbol"], "entry": e["entry"],
            "day": iso(e["entry"])[:10], "pnl": round(net_pct(e, v[0]), 4) if v else None,
            "px_ts": v[1] if v else None, "px_lag": (v[2] - v[1]) if v else None,
            "mfe": round(mfe, 3) if mfe is not None else None, "mae": round(mae, 3) if mae is not None else None})
    for kind in ("SL15_TP30_MAX120", "TRAIL20_MAX120"):
        r = rule_dynamic(e, kind)
        mfe, mae = path_stats(e, 120)
        res.setdefault(kind, []).append({"id": e["id"], "symbol": e["symbol"], "entry": e["entry"],
            "day": iso(e["entry"])[:10], "pnl": round(net_pct(e, r[0]), 4) if r else None,
            "exit_ts": r[1] if r else None, "exit_kind": r[2] if r else "no_px",
            "px_lag": (r[3] - r[1]) if r else None,
            "mfe": round(mfe, 3) if mfe is not None else None, "mae": round(mae, 3) if mae is not None else None})

def portfolio(trades, slots=SLOTS, e0=E0):
    tr = sorted([t for t in trades if t.get("pnl") is not None], key=lambda t: (t["entry"], t["symbol"]))
    cash, openp, fills = e0, [], []
    for t in tr:
        still = []
        for p in sorted(openp, key=lambda x: x["exit_ts"]):
            if p["exit_ts"] <= t["entry"]:
                cash += p["notional"] * (1 + p["net"] / 100)
            else:
                still.append(p)
        openp = still
        if len(openp) >= slots: continue
        equity = cash + sum(p["notional"] for p in openp)
        notional = min(cash, equity / slots)
        if notional <= 1e-9: continue
        exit_ts = t.get("px_ts") or t.get("exit_ts") or t["entry"] + 7200
        openp.append({"exit_ts": exit_ts, "notional": notional, "net": t["pnl"]})
        cash -= notional
        t["_notional"] = notional
        fills.append(t)
    for p in openp: cash += p["notional"] * (1 + p["net"] / 100)
    eqs, peak, mdd = e0, e0, 0.0
    for p in sorted(fills, key=lambda x: (x.get("px_ts") or x.get("exit_ts") or 0)):
        eqs += p["_notional"] * p["pnl"] / 100
        peak = max(peak, eqs); mdd = max(mdd, (peak - eqs) / peak * 100)
    return {"n_filled": len(fills), "equity_end": round(cash, 4),
            "portfolio_return_pct": round((cash / e0 - 1) * 100, 4), "realized_mdd_pct": round(mdd, 4),
            "sum_pnl_pct": round(sum(p["pnl"] for p in fills), 3),
            "mean_pnl_pct": round(statistics.mean([p["pnl"] for p in fills]), 4) if fills else None}

def summarize(name, trades, seg=""):
    ok = [t for t in trades if t.get("pnl") is not None]
    by_day = {}
    for t in ok: by_day.setdefault(t["day"], []).append(t["pnl"])
    days = list(by_day); random.seed(5); bs = []
    if len(days) > 1:
        for _ in range(1000):
            pick = [random.choice(days) for _ in days]
            v = [x for d_ in pick for x in by_day[d_]]
            if v: bs.append(statistics.mean(v))
    bs.sort()
    return {"rule": name, "segment": seg or "all", "n": len(ok), "unmeasurable": len(trades) - len(ok),
            "mean_pnl_pct": round(statistics.mean([t["pnl"] for t in ok]), 4) if ok else None,
            "sum_pnl_pct": round(sum(t["pnl"] for t in ok), 3) if ok else None,
            "win_rate": round(sum(1 for t in ok if t["pnl"] > 0) / len(ok), 4) if ok else None,
            "ci95_day_boot": [round(bs[int(0.025 * len(bs))], 4), round(bs[int(0.975 * len(bs))], 4)] if bs else None,
            "mfe_mean": round(statistics.mean([t["mfe"] for t in ok if t["mfe"] is not None]), 3) if any(t["mfe"] is not None for t in ok) else None,
            "mae_mean": round(statistics.mean([t["mae"] for t in ok if t["mae"] is not None]), 3) if any(t["mae"] is not None for t in ok) else None,
            "px_lag_p50": round(statistics.median([t["px_lag"] for t in ok if t.get("px_lag") is not None]), 1) if any(t.get("px_lag") is not None for t in ok) else None,
            **portfolio(trades)}

CUT = ep("2026-11-24 12:00:00")
out = {"generated_at": dt.datetime.now(KST).isoformat(),
       "prereg_sha256": hashlib.sha256(open(PREREG, "rb").read()).hexdigest(),
       "amendment_sha256": hashlib.sha256(open(AMEND, "rb").read()).hexdigest(),
       "entries": len(entries), "entry_window": [iso(entries[0]["entry"]), iso(entries[-1]["entry"])],
       "no_fill_ledger": d["stats"].get("no_fill"),
       "all": {k: summarize(k, v) for k, v in res.items()},
       "derive": {k: summarize(k, [t for t in v if t["entry"] < CUT], "derive") for k, v in res.items()},
       "holdout": {k: summarize(k, [t for t in v if t["entry"] >= CUT], "holdout") for k, v in res.items()}}
sel = max(out["derive"], key=lambda k: (out["derive"][k]["portfolio_return_pct"], out["derive"][k]["mean_pnl_pct"] or -9, -out["derive"][k]["realized_mdd_pct"]))
rank = sorted(out["holdout"], key=lambda k: -out["holdout"][k]["portfolio_return_pct"])
out["selection"] = {"chosen_on_derive": sel, "criterion": "derive 3슬롯 자본곡선 수익률 최대(사전등록)",
                    "holdout_result": out["holdout"][sel], "holdout_rank": rank.index(sel) + 1,
                    "holdout_order": [(k, out["holdout"][k]["portfolio_return_pct"], out["holdout"][k]["mean_pnl_pct"]) for k in rank]}
json.dump(out, open(ART + "/exit_rules_study.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps({"entries": out["entries"], "window": out["entry_window"],
                  "all": {k: (v["n"], v["unmeasurable"], v["mean_pnl_pct"], v["portfolio_return_pct"], v["realized_mdd_pct"]) for k, v in out["all"].items()},
                  "derive": {k: (v["mean_pnl_pct"], v["portfolio_return_pct"]) for k, v in out["derive"].items()},
                  "holdout": {k: (v["mean_pnl_pct"], v["portfolio_return_pct"]) for k, v in out["holdout"].items()},
                  "selection": out["selection"]}, ensure_ascii=False, indent=1))
