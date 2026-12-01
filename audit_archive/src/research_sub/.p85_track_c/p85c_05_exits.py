#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""85차 트랙C 4항(추가 지시 #16833 3·4) — 검증된 동일 진입에서 5/15/30/60/120분 청산과
사전등록 동적 청산 규칙 비교 + derive/holdout 고정 검증.

사전등록: research/.p85_track_c/prereg_exit_rules_v1.json (실행 전 작성)
"""
import json, numpy as np, datetime as dt, statistics, random, glob, hashlib, os, sys

ART = "<WORKSPACE>/research/.p85_track_c/artifacts"
FROZ = "<WORKSPACE>/research/.p85_track_c/frozen"
PREREG = "<WORKSPACE>/research/.p85_track_c/prereg_exit_rules_v1.json"
KST = dt.timezone(dt.timedelta(hours=9))
SLOTS, E0 = 3, 100.0
FEE, SLIP = 0.0005, 0.0005

def ep(s):
    s = s.replace("T", " ")[:19]
    if len(s) == 16: s += ":00"
    return int(dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST).timestamp())
def iso(e): return dt.datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%d %H:%M:%S")

bars = dict(np.load(ART + "/bars_cache.npz"))
TS = {k: v[:, 0].astype(np.int64) for k, v in bars.items()}
d = json.load(open(sorted(glob.glob(FROZ + "/gen3_*.json"))[-1]))
arc = [json.loads(l) for l in open(sorted(glob.glob(FROZ + "/archive_*.jsonl"))[-1])]
rows = {r["id"]: dict(r, _src="archive") for r in arc}
for r in d["closed"]: rows[r["id"]] = dict(r, _src="live")

entries = []
for r in rows.values():
    if not r.get("entry_ts_epoch") or not r.get("entry_price") or not r.get("net_entry_price"):
        continue
    entries.append({"id": r["id"], "symbol": r["symbol"], "entry": r["entry_ts_epoch"],
                    "entry_price": float(r["entry_price"]), "net_entry": float(r["net_entry_price"]),
                    "symbol_score": 0.0})
entries.sort(key=lambda x: (x["entry"], x["symbol"]))

def bar_idx(sym, t, side="left"):
    return int(np.searchsorted(TS[sym], t, side=side))

def exit_at_horizon(e, hmin, max_look=300):
    a = bars[e["symbol"]]; ts = TS[e["symbol"]]
    t = e["entry"] + hmin * 60
    i = bar_idx(e["symbol"], t)
    if i >= len(a) or ts[i] > t + max_look:
        return None
    return float(a[i, 4]), int(ts[i])

def path_stats(e, hmin):
    a = bars[e["symbol"]]; ts = TS[e["symbol"]]
    i0 = bar_idx(e["symbol"], e["entry"]); i1 = bar_idx(e["symbol"], e["entry"] + hmin * 60, side="right")
    if i1 <= i0: return None, None
    hi = float(a[i0:i1, 2].max()); lo = float(a[i0:i1, 3].min())
    return (hi / e["entry_price"] - 1) * 100, (lo / e["entry_price"] - 1) * 100

def net_pct(e, exit_price):
    return (exit_price * (1 - FEE) * (1 - SLIP) / e["net_entry"] - 1) * 100

def rule_dynamic(e, kind, maxmin=120):
    a = bars[e["symbol"]]; ts = TS[e["symbol"]]
    i0 = bar_idx(e["symbol"], e["entry"]); i1 = bar_idx(e["symbol"], e["entry"] + maxmin * 60, side="right")
    ne = e["net_entry"]
    if kind == "SL15_TP30_MAX120":
        sl = ne * (1 - 0.015); tp = ne * (1 + 0.03)
        for i in range(i0, i1):
            o, h, l, c = a[i, 1], a[i, 2], a[i, 3], a[i, 4]
            if l <= sl: return sl, int(ts[i]), "SL"
            if h >= tp: return tp, int(ts[i]), "TP"
        if i1 - i0 <= 0: return None, None, "no_bar"
        # 만기: 120분 이후 최초 가격
        v = exit_at_horizon(e, maxmin)
        return (v[0], v[1], "expiry") if v else (None, None, "no_px")
    if kind == "TRAIL20_MAX120":
        peak = ne
        for i in range(i0, i1):
            c = float(a[i, 4])
            peak = max(peak, c)
            line = peak * (1 - 0.02)
            if c <= line and i > i0:
                return line, int(ts[i]), "TRAIL"
        v = exit_at_horizon(e, maxmin)
        return (v[0], v[1], "expiry") if v else (None, None, "no_px")
    raise ValueError(kind)

# --- each entry × each rule
results = {}
for e in entries:
    for h in (5, 15, 30, 60, 120):
        v = exit_at_horizon(e, h)
        mfe, mae = path_stats(e, h)
        results.setdefault(f"H{h}", []).append({
            "id": e["id"], "symbol": e["symbol"], "entry": e["entry"], "day": iso(e["entry"])[:10],
            "pnl": round(net_pct(e, v[0]), 4) if v else None, "px_ts": v[1] if v else None,
            "mfe": round(mfe, 3) if mfe is not None else None, "mae": round(mae, 3) if mae is not None else None})
    for kind in ("SL15_TP30_MAX120", "TRAIL20_MAX120"):
        px, tsx, why = rule_dynamic(e, kind)
        mfe, mae = path_stats(e, 120)
        results.setdefault(kind, []).append({
            "id": e["id"], "symbol": e["symbol"], "entry": e["entry"], "day": iso(e["entry"])[:10],
            "pnl": round(net_pct(e, px), 4) if px else None, "exit_ts": tsx, "exit_kind": why,
            "mfe": round(mfe, 3) if mfe is not None else None, "mae": round(mae, 3) if mae is not None else None})

def portfolio(trades, slots=SLOTS, e0=E0):
    """p79 portfolio_fixed 축약: 진입시점 주문금액 확정·현금 잠금·비레버리지."""
    tr = [t for t in trades if t.get("pnl") is not None]
    tr = sorted(tr, key=lambda t: (t["entry"], t["symbol"]))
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
        target = equity / slots
        n = min(cash, target)
        if n <= 1e-9: continue
        exit_ts = t.get("px_ts") or t.get("exit_ts") or (t["entry"] + 7200)
        openp.append({"exit_ts": exit_ts, "notional": n, "net": t["pnl"]})
        t["_notional"] = n
        cash -= n
        fills.append(t)
    if openp:
        for p in sorted(openp, key=lambda x: x["exit_ts"]):
            cash += p["notional"] * (1 + p["net"] / 100)
    eq = cash
    curve, peak, mdd = [E0], E0, 0.0
    for p in sorted(fills, key=lambda x: (x.get("px_ts") or x.get("exit_ts") or 0)):
        pass
    # realized MDD in fill order by exit
    eqs = E0; peak = E0; mdd = 0.0
    for p in sorted(fills, key=lambda x: (x.get("px_ts") or x.get("exit_ts") or 0)):
        eqs += p["_notional"] * p["pnl"] / 100
        peak = max(peak, eqs); mdd = max(mdd, (peak - eqs) / peak * 100)
    return {"n_filled": len(fills), "equity_end": round(eq, 4),
            "portfolio_return_pct": round((eq / E0 - 1) * 100, 4), "realized_mdd_pct": round(mdd, 4),
            "sum_pnl_pct": round(sum(p["pnl"] for p in fills), 3),
            "mean_pnl_pct": round(statistics.mean([p["pnl"] for p in fills]), 4) if fills else None}

def summarize(name, trades, seg=""):
    ok = [t for t in trades if t.get("pnl") is not None]
    no_px = len(trades) - len(ok)
    by_day = {}
    for t in ok: by_day.setdefault(t["day"], []).append(t["pnl"])
    random.seed(5); bs = []
    days = list(by_day)
    if len(days) > 1:
        for _ in range(1000):
            pick = [random.choice(days) for _ in days]
            v = [x for d_ in pick for x in by_day[d_]]
            if v: bs.append(statistics.mean(v))
    bs.sort()
    return {"rule": name, "segment": seg, "n": len(ok), "no_price": no_px,
            "mean_pnl_pct": round(statistics.mean([t["pnl"] for t in ok]), 4) if ok else None,
            "sum_pnl_pct": round(sum(t["pnl"] for t in ok), 3) if ok else None,
            "win_rate": round(sum(1 for t in ok if t["pnl"] > 0) / len(ok), 4) if ok else None,
            "ci95_day_boot": [round(bs[int(0.025 * len(bs))], 4), round(bs[int(0.975 * len(bs))], 4)] if bs else None,
            "mfe_mean": round(statistics.mean([t["mfe"] for t in ok if t["mfe"] is not None]), 3) if any(t["mfe"] is not None for t in ok) else None,
            "mae_mean": round(statistics.mean([t["mae"] for t in ok if t["mae"] is not None]), 3) if any(t["mae"] is not None for t in ok) else None,
            **portfolio(trades)}

CUT = ep("2026-11-24 12:00:00")
out = {"prereg_sha256": hashlib.sha256(open(PREREG, "rb").read()).hexdigest(),
       "generated_at": dt.datetime.now(KST).isoformat(),
       "entries": len(entries), "entry_window": [iso(entries[0]["entry"]), iso(entries[-1]["entry"])],
       "no_fill_in_ledger": d["stats"].get("no_fill"), "n_closed_total": d["stats"].get("n_closed")}
allr, der, hold = {}, {}, {}
for name, trs in results.items():
    allr[name] = summarize(name, trs)
    der[name] = summarize(name, [t for t in trs if t["entry"] < CUT], "derive")
    hold[name] = summarize(name, [t for t in trs if t["entry"] >= CUT], "holdout")
out["all"] = allr; out["derive"] = der; out["holdout"] = hold
sel = max(der, key=lambda k: (der[k]["portfolio_return_pct"], der[k]["mean_pnl_pct"] or -9, -der[k]["realized_mdd_pct"]))
out["selection"] = {"chosen_on_derive": sel, "criterion": "3슬롯 자본곡선 수익률 최대",
                    "holdout_result": hold[sel], "holdout_rank_of_chosen": sorted(hold, key=lambda k: -hold[k]["portfolio_return_pct"]).index(sel) + 1}
json.dump(out, open(ART + "/exit_rules_study.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps({k: v for k, v in out.items()}, ensure_ascii=False, indent=1))
