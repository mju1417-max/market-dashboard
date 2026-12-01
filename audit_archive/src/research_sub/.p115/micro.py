"""P115 — 체결강도 수집률 77% 실측 (mode=ro)."""
import sqlite3, json, re, statistics, collections, datetime, os

WS = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
ST = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state")
MICRO = os.path.join(ST, "upbit_micro.db")
C1M = os.path.join(ST, "upbit_1m.db")
OUT = os.path.join(WS, "research", ".p115", "micro.json")

log = open(os.path.join(ST, "micro_collect.log")).read().splitlines()
runs = []
pat = re.compile(r"^(\S+)\tts=(\S+)\tob=(\d+)\ttick=(\d+)/(\d+)\tfail=(\d+)\trows=(\d+)\tbudget_hit=(\d+)\t([\d.]+)s\t(\w+)")
for l in log:
    m = pat.match(l)
    if not m:
        continue
    runs.append({"at": m.group(1), "bucket": m.group(2), "ob": int(m.group(3)),
                 "ok": int(m.group(4)), "targets": int(m.group(5)), "fail": int(m.group(6)),
                 "rows": int(m.group(7)), "budget_hit": int(m.group(8)),
                 "sec": float(m.group(9)), "status": m.group(10)})

today = [r for r in runs if r["at"].startswith("2026-11-29") and r["targets"] > 0]
yday = [r for r in runs if r["at"].startswith("2026-11-28")]
def summ(rs):
    rs = [r for r in rs if r["targets"] > 0]
    if not rs: return {}
    pct = [r["ok"] / r["targets"] * 100 for r in rs]
    return {"n_runs": len(rs), "tick_pct_mean": round(statistics.mean(pct), 1),
            "tick_pct_median": round(statistics.median(pct), 1),
            "tick_pct_min": round(min(pct), 1), "tick_pct_max": round(max(pct), 1),
            "p10": round(sorted(pct)[int(len(pct) * .1)], 1),
            "p25": round(sorted(pct)[int(len(pct) * .25)], 1),
            "n_100": sum(1 for x in pct if x == 100), "n_le80": sum(1 for x in pct if x <= 80),
            "n_lt77": sum(1 for x in pct if x < 77),
            "budget_hit_rate": round(sum(r["budget_hit"] for r in rs) / len(rs) * 100, 1),
            "sec_mean": round(statistics.mean(r["sec"] for r in rs), 2),
            "sec_max": max(r["sec"] for r in rs)}

out = {"log_runs": len(runs), "today": summ(today), "yesterday": summ(yday),
       "target_round": next((r for r in runs if r["at"].startswith("2026-11-29T14:37")), None),
       "last_12": runs[-12:]}

# ---- 14:37 버킷의 미확보 종목 식별 ----
b = 1795930620
con = sqlite3.connect("file:" + MICRO + "?mode=ro", uri=True)
rows = con.execute("SELECT market,buy_ratio_bp,n_trades,net_buy_krw FROM micro_5m WHERE ts=?", (b,)).fetchall()
have = {m for m, br, nt, nb in rows if br is not None}
# 인접 버킷에서 체결강도가 있던 종목 = 대상 집합 근사 (targets 100)
neigh = {}
for bb in (b - 300, b + 300, b - 600, b + 600):
    s = {m for (m,) in con.execute("SELECT market FROM micro_5m WHERE ts=? AND buy_ratio_bp IS NOT NULL", (bb,))}
    neigh[bb] = s
target_approx = set().union(*neigh.values()) | have
missing = sorted(target_approx - have)
out["bucket_1437"] = {
    "rows": len(rows), "tick_present": len(have), "target_approx": len(target_approx),
    "missing_n": len(missing), "missing": missing,
    "tick_pct_of_target": round(len(have & target_approx) / len(target_approx) * 100, 1),
}

# ---- 미확보 종목의 가격 편향 (14:37 직전 60분 수익률, 당일 급등 여부) ----
con1 = sqlite3.connect("file:" + C1M + "?mode=ro", uri=True)
def ret60(market, end_epoch):
    r = con1.execute(
        "SELECT ts_utc,close FROM candles_1m WHERE market=? AND ts_utc<=? ORDER BY ts_utc DESC LIMIT 65",
        (market, datetime.datetime.utcfromtimestamp(end_epoch).strftime("%Y-%m-%dT%H:%M:%S"))).fetchall()
    if len(r) < 2:
        return None
    return (r[0][1] / r[-1][1] - 1) * 100

def day_stats(market, day="2026-11-29"):
    r = con1.execute("SELECT max(high),min(low) FROM candles_1m WHERE market=? AND ts_utc LIKE ?",
                     (market, day + "%")).fetchone()
    o = con1.execute("SELECT open FROM candles_1m WHERE market=? AND ts_utc LIKE ? ORDER BY ts_utc LIMIT 1",
                     (market, day + "%")).fetchone()
    if not r or not o or r[0] is None:
        return None
    return {"max_from_open_pct": round((r[0] / o[0] - 1) * 100, 2),
            "min_from_open_pct": round((r[1] / o[0] - 1) * 100, 2)}

comp = []
for grp, syms in (("covered", sorted(have & target_approx)), ("missing", missing)):
    rr, dd = [], []
    for m in syms:
        v = ret60(m, b)
        if v is not None:
            rr.append(v)
        s = day_stats(m)
        if s:
            dd.append(s["max_from_open_pct"])
    comp.append({"group": grp, "n_symbols": len(syms), "n_price": len(rr),
                 "ret60_mean": round(statistics.mean(rr), 3) if rr else None,
                 "ret60_median": round(statistics.median(rr), 3) if rr else None,
                 "share_ret60_pos_pct": round(sum(1 for x in rr if x > 0) / len(rr) * 100, 1) if rr else None,
                 "day_max_mean": round(statistics.mean(dd), 2) if dd else None,
                 "n_day_up5": sum(1 for x in dd if x >= 5), "n_day": len(dd)})
out["bias_1437"] = comp

# ---- 당일 급등(+5%) 중 미확보 종목이 포함됐는지 ----
# 당일 고가/시가 +5% 이상 종목
surge = []
for (m,) in con1.execute("SELECT DISTINCT market FROM candles_1m").fetchall():
    s = day_stats(m)
    if s and s["max_from_open_pct"] >= 5:
        surge.append((m, s["max_from_open_pct"]))
out["day_surge_n"] = len(surge)
out["surge_in_missing"] = [x for x in surge if x[0] in missing]
out["surge_in_covered"] = [x for x in surge if x[0] in (have & target_approx)]

# ---- 원장 거래와의 교차: 14:37 버킷이 포함된 120분 창의 GEN3 거래 ----
tr = json.load(open(os.path.join(WS, "research", ".p115", "trades.json")))["trades"]
win = [t for t in tr if t["entry_epoch"] - 3600 <= b <= t["exit_epoch"] + 3600]
out["trades_in_window"] = [{"id": t["id"], "symbol": t["symbol"], "entry": t["entry_ts"],
                            "pnl": t["pnl_pct"], "in_missing": t["symbol"] in missing}
                           for t in win]
out["trades_in_window_n"] = len(win)

json.dump(out, open(OUT, "w"), ensure_ascii=False, indent=1)
print(json.dumps({k: v for k, v in out.items() if k not in ("bucket_1437",)}, ensure_ascii=False, indent=1)[:4000])
print("bucket", json.dumps(out["bucket_1437"], ensure_ascii=False)[:800])
print("bias", json.dumps(out["bias_1437"], ensure_ascii=False))
print("surge in missing", out["surge_in_missing"])
print("trades in window", out["trades_in_window_n"], out["trades_in_window"])
