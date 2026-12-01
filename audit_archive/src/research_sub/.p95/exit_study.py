"""95차 — GEN3 동일 진입 청산 대안 비교 (사전 고정 spec: research/.p95/exit_spec_20261127.json).

봉 소스: api(업비트 공개 API로 채운 거래별 창 완전 봉, research/.p95/api_bars.db) 기본 / db(운영 수집 1분봉)는 민감도 비교.
변형: strict(+120분 봉 ±3분 요구, 없으면 미확인 제외) / ledger(+120분 봉 없으면 창의 마지막 관측봉으로 만기, 장부 관례)

모든 팔의 표본은 BASE_120M 청산이 가능한 거래로 동일하게 고정한다(팔별 표본 차이 금지).
읽기 전용. 운영 규칙·코드·DB 변경 없음.
"""
import json, sqlite3, datetime, random, sys, os, collections
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import uptrades

KST = datetime.timezone(datetime.timedelta(hours=9))
DB = "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.replica.db"
API_DB = "research/.p95/api_bars.db"
COST = 0.1999
TOL_MIN = 3
CUTOFF = "2026-11-27T14:00:00"   # 확정 시각 컷(분석 시점 고정) — 이 시각 이후 확정분은 표본 제외
NOW_MAX = 1795756800            # 2026-11-27T14:20 KST — 120분 창이 끝난 거래만 포함


def ts2epoch(s):
    return int(datetime.datetime.fromisoformat(s).replace(tzinfo=KST).timestamp())


def epoch2ts(e):
    return datetime.datetime.fromtimestamp(e, KST).strftime("%Y-%m-%dT%H:%M")


def load_bars_db(conn, market, e0, e1):
    rows = conn.execute(
        "select ts_kst,open,high,low,close from candles_1m where market=? and ts_kst>=? and ts_kst<=? order by ts_kst",
        (market, epoch2ts(e0), epoch2ts(e1))).fetchall()
    return [{"ts": r[0], "e": ts2epoch(r[0]), "o": r[1], "h": r[2], "l": r[3], "c": r[4]} for r in rows]


def load_bars_api(conn, market, e0, e1):
    rows = conn.execute(
        "select ts_kst,o,h,l,c from bars where market=? and ts_kst>=? and ts_kst<=? order by ts_kst",
        (market, epoch2ts(e0), epoch2ts(e1))).fetchall()
    return [{"ts": r[0], "e": ts2epoch(r[0]), "o": r[1], "h": r[2], "l": r[3], "c": r[4]} for r in rows]


def pick_exit_bar(win, target_e, tol_min=TOL_MIN):
    best = None
    for b in win:
        if b["e"] <= target_e and (target_e - b["e"]) <= tol_min * 60:
            best = b
    return best


def sim_arm(trade, win, arm, variant):
    e, px = trade["entry_epoch"], trade["entry_price"]
    if not win:
        return None
    tp = px * (1 + arm["tp_pct"] / 100.0) if arm.get("tp_pct") else None
    sl_p = px * (1 + arm["sl_pct"] / 100.0) if arm.get("sl_pct") else None
    act = px * (1 + arm["activate_pct"] / 100.0) if arm.get("activate_pct") else None
    run_max = px
    trail_on = False
    for b in win:
        if trail_on:
            stop = run_max * (1 - arm["trail_pct"] / 100.0)
            if b["l"] <= stop:
                return dict(exit_px=min(b["o"], stop), exit_e=b["e"], why="TRAIL")
        if sl_p is not None and b["l"] <= sl_p:
            return dict(exit_px=min(b["o"], sl_p), exit_e=b["e"], why="SL")
        if tp is not None and b["h"] >= tp:
            return dict(exit_px=max(b["o"], tp), exit_e=b["e"], why="TP")
        if arm.get("check_minute") and b["e"] >= e + arm["check_minute"] * 60:
            if (b["c"] / px - 1) * 100 < arm["min_pnl_pct"]:
                return dict(exit_px=b["c"], exit_e=b["e"], why="TIMESTOP")
        if b["h"] > run_max:
            run_max = b["h"]
        if act is not None and run_max >= act:
            trail_on = True
    tb = pick_exit_bar(win, e + 120 * 60)
    if tb is None:
        if variant == "ledger":
            tb = win[-1]
        else:
            return None
    return dict(exit_px=tb["c"], exit_e=tb["e"], why="120M")


def metrics(pnls):
    n = len(pnls)
    if n == 0:
        return {"n": 0}
    s = sum(pnls)
    wins = [p for p in pnls if p > 0]
    losses = [p for p in pnls if p <= 0]
    pf = (sum(wins) / abs(sum(losses))) if losses and sum(losses) != 0 else None
    eq = peak = mdd = 0.0
    for p in pnls:
        eq += p
        peak = max(peak, eq)
        mdd = min(mdd, eq - peak)
    srt = sorted(pnls, reverse=True)

    def excl(k):
        keep = srt[k:]
        return round(sum(keep) / len(keep), 4) if keep else None

    rng = random.Random(20261127)
    boots = sorted(sum(pnls[rng.randrange(n)] for _ in range(n)) / n for _ in range(2000))
    return {"n": n, "mean_pnl_pct": round(s / n, 4), "sum_pnl_pct": round(s, 4),
            "win_rate": round(100.0 * len(wins) / n, 2), "pf": round(pf, 4) if pf is not None else None,
            "mdd_pct": round(mdd, 4), "mean_excl_top1": excl(1), "mean_excl_top3": excl(3),
            "mean_excl_top5": excl(5), "ci95": [round(boots[50], 4), round(boots[1949], 4)]}


def run(variant, source):
    spec = json.load(open("research/.p95/exit_spec_20261127.json"))
    arms = spec["arms"]
    uni, _, _ = uptrades.load_all()
    pop = [r for r in uptrades.closed_list(uni) if r.get("strategy") in ("GEN3", "UPBIT_GEN3")
           and r.get("entry_price") and r.get("entry_ts") and r["settled_at"] <= CUTOFF]
    pop = [r for r in pop if ts2epoch(r["entry_ts"]) + 7200 <= NOW_MAX]
    for r in pop:
        r["entry_epoch"] = ts2epoch(r["entry_ts"])
    if source == "api":
        conn = sqlite3.connect("file:" + API_DB + "?mode=ro", uri=True)
        loader = load_bars_api
    else:
        conn = sqlite3.connect("file:" + DB + "?mode=ro", uri=True)
        loader = load_bars_db
    conn.execute("PRAGMA query_only=1")

    by_market = collections.defaultdict(list)
    for r in pop:
        by_market[r["symbol"]].append(r)
    results = {a: [] for a in arms}
    detail, excluded, covs = [], [], []
    for m, trs in by_market.items():
        e0 = min(t["entry_epoch"] for t in trs)
        e1 = max(t["entry_epoch"] for t in trs) + 121 * 60
        bars = loader(conn, m, e0, e1)
        for t in trs:
            win = [b for b in bars if t["entry_epoch"] < b["e"] <= t["entry_epoch"] + 120 * 60]
            base = sim_arm(t, win, arms["BASE_120M"], variant)
            if base is None:
                excluded.append({"id": t["id"], "symbol": m, "entry_ts": t["entry_ts"],
                                 "ledger_pnl_pct": t["pnl_pct"], "why": "창 내 1분봉 없음/만기봉 없음"})
                continue
            rec = {"id": t["id"], "symbol": m, "strategy": t.get("strategy"), "entry_ts": t["entry_ts"],
                   "entry_date": t["entry_ts"][:10], "entry_price": t["entry_price"],
                   "ledger_pnl_pct": t["pnl_pct"], "ledger_exit_reason": t.get("exit_reason"),
                   "ledger_exit_ts": t.get("exit_ts"), "coverage": round(len(win) / 120.0, 3)}
            covs.append(rec["coverage"])
            for a, arm in arms.items():
                r = sim_arm(t, win, arm, variant)
                pnl = (r["exit_px"] / t["entry_price"] - 1) * 100 - COST
                rec[a] = {"pnl": round(pnl, 4), "why": r["why"], "exit_ts": epoch2ts(r["exit_e"])}
                results[a].append((t["entry_ts"], t["id"], pnl))
            detail.append(rec)
    out = {"spec": "research/.p95/exit_spec_20261127.json", "variant": variant, "source": source,
           "cutoff": CUTOFF,
           "population_n": len(pop), "used_n": len(detail), "excluded": excluded,
           "coverage_median": round(sorted(covs)[len(covs) // 2], 3) if covs else None,
           "coverage_mean": round(sum(covs) / len(covs), 3) if covs else None,
           "segments": {}, "detail": detail}
    for a in arms:
        lst = sorted(results[a])
        seg = {}
        for sname, cond in [("ALL", lambda d: True), ("IS", lambda d: d <= "2026-11-24"),
                            ("OOS", lambda d: d >= "2026-11-25")]:
            seg[sname] = metrics([x[2] for x in lst if cond(x[0][:10])])
        seg["exit_reasons"] = dict(collections.Counter(d[a]["why"] for d in detail))
        seg["mean_hold_min"] = round(sum(
            (ts2epoch(d[a]["exit_ts"]) - ts2epoch(d["entry_ts"])) / 60 for d in detail) / len(detail), 1)
        out["segments"][a] = seg
    diffs = sorted(abs(d["BASE_120M"]["pnl"] - d["ledger_pnl_pct"]) for d in detail)
    out["base_vs_ledger"] = {"n": len(diffs), "abs_diff_median": round(diffs[len(diffs) // 2], 4),
                             "abs_diff_p90": round(diffs[int(0.9 * len(diffs))], 4),
                             "n_within_0.05": sum(1 for x in diffs if x <= 0.05)}
    return out


if __name__ == "__main__":
    allout = {}
    for source in ("api", "db"):
        for variant in ("strict", "ledger"):
            key = f"{source}/{variant}"
            o = run(variant, source)
            allout[key] = o
            print(f"===== {key} used {o['used_n']} excluded {len(o['excluded'])} cov_med {o['coverage_median']}")
            for a in o["segments"]:
                s = o["segments"][a]
                print(f"  {a:14s} n={s['ALL']['n']:4d} mean={s['ALL']['mean_pnl_pct']:+.4f} pf={s['ALL']['pf']} "
                      f"mdd={s['ALL']['mdd_pct']:+.1f} wr={s['ALL']['win_rate']} ex1={s['ALL']['mean_excl_top1']} "
                      f"| IS {s['IS']['mean_pnl_pct']:+.4f} | OOS {s['OOS']['mean_pnl_pct']:+.4f} hold={s['mean_hold_min']}")
            print("  reasons", {a: o["segments"][a]["exit_reasons"] for a in o["segments"]})
            print("  base_vs_ledger", o["base_vs_ledger"])
    json.dump(allout, open("research/.p95/exit_study_raw.json", "w"), ensure_ascii=False, indent=1)
