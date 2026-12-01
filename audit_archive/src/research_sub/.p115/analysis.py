"""P115 — 4군 비교 + 손실 5분류 + MFE/MAE 원장 (mode=ro, 읽기 전용).

입력: research/.p115/trades.json (build_trades.py 산출)
산출: research/.p115/analysis.json
"""
import json, os, statistics, random, bisect, collections

HERE = os.path.dirname(os.path.abspath(__file__))
COSTS = [0.326, 0.506]          # 실측 왕복비용 (P110/P112)
TPS = [4.0, 5.0, 6.0]           # 사전 확정 매도 후보 (P112/P113: TP4~6 · 손절없음 · 120분)


def boot_ci(vals, B=2000, seed=7):
    if len(vals) < 5:
        return (None, None)
    rnd = random.Random(seed)
    n = len(vals)
    ms = []
    for _ in range(B):
        ms.append(sum(vals[rnd.randrange(n)] for _ in range(n)) / n)
    ms.sort()
    return (round(ms[int(B * 0.025)], 4), round(ms[int(B * 0.975)], 4))


def day_block_ci(rows, B=2000, seed=11):
    """일 단위 블록 부트스트랩 (거래가 몰린 날의 지배력 완화)."""
    by_day = collections.defaultdict(list)
    for r in rows:
        by_day[r["day"]].append(r["v"])
    days = list(by_day)
    if len(days) < 3:
        return (None, None)
    rnd = random.Random(seed)
    means = []
    for _ in range(B):
        pick = [days[rnd.randrange(len(days))] for _ in days]
        vals = [v for d in pick for v in by_day[d]]
        if vals:
            means.append(sum(vals) / len(vals))
    means.sort()
    return (round(means[int(B * 0.025)], 4), round(means[int(B * 0.975)], 4))


def stat_block(name, rows):
    v = [r["v"] for r in rows]
    if not v:
        return {"name": name, "n": 0}
    wins = [x for x in v if x > 0]
    losses = [x for x in v if x <= 0]
    gp = sum(wins)
    gl = -sum(losses)
    return {
        "name": name, "n": len(v),
        "mean": round(statistics.mean(v), 4),
        "median": round(statistics.median(v), 4),
        "sd": round(statistics.pstdev(v), 4) if len(v) > 1 else None,
        "win_rate": round(len(wins) / len(v) * 100, 2),
        "avg_win": round(statistics.mean(wins), 4) if wins else None,
        "avg_loss": round(statistics.mean(losses), 4) if losses else None,
        "payoff": round(abs(statistics.mean(wins) / statistics.mean(losses)), 3) if wins and losses else None,
        "pf": round(gp / gl, 3) if gl > 0 else None,
        "sum": round(sum(v), 3),
        "ci95": boot_ci(v),
        "day_block_ci95": day_block_ci(rows),
        "ex_top3_mean": round(statistics.mean(sorted(v)[:-3]), 4) if len(v) > 5 else None,
        "top3_share_pct": round(sum(sorted(v)[-3:]) / gp * 100, 1) if gp > 0 else None,
    }


def main():
    d = json.load(open(os.path.join(HERE, "trades.json")))
    trades = d["trades"]
    for t in trades:
        t["day"] = t["entry_ts"][:10]

    out = {"generated_at": d["generated_at"], "n_trades": len(trades)}
    out["ledger_totals"] = {
        "n_closed": len(trades),
        "wins": sum(1 for t in trades if t["pnl_pct"] > 0),
        "sum_pnl_pct": round(sum(t["pnl_pct"] for t in trades), 3),
        "mean_pnl_pct": round(statistics.mean(t["pnl_pct"] for t in trades), 4),
        "by_strategy": {},
        "by_exit_reason": dict(collections.Counter(t["exit_reason"] for t in trades)),
        "by_day": {},
    }
    for s in sorted(set(t["strategy"] for t in trades)):
        rows = [t for t in trades if t["strategy"] == s]
        out["ledger_totals"]["by_strategy"][s] = stat_block(s, [{"v": t["pnl_pct"], "day": t["day"]} for t in rows])
    for day in sorted(set(t["day"] for t in trades)):
        rows = [t for t in trades if t["day"] == day]
        out["ledger_totals"]["by_day"][day] = {"n": len(rows), "sum": round(sum(t["pnl_pct"] for t in rows), 3),
                                               "mean": round(statistics.mean(t["pnl_pct"] for t in rows), 3)}

    # ---------- MFE/MAE 원장 ----------
    path = [t for t in trades if t["path_ok"]]
    out["path"] = {
        "n_path": len(path), "n_no_path": len(trades) - len(path),
        "no_path_by_day": dict(collections.Counter(t["day"] for t in trades if not t["path_ok"])),
        "cov_median": round(statistics.median([t["cov"] for t in path]), 3),
        "cov_ge_075": sum(1 for t in path if t["cov"] >= 0.75),
        "cov_ge_090": sum(1 for t in path if t["cov"] >= 0.9),
        "mean_pnl_path": round(statistics.mean(t["pnl_pct"] for t in path), 3),
        "mean_pnl_nopath": round(statistics.mean(t["pnl_pct"] for t in trades if not t["path_ok"]), 3),
    }
    out["mfe_mae"] = {}
    for s in sorted(set(t["strategy"] for t in path)):
        rows = [t for t in path if t["strategy"] == s]
        out["mfe_mae"][s] = {
            "n": len(rows),
            "mfe_mean": round(statistics.mean(t["mfe_pct"] for t in rows), 3),
            "mfe_median": round(statistics.median([t["mfe_pct"] for t in rows]), 3),
            "mae_mean": round(statistics.mean(t["mae_pct"] for t in rows), 3),
            "mae_median": round(statistics.median([t["mae_pct"] for t in rows]), 3),
            "mfe_net_mean": round(statistics.mean(t["mfe_net_pct"] for t in rows), 3),
            "t_mfe_median_min": round(statistics.median([t["t_mfe_min"] for t in rows]), 1),
            "mfe_ge_cost_pct": round(sum(1 for t in rows if t["mfe_net_pct"] > 0) / len(rows) * 100, 1),
            "mfe_ge_4pct": round(sum(1 for t in rows if t["mfe_pct"] >= 4) / len(rows) * 100, 1),
            "mfe_ge_5pct": round(sum(1 for t in rows if t["mfe_pct"] >= 5) / len(rows) * 100, 1),
            "mfe_ge_6pct": round(sum(1 for t in rows if t["mfe_pct"] >= 6) / len(rows) * 100, 1),
            "giveback_mean": round(statistics.mean(t["mfe_net_pct"] - t["pnl_pct"] for t in rows), 3),
        }
    # 손익비(실현)
    for s in sorted(set(t["strategy"] for t in trades)):
        rows = [t["pnl_pct"] for t in trades if t["strategy"] == s]
        w = [x for x in rows if x > 0]
        l = [x for x in rows if x <= 0]
        out["mfe_mae"].setdefault(s, {})["realized_payoff"] = round(abs(statistics.mean(w) / statistics.mean(l)), 3) if w and l else None
        out["mfe_mae"][s]["realized_pf"] = round(sum(w) / -sum(l), 3) if l else None

    # ---------- 손실 5분류 ----------
    loss = [t for t in trades if t["pnl_pct"] < 0]
    cat = collections.Counter()
    detail = []
    for t in loss:
        if not t["path_ok"]:
            c = "기타(경로없음)"
        elif t["mfe_net_pct"] > 0:
            c = "청산실패"
        elif t["mfe_pct"] > 0:
            c = "거래비용"
        elif t.get("btc_ret_hold_decision") is not None and t["btc_ret_hold_decision"] <= -0.3:
            c = "시장국면"
        else:
            c = "진입실패"
        cat[c] += 1
        detail.append({"id": t["id"], "cat": c, "pnl": t["pnl_pct"],
                       "mfe_net": t["mfe_net_pct"], "mfe": t["mfe_pct"], "mae": t["mae_pct"],
                       "t_mfe": t["t_mfe_min"], "btc_hold": t.get("btc_ret_hold_decision")})
    tot_loss = sum(-t["pnl_pct"] for t in loss)
    catsum = collections.Counter()
    for x in detail:
        catsum[x["cat"]] += -x["pnl"]
    out["loss_decomp"] = {
        "n_loss": len(loss), "sum_loss_pct": round(-tot_loss, 3),
        "by_category": {k: {"n": v, "share_n_pct": round(v / len(loss) * 100, 1),
                            "sum_pnl_pct": round(-catsum[k], 3),
                            "share_loss_pct": round(catsum[k] / tot_loss * 100, 1)}
                        for k, v in cat.most_common()},
        "note": "우선순위: 경로없음→청산실패(MFE_net>0)→거래비용(0<MFE_raw)→시장국면(BTC 낙폭≤-0.3%)→진입실패",
    }
    # 청산실패 반납 규모
    cf = [x for x in detail if x["cat"] == "청산실패"]
    out["loss_decomp"]["exit_fail_giveback"] = {
        "n": len(cf),
        "mean_mfe_net": round(statistics.mean(x["mfe_net"] for x in cf), 3) if cf else None,
        "mean_realized": round(statistics.mean(x["pnl"] for x in cf), 3) if cf else None,
        "mean_giveback": round(statistics.mean(x["mfe_net"] - x["pnl"] for x in cf), 3) if cf else None,
        "t_mfe_median": round(statistics.median([x["t_mfe"] for x in cf if x["t_mfe"] is not None]), 1) if cf else None,
    }
    # 진입실패의 진입시점 드리프트
    ent = [t for t in loss if t["path_ok"] and t["mfe_net_pct"] <= 0]
    drift = [t["entry_drift_pct"] for t in ent if "entry_drift_pct" in t]
    out["loss_decomp"]["entry_fail_entry_drift"] = {
        "n": len(drift), "mean_drift_pct": round(statistics.mean(drift), 3) if drift else None,
        "median": round(statistics.median(drift), 3) if drift else None,
        "share_positive": round(sum(1 for x in drift if x > 0) / len(drift) * 100, 1) if drift else None,
    }
    out["loss_detail"] = detail

    # ---------- 4군 비교 ----------
    # 표본: 1분봉 경로가 있는 거래 (동일 표본). 청산 모사는 4/5/6% 터치시 그 가격,
    # 아니면 원장의 120분 청산가(시간청산). 손절 없음.
    arms = {}
    sample = [t for t in path if t["mfe_pct"] is not None]
    for C in COSTS:
        base_rows, entry_rows = [], []
        tp_rows = {tp: [] for tp in TPS}
        both_rows = {tp: [] for tp in TPS}
        micro = {tp: {"tp_hits": 0, "time_exit": 0} for tp in TPS}
        for t in sample:
            gross_base = t["pnl_pct"] + (t["cost"] or 0)
            v_base = gross_base - C
            gate_open = (t.get("btc_ret60_at_decision") is not None and t["btc_ret60_at_decision"] < 0)
            row = {"day": t["day"]}
            base_rows.append({"v": v_base, "day": t["day"]})
            if gate_open:
                entry_rows.append({"v": v_base, "day": t["day"]})
            for tp in TPS:
                if t["mfe_pct"] >= tp:
                    v = tp - C
                    micro[tp]["tp_hits"] += 1
                else:
                    v = v_base
                    micro[tp]["time_exit"] += 1
                tp_rows[tp].append({"v": v, "day": t["day"]})
                if gate_open:
                    both_rows[tp].append({"v": v, "day": t["day"]})
        arms_lvl = {
            "①기존(매수+매도)": stat_block("①기존(매수+매도)", base_rows),
            "②매수개선만(R2게이트)": stat_block("②매수개선만(R2게이트)", entry_rows),
            "④양쪽개선": {f"TP{tp:g}": stat_block(f"④양쪽 TP{tp:g}", both_rows[tp]) for tp in TPS},
        }
        for tp in TPS:
            arms_lvl[f"③매도개선만(TP{tp:g})"] = stat_block(f"③매도개선만(TP{tp:g})", tp_rows[tp])
        arms_lvl["_sample_n"] = len(sample)
        arms_lvl["_tp_hits"] = micro
        arms[f"cost_{C}"] = arms_lvl
    out["four_arms"] = arms

    # 게이트 설명력: BTC 60분 상태별 원장 손익
    gate = {}
    for cond, f in [("BTC60<0", lambda x: x is not None and x < 0),
                    ("BTC60>=0", lambda x: x is not None and x >= 0),
                    ("BTC60 None", lambda x: x is None)]:
        rows = [t["pnl_pct"] for t in trades if f(t.get("btc_ret60_at_decision"))]
        gate[cond] = {"n": len(rows), "mean": round(statistics.mean(rows), 3) if rows else None,
                      "sum": round(sum(rows), 2) if rows else None}
    out["r2_gate_ledger"] = gate

    # ---------- OOS/구간 분할 ----------
    split = {}
    for name, f in [("dev(11-18~11-25)", lambda t: t["day"] <= "2026-11-25"),
                    ("oos(11-26~11-29)", lambda t: t["day"] > "2026-11-25")]:
        sub = [t for t in sample if f(t)]
        d_ = {}
        for C in COSTS:
            b = [{"v": t["pnl_pct"] + (t["cost"] or 0) - C, "day": t["day"]} for t in sub]
            d_[f"cost_{C}"] = {"base": stat_block("base", b)}
            for tp in TPS:
                vv = [{"v": (tp - C) if t["mfe_pct"] >= tp else (t["pnl_pct"] + (t["cost"] or 0) - C),
                       "day": t["day"]} for t in sub]
                d_[f"cost_{C}"][f"TP{tp:g}"] = stat_block(f"TP{tp:g}", vv)
            # 게이트
            g = [x for x, t in zip(b, sub) if (t.get("btc_ret60_at_decision") or 0) < 0 and t.get("btc_ret60_at_decision") is not None]
            d_[f"cost_{C}"]["R2gate"] = stat_block("R2gate", g)
        split[name] = {"n": len(sub), "arms": d_}
    out["split"] = split

    # ---------- 상위 거래 의존도 ----------
    v = [t["pnl_pct"] for t in trades]
    out["dependence"] = {
        "top5_symbol_share_of_gross_profit_pct": None,
        "by_symbol": None,
    }
    pos = [x for x in v if x > 0]
    out["dependence"]["top10_win_share_pct"] = round(sum(sorted(pos)[-10:]) / sum(pos) * 100, 1) if pos else None
    sym = collections.defaultdict(float)
    for t in trades:
        sym[t["symbol"]] += t["pnl_pct"]
    top = sorted(sym.items(), key=lambda x: -x[1])[:5]
    out["dependence"]["best_symbols"] = [(s, round(x, 2)) for s, x in top]
    out["dependence"]["worst_symbols"] = [(s, round(x, 2)) for s, x in sorted(sym.items(), key=lambda x: x[1])[:5]]
    big = sorted(trades, key=lambda t: -t["pnl_pct"])[:5]
    out["dependence"]["top5_trades"] = [(t["id"], t["symbol"], t["entry_ts"][:16], t["pnl_pct"]) for t in big]

    json.dump(out, open(os.path.join(HERE, "analysis.json"), "w"), ensure_ascii=False, indent=1)

    # 콘솔 요약
    print("== 원장", out["ledger_totals"]["n_closed"], "wins", out["ledger_totals"]["wins"],
          "sum", out["ledger_totals"]["sum_pnl_pct"], "mean", out["ledger_totals"]["mean_pnl_pct"])
    for s, b in out["ledger_totals"]["by_strategy"].items():
        print("  ", s, b["n"], "mean", b["mean"], "win", b["win_rate"], "payoff", b["payoff"], "pf", b["pf"], "ci", b["ci95"])
    print("== MFE/MAE")
    for s, b in out["mfe_mae"].items():
        print("  ", s, b)
    print("== 손실 분해", json.dumps(out["loss_decomp"], ensure_ascii=False)[:1200])
    for C in COSTS:
        a = arms[f"cost_{C}"]
        print(f"== 4군 cost {C} n={a['_sample_n']}")
        for k in ["①기존(매수+매도)", "②매수개선만(R2게이트)", "③매도개선만(TP4)", "③매도개선만(TP5)", "③매도개선만(TP6)"]:
            b = a[k]
            print("   ", k, "n", b["n"], "mean", b["mean"], "ci", b["ci95"], "dayCI", b["day_block_ci95"], "pf", b["pf"], "win", b["win_rate"])
        for tp in TPS:
            b = a["④양쪽개선"][f"TP{tp:g}"]
            print("    ④ TP", tp, "n", b["n"], "mean", b["mean"], "ci", b["ci95"], "dayCI", b["day_block_ci95"])
    print("== R2 gate ledger", out["r2_gate_ledger"])
    print("== split")
    for k, vv in split.items():
        print("  ", k, vv["n"], {kk: (vvv["mean"], vvv["ci95"]) for kk, vvv in vv["arms"]["cost_0.326"].items()})
    print("== dependence", json.dumps(out["dependence"], ensure_ascii=False))


if __name__ == "__main__":
    main()
