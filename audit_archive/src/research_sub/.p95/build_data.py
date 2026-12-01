"""95차 — 보고서용 집계 생성 (읽기 전용) → research/evaluation_summaries/gpt_95th_p91_and_exit_study_20261127.json

이어받은 산출물(exit_study_raw.json, p91_recompute_raw.json)만 읽어 집계한다.
운영 코드·DB 쓰기 0, 외부 발송 0.
"""
import json, sys, os, collections, datetime, statistics
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import uptrades

KST = datetime.timezone(datetime.timedelta(hours=9))
raw = json.load(open("research/.p95/exit_study_raw.json"))
p91 = json.load(open("research/.p95/p91_recompute_raw.json"))
st = json.load(open("research/.p95/p91_state_snapshot_1426.json"))   # 14:26:13 동결 스냅숏(이후 틱과 무관하게 보고서 수치 고정)
spec = json.load(open("research/.p95/exit_spec_20261127.json"))

ARMS = ("BASE_120M", "A_TP3_SL2", "B_TP2_SL15", "C_TRAIL", "D_TIMESTOP45")


def mean(v):
    return round(sum(v) / len(v), 4) if v else None


def arm_metrics(v):
    """outcome list(float) -> 보고용 지표 (기존 metrics() 와 같은 정의, 요약본)."""
    if not v:
        return {"n": 0}
    n = len(v)
    wins = [x for x in v if x > 0]
    losses = [x for x in v if x <= 0]
    pf = (sum(wins) / abs(sum(losses))) if losses and sum(losses) != 0 else None
    eq = peak = mdd = 0.0
    for p in v:
        eq += p
        peak = max(peak, eq)
        mdd = min(mdd, eq - peak)
    return {"n": n, "mean_pnl_pct": round(sum(v) / n, 4), "sum_pnl_pct": round(sum(v), 4),
            "win_rate": round(100.0 * len(wins) / n, 2),
            "pf": round(pf, 4) if pf is not None else None,
            "mdd_pct": round(mdd, 4), "max_win_pct": max(v), "max_loss_pct": min(v)}


# ---------- P91 ----------
closed = [r for r in p91 if r["arms"]["after_decision"]["state"] == "CLOSED"]
unres = [r for r in p91 if r["arms"]["after_decision"]["state"] != "CLOSED"]


def p91_arm_stats(subset):
    out = {}
    for key in ("rule_bar", "after_receipt", "after_decision"):
        v = [r["arms"][key]["net_pct"] for r in subset if r["arms"][key]["net_pct"] is not None]
        out[key] = arm_metrics(v)
    out["ledger"] = arm_metrics([r["ledger_net_pct"] for r in subset if r["ledger_net_pct"] is not None])
    return out


arm_stats = {"n15": p91_arm_stats([r for r in p91 if r["n"] <= 15]),
             "all": p91_arm_stats(p91)}

t3 = [r["arms"]["after_decision"]["t_plus3"] for r in closed if r["arms"]["after_decision"]["t_plus3"] is not None]
t5 = [r["arms"]["after_decision"]["t_plus5"] for r in closed if r["arms"]["after_decision"]["t_plus5"] is not None]
t1 = [r["arms"]["after_decision"]["t_plus1"] for r in closed if r["arms"]["after_decision"]["t_plus1"] is not None]
mfe = [r["arms"]["after_decision"]["mfe_pct"] for r in closed]


def _sec(a, b):
    return (datetime.datetime.fromisoformat(a) - datetime.datetime.fromisoformat(b)).total_seconds()


recv_lag = [r["bar_close"] and _sec(r["first_received_at"], datetime.datetime.fromtimestamp(
    r["bar_close"], KST).strftime("%Y-%m-%dT%H:%M")) for r in p91 if r["first_received_at"]]
dec_lag = [_sec(r["decision_at"], r["first_received_at"]) for r in p91 if r["first_received_at"]]
entry_lag = [_sec(r["arms"]["after_decision"]["entry_ts"], r["decision_at"]) for r in closed]
lead = {
    "n_closed": len(closed),
    "t_plus1_reached": len(t1), "t_plus1_median_min": statistics.median(t1) if t1 else None,
    "t_plus3_reached": len(t3), "t_plus3_median_min": statistics.median(t3) if t3 else None,
    "t_plus5_reached": len(t5), "t_plus5_median_min": statistics.median(t5) if t5 else None,
    "mfe_median_pct": statistics.median(mfe), "mfe_mean_pct": mean(mfe),
    "t_to_mfe_median_min": statistics.median([r["arms"]["after_decision"]["t_to_mfe_min"] for r in closed]),
    "latency": {
        "signal_bar_close_to_receipt_sec_median": statistics.median(recv_lag),
        "signal_bar_close_to_receipt_sec_min": min(recv_lag),
        "signal_bar_close_to_receipt_sec_max": max(recv_lag),
        "receipt_to_decision_sec_median": statistics.median(dec_lag),
        "receipt_to_decision_sec_range": [min(dec_lag), max(dec_lag)],
        "decision_to_feasible_entry_sec_median": statistics.median(entry_lag),
        "decision_to_feasible_entry_sec_range": [min(entry_lag), max(entry_lag)],
        "signal_bar_close_to_feasible_entry_sec_median": statistics.median(recv_lag) +
                                                         statistics.median(dec_lag) + statistics.median(entry_lag),
    },
    "action_window_sec_median": statistics.median([r["action_window_sec"] for r in p91
                                                   if r["action_window_sec"] is not None]),
    "action_window_all_negative": all(r["action_window_sec"] < 0 for r in p91
                                      if r["action_window_sec"] is not None),
    "action_window_sec_range": [min(r["action_window_sec"] for r in p91 if r["action_window_sec"] is not None),
                                max(r["action_window_sec"] for r in p91 if r["action_window_sec"] is not None)],
    "gap_ledger_vs_feasible_mean_pct": round(
        mean([r["ledger_net_pct"] for r in closed]) - mean([r["arms"]["after_decision"]["net_pct"] for r in closed]), 4),
}

# ---------- UP 7 ----------
uni, _, _ = uptrades.load_all()
cl = uptrades.closed_list(uni)
CUT_PREV = "2026-11-27T11:30:17"          # 94차 감사 보고의 원장 컷
seven = cl[1513:1520]                     # settled_at 정렬 기준 1514~1520번째 = 컷 이후 7건
details = {d["id"]: d for d in raw["api/ledger"]["detail"]}
seven_out = []
for i, r in enumerate(seven, 1514):
    d = details.get(r["id"])
    row = {"rank": i, "id": r["id"], "strategy": r.get("strategy"), "symbol": r["symbol"],
           "entry_ts": r["entry_ts"], "exit_ts": r["exit_ts"], "settled_at": r["settled_at"],
           "entry_price": r["entry_price"], "exit_price": r["exit_price"],
           "exit_reason": r.get("exit_reason"), "pnl_pct": r["pnl_pct"],
           "hold_min": round((r.get("hold_sec") or 0) / 60, 1),
           "in_exit_study": d is not None}
    if d:
        for a in ARMS:
            row[a] = {"pnl": d[a]["pnl"], "why": d[a]["why"], "exit_ts": d[a]["exit_ts"]}
        row["coverage"] = d["coverage"]
    seven_out.append(row)

up_added = {"cut_prev": CUT_PREV, "rank_range": [1514, 1520],
            "union_total_now": len(cl), "in_exit_study_n": sum(1 for r in seven_out if r["in_exit_study"]),
            "sum_pnl_pct": round(sum(r["pnl_pct"] for r in seven), 4),
            "win_n": sum(1 for r in seven if r["pnl_pct"] > 0),
            "trades": seven_out,
            "note": "PIEVERSE 는 ZVOL(60분 만기) 전략이라 GEN3 청산 비교 표본에는 들어가지 않는다."}

# ---------- 일별 (base vs A, api/ledger) ----------
det = raw["api/ledger"]["detail"]
per_day = {}
for d in det:
    k = d["entry_date"]
    per_day.setdefault(k, {"n": 0}).setdefault("arms", {a: [] for a in ARMS})
    per_day[k]["n"] += 1
    for a in per_day[k]["arms"]:
        per_day[k]["arms"][a].append(d[a]["pnl"])
per_day_out = {k: {"n": v["n"], **{a: mean(p) for a, p in v["arms"].items()}} for k, v in sorted(per_day.items())}

# ---------- 팔별 델타 분해 / 꼬리 의존 / A 팔 그룹 (api/ledger) ----------
decomp, groups = {}, {}
for a in ("A_TP3_SL2", "B_TP2_SL15", "C_TRAIL", "D_TIMESTOP45"):
    g = collections.defaultdict(lambda: [0, 0.0])
    for d in det:
        dl = d[a]["pnl"] - d["BASE_120M"]["pnl"]
        g[d[a]["why"]][0] += 1
        g[d[a]["why"]][1] += dl
    decomp[a] = {"total_delta_sum_pct": round(sum(v[1] for v in g.values()), 2),
                 "by_arm_exit_reason": {k: {"n": v[0], "delta_sum_pct": round(v[1], 2)} for k, v in g.items()}}
for why in ("SL", "TP", "TRAIL", "TIMESTOP"):
    grp = [d for d in det if d["A_TP3_SL2"]["why"] == why]
    if not grp:
        continue
    b = [d["BASE_120M"]["pnl"] for d in grp]
    aa = [d["A_TP3_SL2"]["pnl"] for d in grp]
    groups[why] = {"n": len(grp), "base_mean_pct": round(statistics.mean(b), 3),
                   "arm_A_mean_pct": round(statistics.mean(aa), 3),
                   "delta_mean_pct": round(statistics.mean(aa) - statistics.mean(b), 3),
                   "base_positive_n": sum(1 for v in b if v > 0),
                   "base_ge2_n": sum(1 for v in b if v >= 2.0),
                   "base_ge3_n": sum(1 for v in b if v >= 3.0),
                   "base_p10_p50_p90": [round(sorted(b)[int(0.1 * (len(b) - 1))], 2),
                                        round(statistics.median(b), 2),
                                        round(sorted(b)[int(0.9 * (len(b) - 1))], 2)]}
b_all = [d["BASE_120M"]["pnl"] for d in det]
pos = [v for v in b_all if v > 0]
nonpos = [v for v in b_all if v <= 0]
tail = {"n": len(b_all), "positive_n": len(pos), "positive_sum_pct": round(sum(pos), 2),
        "positive_mean_pct": round(statistics.mean(pos), 3),
        "nonpos_n": len(nonpos), "nonpos_sum_pct": round(sum(nonpos), 2),
        "net_sum_pct": round(sum(b_all), 2),
        "ge3_n": sum(1 for v in b_all if v >= 3.0), "ge3_sum_pct": round(sum(v for v in b_all if v >= 3.0), 2),
        "ge5_n": sum(1 for v in b_all if v >= 5.0), "ge10_n": sum(1 for v in b_all if v >= 10.0),
        "flat_cost_only_n": sum(1 for v in b_all if abs(v + 0.1999) < 0.001),
        "top5": sorted(b_all, reverse=True)[:5], "bottom5": sorted(b_all)[:5],
        "top5_sum_pct": round(sum(sorted(b_all, reverse=True)[:5]), 2),
        "excl_top3_mean_pct": mean(sorted(b_all, reverse=True)[3:]),
        "excl_top5_mean_pct": mean(sorted(b_all, reverse=True)[5:])}

# 장부 '120분 만기' 청산 시각 분포 (표본 전체, GEN3)
gen = [r for r in cl if r.get("strategy") in ("GEN3", "UPBIT_GEN3")]


def _hold_min(r):
    if r.get("hold_sec") is not None:
        return r["hold_sec"] / 60.0
    return _sec(r["exit_ts"], r["entry_ts"]) / 60.0


holds = sorted(_hold_min(r) for r in gen if "120" in (r.get("exit_reason") or ""))
ledger_timing = {"n": len(holds), "hold_median_min": round(statistics.median(holds), 1),
                 "hold_p10_min": round(holds[int(0.1 * (len(holds) - 1))], 1),
                 "hold_p90_min": round(holds[int(0.9 * (len(holds) - 1))], 1),
                 "exact_120min_n": sum(1 for x in holds if x == 120.0),
                 "lt_115min_n": sum(1 for x in holds if x < 115), "lt_110min_n": sum(1 for x in holds if x < 110),
                 "lt_100min_n": sum(1 for x in holds if x < 100), "lt_60min_n": sum(1 for x in holds if x < 60),
                 "lt_115min_pct": round(100.0 * sum(1 for x in holds if x < 115) / len(holds), 1),
                 "lt_110min_pct": round(100.0 * sum(1 for x in holds if x < 110) / len(holds), 1),
                 "note": "장부의 '120분 만기' 청산이 실제로는 +120분이 아닌 시점(정산 시점 가용 마지막 봉)에서 체결된 비율. 기준선 손익 자체의 노이즈 원인."}

# 봉 소스 민감도: strict 표본 교집합에서 api vs db 기준선
a_strict = {d["id"]: d for d in raw["api/strict"]["detail"]}
d_strict = {d["id"]: d for d in raw["db/strict"]["detail"]}
inter = set(a_strict) & set(d_strict)
diff_l = sorted(a for a in (a_strict[i]["BASE_120M"]["pnl"] - d_strict[i]["BASE_120M"]["pnl"] for i in inter))
source_check = {
    "api_strict_n": len(a_strict), "db_strict_n": len(d_strict), "intersection_n": len(inter),
    "api_only_n": len(set(a_strict) - set(d_strict)), "db_only_n": len(set(d_strict) - set(a_strict)),
    "base_mean_intersection_api": mean([a_strict[i]["BASE_120M"]["pnl"] for i in inter]),
    "base_mean_intersection_db": mean([d_strict[i]["BASE_120M"]["pnl"] for i in inter]),
    "base_mean_api_only": mean([a_strict[i]["BASE_120M"]["pnl"] for i in ( set(a_strict) - set(d_strict) )]),
    "base_mean_db_only": mean([d_strict[i]["BASE_120M"]["pnl"] for i in (set(d_strict) - set(a_strict))]),
    "diff_median": round(diff_l[len(diff_l) // 2], 4),
    "diff_p10_p90": [round(diff_l[int(0.1 * (len(diff_l) - 1))], 4),
                     round(diff_l[int(0.9 * (len(diff_l) - 1))], 4)],
    "abs_gt_1pt_n": sum(1 for a_, b_ in ((a_strict[i]["BASE_120M"]["pnl"], d_strict[i]["BASE_120M"]["pnl"])
                                        for i in inter) if abs(a_ - b_) > 1.0),
    "conclusion": "봉 소스 차이보다 표본(제외 거래) 구성 차이가 기준선 평균 차이를 만든다.",
}

out = {
    "meta": {
        "report": "gpt_95th_p91_and_exit_study_20261127",
        "generated_at": datetime.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
        "directive": "research/directives/gpt_95th_kr_p91_exit_research_20261127.md (2항·3항)",
        "boundaries": ["실거래·자동주문 0", "live_enabled=false 유지", "운영 코드·운영 DB 쓰기 0",
                       "외부 발송 0", "1분봉 DB mode=ro", "청산 대안 사전 고정(spec 파일)"],
        "spec_path": "research/.p95/exit_spec_20261127.json",
        "spec_frozen_at": spec["frozen_at"],
        "data_as_of": {"p91_state_last_tick": st["last_tick_at"], "exit_study_cutoff": raw["api/ledger"]["cutoff"],
                       "bars": "2026-11-27T14:20 KST 까지 수집"},
        "bar_sources": {"api": "research/.p95/api_bars.db (업비트 공개 API 1분봉, 거래별 창 완전 수집)",
                        "db": "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.replica.db (운영 수집본)"},
        "state_snapshot": {"at": st["last_tick_at"], "signals_total": st["stats"]["signals_total"],
                           "closed": st["stats"]["closed"], "open": st["stats"]["open"],
                           "mean_net_pct": st["stats"]["mean_net_pct"], "sum_net_pct": st["stats"]["sum_net_pct"],
                           "win_rate": st["stats"]["win_rate"]},
    },
    "p91": {
        "signals_total": len(p91), "closed": len(closed), "unresolved": len(unres),
        "unresolved_note": "4건 모두 진입가는 확인됨(체결 가능). 60분 만기 청산 시점이 아직 오지 않아 손익 미확정 → 미확인. 미체결 0건.",
        "arm_stats": arm_stats,
        "legacy_two": {"rule_ledger_94th_n14": -2.3261, "control_94th_n14": -2.0090,
                       "note": "94차 보고(청산 14건) 값 — 과거 가격 가정 비교용으로 보존. 15번째(EGLD 12:02)가 청산되며 규칙 팔 -2.3944(15건)로 갱신."},
        "lead_time": lead,
        "ledger_stats": st["stats"],
        "signals": p91,
    },
    "up_added7": up_added,
    "exit_study": {
        "population": {k: {"variant": v["variant"], "source": v["source"], "used_n": v["used_n"],
                           "excluded_n": len(v["excluded"]), "coverage_median": v["coverage_median"],
                           "base_vs_ledger": v["base_vs_ledger"]}
                       for k, v in raw.items()},
        "primary": "api/ledger",
        "results": {k: v["segments"] for k, v in raw.items()},
        "per_day_api_ledger": per_day_out,
        "decomposition_api_ledger": decomp,
        "arm_A_groups_api_ledger": groups,
        "baseline_tail_api_ledger": tail,
        "ledger_exit_timing": ledger_timing,
        "bar_source_check": source_check,
    },
}
os.makedirs("research/evaluation_summaries", exist_ok=True)
json.dump(out, open("research/evaluation_summaries/gpt_95th_p91_and_exit_study_20261127.json", "w"),
          ensure_ascii=False, indent=1)
print(json.dumps(out["p91"]["arm_stats"], ensure_ascii=False, indent=1))
print(json.dumps(out["p91"]["lead_time"], ensure_ascii=False, indent=1, default=str))
print(json.dumps(up_added, ensure_ascii=False, indent=1)[:3000])
print(json.dumps(decomp, ensure_ascii=False, indent=1))
print(json.dumps(groups, ensure_ascii=False, indent=1))
print(json.dumps(tail, ensure_ascii=False, indent=1))
print(json.dumps(ledger_timing, ensure_ascii=False, indent=1))
print(json.dumps(source_check, ensure_ascii=False, indent=1))
print(json.dumps(per_day_out, ensure_ascii=False, indent=1))
