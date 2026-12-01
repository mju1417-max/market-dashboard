"""P115 — 최종 집계 JSON 생성 (읽기 전용)."""
import json, os, statistics, random, collections, sqlite3, datetime

HERE = os.path.dirname(os.path.abspath(__file__))
WS = os.path.dirname(os.path.dirname(HERE))
A = json.load(open(os.path.join(HERE, "analysis.json")))
X = json.load(open(os.path.join(HERE, "exits.json")))
M = json.load(open(os.path.join(HERE, "micro.json")))
TR = json.load(open(os.path.join(HERE, "trades.json")))["trades"]
for _t in TR:
    _t["day"] = _t["entry_ts"][:10]


def boot(v, B=4000, seed=3):
    r = random.Random(seed)
    n = len(v)
    ms = sorted(sum(v[r.randrange(n)] for _ in range(n)) / n for _ in range(B))
    return [round(ms[int(B * .025)], 4), round(ms[int(B * .975)], 4)]


def dayblock(rows, B=3000, seed=5):
    by = collections.defaultdict(list)
    for r in rows:
        by[r["day"]].append(r["v"])
    days = list(by)
    r = random.Random(seed)
    ms = []
    for _ in range(B):
        pick = [days[r.randrange(len(days))] for _ in days]
        vals = [x for d in pick for x in by[d]]
        ms.append(sum(vals) / len(vals))
    ms.sort()
    return [round(ms[int(B * .025)], 4), round(ms[int(B * .975)], 4)]


def blk(name, vals, days):
    w = [x for x in vals if x > 0]
    l = [x for x in vals if x <= 0]
    return {"name": name, "n": len(vals), "mean": round(statistics.mean(vals), 4),
            "median": round(statistics.median(vals), 4),
            "win_rate": round(len(w) / len(vals) * 100, 2),
            "avg_win": round(statistics.mean(w), 4) if w else None,
            "avg_loss": round(statistics.mean(l), 4) if l else None,
            "payoff": round(abs(statistics.mean(w) / statistics.mean(l)), 3) if w and l else None,
            "pf": round(sum(w) / -sum(l), 3) if l else None,
            "sum": round(sum(vals), 2), "sd": round(statistics.pstdev(vals), 3),
            "ci95": boot(vals), "day_block_ci95": dayblock([{"v": a, "day": d} for a, d in zip(vals, days)])}


out = {}
out["meta"] = {"report": "p115_gpt_1538_audit_mfe_mae_20261129",
               "generated_at": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S KST"),
               "mode": "mode=ro (운영 DB 쓰기 없음)", "engine": "research/.p115/*.py",
               "inputs": ["scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json",
                          "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_closed_archive.jsonl",
                          "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_zvol.json",
                          "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
                          "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_micro.db",
                          "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db (prod_shadow/prod_signals/prod_runs)",
                          "GitHub 7dd82cc9 = 2026-11-29 14:38 KST 공개 스냅숏"]}

# ---------- 1. 스냅숏 대조 ----------
snap = {}
for sha, label in [("9dbef93b", "14:23:56 (감사 수치의 실제 출처)"), ("3c0894b3", "14:29:16"),
                   ("7d959727", "14:33:50"), ("7dd82cc9", "14:38:38 (감사 표기 시각)"),
                   ("195cf4b7", "14:58:29"), ("b3744ca8", "15:48:55")]:
    pass
out["snapshot_reconcile"] = {
    "audit_claimed": {"closed": 2100, "wins": 899, "sum_pnl_pct": -294.567,
                      "note": "15:38 감사문 '최신 공개 자료 14:38'"},
    "matched_snapshot": {"commit": "9dbef93b", "generated_at": "2026-11-29T14:23:56+09:00",
                         "UP_closed": 2100, "UP_wins": 899, "UP_sum_pnl_pct": -294.567,
                         "note": "GEN3 1991/860/-251.923 + ZVOL 109/39/-42.644. 감사 수치와 완전 일치"},
    "published_1438": {"commit": "7dd82cc9", "generated_at": "2026-11-29T14:38:38+09:00",
                       "UP_closed": 2102, "UP_wins": 901, "UP_sum_pnl_pct": -289.479},
    "ledger_now_1548": {"source": "forward_trades_*.json (실시간 원장)", "UP_closed": 2115, "UP_wins": 907,
                        "UP_sum_pnl_pct": -288.517},
    "delta_1423_to_1548": {"closed": 15, "wins": 8, "sum_pnl_pct": 6.05, "mean_pnl_pct": 0.403},
    "audit_interval_check": {"n": 20, "wins": 9, "sum_pnl_pct": -12.097, "mean": -0.605,
                             "exit_ts_range": ["2026-11-29T13:00", "2026-11-29T14:14"],
                             "verdict": "감사문의 '추가 20건·9승·-12.098%p·건당 -0.605%'는 14:14에 끝난 74분 창과 정확히 일치"},
}
today = [t for t in TR if t["exit_ts"].startswith("2026-11-29")]
out["snapshot_reconcile"]["today_20261129"] = {
    "n": len(today), "wins": sum(1 for t in today if t["pnl_pct"] > 0),
    "sum": round(sum(t["pnl_pct"] for t in today), 2),
    "mean": round(statistics.mean(t["pnl_pct"] for t in today), 3),
    "ci95": boot([t["pnl_pct"] for t in today])}

# ---------- 2. 원장 전략별 ----------
days = [t["day"] for t in TR]
vals = [t["pnl_pct"] for t in TR]
out["ledger"] = {"all_recorded_cost": blk("전체(원장 비용)", vals, days),
                 "gross_mean": round(statistics.mean(t["pnl_pct"] + (t["cost"] or 0) for t in TR), 4),
                 "gross_sum": round(sum(t["pnl_pct"] + (t["cost"] or 0) for t in TR), 2),
                 "cost_drag_sum": round(sum(t["cost"] or 0 for t in TR), 2),
                 "cost_mean": round(statistics.mean(t["cost"] or 0 for t in TR), 4),
                 "by_strategy": {}, "by_strategy_uniform_0326": {}}
for s in ["GEN3", "UPBIT_GEN3", "ZVOL"]:
    rows = [t for t in TR if t["strategy"] == s]
    out["ledger"]["by_strategy"][s] = blk(s, [t["pnl_pct"] for t in rows], [t["day"] for t in rows])
    v = [t["pnl_pct"] + (t["cost"] or 0) - 0.326 for t in rows]
    out["ledger"]["by_strategy_uniform_0326"][s] = blk(s, v, [t["day"] for t in rows])
out["ledger"]["GEN2"] = {"n": 0, "note": "forward_trades_gen2.json 전 카운터 0 (signals_detected 0) — 11-24 이후 신호 없음(전략 비활성)"}
out["ledger"]["uniform_cost"] = {}
for C in [0.326, 0.506]:
    out["ledger"]["uniform_cost"][f"{C}"] = blk(f"전체 비용 {C}", [t["pnl_pct"] + (t["cost"] or 0) - C for t in TR], days)

# ---------- 3. MFE/MAE ----------
out["mfe_mae"] = A["mfe_mae"]
out["mfe_mae"]["path"] = A["path"]
# 반납률 분포
path = [t for t in TR if t["path_ok"]]
gb = [t["mfe_net_pct"] - t["pnl_pct"] for t in path]
out["mfe_mae"]["giveback"] = {"n": len(gb), "mean": round(statistics.mean(gb), 3),
                              "median": round(statistics.median(gb), 3),
                              "share_gt0_pct": round(sum(1 for x in gb if x > 0) / len(gb) * 100, 1)}
win = [t for t in path if t["pnl_pct"] > 0]
out["mfe_mae"]["winners"] = {"n": len(win), "mfe_mean": round(statistics.mean(t["mfe_net_pct"] for t in win), 3),
                             "realized_mean": round(statistics.mean(t["pnl_pct"] for t in win), 3),
                             "giveback_mean": round(statistics.mean(t["mfe_net_pct"] - t["pnl_pct"] for t in win), 3)}

# ---------- 4. 손실 5분류 ----------
out["loss_decomp"] = A["loss_decomp"]
# 민감도: 시장국면 우선
alt = collections.Counter()
for t in TR:
    if t["pnl_pct"] >= 0:
        continue
    if not t["path_ok"]:
        c = "기타(경로없음)"
    elif t.get("btc_ret_hold_decision") is not None and t["btc_ret_hold_decision"] <= -0.3:
        c = "시장국면"
    elif t["mfe_net_pct"] > 0:
        c = "청산실패"
    elif t["mfe_pct"] > 0:
        c = "거래비용"
    else:
        c = "진입실패"
    alt[c] += 1
out["loss_decomp"]["sensitivity_market_first"] = dict(alt)
# 전략별
strat = {t["id"]: t["strategy"] for t in TR}
per = collections.defaultdict(collections.Counter)
for x in A["loss_detail"]:
    per[strat.get(x["id"], "?")][x["cat"]] += 1
out["loss_decomp"]["by_strategy"] = {k: dict(v) for k, v in per.items()}

# ---------- 5. 4군 ----------
out["four_arms"] = A["four_arms"]
out["four_arms_note"] = ("동일 표본 = 1분봉 경로가 있는 1,751건(전체 2,115의 82.8%; 제외 364건은 99.5%가 11-18~20 "
                         "수집 개시 전 거래). ②·④는 R2 게이트(BTC 60분 <0%일 때만 진입) 적용으로 n=1,159. "
                         "비용은 전 건 동일 0.326/0.506% 재계산(원장 기록비용 0.20/0.30% 대체).")
out["r2_gate_ledger"] = A["r2_gate_ledger"]
out["split"] = A["split"]
out["exits"] = X
out["dependence"] = A["dependence"]

# ---------- 6. 선행시간·미체결 ----------
recv = [t["recv_lag_sec"] for t in TR if t.get("recv_lag_sec") is not None]
edel = [t["entry_delay_sec"] for t in TR if t.get("entry_delay_sec") is not None]
ad = [t["entry_after_decision_sec"] for t in TR if t.get("entry_after_decision_sec") is not None]
drift = [(t["entry_drift_pct"], t["pnl_pct"]) for t in TR if "entry_drift_pct" in t]
out["timing"] = {
    "recv_lag_sec": {"n": len(recv), "median": statistics.median(recv), "p90": sorted(recv)[int(len(recv) * .9)],
                     "mean": round(statistics.mean(recv), 1)},
    "entry_delay_sec": {"n": len(edel), "median": statistics.median(edel), "p90": sorted(edel)[int(len(edel) * .9)]},
    "decision_to_entry_sec": {"n": len(ad), "median": statistics.median(ad), "p90": sorted(ad)[int(len(ad) * .9)]},
    "no_fill": {"n": 91, "signals": 2235, "rate_pct": round(91 / 2235 * 100, 2),
                "by_strategy": {"GEN3": "90/2,125 (4.24%)", "ZVOL": "1/110 (0.91%)", "GEN2": "0/0"}},
    "entry_drift": {"n": len(drift), "mean": round(statistics.mean(x[0] for x in drift), 3),
                    "median": round(statistics.median([x[0] for x in drift]), 3),
                    "positive_n": sum(1 for x in drift if x[0] > 0.001),
                    "positive_pnl_mean": round(statistics.mean(x[1] for x in drift if x[0] > 0.001), 3),
                    "negative_n": sum(1 for x in drift if x[0] < -0.001),
                    "negative_pnl_mean": round(statistics.mean(x[1] for x in drift if x[0] < -0.001), 3)},
}
hr = collections.defaultdict(list)
for t in TR:
    hr[t["entry_ts"][11:13]].append(t["pnl_pct"])
out["timing"]["by_hour"] = {k: {"n": len(v), "mean": round(statistics.mean(v), 3)} for k, v in sorted(hr.items())}

# ---------- 7. 미시구조 ----------
out["micro"] = M
# 결측이 손익에 미친 영향: 당일 거래 중 보유창에 체결강도 결측 버킷이 있었는지
mic = sqlite3.connect("file:" + os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_micro.db") + "?mode=ro", uri=True)
buckets = [r[0] for r in mic.execute("SELECT DISTINCT ts FROM micro_5m").fetchall()]
nullset = {(r[0], r[1]) for r in mic.execute("SELECT market,ts FROM micro_5m WHERE buy_ratio_bp IS NULL").fetchall()}
tgt_today = {r[0] for r in mic.execute("SELECT DISTINCT market FROM micro_5m WHERE buy_ratio_bp IS NOT NULL").fetchall()}
gap_t, ok_t, off_t = [], [], []
for t in today:
    seq = [b for b in buckets if t["entry_epoch"] - 300 <= b <= t["exit_epoch"]]
    if not seq:
        continue
    if t["symbol"] not in tgt_today:
        off_t.append(t["pnl_pct"])
        continue
    had = any((t["symbol"], b) in nullset for b in seq)
    (gap_t if had else ok_t).append(t["pnl_pct"])
def _m(x):
    return round(statistics.mean(x), 3) if x else None
out["micro"]["gap_impact_today"] = {
    "target_symbols_today": len(tgt_today),
    "gap_n": len(gap_t), "gap_pnl_mean": _m(gap_t),
    "ok_n": len(ok_t), "ok_pnl_mean": _m(ok_t),
    "not_target_n": len(off_t), "not_target_pnl_mean": _m(off_t),
    "note": "당일 체결강도 대상이었던 종목의 거래만 비교. 결측이 더 나쁜 손익을 만들었다는 증거 없음"}

# ---------- 8. 신규 예측 정체 ----------
out["predictions"] = {
    "monitor_1438": {"research_shadow_signals_prospective": 3, "labelled": 3, "tp": 1, "fp": 2,
                     "precision": 0.333, "wilson95": [0.061, 0.792],
                     "by_market": {"UP": 0, "KR": 3, "US": 0}},
    "prod_shadow_status": {"P_PREREG_KR": "watching", "P_PREREG_UP": "rejected", "P_PREREG_US": "rejected",
                           "P_BASE_UP": "rejected"},
    "kr_prospective_rows": [
        {"symbol": "278470.KS", "bar": "2026-11-25 09:00 KST", "net_pct": 4.59, "lab": 1, "code": "tp"},
        {"symbol": "108490.KQ", "bar": "2026-11-25 09:00 KST", "net_pct": -1.436, "lab": 0, "code": "time"},
        {"symbol": "090710.KQ", "bar": "2026-11-25 09:00 KST", "net_pct": 4.59, "lab": 0, "code": "tp"}],
    "single_bar_note": "3건 모두 같은 60분봉(11-25 09:00)에서 나온 3종목 → 독립 표본 3이 아니라 시점 1개",
    "kr_shadow_scan_last_runs": ["2026-11-25T09:08:18+09:00 (+13건)", "2026-11-29T09:33:54", "2026-11-29T09:39:16", "2026-11-29T09:48:45"],
    "stall": {"from": "2026-11-25T09:08:18", "to": "2026-11-29T09:33:54", "duration_h": 96.4,
              "trading_days_lost": ["2026-11-26", "2026-11-27", "2026-11-28"],
              "cause": "rotate ingest_partial → next_stage=rotate 무한회귀 (research/reports/krus_shadow_stall_repair_20261129.md)"},
    "kr_universe_scanned": 60,
    "kr_market_universe": 3218,
    "post_repair": "11-29 09:48 이후 KR 휴장(토) — 새 봉 없음, gap-skip 규칙이 과거 봉 소급 기록 금지",
    "rotation_272": {"tested": 272, "passed": 0, "frozen": 0, "rejected": 7344, "by_market": {"UP": 7344, "KR": 1088, "US": 816}},
    "ledger_delta_1438": {"signals": 6, "closed": 2, "wins": 2,
                          "status_json": {"signals": 2780, "closed": 2136, "wins": 915},
                          "monitor_json": {"signals": 2774, "closed": 2134, "wins": 913},
                          "cause": "monitor 는 research 캐시(15분 TTL) 스냅숏 — 14:23:38 생성분. 지연분만큼 차이"},
    "ledger_delta_now": {"signals": 1, "closed": 2, "wins": 1,
                         "status_json": {"signals": 2796, "closed": 2149, "wins": 921},
                         "monitor_json": {"signals": 2795, "closed": 2147, "wins": 920}},
}

# ---------- 9. 공개 지표 표 ----------
out["public_metrics"] = [
    {"metric": "Recall@K(급등 사전포착)", "value": "UP 98.31% 미포착(534사건 중 9포착) · US 99.38%(324 중 2)",
     "source": "gpt_77th_unified_report_20261123 (11-18~11-23)", "status": "과거 공개값 — 이번 표본 재계산 안 함"},
    {"metric": "선행시간(신호봉 마감→수신)", "value": f"중앙 {statistics.median(recv):.0f}초 · p90 {sorted(recv)[int(len(recv)*.9)]:.0f}초",
     "source": "forward_trades recv_lag_sec (n=%d)" % len(recv), "status": "계산됨"},
    {"metric": "선행시간(신호봉 마감→진입)", "value": f"중앙 {statistics.median(edel):.0f}초(7분) · p90 {sorted(edel)[int(len(edel)*.9)]:.0f}초",
     "source": "entry_delay_sec", "status": "계산됨"},
    {"metric": "오탐(신규 예측)", "value": "3건 중 2건 (정밀도 33.3%, Wilson 95% 6.1~79.2%)",
     "source": "monitor/latest.json research_shadow", "status": "계산됨(시점 1개)"},
    {"metric": "상승률 예측 오차", "value": "KR 4.35%p · UP 3.19%p · US 2.44%p (절대오차 평균)",
     "source": "knowledge.db prod_signals.price_gain_err_pct", "status": "계산됨(신호 단위)"},
    {"metric": "미체결", "value": "91/2,235 = 4.07% (GEN3 4.24%, ZVOL 0.91%)", "source": "forward_trades no_fill", "status": "계산됨"},
    {"metric": "비용차감 손익", "value": "원장 −0.136%/건 · 동일비용 0.326% −0.274%/건 · 0.506% −0.454%/건",
     "source": "본 보고 §2", "status": "계산됨"},
    {"metric": "95% CI", "value": "GEN3 (−0.261,+0.019) 원장비용 · 전체 0.326% (−0.41,−0.13)",
     "source": "본 보고 §2", "status": "계산됨"},
    {"metric": "상위 거래 의존도", "value": "상위 10 승리 = 총이익의 16.9% · 상위3 제외 평균 −0.152%",
     "source": "본 보고 §2.4", "status": "계산됨"},
    {"metric": "24h/72h 성숙 OOS", "value": "해당 없음 — UP 원장은 120분 만기 인트라데이. 24h/72h 성숙은 p108 개발후보 트랙",
     "source": "P113 watch18 (판정 0/18 승격)", "status": "미확인(구조상 해당 없음)"},
    {"metric": "실전 추천 승격", "value": "0건 (dispatch_eligibility 0, live_enabled=false)",
     "source": "monitor/latest.json recommendations", "status": "계산됨"},
]

json.dump(out, open(os.path.join(WS, "research", "evaluation_summaries",
                                 "p115_gpt_1538_audit_mfe_mae_20261129.json"), "w"),
          ensure_ascii=False, indent=1)
print("written")
print(json.dumps(out["snapshot_reconcile"], ensure_ascii=False, indent=1)[:1500])
print(json.dumps(out["ledger"]["uniform_cost"], ensure_ascii=False, indent=1)[:800])
print(json.dumps(out["timing"]["entry_drift"], ensure_ascii=False))
print(json.dumps(out["micro"]["gap_impact_today"], ensure_ascii=False))
print(json.dumps(out["loss_decomp"]["sensitivity_market_first"], ensure_ascii=False))
print(json.dumps(out["loss_decomp"]["by_strategy"], ensure_ascii=False))
