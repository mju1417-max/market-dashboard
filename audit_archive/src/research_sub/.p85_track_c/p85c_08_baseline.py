#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""85차 트랙C — GEN3 동결 기준선 + (고정한 청산 규칙) Shadow 등록 명세.

기준선 A: 운영 원장 그대로(진입·기록 청산가·120분) 3슬롯 자본곡선.
기준선 B: 같은 진입, 만기(진입+7200초) 가용 가격(수신 600초 이내)으로 재표기한 3슬롯.
"""
import json, numpy as np, datetime as dt, statistics, glob, hashlib, sqlite3

ART = "<WORKSPACE>/research/.p85_track_c/artifacts"
FROZ = "<WORKSPACE>/research/.p85_track_c/frozen"
UPDB = "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
KST = dt.timezone(dt.timedelta(hours=9))
E0, SLOTS, FEE, SLIP = 100.0, 3, 0.0005, 0.0005
def iso(e): return dt.datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%d %H:%M:%S")

bars = dict(np.load(ART + "/bars_cache.npz")); TS = {k: v[:, 0].astype(np.int64) for k, v in bars.items()}
con = sqlite3.connect("file:" + UPDB + "?mode=ro", uri=True)
RECV = {}
for m, b, r in con.execute("select market,bar_ts,received_at from bar_receipts"):
    RECV.setdefault(m, {})[b] = min(r, RECV.get(m, {}).get(b, 1 << 62))
g = sorted(glob.glob(FROZ + "/gen3_*.json"))[-1]; a = sorted(glob.glob(FROZ + "/archive_*.jsonl"))[-1]
d = json.load(open(g)); arc = [json.loads(l) for l in open(a)]
rows = {r["id"]: dict(r) for r in arc}; rows.update({r["id"]: dict(r) for r in d["closed"]})

def port(tr):
    tr = sorted([t for t in tr if t["net"] is not None], key=lambda t: (t["entry"], t["symbol"]))
    cash, openp, fills = E0, [], []
    for t in tr:
        still = []
        for p in sorted(openp, key=lambda x: x["exit"]):
            if p["exit"] <= t["entry"]: cash += p["notional"] * (1 + p["net"] / 100)
            else: still.append(p)
        openp = still
        if len(openp) >= SLOTS: continue
        n = min(cash, (cash + sum(p["notional"] for p in openp)) / SLOTS)
        if n <= 1e-9: continue
        openp.append({"exit": t["exit"], "notional": n, "net": t["net"]}); cash -= n; t["_n"] = n; fills.append(t)
    for p in openp: cash += p["notional"] * (1 + p["net"] / 100)
    eq, peak, mdd = E0, E0, 0.0
    for p in sorted(fills, key=lambda x: x["exit"]):
        eq += p.get("_n", 0) * p["net"] / 100
        peak = max(peak, eq); mdd = max(mdd, (peak - eq) / peak * 100)
    return {"n": len(fills), "equity_end": round(cash, 4), "return_pct": round((cash / E0 - 1) * 100, 4),
            "realized_mdd_pct": round(mdd, 4), "slot_limited": len(fills) < len(tr),
            "sum_pnl_pct": round(sum(t["net"] for t in fills), 3),
            "mean_pnl_pct": round(statistics.mean([t["net"] for t in fills]), 4) if fills else None}

A, B = [], []
for r in rows.values():
    if not r.get("entry_ts_epoch"): continue
    net_rec = r.get("pnl_pct")
    if net_rec is not None:
        A.append({"id": r["id"], "symbol": r["symbol"], "entry": r["entry_ts_epoch"],
                  "exit": r.get("exit_ts_epoch") or r["entry_ts_epoch"] + 7200, "net": float(net_rec)})
    ne = r.get("net_entry_price"); sym = r["symbol"]
    if not ne or sym not in bars: continue
    t = r["entry_ts_epoch"] + 7200; ts = TS[sym]; rec = RECV.get(sym, {})
    i = int(np.searchsorted(ts, t, side="left")); px = None
    while i < len(bars[sym]) and ts[i] <= t + 3600:
        rv = rec.get(int(ts[i]))
        if rv is not None and rv <= t + 600: px = float(bars[sym][i, 4]); ex = int(ts[i]); break
        i += 1
    if px is None: continue
    B.append({"id": r["id"], "symbol": sym, "entry": r["entry_ts_epoch"], "exit": ex,
              "net": (px * (1 - FEE) * (1 - SLIP) / ne - 1) * 100})

base = {"generated_at": dt.datetime.now(KST).isoformat(),
        "definition": {"track": "UPBIT_GEN3", "rule": "pos≤0.15 & ret60≤−1.5% & 60분 거래대금≥1,000만원",
                       "entry": "결정(신호 확정) 후 첫 봉 시가", "exit": "120분 만기", "cost_roundtrip_pct": 0.2,
                       "capital": {"slots": 3, "e0": 100.0, "non_leverage": True, "cooldown_sec": 1800}},
        "inputs": {"ledger_sha256": hashlib.sha256(open(g, "rb").read()).hexdigest(),
                   "archive_sha256": hashlib.sha256(open(a, "rb").read()).hexdigest()},
        "baseline_A_recorded_exits_all_entries": port(A),
        "baseline_B_true_expiry_available_only": port(B),
        "baseline_B_note": "만기 시각 이후 600초 이내 수신된 봉만 사용. 1047건 중 가용 가격이 있는 건만 포함.",
        "reference_metrics": {"ledger_sum_pnl_pct": d["stats"]["sum_pnl_pct"], "ledger_n_closed": d["stats"]["n_closed"],
                              "mean_pnl_pct": round(d["stats"]["sum_pnl_pct"] / d["stats"]["n_closed"], 4),
                              "sum_excl_top1_pct": -11.763, "mean_excl_top1_pct": -0.0105}}

spec = {"id": "gen3_exit_rule_shadow_v1", "registered_at_kst": dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
        "status": "SPEC_ONLY (운영 등록 안 함 — 이번 경계 밖)",
        "rule_chosen_on_history": "H60 (60분 만기)", "selection_evidence": "research/.p85_track_c/artifacts/exit_rules_study.json",
        "why": "derive 구간 3슬롯 자본곡선 최대(+17.33%)로 사전등록 기준에 따라 선택됐다. 단 holdout에서 −1.94%로 뒤집혔다.",
        "shadow_protocol": {"entry": "현행 GEN3 신호 그대로", "exit": "진입 후 60분",
                            "evaluation": "건당 평균(비용 0.2% 차감)·3슬롯 자본곡선·일자 부트스트랩 CI",
                            "promotion": "독립 7일 이상에서 평균>0 & CI 하한>0 & 기준선(H120) 대비 개선일 때만"},
        "note": "holdout에서 이미 실패했으므로 승격 후보가 아니라 '기준선 비교용 등록 명세'다."}
json.dump(base, open(ART + "/gen3_baseline.json", "w"), ensure_ascii=False, indent=1)
json.dump(spec, open(ART + "/gen3_exit_rule_shadow_spec.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps({"baseline_A": base["baseline_A_recorded_exits_all_entries"],
                  "baseline_B": base["baseline_B_true_expiry_available_only"],
                  "reference": base["reference_metrics"], "shadow_spec": spec["rule_chosen_on_history"]}, ensure_ascii=False, indent=1))
