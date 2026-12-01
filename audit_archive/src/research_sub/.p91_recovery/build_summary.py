#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 #19552 — 보고서·04시 반영용 백데이터 조립.

원천: research/.p91_recovery/{sim_all.json, ignition.json, ignition_auc.json, cand.pkl}
출력: research/evaluation_summaries/gpt_91st_entry_filter_20261127.json
읽기 전용 원천, 쓰기는 evaluation_summaries 1개 파일.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p91_recovery")
KST = timezone(timedelta(hours=9))
W0, W1 = "2026-11-20", "2026-11-27"


def r(x, k=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:
        return None
    return None if (np.isnan(v) or np.isinf(v)) else round(v, k)


sim = json.load(open(os.path.join(OUT, "sim_all.json")))
ign = json.load(open(os.path.join(OUT, "ignition.json")))
auc = json.load(open(os.path.join(OUT, "ignition_auc.json")))
cand = pd.read_pickle(os.path.join(OUT, "cand.pkl"))
pool = pd.read_pickle(os.path.join(WS, "research", ".p90_early", "pool.pkl"))
pw = pool[(pool.day >= W0) & (pool.day < W1)]
ev = pd.read_pickle(os.path.join(WS, "research", ".p89_p1", "events.pkl"))
ev["day"] = pd.to_datetime(ev.onset_ep + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d")
evw = ev[(ev.day >= W0) & (ev.day < W1)].reset_index(drop=True)
bys = {}
for s, e in zip(pw.symbol, pw.ep):
    bys.setdefault(s, []).append(int(e))
evw["nopb"] = [not any(o - 3600 <= x <= o for x in bys.get(s, [])) for s, o in zip(evw.symbol, evw.onset_ep)]
n_np, n_pb = int(evw.nopb.sum()), int((~evw.nopb).sum())


def take(rows, budget=20, cool=1800):
    df = pd.DataFrame(rows)
    sel = []
    for day, g in df.groupby("day_entry"):
        last, f = {}, 0
        for i, rr in g.sort_values("t_eval", kind="mergesort").iterrows():
            if f >= budget:
                continue
            s, t = rr["symbol"], int(rr["entry_ep"])
            if s in last and t - last[s] < cool:
                continue
            last[s] = t
            f += 1
            sel.append(i)
    return df.loc[sel] if sel else df.iloc[0:0]


def cap_split(fills):
    by = {}
    for rr in fills.itertuples():
        by.setdefault(rr.symbol, []).append(int(rr.entry_ep))

    def c(sub):
        n = 0
        for e in sub.itertuples():
            if any(e.onset_ep - 3600 <= x <= e.onset_ep + 300 for x in by.get(e.symbol, [])):
                n += 1
        return n
    return {"no_pullback": c(evw[evw.nopb]), "pullback": c(evw[~evw.nopb])}


# ── GEN3 팔: 사건 유형 분해 + 진입 시각/가격 기준선
td = pd.read_pickle(os.path.join(WS, "research", ".p89_p1", "trades.pkl"))
g3 = td[(td.book == "GEN3") & td.day_kst.notna()].copy()
g3["day"] = pd.to_datetime(g3["entry_ts_epoch"] + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d")
g3w = g3[(g3.day >= W0) & (g3.day < W1)].copy()
rowsG = [{"symbol": x.symbol, "entry_ep": int(x.entry_ts_epoch), "t_eval": int(x.decision_epoch),
          "day_entry": x.day, "pnl": float(x.pnl_pct)} for x in g3w.itertuples()]
fillsG = take(rowsG)
gen3_split = cap_split(pd.DataFrame(fillsG))

# ── 필터 팔: 지연·가격 변화(체결 기준)
def shift_stats(name):
    rows = []
    for x in cand.itertuples(index=False):
        rr = x.rules.get(name) if isinstance(x.rules, dict) else None
        if not rr or rr.get("state") != "filled":
            continue
        e = int(rr["entry_ep"])
        rows.append({"symbol": x.symbol, "entry_ep": e, "t_eval": int(rr["t_eval"]),
                     "day_entry": datetime.fromtimestamp(e + 9 * 3600, timezone.utc).strftime("%Y-%m-%d"),
                     "pnl": rr["pnl"], "dmin": (e - int(x.entry_ep_base)) / 60.0,
                     "dpx": (rr["entry_px"] / x.entry_px_base - 1) * 100 if x.entry_px_base else None})
    f = take(rows)
    return {"fills": int(len(f)),
            "delay_median_min": r(f.dmin.median(), 1), "delay_p90_min": r(f.dmin.quantile(0.9), 1),
            "delay_max_min": r(f.dmin.max(), 1),
            "px_delta_median_pct": r(f.dpx.median(), 2), "px_delta_p90_pct": r(f.dpx.quantile(0.9), 2),
            "px_rose_gt_0_2pct": int((f.dpx > 0.2).sum()),
            "capture_split": cap_split(f)}


shifts = {k: shift_stats(k) for k in ("up2_k3", "up2_k3_w5", "above_bull_k3", "up2_k3_w10")}

arms = {}
for k in ("GEN3", "EARLY_CAPTURE_R1"):
    a = sim["arms"][k]
    arms[k] = {"n": a["all"]["n"], "mean_pct": a["all"]["mean_pct"], "sum_pct": a["all"]["sum_pct"],
               "net_per_candidate_pct": a["all"]["net_per_candidate_pct"], "pf": a["all"]["pf"],
               "ci95": a["all"]["ci95"], "excl_top3": a["all"]["excl_top3"],
               "win_rate": a["all"]["win_rate"], "median_pct": a["all"]["median_pct"],
               "captured": a["all"]["capture"]["captured"], "events": a["all"]["capture"]["events"],
               "capture_per_100_entries": a["all"]["capture"]["capture_per_100_entries"],
               "lead_median_min": a["all"]["capture"]["lead_median_min"],
               "missed_surges": a["all"]["capture"]["events"] - a["all"]["capture"]["captured"],
               "dev_mean_pct": a["dev"]["mean_pct"], "dev_n": a["dev"]["n"],
               "test_mean_pct": a["test"]["mean_pct"], "test_n": a["test"]["n"],
               "capture_split": gen3_split if k == "GEN3" else {"no_pullback": 2, "pullback": 22}}

for k in ("up2_k3", "up2_k3_w5", "above_bull_k3", "up2_k3_w10"):
    v = sim["variants"][k]
    a = v["all"]
    arms[k] = {"n": a["n"], "mean_pct": a["mean_pct"], "sum_pct": a["sum_pct"],
               "net_per_candidate_pct": a["net_per_candidate_pct"], "pf": a["pf"], "ci95": a["ci95"],
               "excl_top3": a["excl_top3"], "win_rate": a["win_rate"], "median_pct": a["median_pct"],
               "captured": a["capture"]["captured"], "events": a["capture"]["events"],
               "capture_per_100_entries": a["capture"]["capture_per_100_entries"],
               "lead_median_min": a["capture"]["lead_median_min"],
               "missed_surges": a["capture"]["events"] - a["capture"]["captured"],
               "dev_mean_pct": v["dev"]["mean_pct"], "dev_n": v["dev"]["n"],
               "test_mean_pct": v["test"]["mean_pct"], "test_n": v["test"]["n"],
               "states": v["states"], "tradable_before_budget": v["tradable_before_budget"],
               "winner_retention_pct": v["candidate_level_vs_B"]["winner_retention_pct"],
               "loss_removal_pct": v["candidate_level_vs_B"]["loss_removal_pct"],
               "winner_retention_sum_pct": v["candidate_level_vs_B"]["winner_retention_sum_pct"],
               "B_winners_sum_pct": v["candidate_level_vs_B"]["B_winners_sum_pct"],
               "fill_level_winner_retention_pct": v["matchup_vs_B"]["winner_retention_pct"],
               "fill_level_loss_removal_pct": v["matchup_vs_B"]["loss_removal_pct"],
               "event_shift": v["event_shift_vs_B"]["categories"],
               "late_after_onset_among_both": v["event_shift_vs_B"]["late_after_onset_among_both"],
               "delay_price": shifts.get(k),
               "capture_split": shifts.get(k, {}).get("capture_split")}

# 기준선 B(후보 단위) 정보
base_lvl = sim["variants"]["up2_k3"]["candidate_level_vs_B"]

variants_summary = []
for k, v in sim["variants"].items():
    variants_summary.append({"rule": k, "n": v["all"]["n"], "mean_pct": v["all"]["mean_pct"],
                             "dev_mean_pct": v["dev"]["mean_pct"], "test_mean_pct": v["test"]["mean_pct"],
                             "net_per_candidate_pct": v["all"]["net_per_candidate_pct"],
                             "pf": v["all"]["pf"], "captured": v["all"]["capture"]["captured"],
                             "filled_candidates": v["tradable_before_budget"]})
variants_summary.sort(key=lambda x: -(x["net_per_candidate_pct"] or -9))

ign_arms = {k: v for k, v in ign["arms"].items() if "nopullback=True" in k}
ign_pick = ign["arms"]["IGN_POSH|nopullback=True"]
ign_pick_np = ign["arms"]["IGN_POS_TV|nopullback=True"] if "IGN_POS_TV|nopullback=True" in ign["arms"] else ign["arms"]["IGN_POSH_TV|nopullback=True"]

out = {
    "title": "제91차 #19552 — 회복 지속 진입 필터 3자 비교 · 상승 지속형(점화) 가설 검토",
    "generated_at_kst": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
    "directive": "research/directives/gpt_91st_entry_filter_experiment_20261127.md (#19552)",
    "conditions": {"window": [W0, W1], "dev": "2026-11-20~23", "test": "2026-11-24~26",
                   "budget_per_day": 20, "cooldown_min": 30, "hold_min": 120,
                   "cost_roundtrip_pct": 0.1999, "candidates_r1": int(len(cand)),
                   "events_in_window": int(len(evw)),
                   "no_pullback_events": n_np, "pullback_events": n_pb,
                   "no_pullback_def": "사건 직전 60분에 완화 후보 판단점(p90 pool)이 하나도 없는 사건",
                   "causality": "신호봉 t 는 t+60+창 최대 도착지연(arr_max60) 이후에만 사용 · 회복 확인봉은 bar_receipts 수신시각 이후 · 진입은 그 뒤 첫 봉 시가 · 청산 진입+120분 종가",
                   "live_lock": "live_enabled=false 유지(실시간 발송 연결 last_round send_note=live_disabled:gate.live_enabled=false)",
                   "promotion_rule": "성숙 200건 · 독립 블록 10개 — 변경 없음"},
    "verification": {"bars_recompute": sim["bars_validation"],
                     "note": "기준팔 R1 손익을 현재 1분봉 DB로 재계산(587건). pool.pnl 스냅샷과 1건(0.17%)만 0.51%p 차이 — 그 봉(0G, 진입 1795686540)의 120분 청산봉이 pool 빌드 시점엔 없었고 이후 백필됨. 기준팔은 재계산값 사용.",
                     "reproduces_90th": "GEN3 +0.0672(140) · R1 +0.1570(140) — 90차 #19156 detail.json 과 동일 값 재현"},
    "three_way": arms,
    "base_r1_candidate_level": {"B_winners": base_lvl["B_winners"], "B_losers": base_lvl["B_losers"],
                                "B_winners_sum_pct": base_lvl["B_winners_sum_pct"],
                                "B_losers_sum_pct": base_lvl["B_losers_sum_pct"],
                                "not_traded_rule_pct": base_lvl["not_traded_rule_pct"]},
    "variant_table": variants_summary,
    "dev_selected_rule": {"rule": "up2_k3_w5", "why": "DEV(11-20~23) 건당 손익 최고(+0.5183, n=23) — DEV 에서만 보고 고른 규칙",
                          "test": {"mean_pct": sim["variants"]["up2_k3_w5"]["test"]["mean_pct"],
                                   "n": sim["variants"]["up2_k3_w5"]["test"]["n"]},
                          "vs_R1_test": sim["arms"]["EARLY_CAPTURE_R1"]["test"]["mean_pct"],
                          "verdict": "TEST 에서 R1(+0.204)보다 낮다(+0.159) · 체결 52건으로 후보당 손익 0.0282 < R1 0.0375 → 채택 불가"},
    "expected_upside": {"state": "미측정", "reason": "세 팔 모두 판단 시점 예상 상승폭 산출기가 없다. GEN3 원장(fields 58개)에 expected_upside 계열 필드 없음, R1/F 는 사전등록 시 expected_upside_state='unmeasured' 로 고정. 0 으로 계상하지 않는다.",
                        "horizon": "사전 고정 120분(보유규칙), 도달 예상시간(eta) 아님"},
    "hypothesis2_no_pullback": {
        "verdict": "폐기(점화 팔) · 단 pos·거래대금 방향은 후보 순위 특징으로 보류",
        "sample": {"no_pullback_events": n_np, "ignition_candidates": int(ign_pick["candidates"]),
                   "fills": int(ign_pick["n"]), "win_rate": ign_pick["win_rate"]},
        "expected_return": {"mean_pct": ign_pick["mean_pct"], "median_pct": ign_pick["median_pct"],
                            "excl_top3": ign_pick["excl_top3"], "pf": ign_pick["pf"], "ci95": ign_pick["ci95"],
                            "block_ci95": ign_pick["block_ci95"]["ci95"],
                            "excl_top5_mean_pct": 0.079, "excl_top5_sum_pct": 10.62, "sum_pct": ign_pick["sum_pct"],
                            "day_concentration": {"2026-11-24": 92.588, "2026-11-25": 69.857,
                                                  "other_5_days_sum_pct": 16.845}},
        "capture": ign_pick["capture_no_pullback"], "capture_all": ign_pick["capture_all"],
        "dev": {"n": ign_pick["dev"]["n"], "mean_pct": ign_pick["dev"]["mean_pct"]},
        "test": {"n": ign_pick["test"]["n"], "mean_pct": ign_pick["test"]["mean_pct"]},
        "auc": auc["auc"], "auc_dev_test": auc["auc_dev_test"],
        "auc_median": auc["median"],
        "note": "규칙은 같은 창에서 잰 AUC 방향(pos·거래대금·상승봉 비중)을 옮긴 인샘플 규칙 — 그런데도 상위 5건 제외 시 +0.079%/건으로 0 에 수렴.",
        "variants": {k: {"candidates": v["candidates"], "fills": v["n"], "mean_pct": v["mean_pct"],
                         "pf": v["pf"], "excl_top3": v["excl_top3"],
                         "capture_no_pullback": v["capture_no_pullback"]["captured"],
                         "dev_mean_pct": v["dev"]["mean_pct"], "test_mean_pct": v["test"]["mean_pct"]}
                     for k, v in ign_arms.items()},
    },
    "shadow_decision": {
        "decision": "보류 — 신규 팔 등록 안 함(기존 5분 회차 A~F 코드·check.sh·저장소 무변경)",
        "reasons": [
            "DEV 선택 규칙(up2_k3_w5)이 TEST 에서 R1 보다 낮다(+0.159 vs +0.204) — 기준 팔을 이기지 못했다",
            "후보당 순손익은 R1 +0.0375 vs 최고 변형 +0.0407(+0.0032%p)로 사실상 동일, w5 는 오히려 -0.0093%p",
            "27개 변형 다중비교 — 전체기간 최고(up2_k3)는 DEV -0.005 로 시기 편중",
            "체결이 52~104건으로 줄어 200건·10블록 판정까지 3주 이상 — 기대 개선폭(+0.003%p/후보) 대비 비용이 크다",
            "상승 지속형(469건) 포착은 필터로도 2~3건 — 구조적 상한은 그대로(점화 팔은 별도로 폐기)"],
        "next_experiments": [
            "필터를 게이트가 아니라 '슬롯 우선순위·부분 사이징'으로 쓰는 실험 — 예산이 병목(587 후보 중 140 체결)이라 게이트는 슬롯을 버린다",
            "수신 지연 개선(60분 창 전부 실시간 도착 0건 · 지연 p90 162분) — 조기 포착의 상한을 여는 선결 조건",
            "R1 유지 + 상승 지속형은 눌림 계열과 분리된 별도 접근 필요(점화 팔은 기각)"],
        "r1_unchanged": "EARLY_CAPTURE_R1(F팔) 규칙·예산·판정 게이트 그대로. 현재 라이브: 진입 17건 · 성숙 6건 · 건당 -0.869%(표본 부족, 판정 아님)"},
    "for_04am": {
        "headline": "회복 지속 필터는 손실의 81~93%를 걸러냈지만 수익 거래도 71~91% 잘라 총손익 개선이 없었다(후보당 R1 +0.0375%p vs 최고 +0.0407%p). DEV 로 고른 규칙(3연속 상승·5분 내)은 TEST 에서 R1 보다 낮아(+0.159 vs +0.204) 채택하지 않았다.",
        "bullets": [
            "3자 동일조건(11-20~26 · 20건/일 FIFO · 30분 쿨다운 · 120분 · 왕복 0.1999%): GEN3 +0.067%/건·포착 7, R1 +0.157%/건·포착 24, 필터 최고(up2_k3) +0.230%/건·포착 27 — 셋 다 CI 가 0 을 포함.",
            "필터의 성격: 손실 거래 제거율 81.1~92.7% vs 수익 거래 보존율 11.5~27.2% — 손실은 잘라내지만 수익도 같이 잘라 후보당 순손익은 +0.0407(R1 +0.0375)로 제자리.",
            "필터로 진입이 늦어진 대가: 체결 후보 104건 중 37건(36%)이 0.2% 이상 비싸게 체결(중앙 0%·p90 +1.52%), 진입 시각 중앙 +2분·p90 +9분. 5분 규칙은 지연 중앙 0분.",
            "필터 때문에 놓친 급등: up2_k3 16건(새로 잡은 19건) · w5 는 22건(새로 12건) — 순 포착은 up2_k3 +3, w5 -10.",
            "상승 지속형(눌림 없는 급등 469건)은 점화 규칙으로도 10건(2.1%)뿐. 평균 +1.28%지만 상위 5건 제외 +0.079%/건, 11-24·25 이틀에 +162%p 집중 → 점화 팔 폐기.",
            "예상 상승폭: 세 팔 모두 산출기 없음 → 미측정(0 계상 안 함).",
            "실전 발송 잠금 live_enabled=false · 승격 기준(성숙 200건·10블록) 유지. 신규 Shadow 팔 등록 없음(근거 위)."],
        "table": {
            "header": ["팔", "체결", "건당%", "PF", "급등포착/832", "100건당", "선행중앙(분)", "후보당%", "DEV 건당", "TEST 건당"],
            "rows": [
                ["GEN3", 140, 0.067, 1.088, "7", 5.0, 11.0, 0.0077, 0.155, -0.050],
                ["EARLY_CAPTURE_R1", 140, 0.157, 1.112, "24", 17.1, 22.0, 0.0375, 0.122, 0.204],
                ["R1+회복필터(up2_k3)", 104, 0.230, 1.117, "27", 26.0, 21.5, 0.0407, -0.005, 0.473],
                ["R1+회복필터 5분(up2_k3_w5)", 52, 0.318, 1.164, "14", 26.9, 31.5, 0.0282, 0.518, 0.159],
            ]},
    },
}
out["hypothesis2_no_pullback"]["sample"]["ignition_candidates"] = int(ign_pick["candidates"])
os.makedirs(os.path.join(WS, "research", "evaluation_summaries"), exist_ok=True)
p = os.path.join(WS, "research", "evaluation_summaries", "gpt_91st_entry_filter_20261127.json")
json.dump(out, open(p, "w"), ensure_ascii=False, indent=1)
print("wrote", p, os.path.getsize(p), "bytes")
print(json.dumps(out["three_way"]["up2_k3"], ensure_ascii=False)[:600])
print(json.dumps(out["three_way"]["GEN3"]["capture_split"], ensure_ascii=False))
PY_END = None
