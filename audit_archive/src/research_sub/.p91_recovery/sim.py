#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 #19552 1항 — 3자 비교(GEN3 · EARLY_CAPTURE_R1 · 회복 지속 필터 R1 후보) 동일조건 시뮬.

같은 평가 기간 · 같은 후보 범위(R1 자격 587건) · 하루 20건 FIFO · 종목 30분 쿨다운 ·
120분 보유 · 왕복 0.1999% — 세 팔에 동일 적용. 미진입은 0으로 두고 분모(후보 전체)에 남긴다.

추가 산출(91차 이어서완결):
  · 후보 단위 수익 거래 보존율 / 손실 거래 제거율(예산과 무관) — 같은 후보의 B 손익과 C 상태를 짝지어
  · 체결 단위 매칭 손익·지연(시각·가격) — 같은 후보가 두 팔에서 모두 체결된 경우
  · 급등 사건 단위 이동 — B만 포착(=필터 때문에 놓친 급등)·C만 포착(새 포착)·둘 다, 그리고
    '필터 대기 중 급등이 시작돼 진입이 급등 후로 밀린' 건수(onset < C 진입)
출력: sim_all.json (전체/DEV/TEST 분해, 규칙별 성적, B→C 매칭, 사건 이동)
"""
from __future__ import annotations

import json
import os
import random

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p91_recovery")
P89 = os.path.join(WS, "research", ".p89_p1")
BUDGET, COOLDOWN, HOLD = 20, 30, 120
W0, W1 = "2026-11-20", "2026-11-27"
DEV_END = "2026-11-24"          # DEV = 11-20~23, TEST = 11-24~26
LATE_SEC = 300                  # 급등 onset +5분까지 진입해야 '포착'


def log(*a):
    print(*a, flush=True)


def r(x, k=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:
        return None
    return None if (np.isnan(v) or np.isinf(v)) else round(v, k)


def iso(ts):
    from datetime import datetime, timezone, timedelta
    KST = timezone(timedelta(hours=9))
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S")


def stats(pnls, seed=91):
    xs = [float(x) for x in pnls if x is not None and not (isinstance(x, float) and np.isnan(x))]
    n = len(xs)
    if not n:
        return {"n": 0}
    w = sum(1 for x in xs if x > 0)
    g = sum(x for x in xs if x > 0)
    l = -sum(x for x in xs if x <= 0)
    rnd = random.Random(seed)
    ci = [None, None]
    if n >= 20:
        ms = []
        for _ in range(2000):
            idx = [rnd.randrange(0, n) for _ in range(n)]
            ms.append(np.mean([xs[i] for i in idx]))
        ms.sort()
        ci = [r(ms[int(0.025 * len(ms))]), r(ms[int(0.975 * len(ms)) - 1])]
    srt = sorted(xs, reverse=True)
    return {"n": n, "wins": w, "win_rate": r(100 * w / n, 2), "mean_pct": r(np.mean(xs)),
            "median_pct": r(np.median(xs)), "sum_pct": r(sum(xs), 3),
            "pf": r(g / l, 3) if l else None, "ci95": ci,
            "excl_top3": r(np.mean(srt[3:])) if n > 3 else None}


def take(rows, time_col="t_eval", budget=BUDGET, cooldown=COOLDOWN):
    """하루 예산 FIFO(결정 시각 순) · 종목 30분 쿨다운. 동시각은 생성 순(mergesort)."""
    df = pd.DataFrame(rows)
    out, reason = [], {}
    if df.empty:
        return out, reason
    for day, g in df.groupby("day_entry"):
        last, filled = {}, 0
        gg = g.sort_values([time_col], kind="mergesort")
        for i, row in gg.iterrows():
            if filled >= budget:
                reason[i] = "budget"
                continue
            sym = row["symbol"]
            t = int(row["entry_ep"])
            if sym in last and t - last[sym] < cooldown * 60:
                reason[i] = "cooldown"
                continue
            last[sym] = t
            filled += 1
            out.append(i)
            reason[i] = "filled"
    return out, reason


def capture(entries, events, key="entry_ep"):
    by = {}
    for sym, t in zip(entries["symbol"], entries[key]):
        by.setdefault(sym, []).append(int(t))
    cap, leads = 0, []
    detail = []
    for row in events.itertuples(index=False):
        arr = by.get(row.symbol, [])
        hits = [x for x in arr if row.onset_ep - 3600 <= x <= row.onset_ep + LATE_SEC]
        if hits:
            cap += 1
            pre = [row.onset_ep - x for x in hits if x <= row.onset_ep]
            lead = (min(pre) / 60.0) if pre else 0.0
            if pre:
                leads.append(lead)
            detail.append({"symbol": row.symbol, "onset_ep": int(row.onset_ep), "onset_ts": iso(row.onset_ep),
                           "entry_ep": min(hits), "lead_min": r(lead, 1)})
    return {"events": int(len(events)), "captured": cap,
            "capture_rate_pct": r(100 * cap / max(len(events), 1), 2),
            "capture_per_100_entries": r(100 * cap / max(len(entries), 1), 2),
            "lead_median_min": r(np.median(leads), 1) if leads else None,
            "lead_mean_min": r(np.mean(leads), 1) if leads else None, "lead_n": len(leads)}, detail


def block(fills, cand_n, events, missed, subset=None):
    fs = fills if subset is None else [f for f in fills if subset(f)]
    pnls = [f["pnl"] for f in fs]
    st = stats(pnls)
    st["sum_pct"] = r(sum(pnls), 3) if pnls else 0.0
    if cand_n:
        st["net_per_candidate_pct"] = r(sum(pnls) / cand_n, 5)
    df = pd.DataFrame(fs) if fs else pd.DataFrame({"symbol": [], "entry_ep": []})
    cp, _ = capture(df, events)
    st["capture"] = cp
    cm, _ = capture(df, missed)
    st["capture_missed"] = {"captured": cm["captured"], "events": cm["events"],
                            "capture_per_100_entries": cm["capture_per_100_entries"],
                            "lead_median_min": cm["lead_median_min"]}
    st["entries_per_day"] = ({d: int((df.day_entry == d).sum()) for d in sorted(set(df.day_entry))} if fs else {})
    return st


def matchup(fillsB, fillsC):
    """B(기준) → C(필터) 같은 후보 매칭(체결 기준) — 보존·제거·지연."""
    bmap = {f["cid"]: f for f in fillsB}
    cmap = {f["cid"]: f for f in fillsC}
    bw = [c for c, f in bmap.items() if f["pnl"] > 0]
    bl = [c for c, f in bmap.items() if f["pnl"] <= 0]
    keep_w = [c for c in bw if c in cmap]
    drop_l = [c for c in bl if c not in cmap]
    new_l = [c for c in cmap if c not in bmap and cmap[c]["pnl"] <= 0]
    new_w = [c for c in cmap if c not in bmap and cmap[c]["pnl"] > 0]
    both = [c for c in cmap if c in bmap]
    d = [cmap[c]["pnl"] - bmap[c]["pnl"] for c in both]
    dt = [(cmap[c]["entry_ep"] - bmap[c]["entry_ep"]) / 60.0 for c in both]
    dp = [(cmap[c]["entry_px"] / bmap[c]["entry_px"] - 1) * 100 for c in both
          if bmap[c].get("entry_px") and cmap[c].get("entry_px")]
    flipped = [c for c in both if bmap[c]["pnl"] > 0 and cmap[c]["pnl"] <= 0]
    rescue = [c for c in both if bmap[c]["pnl"] <= 0 and cmap[c]["pnl"] > 0]

    def q(xs, p):
        return r(np.percentile(xs, p), 2) if xs else None

    return {
        "B_fills": len(bmap), "C_fills": len(cmap),
        "B_winners": len(bw), "kept_winners": len(keep_w),
        "winner_retention_pct": r(100 * len(keep_w) / max(len(bw), 1), 1),
        "winner_retention_sum_pct": r(sum(bmap[c]["pnl"] for c in keep_w), 3),
        "B_winners_sum_pct": r(sum(bmap[c]["pnl"] for c in bw), 3),
        "B_losers": len(bl), "removed_losers": len(drop_l),
        "loss_removal_pct": r(100 * len(drop_l) / max(len(bl), 1), 1),
        "B_losers_sum_pct": r(sum(bmap[c]["pnl"] for c in bl), 3),
        "removed_losers_sum_pct": r(sum(bmap[c]["pnl"] for c in drop_l), 3),
        "new_winners_not_in_B": len(new_w), "new_losers_not_in_B": len(new_l),
        "new_winners_sum_pct": r(sum(cmap[c]["pnl"] for c in new_w), 3),
        "new_losers_sum_pct": r(sum(cmap[c]["pnl"] for c in new_l), 3),
        "same_candidate_both": len(both),
        "same_candidate_delta_mean_pct": r(np.mean(d), 3) if d else None,
        "same_candidate_pnl_B": r(sum(bmap[c]["pnl"] for c in both), 3) if both else None,
        "same_candidate_pnl_C": r(sum(cmap[c]["pnl"] for c in both), 3) if both else None,
        "same_candidate_time_delay_median_min": q(dt, 50),
        "same_candidate_time_delay_p90_min": q(dt, 90),
        "same_candidate_price_delta_median_pct": q(dp, 50),
        "same_candidate_price_delta_p90_pct": q(dp, 90),
        "same_candidate_price_rose_gt_02pct": (sum(1 for x in dp if x > 0.2), len(dp)),
        "winner_flipped_to_loss": {"n": len(flipped), "sum_pct": r(sum(bmap[c]["pnl"] for c in flipped), 3)},
        "loser_rescued_to_win": {"n": len(rescue), "sum_pct": r(sum(cmap[c]["pnl"] for c in rescue), 3)},
    }


def candidate_level(cand, rname):
    """예산과 무관한 후보 단위 보존·제거 — 같은 후보의 B 손익과 C 규칙 상태를 짝짓는다."""
    base_ok = cand[cand["pnl_base"].notna()].copy()
    out = {"candidates": int(len(base_ok)), "no_r1_pnl": int(len(cand) - len(base_ok))}
    rows = []
    for x in base_ok.itertuples(index=False):
        rr = x.rules.get(rname) if isinstance(x.rules, dict) else None
        st = (rr or {}).get("state")
        pnl_c = (rr or {}).get("pnl")
        rows.append({"pnl_b": float(x.pnl_base), "state": st, "pnl_c": pnl_c})
    df = pd.DataFrame(rows)
    w = df[df.pnl_b > 0]
    l = df[df.pnl_b <= 0]
    w_fill = w[w.state == "filled"]
    w_keep = w_fill[w_fill.pnl_c > 0]
    l_fill = l[l.state == "filled"]
    out.update({
        "B_winners": int(len(w)), "B_winners_sum_pct": r(w.pnl_b.sum(), 3),
        "winner_filled": int(len(w_fill)), "winner_filled_and_positive": int(len(w_keep)),
        "winner_retention_pct": r(100 * len(w_keep) / max(len(w), 1), 1),
        "winner_retention_sum_pct": r(w_keep.pnl_c.sum(), 3),
        "B_losers": int(len(l)), "B_losers_sum_pct": r(l.pnl_b.sum(), 3),
        "loser_removed": int(len(l) - len(l_fill)),
        "loss_removal_pct": r(100 * (len(l) - len(l_fill)) / max(len(l), 1), 1),
        "loser_filled": int(len(l_fill)),
        "loser_filled_sum_pct": r(l_fill.pnl_c.sum(), 3),
        "state_counts": {k: int(v) for k, v in df.state.value_counts().items()},
        "not_traded_rule_pct": r(100 * (len(df) - int((df.state == "filled").sum())) / max(len(df), 1), 1),
    })
    return out


def event_shift(fillsB, fillsC, evw, cand_by_cid):
    """급등 사건 단위 — B만 포착(놓친 급등)·C만 포착·둘 다, 그리고 '대기 중 급등 시작' 건수."""
    def mapof(fs):
        by = {}
        for f in fs:
            by.setdefault(f["symbol"], []).append(int(f["entry_ep"]))
        return by
    bmap, cmap = mapof(fillsB), mapof(fillsC)

    def hit(by, sym, on):
        arr = by.get(sym, [])
        h = [x for x in arr if on - 3600 <= x <= on + LATE_SEC]
        return (min(h), min([x for x in h if x <= on], default=None)) if h else (None, None)

    cats = {"both": 0, "only_B": 0, "only_C": 0, "neither": 0}
    only_b_examples, only_c_examples, late_after_onset = [], [], 0
    both_delay = []
    for row in evw.itertuples(index=False):
        be, bpre = hit(bmap, row.symbol, row.onset_ep)
        ce, cpre = hit(cmap, row.symbol, row.onset_ep)
        if be and ce:
            cats["both"] += 1
            both_delay.append((ce - be) / 60.0)
            if bpre is not None and ce > row.onset_ep:
                late_after_onset += 1
        elif be and not ce:
            cats["only_B"] += 1
            if len(only_b_examples) < 12:
                only_b_examples.append({"symbol": row.symbol, "onset_ts": iso(row.onset_ep),
                                        "B_entry_ts": iso(be), "B_lead_min": r((row.onset_ep - bpre) / 60.0 if bpre else None, 1)})
        elif ce and not be:
            cats["only_C"] += 1
            if len(only_c_examples) < 12:
                only_c_examples.append({"symbol": row.symbol, "onset_ts": iso(row.onset_ep),
                                        "C_entry_ts": iso(ce), "C_lead_min": r((row.onset_ep - cpre) / 60.0 if cpre else None, 1)})
        else:
            cats["neither"] += 1
    return {"categories": cats, "only_B_examples": only_b_examples, "only_C_examples": only_c_examples,
            "late_after_onset_among_both": late_after_onset,
            "both_delay_median_min": r(np.median(both_delay), 1) if both_delay else None}


def main():
    cand = pd.read_pickle(os.path.join(OUT, "cand.pkl"))
    ev = pd.read_pickle(os.path.join(P89, "events.pkl"))
    ev["day"] = pd.to_datetime(ev.onset_ep + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d")
    evw = ev[(ev.day >= W0) & (ev.day < W1)].reset_index(drop=True)
    td = pd.read_pickle(os.path.join(P89, "trades.pkl"))
    g3 = td[(td.book == "GEN3") & td.day_kst.notna()].copy()
    g3["day"] = pd.to_datetime(g3["entry_ts_epoch"] + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d")
    g3w = g3[(g3.day >= W0) & (g3.day < W1)].copy()
    g3w["day_entry"] = g3w["day"]
    g3w["entry_ep"] = g3w["entry_ts_epoch"].astype("int64")
    g3w["pnl"] = g3w["pnl_pct"]

    by = {}
    for s, t in zip(g3["symbol"], g3["entry_ts_epoch"]):
        by.setdefault(s, []).append(int(t))
    evw["cap_gen3"] = [any(o - 3600 <= t <= o + LATE_SEC for t in by.get(s, []))
                       for s, o in zip(evw.symbol, evw.onset_ep)]
    ev_missed = evw[~evw.cap_gen3].reset_index(drop=True)

    # ── 팔 A: GEN3
    rowsA = [{"symbol": x["symbol"], "entry_ep": int(x["entry_ts_epoch"]),
              "entry_px": r(x.get("entry_px"), 8),
              "t_eval": int(x["decision_epoch"]) if pd.notna(x["decision_epoch"]) else int(x["signal_bar_epoch"]),
              "day_entry": x["day"], "pnl": float(x["pnl_pct"]), "cid": None}
             for _, x in g3w.iterrows()]
    selA, _ = take(rowsA)
    fillsA = [rowsA[i] for i in selA]

    # ── 팔 B: EARLY_CAPTURE_R1
    rowsB = []
    for i, x in cand.iterrows():
        if x["status"] != "ok" or x["entry_ep_base"] is None or int(x["entry_ep_base"]) < 0:
            continue
        if x["pnl_base"] is None or (isinstance(x["pnl_base"], float) and np.isnan(x["pnl_base"])):
            continue
        rowsB.append({"ref": i, "cid": x["cid"], "symbol": x["symbol"], "entry_ep": int(x["entry_ep_base"]),
                      "entry_px": r(x.get("entry_px_base"), 8),
                      "t_eval": int(x["ep"]), "day_entry": iso(int(x["entry_ep_base"]))[:10],
                      "pnl": float(x["pnl_base"])})
    selB, reasonB = take(rowsB)
    fillsB = [rowsB[i] for i in selB]

    variant_names = sorted({k for x in cand["rules"] for k in x})
    C = {}
    for vname in variant_names:
        rowsC, states = [], {}
        for i, x in cand.iterrows():
            rr = x["rules"].get(vname) if isinstance(x["rules"], dict) else None
            st = (rr or {}).get("state")
            states[st] = states.get(st, 0) + 1
            if st != "filled" or rr.get("pnl") is None:
                continue
            e_ep = int(rr["entry_ep"])
            rowsC.append({"ref": i, "cid": x["cid"], "symbol": x["symbol"], "entry_ep": e_ep,
                          "entry_px": r(rr.get("entry_px"), 8),
                          "t_eval": int(rr["t_eval"]), "day_entry": iso(e_ep)[:10],
                          "pnl": float(rr["pnl"]), "confirm_bars": rr.get("confirm_bars"),
                          "delay_min": rr.get("delay_min"), "sig_ep": int(x["ep"])})
        selC, reasonC = take(rowsC)
        fillsC = [rowsC[i] for i in selC]
        blk = {
            "all": block(fillsC, len(cand), evw, ev_missed),
            "dev": block(fillsC, None, evw[evw.day < DEV_END], ev_missed[ev_missed.day < DEV_END],
                         lambda f: f["day_entry"] < DEV_END),
            "test": block(fillsC, None, evw[evw.day >= DEV_END], ev_missed[ev_missed.day >= DEV_END],
                          lambda f: f["day_entry"] >= DEV_END),
            "states": states,
            "tradable_before_budget": len(rowsC),
            "delay_median_min": r(np.median([f["delay_min"] for f in rowsC]), 2) if rowsC else None,
            "delay_p90_min": r(np.percentile([f["delay_min"] for f in rowsC], 90), 1) if rowsC else None,
            "reasons": {k: sum(1 for v in reasonC.values() if v == k) for k in set(reasonC.values())},
            "matchup_vs_B": matchup(fillsB, fillsC),
            "candidate_level_vs_B": candidate_level(cand, vname),
            "event_shift_vs_B": event_shift(fillsB, fillsC, evw, None),
        }
        C[vname] = blk

    out = {
        "meta": {"window": [W0, W1], "dev": "2026-11-20~23", "test": "2026-11-24~26",
                 "budget_per_day": BUDGET, "cooldown_min": COOLDOWN, "hold_min": HOLD,
                 "cost_roundtrip_pct": 0.1999, "candidates_r1": int(len(cand)),
                 "events_in_window": int(len(evw)), "events_missed_gen3": int(len(ev_missed)),
                 "gen3_ledger_rows": int(len(g3w)),
                 "pnl_source": "arm B = 현재 1분봉 DB 재계산(120분 청산), pool.pnl 은 빌드 시점 스냅샷",
                 "source": "upbit_1m.db(read-only) · p90 pool.pkl · p89 events.pkl / trades.pkl",
                 "causality": "신호봉 t 는 t+60+arr_max60(창 최대 도착지연) 이후에만 알 수 있음; "
                              "회복 확인봉은 bar_receipts 수신시각 이후; 진입은 그 뒤 첫 봉 시가",
                 "expected_upside": "세 팔 모두 판단 시점 예상 상승폭 산출기가 없어 미측정(0 으로 계상하지 않음)"},
        "bars_validation": json.load(open(os.path.join(OUT, "bars_val.json"))),
        "arms": {
            "GEN3": {"all": block(fillsA, len(g3w), evw, ev_missed),
                     "dev": block(fillsA, None, evw[evw.day < DEV_END], ev_missed[ev_missed.day < DEV_END],
                                  lambda f: f["day_entry"] < DEV_END),
                     "test": block(fillsA, None, evw[evw.day >= DEV_END], ev_missed[ev_missed.day >= DEV_END],
                                   lambda f: f["day_entry"] >= DEV_END),
                     "candidates_denominator": "GEN3 장부 신호 전체(%d) — 후보 정의가 달라 R1 과 분모 비교는 별도 표기" % len(g3w)},
            "EARLY_CAPTURE_R1": {"all": block(fillsB, len(cand), evw, ev_missed),
                                 "dev": block(fillsB, None, evw[evw.day < DEV_END], ev_missed[ev_missed.day < DEV_END],
                                              lambda f: f["day_entry"] < DEV_END),
                                 "test": block(fillsB, None, evw[evw.day >= DEV_END],
                                               ev_missed[ev_missed.day >= DEV_END],
                                               lambda f: f["day_entry"] >= DEV_END),
                                 "candidates_denominator": int(len(cand))},
        },
        "variants": C,
    }
    json.dump(out, open(os.path.join(OUT, "sim_all.json"), "w"), ensure_ascii=False, indent=1)

    log("%-14s %4s %8s %8s %9s %6s %6s %8s %8s" % ("arm", "n", "mean", "sum", "net/cand", "PF", "cap", "cap/100", "lead"))
    for k in ("GEN3", "EARLY_CAPTURE_R1"):
        b = out["arms"][k]["all"]
        log("%-14s %4d %8s %8s %9s %6s %6s %8s %8s" % (k, b["n"], b["mean_pct"], b["sum_pct"],
                                                       b["net_per_candidate_pct"], b["pf"],
                                                       b["capture"]["captured"],
                                                       b["capture"]["capture_per_100_entries"],
                                                       b["capture"]["lead_median_min"]))
    for k, v in sorted(C.items(), key=lambda kv: -(kv[1]["all"].get("net_per_candidate_pct") or -9)):
        b, d, t = v["all"], v["dev"], v["test"]
        log("%-14s %4d %8s %8s %9s %6s %6s %8s %8s | dev %s(n%d) test %s(n%d)" % (
            k, b["n"], b["mean_pct"], b["sum_pct"], b["net_per_candidate_pct"], b["pf"],
            b["capture"]["captured"], b["capture"]["capture_per_100_entries"],
            b["capture"]["lead_median_min"], d["mean_pct"], d["n"], t["mean_pct"], t["n"]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
