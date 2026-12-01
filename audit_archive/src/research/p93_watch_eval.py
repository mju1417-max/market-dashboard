#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""DDEV-20261127-02 2단계 — 기존 방식 vs 관찰목록 재평가 비교 평가 (읽기 전용).

팔(arm)
  A_POSTHOC        기존: timely 후보를 하루 20건 사후 상위(점수=R1)
  A_SEQ            기존: 후보 도착 회차에 실시간 선택(score>=theta_A, DEV 보정)
  B_POSTHOC        관찰목록 TTL 480분 재평가, 사후 상위 20건(점수=15분 수익률)
  B_SEQ            관찰목록 재평가, 실시간 순차(theta_B, DEV 보정)
  B_POSTHOC_TTL180 TTL 180분 민감도(사후)
  B_TIMELY_POSTHOC timely 후보로만 만든 목록(동일 코호트 대조, 사후)
  B_TIMELY_SEQ     같은 목록의 실시간 순차

지표: 고유 급등 포착(진입/알림 기준) · 포착 시점 3구간 · 339건 신규 포착 · 추가 오탐 ·
      체결당 손익 + 95% CI · 진입 가능 시각 대조 · 날짜별 짝 비교 · 사전 고정 결정 게이트.

읽기 전용: research/.p93_watch/*.pkl. 쓰기: research/.p93_watch/eval.json
사용: python3 research/p93_watch_eval.py
"""
from __future__ import annotations

import json
import os
import random
import sys
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
R = os.path.join(WS, "research")
OUT = os.path.join(R, ".p93_watch")
P92 = os.path.join(R, ".p92_rank")
P89 = os.path.join(R, ".p89_p1")
KST = timezone(timedelta(hours=9))
SPEC = json.load(open(os.path.join(OUT, "spec.json"), encoding="utf-8"))
W0, W1 = SPEC["data"]["window_kst"]
DEV = SPEC["data"]["dev_days"]
TEST = SPEC["data"]["test_days"]
BUDGET = SPEC["alert_budget"]["per_day"]
COOLDOWN = 30 * 60
LATE = 300
CAP_PRE = 3600
TTL_P = SPEC["watch_entry"]["ttl_min_primary"] * 60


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
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M")


def stats(pnls, seed=93, boot=1500):
    xs = [float(x) for x in pnls if x is not None and not (isinstance(x, float) and np.isnan(x))]
    n = len(xs)
    if not n:
        return {"n": 0}
    w = sum(1 for x in xs if x > 0)
    g = sum(x for x in xs if x > 0)
    l = -sum(x for x in xs if x <= 0)
    rnd = random.Random(seed)
    ci = [None, None]
    if n >= 10:
        arr = np.array(xs, dtype="float64")
        ms = []
        for _ in range(boot):
            ms.append(float(arr[np.random.RandomState(rnd.randrange(1 << 30)).randint(0, n, n)].mean()))
        ms.sort()
        ci = [r(ms[int(0.025 * len(ms))], 4), r(ms[int(0.975 * len(ms)) - 1], 4)]
    return {"n": n, "wins": w, "win_rate_pct": r(100 * w / n, 2), "mean_pct": r(np.mean(xs)),
            "median_pct": r(np.median(xs)), "sum_pct": r(sum(xs), 2), "pf": (r(g / l, 3) if l else None),
            "ci95": ci, "includes_zero": (bool(ci[0] <= 0 <= ci[1]) if ci[0] is not None else None),
            "excl_top1": r(np.mean(sorted(xs, reverse=True)[1:])) if n > 1 else None}


def take_daily(df, budget=BUDGET, cooldown=COOLDOWN, time_col="alert_ep"):
    """하루 예산·종목 쿨다운 — 점수 내림차순."""
    sel = []
    if not len(df):
        return df.iloc[[]]
    for day, g in df.groupby("day"):
        filled, last = 0, {}
        for i, row in g.sort_values(["score", time_col], ascending=[False, True],
                                    kind="mergesort").iterrows():
            if filled >= budget:
                break
            sym, t = row["symbol"], int(row[time_col])
            if sym in last and t - last[sym] < cooldown:
                continue
            last[sym] = t
            filled += 1
            sel.append(i)
    return df.loc[sel]


def take_seq(df, theta, budget=BUDGET, cooldown=COOLDOWN, time_col="alert_ep"):
    """실시간 순차 — 도착 순서대로 score>=theta 이고 그날 예산이 남았을 때만."""
    sel = []
    if not len(df):
        return df.iloc[[]]
    for day, g in df.groupby("day"):
        filled, last = 0, {}
        for i, row in g.sort_values(time_col, kind="mergesort").iterrows():
            if filled >= budget:
                break
            if row["score"] < theta:
                continue
            sym, t = row["symbol"], int(row[time_col])
            if sym in last and t - last[sym] < cooldown:
                continue
            last[sym] = t
            filled += 1
            sel.append(i)
    return df.loc[sel]


def theta_for(df, days):
    """DEV 에서 '하루 평균 20건'이 되는 점수 문턱(전체 점수 내림차순 60번째)."""
    d = df[df.day.isin(days)]
    v = np.sort(d["score"].to_numpy(dtype="float64"))[::-1]
    k = BUDGET * len(days)
    if len(v) <= k:
        return 0.0
    return float(v[k - 1])


def capture(sel, events, key="entry_ep"):
    by = {}
    for sym, t in zip(sel["symbol"], sel[key]):
        if t is None or (isinstance(t, float) and np.isnan(t)):
            continue
        by.setdefault(sym, []).append(int(t))
    hits = {}
    for row in events.itertuples(index=False):
        arr = by.get(row.symbol, [])
        h = [x for x in arr if row.onset_ep - CAP_PRE <= x <= row.onset_ep + LATE]
        if h:
            hits[(row.symbol, int(row.onset_ep))] = min(h)
    n = int(len(events))
    leads = [ (int(k[1]) - v) / 60.0 for k, v in hits.items() if v <= k[1]]
    return {"events": n, "captured": len(hits), "recall_pct": r(100 * len(hits) / max(n, 1), 2),
            "lead_median_min": r(np.median(leads), 1) if leads else None,
            "lead_n": len(leads)}, hits


def buckets(hits, events):
    """포착 시점 3구간 — 알림(=진입)이 onset 앞/뒤 어디인가."""
    out = {"pre_onset": 0, "onset_0_5min": 0, "post_5min": 0}
    for (sym, on), t in hits.items():
        d = t - on
        if d < 0:
            out["pre_onset"] += 1
        elif d <= LATE:
            out["onset_0_5min"] += 1
        else:
            out["post_5min"] += 1
    out["share_pct"] = {k: r(100.0 * v / max(len(hits), 1), 1) for k, v in out.items() if k != "share_pct"}
    return out


def false_alarms(sel, events):
    """알림 중 어떤 사건의 포착 창에도 들지 않는 알림 = 오탐."""
    by = {}
    for row in events.itertuples(index=False):
        by.setdefault(row.symbol, []).append(int(row.onset_ep))
    fa = []
    for i, row in sel.iterrows():
        t = int(row["entry_ep"]) if row["entry_ep"] and row["entry_ep"] > 0 else None
        if t is None:
            fa.append(i)
            continue
        ok = any(on - CAP_PRE <= t <= on + LATE for on in by.get(row["symbol"], []))
        if not ok:
            fa.append(i)
    sub = sel.loc[fa]
    return {"n": int(len(sub)), "share_pct": r(100.0 * len(sub) / max(len(sel), 1), 1),
            "mean_pnl_pct": r(sub["pnl"].dropna().mean()) if len(sub) else None,
            "fills": int((sub["fill"] == "filled").sum()) if "fill" in sub else int(sub["pnl"].notna().sum()),
            "example_idx": [int(x) for x in fa[:5]]}


def arm_summary(sel, events, n_events, subset339, a_post_hits, name):
    cp_e, hits_e = capture(sel, events, "entry_ep")
    cp_a, hits_a = capture(sel, events, "alert_ep")
    pnl = sel["pnl"].dropna().tolist()
    st = stats(pnl)
    fa = false_alarms(sel, events)
    new339 = [k for k in hits_e if k in subset339 and k not in a_post_hits]
    extra = {
        name: {
            "alerts": int(len(sel)), "alerts_per_day": r(len(sel) / max(sel.day.nunique(), 1), 2),
            "fills": int(sel["pnl"].notna().sum()),
            "fill_rate_pct": r(100.0 * sel["pnl"].notna().mean(), 1) if len(sel) else None,
            "fillable_alerts_pct": r(100.0 * sel["fillable"].mean(), 2) if len(sel) else None,
            "capture_by_entry": cp_e, "capture_by_alert": cp_a["captured"],
            "timing_buckets": buckets(hits_e, events),
            "new_capture_339": len(new339), "new_capture_339_events": [{"symbol": s, "onset": iso(o)} for s, o in new339[:12]],
            "false_alarms": fa,
            "pnl": st, "sum_pnl_pct": st.get("sum_pct"),
            "median_entry_delay_min": r(sel["entry_delay_min"].median(), 2) if len(sel) else None,
            "median_decision_delay_sec": (r(sel["decision_delay_sec"].median(), 1)
                                          if "decision_delay_sec" in sel and sel["decision_delay_sec"].notna().any() else None),
            "by_day": {d: {"alerts": int(len(g)), "sum_pnl_pct": r(g["pnl"].fillna(0).sum(), 2)}
                       for d, g in sel.groupby("day")},
        }
    }
    # 날짜별 포착 사건 키(짝 비교용)
    extra[name]["per_day_hits"] = {}
    for d in sorted(set(events.day.unique())):
        extra[name]["per_day_hits"][d] = sorted([f"{k[0]}@{iso(k[1])}"
                                                 for k in hits_e
                                                 if iso(k[1])[:10] == d])
    return extra[name]


def main():
    a = pd.read_pickle(os.path.join(OUT, "a_alerts.pkl"))
    w = pd.read_pickle(os.path.join(OUT, "watch_alerts.pkl"))
    w["alert_ep"] = w["round_ep"].astype("int64")
    ev = pd.read_pickle(os.path.join(P89, "events.pkl"))
    ev = ev.assign(day=pd.to_datetime(ev.onset_ep + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d"))
    ev = ev[(ev.day >= W0) & (ev.day < W1)].drop_duplicates(["symbol", "onset_ep"]).reset_index(drop=True)
    n_ev = int(len(ev))
    log("events", n_ev, "a rows", len(a), "w rows", len(w))

    # ── 339 집합 (p92 decompose 와 같은 정의)
    cand = pd.read_pickle(os.path.join(P92, "cand.pkl"))
    cand = cand[(cand.day >= W0) & (cand.day < W1)]
    cby = {}
    for x in cand.itertuples(index=False):
        cby.setdefault(x.symbol, []).append(int(x.ep))
    sub339 = []
    for row in ev.itertuples(index=False):
        on = int(row.onset_ep)
        if [e for e in cby.get(row.symbol, []) if on - CAP_PRE <= e <= on - 60]:
            continue
        dayc = [e for e in cby.get(row.symbol, []) if ((e + 9 * 3600) // 86400) == ((on + 9 * 3600) // 86400)]
        if not dayc or all(e > on for e in dayc):
            continue
        sub339.append((row.symbol, on))
    subset339 = set(sub339)
    log("subset339", len(subset339))

    arms = {}
    # A_POSTHOC = p92 R1_BASE 와 같은 선택(사후 상위 20)
    a_post = take_daily(a, time_col="entry_ep")
    a_post_hits = capture(a_post, ev)[1]
    arms["A_POSTHOC"] = arm_summary(a_post, ev, n_ev, subset339, a_post_hits, "A_POSTHOC")

    theta_a = theta_for(a, DEV)
    a_seq = take_seq(a, theta_a, time_col="entry_ep")
    arms["A_SEQ"] = arm_summary(a_seq, ev, n_ev, subset339, a_post_hits, "A_SEQ")

    w480 = w[w.tone == "ttl480"].copy()
    b_post = take_daily(w480)
    arms["B_POSTHOC"] = arm_summary(b_post, ev, n_ev, subset339, a_post_hits, "B_POSTHOC")
    theta_b = theta_for(w480, DEV)
    b_seq = take_seq(w480, theta_b)
    arms["B_SEQ"] = arm_summary(b_seq, ev, n_ev, subset339, a_post_hits, "B_SEQ")

    w180 = w[w.tone == "ttl180"].copy()
    arms["B_POSTHOC_TTL180"] = arm_summary(take_daily(w180), ev, n_ev, subset339, a_post_hits, "B_POSTHOC_TTL180")
    wt = w[w.tone == "ttl480_timely"].copy()
    arms["B_TIMELY_POSTHOC"] = arm_summary(take_daily(wt), ev, n_ev, subset339, a_post_hits, "B_TIMELY_POSTHOC")
    theta_t = theta_for(wt, DEV)
    arms["B_TIMELY_SEQ"] = arm_summary(take_seq(wt, theta_t), ev, n_ev, subset339, a_post_hits, "B_TIMELY_SEQ")

    # ── DEV / TEST 분리
    def split(sel):
        return {p: arm_summary(sel[sel.day.isin(d)], ev[ev.day.isin(d)], int(len(ev[ev.day.isin(d)])),
                               subset339, a_post_hits, p) for p, d in (("dev", DEV), ("test", TEST))}

    split_res = {"A_POSTHOC": split(a_post), "A_SEQ": split(a_seq), "B_POSTHOC": split(b_post),
                 "B_SEQ": split(b_seq), "B_POSTHOC_TTL180": split(take_daily(w180)),
                 "B_TIMELY_POSTHOC": split(take_daily(wt)), "B_TIMELY_SEQ": split(take_seq(wt, theta_t))}

    # ── 날짜별 짝 비교(포착 건수·합계 손익)
    def paired(x, y):
        out = {}
        for nm, s1, s2 in (("B_POSTHOC_minus_A_POSTHOC", b_post, a_post),
                           ("B_SEQ_minus_A_SEQ", b_seq, a_seq),
                           ("B_TIMELY_POSTHOC_minus_A_POSTHOC", take_daily(wt), a_post)):
            rows = []
            for d in sorted(set(ev.day.unique())):
                e1, e2 = s1[s1.day == d], s2[s2.day == d]
                evd = ev[ev.day == d]
                c1 = capture(e1, evd)[0]["captured"]
                c2 = capture(e2, evd)[0]["captured"]
                rows.append({"day": d, "captures_x": c1, "captures_y": c2, "diff": c1 - c2,
                             "sum_pnl_x": r(e1["pnl"].fillna(0).sum(), 2),
                             "sum_pnl_y": r(e2["pnl"].fillna(0).sum(), 2),
                             "sum_pnl_diff": r(e1["pnl"].fillna(0).sum() - e2["pnl"].fillna(0).sum(), 2)})
            dif = np.array([x["diff"] for x in rows], dtype="float64")
            rnd = random.Random(7)
            bs = []
            for _ in range(2000):
                bs.append(float(dif[np.random.RandomState(rnd.randrange(1 << 30)).randint(0, len(dif), len(dif))].mean()))
            bs.sort()
            out[nm] = {"per_day": rows, "mean_diff": r(float(dif.mean()), 3),
                       "ci95": [r(bs[int(0.025 * len(bs))], 3), r(bs[int(0.975 * len(bs)) - 1], 3)],
                       "days_positive": int((dif > 0).sum()), "days_negative": int((dif < 0).sum()),
                       "sum_pnl_diff_mean": r(np.mean([x["sum_pnl_diff"] for x in rows]), 2)}
        return out

    paired_res = paired(a_post, b_post)

    # ── 진입 가능 시각 대조(관찰목록 알림)
    def timing_audit(sel):
        if not len(sel):
            return {}
        d = sel.dropna(subset=["first_receipt_ep"])
        return {
            "n": int(len(d)),
            "receipt_to_decision_sec": {"median": r(d.decision_delay_sec.median(), 1),
                                        "p90": r(d.decision_delay_sec.quantile(0.9), 1),
                                        "max": r(d.decision_delay_sec.max(), 1)},
            "bar_delay_sec": {"median": r(d.bar_delay_sec.median(), 1),
                              "p90": r(d.bar_delay_sec.quantile(0.9), 1)},
            "decision_to_entry_min": {"median": r(d.entry_delay_min.median(), 2),
                                      "p90": r(d.entry_delay_min.quantile(0.9), 2)},
            "entry_gap_pct": {"median": r(d.entry_gap_pct.median(), 3),
                              "p90": r(d.entry_gap_pct.quantile(0.9), 3)},
            "within_5min_of_receipt_pct": r(100.0 * ((d.decision_delay_sec + d.entry_delay_min * 60) <= 300).mean(), 1),
        }

    # ── 결정 게이트(사전 고정)
    test_ap = split_res["A_POSTHOC"]["test"]["capture_by_entry"]["recall_pct"]
    test_bp = split_res["B_POSTHOC"]["test"]["capture_by_entry"]["recall_pct"]
    test_as = split_res["A_SEQ"]["test"]["capture_by_entry"]["recall_pct"]
    test_bs = split_res["B_SEQ"]["test"]["capture_by_entry"]["recall_pct"]
    ci_lo = paired_res["B_POSTHOC_minus_A_POSTHOC"]["ci95"][0]
    fa_b = split_res["B_POSTHOC"]["test"]["false_alarms"]["mean_pnl_pct"]
    fa_a = split_res["A_POSTHOC"]["test"]["false_alarms"]["mean_pnl_pct"]
    gate_checks = {
        "test_recall_B_posthoc_gt_A_posthoc": {"b": test_bp, "a": test_ap, "pass": bool(test_bp is not None and test_ap is not None and test_bp > test_ap)},
        "test_recall_B_seq_ge_A_seq": {"b": test_bs, "a": test_as, "pass": bool(test_bs is not None and test_as is not None and test_bs >= test_as)},
        "paired_capture_diff_ci_lower_ge_0": {"ci95": paired_res["B_POSTHOC_minus_A_POSTHOC"]["ci95"], "pass": bool(ci_lo is not None and ci_lo >= 0)},
        "false_alarm_pnl_B_ge_A": {"b": fa_b, "a": fa_a, "pass": bool(fa_b is not None and fa_a is not None and fa_b >= fa_a)},
    }
    all_pass = all(v["pass"] for v in gate_checks.values())
    gate = {"checks": gate_checks, "all_pass": bool(all_pass),
            "decision": ("ADOPT_SHADOW" if all_pass else "HOLD"),
            "rule": SPEC["decision_gate"]["shadow_connect_if"]}

    doc = {
        "task_id": "DDEV-20261127-02",
        "generated_at_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "spec_id": SPEC["spec_id"], "window": [W0, W1], "dev": DEV, "test": TEST,
        "budget_per_day": BUDGET, "cooldown_min": 30, "capture_window": "진입이 onset-60분 ~ onset+5분",
        "events": n_ev, "subset339": len(subset339),
        "thresholds": {"theta_A": r(theta_a, 4), "theta_B": r(theta_b, 4), "theta_timely": r(theta_t, 4)},
        "cohorts": {"a_rows": int(len(a)), "watch_rows": {t: int((w.tone == t).sum()) for t in w.tone.unique()},
                    "watch_alerts_per_day": {t: r((w.tone == t).sum() / 6.0, 1) for t in w.tone.unique()}},
        "arms": arms, "split": split_res, "paired": paired_res,
        "timing_audit": {"B_POSTHOC": timing_audit(b_post), "B_SEQ": timing_audit(b_seq),
                         "B_TIMELY_POSTHOC": timing_audit(take_daily(wt))},
        "gate": gate,
        "notes": [
            "A 는 p92 와 같은 진입(정보 도착 뒤 첫 봉 시가)을, B 는 회차 R 이후 첫 봉 시가를 쓴다 — B 는 5분 회차 지연을 그대로 부담한다.",
            "B 는 후보 만료를 TTL 480분으로 늘린 대신 트리거(5분 +0.5% & 15분 +0.75%)로 '지금 시작하는가'를 본다. 후보 자체를 다시 사는 것이 아니다.",
            "포착 정의(진입이 onset-60~+5분)는 p92 와 동일하다. 339 집합도 같은 정의로 다시 계산했다.",
        ],
    }

    # ── 교차 분석: 포착 상한(탐지) vs 예산, 무작위 기대, 겹침
    def hit_set(df, key="entry_ep"):
        by = {}
        for sym, t in zip(df["symbol"], df[key]):
            if t is None or (isinstance(t, float) and np.isnan(t)):
                continue
            by.setdefault(sym, []).append(int(t))
        hits = {}
        for row in ev.itertuples(index=False):
            arr = by.get(row.symbol, [])
            h = [x for x in arr if row.onset_ep - CAP_PRE <= x <= row.onset_ep + LATE]
            if h:
                hits[(row.symbol, int(row.onset_ep))] = min(h)
        return hits

    ceil_a_map = hit_set(a)
    ceil_b_map = hit_set(w480)
    ceil_a, ceil_b, ceil_b180 = set(ceil_a_map), set(ceil_b_map), set(hit_set(w180))
    ha = set(a_post_hits)
    hb_map = capture(b_post, ev)[1]
    hb = set(hb_map)
    cross = {
        "ceiling": {"A_timely_candidates": len(ceil_a), "B_ttl480_triggers": len(ceil_b),
                    "B_ttl180_triggers": len(ceil_b180), "events": n_ev,
                    "A_ceiling_pct": r(100 * len(ceil_a) / n_ev, 2), "B_ceiling_pct": r(100 * len(ceil_b) / n_ev, 2),
                    "ceiling_gain_events": len(ceil_b) - len(ceil_a),
                    "of339_reachable": {"A": len(ceil_a & subset339), "B": len(ceil_b & subset339),
                                        "B_ttl180": len(ceil_b180 & subset339), "total": len(subset339)}},
        "random_expectation": {
            "A": {"pool": int(len(a)), "ceiling": len(ceil_a), "alerts": int(len(a_post)),
                  "expected_captures": r(len(ceil_a) * len(a_post) / max(len(a), 1), 2)},
            "B": {"pool": int(len(w480)), "ceiling": len(ceil_b), "alerts": int(len(b_post)),
                  "expected_captures": r(len(ceil_b) * len(b_post) / max(len(w480), 1), 2)},
            "note": "트리거/후보를 무작위로 같은 예산만큼 골랐을 때의 기대 포착 수(초기하 근사). 선택 규칙의 부가가치를 보는 기준."},
        "overlap": {"both": len(ha & hb), "A_only": len(ha - hb), "B_only": len(hb - ha),
                    "A_only_reachable_by_B": len((ha - hb) & set(ceil_b)),
                    "A_only_never_triggered_by_B": len((ha - hb) - set(ceil_b)),
                    "B_only_events": [{"symbol": s, "onset": iso(o), "lead_min": r((o - hb_map[(s, o)]) / 60.0, 1)}
                                      for s, o in sorted(hb - ha)][:12]},
        "new_capture_339_detail": [
            {"symbol": s, "onset": iso(o), "lead_min": r((o - ceil_b_map[(s, o)]) / 60.0, 1),
             "selected": bool((s, o) in hb),
             "pnl_pct": r(float(b_post[(b_post.symbol == s) & (b_post.entry_ep >= o - CAP_PRE)
                                     & (b_post.entry_ep <= o + LATE)]["pnl"].iloc[0]), 4)
             if len(b_post[(b_post.symbol == s) & (b_post.entry_ep >= o - CAP_PRE) & (b_post.entry_ep <= o + LATE)]) else None}
            for s, o in sorted(set(ceil_b) & subset339)][:20],
    }
    doc["cross"] = cross
    doc["examples"] = [
        {"symbol": x["symbol"], "first_receipt": iso(x["first_receipt_ep"]) if x.get("first_receipt_ep") else None,
         "decision_round": iso(x["round_ep"]), "mock_alert": iso(x["round_ep"]),
         "entry_possible": iso(x["entry_ep"]), "bar_delay_sec": x.get("bar_delay_sec"),
         "decision_delay_sec": x.get("decision_delay_sec"), "entry_gap_pct": x.get("entry_gap_pct"),
         "pnl_pct": x.get("pnl")}
        for x in b_post.sort_values("round_ep").tail(6).to_dict("records")]
    p = os.path.join(OUT, "eval.json")
    json.dump(doc, open(p, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=str)
    print(json.dumps({"ok": True, "out": p,
                      "recall@entry": {k: v["capture_by_entry"]["recall_pct"] for k, v in arms.items()},
                      "captured": {k: v["capture_by_entry"]["captured"] for k, v in arms.items()},
                      "alerts/day": {k: v["alerts_per_day"] for k, v in arms.items()},
                      "mean_pnl": {k: v["pnl"]["mean_pct"] for k, v in arms.items()},
                      "new339": {k: v["new_capture_339"] for k, v in arms.items()},
                      "false_alarms": {k: v["false_alarms"]["n"] for k, v in arms.items()},
                      "gate": gate["decision"], "checks": {k: v["pass"] for k, v in gate_checks.items()}},
                     ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
