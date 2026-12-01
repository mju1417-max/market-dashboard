#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""92차 DDEV-20261127-03 2단계 — 기존 단독 vs 관찰목록 단독 vs 혼합(회차 경쟁) 평가.

팔(arm) — 규칙은 `research/.p94_mix/spec.json` 에 결과 전에 고정했다.
  A_SEQ   기존 단독·실시간 순차 (timely 후보, score=R1_BASE, 정보 도착 뒤 첫 봉 진입)
  B_SEQ   관찰목록 단독·실시간 순차 (TTL480 트리거, score=15분 수익률)
  C_GAPRS 혼합·회차 경쟁 (A∪B, score=갭+상대강도, 진입=회차 이후 첫 봉)
  C_LGBM  혼합·회차 경쟁 (A∪B, score=동결 LightGBM 확률)
  C_R1    혼합·회차 경쟁 (A∪B, score=R1_BASE — 통제)

산출(진단): 새로 잡은 사건 · 밀려난 기존 포착 · 사용하지 못한 알림 슬롯 · 비용 차감 손익 ·
오탐 · 회차 경쟁 승자 분포 · 포착 시점 3구간 · 진입 지연/갭.

읽기 전용: research/.p94_mix/*.pkl · .p93_watch/*.pkl · .p89_p1/events.pkl. 쓰기: research/.p94_mix/eval.json
사용: python3 research/p94_mix_eval.py [--tag diag]
"""
from __future__ import annotations

import argparse
import json
import os
import random
import sys
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
R = os.path.join(WS, "research")
OUT = os.path.join(R, ".p94_mix")
P93 = os.path.join(R, ".p93_watch")
P89 = os.path.join(R, ".p89_p1")
KST = timezone(timedelta(hours=9))
CAP_PRE = 3600
LATE = 300
COOLDOWN = 30 * 60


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


def stats(pnls, seed=94, boot=1500):
    xs = [float(x) for x in pnls if x is not None and not (isinstance(x, float) and np.isnan(x))]
    n = len(xs)
    if not n:
        return {"n": 0}
    g = sum(x for x in xs if x > 0)
    l = -sum(x for x in xs if x <= 0)
    ci = [None, None]
    if n >= 10:
        arr = np.array(xs)
        rnd = random.Random(seed)
        ms = sorted(float(arr[np.random.RandomState(rnd.randrange(1 << 30)).randint(0, n, n)].mean())
                    for _ in range(boot))
        ci = [r(ms[int(0.025 * len(ms))], 4), r(ms[int(0.975 * len(ms)) - 1], 4)]
    srt = sorted(xs, reverse=True)
    return {"n": n, "wins": sum(1 for x in xs if x > 0), "win_rate_pct": r(100 * sum(1 for x in xs if x > 0) / n, 2),
            "mean_pct": r(np.mean(xs)), "median_pct": r(np.median(xs)), "sum_pct": r(sum(xs), 2),
            "pf": (r(g / l, 3) if l else None), "ci95": ci,
            "includes_zero": (bool(ci[0] <= 0 <= ci[1]) if ci[0] is not None else None),
            "excl_top1": r(np.mean(srt[1:])) if n > 1 else None,
            "excl_top3": r(np.mean(srt[3:])) if n > 3 else None}


def theta_for(scores, days_mask, budget=20, days=3):
    v = np.sort(np.asarray(scores)[days_mask])[::-1]
    k = budget * days
    return float(v[k - 1]) if len(v) > k else (float(v[-1]) if len(v) else 0.0)


def capture(sel, ev):
    by = {}
    for sym, t in zip(sel["symbol"], sel["entry_ep"]):
        if t is None or (isinstance(t, float) and np.isnan(t)) or int(t) <= 0:
            continue
        by.setdefault(sym, []).append(int(t))
    hits, alert_hits = {}, {}
    for row in ev.itertuples(index=False):
        arr = by.get(row.symbol, [])
        h = [x for x in arr if row.onset_ep - CAP_PRE <= x <= row.onset_ep + LATE]
        if h:
            hits[(row.symbol, int(row.onset_ep))] = min(h)
    n = max(len(ev), 1)
    leads = [(k[1] - v) / 60.0 for k, v in hits.items() if v <= k[1]]
    return dict(events=int(len(ev)), captured=len(hits), recall_pct=r(100 * len(hits) / n, 2),
                lead_median_min=r(np.median(leads), 1) if leads else None), hits


def buckets(hits):
    out = {"pre_onset": 0, "onset_0_5min": 0, "post_5min": 0}
    for (sym, on), t in hits.items():
        d = t - on
        out["pre_onset" if d < 0 else ("onset_0_5min" if d <= LATE else "post_5min")] += 1
    out["share_pct"] = {k: r(100.0 * v / max(len(hits), 1), 1) for k, v in out.items() if k != "share_pct"}
    return out


def false_alarms(sel, ev):
    by = {}
    for row in ev.itertuples(index=False):
        by.setdefault(row.symbol, []).append(int(row.onset_ep))
    fa = []
    for i, row in sel.iterrows():
        t = int(row["entry_ep"]) if row["entry_ep"] and row["entry_ep"] > 0 else None
        if t is None or not any(on - CAP_PRE <= t <= on + LATE for on in by.get(row["symbol"], [])):
            fa.append(i)
    sub = sel.loc[fa]
    return dict(n=int(len(sub)), share_pct=r(100.0 * len(sub) / max(len(sel), 1), 1),
                mean_pnl_pct=r(sub["pnl"].dropna().mean()) if len(sub) else None)


def arm_block(sel, ev, name, day_list, a_hits=None):
    cp, hits = capture(sel, ev)
    return {name: dict(
        alerts=int(len(sel)), alerts_per_day=r(len(sel) / max(sel.day.nunique(), 1), 2),
        fills=int(sel["pnl"].notna().sum()),
        fill_rate_pct=r(100.0 * sel["pnl"].notna().mean(), 1) if len(sel) else None,
        fillable_pct=r(100.0 * sel["fillable"].mean(), 2) if "fillable" in sel else None,
        capture=cp, timing_buckets=buckets(hits), false_alarms=false_alarms(sel, ev),
        pnl=stats(sel["pnl"].dropna().tolist()),
        unused_slots=int(20 * len(day_list) - len(sel)),
        unused_slots_per_day=r(20 - len(sel) / max(len(day_list), 1), 2),
        median_entry_delay_min=r(sel["entry_delay_min"].median(), 2) if "entry_delay_min" in sel else None,
        median_entry_gap_pct=r(sel["entry_gap_pct"].median(), 3) if "entry_gap_pct" in sel else None,
        by_day={d: dict(alerts=int(len(g)), fills=int(g["pnl"].notna().sum()),
                        sum_pnl_pct=r(g["pnl"].fillna(0).sum(), 2))
                for d, g in sel.groupby("day")},
        hits={f"{s}@{iso(o)}": iso(t) for (s, o), t in sorted(hits.items())},
    )}


def seq_select(df, score_col, theta, time_col, budget=20, cooldown=COOLDOWN):
    sel = []
    for day in sorted(df.day.unique()):
        g = df[df.day == day].sort_values([time_col], kind="mergesort")
        filled, last = 0, {}
        for i, row in g.iterrows():
            if filled >= budget:
                break
            if not np.isfinite(row[score_col]) or row[score_col] < theta:
                continue
            sym, t = row["symbol"], int(row[time_col])
            if sym in last and t - last[sym] < cooldown:
                continue
            last[sym] = t
            filled += 1
            sel.append(i)
    return df.loc[sel]


def round_select(df, score_col, theta, budget=20, cooldown=COOLDOWN):
    """회차(R) 경쟁 — 한 회차에 도착한 후보를 점수 내림차순으로 보고 예산·쿨다운 안에서 선택."""
    d = df.copy()
    d["_ok"] = np.isfinite(d[score_col]) & (d[score_col] >= theta)
    sel, winners = [], {"A": 0, "B": 0}
    for day in sorted(d.day.unique()):
        g = d[d.day == day]
        filled, last = 0, {}
        # 회차 안 (종목,회차) 중복은 점수 높은 1건만
        g = g.sort_values([score_col, "round_ep"], ascending=[False, True], kind="mergesort")
        g = g.drop_duplicates(["symbol", "round_ep"])
        for R_, gg in g.groupby("round_ep", sort=True):
            if filled >= budget:
                break
            for i, row in gg.iterrows():
                if filled >= budget:
                    break
                if not row["_ok"]:
                    continue
                sym, t = row["symbol"], int(R_)
                if sym in last and t - last[sym] < cooldown:
                    continue
                last[sym] = t
                filled += 1
                sel.append(i)
                winners[row["pool"]] = winners.get(row["pool"], 0) + 1
    out = d.loc[sel]
    return out, winners


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", default="diag")
    a = ap.parse_args(argv)
    spec = json.load(open(os.path.join(OUT, "spec.json"), encoding="utf-8"))
    bm = json.load(open(os.path.join(OUT, "build_meta_%s.json" % a.tag), encoding="utf-8"))
    W0, W1 = bm["window"]
    DEV, TEST = spec["data"]["dev_days"], spec["data"]["test_days"]
    DAYS = sorted(set(DEV) | set(TEST))

    P = pd.read_pickle(os.path.join(OUT, "mix_pool_%s.pkl" % a.tag))
    fwd_mode = (a.tag != "diag")
    def _pick(name_diag, name_tag):
        p1 = os.path.join(P93, name_diag)
        p2 = os.path.join(OUT, name_tag % a.tag)
        return p2 if (fwd_mode and os.path.exists(p2)) else p1
    Aa = pd.read_pickle(_pick("a_alerts.pkl", "a_alerts_%s.pkl"))
    Bw = pd.read_pickle(_pick("watch_alerts.pkl", "b_alerts_%s.pkl"))
    if "tone" in Bw.columns:
        Bw = Bw[Bw.tone == "ttl480"].copy()
    if fwd_mode:
        # 전진: 일할 분리(DEV/TEST) 없음 — spec 이 정한 전진 구간 전체를 한 덩어리로 본다.
        DAYS = sorted(P.day.unique())
        DEV, TEST = DAYS, []
    Aa = Aa[(Aa.day >= W0) & (Aa.day < W1)].copy()
    Bw = Bw[(Bw.day >= W0) & (Bw.day < W1)].copy()
    ev = pd.read_pickle(os.path.join(P89, "events.pkl"))
    ev = ev.assign(day=pd.to_datetime(ev.onset_ep + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d"))
    ev = ev[(ev.day >= W0) & (ev.day < W1)].drop_duplicates(["symbol", "onset_ep"]).reset_index(drop=True)
    log("rows", len(P), "A", len(Aa), "B", len(Bw), "events", len(ev))

    # ── A_SEQ / B_SEQ (p92·p93 정의 그대로)
    Aa["score"] = Aa["score"]
    Aa["entry_ep"] = pd.to_numeric(Aa["entry_ep"], errors="coerce").fillna(-1).astype("int64")
    Bw["entry_ep"] = pd.to_numeric(Bw["entry_ep"], errors="coerce").fillna(-1).astype("int64")
    Bw["score"] = Bw["score"]
    frozen_p = os.path.join(OUT, "frozen_thresholds.json")
    if fwd_mode and os.path.exists(frozen_p):
        # 전진은 진단에서 고정한 문턱을 그대로 쓴다(재보정 금지).
        thA = float(json.load(open(frozen_p, encoding="utf-8"))["theta_A"])
        thB = float(json.load(open(frozen_p, encoding="utf-8"))["theta_B"])
    else:
        thA = theta_for(Aa["score"].to_numpy(), Aa.day.isin(DEV).to_numpy())
        thB = theta_for(Bw["score"].to_numpy(), Bw.day.isin(DEV).to_numpy())
    # DDEV-20261127-02 와 같은 선택 순서(진입 시각 순) — 재현 대조를 위해 그대로 쓴다.
    a_seq = seq_select(Aa, "score", thA, "entry_ep")
    b_seq = seq_select(Bw, "score", thB, "round_ep")

    # ── C 팔 (회차 경쟁)
    P["_sc"] = np.nan
    th = {}
    arms = {}
    for name, col in (("C_GAPRS", "score_GAP_RS"), ("C_LGBM", "score_LGBM"), ("C_R1", "score_R1")):
        if fwd_mode and os.path.exists(frozen_p):
            th[name] = float(json.load(open(frozen_p, encoding="utf-8")).get("theta_" + name,
                                                                            {"C_GAPRS": "theta_C_GAPRS",
                                                                             "C_LGBM": "theta_C_LGBM",
                                                                             "C_R1": "theta_C_R1"}[name]))
        else:
            th[name] = theta_for(P[col].fillna(-1e9).to_numpy(), P.day.isin(DEV).to_numpy())
        sel, winners = round_select(P, col, th[name])
        arms[name] = (sel, winners)

    a_cp, a_hits = capture(a_seq, ev)
    blocks = {}
    blocks.update(arm_block(a_seq, ev, "A_SEQ", DAYS, a_hits))
    blocks.update(arm_block(b_seq, ev, "B_SEQ", DAYS, a_hits))
    for name, (sel, winners) in arms.items():
        blk = arm_block(sel, ev, name, DAYS, a_hits)
        _, hits = capture(sel, ev)
        blk[name]["winners_by_pool"] = winners
        blk[name]["new_capture_vs_A"] = len([k for k in hits if k not in a_hits])
        blk[name]["displaced_A_capture"] = len([k for k in a_hits if k not in hits])
        blk[name]["new_capture_events"] = [dict(symbol=s, onset=iso(o), entry=iso(hits[(s, o)]))
                                           for (s, o) in sorted(set(hits) - set(a_hits))[:12]]
        blk[name]["displaced_events"] = [dict(symbol=s, onset=iso(o), a_entry=iso(a_hits[(s, o)]))
                                         for (s, o) in sorted(set(a_hits) - set(hits))[:12]]
        # 회차 경쟁 통계 — 같은 회차에 두 풀이 동시에 도착한 경우
        both = P.drop_duplicates(["symbol", "round_ep"]).groupby("round_ep").pool.nunique()
        blk[name]["round_competition"] = dict(
            rounds_total=int(P.round_ep.nunique()),
            rounds_with_both_pools=int((both == 2).sum()),
            rounds_with_multi_candidates=int((P.groupby("round_ep").size() >= 2).sum()),
            selected_from_A=int(winners.get("A", 0)), selected_from_B=int(winners.get("B", 0)),
            b_share_pct=r(100.0 * winners.get("B", 0) / max(sum(winners.values()), 1), 1))
        blocks.update(blk)

    # ── TEST/DEV 분리 (진단)
    split = {}
    for name, sel_df in (("A_SEQ", a_seq), ("B_SEQ", b_seq),
                         ("C_GAPRS", arms["C_GAPRS"][0]), ("C_LGBM", arms["C_LGBM"][0]),
                         ("C_R1", arms["C_R1"][0])):
        split[name] = {}
        for part, ds in (("dev", DEV), ("test", TEST)) if not fwd_mode else (("all", DAYS),):
            s2 = sel_df[sel_df.day.isin(ds)]
            e2 = ev[ev.day.isin(ds)]
            cp, hits = capture(s2, e2)
            split[name][part] = dict(alerts=int(len(s2)), capture=cp,
                                     pnl=stats(s2["pnl"].dropna().tolist()),
                                     unused_slots=int(20 * len(ds) - len(s2)),
                                     false_alarm_n=int(false_alarms(s2, e2)["n"]) if len(s2) else 0)

    # ── 날짜별 짝 비교 (C - A)
    paired = {}
    for name in ("C_GAPRS", "C_LGBM", "C_R1", "B_SEQ"):
        sel_df = arms[name][0] if name.startswith("C") else b_seq
        rows = []
        for d in DAYS:
            e_d = ev[ev.day == d]
            c1 = capture(sel_df[sel_df.day == d], e_d)[0]["captured"]
            c2 = capture(a_seq[a_seq.day == d], e_d)[0]["captured"]
            p1 = sel_df[sel_df.day == d]["pnl"].fillna(0).sum()
            p2 = a_seq[a_seq.day == d]["pnl"].fillna(0).sum()
            rows.append(dict(day=d, cap_x=c1, cap_a=c2, cap_diff=c1 - c2,
                             pnl_x=r(p1, 2), pnl_a=r(p2, 2), pnl_diff=r(p1 - p2, 2)))
        dif = np.array([x["cap_diff"] for x in rows], dtype="float64")
        rnd = random.Random(11)
        bs = sorted(float(dif[np.random.RandomState(rnd.randrange(1 << 30)).randint(0, len(dif), len(dif))].mean())
                    for _ in range(2000))
        pd_ = np.array([x["pnl_diff"] for x in rows], dtype="float64")
        bs2 = sorted(float(pd_[np.random.RandomState(rnd.randrange(1 << 30)).randint(0, len(pd_), len(pd_))].mean())
                     for _ in range(2000))
        paired[name + "_minus_A"] = dict(per_day=rows, mean_cap_diff=r(dif.mean(), 3),
                                         ci95_cap=[r(bs[int(.025 * len(bs))], 3), r(bs[int(.975 * len(bs)) - 1], 3)],
                                         mean_pnl_diff=r(pd_.mean(), 3),
                                         ci95_pnl=[r(bs2[int(.025 * len(bs2))], 3), r(bs2[int(.975 * len(bs2)) - 1], 3)],
                                         days_pos=int((dif > 0).sum()), days_neg=int((dif < 0).sum()))

    # ── 진입 가능 시각(수신→판단→진입)
    def timing(df):
        if not len(df):
            return {}
        d = df.dropna(subset=["entry_ep"])
        rt = (dict(median=r((d.entry_ep - d.round_ep).median() / 60.0, 2),
                   p90=r((d.entry_ep - d.round_ep).quantile(0.9) / 60.0, 2))
              if "round_ep" in d.columns else
              dict(median=r(pd.to_numeric(d.entry_delay_min, errors="coerce").median(), 2),
                   p90=r(pd.to_numeric(d.entry_delay_min, errors="coerce").quantile(0.9), 2),
                   basis="정보 도착→진입(entry_delay_min, 회차 없음)"))
        return dict(n=int(len(d)), round_to_entry_min=rt,
                    entry_gap_pct=dict(median=r(d.entry_gap_pct.median(), 3),
                                       p90=r(d.entry_gap_pct.quantile(0.9), 3)))
    timing_out = {k: timing(v[0] if isinstance(v, tuple) else v) for k, v in
                  {"A_SEQ": a_seq, "B_SEQ": b_seq, "C_GAPRS": arms["C_GAPRS"][0],
                   "C_LGBM": arms["C_LGBM"][0], "C_R1": arms["C_R1"][0]}.items()}

    # ── 재현 대조: DDEV-20261127-02 의 A_SEQ·B_SEQ 값과 같은지(파이프라인 검증)
    prev = {}
    try:
        prev = json.load(open(os.path.join(P93, "eval.json"), encoding="utf-8"))["arms"]
    except Exception:
        pass
    reproduction = {}
    for nm, mine in (("A_SEQ", a_seq), ("B_SEQ", b_seq)):
        ref = (prev.get(nm) or {})
        reproduction[nm] = dict(
            alerts=dict(mine=int(len(mine)), prev=ref.get("alerts"),
                        match=(ref.get("alerts") is None or int(ref.get("alerts")) == int(len(mine)))),
            captured=dict(mine=int(capture(mine, ev)[0]["captured"]),
                          prev=(ref.get("capture_by_entry") or {}).get("captured")),
            mean_pnl=dict(mine=r(mine["pnl"].mean()), prev=(ref.get("pnl") or {}).get("mean_pct")))
        reproduction[nm]["match"] = bool(reproduction[nm]["alerts"]["match"])

    doc = dict(task_id=spec["task_id"], spec_id=spec["spec_id"],
               generated_at_kst=datetime.now(KST).isoformat(timespec="seconds"),
               tag=a.tag, window=[W0, W1], dev=DEV, test=TEST,
               role="diagnostic_only" if a.tag == "diag" else "forward",
               build=bm, thresholds=dict(theta_A=r(thA, 4), theta_B=r(thB, 4),
                                         theta_C_GAPRS=r(th["C_GAPRS"], 6), theta_C_LGBM=r(th["C_LGBM"], 6),
                                         theta_C_R1=r(th["C_R1"], 4)),
               arms=blocks, split=split, paired=paired, timing=timing_out,
               reproduction=reproduction,
               spec_decision=spec["decision"],
               note=("6일(11-21~26) 진단 전용 — 이 표에서 팔을 고르지 않는다. 판정은 spec 이 정한 "
                     "2026-11-27T09:00 KST 이후 전진 구간에서만 한다." if a.tag == "diag" else
                     "전진 구간 평가 — spec 이 고정한 규칙 그대로, 6일 표본은 쓰지 않았다."))
    if not fwd_mode and os.path.exists(os.path.join(OUT, "eval_diag.json")):
        # 진단 문턱 고정 — 전진 평가는 이 파일만 본다.
        json.dump({k: v for k, v in doc["thresholds"].items()},
                  open(os.path.join(OUT, "frozen_thresholds.json"), "w", encoding="utf-8"),
                  ensure_ascii=False, indent=1)
    p = os.path.join(OUT, "eval_%s.json" % a.tag)
    json.dump(doc, open(p, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=str)
    print(json.dumps({k: dict(alerts=v["alerts"], captured=v["capture"]["captured"],
                              recall=v["capture"]["recall_pct"], mean_pnl=v["pnl"].get("mean_pct"),
                              ci=v["pnl"].get("ci95"), unused=v["unused_slots"],
                              fa=v["false_alarms"]["n"], new=(v.get("new_capture_vs_A")),
                              displaced=(v.get("displaced_A_capture")))
                      for k, v in blocks.items()}, ensure_ascii=False, indent=1))
    print("thresholds", doc["thresholds"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
