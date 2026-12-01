#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 후속 — 2단계: 누락 급등 945건 vs 동시간대·동유동성 비급등 대조군 비교 + DEV 규칙 고정.

인과 규칙(고정)
  · 각 판단점의 특징은 t 이하 봉만. 진입은 '정보 도착(영수증 최대 지연)' 뒤 첫 봉 시가(p90_build).
  · 급등 라벨은 사후에만 쓴다(선택에는 쓰지 않음).

무엇을 내나 (research/.p90_early/compare.json)
  1) 사건 집합: 89차 events.pkl 1,020건, GEN3 원장 포착 75 → 누락 945.
  2) 급등군: 누락 사건의 onset 직전 60분 안에 그 종목 후보 판단점(1사건 1행, onset 에 가장 가까운 점).
  3) 대조군: 같은 급등군 행마다 (a) 같은 시간대(±30분), (b) 직전 60분 거래대금 5분위 동일,
     (c) 다른 종목, (d) 그 종목이 향후 60분 급등/직전 60분 급등 없음 — 조건으로 최대 5개 매칭.
  4) 특징 비교: RS15/RS60(시장 동일가중 대비 %p), TURN_RATIO, TURN_Z, AUC, 분위별 급등 비율.
  5) DEV(11-18~11-23)에서 임계 고정 → TEST(11-24~11-26) 확인. 같은 예산 시뮬은 p90_sim.py.
"""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p90_early")
P89 = os.path.join(WS, "research", ".p89_p1")
DEV_END = "2026-11-24"          # DEV = day < 2026-11-24 (11-18~23), TEST = 11-24~26
SEED = 890926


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


def auc(x, y):
    d = pd.DataFrame({"x": x, "y": y}).dropna()
    if d["y"].nunique() < 2:
        return None
    rk = d["x"].rank(pct=True)
    return r(float(rk[d.y == 1].mean() - rk[d.y == 0].mean() + 0.5), 4)


def med(xs):
    xs = [float(x) for x in xs if x is not None and not (isinstance(x, float) and np.isnan(x))]
    return r(np.median(xs), 3) if xs else None


def main():
    pool = pd.read_pickle(os.path.join(OUT, "pool.pkl"))
    ev = pd.read_pickle(os.path.join(P89, "events.pkl"))
    td = pd.read_pickle(os.path.join(P89, "trades.pkl"))
    g3 = td[td.book == "GEN3"]

    # ── GEN3 원장 포착 사건(89차와 같은 정의: 진입이 onset-60분 ~ onset+5분)
    ent = g3[["symbol", "entry_ts_epoch"]].dropna()
    by_sym = {}
    for sym, t in zip(ent["symbol"], ent["entry_ts_epoch"]):
        by_sym.setdefault(sym, []).append(int(t))
    ev["captured_gen3"] = [
        any(row.onset_ep - 3600 <= t <= row.onset_ep + 300 for t in by_sym.get(row.symbol, []))
        for row in ev.itertuples(index=False)]
    ev["missed"] = ~ev["captured_gen3"]
    log("events", len(ev), "captured", int(ev.captured_gen3.sum()), "missed", int(ev.missed.sum()))

    # ── 급등군: 누락 사건마다 onset 직전 60분 안 후보 판단점 중 onset 에 가장 가까운 1점
    idx = {}
    for i, (sym, t) in enumerate(zip(pool["symbol"], pool["ep"])):
        idx.setdefault(sym, []).append((int(t), i))
    for v in idx.values():
        v.sort()
    import bisect
    surge_rows, no_row = [], 0
    for row in ev[ev.missed].itertuples(index=False):
        v = idx.get(row.symbol)
        if not v:
            no_row += 1
            continue
        ts = [x[0] for x in v]
        j = bisect.bisect_right(ts, row.onset_ep) - 1
        if j >= 0 and ts[j] >= row.onset_ep - 3600:
            surge_rows.append((v[j][1], row.symbol, int(row.onset_ep)))
        else:
            no_row += 1
    log("surge rows", len(surge_rows), "events without candidate row", no_row)

    # ── 대조군 매칭
    rng = np.random.default_rng(SEED)
    pool = pool.reset_index(drop=True)
    pool["q_tv"] = pd.qcut(pool["tv60"], 5, labels=False, duplicates="drop")
    event_onsets = {}
    for row in ev.itertuples(index=False):
        event_onsets.setdefault(row.symbol, []).append(int(row.onset_ep))
    for v in event_onsets.values():
        v.sort()
    sym_rows = {}
    for i, (sym, t) in enumerate(zip(pool["symbol"], pool["ep"])):
        sym_rows.setdefault(sym, []).append(i)

    def clean_control(i, t_center):
        sym = pool.at[i, "symbol"]
        t = int(pool.at[i, "ep"])
        # 같은 종목에 사건이 [t, t+60] 에 있으면 오염 → 제외
        for on in event_onsets.get(sym, []):
            if t - 0 <= on <= t + 3600:
                return False
        return True

    surge_i, ctrl_i = [], []
    for i, sym, onset in surge_rows:
        surge_i.append(i)
        t = int(pool.at[i, "ep"])
        q = pool.at[i, "q_tv"]
        cand = pool.index[(pool["q_tv"] == q)
                          & (pool["ep"].between(t - 1800, t + 1800))
                          & (pool["symbol"] != sym)]
        cand = [j for j in cand if clean_control(j, t)]
        if not cand:
            continue
        k = min(5, len(cand))
        pick = rng.choice(len(cand), size=k, replace=False)
        ctrl_i.extend(int(cand[p]) for p in pick)
    log("matched surge", len(surge_i), "controls", len(ctrl_i))

    S = pool.loc[sorted(set(surge_i))].copy(); S["grp"] = "surge"
    C = pool.loc[sorted(set(ctrl_i))].copy(); C["grp"] = "control"
    cmp_df = pd.concat([S, C], ignore_index=True)
    cmp_df["dev"] = cmp_df["day"] < DEV_END

    feats = ["rs15", "rs60", "ret15", "ret60", "turn_ratio", "turn_z", "pos", "vol_accel",
             "upshare", "tv60", "minute_of_day"]
    out = {"meta": {"pool_rows": int(len(pool)), "events": int(len(ev)),
                    "captured_gen3": int(ev.captured_gen3.sum()), "missed": int(ev.missed.sum()),
                    "surge_rows": len(surge_rows), "events_without_candidate_row": no_row,
                    "matched_surge": int(len(S)), "matched_control": int(len(C)),
                    "match_rule": "같은 시간대(±30분)·같은 tv60 5분위·다른 종목·그 종목 향후/직전 60분 사건 없음, 최대 5개",
                    "dev": "2026-11-18~2026-11-23", "test": "2026-11-24~2026-11-26",
                    "entry": "정보 도착(영수증 최대 지연) 뒤 첫 봉 시가 — 인과",
                    "cost_pct": 0.1999, "seed": SEED}}
    rows = []
    for f in feats:
        d = cmp_df.dropna(subset=[f])
        s = d[d.grp == "surge"][f]
        c = d[d.grp == "control"][f]
        rows.append({"feature": f, "n_surge": int(len(s)), "n_control": int(len(c)),
                     "median_surge": med(s), "median_control": med(c),
                     "mean_surge": r(s.mean(), 3), "mean_control": r(c.mean(), 3),
                     "auc": auc(d[f], (d.grp == "surge").astype(int))})
    out["feature_table"] = rows

    # 분위별 급등 비율(단조성) — 특징 하나씩
    qrows = {}
    for f in ("rs15", "rs60", "turn_ratio", "turn_z"):
        d = cmp_df.dropna(subset=[f]).copy()
        try:
            d["b"] = pd.qcut(d[f], 5, labels=False, duplicates="drop")
        except Exception:
            continue
        q = []
        for b, g in d.groupby("b"):
            q.append({"bin": int(b), "range": "%0.3f~%0.3f" % (g[f].min(), g[f].max()),
                      "n": int(len(g)), "surge_share_pct": r(100 * (g.grp == "surge").mean(), 1),
                      "lift_vs_base": r((g.grp == "surge").mean() / max((d.grp == "surge").mean(), 1e-9), 2)})
        qrows[f] = q
    out["decile_surge_share"] = qrows

    # DEV/TEST 분리 표
    split = {}
    for f in ("rs15", "rs60", "turn_ratio", "turn_z"):
        for w in ("dev", "test"):
            d = cmp_df[cmp_df.dev == (w == "dev")].dropna(subset=[f])
            split.setdefault(f, {})[w] = {
                "n_surge": int((d.grp == "surge").sum()), "n_control": int((d.grp == "control").sum()),
                "median_surge": med(d[d.grp == "surge"][f]),
                "median_control": med(d[d.grp == "control"][f]),
                "auc": auc(d[f], (d.grp == "surge").astype(int))}
    out["dev_test_split"] = split

    # ── DEV 에서 임계 고정: '상대강도·거래대금 가속' 조건의 그리드
    dev = cmp_df[cmp_df.dev]
    base = float((dev.grp == "surge").mean())
    grid = []
    for rs_th in (-2.0, -1.0, -0.5, 0.0, 0.5):
        for tr_th in (0.8, 1.0, 1.2, 1.5, 2.0):
            sel = dev[(dev.rs15 >= rs_th) & (dev.turn_ratio >= tr_th)]
            if len(sel) < 60:
                continue
            grid.append({"rs15_min": rs_th, "turn_ratio_min": tr_th, "n": int(len(sel)),
                         "surge_share_pct": r(100 * (sel.grp == "surge").mean(), 2),
                         "lift": r((sel.grp == "surge").mean() / base, 2)})
    grid.sort(key=lambda d: -(d["lift"] or 0))
    out["dev_grid_top"] = grid[:20]
    out["dev_base_surge_share_pct"] = r(100 * base, 2)

    # 선택된 임계의 TEST 확인
    best = grid[0] if grid else None
    out["dev_choice"] = best
    if best:
        for w, m in (("dev", cmp_df.dev), ("test", ~cmp_df.dev)):
            d = cmp_df[m]
            sel = d[(d.rs15 >= best["rs15_min"]) & (d.turn_ratio >= best["turn_ratio_min"])]
            out.setdefault("chosen_rule_check", {})[w] = {
                "n": int(len(sel)), "surge_share_pct": r(100 * (sel.grp == "surge").mean(), 2),
                "base_surge_share_pct": r(100 * (d.grp == "surge").mean(), 2)}

    json.dump(out, open(os.path.join(OUT, "compare.json"), "w"), ensure_ascii=False, indent=1, default=str)
    cmp_df.to_pickle(os.path.join(OUT, "compare.pkl"))
    log(json.dumps({k: out[k] for k in ("meta", "feature_table", "dev_base_surge_share_pct",
                                        "dev_choice", "chosen_rule_check")}, ensure_ascii=False, indent=1)[:4000])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
