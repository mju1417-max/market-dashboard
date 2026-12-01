#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙C — UP 90일 4폴드 재계산: 구/신 회계 + 분모 단계 + 결합·중복 정책.

원본 P78과 **동일한** 스캔 행·폴드 정의·학습/검증 분할·q75/q90 임계값을 쓰고
포트폴리오 회계와 분모만 바꾼다. 따라서 차이는 순수하게 회계·분모 효과다.
산출: out/p79c_folds.json
"""
from __future__ import annotations

import json
import os
import sys
import time

import numpy as np
import polars as pl
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import roc_auc_score

BASE = "<WORKSPACE>/research/.p79_track_c"
sys.path.insert(0, BASE)
sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import p78_common as C            # noqa: E402
import p79c_portfolio as P        # noqa: E402

OUT = f"{BASE}/out"
COST = 0.20
R = C.PRIMARY_RULE
USE = ["P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT", "P5_QB_REL"]
GEN = "B_GEN3"


def fold_defs():
    return [
        dict(name="F1", train=("2026-08-24", "2026-09-19"), val=("2026-09-20", "2026-10-04"),
             oos=("2026-10-05", "2026-10-14")),
        dict(name="F2", train=("2026-08-24", "2026-10-04"), val=("2026-10-05", "2026-10-19"),
             oos=("2026-10-20", "2026-10-29")),
        dict(name="F3", train=("2026-08-24", "2026-10-19"), val=("2026-10-20", "2026-11-03"),
             oos=("2026-11-04", "2026-11-13")),
        dict(name="F4", train=("2026-08-24", "2026-11-03"), val=("2026-11-04", "2026-11-13"),
             oos=("2026-11-14", "2026-11-21")),
    ]


def day_of(ts):
    from datetime import datetime, timezone
    return datetime.fromtimestamp(int(ts), timezone.utc).strftime("%Y-%m-%d")


def load():
    df = pl.read_parquet(f"{OUT}/scan_UP90.parquet")
    paths = np.load(f"{OUT}/paths_UP90.npy")
    meta = json.load(open(f"{OUT}/scan_UP90.meta.json"))
    assert len(df) == paths.shape[0], (len(df), paths.shape)
    df = df.with_row_index("path_row")
    return df, paths, meta


def mk_trade(r):
    return dict(symbol=r["symbol"], entry_ts=int(r["entry_ts"]), exit_ts=int(r[R + "_exit"]),
                entry_px=float(r["entry_px"]), hold=r.get("hold"), score=float(r["lr60"]),
                pattern=r["pattern"], family=r["family"], path_row=int(r["path_row"]),
                **{R: float(r[R]) - COST})


def variants(oos_rows):
    """후보 집합 = OOS 구간의 신호들. 전략 선정 단계만 다르다."""
    allp = list(oos_rows)
    p15 = [r for r in oos_rows if r["pattern"] in USE]
    gen = [r for r in oos_rows if r["pattern"] == GEN]
    # 결합·중복제거: 같은 종목·같은 진입시각 신호를 1건으로(점수 최고, 동점이면 P1..P5 우선)
    prio = {p: i for i, p in enumerate(USE + [GEN])}
    best = {}
    for r in oos_rows:
        k = (r["symbol"], int(r["entry_ts"]))
        cur = best.get(k)
        if cur is None or (r["lr60"], -prio[r["pattern"]]) > (cur["lr60"], -prio[cur["pattern"]]):
            best[k] = r
    dedup = list(best.values())
    return dict(all_patterns=allp, p1_p5_only=p15, gen3_only=gen,
                combined_actual=allp, combined_dedup=dedup)


def dup_stats(rows):
    key = {}
    for r in rows:
        key.setdefault((r["symbol"], int(r["entry_ts"])), []).append(r["pattern"])
    multi = {k: v for k, v in key.items() if len(v) > 1}
    n_extra = sum(len(v) - 1 for v in multi.values())
    pair = {}
    for k, v in multi.items():
        s = tuple(sorted(v))
        pair[s] = pair.get(s, 0) + 1
    p5 = [r for r in rows if r["pattern"] == "P5_QB_REL"]
    both_p5_in_p1 = len({(r["symbol"], r["entry_ts"]) for r in rows if r["pattern"] == "P5_QB_REL"}
                        & {(r["symbol"], r["entry_ts"]) for r in rows if r["pattern"] == "P1_QUIET_BOTTOM"})
    top = sorted(pair.items(), key=lambda kv: -kv[1])[:8]
    return dict(n_rows=len(rows), n_unique_events=len(key), n_multi_event=len(multi),
                n_duplicate_rows=n_extra,
                dup_share=round(n_extra / len(rows), 4) if rows else None,
                p5_rows=len(p5), p5_also_p1=both_p5_in_p1,
                top_combos=[dict(patterns=list(k), n=v) for k, v in top])


def main():
    t0 = time.time()
    df, paths, meta = load()
    rows_all = df.to_dicts()
    for r in rows_all:
        r["day"] = day_of(r["ts"])          # 원본 p78_wf와 동일: 신호봉 시각 기준 날짜
    out = dict(created=time.strftime("%Y-%m-%dT%H:%M:%S%z"), market="UP",
               source=meta["archive"], cost_pct=COST, slots=P.SLOTS, cooldown_sec=P.COOLDOWN,
               primary_rule=R, scan=meta, folds=[])

    # 아카이브 전체 원장 행 수(패턴별) — B_GEN3 포함 여부 확인용
    led = {}
    for r in rows_all:
        led.setdefault(r["pattern"], dict(rows=0, family=r["family"]))
        led[r["pattern"]]["rows"] += 1
    out["ledger_rows_total"] = dict(sorted(led.items(), key=lambda kv: -kv[1]["rows"]))
    out["ledger_sum_p1_p5"] = int(sum(v["rows"] for k, v in led.items() if k in USE))
    out["ledger_sum_all"] = int(len(rows_all))

    for fd in fold_defs():
        tr = [r for r in rows_all if fd["train"][0] <= r["day"] <= fd["train"][1]]
        va = [r for r in rows_all if fd["val"][0] <= r["day"] <= fd["val"][1]]
        oo = [r for r in rows_all if fd["oos"][0] <= r["day"] <= fd["oos"][1]]
        rec = dict(name=fd["name"], windows=fd, n_train=len(tr), n_val=len(va), n_oos=len(oo))
        # 원본과 동일한 학습 절차(특징·라벨·모델 하이퍼파라미터 고정)
        Xtr = np.column_stack([np.array([np.nan if r.get(c) is None else r[c] for r in tr], float)
                               for c in C.FEATURE_COLS])
        ytr = np.array([1 if (r["h60"] is not None and r["h60"] >= 2.0) else 0 for r in tr])
        med = np.nanmedian(Xtr, axis=0); med = np.where(np.isfinite(med), med, 0.0)
        sc = StandardScaler().fit(np.where(np.isfinite(Xtr), Xtr, med))
        m = LogisticRegression(max_iter=3000, C=0.5).fit(
            sc.transform(np.where(np.isfinite(Xtr), Xtr, med)), ytr)

        def score(sub):
            X = np.column_stack([np.array([np.nan if r.get(c) is None else r[c] for r in sub], float)
                                 for c in C.FEATURE_COLS])
            return m.predict_proba(sc.transform(np.where(np.isfinite(X), X, med)))[:, 1]

        for sub, key in ((tr, "lr60"), (va, "lr60_v"), (oo, "lr60")):
            for r, v in zip(sub, score(sub)):
                r[key] = float(v)
        pv = np.array([r["lr60_v"] for r in va])
        rec["validation"] = dict(n=len(va), thr_q90=round(float(np.quantile(pv, 0.90)), 5),
                                 thr_q75=round(float(np.quantile(pv, 0.75)), 5),
                                 auc_tr=round(float(roc_auc_score(ytr, score(tr))), 4),
                                 p_hit2_60=round(float(np.mean([1 if (r["h60"] or 0) >= 2 else 0
                                                                for r in va])), 4))
        thr90, thr75 = rec["validation"]["thr_q90"], rec["validation"]["thr_q75"]

        vs = variants(oo)
        vs["lr_top10"] = [r for r in oo if r["lr60"] >= thr90]
        vs["lr_top25"] = [r for r in oo if r["lr60"] >= thr75]
        rec["dup"] = dup_stats(oo)
        rec["results"] = {}
        for name, sub in vs.items():
            trds = [mk_trade(r) for r in sub]
            old = P.portfolio_old([dict(t) for t in trds], R, off=9 * 3600)
            new = P.portfolio_fixed(trds, R, off=9 * 3600, paths=paths,
                                    n_candidates=len(trds), cost_pct=COST)
            keep = ("n_candidates", "n_sent", "n_filled", "n_virtual_sent", "n_real_sent",
                    "send_mode", "n_settled", "n_open", "n_policy_selected",
                    "gates", "fill_rate", "fill_rate_vs_candidates", "mean_net", "sd",
                    "win_rate", "net_per_sent", "pnl_per_candidate", "pnl_per_sent", "pnl_per_filled",
                    "mean_net_per_candidate_pct", "mean_net_capital_weighted",
                    "total_pnl", "equity_end", "portfolio_return_pct", "mdd_pct",
                    "realized_mdd_pct", "mtm_mdd_pct", "mtm_min", "mtm_points",
                    "avg_notional", "total_notional", "profit_factor", "n_symbols",
                    "hold_median_min", "n_invalid_no_exit", "skipped")
            rec["results"][name] = dict(
                old={k: old.get(k) for k in keep if k in old},
                new={k: new.get(k) for k in keep if k in new})
        # 실제 결합 정책: 슬롯을 가져간 신호를 패턴별로 분해
        led, _ = P.replay_ledger([dict(t) for t in [mk_trade(r) for r in vs["combined_actual"]]], R,
                                 off=9 * 3600)
        fills = [e for e in led if e["ev"] == "ENTRY"]
        by = {}
        for e in fills:
            sym, ts = e["symbol"], e["ts"]
            pat = next((x["pattern"] for x in vs["combined_actual"]
                        if x["symbol"] == sym and int(x["entry_ts"]) == ts), "?")
            d = by.setdefault(pat, dict(n=0, pnl=0.0, notional=0.0, wins=0))
            d["n"] += 1
            d["pnl"] += e["notional"] * e["net_pct"] / 100.0
            d["notional"] += e["notional"]
            d["wins"] += int(e["net_pct"] > 0)
        # 구/신 회계의 거래별 투자금 차이(결함 크기)
        lo, eo = P.replay_ledger_old([dict(t) for t in [mk_trade(r) for r in vs["combined_actual"]]], R,
                                     off=9 * 3600)
        ln, en = P.replay_ledger([dict(t) for t in [mk_trade(r) for r in vs["combined_actual"]]], R,
                                 off=9 * 3600)
        od = {(e["symbol"], e["entry_ts"]): e for e in lo if e["ev"] == "EXIT"}
        nd = {(e["symbol"], e["ts"]): e for e in ln if e["ev"] == "ENTRY"}
        gaps = [(abs(od[k]["notional"] - nd[k]["notional"]), k, od[k]["notional"], nd[k]["notional"])
                for k in (set(od) & set(nd))]
        gaps.sort(reverse=True)
        rec["notional_gap"] = dict(
            n=len(gaps),
            mean_abs_diff=round(float(np.mean([g[0] for g in gaps])), 6),
            mean_rel_diff=round(float(np.mean([g[0] / g[3] for g in gaps])), 6) if gaps else None,
            max_abs_diff=round(float(gaps[0][0]), 6) if gaps else None,
            top=[dict(symbol=k[0], entry_ts=int(k[1]), old=round(o, 6), new=round(nw, 6))
                 for _, k, o, nw in gaps[:5]],
            old_equity_end=round(eo, 4), new_equity_end=round(en, 4))
        rec["combined_actual_fills_by_pattern"] = {
            k: dict(n=v["n"], pnl=round(v["pnl"], 4), notional=round(v["notional"], 4),
                    win_rate=round(v["wins"] / v["n"], 4),
                    mean_net=round(v["pnl"] / v["notional"] * 100.0, 4))
            for k, v in sorted(by.items(), key=lambda kv: -kv[1]["n"])}
        out["folds"].append(rec)
        a = rec["results"]["all_patterns"]
        print(f"  {fd['name']} nOOS={len(oo)} old_n={a['old']['n_filled']} old_net={a['old']['mean_net']} "
              f"old_end={a['old']['equity_end']} old_mdd={a['old']['mdd_pct']} | "
              f"new_n={a['new']['n_filled']} new_end={a['new']['equity_end']} "
              f"new_rMDD={a['new']['realized_mdd_pct']} new_mMDD={a['new']['mtm_mdd_pct']} "
              f"({time.time()-t0:.0f}s)", flush=True)
    json.dump(out, open(f"{OUT}/p79c_folds.json", "w"), ensure_ascii=False, indent=1)
    print(f"[done] {time.time()-t0:.0f}s -> {OUT}/p79c_folds.json")


if __name__ == "__main__":
    main()
