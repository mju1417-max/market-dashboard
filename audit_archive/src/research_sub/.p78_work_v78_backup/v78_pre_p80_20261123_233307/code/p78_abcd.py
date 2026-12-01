#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P78 5항 — A/B/C/D 선정·진입 효과 분리 실험(UP: GEN3·P1·P2).

  ① A 기준선      : 기존 공식 + 기존 진입(신호봉 다음봉 시가 즉시)
  ② B 선정 개선   : '실제 진입가에서 SL보다 TP 먼저 도달할 확률'(학습구간 고정 임계값)로 후보 선별
                    + 기존 진입
  ③ C 진입 개선   : 기존 공식 + 반등 확인(신호봉 종가 위 종가) + 진입 상한가(+0.5%) + 유효시간 5분
  ④ D 결합        : B 선정 + C 진입
동일 기간·종목군·비용(0.20%)·자본(100)·슬롯(3)·쿨다운·청산규칙(TP2/SL1.5/120)에서 비교.
효과 분해: B-A(선정), C-A(진입), D-B / D-C(결합 실익). '확인 대기 중 놓친 급등'도 계산.
산출: out/abcd_<market>.json
"""
from __future__ import annotations

import argparse
import json
import os
import sys

import numpy as np
import polars as pl
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p78_common as C
from p78_strategy import portfolio

OUT = "<WORKSPACE>/research/.p78_work/out"
LIMIT_PCT = 0.5          # 진입 상한가(신호봉 종가 대비 +0.5%)
VALID_SEC = 300          # 유효시간 5분
RULE = C.PRIMARY_RULE
SETS = ["B_GEN3", "P1_QUIET_BOTTOM", "P2_PULLBACK"]


def confirm_entry(ts, o, h, l, c, i, data_end):
    """반등 확인 진입: 신호봉 종가 위로 마감하는 첫 봉(≤5분)에서 상한가 이내 체결.
    반환 (filled, entry_ts, entry_px, wait_sec) 또는 (False, None, None, None)."""
    i0 = int(ts[i]); avail = i0 + 60
    cap = c[i] * (1.0 + LIMIT_PCT / 100.0)
    for j in range(i + 1, min(len(ts), i + 12)):
        if ts[j] + 60 - avail > VALID_SEC:
            break
        if c[j] > c[i] and c[j] <= cap:
            return True, int(ts[j] + 60), float(c[j]), int(ts[j] + 60 - avail)
    return False, None, None, None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("market", default="UP", nargs="?")
    ap.add_argument("--tag", default=None)
    args = ap.parse_args()
    market = args.market
    tag = args.tag or f"{market}_full"
    base = json.load(open(f"{OUT}/baseline_{tag}.json"))
    cost = base["cost_pct"]
    off = C.MARKETS[market]["offset"]
    df = C.read_signals(tag, OUT)
    cols = ["symbol", "ts", "entry_ts", "entry", "close", "is_train", "pattern", "h60_fmax",
            "h60_status", "race", "t2"] + [c for c in C.FEATURE_COLS if c in df.columns] + \
           [f"{RULE}_net", f"{RULE}_exit_ts", f"{RULE}_hold", f"{RULE}_reason", f"{RULE}_net_alt",
            f"{RULE}_ambig"]
    rows = df.filter(pl.col("pattern").is_in(SETS)).select([c for c in cols if c in df.columns]).to_dicts()
    del df
    print(f"[abcd/{market}] candidates={len(rows)}", flush=True)

    store = C.load_store(market, "full", cutoff=C.CUTOFF_TS)
    bars = {s: dict(ts=d["ts"], o=d["o"], h=d["h"], l=d["l"], c=d["c"],
                    idx={int(t): k for k, t in enumerate(d["ts"])}) for s, d in store.items()}
    del store

    out = dict(market=market, cutoff_kst=base["cutoff_kst"], cost_pct=cost,
               setup=dict(limit_pct=LIMIT_PCT, valid_sec=VALID_SEC, rule=RULE, slots=3,
                          capital=100.0, cooldown=3600),
               definition=dict(A="기존 공식+기존 진입", B="P(TP먼저|진입가) 상위 선별+기존 진입",
                               C="기존 공식+반등 확인/상한가/유효시간 진입", D="B+C"),
               sets={})
    for name in SETS:
        sub = [r for r in rows if r["pattern"] == name]
        if not sub:
            continue
        # B: 학습구간에서 '진입가 기준 TP먼저' 확률 모형 + 고정 임계값
        X = np.column_stack([np.array([np.nan if r.get(c) is None else float(r[c]) for r in sub], float)
                             for c in C.FEATURE_COLS])
        y = np.array([1 if r.get("race") in ("TP_FIRST", "TP_ONLY") else 0 for r in sub])
        tr = np.array([bool(r["is_train"]) for r in sub])
        med = np.nanmedian(np.where(tr[:, None], X, np.nan), axis=0)
        med = np.where(np.isfinite(med), med, 0.0)
        Xi = np.where(np.isfinite(X), X, med)
        sc = StandardScaler().fit(Xi[tr])
        m = LogisticRegression(max_iter=3000, C=0.5).fit(sc.transform(Xi[tr]), y[tr])
        p = m.predict_proba(sc.transform(Xi))[:, 1]
        thr = float(np.quantile(p[tr], 0.70)) if tr.sum() >= 50 else float(np.median(p))
        for r, pv in zip(sub, p):
            r["p_tp"] = float(pv)
        sel = [r for r in sub if r["p_tp"] >= thr]

        # C 진입 계산
        for r in sub:
            d = bars.get(r["symbol"])
            if d is None:
                r["c_filled"] = False; r["c_entry_ts"] = None; r["c_net"] = None
                r["c_wait_sec"] = None; continue
            i = d["idx"].get(int(r["ts"]))
            if i is None or i + 1 >= len(d["ts"]):
                r["c_filled"] = False; r["c_entry_ts"] = None; r["c_net"] = None
                r["c_wait_sec"] = None; continue
            ok, ets, epx, wait = confirm_entry(d["ts"], d["o"], d["h"], d["l"], d["c"], i,
                                               int(d["ts"][-1] + 60))
            if not ok:
                r["c_filled"] = False; r["c_entry_ts"] = None; r["c_net"] = None
                r["c_wait_sec"] = wait; continue
            k = int(np.searchsorted(d["ts"], ets))
            idx_i = k - 1
            ex = C.exits(d["ts"], d["h"], d["l"], d["c"], idx_i, ets, epx, None,
                         int(d["ts"][-1] + 60), float(r.get("atr_pct_60") or 1.0))
            rr = ex[RULE]
            r["c_filled"] = True; r["c_entry_ts"] = ets; r["c_wait_sec"] = wait
            r["c_net"] = float(rr["net"]) if np.isfinite(rr["net"]) else None
            r["c_exit_ts"] = int(rr["exit_ts"]) if np.isfinite(rr["exit_ts"]) else None
            r["c_ambig"] = bool(rr.get("ambiguous"))

        def trades(kind, subset):
            t = []
            for r in subset:
                if kind == "A":
                    v = r.get(f"{RULE}_net"); ex_ts = r.get(f"{RULE}_exit_ts"); hold = r.get(f"{RULE}_hold")
                    amb = bool(r.get(f"{RULE}_ambig")); alt = r.get(f"{RULE}_net_alt")
                else:
                    v = r.get("c_net"); ex_ts = r.get("c_exit_ts"); hold = None
                    amb = bool(r.get("c_ambig")); alt = None
                t.append(dict(symbol=r["symbol"], entry_ts=(r["entry_ts"] if kind == "A" else r["c_entry_ts"]),
                              exit_ts=ex_ts, hold=hold, score=r.get("p_tp", 0.0),
                              is_train=bool(r["is_train"]), pattern=r["pattern"],
                              _ambig=amb, _net_alt=(None if alt is None else float(alt) - cost),
                              **{RULE: (None if v is None else float(v) - cost)}))
            return t

        res = {}
        for kk, subset, kind in (("A", sub, "A"), ("B", sel, "A"), ("C", sub, "C"), ("D", sel, "C")):
            tt = trades(kind, subset)
            filled = [x for x in tt if x[RULE] is not None and x.get("exit_ts")]
            oos = [x for x in tt if not x["is_train"]]
            res[kk] = dict(
                n_candidates=len(subset), n_filled=len(filled),
                fill_rate=round(len(filled) / max(len(subset), 1), 4),
                all_=portfolio(tt, RULE, off=off),
                oos=portfolio(oos, RULE, off=off) if oos else None)
            if kk in ("C", "D"):
                unf = [r for r in subset if not r["c_filled"]]
                miss = [r for r in unf if r.get("h60_fmax") is not None and r["h60_fmax"] >= 2.0]
                res[kk]["unfilled"] = len(unf)
                res[kk]["missed_2pct_in_60m"] = len(miss)
                res[kk]["missed_rate"] = round(len(miss) / max(len(unf), 1), 4) if unf else None
                waits = [r["c_wait_sec"] for r in subset
                         if r.get("c_filled") and r.get("c_wait_sec") is not None]
                res[kk]["wait_median_sec"] = float(np.median(waits)) if waits else None

        def g(kk, fld="mean_net"):
            r = res.get(kk) or {}
            return (r.get("oos") or {}).get(fld)

        effects = dict(
            selection_B_minus_A=(None if g("B") is None or g("A") is None else round(g("B") - g("A"), 4)),
            entry_C_minus_A=(None if g("C") is None or g("A") is None else round(g("C") - g("A"), 4)),
            combo_D_minus_B=(None if g("D") is None or g("B") is None else round(g("D") - g("B"), 4)),
            combo_D_minus_C=(None if g("D") is None or g("C") is None else round(g("D") - g("C"), 4)),
            selection_B_minus_A_portfolio=(
                None if (res["B"]["oos"] or {}).get("portfolio_return_pct") is None
                or (res["A"]["oos"] or {}).get("portfolio_return_pct") is None
                else round(res["B"]["oos"]["portfolio_return_pct"] - res["A"]["oos"]["portfolio_return_pct"], 4)),
            entry_C_minus_A_portfolio=(
                None if (res["C"]["oos"] or {}).get("portfolio_return_pct") is None
                or (res["A"]["oos"] or {}).get("portfolio_return_pct") is None
                else round(res["C"]["oos"]["portfolio_return_pct"] - res["A"]["oos"]["portfolio_return_pct"], 4)))
        out["sets"][name] = dict(n=len(sub), threshold_q70=round(thr, 5),
                                 p_tp_base=round(float(y.mean()), 4), res=res, effects=effects)
        print(f"  {name:20s} n={len(sub):5d} sel={len(sel):5d} A_net={g('A')} B_net={g('B')} "
              f"C_net={g('C')} D_net={g('D')} | B-A={effects['selection_B_minus_A']} "
              f"C-A={effects['entry_C_minus_A']} D-C={effects['combo_D_minus_C']} "
              f"missed={res['C'].get('missed_2pct_in_60m')}/{res['C'].get('unfilled')}", flush=True)
    json.dump(out, open(f"{OUT}/abcd_{market}.json", "w"), ensure_ascii=False, indent=1)
    print(f"[abcd/{market}] written")


if __name__ == "__main__":
    main()
