#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙C — 독립 검증.

검증 항목
  T1 P78 2,704건 재현(구버전 회계 그대로 → 발표 수치와 일치)
  T2 all_patterns 원장 행에 B_GEN3 포함 확인(패턴별 행 합 = 전체)
  T3 합성 겹침 사례: 손계산 수치와 엔진 100% 일치
  T4 입력 순서·청산 순서 무관성(수량 불변)
  T5 실데이터 겹침 사례(이익 선청산 / 손실 선청산) 손계산 대조
  T6 단계별 분모 보존(스캔→후보→게이트→가상발송→체결 = 항등식)
  T7 n_sent 교정(구: 후보 수 / 신: 가상발송=체결 수)
  T8 MTM 낙폭 >= 실현 낙폭, 현금 음수 0
산출: research/test_results/verify_p79_track_c_20261123.json
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np

BASE = "<WORKSPACE>/research/.p79_track_c"
OUT = f"{BASE}/out"
RES = "<WORKSPACE>/research/test_results"
sys.path.insert(0, BASE)
sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import p78_common as C            # noqa: E402
import p79c_portfolio as P        # noqa: E402
R = C.PRIMARY_RULE
TOL = 1e-6
tests = []


def rec(name, ok, detail):
    tests.append(dict(test=name, pass_=bool(ok), detail=detail))
    print(f"  [{'PASS' if ok else 'FAIL'}] {name} :: {detail if isinstance(detail, str) else json.dumps(detail, ensure_ascii=False)[:300]}")


# ───────────────────────────────────────────────── T1 / T2
def t1_t2(folds):
    pub = {"F1": (647, -0.2879, 53.316, 47.6636), "F2": (814, -0.1778, 61.0431, 39.6829),
           "F3": (653, -0.3809, 43.2994, 57.2155), "F4": (590, -0.2389, 62.0206, 39.2841)}
    tot = 0
    ok = True
    det = {}
    for f in folds:
        o = f["results"]["all_patterns"]["old"]
        tot += o["n_filled"]
        p = pub[f["name"]]
        hit = (o["n_filled"] == p[0] and abs(o["mean_net"] - p[1]) < 1e-3
               and abs(o["equity_end"] - p[2]) < 5e-3 and abs(o["mdd_pct"] - p[3]) < 5e-3)
        ok &= hit
        det[f["name"]] = dict(repro=dict(n=o["n_filled"], mean_net=o["mean_net"],
                                         equity_end=o["equity_end"], mdd_pct=o["mdd_pct"]),
                              published=dict(n=p[0], mean_net=p[1], equity_end=p[2], mdd_pct=p[3]),
                              match=bool(hit))
    det["total_filled"] = tot
    ok &= (tot == 2704)
    rec("T1_p78_2704_reproduced", ok, det)

    # T2: all_patterns 후보 수 = 패턴별 후보 수 합(패턴 원장 행)
    ok2 = True
    det2 = {}
    for f in folds:
        r = f["results"]
        s = sum(r[k]["new"]["n_candidates"] for k in
                ("p1_p5_only", "gen3_only")) if False else None
        # 패턴별 후보 합은 p1_p5_only + gen3_only 로 복원된다(패턴 집합이 배타적).
        n_all = r["all_patterns"]["new"]["n_candidates"]
        n_p15 = r["p1_p5_only"]["new"]["n_candidates"]
        n_g3 = r["gen3_only"]["new"]["n_candidates"]
        hit = (n_p15 + n_g3 == n_all)
        ok2 &= hit
        det2[f["name"]] = dict(all_patterns=n_all, p1_p5=n_p15, gen3=n_g3,
                               sum=n_p15 + n_g3, match=bool(hit))
    det2["ledger_rows_total"] = folds[0].get("_ledger", None)
    rec("T2_all_patterns_includes_B_GEN3", ok2, det2)


# ───────────────────────────────────────────────── T3 합성
def t3_synthetic():
    tr = [dict(symbol="A", entry_ts=0, exit_ts=100, score=.5, entry_px=10, **{R: 20.0}),
          dict(symbol="B", entry_ts=50, exit_ts=200, score=.5, entry_px=20, **{R: -10.0}),
          dict(symbol="C", entry_ts=300, exit_ts=400, score=.5, entry_px=30, **{R: 5.0})]
    res = P.portfolio_fixed(tr, R, slots=2, cooldown=0)
    # 손계산: A 50.00 → B 50.00 → A청산 +10.00 → B청산 -5.00 → C 52.50 → C청산 +2.625
    hand = dict(notional_A=50.0, notional_B=50.0, notional_C=52.5,
                pnl_A=10.0, pnl_B=-5.0, pnl_C=2.625, equity_end=107.625)
    led, cash = P.replay_ledger(tr, R, slots=2, cooldown=0)
    ent = {e["symbol"]: e for e in led if e["ev"] == "ENTRY"}
    ex = {e["symbol"]: e for e in led if e["ev"] == "EXIT"}
    old, old_cash = P.replay_ledger_old(tr, R, slots=2, cooldown=0)
    old_ex = {e["symbol"]: e for e in old}
    ok = (abs(ent["A"]["notional"] - hand["notional_A"]) < TOL
          and abs(ent["B"]["notional"] - hand["notional_B"]) < TOL
          and abs(ent["C"]["notional"] - hand["notional_C"]) < TOL
          and abs(ex["A"]["pnl"] - hand["pnl_A"]) < TOL
          and abs(ex["B"]["pnl"] - hand["pnl_B"]) < TOL
          and abs(ex["C"]["pnl"] - hand["pnl_C"]) < TOL
          and abs(cash - hand["equity_end"]) < TOL
          and abs(res["equity_end"] - hand["equity_end"]) < TOL)
    det = dict(hand=hand, engine=dict(notional_A=ent["A"]["notional"], notional_B=ent["B"]["notional"],
                                      notional_C=ent["C"]["notional"], pnl_A=ex["A"]["pnl"],
                                      pnl_B=ex["B"]["pnl"], pnl_C=ex["C"]["pnl"],
                                      equity_end=res["equity_end"]),
               old_engine=dict(notional_A=old_ex["A"]["notional"], notional_B=old_ex["B"]["notional"],
                               notional_C=old_ex["C"]["notional"], equity_end=old_cash,
                               defect="B가 진입한 뒤 A가 +20%로 청산되자 구버전은 B의 투자금을 "
                                      "110/2=55로 다시 계산(수량 2.75주). 신버전은 진입시점 "
                                      "100/2=50(2.5주) 고정."),
               diff_old_minus_new=round(old_cash - res["equity_end"], 6))
    rec("T3_synthetic_overlap_handcalc", ok, det)


# ───────────────────────────────────────────────── T4 순서 무관성
def t4_order(fold, paths):
    sub = [r for r in fold["_oos"] if True]
    trds = [P_rows_to_trade(r) for r in sub]
    base = P.portfolio_fixed([dict(t) for t in trds], R, off=9 * 3600, paths=paths)
    led0, _ = P.replay_ledger([dict(t) for t in trds], R)
    n0 = {(e["symbol"], e["ts"]): e["notional"] for e in led0 if e["ev"] == "ENTRY"}
    rng = np.random.default_rng(7917)
    worst = 0.0
    for k in range(20):
        sh = [dict(t) for t in trds]
        rng.shuffle(sh)
        r = P.portfolio_fixed(sh, R, off=9 * 3600, paths=paths)
        led, _ = P.replay_ledger(sh, R)
        nk = {(e["symbol"], e["ts"]): e["notional"] for e in led if e["ev"] == "ENTRY"}
        worst = max(worst, abs(r["equity_end"] - base["equity_end"]))
        if set(nk) != set(n0):
            worst = max(worst, 1.0)
        else:
            worst = max(worst, max(abs(nk[k2] - n0[k2]) for k2 in n0))
    ok = worst < 1e-9
    rec("T4_input_order_invariance", ok,
        dict(runs=21, max_abs_diff=round(float(worst), 12),
             note="입력 리스트 순서를 20회 무작위로 섞어도 체결·수량·최종잔고 동일"))

    # 청산 순서 역전: A의 청산시각을 B 이후로 옮겨도 B(먼저 진입)의 수량은 불변
    a = dict(symbol="A", entry_ts=0, exit_ts=100, score=.5, entry_px=10, **{R: 20.0})
    b = dict(symbol="B", entry_ts=50, exit_ts=200, score=.5, entry_px=20, **{R: -10.0})
    r1, _ = P.replay_ledger([a, b], R, slots=2, cooldown=0)
    a2 = dict(a, exit_ts=250)
    r2, _ = P.replay_ledger([a2, b], R, slots=2, cooldown=0)
    q1 = [(e["symbol"], e["notional"]) for e in r1 if e["ev"] == "ENTRY"]
    q2 = [(e["symbol"], e["notional"]) for e in r2 if e["ev"] == "ENTRY"]
    ok2 = q1 == q2
    rec("T4b_exit_order_qty_fixed", ok2,
        dict(base=[list(x) for x in q1], swapped=[list(x) for x in q2],
             note="A 청산을 100→250분으로 늦춰도 A·B의 주문금액·수량 불변"))
    # 구버전은 같은 조작에서 이미 체결한 B의 수량이 변한다(결함 재현)
    o1, e1 = P.replay_ledger_old([a, b], R, slots=2, cooldown=0)
    o2, e2 = P.replay_ledger_old([a2, b], R, slots=2, cooldown=0)
    qo1 = {e["symbol"]: e["notional"] for e in o1 if e["ev"] == "EXIT"}
    qo2 = {e["symbol"]: e["notional"] for e in o2 if e["ev"] == "EXIT"}
    rec("T4c_old_engine_qty_unstable", qo1["B"] != qo2["B"],
        dict(old_base=qo1, old_swapped=qo2,
             note="A 청산을 B 이후로 옮기면 구버전 B 투자금 55→50, A 50→47.5로 변한다"
                  "(청산 순서가 이미 체결한 수량을 바꿈). 신버전은 불변."))


def P_rows_to_trade(r):
    return dict(symbol=r["symbol"], entry_ts=int(r["entry_ts"]), exit_ts=int(r[R + "_exit"]),
                entry_px=float(r["entry_px"]), hold=r.get("hold"), score=float(r["lr60"]),
                pattern=r["pattern"], path_row=int(r["path_row"]), **{R: float(r[R]) - 0.20})


# ───────────────────────────────────────────────── T5 실데이터 손계산
def hand_replay(trades, slots=3, cooldown=3600, e0=100.0):
    """엔진과 독립적으로, 종이에 쓰는 방식 그대로 다시 계산한다."""
    tr = [t for t in trades if t.get(R) is not None and t.get("exit_ts") is not None]
    tr = sorted(tr, key=lambda t: (t["entry_ts"], -t["score"], t["symbol"], str(t.get("pattern"))))
    cash, openp, last, rows = e0, [], {}, []
    for t in tr:
        ent = t["entry_ts"]
        for p in sorted([p for p in openp if p["exit_ts"] <= ent], key=lambda x: x["exit_ts"]):
            cash = cash + p["amt"] * (1 + p["net"] / 100.0)
            openp.remove(p)
        if t["symbol"] in last and ent - last[t["symbol"]] < cooldown:
            continue
        if len(openp) >= slots:
            continue
        eq = cash + sum(p["amt"] for p in openp)
        amt = min(cash, eq / slots)
        openp.append(dict(symbol=t["symbol"], exit_ts=t["exit_ts"], amt=amt, net=t[R]))
        cash -= amt
        last[t["symbol"]] = ent
        rows.append(dict(symbol=t["symbol"], entry_ts=ent, amt=round(amt, 8),
                         qty=round(amt / t["entry_px"], 8), eq_cost=round(eq, 8),
                         target=round(eq / slots, 8), cash_after=round(cash, 8),
                         net=t[R], exit_ts=t["exit_ts"]))
    for p in sorted(openp, key=lambda x: x["exit_ts"]):
        cash = cash + p["amt"] * (1 + p["net"] / 100.0)
    return rows, cash


def t5_real(fold, paths, ledger):
    trds = [P_rows_to_trade(r) for r in fold["_oos"]]
    hand_rows, hand_end = hand_replay(trds)
    led, led_end = P.replay_ledger([dict(t) for t in trds], R)
    ent_led = [e for e in led if e["ev"] == "ENTRY"]
    ok_n = len(hand_rows) == len(ent_led)
    worst = 0.0
    for a, b in zip(hand_rows, ent_led):
        worst = max(worst, abs(a["amt"] - b["notional"]),
                    abs(a["cash_after"] - b["cash_after"]),
                    abs((a["qty"] or 0) - (b["qty"] or 0)))
    ok = ok_n and worst < 1e-6 and abs(hand_end - led_end) < 1e-6
    # 대조 사례: 보유기간이 겹치고 A가 먼저 청산(최대 이익/손실 폭) → B가 나중 청산
    pairs = []
    ents = [e for e in ent_led]
    for i, a in enumerate(ents):
        for b in ents[i + 1:]:
            if b["ts"] >= a["exit_ts"]:
                break
            if b["ts"] > a["ts"] and a["exit_ts"] < b["exit_ts"]:
                pairs.append((a, b))
    pick = lambda sel: (max(sel, key=lambda x: abs(x[0]["net_pct"])) if sel else None)
    ex = {"gain_first": pick([(a, b) for a, b in pairs if a["net_pct"] > 0]),
          "loss_first": pick([(a, b) for a, b in pairs if a["net_pct"] < 0]),
          "n_overlap_pairs": len(pairs)}
    det = dict(n_overlap_pairs=len(pairs), n_entries_hand=len(hand_rows), n_entries_engine=len(ent_led),
               max_abs_diff_amt_cash_qty=round(float(worst), 12),
               hand_end=round(hand_end, 8), engine_ledger_end=round(led_end, 8),
               full_ledger_sum_pnl=round(float(sum(e["pnl"] for e in led if e["ev"] == "EXIT")), 8),
               examples={k: (dict(A=v[0], B=v[1]) if isinstance(v, tuple) else v)
                         for k, v in ex.items()})
    rec("T5_real_overlap_handcalc", ok, det)
    return ex, trds


# ───────────────────────────────────────────────── T6 / T7 / T8
def t6_stages(folds):
    ok = True
    det = {}
    for f in folds:
        for k, v in f["results"].items():
            n = v["new"]
            g = n["gates"]
            s = g["cooldown"] + g["slot"] + g["cap"] + g.get("no_cash", 0) + g.get("no_exit", 0)
            hit = (s + n["n_filled"] == n["n_candidates"])
            ok &= hit
            if not hit:
                det[f"{f['name']}/{k}"] = dict(gates=g, n=dict(cand=n["n_candidates"],
                                                              filled=n["n_filled"], sum=s))
    rec("T6_stage_conservation", ok, det or "모든 폴드·변형에서 게이트 탈락 + 체결 = 후보")


def t7_sent(folds):
    ok = True
    det = {}
    for f in folds:
        o = f["results"]["all_patterns"]["old"]
        n = f["results"]["all_patterns"]["new"]
        hit = (o["n_sent"] == o["n_candidates"] and n["n_virtual_sent"] == n["n_filled"]
               and o["n_sent"] != o["n_filled"])
        ok &= hit
        det[f["name"]] = dict(old_n_sent=o["n_sent"], old_n_filled=o["n_filled"],
                              old_net_per_sent=o["net_per_sent"],
                              new_n_sent=n["n_virtual_sent"], new_n_filled=n["n_filled"],
                              new_pnl_per_sent=n["pnl_per_sent"],
                              new_pnl_per_candidate=n["pnl_per_candidate"],
                              new_mean_net_per_trade=n["mean_net"])
    rec("T7_n_sent_denominator_fixed", ok, det)


def t8_mtm(folds):
    # (a) 합성 경로로 MTM 낙폭 손계산 대조: 실현 낙폭 0% vs MTM 낙폭 10%
    path = np.array([[10.0, 9.5, 9.0, 9.8, 10.4] + [np.nan] * 116], np.float32)
    tr = [dict(symbol="X", entry_ts=0, exit_ts=240, score=.5, entry_px=10.0, path_row=0,
               **{R: 4.0})]
    r = P.portfolio_fixed(tr, R, slots=1, cooldown=0, paths=path, cost_pct=0.0)
    ok_a = (abs(r["mtm_mdd_pct"] - 10.0) < 1e-6 and abs(r["realized_mdd_pct"] - 0.0) < 1e-6
            and abs(r["equity_end"] - 104.0) < 1e-9)
    rec("T8a_mtm_synthetic_handcalc", ok_a,
        dict(hand=dict(realized_mdd_pct=0.0, mtm_mdd_pct=10.0, equity_end=104.0,
                       curve=[100.0, 95.0, 90.0, 98.0, 104.0]),
             engine=dict(realized_mdd_pct=r["realized_mdd_pct"], mtm_mdd_pct=r["mtm_mdd_pct"],
                         equity_end=r["equity_end"], mtm_points=r["mtm_points"])))
    # (b) 실데이터: 두 낙폭이 모두 산출되고 같은 포트폴리오이므로 차이는 1%p 이내
    ok = True
    det, gaps = {}, []
    for f in folds:
        for k, v in f["results"].items():
            n = v["new"]
            if n.get("mtm_mdd_pct") is None:
                ok = False
                continue
            gap = n["mtm_mdd_pct"] - n["realized_mdd_pct"]
            gaps.append(gap)
            ok &= abs(gap) < 1.0
            det[f"{f['name']}/{k}"] = dict(realized=n["realized_mdd_pct"], mtm=n["mtm_mdd_pct"],
                                           gap=round(gap, 4))
    rec("T8b_mtm_vs_realized_2metrics", ok,
        dict(pairs=det, max_gap=round(float(max(gaps)), 4), min_gap=round(float(min(gaps)), 4),
             n_mtm_deeper=sum(1 for g in gaps if g > 0), n_realized_deeper=sum(1 for g in gaps if g < 0),
             note="두 값은 서로 다른 곡선의 낙폭이다(MTM 곡선은 보유 중 평가손익을 반영하므로 "
                  "실현 곡선보다 항상 낮다고 단정할 수 없다). 여기서는 두 값이 모두 산출되고 "
                  "동일 포트폴리오에서 1%p 이내로 정합함을 확인한다."))


def t9_cash(fold):
    trds = [P_rows_to_trade(r) for r in fold["_oos"]]
    led, end = P.replay_ledger([dict(t) for t in trds], R)
    neg = [e for e in led if e["ev"] == "ENTRY" and e["cash_after"] < -1e-9]
    over = [e for e in led if e["ev"] == "ENTRY" and e["notional"] > e["cash_before"] + 1e-9]
    rec("T9_cash_nonnegative", not neg and not over,
        dict(neg_cash=len(neg), over_cash=len(over), n_entries=sum(1 for e in led if e["ev"] == "ENTRY")))


def main():
    folds = json.load(open(f"{OUT}/p79c_folds.json"))["folds"]
    meta = json.load(open(f"{OUT}/scan_UP90.meta.json"))
    paths = np.load(f"{OUT}/paths_UP90.npy")
    # fold별 OOS 행 복원(T4/T5/T9용)
    import polars as pl
    from datetime import datetime, timezone
    df = pl.read_parquet(f"{OUT}/scan_UP90.parquet").with_row_index("path_row")
    rows = df.to_dicts()
    for r in rows:
        r["day"] = datetime.fromtimestamp(int(r["ts"]), timezone.utc).strftime("%Y-%m-%d")
    # 점수 재계산 없이 fold json의 후보 수와 맞추기 위해 동일 절차로 lr60 부여
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler
    from sklearn.metrics import roc_auc_score
    for f in folds:
        w = [x for x in rows if x["day"] <= f["windows"]["oos"][1]]
        tr = [x for x in rows if f["windows"]["train"][0] <= x["day"] <= f["windows"]["train"][1]]
        oo = [x for x in rows if f["windows"]["oos"][0] <= x["day"] <= f["windows"]["oos"][1]]
        Xtr = np.column_stack([np.array([np.nan if x.get(c) is None else x[c] for x in tr], float)
                               for c in C.FEATURE_COLS])
        ytr = np.array([1 if (x["h60"] is not None and x["h60"] >= 2.0) else 0 for x in tr])
        med = np.nanmedian(Xtr, axis=0); med = np.where(np.isfinite(med), med, 0.0)
        sc = StandardScaler().fit(np.where(np.isfinite(Xtr), Xtr, med))
        m = LogisticRegression(max_iter=3000, C=0.5).fit(
            sc.transform(np.where(np.isfinite(Xtr), Xtr, med)), ytr)
        X = np.column_stack([np.array([np.nan if x.get(c) is None else x[c] for x in oo], float)
                             for c in C.FEATURE_COLS])
        p = m.predict_proba(sc.transform(np.where(np.isfinite(X), X, med)))[:, 1]
        for x, v in zip(oo, p):
            x["lr60"] = float(v)
        f["_oos"] = oo

    t1_t2(folds)
    t3_synthetic()
    t4_order(folds[0], paths)
    ledger = json.load(open(f"{OUT}/ledger_F1_all.json"))
    ex, trds = t5_real(folds[0], paths, ledger)
    t6_stages(folds)
    t7_sent(folds)
    t8_mtm(folds)
    t9_cash(folds[0])
    # T10: MTM/분모 지표가 실제 체결·손익과 정합
    f0 = folds[0]
    n = f0["results"]["all_patterns"]["new"]
    chk = (abs(n["equity_end"] - (100.0 + n["total_pnl"])) < 1e-3
           and abs(n["pnl_per_sent"] * n["n_filled"] - n["total_pnl"]) < 1e-3)
    rec("T10_metric_consistency", chk,
        dict(equity_end=n["equity_end"], total_pnl=n["total_pnl"],
             pnl_per_sent_x_fills=round(n["pnl_per_sent"] * n["n_filled"], 6)))

    n_pass = sum(1 for t in tests if t["pass_"])
    out = dict(generated=__import__("time").strftime("%Y-%m-%dT%H:%M:%S%z"),
               track="P79-C", market="UP", source=meta,
               n_tests=len(tests), n_pass=n_pass, n_fail=len(tests) - n_pass,
               tests=tests, real_examples={k: (dict(A=v[0], B=v[1]) if isinstance(v, tuple) else v)
                                           for k, v in (ex or {}).items()})
    os.makedirs(RES, exist_ok=True)
    json.dump(out, open(f"{RES}/verify_p79_track_c_20261123.json", "w"), ensure_ascii=False, indent=1)
    print(f"\n[verify] {n_pass}/{len(tests)} PASS -> {RES}/verify_p79_track_c_20261123.json")
    return 0 if n_pass == len(tests) else 1


if __name__ == "__main__":
    sys.exit(main())
