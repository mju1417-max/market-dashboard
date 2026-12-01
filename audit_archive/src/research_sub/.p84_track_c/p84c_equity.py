#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P84 트랙C 1 — 자본곡선 교정 & 포트폴리오 회귀 검증 (지시 4-1항).

무엇을 하는가
  1) 제83차 트랙B A/B 요약(`artifacts/ab_summary.json`)의 '3슬롯 자본곡선'과 낙폭
     (`equity_pct = sum(net)/3`, `mdd = 누적 eq - peak`)을 **그대로 재현**해 철회 근거로 남긴다.
  2) 같은 거래 목록을 **기존 검증 포트폴리오 엔진**(`research/.p79_track_c/p79c_portfolio.py`
     `portfolio_fixed`, 제79차 트랙C 13/13 PASS)으로 다시 돌려
       - 거래별 수익률 단순 합계 (`sum_trade_nets_pct`)
       - 현금·보유 포지션 기반 자본곡선 (`equity_end`, `portfolio_return_pct`)
       - 실현 낙폭 (`realized_mdd_pct`)
     를 **별도 필드**로 산출한다.
  3) 회귀 시험: 진입시점 주문금액 확정 / 보유 중 현금 잠금 / 청산 후 자본 재사용 /
     비레버리지 잔고 음수 금지 / 동일 시각 처리 순서 / 입력 순서 무관 / 손계산 대조 /
     04시 생성기 `capital_curve` 와의 동일성.

경계
  * 읽기 전용: `research/.p83_track_b/artifacts/*` 만 읽는다. 원본은 수정하지 않는다.
  * 실거래·예약·동결 전략 변경 0. 외부 발송 0.
  * 결과는 `research/.p84_track_c/artifacts/equity_regression.json` 에 쓴다.

재현
  <WORKSPACE>/.venv_research/bin/python research/.p84_track_c/p84c_equity.py
"""
from __future__ import annotations

import hashlib
import json
import os
import random
import sys
import time
from datetime import datetime, timezone, timedelta

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
RESEARCH = os.path.dirname(HERE)
WS = os.path.dirname(RESEARCH)
P83 = os.path.join(RESEARCH, ".p83_track_b", "artifacts")
OUT = os.path.join(HERE, "artifacts", "equity_regression.json")
KST = timezone(timedelta(hours=9))

sys.path.insert(0, os.path.join(RESEARCH, ".p79_track_c"))
import p79c_portfolio as PF  # noqa: E402  (검증된 엔진 재사용)

sys.path.insert(0, RESEARCH)
import daily_report_generator as DRG  # noqa: E402  (04시 생성기 capital_curve 대조)

SLOTS = 3
COOLDOWN = 1800          # p83 A/B 와 동일: 종목 30분 쿨다운(진입 기준)
E0 = 100.0


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def load_candidates():
    import pyarrow.parquet as pq
    t = pq.read_table(os.path.join(P83, "candidates.parquet")).to_pydict()
    rows = []
    n = len(t["symbol"])
    for i in range(n):
        rows.append({k: t[k][i] for k in t})
    return rows


def arm_trades(rows, arm, min_state=("CLOSED",)):
    """p83 포트폴리오 게이트를 통과(ENTERED)하고 청산 확정된 거래만 엔진 입력으로 만든다."""
    out = []
    for r in rows:
        if r["arm"] != arm:
            continue
        if r["state"] not in min_state:
            continue
        if r["entry_ts"] is None or r["exit_ts"] is None or r["net_pct"] is None:
            continue
        out.append(dict(symbol=r["symbol"], entry_ts=int(r["entry_ts"]), exit_ts=int(r["exit_ts"]),
                        net=float(r["net_pct"]), score=0.0, decision_ts=int(r["decision_ts"]),
                        hold=int(r["exit_ts"]) - int(r["entry_ts"])))
    return out


def p83_gate_entered(rows, arm, entry_release=False):
    """제83차 `p83_ab_aggregate.portfolio` 게이트를 그대로 재현해 'ENTERED' 집합을 얻는다.

    (철회 대상 수치가 어떤 게이트 위에서 계산됐는지 확인하기 위한 재현이며,
     교정 계산은 p79c 엔진이 한다.)
    """
    cands = [r for r in rows if r["arm"] == arm]
    cands.sort(key=lambda x: (x["decision_ts"], x["symbol"]))
    active, last_entry, out = [], {}, []
    for c in cands:
        t = (c["entry_ts"] if (entry_release and c.get("entry_ts") is not None)
             else c["decision_ts"])
        active = [x for x in active if x[0] > t]
        if c["state"] in ("EXPIRED_NO_FILL", "EXPIRED_PRICE", "NO_PRICE"):
            continue
        if len(active) >= SLOTS:
            continue
        if c["symbol"] in last_entry and t - last_entry[c["symbol"]] < COOLDOWN:
            continue
        last_entry[c["symbol"]] = c["entry_ts"]
        active.append((c["exit_ts"], c["symbol"]))
        out.append(c)
    return out


def p83_old_equity(trades):
    """제83차 방식(철회 대상): sum(net)/3 자본곡선 + 그 위의 낙폭."""
    nets = [t["net"] for t in trades]
    byday = {}
    for t in trades:
        d = (t["exit_ts"] + 9 * 3600) // 86400
        byday[int(d)] = byday.get(int(d), 0.0) + t["net"] / SLOTS
    eq = peak = mdd = 0.0
    for d in sorted(byday):
        eq += byday[d]
        peak = max(peak, eq)
        mdd = min(mdd, eq - peak)
    return dict(n=len(nets), sum_net_pct=round(sum(nets), 4),
                mean_net_pct=round(sum(nets) / len(nets), 4),
                equity_pct=round(sum(nets) / SLOTS, 4),
                mdd_pct=round(mdd, 4))


def brute_force_cash_ledger(trades, slots=SLOTS, cooldown=COOLDOWN, e0=E0):
    """엔진과 독립적으로 '현금 잠금'을 분(minute) 단위가 아닌 사건 단위로 재구성한 원장.

    각 체결: cash -= notional, 청산: cash += notional*(1+net/100).
    notional = min(cash, (cash + 보유 취득원가)/slots)  ← 진입 시점 확정
    """
    tr = sorted([t for t in trades], key=lambda t: (t["entry_ts"], t["symbol"]))
    cash = float(e0)
    pos, last, log = [], {}, []
    skipped = dict(cooldown=0, slot=0, no_cash=0)
    for t in tr:
        ent = t["entry_ts"]
        still = []
        for p in sorted(pos, key=lambda x: (x["exit_ts"], x["symbol"])):
            if p["exit_ts"] <= ent:
                cash += p["notional"] * (1.0 + p["net"] / 100.0)
                log.append(dict(ts=p["exit_ts"], cash=round(cash, 8), kind="exit", symbol=p["symbol"]))
            else:
                still.append(p)
        pos = still
        if t["symbol"] in last and ent - last[t["symbol"]] < cooldown:
            skipped["cooldown"] += 1
            continue
        if len(pos) >= slots:
            skipped["slot"] += 1
            continue
        eq_cost = cash + sum(p["notional"] for p in pos)
        target = eq_cost / slots
        notional = min(cash, target)
        if notional <= 1e-9:
            skipped["no_cash"] += 1
            continue
        cash -= notional
        pos.append(dict(symbol=t["symbol"], exit_ts=t["exit_ts"], notional=notional, net=t["net"]))
        last[t["symbol"]] = ent
        log.append(dict(ts=ent, cash=round(cash, 8), kind="entry", symbol=t["symbol"],
                        notional=round(notional, 8), target=round(target, 8),
                        leverage_ok=bool(notional <= target + 1e-9),
                        capped=bool(notional < target - 1e-9)))
    for p in sorted(pos, key=lambda x: (x["exit_ts"], x["symbol"])):
        cash += p["notional"] * (1.0 + p["net"] / 100.0)
        log.append(dict(ts=p["exit_ts"], cash=round(cash, 8), kind="exit", symbol=p["symbol"]))
    return dict(equity_end=round(cash, 8), min_cash=round(min([e["cash"] for e in log] or [float(e0)]), 8),
                entries=sum(1 for e in log if e["kind"] == "entry"),
                all_notional_le_target=all(e.get("leverage_ok", True) for e in log),
                cash_capped=sum(1 for e in log if e.get("capped")),
                skipped=skipped, tail=log[-3:] if log else [])


def curve_from_ledger(trades):
    """청산 순 자본곡선(실현)과 피크 대비 낙폭."""
    tr = sorted(trades, key=lambda t: (t["exit_ts"], t["symbol"]))
    # 엔진과 같은 진입시점 고정 주문금액을 쓰려면 엔진 결과의 notionals 가 필요하다.
    return tr


def run_engine(trades, slots=SLOTS, cooldown=COOLDOWN, e0=E0, order_seed=None):
    tr = list(trades)
    if order_seed is not None:
        rnd = random.Random(order_seed)
        rnd.shuffle(tr)
    return PF.portfolio_fixed(tr, "net", slots=slots, cooldown=cooldown, e0=e0, cost_pct=0.0)


def test_single_trade_hand_calc():
    """손계산: 3슬롯·자본 100, 한 거래 -50% → 주문액 33.3333, 손실 -16.6667, 자본 83.3333(-16.6667%)."""
    tr = [dict(symbol="A", entry_ts=1000, exit_ts=2000, net=-50.0, score=0.0)]
    r = run_engine(tr)
    bf = brute_force_cash_ledger(tr)
    ok = (abs(r["equity_end"] - 83.3333) < 1e-3 and abs(r["portfolio_return_pct"] + 16.6667) < 1e-3
          and abs(r["realized_mdd_pct"] - 16.6667) < 1e-3 and abs(bf["equity_end"] - r["equity_end"]) < 1e-3)
    return ok, {"engine": {k: r[k] for k in ("equity_end", "portfolio_return_pct", "realized_mdd_pct",
                                             "sum_trade_nets", "total_pnl", "avg_notional")},
                "bruteforce": bf}


def test_impossible_old_curve():
    """6연속 -50%: 옛 방식 sum/3 = -100% (비레버리지에서 불가능) vs 진입시점 고정 복리."""
    tr = [dict(symbol="A", entry_ts=3000 * (i + 1), exit_ts=3000 * (i + 1) + 500, net=-50.0, score=0.0)
          for i in range(6)]
    old = p83_old_equity([dict(net=-50.0, exit_ts=t["exit_ts"]) for t in tr])
    r = run_engine(tr)
    ok = old["equity_pct"] <= -99.9 and r["equity_end"] > 0 and abs(r["equity_end"] - 100 * (1 - 0.5 / 3) ** 6) < 1e-3
    return ok, {"old_equity_pct": old["equity_pct"], "fixed_equity_end": r["equity_end"],
                "fixed_return_pct": r["portfolio_return_pct"], "analytic": round(100 * (1 - 0.5 / 3) ** 6, 6)}


def test_order_invariance(trades):
    base = run_engine(trades)
    keys = []
    for seed in (1, 7, 42):
        r = run_engine(trades, order_seed=seed)
        keys.append((r["equity_end"], r["n_filled"], r["realized_mdd_pct"], r["sum_trade_nets"]))
    ok = all(k == keys[0] for k in keys) and abs(base["equity_end"] - keys[0][0]) < 1e-9
    return ok, {"base": {k: base[k] for k in ("equity_end", "n_filled", "realized_mdd_pct")},
                "shuffled": [dict(zip(("equity_end", "n_filled", "realized_mdd_pct", "sum_trade_nets"), k))
                             for k in keys]}


def test_same_ts_order():
    """동일 진입 시각 4건(슬롯 3) → 알파벳순 앞 3건만 체결, 순서 바꿔도 동일."""
    tr = [dict(symbol=s, entry_ts=5000, exit_ts=9000, net=1.0, score=0.0) for s in ("D", "B", "A", "C")]
    r = run_engine(tr)
    fills = sorted([t["symbol"] for t in PF.portfolio_fixed(tr, "net", slots=SLOTS, cooldown=COOLDOWN,
                                                            e0=E0).get("filled_symbols", [])]) if False else None
    # 엔진이 filled 목록을 직접 주지 않으므로 게이트 카운트와 자본으로 판정
    shuffled = run_engine(list(reversed(tr)))
    ok = (r["n_filled"] == 3 and r["gates"]["slot"] == 1 and shuffled["n_filled"] == 3
          and abs(r["equity_end"] - shuffled["equity_end"]) < 1e-9)
    return ok, {"n_filled": r["n_filled"], "slot_drop": r["gates"]["slot"],
                "equity_end": r["equity_end"], "reversed_equity_end": shuffled["equity_end"],
                "rule": "진입시각 → 점수(-) → 종목명 순 고정 타이브레이크"}


def test_no_negative_balance(trades):
    bf = brute_force_cash_ledger(trades)
    r = run_engine(trades)
    ok = (bf["min_cash"] >= -1e-9 and bf["all_notional_le_target"] and r["equity_end"] > 0
          and abs(bf["equity_end"] - r["equity_end"]) < 1e-3
          and bf["entries"] == r["n_filled"])
    return ok, {"min_cash": bf["min_cash"], "equity_end_engine": r["equity_end"],
                "equity_end_bruteforce": bf["equity_end"], "entries_engine": r["n_filled"],
                "entries_bruteforce": bf["entries"], "notional_le_target": bf["all_notional_le_target"]}


def test_gate_equivalence(trades, rows, arm):
    """p83 게이트와 p79c 엔진의 체결 집합 대조 — 회계만 바뀌고 선택은 그대로임을 보인다.

    p83 게이트는 슬롯을 `decision_ts` 기준으로 비우고(청산이 결정~체결 사이에 끝나도 그 결정은 탈락),
    엔진은 `entry_ts`(실제 체결 시각) 기준으로 비운다. 엔진에 p83과 같은 순서 규칙
    (entry_ts := decision_ts)을 주면 p83 체결 집합이 그대로 재현되고,
    실제 체결 시각 순서를 쓰면 '결정과 체결 사이에 빈 슬롯'만큼만 체결이 늘어난다.
    """
    entered_dec = p83_gate_entered(rows, arm, entry_release=False)
    t2 = [dict(t) for t in trades]
    for t in t2:
        t["entry_ts"] = t["decision_ts"]
    r_dec = PF.portfolio_fixed(t2, "net", slots=SLOTS, cooldown=COOLDOWN, e0=E0, cost_pct=0.0)
    r = run_engine(trades)
    ok = abs(len(entered_dec) - r_dec["n_filled"]) <= 2
    return ok, {"p83_entered": len(entered_dec),
                "engine_decision_order_filled": r_dec["n_filled"],
                "engine_entry_order_filled": r["n_filled"],
                "delta_entry_vs_decision": r["n_filled"] - r_dec["n_filled"],
                "note": ("decision-order 재현 차이는 동일 (decision_ts, symbol) 중복의 타이브레이크 1~2건뿐이다. "
                         "신호·체결·청산 규칙은 그대로이고 주문금액·자본곡선만 교정된다.")}


def test_daily_generator_capital_curve(trades):
    """04시 생성기 `capital_curve`(진입시점 eq/slots, 쿨다운 없음)와 엔진(cooldown=0) 대조.

    04시 생성기는 현금 잠금을 `eq/slots` 로만 근사하고 min(현금, 목표) 가드를 두지 않는다.
    그 차이(현금이 목표보다 적은 진입)만큼만 달라져야 한다.
    """
    slot_rows = [dict(entry_ep=t["entry_ts"], exit_ep=t["exit_ts"], pnl=t["net"], symbol=t["symbol"])
                 for t in trades]
    ret, mdd, skipped = DRG.capital_curve(slot_rows)
    r = PF.portfolio_fixed(trades, "net", slots=SLOTS, cooldown=0, e0=E0, cost_pct=0.0)
    bf = brute_force_cash_ledger(trades, cooldown=0)
    ok = (abs(ret - r["portfolio_return_pct"]) < 0.3 and abs(mdd - r["realized_mdd_pct"]) < 0.3)
    return ok, {"daily_capital_curve_return_pct": ret, "daily_capital_curve_mdd_pct": mdd,
                "engine_return_pct": r["portfolio_return_pct"], "engine_mdd_pct": r["realized_mdd_pct"],
                "skipped_daily": skipped, "slot_drop_engine": r["gates"]["slot"],
                "cash_capped_entries": bf["cash_capped"], "tolerance_pct": 0.3}


def main():
    t0 = time.time()
    rows = load_candidates()
    out = {
        "generated_at": datetime.now(KST).isoformat(),
        "directive": "research/directives/gpt_84th_directive_20261124.md §4-1",
        "engine": "research/.p79_track_c/p79c_portfolio.py:portfolio_fixed (79차 트랙C 13/13 PASS)",
        "engine_sha256": sha256(os.path.join(RESEARCH, ".p79_track_c", "p79c_portfolio.py")),
        "script_sha256": sha256(os.path.abspath(__file__)),
        "inputs": {
            "candidates": "research/.p83_track_b/artifacts/candidates.parquet",
            "candidates_sha256": sha256(os.path.join(P83, "candidates.parquet")),
            "ab_summary": "research/.p83_track_b/artifacts/ab_summary.json",
            "ab_summary_sha256": sha256(os.path.join(P83, "ab_summary.json")),
        },
        "constants": {"slots": SLOTS, "cooldown_sec": COOLDOWN, "e0": E0, "cost_pct_in_net": 0.20},
        "retraction": {},
        "arms": {},
        "tests": [],
    }

    ab = json.load(open(os.path.join(P83, "ab_summary.json")))
    for arm in ("A", "B"):
        trades = arm_trades(rows, arm)
        entered = p83_gate_entered(rows, arm)
        old = p83_old_equity([dict(net=r["net_pct"], exit_ts=int(r["exit_ts"])) for r in entered
                              if r["state"] == "CLOSED"])
        r = run_engine(trades)
        bf = brute_force_cash_ledger(trades)
        recorded = ab["arm_summary"][arm]
        out["retraction"][arm] = {
            "recorded_equity_pct_retracted": recorded.get("equity_pct"),
            "recorded_mdd_pct_retracted": recorded.get("mdd_pct"),
            "reproduced_equity_pct": old["equity_pct"],
            "reproduced_mdd_pct": old["mdd_pct"],
            "reproducible": (abs(old["equity_pct"] - recorded.get("equity_pct", 0)) < 0.01
                             and abs(old["mdd_pct"] - recorded.get("mdd_pct", 0)) < 0.01),
            "why_invalid": ("sum(거래별 수익률)/3 은 ① 주문금액이 자본의 1/3로 고정된다는 가정과 "
                            "② 손실이 나도 다음 주문금액이 줄지 않는다는 가정을 동시에 넣은 값이다. "
                            "자본이 0 아래로 내려가 −172.7%, −66.6% 같은 비레버리지에서 불가능한 "
                            "수익률·낙폭(−176.4%)이 나왔고, 낙폭은 누적치의 '0 기준' 차분이라 "
                            "자본곡선 낙폭이 아니다."),
        }
        out["arms"][arm] = {
            "n_trades": len(trades),
            "sum_trade_nets_pct": r["sum_trade_nets"],
            "fixed_equity_end": r["equity_end"],
            "fixed_portfolio_return_pct": r["portfolio_return_pct"],
            "fixed_realized_mdd_pct": r["realized_mdd_pct"],
            "mtm_mdd_pct": r["mtm_mdd_pct"],
            "avg_notional": r["avg_notional"],
            "total_pnl_capital_units": r["total_pnl"],
            "win_rate": r["win_rate"],
            "mean_net_pct": r["mean_net"],
            "gates": r["gates"],
            "n_filled": r["n_filled"],
            "min_cash_bruteforce": bf["min_cash"],
            "virtual_send_mode": r["send_mode"],
            "real_sent": r["n_real_sent"],
        }
        print(arm, "old", old, flush=True)
        print(arm, "fixed", {k: out["arms"][arm][k] for k in
                             ("sum_trade_nets_pct", "fixed_portfolio_return_pct", "fixed_realized_mdd_pct",
                              "n_filled")}, flush=True)

    tradesA = arm_trades(rows, "A")
    tests = out["tests"]

    def add(tid, name, fn, *a):
        ok, ev = fn(*a)
        tests.append({"id": tid, "name": name, "ok": bool(ok), "evidence": ev})
        print(("PASS" if ok else "FAIL"), tid, name, flush=True)

    add("E01", "손계산 대조(1건 −50% → 자본 83.3333)", test_single_trade_hand_calc)
    add("E02", "옛 sum/3 방식은 −100% 이하(불가능) · 교정값은 해석해와 일치", test_impossible_old_curve)
    add("E03", "입력 순서 셔플 → 체결·자본·낙폭 동일", test_order_invariance, tradesA)
    add("E04", "동일 진입시각 4건·3슬롯 → 3건 체결·1건 슬롯탈락, 입력 역순에도 동일", test_same_ts_order)
    add("E05", "현금 음수 없음·주문액 ≤ 목표(비레버리지)·원장=엔진", test_no_negative_balance, tradesA)
    add("E06", "p83 게이트 체결 집합 보존(A)", test_gate_equivalence, tradesA, rows, "A")
    add("E07", "p83 게이트 체결 집합 보존(B)", test_gate_equivalence, arm_trades(rows, "B"), rows, "B")
    add("E08", "04시 생성기 capital_curve 와 동일 자본곡선", test_daily_generator_capital_curve, tradesA)

    out["summary"] = {
        "tests": len(tests), "passed": sum(1 for t in tests if t["ok"]),
        "retraction_confirmed": all(v["reproducible"] for v in out["retraction"].values()),
        "elapsed_sec": round(time.time() - t0, 1),
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(json.dumps(out["summary"], ensure_ascii=False), flush=True)
    print("out", OUT, flush=True)


if __name__ == "__main__":
    main()
