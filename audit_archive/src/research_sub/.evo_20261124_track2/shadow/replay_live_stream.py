#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제82차 트랙C — 실시간 GEN3 신호 스트림 재현(동일 스트림 3슬롯 A/B).

목적
  · 라이브 `forward_trades_gen3.json`의 **실제 신호 1건·실제 decision 시각**을 그대로 받아,
    같은 스트림에 A(기존)·B(09~13 진입 배제)를 3슬롯으로 굴린다. 후보를 새로 만들지 않는다.
  · 재생이 실시간 GEN3 원장과 같은 체결가·손익을 내는지 대조한다(엔진 회귀 검증).
  · 발견 구간(11-18~11-23)이므로 **성과 근거가 아니라 대조용**이다.

사용: python3 replay_live_stream.py [--out replay_live_stream.json]
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
from collections import defaultdict

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import tg_engine as E  # noqa: E402

WS = "<WORKSPACE>"
SRC = f"{WS}/scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json"
UP_DB = f"{WS}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")


def ro(db):
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    con.execute("PRAGMA query_only=ON")
    return con


def load_bars(symbols):
    con = ro(UP_DB)
    out = {}
    for s in symbols:
        rows = con.execute(
            "SELECT CAST(strftime('%s', ts_utc) AS INTEGER), open, high, low, close, volume "
            "FROM candles_1m WHERE market=? ORDER BY ts_utc", (s,)).fetchall()
        if rows:
            out[s] = np.array([[r[0], r[1], r[2], r[3], r[4], r[5]] for r in rows], float)
    con.close()
    return out


def main():
    ap_out = "replay_live_stream.json"
    for i, a in enumerate(sys.argv):
        if a == "--out" and i + 1 < len(sys.argv):
            ap_out = sys.argv[i + 1]
    src = json.load(open(SRC))
    sigs = [t for t in (src["closed"] + src["open"] + src["pending"]) if t.get("decision_epoch")]
    sigs.sort(key=lambda t: (t["decision_epoch"], t["symbol"]))
    bars = load_bars(sorted({t["symbol"] for t in sigs}))
    rows = []
    match_entry = match_exit = 0
    diffs_entry, diffs_pnl = [], []
    for t in sigs:
        b = bars.get(t["symbol"])
        if b is None:
            continue
        ts, o, h, l, c, v = (b[:, j] for j in range(6))
        dec = int(t["decision_epoch"])
        entry_ts, entry_px, why = E.fill_from_bars(ts, o, c, dec)
        row = dict(symbol=t["symbol"], signal_ts=int(t["signal_bar_epoch"]), decision_epoch=dec,
                   entry_gate_ts=E.entry_gate_ts(dec), id=t.get("id"))
        if entry_ts is None:
            row.update(entry_ts=None, entry_px=None, exit_ts=None, exit_px=None, net=None)
            rows.append(row)
            continue
        ex_ts, ex_px, ex_reason = E.exit_from_bars(ts, c, entry_ts)
        net = E.net_pnl_pct(entry_px, ex_px) if ex_px else None
        row.update(entry_ts=int(entry_ts), entry_px=float(entry_px), exit_ts=ex_ts,
                   exit_px=ex_px, exit_reason=ex_reason, net=(round(net, 4) if net is not None else None))
        rows.append(row)
        # 회귀 대조: 원장 체결가·손익과 비교
        if t.get("entry_ts_epoch") and int(t["entry_ts_epoch"]) == int(entry_ts):
            match_entry += 1
            diffs_entry.append(abs(float(t.get("entry_price") or 0) - float(entry_px)))
        if t.get("status") == "closed" and t.get("pnl_pct") is not None and net is not None:
            match_exit += 1
            diffs_pnl.append(abs(float(t["pnl_pct"]) - net))

    def run(gate):
        sim = E.ArmSim(name="B_gate" if gate else "A_base")
        blocked = []
        for r in rows:
            if r["entry_ts"] is None or r["net"] is None:
                continue
            if gate and not E.gate_decision(r["entry_ts"])[0]:
                ev = sim.consider(r["symbol"], r["entry_ts"], r["exit_ts"], r["entry_px"],
                                  r["exit_px"], r.get("exit_reason") or "120분 만기",
                                  r["signal_ts"], r["decision_epoch"], counterfactual_only=True)
                blocked.append(ev)
                continue
            sim.consider(r["symbol"], r["entry_ts"], r["exit_ts"], r["entry_px"], r["exit_px"],
                         r.get("exit_reason") or "120분 만기", r["signal_ts"], r["decision_epoch"])
        sim.finish()
        m = sim.metrics()
        return m, blocked

    A, _ = run(False)
    B, blk = run(True)
    cf = [e["net"] for e in blk if e.get("net") is not None]
    res = dict(
        rule=E.RULE, rule_hash=E.rule_hash(),
        source=SRC, n_signals=len(sigs), n_rows=len(rows),
        n_fillable=sum(1 for r in rows if r["entry_ts"]),
        n_expired=sum(1 for r in rows if r["entry_ts"] is None),
        regression=dict(
            n_entry_price_match=match_entry, max_entry_price_abs_diff=max(diffs_entry) if diffs_entry else None,
            n_pnl_match=match_exit, mean_abs_pnl_diff=round(float(np.mean(diffs_pnl)), 4) if diffs_pnl else None,
            max_abs_pnl_diff=round(float(np.max(diffs_pnl)), 4) if diffs_pnl else None,
            note="차이는 (a) 원장이 만기보다 이른 봉 종가로 청산한 457건의 청산규칙 차이와 (b) 원장 CLOSED_KEEP=600 절단에서 온다."),
        A=dict(m["metrics"] if False else {k: A[k] for k in ("n_fills", "portfolio_return_pct", "total_pnl",
                                                              "mean_net", "win_rate", "realized_mdd_pct", "gates")}),
        B=dict({k: B[k] for k in ("n_fills", "portfolio_return_pct", "total_pnl", "mean_net",
                                  "win_rate", "realized_mdd_pct", "gates")}),
        delta_portfolio_pct=round(B["portfolio_return_pct"] - A["portfolio_return_pct"], 4),
        blocked=dict(n=len(cf), mean_net_pct=round(float(np.mean(cf)), 4) if cf else None,
                     sum_net_pct=round(float(np.sum(cf)), 4) if cf else None,
                     win_rate=round(float(np.mean([x > 0 for x in cf])), 4) if cf else None,
                     ci95=E.bootstrap_ci(cf)),
        window=[E.kst_day(min(r["entry_ts"] for r in rows if r["entry_ts"])),
                E.kst_day(max(r["entry_ts"] for r in rows if r["entry_ts"]))],
        label=E.RULE["label"],
        caveat="발견 구간(11-18~23). 성과 근거가 아니며, 실시간 스트림의 3슬롯 회계 대조용이다.",
    )
    os.makedirs(OUT, exist_ok=True)
    p = os.path.join(OUT, ap_out)
    json.dump(res, open(p, "w"), ensure_ascii=False, indent=1)
    print("wrote", p)
    print(json.dumps({k: res[k] for k in ("n_signals", "n_fillable", "n_expired", "regression",
                                          "A", "B", "delta_portfolio_pct", "blocked")},
                     ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
