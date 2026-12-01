#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙C — 포트폴리오 회계 엔진(구버전 재현 / 신버전 진입시점 고정) + 단계별 분모.

구버전(portfolio_old): p78_strategy.portfolio() 원문 로직. 거래별 투자금을 **청산 시점**
  잔고(eq/slots)로 정해, 아직 열려 있는 동안 다른 포지션이 청산되면 그 손익이
  이미 체결된 포지션의 투자금에 섞인다. n_sent에 후보 수를 넣는다.

신버전(portfolio_fixed): 진입 시점의 가용현금과 빈 슬롯으로 주문금액·수량을 확정하고
  청산까지 고정한다. 청산 순서·입력 순서가 바뀌어도 체결 수량은 불변.
  실현손익 낙폭(realized)과 평가손익 포함 낙폭(MTM)을 분리 산출한다.
  분모를 스캔→후보→전략선정→게이트통과→가상발송→모의체결→확정청산으로 나눠 보존한다.
"""
from __future__ import annotations

import math

import numpy as np

E0 = 100.0
SLOTS = 3
COOLDOWN = 3600


# ────────────────────────────────────────────────────────────── 구버전(재현)
def portfolio_old(trades, rule, slots=SLOTS, cooldown=COOLDOWN, daily_cap=None, off=0):
    ts_key = "entry_ts"
    tr = [t for t in trades if t.get(rule) is not None and np.isfinite(t[rule])]
    tr.sort(key=lambda t: (t[ts_key], -t["score"]))
    open_until = []
    last = {}
    daycnt = {}
    filled, skip = [], dict(slot=0, cooldown=0, cap=0, nots=False)
    for t in tr:
        if t["exit_ts"] is None or not np.isfinite(t["exit_ts"]):
            skip["nots"] += 1
            continue
        ent = t[ts_key]
        open_until = [x for x in open_until if x > ent]
        if t["symbol"] in last and ent - last[t["symbol"]] < cooldown:
            skip["cooldown"] += 1
            continue
        day = (ent + off) // 86400
        if daily_cap is not None and daycnt.get(day, 0) >= daily_cap:
            skip["cap"] += 1
            continue
        if len(open_until) >= slots:
            skip["slot"] += 1
            continue
        open_until.append(t["exit_ts"])
        last[t["symbol"]] = ent
        daycnt[day] = daycnt.get(day, 0) + 1
        filled.append(t)
    n = len(filled)
    res = dict(rule=rule, n_candidates=len(tr), n_sent=len(tr), n_filled=n,
               fill_rate=round(n / len(tr), 4) if tr else None, skipped=skip)
    if n == 0:
        return res
    eq = E0
    peak = E0
    mdd = 0.0
    curve = []
    nets = []
    for t in sorted(filled, key=lambda x: x["exit_ts"]):
        notional = eq / slots                    # ← 결함: 청산 시점 잔고
        pnl = notional * t[rule] / 100.0
        eq += pnl
        nets.append(t[rule])
        peak = max(peak, eq)
        mdd = max(mdd, (peak - eq) / peak * 100.0)
        curve.append((t["exit_ts"], round(eq, 4)))
    nets = np.array(nets, float)
    res.update(mean_net=round(float(nets.mean()), 4),
               sd=round(float(nets.std(ddof=1)), 4) if n > 1 else None,
               win_rate=round(float((nets > 0).mean()), 4),
               sum_trade_nets=round(float(nets.sum()), 3),
               net_per_sent=round(float(nets.sum()) / len(tr), 4) if tr else None,
               win_rate_sent=round(float((nets > 0).sum()) / len(tr), 4) if tr else None,
               portfolio_return_pct=round((eq / E0 - 1.0) * 100.0, 4),
               equity_end=round(eq, 4), mdd_pct=round(mdd, 4),
               n_symbols=len({t["symbol"] for t in filled}))
    return res


# ────────────────────────────────────────────────────────────── 신버전
def portfolio_fixed(trades, rule, slots=SLOTS, cooldown=COOLDOWN, daily_cap=None, off=0,
                    e0=E0, paths=None, path_key="path_row", mtm_step_sec=60,
                    n_candidates=None, n_scanned_bars=None, settle_all=True, cost_pct=0.0):
    """진입시점 고정 회계.

    trades: dict(symbol, entry_ts, exit_ts, <rule>=net%, score, [entry_px], [path_row])
    paths : (n_rows, PATH_MIN) float32 — entry_ts 기준 1분 종가(MTM용). 없으면 MTM 생략.
    """
    tr_all = [t for t in trades if t.get(rule) is not None and np.isfinite(t[rule])]
    tr = [t for t in tr_all if t["exit_ts"] is not None and np.isfinite(t["exit_ts"])]
    n_noexit = len(tr_all) - len(tr)
    # 결정적 정렬: 진입시각 → 점수 내림차순 → 종목/패턴(동일 점수 타이브레이크 고정)
    tr.sort(key=lambda t: (t["entry_ts"], -t["score"], t["symbol"], str(t.get("pattern"))))

    cash = float(e0)
    open_pos = []            # dict(symbol, exit_ts, notional, net, t)
    last = {}
    daycnt = {}
    gate = dict(cooldown=0, slot=0, cap=0, no_cash=0, no_exit=n_noexit)
    fills = []
    realized_events = []     # (ts, equity_realized, cash)
    for t in tr:
        ent = t["entry_ts"]
        # (1) 진입 시점 이전에 이미 청산된 포지션을 먼저 정산 → 가용현금 확정
        still = []
        for p in sorted(open_pos, key=lambda x: (x["exit_ts"], x["symbol"])):
            if p["exit_ts"] <= ent:
                cash += p["notional"] * (1.0 + p["net"] / 100.0)
            else:
                still.append(p)
        open_pos = still
        # (2) 게이트
        if t["symbol"] in last and ent - last[t["symbol"]] < cooldown:
            gate["cooldown"] += 1
            continue
        day = (ent + off) // 86400
        if daily_cap is not None and daycnt.get(day, 0) >= daily_cap:
            gate["cap"] += 1
            continue
        if len(open_pos) >= slots:
            gate["slot"] += 1
            continue
        # (3) 진입 시점 가용현금·슬롯으로 주문금액 확정(청산까지 고정)
        equity_cost = cash + sum(p["notional"] for p in open_pos)   # 보유는 취득원가 평가
        target = equity_cost / slots
        notional = min(cash, target)
        if notional <= 1e-9:
            gate["no_cash"] += 1
            continue
        px = t.get("entry_px")
        qty = (notional / px) if (px and px > 0) else None
        pos = dict(symbol=t["symbol"], exit_ts=t["exit_ts"], notional=notional,
                   net=t[rule], entry_ts=ent, qty=qty, t=t)
        open_pos.append(pos)
        cash -= notional
        last[t["symbol"]] = ent
        daycnt[day] = daycnt.get(day, 0) + 1
        fills.append(pos)

    # (4) 종료 시점 미청산 포지션 정산
    if settle_all and open_pos:
        for p in sorted(open_pos, key=lambda x: (x["exit_ts"], x["symbol"])):
            cash += p["notional"] * (1.0 + p["net"] / 100.0)
        open_pos = []

    n = len(fills)
    nets = np.array([p["net"] for p in fills], float)
    notionals = np.array([p["notional"] for p in fills], float)
    pnl = notionals * nets / 100.0
    equity_end = float(cash)
    n_cand = len(tr_all) if n_candidates is None else int(n_candidates)

    res = dict(rule=rule,
               n_candidates=n_cand, n_invalid_no_exit=n_noexit,
               n_policy_selected=len(tr_all),
               gates=gate,
               n_virtual_sent=int(n), n_real_sent=0, send_mode="VIRTUAL_REPLAY",
               n_filled=int(n), n_settled=int(n), n_open=0,
               fill_rate_vs_candidates=round(n / n_cand, 4) if n_cand else None,
               fill_rate_vs_sent=1.0 if n else None,
               n_symbols=len({p["symbol"] for p in fills}))
    if n_scanned_bars is not None:
        res["n_scanned_bars"] = int(n_scanned_bars)
    if n == 0:
        res.update(mean_net=None, equity_end=round(equity_end, 4),
                   portfolio_return_pct=0.0, realized_mdd_pct=0.0, mtm_mdd_pct=0.0,
                   total_pnl=0.0, pnl_per_candidate=0.0, pnl_per_sent=0.0, pnl_per_filled=0.0)
        return res

    total_pnl = float(pnl.sum())
    # 실현손익 낙폭: E0 + 누적 실현손익 (보유는 취득원가)
    order = np.argsort([p["exit_ts"] for p in fills], kind="stable")
    eq_r = e0
    peak_r = e0
    mdd_r = 0.0
    curve_r = []
    for k in order:
        eq_r += pnl[k]
        peak_r = max(peak_r, eq_r)
        mdd_r = max(mdd_r, (peak_r - eq_r) / peak_r * 100.0)
        curve_r.append((int(fills[k]["exit_ts"]), round(eq_r, 6)))

    # MTM 낙폭: 보유 중 포지션을 매 분 시장가 평가
    mtm_res = dict(mtm_mdd_pct=None, mtm_peak=round(e0, 6), mtm_min=None, mtm_points=0,
                   mtm_step_sec=mtm_step_sec)
    if paths is not None:
        rows = [(p, p["t"].get(path_key)) for p in fills if p["t"].get(path_key) is not None]
        if rows:
            t0 = min(p["entry_ts"] for p, _ in rows)
            t1 = max(p["exit_ts"] for p, _ in rows)
            grid = np.arange(t0, t1 + 1, mtm_step_sec)
            grid = np.union1d(grid, np.array([p["exit_ts"] for p, _ in rows], float))
            # 각 시점의 실현현금: exit_ts <= t 인 거래의 pnl 누적
            ex_ts = np.array([p["exit_ts"] for p in fills], float)
            ex_pnl = pnl
            ordx = np.argsort(ex_ts, kind="stable")
            ex_ts_s, ex_pnl_s = ex_ts[ordx], ex_pnl[ordx]
            cum = np.concatenate([[0.0], np.cumsum(ex_pnl_s)])
            nsettled = np.searchsorted(ex_ts_s, grid, side="right")
            cash_incl = e0 + cum[nsettled]            # 실현손익 누적(현금)
            eq = cash_incl.astype(float).copy()
            for p, prow in rows:
                prof = np.asarray(paths[int(prow)], float)
                # 결측(5분 초과 공백·자료 말단)은 직전 관측가 유지
                idxf = np.where(np.isfinite(prof), np.arange(prof.size), 0)
                idxf = np.maximum.accumulate(idxf)
                prof = np.where(np.isfinite(prof[idxf]), prof[idxf], np.nan)
                m = ((grid - p["entry_ts"]) // mtm_step_sec).astype(int)
                inside = (m >= 0) & (grid < p["exit_ts"])
                m = np.clip(m, 0, prof.size - 1)
                r = prof[m]
                px0 = p["t"].get("entry_px")
                if not px0:
                    continue
                rpct = (r / np.float32(px0) - 1.0) * 100.0 - float(cost_pct)
                eq = eq + np.where(inside & np.isfinite(rpct), p["notional"] * rpct / 100.0, 0.0)
            peak = np.maximum.accumulate(np.concatenate([[float(e0)], eq]))[1:]
            mdd = float(np.max((peak - eq) / peak * 100.0))
            mtm_res.update(mtm_mdd_pct=round(mdd, 4), mtm_min=round(float(eq.min()), 4),
                           mtm_points=int(grid.size),
                           mtm_t0=int(t0), mtm_t1=int(t1))

    sd = float(nets.std(ddof=1)) if n > 1 else None
    res.update(
        mean_net=round(float(nets.mean()), 4), sd=round(sd, 4) if sd is not None else None,
        mean_net_capital_weighted=round(float(total_pnl / notionals.sum() * 100.0), 4),
        win_rate=round(float((nets > 0).mean()), 4),
        sum_trade_nets=round(float(nets.sum()), 3),
        total_pnl=round(total_pnl, 4),
        total_notional=round(float(notionals.sum()), 4),
        equity_end=round(equity_end, 4),
        portfolio_return_pct=round((equity_end / e0 - 1.0) * 100.0, 4),
        realized_mdd_pct=round(float(mdd_r), 4),
        realized_peak=round(peak_r, 4),
        pnl_per_candidate=round(total_pnl / n_cand, 6) if n_cand else None,
        pnl_per_sent=round(total_pnl / n, 6),
        pnl_per_filled=round(total_pnl / n, 6),
        mean_net_per_candidate_pct=round(float(nets.sum() / n_cand), 4) if n_cand else None,
        avg_notional=round(float(notionals.mean()), 4),
        profit_factor=(None if not (pnl < 0).any()
                       else round(float(pnl[pnl > 0].sum() / -pnl[pnl < 0].sum()), 3)),
        hold_median_min=(float(np.median([p["t"]["hold"] for p in fills
                                          if p["t"].get("hold") is not None]))
                         if any(p["t"].get("hold") is not None for p in fills) else None),
        realized_curve_tail=curve_r[-3:],
        curve=curve_r if len(curve_r) <= 40 else None)
    res.update(mtm_res)
    return res


# ────────────────────────────────────────────────────────────── 손계산 대조용 헬퍼
def replay_ledger(trades, rule, slots=SLOTS, cooldown=COOLDOWN, off=0, e0=E0):
    """신버전과 같은 규칙을 '손으로 따라갈 수 있는' 원장 형태로 남긴다(검증 대조용)."""
    tr = [t for t in trades if t.get(rule) is not None and np.isfinite(t[rule])
          and t.get("exit_ts") is not None and np.isfinite(t["exit_ts"])]
    tr.sort(key=lambda t: (t["entry_ts"], -t["score"], t["symbol"], str(t.get("pattern"))))
    cash = float(e0)
    open_pos, last, ledger = [], {}, []
    for t in tr:
        ent = t["entry_ts"]
        for p in sorted([p for p in open_pos if p["exit_ts"] <= ent], key=lambda x: x["exit_ts"]):
            pnl = p["notional"] * p["net"] / 100.0
            cash += p["notional"] + pnl
            open_pos.remove(p)
            ledger.append(dict(ev="EXIT", ts=int(p["exit_ts"]), symbol=p["symbol"],
                               exit_px=(p["entry_px"] * (1 + (p["net"] + 0.20) / 100.0)
                                        if p.get("entry_px") else None),
                               notional=round(p["notional"], 8), qty=p.get("qty"),
                               net_pct=p["net"], pnl=round(pnl, 8), cash_after=round(cash, 8)))
        if t["symbol"] in last and ent - last[t["symbol"]] < cooldown:
            ledger.append(dict(ev="SKIP_COOLDOWN", ts=int(ent), symbol=t["symbol"]))
            continue
        if len(open_pos) >= slots:
            ledger.append(dict(ev="SKIP_SLOT", ts=int(ent), symbol=t["symbol"]))
            continue
        equity_cost = cash + sum(p["notional"] for p in open_pos)
        target = equity_cost / slots
        cash_before = cash
        notional = min(cash, target)
        px = t.get("entry_px")
        qty = (notional / px) if px else None
        open_pos.append(dict(symbol=t["symbol"], exit_ts=t["exit_ts"], notional=notional,
                             net=t[rule], entry_ts=ent, qty=qty, entry_px=px, t=t))
        cash -= notional
        last[t["symbol"]] = ent
        ledger.append(dict(ev="ENTRY", ts=int(ent), symbol=t["symbol"],
                           entry_px=px, notional=round(notional, 8),
                           qty=(round(qty, 8) if qty else None),
                           equity_cost=round(equity_cost, 8), target=round(target, 8),
                           cash_before=round(cash_before, 8), cash_after=round(cash, 8),
                           open_after=len(open_pos),
                           net_pct=t[rule], exit_ts=int(t["exit_ts"])))
    for p in sorted(open_pos, key=lambda x: x["exit_ts"]):
        pnl = p["notional"] * p["net"] / 100.0
        cash += p["notional"] + pnl
        ledger.append(dict(ev="EXIT", ts=int(p["exit_ts"]), symbol=p["symbol"],
                           notional=round(p["notional"], 8), net_pct=p["net"],
                           pnl=round(pnl, 8), cash_after=round(cash, 8)))
    return ledger, cash


def replay_ledger_old(trades, rule, slots=SLOTS, cooldown=COOLDOWN, off=0, e0=E0):
    """구버전 회계의 원장(청산 순서로 eq/slots 결정) — 결함 대조용."""
    tr = [t for t in trades if t.get(rule) is not None and np.isfinite(t[rule])
          and t.get("exit_ts") is not None and np.isfinite(t["exit_ts"])]
    tr.sort(key=lambda t: (t["entry_ts"], -t["score"]))
    open_until, last, filled = [], {}, []
    for t in tr:
        ent = t["entry_ts"]
        open_until = [x for x in open_until if x > ent]
        if t["symbol"] in last and ent - last[t["symbol"]] < cooldown:
            continue
        if len(open_until) >= slots:
            continue
        open_until.append(t["exit_ts"])
        last[t["symbol"]] = ent
        filled.append(t)
    eq, ledger = float(e0), []
    for t in sorted(filled, key=lambda x: x["exit_ts"]):
        notional = eq / slots
        pnl = notional * t[rule] / 100.0
        ledger.append(dict(ev="EXIT", ts=int(t["exit_ts"]), entry_ts=int(t["entry_ts"]),
                           symbol=t["symbol"], eq_before=round(eq, 8),
                           notional=round(notional, 8), net_pct=t[rule],
                           pnl=round(pnl, 8), eq_after=round(eq + pnl, 8),
                           qty=(round(notional / t["entry_px"], 8)
                                if t.get("entry_px") else None)))
        eq += pnl
    return ledger, eq
