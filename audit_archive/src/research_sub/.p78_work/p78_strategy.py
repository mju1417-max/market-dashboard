#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P78 3단계 — 전략 경쟁(사후 최고규칙 선택 금지 · 학습기간 고정 임계값 · 자본잔고 포트폴리오).

P0-D 준수
  · 청산규칙은 **사전 고정**(PRIMARY_RULE=TP2/SL1.5/120분). 모든 규칙을 보고하되 판정은 primary만.
  · 점수 임계값은 **학습구간에서만** 산출(q80/q90)하고 검증구간에 그대로 적용.
  · 상위 25%/10% 사후 전체정렬 금지 → ① 고정 임계값 ② 당일 현재까지 관측된 후보 중 순차 상위K.
  · 상태는 HISTORICAL_EVALUATED(과거분할) 이며 SHADOW_REGISTERED/FORWARD_* 는 미실행(예약 대기).
포트폴리오
  · 초기자본 100, 슬롯 3(자본 1/3), 청산시각 기준 슬롯 반환, 자본잔고 복리, MDD는 자본곡선 기준.
  · 거래별 손익률 합계와 포트폴리오 수익률을 분리 보고.
산출: out/strategy_<tag>.json
"""
from __future__ import annotations

import argparse
import json
import os
import sys

import numpy as np
import polars as pl
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score, average_precision_score
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p78_common as C

OUT = "<WORKSPACE>/research/.p78_work/out"
SLOTS = 3
COOLDOWN = 3600
E0 = 100.0


def fit_lr(tag):
    smp = np.load(f"{OUT}/sample_{tag}.npz")
    cols = list(smp["cols"])
    X = np.column_stack([smp[c] for c in cols]).astype(np.float64)
    meta = smp["meta"]
    tr = meta[:, 4] == 1
    y60 = (meta[:, 2] >= 2.0).astype(int)
    y120 = (meta[:, 3] >= 2.0).astype(int)
    ok60 = np.isfinite(meta[:, 2]); ok120 = np.isfinite(meta[:, 3])
    med = np.nanmedian(np.where(tr[:, None], X, np.nan), axis=0)
    med = np.where(np.isfinite(med), med, 0.0)
    Xi = np.where(np.isfinite(X), X, med)
    sc = StandardScaler().fit(Xi[tr])
    ml = LogisticRegression(max_iter=3000, C=0.5)
    ml.fit(sc.transform(Xi[tr & ok60]), y60[tr & ok60])
    m2 = LogisticRegression(max_iter=3000, C=0.5)
    m2.fit(sc.transform(Xi[tr & ok120]), y120[tr & ok120])
    p_tr = ml.predict_proba(sc.transform(Xi[tr]))[:, 1]
    p_os = ml.predict_proba(sc.transform(Xi[~tr]))[:, 1]
    ytr = y60[tr]; yos = y60[~tr]
    info = dict(features=cols, n_train=int(tr.sum()), n_oos=int((~tr).sum()),
                auc_tr=round(float(roc_auc_score(ytr, p_tr)), 4) if len(set(ytr)) > 1 else None,
                auc_os=round(float(roc_auc_score(yos, p_os)), 4) if len(set(yos)) > 1 else None,
                ap_os=round(float(average_precision_score(yos, p_os)), 4) if len(set(yos)) > 1 else None,
                base_rate_tr=round(float(ytr.mean()), 4), base_rate_os=round(float(yos.mean()), 4),
                auc_120_os=None, ap_120_os=None,
                coef={c: round(float(w), 4) for c, w in zip(cols, ml.coef_[0])})
    p120_os = m2.predict_proba(sc.transform(Xi[~tr]))[:, 1]
    y120os = y120[~tr]
    if len(set(y120os[np.isfinite(meta[~tr, 3])])) > 1:
        okm = np.isfinite(meta[~tr, 3])
        info["auc_120_os"] = round(float(roc_auc_score(y120os[okm], p120_os[okm])), 4)
        info["ap_120_os"] = round(float(average_precision_score(y120os[okm], p120_os[okm])), 4)
    return sc, med, ml, m2, cols, info, meta, p_tr


def score(rows, sc, med, model, cols):
    X = np.column_stack([np.array([np.nan if r.get(c) is None else float(r[c]) for r in rows], float)
                         for c in cols])
    Xi = np.where(np.isfinite(X), X, med)
    return model.predict_proba(sc.transform(Xi))[:, 1]


# ─────────────────────────────────────────────────────────── 필드 규격(P80 트랙A)
# PATCH_portfolio.md 의 P79 트랙C 회계 교정을 정상 사용 경로에 적용한 결과의 **필드 규격**이다.
# 예전 `net_per_sent`(거래수익률 %p 합 / 후보 수)와 `mdd_pct`(실현·평가 혼합)는 이름이
# 서로 다른 분모·단위를 같은 이름으로 부르게 되어 **제거**했다(별칭 복원 금지).
# 모든 출력 키는 아래 세 가지를 이름 자체로 말한다: (값의 단위) + (분모).
FIELD_SPEC = {
    "currency": "초기자본 100 단위(자본손익, capital) — %p 와 섞지 않는다",
    "n_candidates": "후보 수(전략 선정 이후 신호). 분모 A",
    "n_virtual_sent": "슬롯·쿨다운·일일한도·가용현금 게이트를 통과한 가상 발송 수(VIRTUAL_REPLAY). 분모 B",
    "n_filled": "모의 체결 수(발송 즉시 신호 다음봉 시가 체결 가정). 분모 C",
    "n_settled": "확정 청산 수(만기·TP·SL·세션종료 강제청산). 분모 D",
    "n_open_unresolved": "미확정 잔여(자료 말단으로 만기 미도래, 청산 전 슬롯·자금 점유). 분모 E",
    "net_sum_pct": "개별 거래수익률(%p) 단순합 — 자본가중 아님",
    "mean_net": "체결 1건당 평균 거래수익률(%p, 등가중). 분모=체결수",
    "net_per_candidate_pct": "거래수익률 %p / 후보 수(분모 A)",
    "net_per_sent_pct": "거래수익률 %p / 가상 발송 수(분모 B) — 옛 net_per_sent와 분모·단위가 다름",
    "net_per_filled_pct": "거래수익률 %p / 체결 수(분모 C) = mean_net",
    "total_pnl_capital": "실현 자본손익(초기자본 100 단위)",
    "pnl_per_candidate_capital": "자본손익 / 후보 수(분모 A)",
    "pnl_per_sent_capital": "자본손익 / 가상 발송 수(분모 B)",
    "pnl_per_filled_capital": "자본손익 / 체결 수(분모 C)",
    "equity_end_realized": "실현 기준 종료 자본(확정 청산만 반영, 미확정은 취득원가)",
    "equity_end_mtm": "평가손익 포함 종료 자본(미확정은 마지막 관측가 평가)",
    "portfolio_return_pct": "(equity_end_realized/100-1)*100 — 실현 기준",
    "portfolio_return_mtm_pct": "(equity_end_mtm/100-1)*100 — 평가손익 포함",
    "realized_mdd_pct": "실현손익 자본곡선의 최대낙폭(보유는 취득원가 평가)",
    "mtm_mdd_pct": "보유 포지션을 매 분 시장가 평가한 자본곡선의 최대낙폭",
    "cost_charged_once": "비용은 진입 시 1회만 차감(net에 이미 반영). 회계는 비용을 다시 빼지 않는다",
}


def portfolio(trades, rule, slots=SLOTS, cooldown=COOLDOWN, daily_cap=None, off=0,
              cost=None, delay=None, start_ts=None, e0=E0, paths=None, path_key="path_row",
              mtm_step_sec=60, n_candidates=None, n_scanned_bars=None,
              unresolved_policy="settle", cost_pct=0.0, collect_fills=False):
    """진입시점 고정 회계(P79 트랙C 교정 적용) + 단계별 분모.

    구버전 결함: `notional = eq/slots` 를 **청산 시점** 잔고로 계산해, 보유 중 다른 포지션의
    손익이 이미 체결된 주문금액에 섞였다. 교정: 진입 시점 가용현금과 빈 슬롯으로 주문금액·수량을
    확정하고 청산까지 불변으로 둔다.

    trades: dict(symbol, entry_ts, exit_ts, <rule>=비용 차감 후 거래수익률 %p, score,
                 [entry_px], [hold], [pattern], [_ambig], [_net_alt], [_unresolved],
                 [_mtm_net], [path_row])
    unresolved_policy
      · "settle"   1단계: 만기 미도래(_unresolved)도 마지막 관측가로 정산(구 청산규칙 그대로)
      · "delete"   행 삭제: 만기 미도래 거래를 후보에서 제거(슬롯·자금 즉시 해제)
      · "hold_open" 2단계: 만기 미도래 거래는 **청산 전까지 슬롯·자금을 점유**하고 미확정으로 남긴다
    """
    if cost is not None and cost_pct == 0.0:
        cost_pct = float(cost)
    tr_all = [t for t in trades if t.get(rule) is not None and np.isfinite(t[rule])]
    n_cand = len(tr_all) if n_candidates is None else int(n_candidates)
    unres_dropped = 0
    if unresolved_policy == "delete":
        keep = [t for t in tr_all if not t.get("_unresolved")]
        unres_dropped = len(tr_all) - len(keep)
        tr_all = keep
    tr = [t for t in tr_all if t.get("exit_ts") is not None and np.isfinite(t["exit_ts"])]
    n_noexit = len(tr_all) - len(tr)
    # 결정적 정렬: 진입시각 → 점수 내림차순 → 종목/패턴(동점 타이브레이크 고정)
    tr.sort(key=lambda t: (t["entry_ts"], -t["score"], t["symbol"], str(t.get("pattern"))))

    hold_open = unresolved_policy == "hold_open"
    cash = float(e0)
    open_pos = []
    last = {}
    daycnt = {}
    gate = dict(cooldown=0, slot=0, cap=0, no_cash=0, no_exit=n_noexit)
    fills = []
    for t in tr:
        ent = t["entry_ts"]
        still = []
        for p in sorted(open_pos, key=lambda x: (x["exit_ts"], x["symbol"])):
            if (not (hold_open and p["unresolved"])) and p["exit_ts"] <= ent:
                cash += p["notional"] * (1.0 + p["net"] / 100.0)
            else:
                still.append(p)
        open_pos = still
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
        equity_cost = cash + sum(p["notional"] for p in open_pos)   # 보유는 취득원가 평가
        target = equity_cost / slots
        notional = min(cash, target)
        if notional <= 1e-9:
            gate["no_cash"] += 1
            continue
        px = t.get("entry_px")
        qty = (notional / px) if (px and px > 0) else None
        pos = dict(symbol=t["symbol"], exit_ts=t["exit_ts"], notional=notional,
                   net=t[rule], entry_ts=ent, qty=qty, t=t,
                   unresolved=bool(t.get("_unresolved")),
                   mtm_net=(t.get("_mtm_net") if t.get("_mtm_net") is not None else t[rule]),
                   early_forced=bool(t.get("_early_forced")))
        open_pos.append(pos)
        cash -= notional
        last[t["symbol"]] = ent
        daycnt[day] = daycnt.get(day, 0) + 1
        fills.append(pos)

    # 종료 시점: 확정 포지션 정산, 미확정은 hold_open 이면 열린 채로 남긴다
    open_left = []
    for p in sorted(open_pos, key=lambda x: (x["exit_ts"], x["symbol"])):
        if hold_open and p["unresolved"]:
            open_left.append(p)
            continue
        cash += p["notional"] * (1.0 + p["net"] / 100.0)
    open_pos = []

    n = len(fills)
    settled = [p for p in fills if not (hold_open and p["unresolved"])]
    n_open = len(fills) - len(settled)
    nets = np.array([p["net"] for p in settled], float) if settled else np.array([])
    notionals = np.array([p["notional"] for p in fills], float) if fills else np.array([])
    pnl = np.array([p["notional"] * p["net"] / 100.0 for p in settled], float) if settled else np.array([])
    pnl_all = np.array([p["notional"] * p["net"] / 100.0 for p in fills], float) if fills else np.array([])
    total_pnl = float(pnl.sum())
    open_cost = float(sum(p["notional"] for p in open_left))
    open_mtm = float(sum(p["notional"] * (1.0 + p["mtm_net"] / 100.0) for p in open_left))
    equity_realized = float(cash + open_cost)
    equity_mtm = float(cash + open_mtm)

    res = dict(rule=rule, field_spec_version="p80a_v1",
               n_candidates=n_cand, n_invalid_no_exit=n_noexit,
               n_policy_selected=len(tr), n_dropped_unresolved=int(unres_dropped),
               gates=gate,
               n_virtual_sent=int(n), n_real_sent=0, send_mode="VIRTUAL_REPLAY",
               n_filled=int(n), n_settled=int(len(settled)), n_open_unresolved=int(n_open),
               unresolved_policy=unresolved_policy,
               n_early_forced_exit=int(sum(1 for p in settled if p["early_forced"])),
               fill_rate_vs_candidates=round(n / n_cand, 4) if n_cand else None,
               fill_rate_vs_sent=1.0 if n else None,
               n_symbols=len({p["symbol"] for p in fills}))
    if n_scanned_bars is not None:
        res["n_scanned_bars"] = int(n_scanned_bars)
    if n == 0:
        res.update(mean_net=None, net_sum_pct=0.0, net_per_candidate_pct=0.0,
                   net_per_sent_pct=0.0, net_per_filled_pct=None,
                   total_pnl_capital=0.0, pnl_per_candidate_capital=0.0,
                   pnl_per_sent_capital=0.0, pnl_per_filled_capital=None,
                   equity_end_realized=round(equity_realized, 4),
                   equity_end_mtm=round(equity_mtm, 4),
                   portfolio_return_pct=0.0, portfolio_return_mtm_pct=0.0,
                   realized_mdd_pct=0.0, mtm_mdd_pct=None, ci=[None, None])
        return res

    # 실현손익 낙폭(확정 청산만, 보유는 취득원가)
    order = np.argsort([p["exit_ts"] for p in settled], kind="stable") if settled else np.array([], int)
    eq_r, peak_r, mdd_r, curve_r = float(e0), float(e0), 0.0, []
    for k in order:
        eq_r += pnl[k]
        peak_r = max(peak_r, eq_r)
        mdd_r = max(mdd_r, (peak_r - eq_r) / peak_r * 100.0)
        curve_r.append((int(settled[k]["exit_ts"]), round(eq_r, 6)))

    # MTM 낙폭: 보유 포지션을 매 분 시장가 평가(경로가 있으면)
    mtm_res = dict(mtm_mdd_pct=None, mtm_min=None, mtm_points=0, mtm_step_sec=mtm_step_sec)
    if paths is not None:
        rows = [(p, p["t"].get(path_key)) for p in fills if p["t"].get(path_key) is not None
                and p["t"].get("entry_px")]
        if rows:
            t0 = min(p["entry_ts"] for p, _ in rows)
            t1 = max(p["exit_ts"] for p, _ in rows)
            grid = np.arange(t0, t1 + 1, mtm_step_sec)
            grid = np.union1d(grid, np.array([p["exit_ts"] for p, _ in rows], float))
            ex_ts = np.array([p["exit_ts"] for p in settled], float) if settled else np.array([])
            ordx = np.argsort(ex_ts, kind="stable")
            cum = np.concatenate([[0.0], np.cumsum(pnl[ordx] if settled else np.array([]))])
            nsettled = np.searchsorted(ex_ts[ordx] if settled else ex_ts, grid, side="right")
            eq = (e0 + cum[nsettled]).astype(float).copy()
            for p, prow in rows:
                prof = np.asarray(paths[int(prow)], float)
                idxf = np.where(np.isfinite(prof), np.arange(prof.size), 0)
                idxf = np.maximum.accumulate(idxf)
                prof = np.where(np.isfinite(prof[idxf]), prof[idxf], np.nan)
                m = ((grid - p["entry_ts"]) // mtm_step_sec).astype(int)
                inside = (m >= 0) & (grid < p["exit_ts"]) if not (hold_open and p["unresolved"]) \
                    else (m >= 0)
                m = np.clip(m, 0, prof.size - 1)
                r = prof[m]
                rpct = (r / np.float64(p["t"]["entry_px"]) - 1.0) * 100.0 - float(cost_pct)
                eq = eq + np.where(inside & np.isfinite(rpct), p["notional"] * rpct / 100.0, 0.0)
            peak = np.maximum.accumulate(np.concatenate([[float(e0)], eq]))[1:]
            mtm_res.update(mtm_mdd_pct=round(float(np.max((peak - eq) / peak * 100.0)), 4),
                           mtm_min=round(float(eq.min()), 4), mtm_points=int(grid.size))

    lo, hi, _ = C.boot_ci(nets)
    sd = float(nets.std(ddof=1)) if nets.size > 1 else None
    n_amb = int(sum(1 for p in fills if p["t"].get("_ambig")))
    alt_gain = sum((p["t"].get("_net_alt") or 0.0) - p["net"] for p in fills if p["t"].get("_ambig"))
    n_set = max(len(settled), 1)
    res.update(
        net_sum_pct=round(float(nets.sum()), 4),
        mean_net=round(float(nets.mean()), 4) if nets.size else None,
        sd=round(sd, 4) if sd is not None else None,
        win_rate=round(float((nets > 0).mean()), 4) if nets.size else None,
        ci=[lo, hi],
        net_per_candidate_pct=round(float(nets.sum()) / n_cand, 4) if n_cand else None,
        net_per_sent_pct=round(float(nets.sum()) / n, 4),
        net_per_filled_pct=round(float(nets.sum()) / n, 4),
        win_rate_sent=round(float((nets > 0).sum()) / n, 4),
        total_pnl_capital=round(total_pnl, 4),
        pnl_per_candidate_capital=round(total_pnl / n_cand, 6) if n_cand else None,
        pnl_per_sent_capital=round(total_pnl / n, 6),
        pnl_per_filled_capital=round(total_pnl / n, 6),
        total_notional=round(float(notionals.sum()), 4),
        avg_notional=round(float(notionals.mean()), 4),
        open_notional_cost=round(open_cost, 4),
        open_notional_mtm=round(open_mtm, 4),
        equity_end=round(equity_realized, 4),
        equity_end_realized=round(equity_realized, 4),
        equity_end_mtm=round(equity_mtm, 4),
        portfolio_return_pct=round((equity_realized / e0 - 1.0) * 100.0, 4),
        portfolio_return_mtm_pct=round((equity_mtm / e0 - 1.0) * 100.0, 4),
        realized_mdd_pct=round(float(mdd_r), 4),
        realized_peak=round(peak_r, 4),
        profit_factor_capital=(None if not (pnl_all < 0).any()
                              else round(float(pnl_all[pnl_all > 0].sum() / -pnl_all[pnl_all < 0].sum()), 3)),
        n_ambiguous=n_amb,
        share_ambiguous=round(n_amb / n, 4) if n else None,
        sum_alt_gain_if_tp_first=round(float(alt_gain), 4) if n_amb else None,
        top5_excluded=round(float(np.sort(nets)[:-5].mean()), 4) if nets.size > 5 else None,
        hold_median_min=(float(np.median([p["t"]["hold"] for p in fills
                                          if p["t"].get("hold") is not None]))
                         if any(p["t"].get("hold") is not None for p in fills) else None),
        realized_curve_tail=curve_r[-3:],
        realized_curve=(curve_r if len(curve_r) <= 40 else None))
    res.update(mtm_res)
    res["n_settled_denominator_used"] = n_set
    if collect_fills:
        res["fill_ids"] = [[p["symbol"], int(p["entry_ts"]), round(float(p["net"]), 6),
                            int(p["exit_ts"]), int(p["unresolved"]),
                            round(float(p["notional"]), 8),
                            (None if p["qty"] is None else round(float(p["qty"]), 10))]
                           for p in fills]
    return res


def portfolio_legacy(trades, rule, slots=SLOTS, cooldown=COOLDOWN, daily_cap=None, off=0,
                     collect_fills=False):
    """구버전 회계(청산 시점 잔고 / 슬롯) — 재현·회귀 대조 전용. 정상 경로에서 쓰지 않는다."""
    ts_key = "entry_ts"
    tr = [t for t in trades if t.get(rule) is not None and np.isfinite(t[rule])]
    tr.sort(key=lambda t: (t[ts_key], -t["score"]))
    open_until, last, daycnt = [], {}, {}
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
    eq, peak, mdd, curve, nets = E0, E0, 0.0, [], []
    for t in sorted(filled, key=lambda x: x["exit_ts"]):
        notional = eq / slots
        eq += notional * t[rule] / 100.0
        nets.append(t[rule])
        peak = max(peak, eq)
        mdd = max(mdd, (peak - eq) / peak * 100.0)
        curve.append((t["exit_ts"], round(eq, 4)))
    nets = np.array(nets, float)
    n_amb = int(sum(1 for t in filled if t.get("_ambig")))
    alt_gain = sum((t.get("_net_alt") or 0.0) - t[rule] for t in filled if t.get("_ambig"))
    res.update(mean_net=round(float(nets.mean()), 4), sum_trade_nets=round(float(nets.sum()), 3),
               net_per_sent=round(float(nets.sum()) / len(tr), 4) if tr else None,
               n_ambiguous=n_amb, sum_alt_gain_if_tp_first=round(float(alt_gain), 4) if n_amb else None,
               portfolio_return_pct=round((eq / E0 - 1.0) * 100.0, 4), equity_end=round(eq, 4),
               mdd_pct=round(mdd, 4), n_symbols=len({t["symbol"] for t in filled}))
    if collect_fills:
        res["fill_ids"] = [[t["symbol"], int(t["entry_ts"]), round(float(t[rule]), 6),
                            int(t["exit_ts"]), 0] for t in filled]
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("tag")
    args = ap.parse_args()
    tag = args.tag
    base = json.load(open(f"{OUT}/baseline_{tag}.json"))
    market = base["market"]
    off = C.MARKETS[market]["offset"]
    df = C.read_signals(tag, OUT)
    keep_cols = (["symbol", "entry_ts", "is_train", "pattern", "family"]
                 + [c for c in C.FEATURE_COLS if c in df.columns]
                 + [f"{r}_net" for r in C.RULE_NAMES] + [f"{r}_exit_ts" for r in C.RULE_NAMES]
                 + [f"{r}_hold" for r in C.RULE_NAMES] + [f"{r}_reason" for r in C.RULE_NAMES]
                 + ["entry"]
                 + ["primary_net_d1", "primary_exit_ts_d1", "primary_hold_d1"])
    rows = df.select([c for c in keep_cols if c in df.columns]).to_dicts()
    del df
    cost = base["cost_pct"]
    sc, med, m60, m120, cols, linfo, meta, _ = fit_lr(tag)

    # 후보군: P1~P5 + 신규공식(평가 대상) / 기준선은 비교 전용
    kinds = {"pattern": [r for r in rows if r["family"] == "pattern"],
             "new": [r for r in rows if r["family"] == "new"],
             "baseline": [r for r in rows if r["family"] == "baseline"]}
    for k in kinds:
        if kinds[k]:
            p = score(kinds[k], sc, med, m60, cols)
            for r, v in zip(kinds[k], p):
                r["lr60"] = float(v)

    # 학습구간에서만 임계값 고정
    tr_pat = [r for r in kinds["pattern"] if r["is_train"]]
    tr_scores = np.array([r["lr60"] for r in tr_pat]) if tr_pat else np.array([])
    thr = {}
    if tr_scores.size >= 50:
        thr = dict(q70=float(np.quantile(tr_scores, 0.70)),
                   q80=float(np.quantile(tr_scores, 0.80)),
                   q90=float(np.quantile(tr_scores, 0.90)))
    else:
        thr = dict(q70=None, q80=None, q90=None)

    def prep(r, delay=False):
        rule = C.PRIMARY_RULE
        # 청산 상태 플래그(P80 트랙A): 만기 미도래(NOT_MATURED) / 세션종료 강제청산(SESSION_END)
        reason = r.get(f"{rule}_reason")
        if delay:
            raw = r.get("primary_net_d1")
            d = dict(symbol=r["symbol"], entry_ts=r["entry_ts"], exit_ts=r.get("primary_exit_ts_d1"),
                     hold=r.get("primary_hold_d1"), score=r["lr60"], is_train=bool(r["is_train"]),
                     pattern=r["pattern"], family=r["family"], raw_primary=r.get(f"{rule}_net"),
                     entry_px=r.get("entry"))
            d[rule] = None if raw is None else float(raw) - cost
            d["_unresolved"] = (reason == "NOT_MATURED")
            d["_early_forced"] = (reason == "SESSION_END")
            d["_mtm_net"] = d[rule]
            return d
        raw = r.get(f"{rule}_net")
        d = dict(symbol=r["symbol"], entry_ts=r["entry_ts"], exit_ts=r.get(f"{rule}_exit_ts"),
                 hold=r.get(f"{rule}_hold"), score=r["lr60"], is_train=bool(r["is_train"]),
                 pattern=r["pattern"], family=r["family"], raw_primary=raw,
                 entry_px=r.get("entry"))
        for rr in C.RULE_NAMES:
            v = r.get(f"{rr}_net")
            d[rr] = None if v is None else float(v) - cost
        d[rule] = None if raw is None else float(raw) - cost
        d["_ambig"] = bool(r.get(f"{rule}_ambig"))
        a = r.get(f"{rule}_net_alt")
        d["_net_alt"] = None if a is None else float(a) - cost
        d["_unresolved"] = (reason == "NOT_MATURED")
        d["_early_forced"] = (reason == "SESSION_END")
        d["_mtm_net"] = d[rule]
        return d

    def run(name, subset, note, rules=(C.PRIMARY_RULE,), delay=False):
        tr = [prep(r, delay) for r in subset]
        out = dict(strategy=name, note=note, n_candidates=len(tr), per_rule={},
                   is_historical_oos_candidate=False)
        for rule in rules:
            out["per_rule"][rule] = portfolio(tr, rule, off=off)
        # 학습/검증 분리
        tr_train = [t for t in tr if t["is_train"]]
        tr_oos = [t for t in tr if not t["is_train"]]
        out["train"] = portfolio(tr_train, C.PRIMARY_RULE, off=off) if tr_train else None
        out["oos"] = portfolio(tr_oos, C.PRIMARY_RULE, off=off) if tr_oos else None
        # 비용 스트레스 1.0% — 거래별 원수익에서 1.00% 차감(사전 고정 동일규칙)
        oos_c = []
        for t in tr_oos:
            q = dict(t)
            v = t.get("raw_primary")
            q[C.PRIMARY_RULE] = None if v is None else float(v) - 1.00
            oos_c.append(q)
        out["oos_cost_1p0"] = portfolio(oos_c, C.PRIMARY_RULE, off=off) if oos_c else None
        # 참고용: 모든 사전 정의 규칙의 검증구간 성과(판정에는 primary만 사용)
        out["oos_all_rules"] = {rr: portfolio([dict(t) for t in tr_oos], rr, off=off)
                                for rr in C.RULE_NAMES}
        # 체결 1봉 지연 스트레스(검증구간, 지연 진입 청산시각 사용)
        tr_d = [prep(r, delay=True) for r in subset if not r["is_train"]]
        out["oos_delay1"] = portfolio(tr_d, C.PRIMARY_RULE, off=off) if tr_d else None
        return out

    def sequential(rows_, k=3):
        """당일 현재까지 관측된 후보 중 상위 k 만 진입(순차 정책, 미래 후보 수 모름)."""
        from collections import defaultdict
        by_day = defaultdict(list)
        for r in sorted(rows_, key=lambda x: x["entry_ts"]):
            by_day[(r["entry_ts"] + off) // 86400].append(r)
        keep = []
        for day, lst in by_day.items():
            for i, r in enumerate(lst):
                prior = np.array([x["lr60"] for x in lst[:i + 1]], float)
                if int((prior > r["lr60"]).sum()) < k:
                    keep.append(r)
        ids = {id(r) for r in keep}
        return [r for r in rows_ if id(r) in ids]

    strategies = {}
    pats = {p: [r for r in kinds["pattern"] if r["pattern"] == p] for p in C.PATTERNS}
    for p, rs in pats.items():
        if not rs:
            continue
        strategies[f"S_{p}"] = run(f"S_{p}", rs, "패턴 단독(전 신호), 사전고정 청산 TP2/SL1.5/120")
    for b in C.BASELINES:
        rs = [r for r in kinds["baseline"] if r["pattern"] == b]
        if rs:
            strategies[f"S_{b}"] = run(f"S_{b}", rs, "기존 기준선, 동일 사전고정 청산")
    if kinds["pattern"]:
        strategies["S_PATTERN_ALL"] = run("S_PATTERN_ALL", kinds["pattern"], "P1~P5 전체, 고정 청산")
        if thr.get("q80") is not None:
            strategies["S_FIXED_Q80"] = run(
                "S_FIXED_Q80", [r for r in kinds["pattern"] if r["lr60"] >= thr["q80"]],
                f"학습구간 q80 임계값 {thr['q80']:.4f} 고정(사후 정렬 아님)")
            strategies["S_FIXED_Q90"] = run(
                "S_FIXED_Q90", [r for r in kinds["pattern"] if r["lr60"] >= thr["q90"]],
                f"학습구간 q90 임계값 {thr['q90']:.4f} 고정")
        strategies["S_SEQ_TOP3"] = run("S_SEQ_TOP3", sequential(kinds["pattern"], 3),
                                       "당일 현재까지 관측 후보 중 순차 상위 3(미래 후보 미사용)")
    if kinds["new"]:
        for nf in C.NEW_FORMULAS:
            rs = [r for r in kinds["new"] if r["pattern"] == nf]
            if rs:
                strategies[f"S_{nf}"] = run(f"S_{nf}", rs, "신규공식 후보, 동일 사전고정 청산")
        strategies["S_NEW_ALL"] = run("S_NEW_ALL", kinds["new"], "신규공식 전체, 고정 청산")

    # 판정(8단계) — 미래전진 미실행 상태를 명시
    for name, s in strategies.items():
        if s is None:
            continue
        oos = s.get("oos") or {}
        ci = oos.get("ci") or [None, None]
        mean = oos.get("mean_net")
        pos = mean is not None and mean > 0
        sig = pos and ci[0] is not None and ci[0] > 0
        s["verdict"] = dict(
            HISTORICAL_OOS_CANDIDATE=bool(pos),
            improvement_historically_significant=bool(sig),
            stages=dict(CODE_CHANGED=True, EXECUTION_VERIFIED=True, HISTORICAL_EVALUATED=True,
                        SHADOW_REGISTERED=False, FORWARD_RUNNING=False, FORWARD_EVALUATED=False,
                        IMPROVEMENT_VALIDATED=False,
                        REJECTED=bool(not sig)),
            final=("HISTORICAL_EVALUATED" if pos else "REJECTED"),
            reason=("과거 검증구간 평균 순수익>0 이나 CI 하한<=0 또는 미래전진 미실행 → 승격 불가"
                    if pos else "과거 검증구간 평균 순수익<=0 → 기각"),
            forward_block="LIVE_PROSPECTIVE_SHADOW 예약 미등록(사용자 승인 대기) — 실제 신규 신호 표본 0")
    out = dict(market=market, mode=base["mode"], cost_pct=cost, slots=SLOTS, cooldown_sec=COOLDOWN,
               accounting="p80a_v1(진입시점 가용현금·빈슬롯 고정, 비용 1회 차감)",
               field_spec=FIELD_SPEC,
               primary_rule=C.PRIMARY_RULE, thresholds=thr, logistic=linfo,
               split_date=base["split_date"], cutoff_kst=base["cutoff_kst"],
               status_note="HISTORICAL_EVALUATED(과거 분할)만 완료. SHADOW/FORWARD는 미등록·미실행.",
               strategies={k: v for k, v in strategies.items() if v})
    json.dump(out, open(f"{OUT}/strategy_{tag}.json", "w"), ensure_ascii=False, indent=1)
    print(f"[{tag}] AUC60 tr={linfo['auc_tr']} os={linfo['auc_os']} AP={linfo['ap_os']} "
          f"base_tr={linfo['base_rate_tr']} base_os={linfo['base_rate_os']} thr={thr}")
    for name, s in out["strategies"].items():
        o = s.get("oos") or {}
        p = s["per_rule"].get(C.PRIMARY_RULE, {})
        print(f"  {name:24s} n={s['n_candidates']:6d} all_n={p.get('n_filled')} "
              f"all_net={p.get('mean_net')} oos_n={o.get('n_filled')} oos_net={o.get('mean_net')} "
              f"oos_end={o.get('equity_end_realized')} oos_rMDD={o.get('realized_mdd_pct')} "
              f"oos_open={o.get('n_open_unresolved')} ci={o.get('ci')} -> {s['verdict']['final']}")


if __name__ == "__main__":
    main()
