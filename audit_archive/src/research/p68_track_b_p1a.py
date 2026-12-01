#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p68_track_b_p1a.py — 제68차 트랙B P1-A: P1·P2 독립 Shadow 성능 재평가 (지시서 Ⅳ).

원칙
  · `scheduled-actions/🔬-p1-p2-독립-shadow-전진/state/prospective_shadow.db` 는 **읽기 전용**.
  · 동결 P1·P2 파라미터·규칙·게이트는 변경하지 않는다(읽기만).
  · 중복(동일 종목·동일 결정시각) 포지션은 전략별 합계와 고유 기회 기준으로 **분리 집계**.
  · 체결 가능성은 원장에 기록된 30단 호가·체결가능금액과 실제 1분 거래대금으로 재평가한다.
  · 소표본(고유 4건) 우연성 통제: 사건 재표집 95% CI + 이항 검정 + 선택 기회 수 공개.

산출: research/.p68_track_b/p1a_shadow_reeval.json
"""
from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p68_track_b_common as C   # noqa: E402

OUT = C.OUT68
PROSPECTIVE_START = "2026-11-22T09:56:22+09:00"
CAPITAL = 3_000_000.0
ORDER_KRW = 1_000_000.0
SLOTS = 3


def parse_iso(s):
    return int(datetime.fromisoformat(s).timestamp())


def ledger_rows():
    con = C.ro(C.SHADOW_DB)
    con.row_factory = __import__("sqlite3").Row
    cols = ("ledger_id,event_id,market,symbol,strategy_id,decision_at,first_received_at,"
            "feature_cutoff,feature_available_at,entry_decision_at,entry_price,entry_quote_ts,"
            "entry_quote_age_s,entry_quote_delay_s,entry_fillable_krw,entry_best_ask,entry_best_bid,"
            "entry_spread_pct,entry_book_levels,exit_decision_at,exit_price,exit_quote_ts,"
            "exit_quote_age_s,exit_quote_delay_s,exit_fillable_krw,exit_best_bid,exit_spread_pct,"
            "realized_return,fees,spread_cost,slippage,net_return,fill_status,exit_reason,"
            "maturity_status,rule_score,rank_score,chase_prob,gate_frozen_pass,gate_live_pass,"
            "entry_filled_krw,entry_fill_ratio,exit_filled_krw,exit_fill_ratio,exit_fill_status,"
            "entry_filled_qty,exit_filled_qty,remaining_qty,cum_exit_proceeds_krw,"
            "cum_realized_pnl_krw,decision_lag_s,aux_json,round_at,bar_quality_json")
    rows = con.execute(f"select {cols} from ledger order by decision_at, strategy_id").fetchall()
    con.close()
    return [dict(r) for r in rows]


def meta():
    con = C.ro(C.SHADOW_DB)
    d = {k: v for k, v in con.execute("select key,value from meta")}
    ticks = con.execute(
        "select count(*), sum(rule_candidates), sum(signals_emitted), sum(entries_filled), "
        "sum(gate_pass_frozen), sum(causality_violations), sum(missing_bar_blocked), "
        "sum(incomplete_bar_blocked), sum(stale_quote_blocked), sum(insufficient_depth_blocked), "
        "sum(budget_blocked), sum(cooldown_blocked), min(run_at), max(run_at) from ticks").fetchone()
    con.close()
    keys = ("n_ticks", "rule_candidates", "signals", "entries", "gate_pass_frozen", "causality",
            "missing_bar_blocked", "incomplete_bar_blocked", "stale_quote_blocked",
            "insufficient_depth_blocked", "budget_blocked", "cooldown_blocked", "first_tick", "last_tick")
    return d, dict(zip(keys, ticks))


def fz_check():
    """동결 해시가 원본과 일치하는지(무수정 증거)."""
    con = C.ro(C.SHADOW_DB)
    fz = {k: v for k, v in con.execute("select key,value from meta")}
    con.close()
    src = C.jload(C.FROZEN_P54) or {}
    proto = {p["id"]: p.get("param_sha256") for p in (src.get("prototypes") or [])}
    want = json.loads(fz.get("frozen_param_sha256") or "{}")
    code_now = C.sha(C.P54_PY)
    return {
        "param_match": {k: (want.get(k) == proto.get(k)) for k in want},
        "param_ledger": want, "param_source": proto,
        "code_ledger": fz.get("frozen_code_sha256"), "code_now": code_now,
        "code_match": fz.get("frozen_code_sha256") == code_now,
        "prospective_start_at": fz.get("prospective_start_at"),
    }


def rule_recompute(sym, round_iso):
    """동일 5분 회차의 52차 규칙값(z_vol_5m·ret_5m)을 원본 1분봉으로 재계산."""
    rt = parse_iso(round_iso)
    bars = C.up_bars([sym], rt - 7200, rt + 300).get(sym)
    if not bars or bars["ts"].size < 20:
        return None
    ts, v, c = bars["ts"], bars["volume"], bars["close"]
    j = np.searchsorted(ts, rt - 60, side="right") - 1      # 판단봉(마감=round_at)
    if j < 60:
        return None
    lo5 = np.searchsorted(ts, rt - 300, side="left")
    lo60 = np.searchsorted(ts, rt - 3600, side="left")
    v5 = v[lo5:j + 1].sum()
    v60 = v[lo60:j + 1]
    mean60 = v60.sum() / 60.0
    var60 = (v60 * v60).sum() / 60.0 - mean60 ** 2
    z = (v5 / 5.0 - mean60) / np.sqrt(var60) if var60 and var60 > 1e-12 else None
    p_now = np.searchsorted(ts, rt - 60, side="right") - 1
    p_prev = np.searchsorted(ts, rt - 360, side="right") - 1     # 5분 전
    ret5 = c[p_now] / c[p_prev] - 1.0 if p_prev >= 0 else None
    tv5 = float((c[lo5:j + 1] * v[lo5:j + 1]).sum())
    return {"z_vol_5m": C.r_(z, 4), "ret_5m_pct": C.r_(ret5 * 100, 4) if ret5 is not None else None,
            "rule_fires": bool((z or -9) >= 2.5 and (ret5 or -9) >= 0.01),
            "tv5_krw": C.r_(tv5, 0), "bars_in_5min": int((ts[lo5:j + 1]).size)}


def operating_signals(syms):
    """기존 운영 전략(GEN3·ZVOL·GEN2)이 같은 종목을 포착했는지(같은 회차 ±5분)."""
    out = {}
    for f, name in (("forward_trades_gen3.json", "UPBIT_GEN3"),
                    ("forward_trades_zvol.json", "UP_ZVOL_GATE"),
                    ("forward_trades_gen2.json", "UPBIT_GEN2")):
        try:
            d = C.jload(C.OP_STATE / f) or {}
        except Exception:
            continue
        for k in ("open", "closed", "pending"):
            arr = d.get(k)
            if isinstance(arr, dict):
                arr = list(arr.values())
            if not isinstance(arr, list):
                continue
            for t in arr:
                s = str(t.get("symbol") or "")
                bt = t.get("signal_bar_ts") or t.get("entry_bar_ts") or t.get("first_seen_at")
                if s:
                    out.setdefault(s, []).append({"track": name, "state": k, "bar": bt,
                                                  "id": t.get("id")})
    return out


def five_min_bars(sym, t_from, t_to):
    b = C.up_bars([sym], t_from, t_to).get(sym)
    if not b or b["ts"].size == 0:
        return None
    ts = b["ts"].astype(np.int64)
    bb = (ts // 300).astype(np.int64)
    u = np.unique(bb)
    o = np.zeros(u.size); h = np.zeros(u.size); l = np.zeros(u.size); cl = np.zeros(u.size)
    tv = np.zeros(u.size); cnt = np.zeros(u.size)
    for k in range(u.size):
        m = bb == u[k]
        o[k] = b["open"][m][0]; h[k] = b["high"][m].max(); l[k] = b["low"][m].min()
        cl[k] = b["close"][m][-1]; tv[k] = float((b["close"][m] * b["volume"][m]).sum()); cnt[k] = m.sum()
    return {"bin": u, "open": o, "high": h, "low": l, "close": cl, "tv": tv, "n": cnt}


def volume_fill(sym, entry_ts, order_krw, bar5):
    """5분 거래대금 대비 참여율로 부분체결 재평가(사전 고정: 단일 5분봉 참여 상한 10%)."""
    if bar5 is None:
        return None
    b = int(int(entry_ts) // 300)
    i = int(np.searchsorted(bar5["bin"], b))
    if i >= bar5["bin"].size or bar5["bin"][i] != b:
        return {"participation": None, "fill_ratio": 0.0, "fill_krw": 0.0, "reason": "no_bar"}
    tv = float(bar5["tv"][i])
    if tv <= 0:
        return {"participation": None, "fill_ratio": 0.0, "fill_krw": 0.0, "reason": "no_trade"}
    part = order_krw / tv
    ratio = min(1.0, 0.10 / part) if part > 0.10 else 1.0
    return {"participation": C.r_(part, 6), "fill_ratio": C.r_(ratio, 4),
            "fill_krw": C.r_(order_krw * ratio, 0), "tv5_krw": C.r_(tv, 0), "reason": "ok"}


def portfolio(positions, bars_cache, cap=CAPITAL, slots=SLOTS, order=ORDER_KRW):
    """자본 300만·슬롯 3·종목당 100만원, 5분 MTM 자산곡선(원장 체결가/청산가 사용)."""
    if not positions:
        return None
    ev = []
    for p in sorted(positions, key=lambda z: z["entry_time"]):
        ev.append({"sym": p["symbol"], "entry_ts": parse_iso(p["entry_time"]),
                   "entry_px": float(p["entry_price"]), "exit_ts": parse_iso(p["exit_time"]),
                   "exit_px": float(p["exit_price"]), "net_pct": float(p["net_return"]),
                   "cost_ratio": (float(p["fees"]) + float(p["spread_cost"]) + float(p["slippage"])) / 100.0})
    t0 = min(e["entry_ts"] for e in ev) // 300 * 300 - 300
    t1 = max(e["exit_ts"] for e in ev) // 300 * 300 + 600
    bins = np.arange(t0, t1, 300)
    cash = cap
    pos = []
    realized = 0.0
    curve = []
    taken = 0
    for t in bins:
        # 청산
        keep = []
        for p in pos:
            if p["exit_ts"] <= t + 300:
                val = p["qty"] * p["exit_px"]
                cash += val
                realized += val - p["cost"]
                p["done"] = True
            else:
                keep.append(p)
        pos = keep
        # 진입
        for e in ev:
            if e["entry_ts"] <= t < e["entry_ts"] + 300 and not e.get("seen"):
                e["seen"] = True
                if len(pos) >= slots:
                    continue
                if any(p["sym"] == e["sym"] for p in pos):
                    continue
                take = min(order, cash)
                if take <= 1:
                    continue
                fee = take * e["cost_ratio"]
                cash -= take + fee
                qty = take / e["entry_px"]
                pos.append({"sym": e["sym"], "qty": qty, "entry_px": e["entry_px"],
                            "exit_px": e["exit_px"], "exit_ts": e["exit_ts"], "cost": take + fee})
                taken += 1
        mtm = cash
        for p in pos:
            b = bars_cache.get(p["sym"])
            px = p["entry_px"]
            if b is not None:
                i = int(np.searchsorted(b["bin"], int(t // 300)))
                if i < b["bin"].size and b["bin"][i] == int(t // 300):
                    px = float(b["close"][i])
            mtm += p["qty"] * px
        curve.append(mtm)
    for p in pos:          # 기말 미해결
        realized += p["qty"] * p["exit_px"] - p["cost"]
    eq = np.asarray(curve, float)
    return {"n_positions": taken, "final_equity": C.r_(float(eq[-1]) if eq.size else cap),
            "total_net_pct": C.r_((float(eq[-1]) - cap) / cap * 100) if eq.size else None,
            "mdd_pct": C.mdd(eq), "curve_bins": int(eq.size),
            "curve_start_kst": C.kst(bins[0]) if bins.size else None,
            "curve_end_kst": C.kst(bins[-1]) if bins.size else None,
            "equity_head": [C.r_(float(x), 2) for x in eq[:3]],
            "equity_min": C.r_(float(eq.min()), 2) if eq.size else None}


def surge_episodes(t_from, t_to, gap_min=30):
    """전 종목 +5%/+10%/+20% 급등 에피소드(60분 내, 30분 병합) — 1분봉 직접 계산."""
    con = C.ro(C.UP_DB)
    syms = [r[0] for r in con.execute("select distinct market from candles_1m")]
    con.close()
    eps = {5.0: [], 10.0: [], 20.0: []}
    for sym in syms:
        b = C.up_bars([sym], t_from - 3600, t_to).get(sym)
        if not b or b["ts"].size < 30:
            continue
        ts = b["ts"].astype(np.int64)
        bb = ts // 300
        u, inv = np.unique(bb, return_inverse=True)
        hi = np.full(u.size, -np.inf)
        np.maximum.at(hi, inv, b["high"])
        cl = np.zeros(u.size)
        cl[inv] = b["close"]
        for lv in eps:
            # 60분(12빈) 내 최고가 도달
            reach = np.zeros(u.size, bool)
            for k in range(u.size):
                seg = hi[k + 1:k + 13]
                if seg.size and cl[k] > 0 and np.nanmax(seg) >= cl[k] * (1 + lv / 100.0):
                    reach[k] = True
            idx = np.where(reach)[0]
            if idx.size == 0:
                continue
            cur = None
            for k in idx:
                t = int(u[k] * 300)
                if cur is not None and t - cur <= gap_min * 60:
                    continue
                cur = t
                if t_from <= t <= t_to:
                    eps[lv].append({"market": sym, "ts": t})
    for lv in eps:
        eps[lv].sort(key=lambda x: x["ts"])
    return eps


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    rows = ledger_rows()
    fz = fz_check()
    md, tick = meta()

    # ── 0) 원장 기본
    pos = []
    for r in rows:
        pos.append({
            "ledger_id": r["ledger_id"], "event_id": r["event_id"], "symbol": r["symbol"],
            "strategy": r["strategy_id"], "round_at": r["round_at"],
            "decision_at": r["decision_at"], "first_received_at": r["first_received_at"],
            "entry_time": r["entry_decision_at"], "exit_time": r["exit_decision_at"],
            "entry_price": r["entry_price"], "exit_price": r["exit_price"],
            "net_return": r["net_return"], "realized_return": r["realized_return"],
            "fees": r["fees"], "spread_cost": r["spread_cost"], "slippage": r["slippage"],
            "pnl_krw": r["cum_realized_pnl_krw"], "fill_status": r["fill_status"],
            "exit_reason": r["exit_reason"], "entry_fillable": r["entry_fillable_krw"],
            "exit_fillable": r["exit_fillable_krw"], "entry_fill_ratio": r["entry_fill_ratio"],
            "entry_quote_delay_s": r["entry_quote_delay_s"], "exit_quote_delay_s": r["exit_quote_delay_s"],
            "entry_age_s": r["entry_quote_age_s"], "exit_age_s": r["exit_quote_age_s"],
            "entry_spread_pct": r["entry_spread_pct"], "exit_spread_pct": r["exit_spread_pct"],
            "decision_lag_s": r["decision_lag_s"], "gate_frozen": r["gate_frozen_pass"],
            "rule_score": r["rule_score"], "rank_score": r["rank_score"], "chase_prob": r["chase_prob"],
            "aux": json.loads(r["aux_json"] or "{}"),
        })
    uniq = {}
    for p in pos:
        uniq.setdefault((p["symbol"], p["round_at"]), []).append(p)
    unique_events = []
    for (sym, rt), ps in sorted(uniq.items(), key=lambda kv: kv[0][1]):
        strats = sorted({x["strategy"] for x in ps})
        if strats == ["P1_rule_struct"]:
            cat = "P1_only"
        elif strats == ["P2_natural_rule_chase_demote"]:
            cat = "P2_only"
        else:
            cat = "both"
        base = next((x for x in ps if x["strategy"] == "P1_rule_struct"), ps[0])
        rec = rule_recompute(sym, rt)
        unique_events.append({"symbol": sym, "round_at": rt, "strategies": strats, "category": cat,
                              "positions": [x["ledger_id"] for x in ps],
                              "net_return": base["net_return"], "pnl_krw": base["pnl_krw"],
                              "entry_time": base["entry_time"], "exit_time": base["exit_time"],
                              "exit_reason": base["exit_reason"], "rule_recompute": rec,
                              "gate_frozen_pass": base["gate_frozen"],
                              "entry_quote_delay_s": base["entry_quote_delay_s"],
                              "exit_quote_delay_s": base["exit_quote_delay_s"]})

    # ── 1) 기존 모델 대비
    op = operating_signals([u["symbol"] for u in unique_events])
    for u in unique_events:
        rt = parse_iso(u["round_at"])
        hits = []
        for t in op.get(u["symbol"], []):
            try:
                bt = parse_iso(str(t["bar"]).replace(" ", "T")) if t["bar"] else None
            except Exception:
                bt = None
            if bt is None or abs(bt - rt) <= 3600:
                hits.append(t)
        u["operating_hits"] = hits
    op_captured = sum(1 for u in unique_events if u["operating_hits"])
    base_rule_fires = sum(1 for u in unique_events if (u["rule_recompute"] or {}).get("rule_fires"))

    # ── 2) 체결·유동성 재평가
    fills = []
    bars_cache = {}
    for p in pos:
        b5 = five_min_bars(p["symbol"], parse_iso(p["entry_time"]) - 3600,
                           parse_iso(p["exit_time"]) + 1800)
        if b5 is not None:
            bars_cache[p["symbol"]] = b5
        f1 = volume_fill(p["symbol"], parse_iso(p["entry_time"]), ORDER_KRW, b5)
        f3 = volume_fill(p["symbol"], parse_iso(p["entry_time"]), ORDER_KRW * 3, b5)
        fx = volume_fill(p["symbol"], parse_iso(p["exit_time"]), ORDER_KRW, b5)
        net = p["net_return"]
        fills.append({
            "ledger_id": p["ledger_id"], "symbol": p["symbol"], "strategy": p["strategy"],
            "entry_time": p["entry_time"], "net_return_pct": net,
            "book_entry_fillable_krw": p["entry_fillable"], "book_exit_fillable_krw": p["exit_fillable"],
            "book_entry_fill_ratio": p["entry_fill_ratio"],
            "vol_1m_order": f1, "vol_3m_order": f3, "vol_exit": fx,
            "pnl_krw_book": p["pnl_krw"],
            "pnl_krw_volfill_1m": C.r_(p["pnl_krw"] * (f1 or {}).get("fill_ratio", 0), 0) if f1 else None,
            "cost_check_pct": C.r_((p["realized_return"] or 0) - (p["fees"] or 0)
                                   - (p["spread_cost"] or 0) - (p["slippage"] or 0) - net, 6),
            "decision_lag_s": p["decision_lag_s"],
        })

    # ── 3) 포트폴리오(전략별·고유 기회)
    def pf(pos_list):
        return portfolio(pos_list, bars_cache)

    p1_pos = [p for p in pos if p["strategy"] == "P1_rule_struct"]
    p2_pos = [p for p in pos if p["strategy"] == "P2_natural_rule_chase_demote"]
    uq_pos = []
    for u in unique_events:
        uq_pos.append(next(p for p in pos if p["ledger_id"] == u["positions"][0]))
    pf_all = {"P1": pf(p1_pos), "P2": pf(p2_pos), "unique": pf(uq_pos),
              "all_positions_dedup": pf(sorted(pos, key=lambda z: z["ledger_id"]))}

    # ── 4) 집계
    def agg(plist):
        nets = np.array([p["net_return"] for p in plist], float)
        pnl = np.array([p["pnl_krw"] for p in plist], float)
        kinds = {}
        for p in plist:
            kinds[p["exit_reason"]] = kinds.get(p["exit_reason"], 0) + 1
        return {"n": len(plist), "sum_net_pct": C.r_(float(nets.sum())),
                "mean_net_pct": C.r_(float(nets.mean())),
                "median_net_pct": C.r_(float(np.median(nets))),
                "win_rate": C.r_(float((nets > 0).mean())),
                "sum_pnl_krw": C.r_(float(pnl.sum()), 0),
                "exits": kinds,
                "mean_ci95": C.boot_mean(nets, n=20000)}

    by_strategy = {"P1": agg(p1_pos), "P2": agg(p2_pos)}
    by_cat = {}
    for cat in ("P1_only", "P2_only", "both"):
        evs = [u for u in unique_events if u["category"] == cat]
        by_cat[cat] = {"n_events": len(evs), "n_positions": sum(len(u["positions"]) for u in evs),
                       "sum_net_pct": C.r_(sum(u["net_return"] for u in evs)),
                       "mean_net_pct": C.r_(sum(u["net_return"] for u in evs) / len(evs)) if evs else None,
                       "sum_pnl_krw": C.r_(sum(u["pnl_krw"] for u in evs), 0),
                       "symbols": [u["symbol"] for u in evs]}
    uniq_nets = np.array([u["net_return"] for u in unique_events], float)
    uniq_pnl = np.array([u["pnl_krw"] for u in unique_events], float)
    unique_agg = {"n": len(unique_events), "sum_net_pct": C.r_(float(uniq_nets.sum())),
                  "mean_net_pct": C.r_(float(uniq_nets.mean())),
                  "win_rate": C.r_(float((uniq_nets > 0).mean())),
                  "sum_pnl_krw": C.r_(float(uniq_pnl.sum()), 0),
                  "mean_ci95": C.boot_mean(uniq_nets, n=20000),
                  "sum_pnl_ci95": C.boot_mean(uniq_pnl, n=20000),
                  "targets": int(sum(1 for u in unique_events if u["exit_reason"] == "target")),
                  "stops": int(sum(1 for u in unique_events if u["exit_reason"] == "stop")),
                  "timeouts": int(sum(1 for u in unique_events if u["exit_reason"] == "timeout")),
                  "capital_total_pct": pf_all["unique"]["total_net_pct"] if pf_all["unique"] else None,
                  "capital_mdd_pct": pf_all["unique"]["mdd_pct"] if pf_all["unique"] else None}

    # ── 5) 우연성 통제(이항 검정)
    from math import comb
    p_target = 0.106      # 54차 P2 60분 +5% 목표 도달률
    p_win = 0.318         # 54차 P2 승률
    k_t = unique_agg["targets"]
    k_w = int((uniq_nets > 0).sum())
    n = len(unique_events)
    binom_t = sum(comb(n, k) * p_target ** k * (1 - p_target) ** (n - k) for k in range(k_t, n + 1))
    binom_w = sum(comb(n, k) * p_win ** k * (1 - p_win) ** (n - k) for k in range(k_w, n + 1))
    # 전체 포지션 기준(중복 포함)도
    all_nets = np.array([p["net_return"] for p in pos], float)
    k_t6 = int(sum(1 for p in pos if p["exit_reason"] == "target"))
    k_w6 = int((all_nets > 0).sum())
    binom_t6 = sum(comb(len(pos), k) * p_target ** k * (1 - p_target) ** (len(pos) - k)
                   for k in range(k_t6, len(pos) + 1))
    binom_w6 = sum(comb(len(pos), k) * p_win ** k * (1 - p_win) ** (len(pos) - k)
                   for k in range(k_w6, len(pos) + 1))

    # ── 6) 종목·시간대
    by_sym = {}
    for p in pos:
        d = by_sym.setdefault(p["symbol"], {"n": 0, "sum_net": 0.0, "pnl": 0.0})
        d["n"] += 1
        d["sum_net"] += p["net_return"]
        d["pnl"] += p["pnl_krw"]
    by_sym = {k: {"n": v["n"], "mean_net_pct": C.r_(v["sum_net"] / v["n"]),
                  "sum_pnl_krw": C.r_(v["pnl"], 0)} for k, v in by_sym.items()}
    by_hour = {}
    for p in pos:
        h = datetime.fromisoformat(p["entry_time"]).hour
        band = "19-21" if h < 21 else ("21-23" if h < 23 else "23-01")
        d = by_hour.setdefault(band, {"n": 0, "sum_net": 0.0, "pnl": 0.0})
        d["n"] += 1
        d["sum_net"] += p["net_return"]
        d["pnl"] += p["pnl_krw"]
    by_hour = {k: {"n": v["n"], "mean_net_pct": C.r_(v["sum_net"] / v["n"]),
                   "sum_pnl_krw": C.r_(v["pnl"], 0)} for k, v in by_hour.items()}

    # ── 7) 미포착 급등(전진 구간)
    t0 = parse_iso(PROSPECTIVE_START)
    t1 = parse_iso("2026-11-23T08:45:00+09:00")
    eps = surge_episodes(t0, t1)
    sig = [(u["symbol"], parse_iso(u["entry_time"])) for u in unique_events]
    missed = {}
    for lv, lst in eps.items():
        caught = 0
        for e in lst:
            if any(s == e["market"] and e["ts"] - 600 <= tt <= e["ts"] + 3600 for s, tt in sig):
                caught += 1
        missed[f"+{int(lv)}%"] = {"episodes": len(lst), "captured": caught,
                                  "capture_rate": C.r_(caught / len(lst)) if lst else None}

    # ── 8) 지연·수신
    delays = {
        "decision_lag_s": [p["decision_lag_s"] for p in pos],
        "entry_quote_delay_s": [p["entry_quote_delay_s"] for p in pos],
        "exit_quote_delay_s": [p["exit_quote_delay_s"] for p in pos],
        "entry_quote_age_s": [p["entry_age_s"] for p in pos],
        "first_received_to_decision_s": [
            C.r_(parse_iso(p["decision_at"]) - parse_iso(p["first_received_at"]), 1) for p in pos],
    }

    out = {
        "generated_at": C.now_kst(),
        "boundary": "prospective_shadow.db 읽기 전용 · P1/P2 동결 파라미터·규칙 무수정 · 자동주문 0",
        "frozen_check": fz,
        "ledger": {"n_positions": len(pos), "n_unique_events": len(unique_events),
                   "prospective_start_at": md.get("prospective_start_at"),
                   "ticks": tick, "counts": {"rows": len(pos)}},
        "unique_events": unique_events,
        "categories": by_cat,
        "by_strategy": by_strategy,
        "unique_opportunity": unique_agg,
        "ports": pf_all,
        "fills": fills,
        "by_symbol": by_sym, "by_hour": by_hour, "delays": delays,
        "missed_surges": missed,
        "existing_model": {
            "definition": "기존 모델 = ① 상위 52차 규칙(z_vol_5m>=2.5 & ret_5m>=1%) ② 운영 전략 "
                          "UPBIT_GEN3·UP_ZVOL_GATE·UPBIT_GEN2 (동일 회차 ±60분 포착)",
            "base_rule_fires": base_rule_fires, "n_events": len(unique_events),
            "operating_captured": op_captured,
            "operating_capture_rate": C.r_(op_captured / max(len(unique_events), 1)),
            "note": "P1·P2는 52차 규칙 후보 위에서만 작동하므로 규칙 대비 고유 포착은 구조적으로 0. "
                    "운영 전략 대비로는 아래와 같다(전략·청산규칙이 달라 직접 비교 아님).",
        },
        "small_sample_control": {
            "n_unique": n, "targets": k_t, "wins": k_w,
            "binom_p_target_ge_k": C.r_(binom_t, 4), "binom_p_win_ge_k": C.r_(binom_w, 4),
            "p_target_assumed": p_target, "p_win_assumed": p_win,
            "n_positions6": len(pos), "targets6": k_t6, "wins6": k_w6,
            "binom_p_target_ge_k6": C.r_(binom_t6, 4), "binom_p_win_ge_k6": C.r_(binom_w6, 4),
            "verdict": "고유 4건·포지션 6건으로는 통계적 유의성 판정 불가. "
                       "P1·P2 동결 유지, 미래 표본 축적 필요.",
        },
        "verdict": {
            "P1_A_criteria": "고유 신호/중복 포지션 분리 집계 완료 · 미래 평가는 동결 상태로 계속",
            "promotion": "불가 — 표본 부족(고유 4건)으로 승격 판단 근거 없음",
        },
    }
    C.jsave(OUT / "p1a_shadow_reeval.json", out)
    print(json.dumps({k: out[k] for k in ("categories", "by_strategy", "unique_opportunity",
                                          "small_sample_control", "missed_surges", "existing_model")},
                     ensure_ascii=False, indent=1)[:4000])


if __name__ == "__main__":
    main()
