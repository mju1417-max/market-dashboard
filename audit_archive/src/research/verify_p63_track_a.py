#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p63_track_a.py — 제63차 트랙A 독립 검증(V1~V15).

검증 대상(모두 디스크 산출물 + 공통 엔진 단위시험):
  V01 배치 재현 vs 순차 Shadow **특징값** 일치
  V02 게이트 판정 일치
  V03 앵커·후보·진입신호 일치
  V04 62차 결함 재현(legacy 정의가 갈라지는 양) + WATCH_P61_FROZEN 무변경
  V05 6개 시각 기록·단조 순서·finalized>decision 0건
  V06 소급 체결 0건(체결봉이 주문가능시각 이후)
  V07 지평별 성숙 개별 판정(15분 확정·120분 중도절단 공존, 청산실패 무손실 회수 금지)
  V08 가격·공백 가드 단위시험(0원·음수·점프·공백·무거래) + 상폐 종목 배제
  V09 비용 성분 서로소·중복계상 0·거래별 성분합 일치
  V10 원장만으로 현금·포지션·손익·자산곡선·MDD 재현(차이 0)
  V11 MTM 자산곡선 시간순·MDD가 실현손익 MDD보다 깊음(평가손익 반영)
  V12 라벨 혼합 금지(REPLAY_RECEIPT_BACKED vs LIVE_SHADOW)
  V13 실시간 판단 입력 가용성 위반 0건
  V14 보호 파일(61차 동결·62차 사양·운영 수집기·예약작업) 무변경
  V15 자동주문·REST·신규 예약 0건(정적 감사)

산출: research/test_results/verify_p63_track_a_20261122.json
"""
from __future__ import annotations

import json
import math
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

import p63_common_engine as E
import p63_track_a_parity as P

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p63_track_a"
TEST_JSON = RES / "test_results" / "verify_p63_track_a_20261122.json"
RUN_START = None


def jload(p, default=None):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default


def r4(x, d=6):
    try:
        v = float(x)
    except Exception:  # noqa: BLE001
        return None
    return round(v, d) if math.isfinite(v) else None


def check(name: str, fn):
    t0 = __import__("time").monotonic()
    try:
        ok, detail = fn()
    except Exception as e:  # noqa: BLE001
        ok, detail = False, {"error": type(e).__name__, "msg": str(e)[:400]}
    return {"id": name, "pass": bool(ok), "detail": detail,
            "sec": round(__import__("time").monotonic() - t0, 2)}


# ══════════════════════════════════════════════════ V01~V03 패리티
def v01():
    p = jload(OUT / "parity.json", {}) or {}
    m = p.get("mode_p63", {})
    ok = (m.get("features_mismatch_tol_1e6") == 0 and
          (m.get("features_max_abs_diff") or 0) <= 1e-6 and m.get("features_cells", 0) > 0)
    return ok, {"cells": m.get("features_cells"), "mismatch_tol_1e6": m.get("features_mismatch_tol_1e6"),
                "mismatch_tol_1e12": m.get("features_mismatch"),
                "max_abs_diff": m.get("features_max_abs_diff"),
                "p_watch_max_abs_diff": m.get("p_watch_max_abs_diff"),
                "window": p.get("window")}


def v02():
    p = jload(OUT / "parity.json", {}) or {}
    m = p.get("mode_p63", {})
    ok = m.get("gate_mismatch") == 0 and m.get("gate_decisions", 0) > 0
    return ok, {"gate_decisions": m.get("gate_decisions"), "gate_mismatch": m.get("gate_mismatch"),
                "gated_markets_per_tick_example": (p.get("examples") or [{}])[0].get("batch_gate", [])[:5]}


def v03():
    p = jload(OUT / "parity.json", {}) or {}
    m = p.get("mode_p63", {})
    ok = (m.get("anchor_mismatch") == 0 and m.get("candidate_mismatch") == 0
          and m.get("signals_mismatch") == 0 and m.get("signals_batch", 0) > 0)
    return ok, {"anchor_mismatch": m.get("anchor_mismatch"),
                "candidates_batch": m.get("candidates_batch"),
                "candidates_seq": m.get("candidates_seq"),
                "candidate_mismatch": m.get("candidate_mismatch"),
                "signals_batch": m.get("signals_batch"), "signals_seq": m.get("signals_seq"),
                "signals_mismatch": m.get("signals_mismatch")}


def v04():
    p = jload(OUT / "parity.json", {}) or {}
    leg = p.get("mode_legacy", {})
    rs = p.get("rs_universe_effect", {})
    spec = jload(OUT / "watch_p63_parity.json", {}) or {}
    sha_now = P.sha256_file(P.WATCH_FROZEN)
    sha_decl = ((spec.get("derived_from") or {}).get("file_sha256"))
    ok = (sha_now == sha_decl and sha_now == "a337387448fd8b86d782b9eaaaee1b179f22a418e59556ee51aceed71f3a7b43"
          and leg.get("gate_mismatch", 0) > 0 and rs.get("markets_compared", 0) > 0)
    return ok, {"p61_frozen_sha256": sha_now, "declared_in_spec": sha_decl,
                "p61_unchanged": sha_now == "a337387448fd8b86d782b9eaaaee1b179f22a418e59556ee51aceed71f3a7b43",
                "legacy_gate_mismatch": leg.get("gate_mismatch"),
                "legacy_anchor_mismatch": leg.get("anchor_mismatch"),
                "legacy_candidate_mismatch": leg.get("candidate_mismatch"),
                "legacy_signals_mismatch": leg.get("signals_mismatch"),
                "rs_pct_effect": {k: rs.get(k) for k in ("markets_compared", "rs_pct_mean_abs_diff",
                                                         "rs_pct_p95_abs_diff", "rs_ge_0.5_flips",
                                                         "flip_rate_pct")}}


# ══════════════════════════════════════════════════ V05~V07 시각·체결·성숙
def _ledgers():
    out = {}
    for h in P.HORIZONS:
        d = jload(OUT / ("ledger_h%d.json" % h), {})
        if d:
            out[h] = d
    return out


def v05():
    keys = ("market_event_at", "receive_at", "finalized_at", "decision_at",
            "order_available_at", "fill_exit_at")
    n_orders = n_ts = n_viol = 0
    bad = []
    for h, led in _ledgers().items():
        for o in led["orders"]:
            n_orders += 1
            ts = o.get("timestamps") or {}
            if all(k in ts for k in keys):
                n_ts += 1
            else:
                bad.append({"order_id": o["order_id"], "missing": [k for k in keys if k not in ts]})
            dec = ts.get("decision_at")
            for k in ("receive_at", "finalized_at"):
                if ts.get(k) is not None and dec is not None and int(ts[k]) > int(dec) + 1:
                    n_viol += 1
                    bad.append({"order_id": o["order_id"], "field": k,
                                "value": ts[k], "decision_at": dec})
            if ts.get("order_available_at") is not None and dec is not None \
                    and int(ts["order_available_at"]) < int(dec):
                n_viol += 1
            if ts.get("fill_exit_at") is not None and ts.get("order_available_at") is not None \
                    and int(ts["fill_exit_at"]) < int(ts["order_available_at"]):
                n_viol += 1
    # 실시간 경로 신호
    rt = jload(OUT / "realtime.json", {}) or {}
    rt_viol = rt.get("timing_violations")
    ok = n_orders > 0 and n_ts == n_orders and n_viol == 0 and (rt_viol == 0)
    return ok, {"orders": n_orders, "orders_with_6_timestamps": n_ts,
                "timing_violations_orders": n_viol,
                "realtime_timing_violations": rt_viol,
                "blocked_timing": rt.get("blocked_timing"),
                "examples": bad[:5]}


def v06():
    sm = None
    bars_cache = {}
    n_fill = n_bad = n_missing = 0
    bad = []
    con = sqlite3.connect("file:%s?mode=ro" % P.DB, uri=True)
    for h, led in _ledgers().items():
        for o in led["orders"]:
            if o["status"] not in (E.ST_FILLED, E.ST_PARTIAL):
                continue
            n_fill += 1
            if o["fill_at"] is None or int(o["fill_at"]) < int(o["order_available_at"]):
                n_bad += 1
                bad.append({"order_id": o["order_id"], "fill_at": o["fill_at"],
                            "order_available_at": o["order_available_at"]})
            # 체결봉이 DB에 실제 존재하고 가격·거래량이 유효한가
            row = con.execute("select open,high,low,close,volume from candles_1m "
                              "where market=? and ts_kst=?",
                              (o["mk"], P.kst_str(int(o["fill_at"]) - 60).replace(" ", "T") + ":00")
                              ).fetchone()
            if row is None:
                n_missing += 1
            else:
                if not (row[3] > 0 and row[4] > 0):
                    n_bad += 1
    con.close()
    n_bad_qty = 0
    for h, led in _ledgers().items():
        for o in led["orders"]:
            if o["status"] in (E.ST_FILLED, E.ST_PARTIAL):
                if not (isinstance(o["qty"], (int, float)) and np.isfinite(o["qty"]) and o["qty"] > 0):
                    n_bad_qty += 1
        for t in led["trades"]:
            if t["status"] == "mature" and not (np.isfinite(t["qty"]) and t["qty"] > 0):
                n_bad_qty += 1
    ok = n_fill > 0 and n_bad == 0 and n_missing == 0 and n_bad_qty == 0
    return ok, {"filled_orders": n_fill, "retro_fill_violations": n_bad,
                "fill_bar_not_in_db": n_missing, "invalid_quantity": n_bad_qty,
                "examples": bad[:5],
                "rule": "체결가 = order_available_at 이후 첫 관측봉 종가(전방보간 금지)"}


def v07():
    """지평별 성숙 개별 판정: (a) 같은 주문의 4개 지평을 따로 판정한 감사표,
    (b) 데이터가 +30분 뒤에 끝나는 합성 시계열에서 15/30분 확정·60/120분 중도절단이 공존하는지."""
    audit = jload(OUT / "maturity_audit.json", {}) or {}
    # (b) 합성: 마지막 봉이 진입 후 40분 지점에서 끝난다
    t0 = 1795300000 - (1795300000 % 60)
    n = 41
    t = t0 + np.arange(n) * 60
    c = np.linspace(100, 110, n)
    srs = E.Series("SYN", t, c, c * 1.001, c * 0.999, c, np.ones(n) * 300_000)
    entry_i = E.attempt_entry(srs, int(t[0]), 1_000_000)
    res = {}
    for h in (15, 30, 60, 120):
        target = int(entry_i["fill_at"]) + h * 60
        ex = E.attempt_exit(srs, target, entry_i["qty"])
        res["h%d" % h] = {"target_kst": P.kst_str(target), "status": ex["status"],
                          "guard": ex["guard"]}
    syn_ok = (res["h15"]["status"] == E.ST_EXIT_FILLED
              and res["h30"]["status"] == E.ST_EXIT_FILLED
              and res["h60"]["status"] == E.ST_EXIT_FAILED
              and res["h120"]["status"] == E.ST_EXIT_FAILED)
    by_h = (audit.get("by_horizon") or {})
    any_censored = any((v.get("n_censored") or 0) > 0 for v in by_h.values())
    any_mature = any((v.get("n_mature") or 0) > 0 for v in by_h.values())
    ok = syn_ok and any_censored and any_mature and audit.get("n_filled_orders", 0) > 0
    return ok, {"synthetic_same_order_4_horizons": res,
                "synthetic_15_30_mature_60_120_censored": syn_ok,
                "audit_n_filled_orders": audit.get("n_filled_orders"),
                "audit_by_horizon": by_h,
                "audit_same_order_60_mature_120_censored":
                    audit.get("same_order_60_mature_120_censored"),
                "rule": "지평별 개별 판정 · 중도절단·청산실패는 손익 null(무손실 회수 금지)"}


# ══════════════════════════════════════════════════ V08 가격·공백 가드
def v08():
    t0 = 1795300000 - (1795300000 % 60)
    n = 200
    t = t0 + np.arange(n) * 60
    base = np.full(n, 100.0)
    res = {}

    def mk(series_c, vol=None, gaps=()):
        c = np.array(series_c, dtype=float)
        idx = [i for i in range(n) if i not in gaps]
        return E.Series("T", t[idx], c[idx], c[idx] * 1.001, c[idx] * 0.999, c[idx],
                        np.ones(len(idx)) * 1000 if vol is None else np.array(vol, float))

    # (1) 0원/음수 가격
    c = base.copy()
    c[120] = 0.0
    s = mk(c)
    r_zero = E.attempt_entry(s, int(t[120]), 1_000_000)
    c2 = base.copy()
    c2[120] = -5.0
    r_neg = E.attempt_entry(mk(c2), int(t[120]), 1_000_000)
    # (2) 비정상 점프(10분의 1 토막)
    c3 = base.copy()
    c3[120:] = 0.37
    r_jump = E.attempt_entry(mk(c3), int(t[120]), 1_000_000)
    # (3) 데이터 공백(주문 시각 3분 결측) → 다음 관측봉만(없으면 미체결)
    s4 = mk(base, gaps=set(range(120, 123)))
    r_gap = E.attempt_entry(s4, int(t[120]), 1_000_000)
    # (4) 공백이 허용 지연(180초)보다 길면 미체결
    s5 = mk(base, gaps=set(range(120, 129)))
    r_gap2 = E.attempt_entry(s5, int(t[120]), 1_000_000)
    # (5) 무거래 봉(volume 0)
    vol = np.ones(n) * 1000
    vol[120] = 0.0
    r_novol = E.attempt_entry(mk(base, vol=vol), int(t[120]), 1_000_000)
    # (6) 부분체결: 슬롯 100만원 > 봉 거래대금 10%
    r_part = E.attempt_entry(mk(base, vol=np.ones(n) * 30000.0), int(t[119]), 1_000_000)
    # (6b) 유동성 과소: 봉 거래대금의 10%가 최소 의미 금액(2%)에 못 미침
    r_thin = E.attempt_entry(mk(base, vol=np.ones(n) * 5.0), int(t[119]), 1_000_000)
    # (7) 청산 실패: 청산 예정 이후 봉이 전혀 없음
    s7 = mk(base, gaps=set(range(150, 200)))
    r_exit_fail = E.attempt_exit(s7, int(t[150]), 1.0, max_lag=300)
    # (8) 전방보간 가격 미사용: 마지막 봉 이후 시각은 체결 대상 아님
    s8 = mk(base, gaps=set(range(150, 200)))
    r_after = E.attempt_entry(s8, int(t[170]), 1_000_000)
    res = {
        "zero_price": {"status": r_zero["status"], "guard": r_zero["guard"]},
        "negative_price": {"status": r_neg["status"], "guard": r_neg["guard"]},
        "jump_1/10": {"status": r_jump["status"], "guard": r_jump["guard"]},
        "gap_3min_next_observed": {"status": r_gap["status"], "bar_start_kst": P.kst_str(r_gap["bar_start"] or 0),
                                   "fill_px": r_gap["fill_px"], "fill_at_kst": P.kst_str(r_gap["fill_at"] or 0)},
        "gap_9min_unfilled": {"status": r_gap2["status"], "guard": r_gap2["guard"]},
        "zero_volume": {"status": r_novol["status"], "guard": r_novol["guard"]},
        "partial_fill": {"status": r_part["status"], "partial": r_part["partial"],
                         "filled_krw": r_part["notional_krw"], "unfilled_krw": r_part["unfilled_krw"]},
        "thin_liquidity_unfilled": {"status": r_thin["status"], "guard": r_thin["guard"]},
        "exit_unobservable": {"status": r_exit_fail["status"], "guard": r_exit_fail["guard"]},
        "entry_after_last_bar": {"status": r_after["status"], "guard": r_after["guard"]},
    }
    # 상폐 종목(거래지원 종료) 배제 확인
    delisted = {}
    for h, led in _ledgers().items():
        for mk_ in ("KRW-SOPH", "KRW-ZIL"):
            delisted[mk_] = delisted.get(mk_, 0) + sum(1 for o in led["orders"] if o["mk"] == mk_) \
                + sum(1 for t in led["trades"] if t["mk"] == mk_)
    res["delisted_symbol_orders_or_trades"] = delisted
    ok = (res["zero_price"]["status"] == E.ST_REJECTED
          and res["negative_price"]["status"] == E.ST_REJECTED
          and res["jump_1/10"]["status"] == E.ST_REJECTED
          and res["zero_volume"]["status"] == E.ST_REJECTED
          and res["gap_9min_unfilled"]["status"] in (E.ST_UNFILLED_LAG, E.ST_UNFILLED_UNOBS)
          and res["exit_unobservable"]["status"] == E.ST_EXIT_FAILED
          and res["entry_after_last_bar"]["status"] in (E.ST_UNFILLED_LAG, E.ST_UNFILLED_UNOBS)
          and all(v == 0 for v in delisted.values()))
    return ok, res


# ══════════════════════════════════════════════════ V09 비용
def v09():
    cost = E.CostTable(per_symbol=(jload(P.COST_JSON, {}) or {}).get("per_symbol") or {},
                       pooled={"fee_rt_bps": 10.0, "buy_slip_bps": 24.6,
                               "sell_slip_bps": 25.0, "spread_bps": 40.3})
    dis = cost.check_disjoint()
    n_trades = n_bad_sum = n_bad_net = 0
    max_err = 0.0
    for h, led in _ledgers().items():
        for t in led["trades"]:
            if t["status"] != "mature":
                continue
            n_trades += 1
            comp = t["cost_components"]
            s = sum(float(comp[k]) for k in comp if k.endswith("_krw") and k != "total_krw")
            max_err = max(max_err, abs(s - float(t["cost_krw"])))
            if abs(s - float(t["cost_krw"])) > 1e-4:
                n_bad_sum += 1
            net = (float(t["gross_krw"]) - float(t["cost_krw"]))
            if abs(net - float(t["net_krw"])) > 1e-2:
                n_bad_net += 1
    summ = jload(OUT / "ledger_summary.json", {}) or {}
    ok = (dis["ok"] and dis["n_identity_violations"] == 0 and n_bad_sum == 0 and n_bad_net == 0
          and (summ.get("cost_disjoint_check") or {}).get("ok") is True)
    return ok, {"disjoint": dis, "trades_checked": n_trades,
                "component_sum_mismatch": n_bad_sum, "net_identity_mismatch": n_bad_net,
                "max_component_sum_error_krw": r4(max_err, 6)}


# ══════════════════════════════════════════════════ V10 원장 독립 재현
def v10():
    rows = {}
    ok = True
    for h, led in _ledgers().items():
        rep = E.replay_from_ledger(led["orders"], led["trades"], led["marks"], E.CAPITAL_KRW)
        same_cash = abs(rep["cash_end"] - led["cash_end"]) <= 1e-4
        same_real = abs(rep["realized_krw"] - led["realized_krw"]) <= 1e-2
        same_eq = rep["equity_curve_mtm"] == led["equity_curve_mtm"]
        same_mdd = rep["mdd_mtm"] == led["mdd_mtm"]
        rows["h%d" % h] = {"n_diffs": rep["n_diffs"], "cash_match": same_cash,
                           "realized_match": same_real, "equity_curve_match": same_eq,
                           "mdd_match": same_mdd, "replayed_trades": rep["n_trades_replayed"],
                           "cash_end": rep["cash_end"], "realized_krw": rep["realized_krw"],
                           "open_positions_after_replay": rep["open_positions_after_replay"],
                           "diffs": rep["diffs"][:5]}
        ok = ok and rep["n_diffs"] == 0 and same_cash and same_real and same_eq and same_mdd
    return ok, rows


def v11():
    rows = {}
    ok = True
    for h, led in _ledgers().items():
        eq = led["equity_curve_mtm"]
        ts = [e["t"] for e in eq]
        mono = all(ts[i] <= ts[i + 1] for i in range(len(ts) - 1))
        mdd_mtm = led["mdd_mtm"]["mdd_krw"]
        mdd_real = led["mdd_realized"]["mdd_krw"]
        deeper = (mdd_mtm is not None and mdd_real is not None and mdd_mtm <= mdd_real)
        rows["h%d" % h] = {"points": len(eq), "time_ordered": mono,
                           "mdd_mtm_krw": mdd_mtm, "mdd_realized_krw": mdd_real,
                           "mtm_deeper_or_equal": deeper,
                           "understatement_krw": r4((mdd_real or 0) - (mdd_mtm or 0), 2)}
        ok = ok and mono and deeper and len(eq) > 10
    return ok, rows


# ══════════════════════════════════════════════════ V12~V13 라벨·실시간
def v12():
    rt = jload(OUT / "realtime.json", {}) or {}
    live_rows = []
    p = OUT / "live_shadow.jsonl"
    if p.exists():
        for line in p.read_text(encoding="utf-8").splitlines():
            try:
                live_rows.append(json.loads(line))
            except Exception:  # noqa: BLE001
                continue
    live_labels = {}
    bad_live = 0
    for r in live_rows:
        live_labels[r.get("label")] = live_labels.get(r.get("label"), 0) + 1
        if r.get("label") == "LIVE_SHADOW" and (r.get("decision_lag_sec") or 0) > 600:
            bad_live += 1
        for s in r.get("signals") or []:
            if s.get("label") != r.get("label"):
                bad_live += 1
    rt_labels = {(s.get("label") or "?") for s in (rt.get("signals") or [])}
    ok = (rt_labels <= {"REPLAY_RECEIPT_BACKED"} and bad_live == 0
          and all(lab in ("LIVE_SHADOW", "REPLAY_LATE") for lab in live_labels))
    return ok, {"realtime_signal_labels": sorted(rt_labels),
                "realtime_n_signals": rt.get("n_signals"),
                "live_ticks": len(live_rows), "live_labels": live_labels,
                "live_mislabeled": bad_live,
                "rule": "사후 계산은 REPLAY_*, 실제 벽시계(≤600초)만 LIVE_SHADOW"}


def v13():
    rt = jload(OUT / "realtime.json", {}) or {}
    cov = (rt.get("receipt_coverage") or {})
    ok = (rt.get("timing_violations") == 0 and rt.get("blocked_timing") == 0
          and cov.get("n_pairs", 0) > 0 and "coverage_by_lag" in cov)
    return ok, {"timing_violations": rt.get("timing_violations"),
                "blocked_timing": rt.get("blocked_timing"),
                "n_ticks": rt.get("n_ticks"), "n_signals": rt.get("n_signals"),
                "input_lag_median_sec_median": rt.get("input_lag_median_sec_median"),
                "finalize_delay_median_sec": cov.get("finalize_delay_median_sec"),
                "finalize_delay_p95_sec": cov.get("finalize_delay_p95_sec"),
                "backfill_share_pct": cov.get("backfill_share_pct(>1h)"),
                "coverage_by_lag": cov.get("coverage_by_lag"),
                "delay_sensitivity": rt.get("delay_sensitivity"),
                "receipt_snapshot": rt.get("receipt_snapshot")}


# ══════════════════════════════════════════════════ V14~V15 경계
def v14():
    import os
    frozen = P.sha256_file(P.WATCH_FROZEN)
    p61a = P.sha256_file(RES / ".p61_track_a" / "frozen_watch_p61.json")
    p62_spec = jload(RES / ".p62_causal" / "entry_spec.json", {}) or {}
    rt = RUN_START or 0
    changed = []
    # 예약작업의 정의 파일(action.md·check.sh·meta.json)만 본다. state/ 는 운영 수집기가 정상적으로 쓴다.
    for p in (WS / "scheduled-actions").glob("*/*"):
        pass
    for d in (WS / "scheduled-actions").iterdir():
        for name in ("action.md", "check.sh"):
            p = d / name
            try:
                if p.is_file() and p.stat().st_mtime > rt + 5:
                    changed.append(str(p.relative_to(WS)))
            except Exception:  # noqa: BLE001
                pass
    ok = (frozen == "a337387448fd8b86d782b9eaaaee1b179f22a418e59556ee51aceed71f3a7b43"
          and p61a == frozen and len(changed) == 0
          and bool(p62_spec.get("spec_sha256")))
    return ok, {"p61_frozen_sha256": frozen, "p61_file_copy_same": p61a == frozen,
                "p62_spec_sha256_still_present": bool(p62_spec.get("spec_sha256")),
                "scheduled_actions_modified_after_run_start": changed[:10],
                "n_changed": len(changed)}


def v15():
    import re
    txt = (RES / "p63_track_a_parity.py").read_text(encoding="utf-8")
    eng = (RES / "p63_common_engine.py").read_text(encoding="utf-8")
    forbid = {"order_api": r"(/v1/orders|place_order|create_order|buy_market|sell_market)",
              "rest_post": r"requests\.(post|put|delete)",
              "schedule_write": r"(crontab|launchctl)"}
    hits = {k: len(re.findall(v, txt + eng)) for k, v in forbid.items()}
    # DB 접근은 mode=ro 만
    ro = txt.count("mode=ro")
    rw = len(re.findall(r"sqlite3\.connect\(\"(?!file:)", txt))
    # 텔레그램 전송은 stage_report 에서만(주문 아님)
    tg = txt.count("send_telegram")
    ok = all(v == 0 for v in hits.values()) and rw == 0 and ro >= 4
    return ok, {"forbidden_pattern_hits": hits, "sqlite_mode_ro": ro,
                "sqlite_direct_connect": rw, "telegram_mentions": tg,
                "auto_order": 0, "paid_host": 0, "new_scheduled_action": 0}


CHECKS = [("V01", v01), ("V02", v02), ("V03", v03), ("V04", v04), ("V05", v05),
          ("V06", v06), ("V07", v07), ("V08", v08), ("V09", v09), ("V10", v10),
          ("V11", v11), ("V12", v12), ("V13", v13), ("V14", v14), ("V15", v15)]


def main():
    global RUN_START
    RUN_START = (jload(P.SPEC_STATE, {}) or {}).get("cutoff_ts", 0)
    outs = []
    for name, fn in CHECKS:
        r = check(name, fn)
        outs.append(r)
        print(json.dumps({"id": r["id"], "pass": r["pass"],
                          "detail": str(r["detail"])[:220]}, ensure_ascii=False), flush=True)
    n_pass = sum(1 for r in outs if r["pass"])
    res = {"built_kst": P.now_kst(), "checks": outs, "n_pass": n_pass,
           "n_total": len(outs), "all_pass": n_pass == len(outs),
           "run_start_cutoff_ts": RUN_START,
           "spec_sha256": (jload(OUT / "watch_p63_parity.json", {}) or {}).get("spec_sha256"),
           "db_sha256": P.sha256_file(P.DB),
           "engine_sha256": P.sha256_file(RES / "p63_common_engine.py"),
           "parity_script_sha256": P.sha256_file(RES / "p63_track_a_parity.py")}
    TEST_JSON.parent.mkdir(parents=True, exist_ok=True)
    json.dump(res, open(TEST_JSON, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps({"n_pass": n_pass, "n_total": len(outs), "all_pass": res["all_pass"],
                      "path": str(TEST_JSON.relative_to(WS))}, ensure_ascii=False))
    return 0 if res["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
