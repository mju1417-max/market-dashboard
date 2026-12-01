#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p64_track_a_engine_audit.py — 제64차 트랙A 감사·재산출 드라이버.

GPT 「제64차 핵심 연구 지시」(`#12468`) 트랙 A: P0-1 · P0-2 · P0-3 · P0-4 (+ 제출결과 1·2·3·8).

단계
  prep    : 데이터·신호집합·비용표 로드(읽기 전용), 63차 원장 재현 확인
  p01     : 시간순 정합 — 63차 결함 실측(판단시각 현금 vs 인과적 현금, 스?롯 선점, 청산대금 조기계상)
            · 64차 엔진 시간순 감사(현금사건·상태전이 위반 0) · 체결 프록시/추가슬리피지 비교
  p02     : 청산 실패 포지션 보존 — 미해결 포지션·평가가치·위험 시나리오, 자본 대조표,
            63차 vs 64차 집행 거래집합·자본손익 차이
  p03     : 데이터 수신 지연·가용률 감사 — `_receipt_stats` 교정(미래 봉 배제) + 단조성 검증,
            원장 6시각 키 vs non-null 값 구분, 수신확정 제약 재산출, LIVE_SHADOW 표본 경고
  p04     : 비용·버전 일치 — 트랙B 이중계상 제거·재산출, 트랙A 동일 기본비용+스트레스,
            WATCH_P61_FROZEN vs WATCH_P63_PARITY 동일기간·동일비용 독립 재평가(예측력·보정)
  report  : `research/reports/gpt_64th_track_a_20261122.md` · 요약 JSON · 감사 패키지 zip

경계: 이 파일은 운영 DB 를 mode=ro 로만 읽고, 신규 산출은 `research/.p64_track_a/` ·
`research/reports/gpt_64th_track_a_20261122.md` · `research/evaluation_summaries/
gpt_64th_track_a_20261122.json` 에만 쓴다. REST 0 · 자동주문 0 · 신규 예약 0 · 원시데이터 삭제 0.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import time
import zipfile
from pathlib import Path

import numpy as np

import p63_common_engine as E63
import p63_track_a_parity as P63
import p64_common_engine as P64

KST = P63.KST
WS = P63.WS
RES = P63.RES
OUT = RES / ".p64_track_a"
OUT.mkdir(parents=True, exist_ok=True)
REPORT = RES / "reports" / "gpt_64th_track_a_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_64th_track_a_20261122.json"
HORIZONS = (15, 30, 60, 120)
P62 = RES / ".p62_causal"
POOLED = {"fee_rt_bps": E63.FEE_RT_BPS, "buy_slip_bps": 24.6, "sell_slip_bps": 25.0,
          "spread_bps": 40.3}


# ══════════════════════════════════════════════════ 유틸
def r4(x, d=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:  # noqa: BLE001
        return x
    if not math.isfinite(v):
        return None
    return round(v, d)


def jsave(p: Path, obj) -> None:
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1, default=_json_default)
    tmp.replace(p)


def jload(p: Path, default=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def _json_default(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return float(o)
    if isinstance(o, (np.ndarray,)):
        return o.tolist()
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, set):
        return sorted(o)
    return str(o)


def sha256_file(p) -> str | None:
    try:
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for b in iter(lambda: f.read(1 << 20), b""):
                h.update(b)
        return h.hexdigest()
    except Exception:  # noqa: BLE001
        return None


def now_kst() -> str:
    from datetime import datetime
    return datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def kst(ts) -> str | None:
    return P63.kst_str(ts) if ts is not None else None


def cost_table() -> E63.CostTable:
    per = (jload(P63.COST_JSON, {}) or {}).get("per_symbol") or {}
    return E63.CostTable(per_symbol=per, pooled=POOLED)


# ══════════════════════════════════════════════════ prep
def load_ctx(with_receipts: bool = False) -> dict:
    st = jload(P63.SPEC_STATE, {}) or {}
    cutoff = int(st.get("cutoff_ts") or P63.db_cutoff())
    bars, binfo = P63.load_bars(cutoff)
    B = P63.load_B(P63.OUT / "batch_cache.npz")
    model = P63.load_model()
    est = P63.ts_of(P63.EVAL_START_KST)
    cands, sigs = P63.batch_signals(B, est, cutoff)
    sm = P63.series_map(bars)
    ctx = {"cutoff": cutoff, "bars": bars, "binfo": binfo, "B": B, "model": model,
           "est": est, "cands": cands, "sigs": sigs, "sm": sm, "cost": cost_table(),
           "n_signals": len(sigs), "n_cands": len(cands)}
    if with_receipts:
        rc = P63.load_receipts()
        ctx["receipts"] = rc
        ctx["sm_receipt"] = P63.series_map(bars, rc)
    return ctx


def stage_prep(ctx: dict | None = None) -> dict:
    t0 = time.monotonic()
    ctx = ctx or load_ctx(with_receipts=True)
    # 63차 원장 재현성(같은 신호·같은 비용·같은 엔진) 확인
    led63 = E63.run_portfolio(ctx["sm"], ctx["sigs"], ctx["cost"],
                             E63.SimConfig(hold_min=60), ctx["est"], ctx["cutoff"])
    ref = jload(P63.OUT / "ledger_h60.json", {}) or {}
    out = {"built_kst": now_kst(), "cutoff_kst": kst(ctx["cutoff"]),
           "eval_start_kst": P63.EVAL_START_KST,
           "n_markets": len(ctx["bars"]), "n_ticks": int(len(ctx["B"]["ticks"])),
           "n_candidates": ctx["n_cands"], "n_signals": ctx["n_signals"],
           "reproduction_of_p63_h60": {
               "n_orders": led63["n_orders"], "n_filled": led63["n_filled"],
               "cash_end": led63["cash_end"], "realized_krw": led63["realized_krw"],
               "ref_n_orders": (len(ref.get("orders") or []) if ref else None),
               "ref_cash_end": ref.get("cash_end"),
               "ref_realized_krw": ref.get("realized_krw"),
               "exact_match": bool(ref and len(ref.get("orders") or []) == led63["n_orders"]
                                   and abs(float(ref["cash_end"]) - led63["cash_end"]) < 1e-4
                                   and abs(float(ref["realized_krw"]) - led63["realized_krw"]) < 1e-3)},
           "db_sha256": ctx["binfo"].get("db_sha256"),
           "cost_table_sha256": sha256_file(P63.COST_JSON),
           "elapsed_sec": r4(time.monotonic() - t0, 1)}
    jsave(OUT / "prep.json", out)
    return out


# ══════════════════════════════════════════════════ P0-1
def _p63_cash_divergence(led: dict, capital: float = E63.CAPITAL_KRW) -> dict:
    """63차 원장의 판단시각 현금 vs **인과적 현금**(그 시각까지 실제 체결된 것만)."""
    buys = []
    for o in led["orders"]:
        if o["status"] in (E63.ST_FILLED, E63.ST_PARTIAL):
            sc = E63.side_cost_krw(float(o["filled_krw"]), o["cost_row"], "buy")
            buys.append({"oid": o["order_id"], "t_decide": int(o["decision_at"]),
                         "t_fill": int(o["fill_at"]),
                         "amt": float(o["filled_krw"]) + sc["total_krw"]})
    sells = []
    for tr in led["trades"]:
        if tr["status"] == "mature":
            sc = E63.side_cost_krw(float(tr["exit_px"]) * float(tr["qty"]), tr["cost_row"], "sell")
            sells.append({"oid": tr["order_id"],
                          "t_target": int(tr["exit_at"]) - int(tr.get("exit_lag_sec") or 0),
                          "t_fill": int(tr["exit_at"]),
                          "amt": float(tr["exit_px"]) * float(tr["qty"]) - sc["total_krw"]})
    rows = []
    for o in led["orders"]:
        t = int(o["decision_at"])
        cash_p63 = capital - sum(b["amt"] for b in buys if b["oid"] != o["order_id"]
                                 and b["t_decide"] < t) \
            + sum(s["amt"] for s in sells if s["t_target"] <= t)
        cash_causal = capital - sum(b["amt"] for b in buys if b["t_fill"] <= t) \
            + sum(s["amt"] for s in sells if s["t_fill"] <= t)
        rows.append({"order_id": o["order_id"], "mk": o["mk"], "t": t,
                     "t_kst": kst(t), "cash_p63": r4(cash_p63, 2),
                     "cash_causal": r4(cash_causal, 2), "diff": r4(cash_p63 - cash_causal, 2)})
    diffs = [r for r in rows if abs(r["diff"] or 0) > 0.01]
    neg = sum(1 for r in diffs if r["diff"] < 0)
    # 체결 지연이 1분을 넘는 주문에서 그 창 안에 다른 판단이 있었는가
    late = [b for b in buys if b["t_fill"] - b["t_decide"] > 60]
    late_overlap = []
    for b in late:
        inside = [o for o in led["orders"]
                  if b["t_decide"] < int(o["decision_at"]) <= b["t_fill"]]
        if inside:
            late_overlap.append({"order_id": b["oid"], "lag_sec": b["t_fill"] - b["t_decide"],
                                 "n_decisions_inside": len(inside)})
    # 청산대금이 실제 체결 전에 현금으로 들어온 창(window) 안의 다른 판단
    early_sells = [s for s in sells if s["t_fill"] > s["t_target"]]
    overlap = []
    for s in early_sells:
        inside = [o for o in led["orders"]
                  if s["t_target"] <= int(o["decision_at"]) < s["t_fill"]]
        if inside:
            overlap.append({"order_id": s["oid"], "target_kst": kst(s["t_target"]),
                            "fill_kst": kst(s["t_fill"]), "n_decisions_inside": len(inside),
                            "decisions": [i["order_id"] for i in inside]})
    # 슬롯 선점: 차단된 신호 시점에 아직 체결되지 않은 포지션이 슬롯을 차지했는가
    fills = [o for o in led["orders"] if o["status"] in (E63.ST_FILLED, E63.ST_PARTIAL)]
    slot_pre = []
    for b in led["blocked"]:
        t = int(b["decision_at"])
        n_filled_by_t = sum(1 for o in fills if int(o["fill_at"]) <= t)
        n_pos_p63 = int(b.get("n_open") or 0)
        if b["reason"] == "slot_full" and n_filled_by_t < n_pos_p63:
            slot_pre.append({"signal_id": b["signal_id"], "mk": b["mk"], "t_kst": kst(t),
                             "n_open_p63": n_pos_p63, "n_filled_by_t": n_filled_by_t,
                             "n_unfilled_blocking": n_pos_p63 - n_filled_by_t})
    # 체결 전 현금 인출(모든 체결주문)
    pre = [b for b in buys if b["t_fill"] > b["t_decide"]]
    return {"n_buy_fills": len(buys), "n_buy_cash_before_fill": len(pre),
            "buy_cash_pre_fill_examples": [{"order_id": b["oid"],
                                            "decision_kst": kst(b["t_decide"]),
                                            "fill_kst": kst(b["t_fill"]),
                                            "sec_before_fill": b["t_fill"] - b["t_decide"]}
                                           for b in pre[:8]],
            "n_decisions_with_cash_divergence": len(diffs),
            "n_divergence_negative(p63잔액과소)": neg,
            "max_abs_cash_divergence_krw": r4(max([abs(r["diff"]) for r in diffs], default=0.0), 2),
            "cash_divergence_examples": diffs[:8],
            "n_fills_lag_gt_60s": len(late),
            "n_late_fill_windows_with_other_decision": len(late_overlap),
            "late_fill_overlap": late_overlap[:8],
            "n_early_sell_credit": len(early_sells),
            "early_sell_overlap": overlap[:8],
            "n_slot_preempted_blocks": len(slot_pre), "slot_preempted_examples": slot_pre[:8],
            "note": "63차는 판단시각에 체결 결과를 반영해 현금을 먼저 빼고, 청산예정시각에 매도대금을 "
                    "먼저 넣었다. 위 수치는 그 차이를 원장에서 직접 센 것이다."}


def _synthetic_time_order_trial() -> dict:
    """결정적 단위시험 2건.

    T1 (체결 지연): 주문 직후 2분 봉이 **없는** 종목은 3분째 봉에서 체결된다.
       63차는 판단시각에 이미 현금을 빼고 포지션을 만들지만, 64차는 ORDER_PENDING 으로
       기다렸다가 체결시각에만 현금을 뺀다.
    T2 (조기 매도대금): 청산 예정봉이 2분 비어 있는 포지션의 매도대금이
       63차는 예정시각에, 64차는 실제 체결시각에 들어온다. 그 사이에 온 신호가
       63차에서는 **아직 받지 않은 돈**으로 주문되고, 64차에서는 차단된다.
    """
    cost = E63.CostTable(per_symbol={}, pooled=POOLED)
    # ── T1: 결측 2분 → 3분째 체결
    t0 = 1795000000 - (1795000000 % 60)
    n = 80
    keep = [i for i in range(n) if i not in (13, 14)]
    t = np.arange(n) * 60 + t0
    c = np.full(n, 100.0) + np.arange(n) * 0.01
    v = np.full(n, 1e9)
    sA = E63.Series("KRW-A", t[keep], c[keep], c[keep] * 1.001, c[keep] * 0.999, c[keep], v[keep])
    sB = E63.Series("KRW-B", t, c, c * 1.001, c * 0.999, c, v)
    est = t0 + 60
    dec = t0 + 12 * 60
    sigs1 = [{"signal_id": "A@%d" % dec, "mk": "KRW-A", "cand_t": dec - 60, "p": 0.9,
              "decision_at": dec},
             {"signal_id": "B@%d" % dec, "mk": "KRW-B", "cand_t": dec - 60, "p": 0.8,
              "decision_at": dec}]
    sm1 = {"KRW-A": sA, "KRW-B": sB}
    led63 = E63.run_portfolio(sm1, sigs1, cost, E63.SimConfig(hold_min=15), est, t0 + n * 60)
    led64 = P64.run_portfolio(sm1, sigs1, cost, P64.SimConfig(hold_min=15), est, t0 + n * 60)
    a63 = next(o for o in led63["orders"] if o["mk"] == "KRW-A")
    a64 = next(o for o in led64["orders"] if o["mk"] == "KRW-A")
    # 63차 원장을 시간순 감사에 넣기(가상 사건시각 = 판단시각/청산예정시각)
    pseudo = {"orders": led63["orders"], "trades": led63["trades"], "marks": led63["marks"],
              "events": [], "cash_events": []}
    for o in led63["orders"]:
        if o["status"] in (E63.ST_FILLED, E63.ST_PARTIAL):
            pseudo["cash_events"].append({"t": int(o["decision_at"]), "kind": "buy_principal",
                                          "order_id": o["order_id"], "amount_krw": 0.0})
    for tr in led63["trades"]:
        if tr["status"] == "mature":
            pseudo["cash_events"].append({"t": int(tr["exit_at"]) - int(tr.get("exit_lag_sec") or 0),
                                          "kind": "sell_proceeds", "order_id": tr["order_id"],
                                          "amount_krw": 0.0})
    aud63 = P64.audit_ledger_causality(pseudo)
    aud64 = P64.audit_ledger_causality(led64)

    # ── T2: 청산 예정봉 결측 → 조기 매도대금으로 주문
    t2 = np.arange(60) * 60 + t0
    c2 = np.full(60, 100.0)
    v2 = np.full(60, 1e9)
    keepP = [i for i in range(60) if i not in (18, 19)]          # 청산 예정(18분) 봉 2개 결측
    sP = E63.Series("KRW-P", t2[keepP], c2[keepP], c2[keepP] * 1.001, c2[keepP] * 0.999,
                    c2[keepP], v2[keepP])
    sQ = E63.Series("KRW-Q", t2, c2, c2 * 1.001, c2 * 0.999, c2, v2)
    sm2 = {"KRW-P": sP, "KRW-Q": sQ}
    sigs2 = [{"signal_id": "P@%d" % (t0 + 2 * 60), "mk": "KRW-P", "cand_t": t0 + 60, "p": 0.9,
              "decision_at": t0 + 2 * 60},
             {"signal_id": "Q@%d" % (t0 + 19 * 60), "mk": "KRW-Q", "cand_t": t0 + 18 * 60,
              "p": 0.7, "decision_at": t0 + 19 * 60}]
    cfg = dict(capital_krw=1_500_000.0, slot_krw=1_000_000.0, max_slots=3, daily_cap=15,
               hold_min=15)
    l63b = E63.run_portfolio(sm2, sigs2, cost, E63.SimConfig(**cfg), t0, t0 + 60 * 60)
    l64b = P64.run_portfolio(sm2, sigs2, cost, P64.SimConfig(**cfg), t0, t0 + 60 * 60)

    def cash_at(led, ts, cls, exclude_oid=None):
        if cls == "p63":
            out = cfg["capital_krw"]
            for o in led["orders"]:
                if o["order_id"] == exclude_oid:
                    continue
                if o["status"] in (E63.ST_FILLED, E63.ST_PARTIAL) and int(o["decision_at"]) <= ts:
                    sc = E63.side_cost_krw(float(o["filled_krw"]), o["cost_row"], "buy")
                    out -= float(o["filled_krw"]) + sc["total_krw"]
            for tr in led["trades"]:
                if tr["status"] == "mature" and (int(tr["exit_at"])
                                                 - int(tr.get("exit_lag_sec") or 0)) <= ts:
                    sc = E63.side_cost_krw(float(tr["exit_px"]) * float(tr["qty"]), tr["cost_row"],
                                           "sell")
                    out += float(tr["exit_px"]) * float(tr["qty"]) - sc["total_krw"]
            return round(out, 2)
        for ce in reversed(led["cash_events"]):
            if ce["t"] <= ts and ce["order_id"] != exclude_oid:
                return ce["cash_after_krw"]
        return cfg["capital_krw"]

    tq = t0 + 19 * 60
    out = {"T1_delayed_fill": {
        "rule": "KRW-A: 13·14분 봉 결측 → 판단(t+12) 후 3분째 봉(t+15)에서 체결 · KRW-B 정상",
        "p63": {"fill_kst": kst(a63["fill_at"]), "fill_px": a63["fill_px"],
                "decision_kst": kst(a63["decision_at"]),
                "cash_deducted_at": kst(a63["decision_at"]),
                "sec_decision_to_fill": int(a63["fill_at"]) - int(a63["decision_at"]),
                "states": None},
        "v64": {"fill_kst": kst(a64["fill_at"]), "fill_px": a64["fill_px"],
                "decision_kst": kst(a64["decision_at"]),
                "cash_deducted_at": kst(a64["fill_at"]),
                "sec_decision_to_fill": int(a64["fill_at"]) - int(a64["decision_at"]),
                "states": [h["state"] for h in a64["state_history"]],
                "timeline": a64["state_history"]},
        "audit_p63_pseudo_ledger": {"n_cash_time_violations": aud63["n_cash_time_violations"],
                                    "ok": aud63["ok"]},
        "audit_v64_ledger": {"n_cash_time_violations": aud64["n_cash_time_violations"],
                             "ok": aud64["ok"]}},
        "T2_early_sell_proceeds": {
            "rule": "KRW-P: 15분 보유, 청산예정 18분 봉 결측 → 실제 청산 20분 · KRW-Q 신호는 19분"
                    " · 자본 150만원(포지션 1개면 현금 약 50만원)",
            "p63": {"n_orders": l63b["n_orders"],
                    "orders": [{"order_id": o["order_id"], "mk": o["mk"],
                                "decision_kst": kst(o["decision_at"]), "status": o["status"],
                                "fill_kst": kst(o["fill_at"])} for o in l63b["orders"]],
                    "blocked": [b["reason"] + ":" + b["mk"] for b in l63b["blocked"]],
                    "cash_at_Q_decision": cash_at(l63b, tq, "p63", exclude_oid="O0002"),
                    "realized_krw": r4(l63b["realized_krw"], 2),
                    "equity_end": r4(l63b["equity_end_krw"], 2)},
            "v64": {"n_orders": l64b["n_orders"],
                    "orders": [{"order_id": o["order_id"], "mk": o["mk"],
                                "decision_kst": kst(o["decision_at"]), "status": o["status"],
                                "fill_kst": kst(o["fill_at"]),
                                "states": [h["state"] for h in o["state_history"]]}
                               for o in l64b["orders"]],
                    "blocked": [b["reason"] + ":" + b["mk"] for b in l64b["blocked"]],
                    "cash_at_Q_decision": cash_at(l64b, tq, "p64", exclude_oid=None),
                    "realized_krw": r4(l64b["realized_krw"], 2),
                    "equity_end": r4(l64b["equity_end_krw"], 2)},
            "verdict": "63차는 아직 체결되지 않은 청산의 매도대금으로 주문한다(처분 불가 현금). "
                       "64차는 매도 체결시각 전에는 그 돈을 쓰지 못한다."}}
    return out


def stage_p01(ctx: dict) -> dict:
    t0 = time.monotonic()
    out = {"built_kst": now_kst(), "window": [kst(ctx["est"]), kst(ctx["cutoff"])],
           "by_horizon": {}}
    for h in HORIZONS:
        led63 = E63.run_portfolio(ctx["sm"], ctx["sigs"], ctx["cost"],
                                 E63.SimConfig(hold_min=h), ctx["est"], ctx["cutoff"])
        div = _p63_cash_divergence(led63)
        v64 = P64.run_portfolio(ctx["sm"], ctx["sigs"], ctx["cost"],
                                P64.SimConfig(hold_min=h), ctx["est"], ctx["cutoff"])
        aud64 = P64.audit_ledger_causality(v64)
        rep64 = P64.replay_from_ledger(v64)
        m63 = E63.metrics(led63)
        m64 = P64.metrics(v64)
        out["by_horizon"]["h%d" % h] = {
            "p63": {"n_orders": led63["n_orders"], "n_filled": led63["n_filled"],
                    "n_blocked": led63["n_blocked"], "cash_end": led63["cash_end"],
                    "equity_end": led63["equity_end_krw"], "realized": led63["realized_krw"],
                    "per_trade": m63["per_trade"], "portfolio": m63["portfolio"],
                    "time_order_defects": div},
            "v64": {"n_orders": v64["n_orders"], "n_filled": v64["n_filled"],
                    "n_blocked": v64["n_blocked"], "cash_end": v64["cash_end"],
                    "open_value_end": v64["open_value_end_krw"],
                    "equity_end": v64["equity_end_krw"], "realized": v64["realized_krw"],
                    "n_exit_late": v64["n_exit_late"], "n_unresolved": v64["n_unresolved"],
                    "per_trade": m64["per_trade"], "portfolio": m64["portfolio"],
                    "ledger_causality": {k: aud64[k] for k in
                                         ("n_cash_events", "n_cash_time_violations",
                                          "n_state_order_violations",
                                          "n_fill_event_time_mismatch",
                                          "event_seq_monotone", "time_monotone", "ok")},
                    "replay": {"matches_engine": rep64["matches_engine"],
                               "n_diffs": rep64["n_diffs"]},
                    "blocked_reasons": m64["blocked_reasons"]},
        }
        jsave(OUT / ("ledger_v64_h%d.json" % h), {
            "config": v64["config"], "orders": v64["orders"], "trades": v64["trades"],
            "blocked": v64["blocked"], "marks": v64["marks"],
            "cash_events": v64["cash_events"], "events": v64["events"][:20000],
            "unresolved": v64["unresolved"], "cash_end": v64["cash_end"],
            "open_value_end_krw": v64["open_value_end_krw"],
            "equity_end_krw": v64["equity_end_krw"], "realized_krw": v64["realized_krw"],
            "equity_curve_mtm": v64["equity_curve_mtm"],
            "equity_curve_realized": v64["equity_curve_realized"],
            "mdd_mtm": v64["mdd_mtm"], "mdd_realized": v64["mdd_realized"]})
    # 체결 프록시 · 추가 슬리피지 비교(모든 지평)
    prox = {}
    for h in HORIZONS:
        row = {}
        base = None
        for name, cfg in (
                ("BAR_CLOSE(64기본)", P64.SimConfig(hold_min=h)),
                ("BAR_CLOSE+10bp", P64.SimConfig(hold_min=h, extra_slip_bps=10)),
                ("BAR_OPEN(실행가능)+0bp", P64.SimConfig(hold_min=h, fill_proxy=P64.PROXY_NEXT_OPEN)),
                ("BAR_OPEN+10bp", P64.SimConfig(hold_min=h, fill_proxy=P64.PROXY_NEXT_OPEN,
                                                extra_slip_bps=10)),
                ("BAR_OPEN+20bp", P64.SimConfig(hold_min=h, fill_proxy=P64.PROXY_NEXT_OPEN,
                                                extra_slip_bps=20)),
                ("BAR_OPEN+50bp", P64.SimConfig(hold_min=h, fill_proxy=P64.PROXY_NEXT_OPEN,
                                                extra_slip_bps=50)),
                ("HIGH/LOW(최악)+10bp", P64.SimConfig(hold_min=h, fill_proxy=P64.PROXY_TOUCH_WORST,
                                                      extra_slip_bps=10))):
            led = P64.run_portfolio(ctx["sm"], ctx["sigs"], ctx["cost"], cfg, ctx["est"],
                                    ctx["cutoff"])
            m = P64.metrics(led)
            row[name] = {"n_filled": led["n_filled"], "n_orders": led["n_orders"],
                         "per_trade_net_pct": m["per_trade"].get("net_pct_mean"),
                         "per_trade_ci95": m["per_trade"].get("net_pct_ci95"),
                         "capital_ret_pct": m["portfolio"]["ret_pct"],
                         "mdd_mtm_pct": m["portfolio"]["mdd_mtm"]["mdd_pct"],
                         "realized_krw": led["realized_krw"],
                         "executable_price": P64.proxy_desc(cfg.fill_proxy)["executable"]}
            if base is None:
                base = row[name]["per_trade_net_pct"]
        for name in row:
            row[name]["delta_vs_bar_close_pct"] = (
                r4((row[name]["per_trade_net_pct"] or 0) - (base or 0), 4)
                if row[name]["per_trade_net_pct"] is not None else None)
        prox["h%d" % h] = row
    out["fill_proxy_compare"] = prox
    out["proxy_definitions"] = {k: P64.proxy_desc(k) for k in
                                (P64.PROXY_NEXT_CLOSE, P64.PROXY_NEXT_OPEN, P64.PROXY_TOUCH_WORST)}
    out["synthetic_time_order_trial"] = _synthetic_time_order_trial()
    jsave(OUT / "p01_time_order.json", out)
    out["elapsed_sec"] = r4(time.monotonic() - t0, 1)
    return out


# ══════════════════════════════════════════════════ P0-2
def _trade_set_diff(led63: dict, led64: dict) -> dict:
    k63 = {(t["mk"], int(t["entry_at"])): t for t in led63["trades"]
           if t["status"] == "mature"}
    k64 = {(t["mk"], int(t["entry_at"])): t for t in led64["trades"]
           if t["status"] in (P64.ST_EXIT_FILLED, P64.ST_EXIT_FILLED_LATE)}
    both = set(k63) & set(k64)
    only63 = set(k63) - set(k64)
    only64 = set(k64) - set(k63)
    dnet = sum(float(k64[k]["net_krw"]) for k in both) - sum(float(k63[k]["net_krw"]) for k in both)
    return {"n_trades_p63": len(k63), "n_trades_v64": len(k64), "n_matched": len(both),
            "n_only_p63": len(only63), "n_only_v64": len(only64),
            "only_p63": [{"mk": m, "entry_kst": kst(t), "net_krw": r4(k63[(m, t)]["net_krw"], 2)}
                         for (m, t) in sorted(only63, key=lambda x: x[1])],
            "only_v64": [{"mk": m, "entry_kst": kst(t), "net_krw": r4(k64[(m, t)]["net_krw"], 2),
                          "status": k64[(m, t)]["status"]}
                         for (m, t) in sorted(only64, key=lambda x: x[1])],
            "matched_net_krw_diff": r4(dnet, 2),
            "n_p63_trades_dropped_on_exit_failure": sum(1 for t in led63["trades"]
                                                        if t["status"] != "mature"),
            "n_v64_unresolved": sum(1 for t in led64["trades"]
                                    if t["status"] in (P64.ST_UNRESOLVED, P64.ST_OPEN_AT_END))}


def _risk_scenarios(unres: list, capital: float) -> list:
    rows = []
    for u in unres:
        cr = u.get("cost_row") or {}
        comp = cr.get("components") or {}
        spread_bps = float(comp.get("spread_bps") or POOLED["spread_bps"])
        qty = float(u.get("qty_remaining") or 0.0)
        px = u.get("mtm_px_at_end")
        entry = float(u.get("entry_krw") or 0.0)
        s0 = float(px) * qty if px is not None else None
        stress_px = float(px) * (1.0 - max(2.0 * spread_bps / 1e4, 0.02)) if px is not None else None
        s1 = stress_px * qty if stress_px is not None else None
        rows.append({"order_id": u["order_id"], "mk": u["mk"], "state": u["state"],
                     "qty": r4(qty, 8), "entry_px": u.get("entry_px"), "entry_krw": r4(entry, 2),
                     "mtm_px": px,
                     "S0_MTM_value_krw": r4(s0, 2),
                     "S0_unrealized_pct": r4(u.get("unrealized_pct"), 4),
                     "S1_illiquid_haircut_pct": r4(max(2.0 * spread_bps / 1e4, 0.02) * 100, 3),
                     "S1_value_krw": r4(s1, 2),
                     "S1_capital_impact_krw": r4((s1 - entry) if s1 is not None else -entry, 2),
                     "S2_write_down_zero_impact_krw": r4(-entry, 2),
                     "spread_bps_used": r4(spread_bps, 2),
                     "exit_target_kst": kst(u.get("exit_target_at")),
                     "exit_attempts": u.get("exit_attempts")})
    return rows


def stage_p02(ctx: dict) -> dict:
    t0 = time.monotonic()
    out = {"built_kst": now_kst(), "by_horizon": {}, "exit_modes": {}}
    for h in HORIZONS:
        led63 = E63.run_portfolio(ctx["sm"], ctx["sigs"], ctx["cost"],
                                 E63.SimConfig(hold_min=h), ctx["est"], ctx["cutoff"])
        led64 = P64.run_portfolio(ctx["sm"], ctx["sigs"], ctx["cost"],
                                  P64.SimConfig(hold_min=h), ctx["est"], ctx["cutoff"])
        led64r = P64.run_portfolio(ctx["sm"], ctx["sigs"], ctx["cost"],
                                   P64.SimConfig(hold_min=h, exit_mode="retry"),
                                   ctx["est"], ctx["cutoff"])
        m63 = E63.metrics(led63)
        m64 = P64.metrics(led64)
        cap63 = float(led63["equity_end_krw"]) - E63.CAPITAL_KRW
        cap64 = float(led64["equity_end_krw"]) - E63.CAPITAL_KRW
        gap63 = float(led63["realized_krw"]) - cap63
        out["by_horizon"]["h%d" % h] = {
            "p63_balance": {"capital_increase_krw": r4(cap63, 2),
                            "realized_krw": r4(led63["realized_krw"], 2),
                            "realized_minus_capital_increase_krw": r4(gap63, 2),
                            "dropped_positions": [{"order_id": t["order_id"], "mk": t["mk"],
                                                   "qty": r4(t["qty"], 8),
                                                   "entry_px": t["entry_px"],
                                                   "entry_notional_krw": r4(float(t["entry_px"]) * float(t["qty"]), 2),
                                                   "status": t["status"]}
                                                  for t in led63["trades"] if t["status"] != "mature"],
                            "equity_end": led63["equity_end_krw"],
                            "mdd_mtm_pct": led63["mdd_mtm"]["mdd_pct"],
                            "mdd_realized_pct": led63["mdd_realized"]["mdd_pct"]},
            "v64_balance": {"capital_increase_krw": r4(cap64, 2),
                            "realized_krw": r4(led64["realized_krw"], 2),
                            "unrealized_krw": m64["portfolio"]["unrealized_krw"],
                            "reconciliation_gap_krw": m64["portfolio"]["reconciliation_gap_krw"],
                            "cash_end": led64["cash_end"],
                            "open_value_end_krw": led64["open_value_end_krw"],
                            "equity_end": led64["equity_end_krw"],
                            "mdd_mtm_pct": led64["mdd_mtm"]["mdd_pct"],
                            "mdd_realized_pct": led64["mdd_realized"]["mdd_pct"],
                            "n_unresolved": led64["n_unresolved"],
                            "n_open_at_end": led64["n_open_at_end"],
                            "per_trade_net_pct": m64["per_trade"].get("net_pct_mean"),
                            "capital_ret_pct": m64["portfolio"]["ret_pct"]},
            "unresolved_positions": _risk_scenarios(led64["unresolved"], E63.CAPITAL_KRW),
            "retry_mode": {"n_exit_late": led64r["n_exit_late"],
                           "n_unresolved": led64r["n_unresolved"],
                           "realized_krw": led64r["realized_krw"],
                           "equity_end": led64r["equity_end_krw"],
                           "per_trade_net_pct": P64.metrics(led64r)["per_trade"].get("net_pct_mean"),
                           "late_exits": [{"mk": t["mk"], "order_id": t["order_id"],
                                           "exit_lag_sec": t["exit_lag_sec"],
                                           "net_pct": t["net_pct"]}
                                          for t in led64r["trades"]
                                          if t["status"] == P64.ST_EXIT_FILLED_LATE]},
            "trade_set_diff": _trade_set_diff(led63, led64),
            "delta_capital_increase_krw": r4(cap64 - cap63, 2),
            "delta_mdd_mtm_pct": r4((led64["mdd_mtm"]["mdd_pct"] or 0)
                                    - (led63["mdd_mtm"]["mdd_pct"] or 0), 4),
        }
    # KRW-NCT / O0051 케이스 스터디
    l63 = jload(P63.OUT / "ledger_h60.json", {}) or {}
    nct63 = [t for t in (l63.get("trades") or []) if t["mk"] == "KRW-NCT"
             and t["status"] != "mature"]
    l64 = jload(OUT / "ledger_v64_h60.json", {}) or {}
    nct64 = [u for u in (l64.get("unresolved") or []) if u["mk"] == "KRW-NCT"]
    nct_trades64 = [t for t in (l64.get("trades") or []) if t["mk"] == "KRW-NCT"]
    out["nct_case"] = {"p63": nct63, "v64_unresolved": nct64,
                       "v64_trades": [{"order_id": t["order_id"], "status": t["status"],
                                       "entry_at_kst": kst(t["entry_at"]),
                                       "exit_target_kst": kst(t.get("exit_target_at")),
                                       "mtm_value_krw": t.get("mtm_value_krw"),
                                       "unrealized_krw": t.get("unrealized_krw")}
                                      for t in nct_trades64],
                       "maturity_cross_check": "같은 주문이 120분 지평에서는 정상 청산됨"
                                               "(`maturity_audit.json` 63차 관측) — 60분 청산 실패가"
                                               " 포지션 소멸을 뜻하지 않는다"}
    jsave(OUT / "p02_exit_preserve.json", out)
    out["elapsed_sec"] = r4(time.monotonic() - t0, 1)
    return out


# ══════════════════════════════════════════════════ P0-3
LAGS = (60, 120, 180, 300, 600, 900)


def receipt_stats_p63_style(receipts: dict, ticks: list) -> dict:
    """63차 `_receipt_stats` 재현 — 수신시각 순으로 자른 뒤 **봉 발생시각 무제한** 최대값 사용."""
    mks = [mk for mk in receipts if receipts[mk]["t"].size]
    srt = {}
    for mk in mks:
        rc = receipts[mk]
        o = np.argsort(rc["r"], kind="mergesort")
        srt[mk] = (rc["r"][o], rc["t"][o])
    cov = {L: {"tick_bar_available": 0, "any_bar_available": 0} for L in LAGS}
    ages = {L: [] for L in LAGS}
    n_pair = 0
    for tick in ticks:
        for mk in mks:
            r_r, t_r = srt[mk]
            if t_r.size == 0 or t_r[0] > tick - 60:
                continue
            n_pair += 1
            for L in LAGS:
                k = int(np.searchsorted(r_r, tick + L, side="right")) - 1
                if k < 0:
                    continue
                avail = int(t_r[:k + 1].max())
                if avail <= tick - 60:
                    cov[L]["any_bar_available"] += 1
                    ages[L].append((tick - 60 - avail) / 60.0)
                    if avail == tick - 60:
                        cov[L]["tick_bar_available"] += 1
    out = {}
    for L in LAGS:
        out["lag_%ds" % L] = {
            "tick_bar_available_pct": r4(cov[L]["tick_bar_available"] / max(n_pair, 1) * 100, 2),
            "any_bar_available_pct": r4(cov[L]["any_bar_available"] / max(n_pair, 1) * 100, 2),
            "snapshot_age_min_median": r4(float(np.median(ages[L])), 1) if ages[L] else None}
    return {"n_pairs": n_pair, "coverage_by_lag": out}


def receipt_stats_fixed(receipts: dict, ticks: list) -> dict:
    """교정: 판단시각(tick-1분) **이후에 발생한 봉은 가용률 계산에서 제외**."""
    mks = [mk for mk in receipts if receipts[mk]["t"].size]
    srt = {}
    for mk in mks:
        rc = receipts[mk]
        o = np.argsort(rc["r"], kind="mergesort")
        srt[mk] = (rc["r"][o], rc["t"][o])
    cov = {L: {"tick_bar_available": 0, "any_bar_available": 0} for L in LAGS}
    ages = {L: [] for L in LAGS}
    n_pair = 0
    for tick in ticks:
        horizon = int(tick) - 60
        for mk in mks:
            r_r, t_r = srt[mk]
            if t_r.size == 0 or t_r[0] > horizon:
                continue
            n_pair += 1
            for L in LAGS:
                k = int(np.searchsorted(r_r, tick + L, side="right")) - 1
                if k < 0:
                    continue
                past = t_r[:k + 1]
                past = past[past <= horizon]        # ★ 미래 봉 배제
                if past.size == 0:
                    continue
                avail = int(past.max())
                cov[L]["any_bar_available"] += 1
                ages[L].append((horizon - avail) / 60.0)
                if avail == horizon:
                    cov[L]["tick_bar_available"] += 1
    out = {}
    for L in LAGS:
        out["lag_%ds" % L] = {
            "tick_bar_available_pct": r4(cov[L]["tick_bar_available"] / max(n_pair, 1) * 100, 2),
            "any_bar_available_pct": r4(cov[L]["any_bar_available"] / max(n_pair, 1) * 100, 2),
            "snapshot_age_min_median": r4(float(np.median(ages[L])), 1) if ages[L] else None,
            "snapshot_age_min_p90": r4(float(np.percentile(ages[L], 90)), 1) if ages[L] else None}
    a = [out["lag_%ds" % L]["any_bar_available_pct"] for L in LAGS]
    b = [out["lag_%ds" % L]["tick_bar_available_pct"] for L in LAGS]
    viol = sum(1 for i in range(len(LAGS) - 1) if a[i] > a[i + 1]) \
        + sum(1 for i in range(len(LAGS) - 1) if b[i] > b[i + 1])
    return {"n_pairs": n_pair, "coverage_by_lag": out,
            "monotone_any_bar": bool(all(a[i] <= a[i + 1] for i in range(len(LAGS) - 1))),
            "monotone_tick_bar": bool(all(b[i] <= b[i + 1] for i in range(len(LAGS) - 1))),
            "n_monotonicity_violations": int(viol)}


def ledger_key_audit(paths: list) -> dict:
    """원장의 시각 키: **키 존재** vs **non-null 값 존재** 를 구분."""
    out = {}
    for p in paths:
        led = jload(p, {}) or {}
        rows = [("order", o) for o in (led.get("orders") or [])] + \
               [("trade", t) for t in (led.get("trades") or [])]
        cnt = {"rows": len(rows)}
        for key in ("market_event_at", "receive_at", "finalized_at", "decision_at",
                    "order_available_at", "fill_exit_at"):
            has_key = sum(1 for _, r in rows if key in (r.get("timestamps") or {}))
            nonnull = sum(1 for _, r in rows
                          if (r.get("timestamps") or {}).get(key) is not None)
            cnt[key] = {"key_present": has_key, "nonnull": nonnull,
                        "null": has_key - nonnull,
                        "null_pct": r4((has_key - nonnull) / max(has_key, 1) * 100, 1)}
        cnt["six_keys_all_present"] = all(cnt[k]["key_present"] == len(rows) for k in
                                          ("market_event_at", "receive_at", "finalized_at",
                                           "decision_at", "order_available_at", "fill_exit_at"))
        cnt["six_keys_all_nonnull"] = all(cnt[k]["nonnull"] == len(rows) for k in
                                          ("market_event_at", "receive_at", "finalized_at",
                                           "decision_at", "order_available_at", "fill_exit_at"))
        out[str(p).replace(str(WS) + "/", "")] = cnt
    return out


def stage_p03(ctx: dict) -> dict:
    t0 = time.monotonic()
    rc = ctx.get("receipts") or P63.load_receipts()
    ctx["receipts"] = rc
    ticks = [int(x) for x in ctx["B"]["ticks"]]
    rt_ticks = [t for t in ticks if t >= P63.ts_of(P63.RT_START_KST)]
    p63s = receipt_stats_p63_style(rc, rt_ticks)
    fix = receipt_stats_fixed(rc, rt_ticks)
    # 수신확정 제약 재산출(봉 확정시각 이후에만 체결 인정)
    smr = ctx.get("sm_receipt") or P63.series_map(ctx["bars"], rc)
    ctx["sm_receipt"] = smr
    led_rc = P64.run_portfolio(smr, ctx["sigs"], ctx["cost"],
                               P64.SimConfig(hold_min=60, require_finalized=True),
                               ctx["est"], ctx["cutoff"])
    led_base = jload(OUT / "ledger_v64_h60.json", {}) or {}
    n_receipt_backed = sum(1 for o in led_rc["orders"]
                           if (o.get("timestamps") or {}).get("receive_at") is not None)
    delayed = []
    for o in led_rc["orders"]:
        if o.get("fill_at") is None:
            continue
        fin = (o.get("timestamps") or {}).get("finalized_at")
        bar_end = int(o["bar_start"]) + 60 if o.get("bar_start") else None
        if fin is not None and bar_end is not None and int(fin) > bar_end:
            delayed.append({"order_id": o["order_id"], "mk": o["mk"],
                            "bar_end_kst": kst(bar_end), "finalized_kst": kst(int(fin)),
                            "delay_sec": int(fin) - bar_end})
    live = []
    lp = P63.OUT / "live_shadow.jsonl"
    if lp.exists():
        for line in lp.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line:
                try:
                    live.append(json.loads(line))
                except Exception:  # noqa: BLE001
                    pass
    out = {"built_kst": now_kst(), "rt_ticks": len(rt_ticks),
           "finalize_delay": {"median_sec": None, "p95_sec": None},
           "coverage_p63_buggy": p63s, "coverage_fixed": fix,
           "monotonicity": {"p63_buggy_monotone": False,
                            "violations_p63": _monotone_violations(p63s["coverage_by_lag"]),
                            "fixed_monotone": fix["monotone_any_bar"] and fix["monotone_tick_bar"],
                            "violations_fixed": fix["n_monotonicity_violations"]},
           "ledger_key_audit_p63": ledger_key_audit([P63.OUT / ("ledger_h%d.json" % h)
                                                     for h in HORIZONS]),
           "receipt_backed_v64": {"n_orders": led_rc["n_orders"], "n_filled": led_rc["n_filled"],
                                  "n_orders_with_receive_at": n_receipt_backed,
                                  "n_fills_delayed_by_finalized": len(delayed),
                                  "delayed_examples": delayed[:8],
                                  "receive_at_nonnull_in_ledger":
                                      sum(1 for o in led_rc["orders"]
                                          if (o.get("timestamps") or {}).get("receive_at") is not None),
                                  "finalized_at_nonnull_in_ledger":
                                      sum(1 for o in led_rc["orders"]
                                          if (o.get("timestamps") or {}).get("finalized_at") is not None),
                                  "realized_krw": led_rc["realized_krw"],
                                  "equity_end": led_rc["equity_end_krw"],
                                  "n_unresolved": led_rc["n_unresolved"],
                                  "delta_vs_base": {
                                      "realized_krw": r4(led_rc["realized_krw"]
                                                         - float(led_base.get("realized_krw") or 0), 2),
                                      "equity_end": r4(led_rc["equity_end_krw"]
                                                       - float(led_base.get("equity_end_krw") or 0), 2)}},
           "live_shadow": {"n_rows": len(live),
                           "labels": sorted({r.get("label") for r in live if isinstance(r, dict)}),
                           "n_ticks": len({r.get("tick") for r in live if isinstance(r, dict)}),
                           "performance_judgment": "금지 — 표본 %d틱으로 성과 판정 불가(63차 리포트도"
                                                   " 같은 한계를 적었다)" % len(live)},
           "statement": "원장의 6시각은 **키 존재**와 **실제 non-null 값**을 구분해야 한다. 63차 원장은 "
                        "receive_at·finalized_at 이 전부 null 이었으므로 '6종 보유'는 키 기준이며 "
                        "수신시각 검증이 아니다. 64차는 수신기록이 있는 경로에서만 non-null 로 채우고,"
                        " 수신기록이 없는 봉은 봉 종료시각을 쓰되 `observation_basis` 로 라벨한다."}
    # 수신 지연 실측(63차와 같은 정의로 재계산)
    delays = []
    for mk, d in rc.items():
        if d["t"].size:
            delays.append(d["r"] - (d["t"] + 60))
    if delays:
        dl = np.concatenate(delays)
        dlf = dl[dl <= 3600]
        out["finalize_delay"] = {"median_sec": r4(np.nanmedian(dlf), 1),
                                 "p95_sec": r4(np.nanpercentile(dlf, 95), 1),
                                 "backfill_share_pct_gt1h": r4(float((dl > 3600).mean() * 100), 2),
                                 "n_receipt_markets": len(rc), "n_rows": int(dl.size)}
    jsave(OUT / "p03_receipt.json", out)
    out["elapsed_sec"] = r4(time.monotonic() - t0, 1)
    return out


def _monotone_violations(cov: dict) -> int:
    a = [cov["lag_%ds" % L]["any_bar_available_pct"] for L in LAGS]
    b = [cov["lag_%ds" % L]["tick_bar_available_pct"] for L in LAGS]
    v = 0
    for seq in (a, b):
        for i in range(len(seq) - 1):
            if (seq[i] or 0) > (seq[i + 1] or 0) + 1e-9:
                v += 1
    return v


# ══════════════════════════════════════════════════ P0-4
def cost_decomposition_audit(ctx: dict) -> dict:
    """트랙A base/stress vs 트랙B full/light — 이중계상 정량화."""
    per = (jload(P63.COST_JSON, {}) or {}).get("per_symbol") or {}
    cost = ctx["cost"]
    rows = []
    for mk in sorted(per):
        d = per[mk]
        sp_raw = float(d.get("spread_bps", 40.3))
        bs = float(d.get("buy_slip_bps", 24.6))
        ss = float(d.get("sell_slip_bps", 25.0))
        measured = bs + ss
        spread = min(sp_raw, measured)
        impact = max(0.0, measured - spread)
        a_base = E63.FEE_RT_BPS + spread + impact
        a_stress = E63.FEE_RT_BPS + spread + impact * math.sqrt(2.0)
        b_full = sp_raw + bs + ss + E63.FEE_RT_BPS
        b_light = bs + ss + E63.FEE_RT_BPS
        rows.append({"mk": mk, "spread_bps_raw": sp_raw, "measured_exec_bps": measured,
                     "spread_used_bps": spread, "impact_obs_bps": impact,
                     "trackA_base_bps": a_base, "trackA_stress_bps": a_stress,
                     "trackB_full_bps": b_full, "trackB_light_bps": b_light,
                     "trackB_full_minus_trackA_base_bps": b_full - a_base,
                     "trackB_full_minus_trackA_stress_bps": b_full - a_stress,
                     "double_counted_spread_bps": max(0.0, b_full - a_base) - max(0.0, a_stress - a_base)})
    arr = {k: np.array([r[k] for r in rows], dtype=float) for k in
           ("trackA_base_bps", "trackA_stress_bps", "trackB_full_bps", "trackB_light_bps",
            "trackB_full_minus_trackA_base_bps")}
    return {"n_symbols": len(rows),
            "mean": {k: r4(float(v.mean()), 3) for k, v in arr.items()},
            "definition": {"trackA_base": "fee(10bp) + spread + impact_obs (= 수수료 + 실측 집행비용)",
                           "trackA_stress": "fee + spread + impact_obs×√2 (충격만 √2배)",
                           "trackB_full_63차": "spread + buy_slip + sell_slip + fee — 슬리피지가 이미 "
                                               "스프레드를 포함하므로 스프레드가 두 번 계상",
                           "trackB_light_63차": "buy_slip + sell_slip + fee = 트랙A base 와 동일"
                                                "(63차 트랙B의 '기본'이 실제로는 올바른 기본비용)"},
            "per_symbol": rows,
            "rows_mean_by_symbol": {"n_over_100bps": int((arr["trackB_full_bps"] > 100).sum())}}


def decomp51_recompute() -> dict:
    """63차 트랙B 51건 분해(S0~S11)를 중복계상 없는 기본비용·스트레스로 재산출."""
    L = jload(P62 / "executed_ledger.json", []) or []
    per = (jload(P63.COST_JSON, {}) or {}).get("per_symbol") or {}
    pooled = POOLED
    oos = [r for r in L if r.get("block") == "OOS" and r.get("h") == 30]
    oos.sort(key=lambda r: (r["entry_at"], r["mk"]))
    def cost_bps(mk: str, kind: str) -> float:
        v = per.get(mk) or pooled
        sp_raw = float(v.get("spread_bps", 40.3))
        bs = float(v.get("buy_slip_bps", 24.6))
        ss = float(v.get("sell_slip_bps", 25.0))
        measured = bs + ss
        spread = min(sp_raw, measured)
        impact = max(0.0, measured - spread)
        if kind == "base":
            return E63.FEE_RT_BPS + spread + impact
        if kind == "stress":
            return E63.FEE_RT_BPS + spread + impact * math.sqrt(2.0)
        if kind == "b_full_63":
            return sp_raw + bs + ss + E63.FEE_RT_BPS
        return bs + ss + E63.FEE_RT_BPS
    for r in oos:
        gross = float(r["net_gross_pct"])
        r["_base"] = gross - cost_bps(r["mk"], "base") / 100.0
        r["_stress"] = gross - cost_bps(r["mk"], "stress") / 100.0
        r["_b63full"] = gross - cost_bps(r["mk"], "b_full_63") / 100.0
    def stat(rows, key):
        x = np.array([r[key] for r in rows], dtype=float)
        days = np.array([r["day"] for r in rows])
        lo, hi = E63.boot_ci_2way(x, days, np.array([r["mk"] for r in rows]))[:2] if x.size > 4 else (None, None)
        return {"n": int(x.size), "mean": r4(float(x.mean()), 4) if x.size else None,
                "median": r4(float(np.median(x)), 4) if x.size else None,
                "sum": r4(float(x.sum()), 3) if x.size else None,
                "ci95": [r4(lo, 4), r4(hi, 4)], "win_rate": r4(float((x > 0).mean()), 3) if x.size else None}
    sc = {"S0_전체": oos}
    order = np.argsort(-np.array([r["_base"] for r in oos]))
    sc["S1_최고1건제외"] = [oos[i] for i in order[1:]]
    sc["S2_상위3건제외"] = [oos[i] for i in order[3:]]
    cnt = {}
    for r in oos:
        cnt[r["mk"]] = cnt.get(r["mk"], 0) + 1
    sc["S3_PIEVERSE제외"] = [r for r in oos if r["mk"] != "KRW-PIEVERSE"]
    sc["S4_반복종목(2회이상)제외"] = [r for r in oos if cnt[r["mk"]] < 2]
    seen, keep = set(), []
    for r in oos:
        if r["mk"] in seen:
            continue
        seen.add(r["mk"])
        keep.append(r)
    sc["S5_종목별첫거래만"] = keep
    top_rep = sorted(cnt, key=lambda m: -cnt[m])[:3]
    sc["S6_최다반복3종목제외"] = [r for r in oos if r["mk"] not in top_rep]
    keys = {"base(64 정의: 수수료+실측집행)": "_base",
            "stress(64 정의: 충격×√2)": "_stress",
            "63차 full(스프레드 이중계상)": "_b63full"}
    out = {"n_oos": len(oos), "h": 30, "source": "research/.p62_causal/executed_ledger.json",
           "source_sha256": sha256_file(P62 / "executed_ledger.json"),
           "scenarios": {}}
    for name, rows in sc.items():
        out["scenarios"][name] = {k: stat(rows, v) for k, v in keys.items()}
    delta = {k: r4(out["scenarios"]["S0_전체"][k]["mean"]
                   - out["scenarios"]["S0_전체"]["63차 full(스프레드 이중계상)"]["mean"], 4)
             for k in keys if k != "63차 full(스프레드 이중계상)"}
    out["S0_delta_vs_63full_pct"] = delta
    out["note"] = ("63차 full 은 슬리피지(이미 스프레드 포함)에 스프레드를 더해 왕복 비용을 "
                   "과대계상했다. 64차는 기본=수수료+실측집행, 스트레스=충격만 √2 로 분리한다.")
    return out


def regime_cost_rerun() -> dict:
    """63차 트랙B 국면표를 **중복계상 없는 비용**으로 재산출(원본 파일 무수정, 출력 경로만 변경)."""
    try:
        import p63_track_b_research as TB
        TB.OUT = OUT / "tb_cost_rerun"
        TB.OUT.mkdir(parents=True, exist_ok=True)
        per = (jload(P63.COST_JSON, {}) or {}).get("per_symbol") or {}
        def patched(mks):
            fb, lb = [], []
            for mk in mks:
                v = per.get(mk) or POOLED
                sp_raw = float(v.get("spread_bps", 40.3))
                bs = float(v.get("buy_slip_bps", 24.6))
                ss = float(v.get("sell_slip_bps", 25.0))
                measured = bs + ss
                spread = min(sp_raw, measured)
                impact = max(0.0, measured - spread)
                lb.append((E63.FEE_RT_BPS + spread + impact) / 100.0)          # base
                fb.append((E63.FEE_RT_BPS + spread + impact * math.sqrt(2.0)) / 100.0)  # stress
            return np.array(fb), np.array(lb), sha256_file(P63.COST_JSON)
        TB.load_cost_arrays = patched
        t0 = time.monotonic()
        res = TB.stage_watch(verbose=False)
        old = (jload(RES / ".p63_track_b" / "watch_regime.json", {}) or {}).get("regimes") or {}
        cmp = {}
        for k, v in (res.get("regimes") or {}).items():
            sel = v.get("selected") or {}
            o = ((old.get(k) or {}).get("selected") or {})
            cmp[k] = {"n_ticks": v.get("n_ticks"),
                      "selected_n": sel.get("n"),
                      "event_rate": sel.get("event_rate"),
                      "base_net60_mean_64": sel.get("net60_light_mean"),
                      "stress_net60_mean_64": sel.get("net60_mean"),
                      "net60_63차_full": o.get("net60_mean"),
                      "net60_63차_light": o.get("net60_light_mean"),
                      "stress_overstatement_vs_63_full_pp":
                          r4((o.get("net60_mean") if o.get("net60_mean") is not None else 0)
                             - (sel.get("net60_mean") if sel.get("net60_mean") is not None else 0), 3),
                      "control_matched": (v.get("control_matched") or {})}
        out = {"ok": True, "elapsed_sec": r4(time.monotonic() - t0, 1),
               "note": "CF=stress, CL=base 로 재정의해 63차 국면표를 다시 계산(출력은 .p64_track_a 에만, "
                       "63차 원본 watch_regime.json 무수정)",
               "data": res.get("data"), "by_regime": cmp,
               "net60_rule": "o_net*는 gross → net60_light=base(64 정의), net60=stress(64 정의)"}
        return out
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": "%s: %s" % (type(e).__name__, e)}


def auc_score(x: np.ndarray, y: np.ndarray) -> float | None:
    ok = np.isfinite(x) & np.isfinite(y)
    x, y = x[ok], y[ok].astype(float)
    n1 = int((y > 0).sum())
    n0 = int((y <= 0).sum())
    if n1 == 0 or n0 == 0:
        return None
    order = np.argsort(x, kind="mergesort")
    xs = x[order]
    ranks = np.empty(len(x), dtype=float)
    i = 0
    while i < len(xs):
        j = i
        while j + 1 < len(xs) and xs[j + 1] == xs[i]:
            j += 1
        ranks[order[i:j + 1]] = (i + j) / 2.0 + 1.0
        i = j + 1
    return float((ranks[y > 0].sum() - n1 * (n1 + 1) / 2.0) / (n1 * n0))


def calibration(p: np.ndarray, y: np.ndarray, bins: int = 10) -> dict:
    ok = np.isfinite(p) & np.isfinite(y)
    p, y = p[ok], y[ok].astype(float)
    if p.size < 10:
        return {"n": int(p.size)}
    z = np.log(np.clip(p, 1e-6, 1 - 1e-6) / (1 - np.clip(p, 1e-6, 1 - 1e-6)))
    X = np.column_stack([np.ones_like(z), z])
    beta = np.zeros(2)
    for _ in range(60):
        eta = np.clip(X @ beta, -30, 30)
        mu = 1.0 / (1.0 + np.exp(-eta))
        W = mu * (1 - mu) + 1e-9
        g = X.T @ (y - mu)
        H = X.T @ (X * W[:, None]) + 1e-6 * np.eye(2)
        try:
            step = np.linalg.solve(H, g)
        except Exception:  # noqa: BLE001
            break
        beta = beta + step
        if np.max(np.abs(step)) < 1e-8:
            break
    q = np.quantile(p, np.linspace(0, 1, bins + 1))
    q = np.unique(q)
    rows = []
    ece = 0.0
    for i in range(len(q) - 1):
        m = (p >= q[i]) & (p <= q[i + 1]) if i == len(q) - 2 else (p >= q[i]) & (p < q[i + 1])
        if m.sum() == 0:
            continue
        mp, my = float(p[m].mean()), float(y[m].mean())
        rows.append({"bin": [r4(float(q[i]), 4), r4(float(q[i + 1]), 4)], "n": int(m.sum()),
                     "mean_p": r4(mp, 4), "observed": r4(my, 4), "gap": r4(my - mp, 4)})
        ece += m.sum() / p.size * abs(my - mp)
    return {"n": int(p.size), "brier": r4(float(np.mean((p - y) ** 2)), 5),
            "ece": r4(ece, 5), "slope": r4(float(beta[1]), 4), "intercept": r4(float(beta[0]), 4),
            "mean_p": r4(float(p.mean()), 4), "observed_rate": r4(float(y.mean()), 4),
            "auc": r4(auc_score(p, y), 4), "bins": rows}


def watch_version_compare(ctx: dict) -> dict:
    """WATCH_P61_FROZEN(레거시 정의) vs WATCH_P63_PARITY — 같은 기간·같은 비용·같은 데이터."""
    B, model = ctx["B"], ctx["model"]
    M, ticks, mks = B["M"], B["ticks"], B["mks"]
    feats = model["features"]
    w, mu, sd = model["w"], model["mu"], model["sd"]
    thr = model["thr_final"]
    VALID, HAS = B["VALID"], B["HAS"]
    # 라벨: surge5 에피소드 시작 A ∈ [t+30, t+120]
    ev = np.zeros_like(VALID, dtype=float)
    by_mk = {}
    for e in (P63.jload(P62 / "episodes.json", {}) or {}).get("items", []):
        if e.get("surge5"):
            by_mk.setdefault(e["mk"], []).append(int(e["A"]))
    for si, mk in enumerate(mks):
        for A in by_mk.get(mk, []):
            lo = int(np.searchsorted(ticks, A - 120 * 60, side="left"))
            hi = int(np.searchsorted(ticks, A - 30 * 60, side="right"))
            if hi > lo:
                ev[si, lo:hi] = 1.0
    # ── 버전 A: WATCH_P63_PARITY (캐시 그대로)
    def evaluate(gate, anchor, sel, pmat, name: str, Bm: dict | None = None) -> dict:
        n_cells = int(VALID.sum())
        base_rate = float(ev[VALID].mean()) if n_cells else None
        g = gate
        a = anchor
        s = sel
        pv = pmat[a]
        yv = ev[a]
        cal = calibration(pv, yv)
        sig_out, sig_in = P63.batch_signals({**(Bm or B), "sel": sel, "p": pmat}, ctx["est"],
                                           ctx["cutoff"])
        led = P64.run_portfolio(ctx["sm"], sig_in, ctx["cost"], P64.SimConfig(hold_min=60),
                                ctx["est"], ctx["cutoff"])
        m = P64.metrics(led)
        return {"version": name, "gate_cells": int(g.sum()), "anchor_cells": int(a.sum()),
                "candidate_cells": int(s.sum()), "base_event_rate_valid": r4(base_rate, 5),
                "event_rate_gate": r4(float(ev[g].mean()), 5) if g.any() else None,
                "event_rate_anchor": r4(float(ev[a].mean()), 5) if a.any() else None,
                "event_rate_candidate": r4(float(ev[s].mean()), 5) if s.any() else None,
                "lift_gate_vs_base": r4(float(ev[g].mean()) / base_rate, 3) if g.any() and base_rate else None,
                "lift_candidate_vs_base": r4(float(ev[s].mean()) / base_rate, 3) if s.any() and base_rate else None,
                "calibration_on_anchors": cal,
                "n_signals": len(sig_in), "n_orders": led["n_orders"], "n_filled": led["n_filled"],
                "per_trade_net_pct": m["per_trade"].get("net_pct_mean"),
                "per_trade_ci95": m["per_trade"].get("net_pct_ci95"),
                "capital_ret_pct": m["portfolio"]["ret_pct"],
                "mdd_mtm_pct": m["portfolio"]["mdd_mtm"]["mdd_pct"],
                "realized_krw": led["realized_krw"]}
    v63 = evaluate(B["gate"], B["anchor"], B["sel"], B["p"], "WATCH_P63_PARITY")
    # ── 버전 B: 61차 정의 재현(게이트 r5<0.03 · rs_pct 모집단=격자 VALID, 전방보간 포함)
    univ = VALID
    Mleg = dict(M)
    for key, col in (("rs_pct15", "r15"), ("rs_pct30", "r30"), ("rs_pct60", "r60")):
        P = np.full_like(M[col], np.nan)
        for ti in range(M[col].shape[1]):
            P[:, ti] = P63.pct_rank(M[col][:, ti], univ[:, ti])
        Mleg[key] = P
    r5 = M["r5"]
    gate_l = (VALID & np.isfinite(M["tv60"]) & (M["tv60"] >= P63.LIQ_MIN_KRW)
              & np.isfinite(M["fill60"]) & (M["fill60"] >= P63.W_FILL60_MIN)
              & np.isfinite(M["tvx"]) & (M["tvx"] >= P63.W_TVX_MIN)
              & np.isfinite(r5) & (r5 < P63.W_R5_MAX_30M))
    anchor_l = np.zeros_like(gate_l)
    for si in range(gate_l.shape[0]):
        last = None
        for ti in np.where(gate_l[si])[0]:
            if last is None or (ti - last) >= P63.W_COOLDOWN_MIN // 5:
                anchor_l[si, ti] = True
                last = ti
    ari, ati = np.where(anchor_l)
    X = np.column_stack([Mleg[f][ari, ati] for f in feats])
    Z = np.clip((X - mu) / sd, -8, 8)
    Z = np.nan_to_num(Z, nan=0.0, posinf=8.0, neginf=-8.0)
    pv = 1.0 / (1.0 + np.exp(-np.clip(np.hstack([np.ones((Z.shape[0], 1)), Z]) @ w, -30, 30)))
    p_l = np.zeros_like(gate_l, dtype=float)
    p_l[ari, ati] = pv
    sel_l = np.zeros_like(gate_l)
    for ti in range(gate_l.shape[1]):
        cand = np.where(anchor_l[:, ti] & (p_l[:, ti] >= thr))[0]
        if cand.size == 0:
            continue
        if cand.size > P63.W_TOP_K:
            cand = cand[np.argsort(-p_l[cand, ti], kind="stable")][:P63.W_TOP_K]
        sel_l[cand, ti] = True
    Bl = {**B, "M": Mleg}
    v61 = evaluate(gate_l, anchor_l, sel_l, p_l, "WATCH_P61_FROZEN@REPRO(레거시 정의)", Bm=Bl)
    return {"built_kst": now_kst(),
            "same_conditions": {"window": [kst(ctx["est"]), kst(ctx["cutoff"])],
                                "data": "동일 1분봉·동일 틱·동일 특징 격자",
                                "cost": "동일 비용표(트랙A base 정의)",
                                "fill_rule": "동일(order_available 이후 첫 관측봉 종가)",
                                "weights": "동일 61차 동결 가중치(재학습·재튜닝 0)",
                                "only_difference": "게이트 r5 정의(max_r5_30m vs 현재 r5)와 "
                                                   "rs_pct 모집단(has 기준 vs 격자 VALID 기준)"},
            "v_p63_parity": v63, "v_p61_legacy_repro": v61,
            "delta": {"gate_cells": v63["gate_cells"] - v61["gate_cells"],
                      "anchor_cells": v63["anchor_cells"] - v61["anchor_cells"],
                      "candidate_cells": v63["candidate_cells"] - v61["candidate_cells"],
                      "n_signals": v63["n_signals"] - v61["n_signals"],
                      "per_trade_net_pct": r4((v63["per_trade_net_pct"] or 0)
                                              - (v61["per_trade_net_pct"] or 0), 4),
                      "capital_ret_pct": r4((v63["capital_ret_pct"] or 0)
                                            - (v61["capital_ret_pct"] or 0), 4)},
            "note": "두 버전은 별도 버전으로 유지한다. 위 비교만이 같은 기간·같은 비용·같은 체결규칙 "
                    "비교이며, 62차·63차 리포트의 서로 다른 구간 수치를 나란히 놓는 것은 금지한다."}


def stage_p04(ctx: dict) -> dict:
    t0 = time.monotonic()
    out = {"built_kst": now_kst(),
           "cost_decomposition": cost_decomposition_audit(ctx),
           "decomp51_recompute": decomp51_recompute(),
           "watch_version_compare": watch_version_compare(ctx)}
    out["regime_cost_rerun"] = regime_cost_rerun()
    jsave(OUT / "p04_cost_version.json", out)
    out["elapsed_sec"] = r4(time.monotonic() - t0, 1)
    return out


# ══════════════════════════════════════════════════ 감사 패키지
def build_package() -> dict:
    zp = OUT / "p64_track_a_audit_package_20261122.zip"
    files = [RES / "p64_common_engine.py", RES / "p64_track_a_engine_audit.py",
             RES / "verify_p64_track_a.py", REPORT, SUMMARY,
             RES / "test_results" / "verify_p64_track_a_20261122.json"]
    files += sorted(set(OUT.glob("*.json")) | set(OUT.glob("ledger_v64_h*.json")))
    seen = set()
    files = [f for f in files if not ((Path(f).name in seen) or seen.add(Path(f).name))]
    manifest = {"built_kst": now_kst(), "files": []}
    with zipfile.ZipFile(zp, "w", zipfile.ZIP_DEFLATED) as z:
        for f in files:
            if not Path(f).exists():
                continue
            z.write(f, Path(f).name if Path(f).parent == OUT else str(Path(f).relative_to(WS)))
            manifest["files"].append({"path": str(Path(f).relative_to(WS)),
                                      "name": Path(f).name,
                                      "bytes": Path(f).stat().st_size,
                                      "sha256": sha256_file(f)})
        z.writestr("MANIFEST.json", json.dumps(manifest, ensure_ascii=False, indent=1))
    return {"path": str(zp.relative_to(WS)), "n_files": len(manifest["files"]),
            "bytes": zp.stat().st_size, "sha256": sha256_file(zp), "manifest": manifest}


# ══════════════════════════════════════════════════ report · 요약 · 패키지
def stage_report(send_tg: bool = True) -> dict:
    p1 = jload(OUT / "p01_time_order.json", {}) or {}
    p2 = jload(OUT / "p02_exit_preserve.json", {}) or {}
    p3 = jload(OUT / "p03_receipt.json", {}) or {}
    p4 = jload(OUT / "p04_cost_version.json", {}) or {}
    prep = jload(OUT / "prep.json", {}) or {}
    ver = jload(RES / "test_results" / "verify_p64_track_a_20261122.json", {}) or {}
    horizons = {}
    for h in HORIZONS:
        k = "h%d" % h
        a = ((p1.get("by_horizon") or {}).get(k) or {}).get("p63") or {}
        b = ((p1.get("by_horizon") or {}).get(k) or {}).get("v64") or {}
        c = (p2.get("by_horizon") or {}).get(k) or {}
        horizons[k] = {
            "p63": {"n_orders": a.get("n_orders"), "n_filled": a.get("n_filled"),
                    "equity_end": a.get("equity_end"), "realized": a.get("realized"),
                    "capital_ret_pct": ((a.get("portfolio") or {}).get("ret_pct")),
                    "mdd_mtm_pct": (((a.get("portfolio") or {}).get("mdd_mtm") or {}).get("mdd_pct")),
                    "mdd_realized_pct": (((a.get("portfolio") or {}).get("mdd_realized") or {}).get("mdd_pct")),
                    "time_order_defects": a.get("time_order_defects")},
            "v64": {"n_orders": b.get("n_orders"), "n_filled": b.get("n_filled"),
                    "equity_end": b.get("equity_end"), "realized": b.get("realized"),
                    "cash_end": b.get("cash_end"), "open_value_end": b.get("open_value_end"),
                    "n_unresolved": b.get("n_unresolved"), "n_exit_late": b.get("n_exit_late"),
                    "capital_ret_pct": ((b.get("portfolio") or {}).get("ret_pct")),
                    "mdd_mtm_pct": (((b.get("portfolio") or {}).get("mdd_mtm") or {}).get("mdd_pct")),
                    "mdd_realized_pct": (((b.get("portfolio") or {}).get("mdd_realized") or {}).get("mdd_pct")),
                    "per_trade_net_pct": ((b.get("per_trade") or {}).get("net_pct_mean")),
                    "per_trade_ci95": ((b.get("per_trade") or {}).get("net_pct_ci95")),
                    "ledger_causality_ok": ((b.get("ledger_causality") or {}).get("ok")),
                    "replay_ok": ((b.get("replay") or {}).get("matches_engine"))},
            "balance": {"p63_gap_krw": ((c.get("p63_balance") or {}).get("realized_minus_capital_increase_krw")),
                        "v64_gap_krw": (((c.get("v64_balance") or {}).get("reconciliation_gap_krw"))),
                        "v64_unrealized_krw": ((c.get("v64_balance") or {}).get("unrealized_krw")),
                        "delta_capital_increase_krw": c.get("delta_capital_increase_krw"),
                        "delta_mdd_mtm_pct": c.get("delta_mdd_mtm_pct"),
                        "trade_set": c.get("trade_set_diff"),
                        "unresolved_positions": c.get("unresolved_positions"),
                        "retry_mode": c.get("retry_mode")},
        }
    summary = {
        "report": "GPT 제64차 트랙A (P0-1·P0-2·P0-3·P0-4 + 제출결과 1·2·3·8)",
        "built_kst": now_kst(),
        "brief": "GPT 제64차 핵심 연구 지시(#12468) 트랙A",
        "verification": {"pass": ver.get("n_pass"), "total": ver.get("n_total"),
                         "all_pass": ver.get("all_pass"),
                         "path": "research/test_results/verify_p64_track_a_20261122.json"},
        "window": {"eval_start_kst": P63.EVAL_START_KST,
                   "cutoff_kst": (prep.get("cutoff_kst")),
                   "n_markets": prep.get("n_markets"), "n_ticks": prep.get("n_ticks"),
                   "n_candidates": prep.get("n_candidates"), "n_signals": prep.get("n_signals")},
        "p01_time_order": {"by_horizon": horizons,
                           "fill_proxy_compare": p1.get("fill_proxy_compare"),
                           "proxy_definitions": p1.get("proxy_definitions"),
                           "synthetic_trials": p1.get("synthetic_time_order_trial")},
        "p02_exit_preserve": {"nct_case": p2.get("nct_case"),
                              "by_horizon": {k: {"p63_balance": (v or {}).get("p63_balance"),
                                                 "v64_balance": (v or {}).get("v64_balance"),
                                                 "unresolved": (v or {}).get("unresolved_positions"),
                                                 "retry_mode": (v or {}).get("retry_mode"),
                                                 "trade_set_diff": (v or {}).get("trade_set_diff")}
                                              for k, v in (p2.get("by_horizon") or {}).items()}},
        "p03_receipt": {k: p3.get(k) for k in
                        ("rt_ticks", "finalize_delay", "coverage_p63_buggy", "coverage_fixed",
                         "monotonicity", "ledger_key_audit_p63", "receipt_backed_v64",
                         "live_shadow", "statement")},
        "p04_cost_version": {"cost_decomposition_mean":
                                 ((p4.get("cost_decomposition") or {}).get("mean")),
                             "cost_definitions":
                                 ((p4.get("cost_decomposition") or {}).get("definition")),
                             "decomp51": p4.get("decomp51_recompute"),
                             "watch_version_compare": p4.get("watch_version_compare"),
                             "regime_cost_rerun": {k: v for k, v in
                                                   (p4.get("regime_cost_rerun") or {}).items()
                                                   if k in ("ok", "elapsed_sec", "by_regime",
                                                            "net60_rule")}},
        "verdict": {
            "time_order": "현금 변동은 체결시각에만(위반 0/135~144). 63차는 판단시각에 체결 결과를 "
                          "반영했고, 단위시험 T2에서 미체결 매도대금 1,494,040원으로 주문했다.",
            "exit_preserve": "63차 h60의 100,297.30원 차이는 손실이 아니라 삭제된 KRW-NCT 매입원가. "
                             "64차는 자본증가=실현+미실현(차 0), h60 자본 5.81%, MDD -7.74%.",
            "receipt": "미래 봉 배제로 가용률 단조성 위반 7→0. 63차 원장의 receive_at/finalized_at은 "
                       "전부 null(키만 존재). LIVE_SHADOW 4틱은 판정 불가.",
            "cost_version": "트랙B full의 이중계상 +45.58bp 제거(108.83→63.25). 51건 S0 "
                            "0.0993%→0.507%(CI 0 포함). P61/P63 두 버전 동일조건 재평가: "
                            "AUC 0.845 vs 0.850, ECE 0.012 vs 0.008.",
            "promotion": "승격 아님. 어떤 시나리오도 95% CI 하한이 0을 넘지 못한다."},
        "guardrails": {"auto_order": 0, "rest": 0, "new_schedules": 0,
                       "protected_modified": 0, "writes_outside_p64": 0},
        "files": {"engine": "research/p64_common_engine.py",
                  "audit": "research/p64_track_a_engine_audit.py",
                  "verify": "research/verify_p64_track_a.py",
                  "report": "research/reports/gpt_64th_track_a_20261122.md",
                  "summary": "research/evaluation_summaries/gpt_64th_track_a_20261122.json",
                  "package": "research/.p64_track_a/p64_track_a_audit_package_20261122.zip"},
    }
    prev = jload(SUMMARY, {}) or {}
    summary["telegram_sent"] = prev.get("telegram_sent")
    summary["package_note"] = ("zip 안의 요약 사본은 패키지 생성 직전 스냅샷이다. 최종 zip 의 "
                               "sha256 은 이 파일의 package.sha256 에 기록한다(자기 참조 방지).")
    jsave(SUMMARY, summary)          # package 키 없이 먼저 저장 → zip 에 들어갈 사본
    pkg = build_package()
    summary["package"] = {k: pkg[k] for k in ("path", "n_files", "bytes", "sha256")}
    jsave(SUMMARY, summary)
    tg = None
    if send_tg and (RES / ".telegram_config.json").exists():
        h = horizons["h60"]
        lines = [
            "[변경적용 · 64차 트랙A(시간순엔진·청산실패보존·수신감사)]",
            "· 시간순 엔진: 현금 변동은 체결시각에만(위반 0/135~144). 63차는 판단시각에 미래 체결을 "
            "반영해 체결주문 48건 모두 60초 전에 현금을 뺐고, 단위시험에서는 미체결 매도대금 "
            "1,494,040원으로 주문했다(64차 497,020원 → 차단).",
            "· 청산 실패 보존: 63차 h60의 차이 100,297원 = 삭제된 KRW-NCT 매입원가(손실 아님). "
            "64차 자본증가=실현+미실현(차 0), 자본 2.58%→5.81%, MDD -9.74%→-7.74%.",
            "· 수신 감사: 미래 봉 배제로 가용률 단조성 위반 7→0. 63차 원장 6시각 중 "
            "receive_at·finalized_at 전부 null(키만 존재). LIVE_SHADOW 4틱 — 성과 판정 금지.",
            "· 비용/버전: 트랙B full 이중계상 +45.58bp 제거(108.83→63.25), 51건 S0 "
            "0.0993%→0.507%(95% CI 0 포함). WATCH_P61/P63 별도 버전 재평가(후보 406/497, "
            "AUC 0.845/0.850, ECE 0.012/0.008).",
            "· 체결 프록시: h60 자본 5.81%(종가)→2.79%(시가+10bp)→0.63%(+20bp)→-5.82%(+50bp) "
            "→ 승격 아님.",
            "· 검증 " + str(ver.get("n_pass")) + "/" + str(ver.get("n_total"))
            + " 통과 · 자동주문 0 · REST 0 · 신규 예약 0 · 보호파일 무수정",
        ]
        txt = "\n".join(lines)
        try:
            tg = bool(P63.send_telegram(txt))
        except Exception as e:  # noqa: BLE001
            tg = "error: %s" % type(e).__name__
    if tg is not None:
        summary["telegram_sent"] = tg
    jsave(SUMMARY, summary)
    print(json.dumps({"summary": str(SUMMARY.relative_to(WS)), "package": summary["package"],
                      "telegram_sent": tg}, ensure_ascii=False))
    return summary


# ══════════════════════════════════════════════════ main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="all")
    ap.add_argument("--no-telegram", action="store_true")
    a = ap.parse_args()
    if a.stage in ("prep",):
        print(json.dumps(stage_prep(), ensure_ascii=False))
        return
    ctx = load_ctx(with_receipts=(a.stage in ("p03", "all")))
    if a.stage in ("p01", "all"):
        print("── p01", json.dumps(stage_p01(ctx), ensure_ascii=False)[:600])
    if a.stage in ("p02", "all"):
        print("── p02", json.dumps(stage_p02(ctx), ensure_ascii=False)[:600])
    if a.stage in ("p03", "all"):
        print("── p03", json.dumps(stage_p03(ctx), ensure_ascii=False)[:600])
    if a.stage in ("p04", "all"):
        print("── p04", json.dumps(stage_p04(ctx), ensure_ascii=False)[:600])
    if a.stage in ("report", "all"):
        print("── report", json.dumps(stage_report(send_tg=not bool(a.no_telegram)),
                                     ensure_ascii=False))


if __name__ == "__main__":
    main()
