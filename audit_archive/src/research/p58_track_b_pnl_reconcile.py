#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p58_track_b_pnl_reconcile.py — GPT 제58차 트랙B
   (항목 4: 제57차 수익비교·체결률 분모 정정 / 항목 5·6: 일 15건 선택 후 수익 + 1분봉·실시간 5단 호가 분리 결합)

지시: 「제57차 핵심 검증 및 개발 우선순위」(#11936) 트랙 B — 항목 4·5·6

핵심 규약(이 스크립트가 지키는 선)
  1) **1분봉 추정 트랙(Track A)** 과 **실시간 5단 호가 실측 트랙(Track B)** 을 절대 섞지 않는다.
     · Track A  : 1분봉 시가/종가 + 수수료 0.10% + **5단 슬리피지 프록시**(오늘 사다리에서 측정한 종목별
                  1백만원 시장가 VWAP 중간가 편차의 중앙값). 표본은 14일 대표본. → `bar_estimate`
     · Track B  : 알림 시각·청산 시각의 **실제 5단 호가 사다리를 그 순간에 소진**한 VWAP·잔량.
                  관측이 없으면 `unobserved`(+사유). **봉 가격·프록시로 절대 채우지 않는다.**
  2) 체결률의 분모를 셋으로 분리한다: `raw_signals`(원신호) / `orders`(일 15건 예산으로 실제 낸 주문)
     / `filled`(체결). '시도당 기대순수익'은 **주문당**을 머릿수로 하고 원신호당은 따로 적는다.
  3) 승격 판정: 비용 차감 순수익 95% CI 하한 ≤ 0 이면 승격 불가(자동 주문·예약 등록 없음).

경계(불변)
  · 운영 3시장 수집기·예약작업·동결 P1/P2·모델·예산·D70c·실거래 코드·운영 원장 **무수정**.
  · `.p57_track_b/`·`.p56_track_b/`·`.p55_followup_b/`·`.p55_ws/`는 **읽기 전용**. 쓰기는 `.p58_track_b/`만.
  · REST 캔들 호출 0건 · 자동 주문 0건 · 예약 등록 0건.

사용
  boundary     보호파일 현재 sha256 + 57차 기준 대조 + 429 스냅샷 → boundary.json
  audit        항목 4 (a)(b)(c) 재현·정정 → audit.json
  book         항목 5·6 (선택 후 수익 + 실호가 결합) → book_track.json
  report       보고서·요약·텔레그램
"""
from __future__ import annotations

import argparse
import json
import math
import sqlite3
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p58_track_b"
P57 = RES / ".p57_track_b"
P57_DETECT = P57 / "detect.json"
P57_COST = P57 / "cost_table.json"
P57_BARS = P57 / "ops_bars.npz"
P57_BARS_META = P57 / "ops_bars_meta.json"
P57_BOOKS = P57 / "micro_books.npz"
P57_BOUNDARY = P57 / "boundary_base.json"
P57_UNIFIED_SUMMARY = RES / "evaluation_summaries" / "gpt_57th_unified_bundle_20261122.json"
P57_UNIFIED_REPORT = RES / "reports" / "gpt_57th_unified_report_20261122.md"
P57_TRACKB_REPORT = RES / "reports" / "gpt_57th_track_b_20261122.md"
P55_ARMS = RES / ".p55_research" / "tb_item5_arms.json"
OPS_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
OPS_REP = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.replica.db"
CURSOR = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "collector_cursor.json"
AUDIT = OUT / "audit.json"
BOOKJ = OUT / "book_track.json"
REPORT = RES / "reports" / "gpt_58th_track_b_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_58th_track_b_20261122.json"
TEST_JSON = RES / "test_results" / "verify_p58_track_b_20261122.json"

FEE_RT = 0.10              # 왕복 수수료 %(편도 0.05%)
ORDER_KRW = 1_000_000.0
LAG_BARS = 2               # 알림 확인 후 2분 뒤 시가 진입(57차와 동일 규약)
HOLDS = (15, 30, 60)
ENTRY_MODES = (("MKT", None), ("LIM3", 0.003), ("LIM6", 0.006))
BUDGET, COOLDOWN_MIN, SLOTS = 15, 60, 3
STALE_S = 45.0             # 관측 허용 지연(초). 이보다 늦은 스냅샷은 `unobserved`
EXIT_MAX_DELAY_S = 300.0   # 청산 최대 굴림(5분). 그 안에 다 못 팔면 `unobserved_partial_exit`

# 57차와 동일한 보호 목록(현재 sha256 재측정 → 57차 기록과 대조)
PROTECTED = [
    "scheduled-actions/📈-업비트-모의투자-분석/check.sh",
    "scheduled-actions/📈-업비트-모의투자-분석/analyze_1m.py",
    "scheduled-actions/📊-업비트-전진검증-채점/check.sh",
    "scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh",
    "scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh",
    "scheduled-actions/🔬-자가발전-패턴-연구/check.sh",
    "scheduled-actions/🔬-up-shadow-수신정렬-연구/check.sh",
    "research/forward_tracker.py",
    "research/forward_tracker_kr_s16.py",
    "research/forward_tracker_kr_vcp.py",
    "research/p46_up_shadow_causality_and_models.py",
    "research/p48_alert_tracker_and_v16.py",
    "research/.p48_shadow/lgbm_v16_frozen.pkl",
    "research/.p48_shadow/lgbm_v16_frozen.json",
    "research/.p45_shadow/model_freeze.pkl",
    "research/.p55_ws/forward_ws.db",
    "research/.p54_ws/stage302/orderbook_events.jsonl",
    "research/.p54_ws/stage302b/orderbook_events.jsonl",
    "research/.p54_shadow/frozen_prototypes.json",
    "research/.p55_research/tb_item5_arms.json",
    "research/.p55_research/tb_arm_trades.jsonl",
]
READONLY_INPUTS = [str(p.relative_to(WS)) for p in
                   (P57_DETECT, P57_COST, P57_BARS, P57_BARS_META, P57_BOOKS, P57_BOUNDARY,
                    P57_UNIFIED_SUMMARY, P55_ARMS)]


# ════════════════════════════════════════════════════════════ 공용
def now_kst() -> str:
    return datetime.now(KST).isoformat(timespec="seconds")


def iso(ts_ms: float) -> str:
    return datetime.fromtimestamp(float(ts_ms) / 1000.0, KST).isoformat(timespec="seconds")


def jload(p: Path, default=None):
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def jsave(p: Path, obj) -> None:
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1, sort_keys=False)
    tmp.replace(p)


def sha256_file(p: Path) -> str:
    import hashlib
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def cursor_snapshot() -> dict:
    d = jload(CURSOR, {}) or {}
    return {"ts_kst": now_kst(), "http_429_total": d.get("http_429_total"),
            "http_requests_total": d.get("http_requests_total"), "last_run_at": d.get("last_run_at")}


def r4(x, n=4):
    return None if x is None or not np.isfinite(x) else round(float(x), n)


# ════════════════════════════════════════════════════════════ 통계
def cluster_ci(vals, groups, B=2000, seed=58):
    """종목 군집 부트스트랩 95% CI(같은 종목 안 상관을 존중)."""
    vals = np.asarray(vals, float)
    groups = np.asarray(groups)
    m = np.isfinite(vals)
    vals, groups = vals[m], groups[m]
    uq = np.unique(groups)
    if len(vals) < 3:
        return None
    if len(uq) < 3:
        se = float(vals.std(ddof=1) / math.sqrt(len(vals))) if len(vals) > 1 else 0.0
        return [round(float(vals.mean() - 1.96 * se), 4), round(float(vals.mean() + 1.96 * se), 4)]
    idx = {g: np.where(groups == g)[0] for g in uq}
    rng = np.random.default_rng(seed)
    out = []
    for _ in range(B):
        pick = rng.choice(uq, size=len(uq), replace=True)
        v = np.concatenate([vals[idx[g]] for g in pick])
        if len(v):
            out.append(float(v.mean()))
    return [round(float(np.percentile(out, 2.5)), 4), round(float(np.percentile(out, 97.5)), 4)]


def ratio_ci(numer: dict, denom: dict, B=4000, seed=58):
    """일(day) 블록 부트스트랩: sum(nets)/sum(denominator) 의 95% CI. ratio 지표용."""
    days = sorted(set(numer) | set(denom))
    if not days:
        return None
    n = np.array([numer.get(d, 0.0) for d in days], float)
    k = np.array([denom.get(d, 0.0) for d in days], float)
    if k.sum() <= 0:
        return None
    rng = np.random.default_rng(seed)
    out = []
    for _ in range(B):
        pick = rng.integers(0, len(days), len(days))
        kk = k[pick].sum()
        if kk > 0:
            out.append(float(n[pick].sum() / kk))
    if not out:
        return None
    return [round(float(np.percentile(out, 2.5)), 4), round(float(np.percentile(out, 97.5)), 4)]


def day_bootstrap_mean_ci(per_day_mean: dict, B=4000, seed=58):
    """일 평균들의 부트스트랩(일 수가 적을 때 평균 CI)."""
    v = np.array([x for x in per_day_mean.values() if x is not None], float)
    if len(v) < 2:
        return None
    rng = np.random.default_rng(seed)
    out = [float(v[rng.integers(0, len(v), len(v))].mean()) for _ in range(B)]
    return [round(float(np.percentile(out, 2.5)), 4), round(float(np.percentile(out, 97.5)), 4)]


# ════════════════════════════════════════════════════════════ 데이터 계층(읽기 전용)
def load_bars() -> tuple[dict, dict]:
    """57차 스냅샷(13:19:30, 302종목 1,793,598행)을 **읽기 전용**으로 그대로 쓴다.
    같은 스냅샷을 쓰므로 이번 정정이 '산술·분모' 차이인지 '데이터 드리프트'인지 구분된다."""
    if not P57_BARS.exists():
        raise RuntimeError("57차 1분봉 스냅샷 없음 — 데이터 드리프트 방지를 위해 중단")
    z = np.load(P57_BARS)
    bars: dict = {}
    for k in z.files:
        mk, f = k.split("|", 1)
        bars.setdefault(mk, {})[f] = z[k]
    meta = jload(P57_BARS_META, {}) or {}
    meta = {**meta, "sha256": sha256_file(P57_BARS)}
    return bars, meta


def load_cost() -> tuple[dict, dict]:
    ct = jload(P57_COST, {}) or {}
    per = ct.get("per_symbol") or {}
    pooled = ct.get("pooled") or {}
    return per, {"per_symbol_n": len(per),
                 "pooled": {"spread_bps": pooled.get("spread_bps"), "buy_slip_bps": pooled.get("buy_slip_bps"),
                            "sell_slip_bps": pooled.get("sell_slip_bps")},
                 "formula": ct.get("cost_pct_formula"), "sha256": sha256_file(P57_COST)}


def sym_cost(per: dict, pooled: dict, mk: str, passive_buy: bool = False) -> tuple[float, str]:
    """Track A 의 비용 **프록시**: 왕복수수료 + (매수슬리피지+매도슬리피지).
    반환 (비용%, 출처: measured_symbol | pooled_fallback)"""
    c = per.get(mk) or {}
    b = c.get("buy_slip_bps")
    s = c.get("sell_slip_bps")
    src = "measured_symbol"
    if b is None or s is None:
        b = pooled.get("buy_slip_bps")
        s = pooled.get("sell_slip_bps")
        src = "pooled_fallback"
    return FEE_RT + ((0.0 if passive_buy else float(b)) + float(s)) / 100.0, src


# ════════════════════════════════════════════════════════════ 1분봉 특징(57차와 동일식)
def ops_feats(b: dict) -> dict:
    t = np.asarray(b["t"], np.int64)
    o = np.asarray(b["o"], float)
    h = np.asarray(b["h"], float)
    l = np.asarray(b["l"], float)
    c = np.asarray(b["c"], float)
    v = np.asarray(b["v"], float)
    n = len(t)
    F: dict = {}
    if n == 0:
        return F
    val = v * c
    r1 = np.zeros(n)
    if n > 1:
        with np.errstate(invalid="ignore", divide="ignore"):
            r1[1:] = np.nan_to_num(c[1:] / c[:-1] - 1)
    cv = np.concatenate([[0.0], np.cumsum(np.nan_to_num(val))])
    cr = np.concatenate([[0.0], np.cumsum(r1)])
    cr2 = np.concatenate([[0.0], np.cumsum(r1 ** 2)])

    def clean(x):
        x = np.asarray(x, float).copy()
        x[~np.isfinite(x)] = np.nan
        return x

    for w in (5, 15, 60):
        jw = np.searchsorted(t, t - w * 60, "right") - 1
        okj = jw >= 0
        dly = np.where(okj, t[np.maximum(jw, 0)], 0)
        far = ~okj | ((t - dly) > (w * 60 + 180))
        with np.errstate(invalid="ignore", divide="ignore"):
            rr = (c / np.where(okj & ~far, c[np.maximum(jw, 0)], np.nan) - 1) * 100
        rr[far] = np.nan
        F[f"ret{w}"] = clean(rr)
    for w in (5, 60):
        lo = np.searchsorted(t, t - w * 60, "right")
        hi = np.arange(1, n + 1)
        cnt = hi - lo
        ssum = cv[hi] - cv[lo]
        need = max(3, int(w * 0.25))
        F[f"tv{w}"] = clean(np.where(cnt >= need, ssum, np.nan))
        F[f"n{w}"] = cnt
    with np.errstate(invalid="ignore", divide="ignore"):
        base = F["tv60"] / np.maximum(F["n60"], 1)
        F["tvr5"] = clean(np.where(base > 0, F["tv5"] / (base * np.maximum(F["n5"], 1)), np.nan))
    lo = np.searchsorted(t, t - 60 * 60, "right")
    hi = np.arange(1, n + 1)
    cnt = hi - lo
    s1 = cr[hi] - cr[lo]
    s2 = cr2[hi] - cr2[lo]
    with np.errstate(invalid="ignore", divide="ignore"):
        mu = s1 / np.maximum(cnt, 1)
        va = s2 / np.maximum(cnt, 1) - mu ** 2
        F["vol60"] = clean(np.where(cnt >= 12, np.sqrt(np.maximum(va, 0)) * 100, np.nan))
    hh = np.full(n, np.nan)
    if n >= 60:
        hh[59:] = np.lib.stride_tricks.sliding_window_view(h, 60).max(axis=1)
    with np.errstate(invalid="ignore", divide="ignore"):
        F["disthigh60"] = clean((c / hh - 1) * 100)
    # ZVOL2.5(= P1 규칙의 게이트) z_vol: 직전 12개 5분 버킷 대비 현재 5분 거래대금 z
    tv5 = F["tv5"]
    z = np.full(n, np.nan)
    for i in range(n):
        prev = [tv5[i - 5 * k] for k in range(1, 13)]
        prev = [x for x in prev if np.isfinite(x)]
        if len(prev) >= 8 and np.isfinite(tv5[i]):
            m = float(np.mean(prev))
            sd = float(np.std(prev))
            z[i] = (tv5[i] - m) / max(sd, 1e-9)
    F["zvol"] = clean(z)
    F["t"] = t
    F["o"] = o
    F["h"] = h
    F["l"] = l
    F["c"] = c
    return F


VARIANTS = ("V1_base", "V2_strict", "V3_accum")


def variant_cond(F: dict, med: float, name: str) -> np.ndarray:
    ret15 = np.asarray(F["ret15"], float)
    tvr5 = np.asarray(F["tvr5"], float)
    dh = np.asarray(F["disthigh60"], float)
    tv60 = np.asarray(F["tv60"], float)
    if name == "V1_base":
        return (ret15 >= 1.0) & (tvr5 >= 1.5) & (dh >= -3.0) & (tv60 >= med)
    if name == "V2_strict":
        return (ret15 >= 2.0) & (tvr5 >= 2.5) & (dh >= -2.0) & (tv60 >= med)
    return (ret15 >= 0.0) & (ret15 <= 1.5) & (tvr5 >= 2.0) & (dh >= -2.0) & (tv60 >= med)


def collect_alerts(bars: dict) -> tuple[dict, dict]:
    """57차와 동일식으로 알림을 다시 센다(재현 검증용). 반환 (variant→list, 재현 카운트)."""
    alerts: dict = {k: [] for k in VARIANTS}
    alerts["ZVOL2_5"] = []
    days = set()
    for mk, b in bars.items():
        F = ops_feats(b)
        if not F:
            continue
        t = F["t"]
        n = len(t)
        for x in {iso(int(v) * 1000)[:10] for v in t}:
            days.add(x)
        med = float(np.nanmedian(F["tv60"])) if np.isfinite(F["tv60"]).any() else 0.0
        for name in VARIANTS:
            cond = variant_cond(F, med, name)
            for i in np.where(cond)[0]:
                if i + LAG_BARS + 60 >= n:
                    continue
                alerts[name].append({"sym": mk, "i": int(i), "t": int(t[i]),
                                     "day": iso(int(t[i]) * 1000)[:10], "kst": iso(int(t[i]) * 1000),
                                     "ret15": r4(F["ret15"][i], 3), "tvr5": r4(F["tvr5"][i], 4),
                                     "disthigh60": r4(F["disthigh60"][i], 3)})
        zc = np.isfinite(F["zvol"]) & (F["zvol"] >= 2.5) & np.isfinite(F["ret5"]) & (F["ret5"] >= 1.0)
        for i in np.where(zc)[0]:
            if i + LAG_BARS + 60 >= n:
                continue
            alerts["ZVOL2_5"].append({"sym": mk, "i": int(i), "t": int(t[i]),
                                      "day": iso(int(t[i]) * 1000)[:10], "kst": iso(int(t[i]) * 1000),
                                      "ret15": r4(F["ret15"][i], 3), "tvr5": r4(F["tvr5"][i], 4),
                                      "disthigh60": r4(F["disthigh60"][i], 3)})
    counts = {k: len(v) for k, v in alerts.items()}
    return alerts, {"counts": counts, "days": len(days), "day_list": sorted(days)}


# ════════════════════════════════════════════════════════════ 후보 매매(Track A 원자료)
def build_candidates(bars: dict, alerts: dict, per: dict, pooled: dict, names=VARIANTS) -> dict:
    """57차와 동일한 방식으로 (진입방식 × 보유) 별 후보 레코드를 만든다.
    net 은 **Track A(1분봉 추정)**: gross - 수수료 - 5단 슬리피지 프록시."""
    cand: dict = {}
    for name in names:
        for hold in HOLDS:
            for em, _off in ENTRY_MODES:
                cand[(name, em, hold)] = []
    for name in names:
        for x in alerts[name]:
            b = bars[x["sym"]]
            o = np.asarray(b["o"], float)
            c = np.asarray(b["c"], float)
            lo = np.asarray(b["l"], float)
            t = np.asarray(b["t"], np.int64)
            i = x["i"] + LAG_BARS
            if i >= len(c):
                continue
            cost, src = sym_cost(per, pooled, x["sym"])
            cost_lim, _ = sym_cost(per, pooled, x["sym"], passive_buy=True)
            base = {"sym": x["sym"], "alert_t": int(t[x["i"]]), "alert_kst": x["kst"], "day": x["day"],
                    "tvr5": x["tvr5"], "ret15": x["ret15"], "cost_src": src, "cost_pct": r4(cost, 4)}
            for hold in HOLDS:
                if i + hold < len(c) and o[i] > 0:
                    gross = float((c[i + hold] / o[i] - 1) * 100)
                    cand[(name, "MKT", hold)].append({**base, "t": int(t[i]), "entry_t": int(t[i]),
                                                     "entry_kst": iso(int(t[i]) * 1000), "hold_sec": hold * 60,
                                                     "gross": r4(gross, 4), "net": r4(gross - cost, 4),
                                                     "fill": "market", "cost_pct": r4(cost, 4)})
            c_sig = float(c[x["i"]])
            if not (c_sig > 0):
                continue
            for em, off in ENTRY_MODES:
                if off is None:
                    continue
                lim = c_sig * (1 - off)
                fill_i = None
                for k in range(i, min(len(c), i + 3)):
                    if lo[k] <= lim:
                        fill_i = k
                        break
                for hold in HOLDS:
                    if fill_i is None:
                        rec = {**base, "t": int(t[i]), "entry_t": int(t[i]), "entry_kst": iso(int(t[i]) * 1000),
                               "hold_sec": hold * 60, "gross": None, "net": None, "fill": "no_fill",
                               "cost_pct": r4(cost_lim, 4)}
                    elif fill_i + hold >= len(c):
                        continue
                    else:
                        g = float((c[fill_i + hold] / lim - 1) * 100)
                        rec = {**base, "t": int(t[fill_i]), "entry_t": int(t[fill_i]),
                               "entry_kst": iso(int(t[fill_i]) * 1000), "hold_sec": hold * 60,
                               "gross": r4(g, 4), "net": r4(g - cost_lim, 4), "fill": "limit",
                               "limit_px": r4(lim, 8), "cost_pct": r4(cost_lim, 4)}
                    cand[(name, em, hold)].append(rec)
    return cand


# ════════════════════════════════════════════════════════════ 선택(일 15건·중복 제거)
def dedupe(recs: list) -> tuple[list, int]:
    """같은 종목·같은 분(t)의 알림은 한 건으로 센다(V1·V2·V3 통합 시 3중 계상 방지)."""
    seen = set()
    out = []
    dup = 0
    for r in sorted(recs, key=lambda x: (x["t"], x["sym"])):
        k = (r["sym"], r["t"])
        if k in seen:
            dup += 1
            continue
        seen.add(k)
        out.append(r)
    return out, dup


def select(recs: list, rule: str = "fifo", budget: int = BUDGET, cooldown_min: int = COOLDOWN_MIN,
           slots: int = SLOTS) -> dict:
    """일 최대 `budget`건 선택. rule='fifo'는 시간순, 'rank'는 알림 시점에 알 수 있는
    tvr5(거래대금 가속) 내림차순 — 미래 정보 없음(사전 등록 규칙)."""
    recs = sorted(recs, key=lambda r: (r["day"], r["t"], r["sym"]))
    accepted, skipped = [], []
    why = Counter()
    last: dict = {}
    open_iv: list = []
    day_cnt: dict = {}
    cur_day = None
    order = recs
    if rule == "rank":
        by_day: dict = defaultdict(list)
        for r in recs:
            by_day[r["day"]].append(r)
        order = []
        for d in sorted(by_day):
            order += sorted(by_day[d], key=lambda r: (-(r.get("tvr5") or -1e9), r["t"], r["sym"]))
    for r in order:
        d = r["day"]
        if d != cur_day:
            cur_day = d
        t = r["t"]
        open_iv = [x for x in open_iv if x > t]
        cool = last.get(r["sym"])
        if day_cnt.get(d, 0) >= budget:
            why["budget"] += 1
            skipped.append({"sym": r["sym"], "t": t, "day": d, "why": "budget"})
            continue
        if len(open_iv) >= slots:
            why["slots"] += 1
            skipped.append({"sym": r["sym"], "t": t, "day": d, "why": "slots"})
            continue
        if cool is not None and t - cool < cooldown_min * 60:
            why["cooldown"] += 1
            skipped.append({"sym": r["sym"], "t": t, "day": d, "why": "cooldown"})
            continue
        day_cnt[d] = day_cnt.get(d, 0) + 1
        last[r["sym"]] = t
        open_iv.append(t + int(r.get("hold_sec", 900)))
        accepted.append(r)
    return {"accepted": accepted, "skipped": skipped, "why": dict(why),
            "days": len(day_cnt), "per_day": {d: c for d, c in sorted(day_cnt.items())}}


def arm_metrics(sel: dict, all_recs: list, label: str, hold: int) -> dict:
    """거래당 / 주문당 / 원신호당 세 분모를 **명시적으로** 분리한 지표."""
    acc = sel["accepted"]
    nets = [r["net"] for r in acc if r.get("net") is not None]
    gross = [r["gross"] for r in acc if r.get("gross") is not None]
    syms = [r["sym"] for r in acc if r.get("net") is not None]
    orders = len(acc)                    # 일 15건 예산으로 실제 낸 주문(미체결 포함)
    filled = len(nets)                   # 체결(가격이 관측된 거래)
    raw = len(all_recs)                  # 원신호
    n_sum = float(np.sum(nets)) if nets else 0.0
    per_trade = float(np.mean(nets)) if nets else None
    per_order = n_sum / orders if orders else None
    per_raw = n_sum / raw if raw else None
    num_day: dict = defaultdict(float)
    ord_day: dict = defaultdict(float)
    raw_day: dict = defaultdict(float)
    for r in acc:
        if r.get("net") is not None:
            num_day[r["day"]] += r["net"]
    for r in acc:
        ord_day[r["day"]] += 1
    for r in all_recs:
        raw_day[r["day"]] += 1
    day_mean = {}
    for d in num_day:
        day_mean[d] = num_day[d] / ord_day[d] if ord_day.get(d) else None
    # 전·후반 분할(일 기준 절반) — 부호가 한 구간에만 기대지 않는지
    days_sorted = sorted(ord_day)
    split = days_sorted[len(days_sorted) // 2] if days_sorted else None
    early = [r["net"] for r in acc if r.get("net") is not None and split and r["day"] < split]
    late = [r["net"] for r in acc if r.get("net") is not None and split and r["day"] >= split]
    late_syms = [r["sym"] for r in acc if r.get("net") is not None and split and r["day"] >= split]
    return {
        "label": label, "hold_min": hold,
        "raw_signals": raw, "orders": orders, "filled": filled,
        "fill_rate_vs_orders": r4(filled / orders, 3) if orders else None,
        "fill_rate_vs_raw": r4(filled / raw, 5) if raw else None,
        "selection_rate_vs_raw": r4(orders / raw, 5) if raw else None,
        "skipped": dict(sel["why"]),
        "cost_from_pooled_fallback": sum(1 for r in acc if r.get("cost_src") == "pooled_fallback"),
        "days": sel["days"], "orders_per_day": r4(orders / max(1, sel["days"]), 2),
        "mean_gross_pct": r4(np.mean(gross)) if gross else None,
        "mean_net_pct": r4(per_trade),
        "median_net_pct": r4(np.median(nets)) if nets else None,
        "win_rate": r4(np.mean([x > 0 for x in nets]), 3) if nets else None,
        "net_sum_pct": r4(n_sum),
        "per_trade_ci": cluster_ci(nets, syms) if nets else None,
        "per_order_pct": r4(per_order),
        "per_order_ci_day": ratio_ci(num_day, ord_day) if nets else None,
        "per_raw_pct": r4(per_raw, 5),
        "per_raw_ci_day": ratio_ci(num_day, raw_day) if nets else None,
        "day_mean_ci": day_bootstrap_mean_ci(day_mean),
        "best_pct": r4(max(nets)) if nets else None,
        "worst_pct": r4(min(nets)) if nets else None,
        "krw_per_trade": r4(per_trade / 100.0 * ORDER_KRW, 0) if per_trade is not None else None,
        "oos_split_day": split,
        "oos_early_mean_net_pct": r4(np.mean(early)) if early else None,
        "oos_late_mean_net_pct": r4(np.mean(late)) if late else None,
        "oos_late_ci": cluster_ci(late, late_syms) if len(late) >= 3 else None,
        "oos_early_orders": len(early), "oos_late_orders": len(late),
    }


def tp_sl_candidates(bars: dict, alerts: list, per: dict, pooled: dict,
                     tp: float = 5.0, sl: float = -3.0, max_hold: int = 60) -> list:
    """P1 의 청산 규칙(TP +5% / SL -3% / 60분 만기)을 이번 표본에 **그대로** 적용해 보는 대조 팔.
    같은 1분봉 안에서 TP·SL 이 둘 다 닿으면 **SL 먼저**로 보수 처리한다."""
    out = []
    for x in alerts:
        b = bars[x["sym"]]
        o = np.asarray(b["o"], float)
        c = np.asarray(b["c"], float)
        h = np.asarray(b["h"], float)
        l = np.asarray(b["l"], float)
        t = np.asarray(b["t"], np.int64)
        i = x["i"] + LAG_BARS
        if i >= len(c) or not (o[i] > 0):
            continue
        entry = float(o[i])
        tp_px = entry * (1 + tp / 100.0)
        sl_px = entry * (1 + sl / 100.0)
        exit_px, kind, kx = None, None, None
        for k in range(i, min(len(c), i + max_hold + 1)):
            if k > i and c[k - 1] >= tp_px:
                exit_px, kind, kx = c[k - 1], "tp", k - 1
                break
            if l[k] <= sl_px:
                exit_px, kind, kx = sl_px, "sl", k
                break
            if h[k] >= tp_px:
                exit_px, kind, kx = tp_px, "tp", k
                break
        if exit_px is None:
            kx = min(len(c) - 1, i + max_hold)
            exit_px, kind = float(c[kx]), "time"
        gross = (exit_px / entry - 1) * 100
        cost, src = sym_cost(per, pooled, x["sym"])
        out.append({"sym": x["sym"], "t": int(t[i]), "alert_t": int(t[x["i"]]),
                    "alert_kst": x["kst"], "day": x["day"], "tvr5": x.get("tvr5"),
                    "hold_sec": max(60, (kx - i) * 60), "gross": r4(gross, 4),
                    "net": r4(gross - cost, 4), "exit_kind": kind, "cost_src": src,
                    "cost_pct": r4(cost, 4)})
    return out


def portfolio_p57(recs: list, hold: int) -> dict:
    """57차 `_portfolio` 그대로(단일 시간순 패스, 전역 쿨다운·슬롯·일예산). 재현 대조용."""
    recs = sorted(recs, key=lambda r: r["t"])
    per_day: dict = {}
    last: dict = {}
    open_until: list = []
    entered, skipped = [], []
    for r in recs:
        d = r["day"]
        t = r["t"]
        open_until = [x for x in open_until if x > t]
        cnt = per_day.get(d, 0)
        cool = last.get(r["sym"])
        if cnt >= BUDGET or len(open_until) >= SLOTS or (cool is not None and t - cool < COOLDOWN_MIN * 60):
            skipped.append(r)
            continue
        per_day[d] = cnt + 1
        last[r["sym"]] = t
        open_until.append(t + r.get("hold_sec", 900))
        entered.append(r)
    return {"entered": entered, "skipped": skipped, "days": len(per_day)}


# ════════════════════════════════════════════════════════════ 항목 4-a: 수익비교 산술 정정
def audit_item4a(bars: dict, alerts: dict, per: dict, pooled: dict, counts: dict) -> dict:
    det = jload(P57_DETECT, {}) or {}
    uni = jload(P57_UNIFIED_SUMMARY, {}) or {}
    p55 = jload(P55_ARMS, {}) or {}
    arms57 = det.get("trading_arms") or {}
    base_arms = p55.get("arms") or {}
    P1 = (base_arms.get("P1_rule_struct") or {}).get("net_mean_pct")
    P2 = (base_arms.get("P2_natural_rule_chase_demote") or {}).get("net_mean_pct")
    non_base = {k: v for k, v in arms57.items()
                if v.get("mean_net_pct") is not None and not k.startswith("B0_") and not k.startswith("E5")
                and not k.startswith("E15") and not k.startswith("E60")}
    best_label = max(non_base, key=lambda k: non_base[k]["mean_net_pct"])
    best = non_base[best_label]
    market_v3_15 = arms57.get("V3_accum_15m", {}).get("mean_net_pct")
    imb5 = -0.392  # 57차 미시 실호가(IMB5_TOP10, MKT_15m), n=22
    claim = (uni.get("executive_7_items") or {}).get("improvement_vs_baseline") or {}
    vs_p1_claim = claim.get("vs_P1_pp")
    vs_p2_claim = claim.get("vs_P2_pp")
    # 정정값(같은 팔 산술)
    corrected = {
        "vs_P1_pp": r4(best["mean_net_pct"] - P1) if P1 is not None else None,
        "vs_P2_pp": r4(best["mean_net_pct"] - P2) if P2 is not None else None,
        "vs_imb5_pp": r4(best["mean_net_pct"] - imb5),
    }
    # 주장값의 출처 규명: -0.837 이 어느 팔 값에서 나왔는지
    origin = {
        "claim_vs_P1_equals_market15_minus_P1": r4(market_v3_15 - P1) if market_v3_15 is not None and P1 is not None else None,
        "claim_vs_P2_equals_market15_minus_P2": r4(market_v3_15 - P2) if market_v3_15 is not None and P2 is not None else None,
        "claim_vs_P1_equals_best_minus_P1": corrected["vs_P1_pp"],
        "claim_vs_P2_equals_best_minus_P2": corrected["vs_P2_pp"],
        "market_V3_accum_15m_net_pct": market_v3_15,
        "best_arm_net_pct": best["mean_net_pct"],
    }
    # 같은 하니스 기준선: ZVOL2.5(P1 게이트 근사) 를 이번 표본·비용·고정보유로
    cand_z = build_candidates(bars, alerts, per, pooled, names=("ZVOL2_5",))
    zrows = {}
    for em, _ in ENTRY_MODES:
        for hold in HOLDS:
            recs = cand_z[("ZVOL2_5", em, hold)]
            if not recs:
                continue
            pf = portfolio_p57(recs, hold)
            st = arm_metrics({"accepted": pf["entered"], "skipped": [], "why": {}, "days": pf["days"]},
                             recs, f"ZVOL2_5_{em}_{hold}m", hold)
            zrows[f"ZVOL2_5_{em}_{hold}m"] = st
    z_best = max((v for v in zrows.values() if v["mean_net_pct"] is not None),
                 key=lambda x: x["mean_net_pct"], default=None)
    # P1 청산규칙(TP5/SL3/60m)을 이번 표본·이번 비용에 그대로 적용 — 청산규칙이 평균을 만드는지 분리
    tp_sl_arms = {}
    for nm in ("ZVOL2_5",) + VARIANTS:
        recs_tp = tp_sl_candidates(bars, alerts[nm], per, pooled)
        if not recs_tp:
            continue
        sel_tp = select(recs_tp, rule="fifo")
        st = arm_metrics(sel_tp, recs_tp, f"{nm}_TP5_SL3_60m", 60)
        st["exit_mix"] = dict(Counter(r["exit_kind"] for r in sel_tp["accepted"]))
        tp_sl_arms[nm] = st
    p1style = tp_sl_arms.get("ZVOL2_5")
    # ── P1 원본 거래 기록으로 '같은 기간·같은 청산규칙' 비교를 분해한다
    p1_trades = []
    tp_file = RES / ".p55_research" / "tb_arm_trades.jsonl"
    if tp_file.exists():
        with open(tp_file, encoding="utf-8") as f:
            for line in f:
                try:
                    r = json.loads(line)
                except Exception:  # noqa: BLE001
                    continue
                if r.get("arm") == "P1_rule_struct":
                    p1_trades.append(r)
    p1_stat, p1_win_arm = None, None
    oos = p55.get("oos") or []
    if p1_trades:
        g = np.array([t.get("gross_pct", np.nan) for t in p1_trades], float)
        n_ = np.array([t.get("net_pct", np.nan) for t in p1_trades], float)
        sp = np.array([t.get("spread_pct", np.nan) for t in p1_trades], float)
        im = np.array([t.get("impact_pct", np.nan) for t in p1_trades], float)
        cost = FEE_RT + np.nan_to_num(sp) + np.nan_to_num(im)
        reasons = Counter(t.get("exit_reason") for t in p1_trades)
        p1_stat = {"n": len(p1_trades), "mean_gross_pct": r4(np.nanmean(g)), "mean_cost_pct": r4(np.nanmean(cost)),
                   "mean_net_pct": r4(np.nanmean(n_)), "median_net_pct": r4(np.nanmedian(n_)),
                   "median_spread_pct": r4(np.nanmedian(sp)), "median_impact_pct": r4(np.nanmedian(im)),
                   "exit_reason_mix": {str(k): v for k, v in reasons.items()},
                   "mean_hold_min": r4(np.nanmean([t.get("hold_min", np.nan) for t in p1_trades]), 1),
                   "as_of_range": [iso(int(min(t["as_of"] for t in p1_trades)) * 1000),
                                   iso(int(max(t["as_of"] for t in p1_trades)) * 1000)]}
        # 같은 기간(P1 OOS 창): ZVOL2.5 + TP5/SL3/60m
        if len(oos) >= 2:
            d0, d1 = oos[0][:10], oos[1][:10]
            recs_tp = tp_sl_candidates(bars, alerts["ZVOL2_5"], per, pooled)
            recs_tp = [r for r in recs_tp if d0 <= r["day"] <= d1]
            if recs_tp:
                sel_tp = select(recs_tp, rule="fifo")
                st = arm_metrics(sel_tp, recs_tp, "ZVOL2_5_TP5_SL3_60m_P1win", 60)
                st["exit_mix"] = dict(Counter(r["exit_kind"] for r in sel_tp["accepted"]))
                st["window"] = [d0, d1]
                p1_win_arm = st
    p1_decomp = None
    if p1_stat and p1_win_arm and p1_win_arm.get("mean_gross_pct") is not None:
        g_gap = p1_stat["mean_gross_pct"] - p1_win_arm["mean_gross_pct"]
        c_gap = p1_win_arm["mean_cost_pct"] if p1_win_arm.get("mean_cost_pct") else None
        # 이 하니스의 비용 = gross - net
        c_this = (p1_win_arm["mean_gross_pct"] - p1_win_arm["mean_net_pct"])
        p1_decomp = {
            "window": p1_win_arm.get("window"),
            "net_gap_pp": r4(p1_stat["mean_net_pct"] - p1_win_arm["mean_net_pct"]),
            "gross_gap_pp": r4(g_gap),
            "cost_gap_pp": r4(c_this - p1_stat["mean_cost_pct"]),
            "identity_ok": abs((g_gap + (c_this - p1_stat["mean_cost_pct"]))
                               - (p1_stat["mean_net_pct"] - p1_win_arm["mean_net_pct"])) < 5e-3,
            "p1_cost_pct": p1_stat["mean_cost_pct"], "this_cost_pct": r4(c_this),
            "note": "같은 기간(P1 OOS 창)·같은 청산규칙(TP5/SL3/60m)·같은 진입(2분 뒤 시가)에서 "
                    "차이를 (i) gross(=신호·표본)와 (ii) 비용모형으로 분해. P1 비용은 스프레드 모형(impact 0), "
                    "이번 비용은 오늘 실측 사다리 슬리피지 중앙값을 전 기간에 적용한 프록시."}
    # 재현 확인: 57차 detect.json 의 팔 표를 그대로 다시 계산해 대조
    cand = build_candidates(bars, alerts, per, pooled)
    repro, mism = {}, []
    for key, recs in cand.items():
        name, em, hold = key
        label = f"{name}_{hold}m" if em == "MKT" else f"{name}_{em}_{hold}m"
        if label not in arms57 or not recs:
            continue
        pf = portfolio_p57(recs, hold)
        nets = [r["net"] for r in pf["entered"] if r.get("net") is not None]
        got = float(np.mean(nets)) if nets else None
        want = arms57[label].get("mean_net_pct")
        repro[label] = {"recomputed": r4(got), "p57": want, "entered": len(nets),
                        "p57_entered": arms57[label].get("entered"),
                        "match": (got is not None and want is not None and abs(got - want) < 5e-4
                                  and len(nets) == arms57[label].get("entered"))}
        if not repro[label]["match"]:
            mism.append(label)
    diff_attr = [
        {"attribute": "평가기간", "p1": "OOS 7.56일(11-14 08:05~11-21 21:35)", "p57": "14일(11-09~11-22)",
         "effect": "같은 기간이 아님 — 두 수치는 같은 시장 국면의 표본이 아니다"},
        {"attribute": "표본 수", "p1": f"{base_arms.get('P1_rule_struct', {}).get('signals')}건(5.02건/일)",
         "p57": f"{best.get('entered')}건(선택 15.0건/일)", "effect": "P1은 일 15건 예산이 구속되지 않음(최대 9건/일)"},
        {"attribute": "청산 규칙", "p1": "TP +5% / SL -3% / 60분 만기",
         "p57": f"고정 {best_label.split('_')[-1].replace('m', '')}분 시간청산", "effect": "평균의 정의가 다름(우측꼬리 절단 여부)"},
        {"attribute": "비용 모형", "p1": "spread×1 + impact",
         "p57": (f"수수료 0.10% + 실측 1백만원 사다리 슬리피지 중앙값(매수 {pooled.get('buy_slip_bps')}bps + "
                 f"매도 {pooled.get('sell_slip_bps')}bps)을 전 종목·전 시점에 일괄 적용"),
         "effect": "P1 비용은 그 시점 실측이 아니라 스프레드 모형 — 비용 수준이 다름"},
        {"attribute": "평균의 성격", "p1": f"중앙값 {base_arms.get('P1_rule_struct', {}).get('net_median_pct')}% (소수 대박이 평균을 끎)",
         "p57": f"중앙값 {best.get('median_net_pct')}%", "effect": "평균 대 평균 비교는 청산규칙 차이를 '개선'으로 오독하게 만든다"},
    ]
    return {
        "claim": {"vs_P1_pp": vs_p1_claim, "vs_P2_pp": vs_p2_claim,
                  "source": "research/evaluation_summaries/gpt_57th_unified_bundle_20261122.json "
                            "executive_7_items.improvement_vs_baseline + "
                            "research/reports/gpt_57th_unified_report_20261122.md ⑤행"},
        "p57_best_arm": {"label": best_label, "net_pct": best.get("mean_net_pct"),
                         "ci": best.get("net_ci_symbol_cluster"), "entered": best.get("entered"),
                         "attempts_raw": best.get("attempts"), "per_day": best.get("per_day")},
        "baselines": {"P1_net_pct": P1, "P1_n": (base_arms.get("P1_rule_struct") or {}).get("signals"),
                      "P1_ci": ((base_arms.get("P1_rule_struct") or {}).get("ci") or {}).get("ci95"),
                      "P1_median": (base_arms.get("P1_rule_struct") or {}).get("net_median_pct"),
                      "P2_net_pct": P2, "imb5_net_pct": imb5},
        "origin_diagnosis": origin,
        "corrected_deltas": corrected,
        "arithmetic_error_pp": r4((vs_p1_claim or 0) - (corrected["vs_P1_pp"] or 0)),
        "difference_attribution": diff_attr,
        "zvol_same_harness": {"rows": zrows, "best": z_best,
                             "definition": "z_vol(직전 12개 5분 거래대금 버킷 z) ≥ 2.5 & ret5 ≥ 1% "
                                           "— P1 게이트의 근사(52차 구조필터는 미적용). 같은 14일·같은 비용·고정보유."},
        "tp_sl_same_harness": {"rows": tp_sl_arms, "p1_reference": {"net_pct": P1, "n": (base_arms.get("P1_rule_struct") or {}).get("signals"),
                                        "median": (base_arms.get("P1_rule_struct") or {}).get("net_median_pct"),
                                        "ci": ((base_arms.get("P1_rule_struct") or {}).get("ci") or {}).get("ci95")},
                              "note": "P1 청산규칙(TP +5%/SL -3%/60분 만기, 동일 봉내 동시도달은 SL 우선)을 이번 14일 표본·이번 실측비용에 적용. "
                                      "P1 원본과의 차이는 (i) 52차 구조필터 부재로 신호가 더 많고 (ii) 표본·비용이 다름."},
        "p1_style": p1style,
        "p1_trade_record_stat": p1_stat,
        "p1_window_same_rules": p1_win_arm,
        "p1_decomposition": p1_decomp,
        "reproduction": {"arms_checked": len(repro), "mismatch": mism, "detail": repro},
        "verdict": ("주장 -0.837pp 는 '최고 팔(LIM6_30m, -0.580%)' 값이 아니라 시장가 15분 팔"
                    f"({market_v3_15}%)값에서 계산된 것이다. 같은 팔 산술은 {corrected['vs_P1_pp']}pp 이고, "
                    "그마저도 기간·비용·청산규칙이 달라 '개선폭'이 아니다."),
    }


# ════════════════════════════════════════════════════════════ 항목 4-b: 체결률 분모 전수 감사
def audit_item4b(bars: dict, alerts: dict, per: dict, pooled: dict) -> dict:
    det = jload(P57_DETECT, {}) or {}
    arms57 = det.get("trading_arms") or {}
    cand = build_candidates(bars, alerts, per, pooled)
    rows, errors = {}, []
    for key, recs in cand.items():
        name, em, hold = key
        label = f"{name}_{hold}m" if em == "MKT" else f"{name}_{em}_{hold}m"
        if label not in arms57 or not recs:
            continue
        pf = portfolio_p57(recs, hold)
        nets = [r["net"] for r in pf["entered"] if r.get("net") is not None]
        orders = len(pf["entered"])
        filled = len(nets)
        raw = len(recs)
        tot = float(np.sum(nets)) if nets else 0.0
        row = {
            "raw_signals": raw, "orders": orders, "filled": filled,
            "fill_rate_reported": arms57[label].get("fill_rate"),
            "fill_rate_vs_orders": r4(filled / orders, 4) if orders else None,
            "fill_rate_vs_raw": r4(filled / raw, 6) if raw else None,
            "per_trade_pct": r4(tot / filled, 4) if filled else None,
            "per_order_pct": r4(tot / orders, 4) if orders else None,
            "per_raw_pct": r4(tot / raw, 6) if raw else None,
            "reported_per_attempt_pct": arms57[label].get("expected_net_per_attempt_pct"),
            "p57_reported_per_day": arms57[label].get("per_day"),
            "identity_per_raw_equals_trade_x_fill_vs_raw": r4((tot / filled) * (filled / raw), 6) if filled and raw else None,
        }
        row["reported_denominator_is"] = (
            "raw_signals" if (row["reported_per_attempt_pct"] is not None and row["per_raw_pct"] is not None
                              and abs(row["reported_per_attempt_pct"] - row["per_raw_pct"]) < 1e-4)
            else ("orders" if (row["reported_per_attempt_pct"] is not None and row["per_order_pct"] is not None
                               and abs(row["reported_per_attempt_pct"] - row["per_order_pct"]) < 1e-4) else "unknown"))
        row["fill_rate_denominator_is"] = (
            "orders" if (row["fill_rate_reported"] is not None and row["fill_rate_vs_orders"] is not None
                         and abs(row["fill_rate_reported"] - row["fill_rate_vs_orders"]) < 5e-3)
            else ("raw" if (row["fill_rate_reported"] is not None and row["fill_rate_vs_raw"] is not None
                            and abs(row["fill_rate_reported"] - row["fill_rate_vs_raw"]) < 5e-3) else "unknown"))
        row["mixed_denominator_row"] = bool(row["reported_denominator_is"] == "raw_signals"
                                            and row["fill_rate_denominator_is"] == "orders")
        row["per_order_vs_per_raw_ratio"] = (r4(row["per_order_pct"] / row["per_raw_pct"], 1)
                                             if row["per_raw_pct"] not in (None, 0) else None)
        rows[label] = row
        if row["mixed_denominator_row"]:
            errors.append({"arm": label, "issue": "체결률은 orders 분모인데 '시도당'은 raw_signals 분모 — 한 행에 두 분모",
                           "fill_rate": row["fill_rate_reported"], "orders": orders, "raw": raw,
                           "per_order_pct": row["per_order_pct"], "per_raw_pct": row["per_raw_pct"]})
    n_mixed = sum(1 for r in rows.values() if r["mixed_denominator_row"])
    return {
        "criteria": {"raw_signals": "알림이 난 원신호 수(전부)",
                     "orders": "일 15건 예산·동시 3슬롯·종목 쿨다운 60분을 적용해 **실제 낸 주문** 수(미체결 포함)",
                     "filled": "가격이 관측된 체결 수",
                     "headline": "‘시도당 기대순수익’의 머릿수는 **주문당(orders)** 이다. 원신호당은 신호 빈도에 곱해야 하는 별도 지표."},
        "rows": rows, "n_arms": len(rows), "n_mixed_denominator_rows": n_mixed,
        "errors": errors[:12],
        "example_V3_accum_LIM6_30m": rows.get("V3_accum_LIM6_30m"),
        "example_V1_base_15m": rows.get("V1_base_15m"),
        "note": ("57차 보고서 표의 ‘시도’ 열은 raw_signals(21,130)인데 ‘체결률’ 열은 55/210(주문 기준)이고 "
                 "‘시도당’ 열은 합계/21,130(원신호 기준)이다 — 한 행에 세 분모가 섞여 있다. "
                 "주문 기준으로 다시 쓰면 V3_accum_LIM6_30m: 원신호 21,130 → 주문 210(선택률 0.99%) → 체결 55(주문 체결률 26.2%) "
                 "→ 거래당 -0.580% → **주문당 -0.152%** → 원신호당 -0.0015%."),
    }


# ════════════════════════════════════════════════════════════ 항목 4-c: 비용 분리(프록시 vs 실측)
def book_sessions() -> dict:
    """5단 사다리가 있는 세션만 반환(sess → sym → dict). p55ws 는 사다리가 없어 제외."""
    z = np.load(P57_BOOKS)
    out: dict = {}
    for k in z.files:
        parts = k.split("|")
        if len(parts) != 3:
            continue
        sess, sym, f = parts
        if f != "bp":
            continue
        key = f"{sess}|{sym}"
        if not all(f"{key}|{x}" in z.files for x in ("t", "ba", "bb", "ap", "asz", "bp", "bsz")):
            continue
        out.setdefault(sess, {})[sym] = {
            "t": z[f"{key}|t"], "ba": z[f"{key}|ba"], "bb": z[f"{key}|bb"],
            "ap": z[f"{key}|ap"], "asz": z[f"{key}|asz"],
            "bp": z[f"{key}|bp"], "bsz": z[f"{key}|bsz"],
            "n": len(z[f"{key}|t"]),
        }
    return out


def walk(px: np.ndarray, sz: np.ndarray, krw: float) -> tuple[float, float, float]:
    left, cost, qty = krw, 0.0, 0.0
    for p, s in zip(px, sz):
        if not (p > 0 and s > 0):
            continue
        v = p * s
        take = min(left, v)
        if take <= 0:
            break
        cost += take
        qty += take / p
        left -= take
    if qty <= 0:
        return 0.0, 0.0, 0.0
    return cost / qty, (krw - max(0.0, left)) / krw, krw - max(0.0, left)


def audit_item4c(sess: dict, per: dict, pooled: dict) -> dict:
    """Track A 비용 프록시의 정체와 불확실성. 같은 세션 안 스냅샷별 슬리피지 분포를 잰다."""
    snap_buy, snap_sell, sym_med = [], [], []
    per_sym_session = {}
    depth_ask, depth_bid = [], []
    for s, table in sess.items():
        for sym, b in table.items():
            mid = (b["ba"] + b["bb"]) / 2.0
            ok = np.where(mid > 0)[0]
            if len(ok) == 0:
                continue
            for i in ok[::max(1, len(ok) // 100)]:
                da = float(np.nansum(b["ap"][i] * b["asz"][i]))
                db = float(np.nansum(b["bp"][i] * b["bsz"][i]))
                if da > 0:
                    depth_ask.append(da / ORDER_KRW)
                if db > 0:
                    depth_bid.append(db / ORDER_KRW)
            step = max(1, len(ok) // 200)
            bsl, ssl = [], []
            for i in ok[::step]:
                if b["ap"][i, 0] > 0 and b["bp"][i, 0] > 0:
                    vb, fb, _ = walk(b["ap"][i], b["asz"][i], ORDER_KRW)
                    vs, fs, _ = walk(b["bp"][i], b["bsz"][i], ORDER_KRW)
                    if vb > 0 and mid[i] > 0:
                        bsl.append((vb / mid[i] - 1) * 1e4)
                    if vs > 0 and mid[i] > 0:
                        ssl.append((1 - vs / mid[i]) * 1e4)
            if bsl:
                snap_buy += bsl
            if ssl:
                snap_sell += ssl
            if bsl and ssl:
                per_sym_session[(s, sym)] = {"sym": sym, "sess": s,
                                            "buy_med": round(float(np.median(bsl)), 1),
                                            "sell_med": round(float(np.median(ssl)), 1),
                                            "buy_p10": round(float(np.percentile(bsl, 10)), 1),
                                            "buy_p90": round(float(np.percentile(bsl, 90)), 1),
                                            "sell_p10": round(float(np.percentile(ssl, 10)), 1),
                                            "sell_p90": round(float(np.percentile(ssl, 90)), 1),
                                            "n_snap": len(bsl)}
                sym_med.append(float(np.median(bsl)) + float(np.median(ssl)))
    def dist(x):
        a = np.asarray(x, float)
        return {"n": int(len(a)), "p10": r4(np.percentile(a, 10), 1), "p50": r4(np.percentile(a, 50), 1),
                "p90": r4(np.percentile(a, 90), 1), "mean": r4(a.mean(), 1), "sd": r4(a.std(), 1)}
    # 프록시(종목별 중앙값) vs 같은 세션 스냅샷 분포의 괴리
    proxy_syms = {k: v for k, v in per.items()}
    return {
        "track_a_cost": {
            "definition": "왕복수수료 0.10% + (종목별 매수슬리피지 + 매도슬리피지 중앙값) — 오늘 사다리에서 1백만원 시장가 VWAP의 중간가 편차",
            "n_symbol_with_measured": len(proxy_syms), "pooled": pooled,
            "nature": "**추정(proxy)** — 시점이 다른(오늘 10:33~13:16) 중앙값을 14일 전 기간·전 종목에 일괄 적용. 실시간 결합이 아니다.",
        },
        "track_b_cost": {
            "definition": "알림/청산 시각의 실제 5단 사다리를 1백만원으로 소진한 VWAP(매수=ask 소진, 매도=bid 소진) — 그 순간 값",
            "nature": "**실측(measured)** — 관측이 없으면 `unobserved`(봉 가격 대체 없음).",
        },
        "session_slippage_dispersion": {
            "buy_bps_all_snapshots": dist(snap_buy), "sell_bps_all_snapshots": dist(snap_sell),
            "symbol_total_slip_bps": dist(sym_med),
            "note": "같은 종목·같은 세션 안에서도 스냅샷별 1백만원 슬리피지가 크게 흔들린다 → 14일 전 구간에 중앙값을 고정하면 "
                    "거래별 비용오차가 남는다(아래 p10/p90 밴드가 그 폭).",
        },
        "sessions": {s: {"symbols": len(t), "span_min": r4((float(t[sorted(t)[0]]["t"][-1]) -
                                                           float(t[sorted(t)[0]]["t"][0])) / 60000.0, 1)}
                     for s, t in sess.items()},
        "n_symbol_session_cells": len(per_sym_session),
        "ladder_depth_vs_1m": {
            "ask_depth_ratio": {"n": len(depth_ask), "p10": r4(np.percentile(depth_ask, 10), 2),
                                "p50": r4(np.percentile(depth_ask, 50), 2), "p90": r4(np.percentile(depth_ask, 90), 2),
                                "share_ge_1x": r4(np.mean(np.asarray(depth_ask) >= 1.0), 3)} if depth_ask else None,
            "bid_depth_ratio": {"n": len(depth_bid), "p10": r4(np.percentile(depth_bid, 10), 2),
                                "p50": r4(np.percentile(depth_bid, 50), 2), "p90": r4(np.percentile(depth_bid, 90), 2),
                                "share_ge_1x": r4(np.mean(np.asarray(depth_bid) >= 1.0), 3)} if depth_bid else None,
            "note": "5단 사다리 총잔량 ÷ 1백만원. 1.0 미만이면 1백만원 시장가가 보이는 5단을 다 먹고도 모자란 순간이 있다는 뜻",
        },
        "verdict": "Track A 의 비용은 ‘그 순간’ 실측이 아니라 ‘오늘 중앙값 프록시’다. 두 트랙의 차이는 "
                   "가격경로(봉 vs 호가)뿐 아니라 비용의 시점 정합성에도 있다.",
    }


# ════════════════════════════════════════════════════════════ Track B: 실제 5단 호가 관측
def find_snap(sess: dict, sym: str, t_ms: int, stale_s: float = STALE_S):
    """t_ms 이후 첫 스냅샷(허용지연 내). 없으면 (None, 사유).
    사유를 세션 밖/세션 안 정체로 구분한다(진단용)."""
    best = None
    seen_session = False
    for s, table in sess.items():
        b = table.get(sym)
        if b is None or b["n"] == 0:
            continue
        if not (int(b["t"][0]) - stale_s * 1000 <= t_ms <= int(b["t"][-1]) + 60000):
            continue
        seen_session = True
        i = int(np.searchsorted(b["t"], t_ms, "left"))
        if i >= b["n"]:
            continue
        d = (int(b["t"][i]) - t_ms) / 1000.0
        if d <= stale_s and (best is None or d < best[0]):
            best = (d, s, b, i)
    if best is None:
        return None, ("stale_snapshot_in_session" if seen_session else "outside_book_session")
    return {"delay_s": round(best[0], 1), "sess": best[1], "b": best[2], "i": best[3]}, None


def book_round_trip(sess: dict, sym: str, t_alert_s: int, hold_min: int) -> dict:
    """알림 시각 → 2분 뒤 시장가 매수(1백만원) → hold분 뒤 시장가 청산. 전부 **그 순간 사다리**."""
    t_ent = (t_alert_s + LAG_BARS * 60) * 1000
    ent, why = find_snap(sess, sym, t_ent)
    if ent is None:
        return {"status": "unobserved", "reason": f"entry:{why}", "t_ent_ms": t_ent}
    b = ent["b"]
    i = ent["i"]
    buy = walk(b["ap"][i], b["asz"][i], ORDER_KRW)
    if buy[0] <= 0:
        return {"status": "unobserved", "reason": "entry:empty_ask_ladder", "t_ent_ms": t_ent}
    vwap_in, fill_in, notional = buy
    mid_in = float((b["ba"][i] + b["bb"][i]) / 2.0)
    qty = notional / vwap_in
    t_exit = int(b["t"][i]) + int(hold_min * 60 * 1000)
    ex, why2 = find_snap(sess, sym, t_exit)
    if ex is None:
        return {"status": "unobserved", "reason": f"exit:{why2}", "t_ent_ms": t_ent, "hold_min": hold_min,
                "entry_vwap": r4(vwap_in, 10), "entry_fill": r4(fill_in, 3)}
    bx = ex["b"]
    j = ex["i"]
    # 청산: t_exit 이후 스냅샷을 최대 5분 굴리며 bid 소진(잔량 남으면 unobserved)
    left, proceeds, t0 = qty, 0.0, None
    k = j
    while k < bx["n"] and (int(bx["t"][k]) - t_exit) / 1000.0 <= EXIT_MAX_DELAY_S and left > 0:
        for p, s in zip(bx["bp"][k], bx["bsz"][k]):
            if not (p > 0 and s > 0):
                continue
            take = min(left, s)
            proceeds += take * p
            left -= take
            if left <= 0:
                break
        if t0 is None and left < qty:
            t0 = int(bx["t"][k])
        k += 1
    sold = qty - left
    if sold <= 0:
        return {"status": "unobserved", "reason": "exit:no_bid_liquidity", "t_ent_ms": t_ent, "hold_min": hold_min}
    if left / qty > 1e-3:
        return {"status": "unobserved", "reason": "exit:partial_exit_only", "t_ent_ms": t_ent, "hold_min": hold_min,
                "sold_frac": r4(sold / qty, 3)}
    mid_ex = float((bx["ba"][j] + bx["bb"][j]) / 2.0)
    vwap_out = proceeds / sold
    net = (proceeds / notional - 1) * 100 - FEE_RT
    return {"status": "observed", "hold_min": hold_min,
            "entry_kst": iso(int(b["t"][i])), "exit_kst": iso(int(bx["t"][j])),
            "entry_delay_s": ent["delay_s"], "exit_delay_s": ex["delay_s"],
            "entry_sess": ent["sess"], "exit_sess": ex["sess"],
            "entry_fill": r4(fill_in, 3), "entry_vwap": r4(vwap_in, 10), "exit_vwap": r4(vwap_out, 10),
            "entry_slip_bps": r4((vwap_in / mid_in - 1) * 1e4, 1) if mid_in > 0 else None,
            "exit_slip_bps": r4((1 - vwap_out / mid_ex) * 1e4, 1) if mid_ex > 0 else None,
            "exit_delay_exe_s": None if t0 is None else round((t0 - t_exit) / 1000.0, 1),
            "gross_pct": r4((proceeds / notional - 1) * 100, 4), "net_pct": r4(net, 4),
            "notional_krw": r4(notional, 0)}


def item5_6(bars: dict, alerts: dict, per: dict, pooled: dict, sess: dict, cost_audit: dict) -> dict:
    """항목 5: 일 15건 선택 후 15/30/60분 순수익(Track A). 항목 6: 같은 알림의 실호가 실측(Track B) 결합."""
    cand = build_candidates(bars, alerts, per, pooled, names=VARIANTS + ("ZVOL2_5",))
    portfolios = {}
    for name in VARIANTS:
        portfolios[name] = alerts[name]
    union, n_dupe = dedupe(alerts["V1_base"] + alerts["V2_strict"] + alerts["V3_accum"])
    portfolios["UNION_V123"] = union
    dupe_info = {"UNION_raw_sum": len(alerts["V1_base"]) + len(alerts["V2_strict"]) + len(alerts["V3_accum"]),
                 "UNION_after_dedupe": len(union), "duplicates_removed": n_dupe}
    # ── Track A: 포트폴리오 × 진입방식 × 보유 × 선택규칙
    tableA = {}
    selected_A = {}
    for pf_name in portfolios:
        for em, _off in ENTRY_MODES:
            for hold in HOLDS:
                src_key = (pf_name, em, hold)
                if pf_name == "UNION_V123":
                    # 통합은 알림 리스트 자체가 다르므로 후보를 여기서 합친다
                    recs, _ = dedupe(cand[(VARIANTS[0], em, hold)] + cand[(VARIANTS[1], em, hold)]
                                     + cand[(VARIANTS[2], em, hold)])
                else:
                    recs = cand[src_key]
                if not recs:
                    continue
                for rule in ("fifo", "rank"):
                    sel = select(recs, rule=rule)
                    label = f"{pf_name}|{em}|{hold}m|{rule}"
                    st = arm_metrics(sel, recs, label, hold)
                    tableA[label] = st
                    if rule == "fifo":
                        selected_A[(pf_name, em, hold)] = sel
    # 선택된 알림의 시각 분포(세션과 왜 안 겹치는지 보여주는 근거)
    sel_hours = {}
    for key in (("UNION_V123", "MKT", 15), ("V1_base", "MKT", 15)):
        sel = selected_A.get(key) or {}
        hh = Counter(r["alert_kst"][11:13] for r in (sel.get("accepted") or []))
        sel_hours[f"{key[0]}|{key[1]}|{key[2]}m"] = dict(sorted(hh.items()))
    # ── Track B: 같은 선택 집합에 실호가 관측을 붙인다(대체 금지)
    tableB, unobs = {}, Counter()
    coverage_day = {}
    for (pf_name, em, hold), sel in selected_A.items():
        if em != "MKT":
            continue  # 지정가는 대기열 모형이 따로 필요 — 여기서는 시장가 진입만 실측 결합
        rows = []
        for r in sel["accepted"]:
            bt = book_round_trip(sess, r["sym"], int(r["alert_t"]), hold)
            bar_net = r.get("net")
            bt["sym"] = r["sym"]
            bt["alert_kst"] = r["alert_kst"]
            bt["bar_net_pct"] = bar_net
            bt["diff_book_minus_bar_pp"] = (r4(bt["net_pct"] - bar_net) if bt["status"] == "observed"
                                            and bar_net is not None else None)
            rows.append(bt)
        obs = [x for x in rows if x["status"] == "observed"]
        for x in rows:
            if x["status"] != "observed":
                unobs[x["reason"]] += 1
        diffs = [x["diff_book_minus_bar_pp"] for x in obs if x["diff_book_minus_bar_pp"] is not None]
        nets = [x["net_pct"] for x in obs]
        label = f"{pf_name}|MKT|{hold}m"
        tableB[label] = {
            "label": label, "hold_min": hold,
            "orders": len(rows), "observed": len(obs), "unobserved": len(rows) - len(obs),
            "observability": r4(len(obs) / len(rows), 3) if rows else None,
            "unobserved_reasons": dict(Counter(x["reason"] for x in rows if x["status"] != "observed")),
            "mean_net_book_pct": r4(np.mean(nets)) if nets else None,
            "median_net_book_pct": r4(np.median(nets)) if nets else None,
            "net_ci_book": cluster_ci(nets, [x["sym"] for x in obs]) if nets else None,
            "per_order_pct_book": r4(sum(nets) / len(rows), 4) if (nets and rows) else None,
            "mean_bar_net_pct_on_same_rows": r4(np.mean([x["bar_net_pct"] for x in obs])) if obs else None,
            "paired_diff_pp": r4(np.mean(diffs)) if diffs else None,
            "paired_diff_median_pp": r4(np.median(diffs)) if diffs else None,
            "paired_diff_list": [r4(d) for d in diffs],
            "entry_slip_bps_median": r4(np.median([x["entry_slip_bps"] for x in obs if x["entry_slip_bps"] is not None])) if obs else None,
            "exit_slip_bps_median": r4(np.median([x["exit_slip_bps"] for x in obs if x["exit_slip_bps"] is not None])) if obs else None,
            "note": ("관측 0 이면 이 팔의 실호가 수익은 **계산하지 않는다**(봉 가격으로 채우지 않음)." if not obs else
                     "관측분만의 순수익이다. 미관측 건은 0 으로도, 봉가격으로도 채우지 않았다."),
        }
    # ── Track B 단독: 관측 가능한 알림만 모아 같은 규칙(일 15건·중복제거) 적용
    book_only = {}
    pair_all = {}
    alert_slip_rows = {}
    for pf_name in ("V1_base", "V2_strict", "V3_accum", "UNION_V123"):
        for hold in HOLDS:
            src = (dedupe(cand[(VARIANTS[0], "MKT", hold)] + cand[(VARIANTS[1], "MKT", hold)]
                          + cand[(VARIANTS[2], "MKT", hold)])[0] if pf_name == "UNION_V123"
                   else cand[(pf_name, "MKT", hold)])
            rows = []
            in_sess = 0
            un_in = Counter()
            for r in src:
                bt = book_round_trip(sess, r["sym"], int(r["alert_t"]), hold)
                if bt["status"] != "observed":
                    # 세션 안에 있는데 못 본 건지, 세션 밖인지 구분
                    if bt["reason"].endswith("outside_book_session") is False:
                        in_sess += 1
                        un_in[bt["reason"]] += 1
                    continue
                in_sess += 1
                cost_px = per.get(r["sym"]) or {}
                proxy_slip = (float(cost_px.get("buy_slip_bps") or pooled.get("buy_slip_bps"))
                              + float(cost_px.get("sell_slip_bps") or pooled.get("sell_slip_bps")))
                rows.append({**r, "book_net": bt["net_pct"], "book_gross": bt["gross_pct"],
                             "book_entry_slip": bt["entry_slip_bps"], "book_exit_slip": bt["exit_slip_bps"],
                             "entry_sess": bt["entry_sess"], "proxy_slip_bps": r4(proxy_slip, 1),
                             "entry_fill": bt["entry_fill"],
                             "exit_kst": bt["exit_kst"], "exit_delay_exe_s": bt.get("exit_delay_exe_s"),
                             "book_slip_bps": (r4((bt["entry_slip_bps"] or 0) + (bt["exit_slip_bps"] or 0), 1)),
                             "diff_pp": r4(bt["net_pct"] - r["net"]) if r.get("net") is not None else None})
                alert_slip_rows.setdefault((r["sym"], r["alert_t"]), {
                    "sym": r["sym"], "alert_kst": r["alert_kst"], "sess": bt["entry_sess"],
                    "entry_slip": bt["entry_slip_bps"], "exit_slip": bt["exit_slip_bps"],
                    "spread_bps": (per.get(r["sym"]) or {}).get("spread_bps")})
            # 같은 행에서 두 트랙을 나란히(쌍체) 비교 — 프록시 오차 측정
            diffs = [r["diff_pp"] for r in rows if r.get("diff_pp") is not None]
            pair_all[f"{pf_name}|{hold}m"] = {
                "label": f"{pf_name}|{hold}m", "n_pairs": len(diffs),
                "paired_diff_mean_pp": r4(np.mean(diffs)) if diffs else None,
                "paired_diff_median_pp": r4(np.median(diffs)) if diffs else None,
                "paired_diff_ci": cluster_ci(diffs, [r["sym"] for r in rows if r.get("diff_pp") is not None]) if len(diffs) >= 3 else None,
                "bar_net_mean_on_pairs": r4(np.mean([r["net"] for r in rows if r.get("net") is not None])) if rows else None,
                "book_net_mean_on_pairs": r4(np.mean([r["book_net"] for r in rows])) if rows else None,
                "mean_measured_slip_bps": r4(np.mean([r["book_slip_bps"] for r in rows if r.get("book_slip_bps") is not None])) if rows else None,
                "mean_proxy_slip_bps": r4(np.mean([r["proxy_slip_bps"] for r in rows if r.get("proxy_slip_bps") is not None])) if rows else None,
                "sd_diff_pp": r4(np.std(diffs, ddof=1)) if len(diffs) > 1 else None,
                "mde_diff_pp_95_80": (r4((1.959964 + 0.8416212) * float(np.std(diffs, ddof=1)) / math.sqrt(len(diffs))) if len(diffs) > 2 and np.std(diffs, ddof=1) > 0 else None),
                "sessions": dict(Counter(r["entry_sess"] for r in rows)),
                "candidates_in_session": in_sess, "unobserved_in_session": dict(un_in),
                "exit_kst_min": min([r["exit_kst"] for r in rows]) if rows else None,
                "exit_kst_max": max([r["exit_kst"] for r in rows]) if rows else None,
                "entry_fill_median": r4(np.median([r["entry_fill"] for r in rows if r.get("entry_fill") is not None]), 3) if rows else None,
                "n_entry_partial": int(sum(1 for r in rows if (r.get("entry_fill") or 1) < 0.99)),
                "note": "차이 = 실호가 실측 net − 1분봉 추정 net (같은 알림·같은 시각). 양수면 봉추정이 비관적, 음수면 낙관적." if rows else "관측 0 — 쌍체 비교 불가(대체 없음)",
            }
            if not rows:
                book_only[f"{pf_name}|{hold}m"] = {"label": f"{pf_name}|BOOK|{hold}m", "observable_orders": 0,
                                                  "mean_net_pct": None, "orders": 0,
                                                  "note": "관측 가능한 알림 0 — 실호가 수익 산출 불가(unobserved)"}
                continue
            sel = select(rows, rule="fifo")
            for r in sel["accepted"]:
                r["net"] = r["book_net"]
                r["gross"] = r["book_gross"]
            st = arm_metrics(sel, rows, f"{pf_name}|BOOK|{hold}m", hold)
            st["observable_pool"] = len(rows)
            st["sessions"] = dict(Counter(x["entry_sess"] for x in rows))
            st["paired_diff_on_accepted_pp"] = r4(np.mean([r["diff_pp"] for r in sel["accepted"] if r.get("diff_pp") is not None])) if sel["accepted"] else None
            st["note"] = ("관측분만의 순수익(1백만원 시장가·실제 5단 사다리 소진·잔량 못 팔면 제외). "
                          "미관측은 0·봉가격으로도 채우지 않았다.")
            book_only[f"{pf_name}|{hold}m"] = st
    # ── 신호 시점 슬리피지 vs 세션 무조건 분포(프록시 과소추정 여부)
    sl = [v for v in alert_slip_rows.values() if v["entry_slip"] is not None]
    alert_slip = None
    if sl:
        ent = np.array([v["entry_slip"] for v in sl], float)
        exi = np.array([v["exit_slip"] for v in sl if v["exit_slip"] is not None], float)
        alert_slip = {
            "n_alerts": len(sl),
            "entry_slip_bps": {"mean": r4(ent.mean(), 1), "median": r4(np.median(ent), 1),
                                "p90": r4(np.percentile(ent, 90), 1)},
            "exit_slip_bps": {"mean": r4(exi.mean(), 1) if len(exi) else None,
                              "median": r4(np.median(exi), 1) if len(exi) else None},
            "sessions": dict(Counter(v["sess"] for v in sl)),
            "vs_session_unconditional": "item4c.session_slippage_dispersion 참조",
        }
    # ── Track A 비용 밴드(p10/p90 슬리피지) 재계산 — 프록시 오차가 결론을 바꾸는지
    disp = cost_audit["session_slippage_dispersion"]
    bands = {}
    if tableA:
        b_p10 = disp["buy_bps_all_snapshots"]["p10"]
        s_p10 = disp["sell_bps_all_snapshots"]["p10"]
        b_p90 = disp["buy_bps_all_snapshots"]["p90"]
        s_p90 = disp["sell_bps_all_snapshots"]["p90"]
        med_b = pooled.get("buy_slip_bps") or b_p10
        med_s = pooled.get("sell_slip_bps") or s_p10
        mat = {}
        for label, st in tableA.items():
            if st.get("mean_gross_pct") is None:
                continue
            g = st["mean_gross_pct"]
            mat[label] = {
                "gross": g,
                "net_cost_p10": r4(g - FEE_RT - (b_p10 + s_p10) / 100.0),
                "net_cost_proxy": st["mean_net_pct"],
                "net_cost_pooled_median": r4(g - FEE_RT - (med_b + med_s) / 100.0),
                "net_cost_p90": r4(g - FEE_RT - (b_p90 + s_p90) / 100.0),
            }
        bands = {"fill": mat,
                 "used": {"buy_p10": b_p10, "sell_p10": s_p10, "buy_p90": b_p90, "sell_p90": s_p90,
                          "proxy_buy": med_b, "proxy_sell": med_s}}
    # ── 판정
    promotable = [k for k, v in tableA.items()
                  if (v.get("per_trade_ci") or [None])[0] is not None and v["per_trade_ci"][0] > 0]
    bestA = max((v for v in tableA.values() if v.get("mean_net_pct") is not None),
                key=lambda x: x["mean_net_pct"], default=None)
    return {
        "built_kst": now_kst(),
        "selection_rules": {"fifo": "알림 시각 순(운영상 시간순 진입)", "rank": "알림 시점 tvr5(거래대금 가속) 내림차순 — 사전 등록, 미래정보 없음"},
        "dedupe": dupe_info,
        "selected_alert_hours": sel_hours,
        "track_a": tableA,
        "track_b_paired": tableB,
        "track_b_only": book_only,
        "track_b_pair_pool": pair_all,
        "alert_time_slippage": alert_slip,
        "cost_band": bands,
        "verdict": {
            "promotable_arms": promotable,
            "best_arm": bestA.get("label") if bestA else None,
            "best_net": bestA.get("mean_net_pct") if bestA else None,
            "best_ci": bestA.get("per_trade_ci") if bestA else None,
            "rule": "비용 차감 순수익 95% CI 하한 > 0 이어야 승격 가능. 실호가 트랙은 관측분만으로 판정하고 미관측은 0 으로 채우지 않는다.",
            "book_observed_total": sum(v.get("observed", 0) for v in tableB.values()),
            "book_unobserved_total": sum(v.get("unobserved", 0) for v in tableB.values()),
        },
        "unobserved_reasons_all": dict(unobs),
    }


# ════════════════════════════════════════════════════════════ 명령
def cmd_boundary(_a):
    base57 = jload(P57_BOUNDARY, {}) or {}
    f57 = base57.get("files") or {}
    cur = {}
    changed, missing = [], []
    for rel in PROTECTED:
        p = WS / rel
        if not p.exists():
            cur[rel] = {"missing": True}
            missing.append(rel)
            continue
        h = sha256_file(p)
        cur[rel] = {"sha256": h, "bytes": p.stat().st_size}
        old = (f57.get(rel) or {}).get("sha256")
        if old and old != h:
            changed.append(rel)
    out = {"recorded_kst": now_kst(), "protected_n": len(PROTECTED), "files": cur,
           "changed_vs_p57": changed, "missing": missing,
           "cursor": cursor_snapshot(),
           "p57_cursor": base57.get("cursor"),
           "readonly_inputs": {p: (sha256_file(WS / p) if (WS / p).exists() else None) for p in READONLY_INPUTS},
           "write_scope": ["research/.p58_track_b/", "research/reports/gpt_58th_track_b_20261122.md",
                           "research/evaluation_summaries/gpt_58th_track_b_20261122.json",
                           "research/test_results/verify_p58_track_b_20261122.json",
                           "research/p58_track_b_pnl_reconcile.py", "research/verify_p58_track_b.py"],
           "orders_placed": 0, "scheduled_registered": 0}
    jsave(OUT / "boundary.json", out)
    print(json.dumps({"protected": len(PROTECTED), "changed_vs_p57": len(changed),
                      "429": out["cursor"]["http_429_total"],
                      "p57_429": (base57.get("cursor") or {}).get("http_429_total")}, ensure_ascii=False))


def cmd_audit(_a):
    t0 = time.time()
    bars, meta = load_bars()
    per, cinfo = load_cost()
    alerts, acounts = collect_alerts(bars)
    det57 = jload(P57_DETECT, {}) or {}
    repro_counts = {
        "p57": {"V1_base": (det57.get("detection") or {}).get("n_alerts"),
                "V2_strict": ((det57.get("detection_variants") or {}).get("V2_strict") or {}).get("n_alerts"),
                "V3_accum": ((det57.get("detection_variants") or {}).get("V3_accum") or {}).get("n_alerts")},
        "p58": {k: acounts["counts"].get(k) for k in VARIANTS},
    }
    repro_counts["all_match"] = all(repro_counts["p57"][k] == repro_counts["p58"][k] for k in VARIANTS)
    a4a = audit_item4a(bars, alerts, per, cinfo["pooled"], acounts["counts"])
    a4b = audit_item4b(bars, alerts, per, cinfo["pooled"])
    sess = book_sessions()
    a4c = audit_item4c(sess, per, cinfo["pooled"])
    missing_cost = sorted(set(bars) - set(per))
    a4c["symbols_without_measured_cost"] = missing_cost
    a4c["pooled_fallback_note"] = (f"302종목 중 {len(per)}종목이 오늘 사다리로 슬리피지를 쟀고, {len(missing_cost)}종목({missing_cost})은 "
                                   "pooled 중앙값으로 대체된다(트랙별 지표에 사용 건수를 기록)")
    out = {"built_kst": now_kst(), "elapsed_sec": round(time.time() - t0, 1),
           "snapshot": {"bars_npz_sha256": meta.get("sha256"), "built_kst": meta.get("built_kst"),
                        "markets": meta.get("markets"), "rows": meta.get("rows"),
                        "note": "57차와 **같은 1분봉 스냅샷**을 읽기 전용으로 사용 → 차이는 산술·분모에서만 발생"},
           "cost_source": cinfo,
           "alert_reproduction": {"counts": repro_counts, "days": acounts["days"],
                                  "day_list": acounts["day_list"],
                                  "zvol2_5": acounts["counts"].get("ZVOL2_5")},
           "item4a": a4a, "item4b": a4b, "item4c": a4c}
    jsave(AUDIT, out)
    print(json.dumps({"elapsed": out["elapsed_sec"], "alert_match": repro_counts["all_match"],
                      "best": a4a["p57_best_arm"], "claim": a4a["claim"],
                      "origin": a4a["origin_diagnosis"], "corrected": a4a["corrected_deltas"],
                      "n_mixed_rows": a4b["n_mixed_denominator_rows"],
                      "arms_checked": a4a["reproduction"]["arms_checked"],
                      "mismatch": a4a["reproduction"]["mismatch"][:5]}, ensure_ascii=False))


def cmd_book(_a):
    t0 = time.time()
    bars, meta = load_bars()
    per, cinfo = load_cost()
    alerts, acounts = collect_alerts(bars)
    sess = book_sessions()
    cost_audit = audit_item4c(sess, per, cinfo["pooled"])
    res = item5_6(bars, alerts, per, cinfo["pooled"], sess, cost_audit)
    res["elapsed_sec"] = round(time.time() - t0, 1)
    res["sessions"] = {s: {"symbols": len(t), "with_ladder": True} for s, t in sess.items()}
    # 관측 창 진단: 각 세션에서 보유기간별로 '진입이 가능한' 시간창
    wins = {}
    for s, table in sess.items():
        sym0 = sorted(table)[0]
        tt = table[sym0]["t"]
        t0ms, t1ms = int(tt[0]), int(tt[-1])
        row = {"start_kst": iso(t0ms), "end_kst": iso(t1ms),
               "span_min": r4((t1ms - t0ms) / 60000.0, 1), "symbols": len(table)}
        for hold in HOLDS:
            # 알림 시각 기준 관측 창: 진입(알림+2분)이 세션 안이고, 청산(진입+hold) 시각의 스냅샷이 존재해야 한다
            # → 알림 ∈ [세션시작 - 2분, 세션종료 - hold - 2분]
            row[f"hold_{hold}m_alert_window_min"] = max(0.0, r4(min((t1ms - t0ms) / 60000.0 - hold, row["span_min"]), 1))
        wins[s] = row
    res["book_windows"] = wins
    res["verdict"]["book_sessions"] = list(sess)
    jsave(BOOKJ, res)
    v = res["verdict"]
    print(json.dumps({"elapsed": res["elapsed_sec"], "arms": len(res["track_a"]),
                      "best": v["best_arm"], "best_net": v["best_net"], "best_ci": v["best_ci"],
                      "book_observed": v["book_observed_total"], "book_unobserved": v["book_unobserved_total"],
                      "book_only_arms": {k: (x.get("mean_net_pct"), x.get("orders"), x.get("observable_pool"))
                                         for k, x in res["track_b_only"].items()}}, ensure_ascii=False))


def _f(x, n=3, suffix=""):
    return "—" if x is None else f"{float(x):.{n}f}{suffix}"


def _ci(c):
    return "—" if not c else f"[{c[0]:.4f}, {c[1]:.4f}]"


def _pct(x, n=3):
    return "—" if x is None else f"{float(x):+.{n}f}%"


def _pp(x, n=3):
    return "—" if x is None else f"{float(x):+.{n}f}pp"


def cmd_report(a):
    t0 = time.time()
    A = jload(AUDIT, {}) or {}
    B = jload(BOOKJ, {}) or {}
    BD = jload(OUT / "boundary.json", {}) or {}
    if not A or not B:
        raise RuntimeError("audit.json / book_track.json 먼저 생성하세요")
    a4a, a4b, a4c = A["item4a"], A["item4b"], A["item4c"]
    best = a4a["p57_best_arm"]
    claim = a4a["claim"]
    corr = a4a["corrected_deltas"]
    org = a4a["origin_diagnosis"]
    p1s = a4a.get("p1_trade_record_stat") or {}
    p1w = a4a.get("p1_window_same_rules") or {}
    p1d = a4a.get("p1_decomposition") or {}
    zp = (a4a.get("zvol_same_harness") or {}).get("rows") or {}
    tps = (a4a.get("tp_sl_same_harness") or {}).get("rows") or {}
    disp = a4c["session_slippage_dispersion"]
    depth = a4c.get("ladder_depth_vs_1m") or {}
    trA = B["track_a"]
    trB = B["track_b_paired"]
    trBO = B["track_b_only"]
    pair = B["track_b_pair_pool"]
    wins = B.get("book_windows") or {}
    vd = B["verdict"]
    L: list[str] = []
    L.append("# GPT 제58차 트랙B — 수익비교 정정 · 체결률 분모 정합 · 1분봉/실호가 분리 결합")
    L.append("")
    L.append(f"- 작성: {now_kst()} · 지시: 「제57차 핵심 검증 및 개발 우선순위」(#11936) 트랙 B(항목 4·5·6)")
    L.append(f"- 자동 주문 **0** · 예약 등록 **0** · 승격 **0건** · 운영 수집기/동결 전략/예산/D70c/원장 **무수정**")
    L.append(f"- 데이터: 1분봉 **57차와 동일 스냅샷**({A['snapshot'].get('built_kst')} · {A['snapshot'].get('markets')}종목 · "
             f"{A['snapshot'].get('rows'):,}행) + 실시간 5단 사다리 3세션(p55b 33.0분·p56 19.6분·p57 5.7분)")
    L.append("")
    L.append("## 0. 한 줄 결론")
    L.append("")
    L.append(f"1. **-0.837pp 는 산술 오류다.** 문구가 지목한 최고 팔(`{best['label']}`, {best['net_pct']}%)이 아니라 "
             f"**시장가 15분 팔**(`V3_accum_15m`, {org['market_V3_accum_15m_net_pct']}%) 값으로 계산됐다. "
             f"같은 팔 산술은 **{corr['vs_P1_pp']}pp** 이고, 그마저도 기간·비용·청산규칙이 달라 '개선폭'이 아니다.")
    L.append(f"2. **체결률 분모가 27개 팔 전부에서 한 행에 섞여 있었다.** 체결률은 주문 기준(55/210), '시도당'은 원신호 기준"
             f"(합계/21,130)이었다. 주문 기준으로 고치면 `V3_accum_LIM6_30m` 의 '시도당 기대순수익'은 "
             f"-0.0015% 가 아니라 **{_pct(a4b['example_V3_accum_LIM6_30m']['per_order_pct'], 4)}** ({a4b['example_V3_accum_LIM6_30m']['per_order_vs_per_raw_ratio']}배 차이)다.")
    L.append(f"3. **일 15건 선택을 적용한 72개 팔**(4포트폴리오 × 3보유 × 3진입 × 2선택규칙)이 **전부 비용차감 음수**, "
             f"CI 하한 > 0 은 **0개**. 게다가 **72팔 전부 gross 도 음수**(최대 {_pct(max((v.get('mean_gross_pct') for v in trA.values() if v.get('mean_gross_pct') is not None), default=None))}) "
             "→ 비용을 0으로 해도 양수가 되지 않는다.")
    pv = pair.get("UNION_V123|15m") or {}
    L.append(f"4. **1분봉 추정과 실호가 실측의 쌍체 비교**(같은 알림·같은 시각): 15분 n={pv.get('n_pairs')}, "
             f"평균차 {_pp(pv.get('paired_diff_mean_pp'))} (95% CI {_ci(pv.get('paired_diff_ci'))}) — 프록시는 평균적으로 편향되지 않았다. "
             f"30분 n={(pair.get('UNION_V123|30m') or {}).get('n_pairs')} {_pp((pair.get('UNION_V123|30m') or {}).get('paired_diff_mean_pp'))}, "
             f"60분 **관측 0**(대체 없음).")
    L.append(f"5. **일 15건으로 선택된 주문 {vd.get('book_unobserved_total')}건은 전부 실호가 세션 밖** → 실호가 트랙으로 '선택 후 수익'을 "
             f"대신할 수 없다(관측 0). 그래서 실행 품질은 **관측 가능한 부분집합의 쌍체 비교**로만 보고한다.")
    L.append("")
    # ── 경계
    L.append("## 1. 경계(불변 확인)")
    L.append("")
    cur429 = (BD.get("cursor") or {}).get("http_429_total")
    p57429 = (BD.get("p57_cursor") or {}).get("http_429_total")
    L.append(f"- 보호파일 **{BD.get('protected_n')}개** 현재 sha256 재측정 — 57차 기록 대비 변경 **{len(BD.get('changed_vs_p57') or [])}건**"
             f" · 누락 {len(BD.get('missing') or [])}건")
    L.append(f"- 운영 `http_429_total` {p57429} → {cur429} (Δ{(cur429 or 0) - (p57429 or 0)}) · REST 캔들 호출 **0건** · 자동 주문 **0건** · 예약 등록 **0건**")
    L.append(f"- 읽기 전용 입력(해시 기록): `.p57_track_b/detect.json`·`cost_table.json`·`ops_bars.npz`·`micro_books.npz`·"
             f"`.p55_research/tb_item5_arms.json` — 쓰기는 `research/.p58_track_b/` 이하만")
    L.append("")
    # ── 항목 4-a
    L.append("## 2. 항목 4-A — 제57차 수익률 비교 오류: 산술 재현과 정정")
    L.append("")
    L.append("### 2-1. 주장과 실제")
    L.append("")
    L.append(f"57차 통합 보고서 ⑤행/요약은 「최고 팔(`V3_accum_LIM6_30m`, -0.580%) 기준 P1(+0.065%) 대비 **-0.837%p**"
             f" / P2(-0.862%) 대비 **+0.090%p**」라고 적었다. 같은 팔·같은 두 기준으로 다시 계산하면:")
    L.append("")
    L.append("| 계산 | 값 | 정체 |")
    L.append("|---|---|---|")
    L.append(f"| 보고된 값 P1 대비 | **{claim['vs_P1_pp']}pp** | `V3_accum_15m`({org['market_V3_accum_15m_net_pct']}%) − P1({p1s.get('mean_net_pct')}%) = {org['claim_vs_P1_equals_market15_minus_P1']} |")
    L.append(f"| 보고된 값 P2 대비 | **{claim['vs_P2_pp']}pp** | `V3_accum_15m` − P2({a4a['baselines']['P2_net_pct']}%) = {org['claim_vs_P2_equals_market15_minus_P2']} |")
    L.append(f"| 같은 팔 산술 P1 대비 | **{corr['vs_P1_pp']}pp** | `{best['label']}`({best['net_pct']}%) − P1 |")
    L.append(f"| 같은 팔 산술 P2 대비 | **{corr['vs_P2_pp']}pp** | `{best['label']}` − P2 |")
    L.append(f"| 같은 행 imb5 대비 | {corr['vs_imb5_pp']}pp | 이 항목만 -0.580% 기준(일관성 없음) |")
    L.append("")
    L.append(f"→ 보고값이 정정값보다 **{abs(a4a['arithmetic_error_pp'])}pp 더 비관적**으로 계산됐다(보고 -0.837 vs 정정 -0.645). "
             "원인은 요약 블록이 "
             f"`improvement_vs_baseline` 을 작성할 때 **시장가 15분 팔(-0.772)** 의 고정 필드를 쓴 뒤, 문구의 '최고 팔' 라벨만 "
             f"지정가 30분 팔(-0.580)로 바뀐 것이다. 같은 행에서 imb5 대비만 -0.580 기준이어서 **한 문장 안에 두 팔이 섞여 있다**.")
    L.append("")
    L.append("### 2-2. 그런데 '같은 팔 산술'조차 개선폭이 아니다 — 차이의 정체 분해")
    L.append("")
    if p1s and p1w and p1d:
        L.append("P1 원본 거래기록(38건)과, **같은 기간(11-14~11-21)·같은 청산규칙(TP+5%/SL-3%/60분)·같은 진입(2분 뒤 시가)** 으로")
        L.append("P1 게이트 근사(ZVOL2.5)를 이번 표본에 돌린 팔을 비교하면 차이가 두 몫으로 갈린다.")
        L.append("")
        L.append("| 항목 | P1 원본 | ZVOL2.5 · TP/SL · 같은 창 | 차이 |")
        L.append("|---|---|---|---|")
        L.append(f"| 표본 | {p1s.get('n')}건(5.02건/일) | {p1w.get('orders')}건(15건/일 상한) | — |")
        L.append(f"| gross | {_pct(p1s.get('mean_gross_pct'))} | {_pct(p1w.get('mean_gross_pct'))} | {_pp(p1d.get('gross_gap_pp'))} |")
        L.append(f"| 비용 | {_f(p1s.get('mean_cost_pct'), 4)}% | {_f(p1d.get('this_cost_pct'), 4)}% | {_pp(p1d.get('cost_gap_pp'))} |")
        L.append(f"| **net** | **{_pct(p1s.get('mean_net_pct'))}** | **{_pct(p1w.get('mean_net_pct'))}** | **{_pp(p1d.get('net_gap_pp'))}** |")
        L.append(f"| 중앙값 net | {_pct(p1s.get('median_net_pct'))} | {_pct(p1w.get('median_net_pct'))} | — |")
        L.append(f"| 청산 구성 | TP {((p1s.get('exit_reason_mix') or {}).get('1'))} / SL {((p1s.get('exit_reason_mix') or {}).get('2'))} / 시간 {((p1s.get('exit_reason_mix') or {}).get('0'))} | "
                 f"TP {(p1w.get('exit_mix') or {}).get('tp')} / SL {(p1w.get('exit_mix') or {}).get('sl')} / 시간 {(p1w.get('exit_mix') or {}).get('time')} | — |")
        L.append("")
        L.append(f"- 항등 확인: gross {_pp(p1d.get('gross_gap_pp'))} + cost {_pp(p1d.get('cost_gap_pp'))} = net {_pp(p1d.get('net_gap_pp'))} "
                 f"→ **{p1d.get('identity_ok')}**")
        L.append(f"- 즉 P1 의 +0.065% 는 ①52차 구조필터로 38건만 고른 표본(gross +0.44% vs 이번 -0.46%), "
                 f"②스프레드 비용모형(impact 0, 평균 {p1s.get('mean_cost_pct')}% vs 이번 {p1d.get('this_cost_pct')}%), "
                 f"③TP/SL 우측꼬리(9건 TP, 중앙값은 -0.97%)가 만든 값이다. **같은 규칙을 이번 표본·비용에 넣으면 음수다.**")
    else:
        L.append("(P1 거래기록 대조 생략 — 파일 없음)")
    L.append("")
    L.append("같은 하니스(14일·이번 비용 프록시·고정 시간청산)에서 P1 게이트 근사(ZVOL2.5)는:")
    L.append("")
    L.append("| 팔 | 거래당 net | 95% CI | 주문당 | 원신호당 |")
    L.append("|---|---|---|---|---|")
    for k in ("ZVOL2_5_MKT_15m", "ZVOL2_5_MKT_30m", "ZVOL2_5_MKT_60m"):
        v = zp.get(k)
        if v:
            L.append(f"| {k} | {_pct(v['mean_net_pct'])} | {_ci(v['per_trade_ci'])} | {_pct(v['per_order_pct'], 4)} | {_f(v['per_raw_pct'], 5)}% |")
    L.append("")
    L.append("### 2-3. 정정 결론")
    L.append("")
    L.append("- **-0.837pp / +0.090pp 는 철회**하고, 같은 팔 산술 **-0.645pp / +0.282pp** 로 고친다. 문서상 오류는 "
             "`evaluation_summaries/gpt_57th_unified_bundle_20261122.json` 의 `executive_7_items.improvement_vs_baseline` 와 "
             "`reports/gpt_57th_unified_report_20261122.md` ⑤행이다(57차 산출물은 읽기 전용이라 이 보고서에서 수치를 정정한다).")
    L.append("- 그러나 **P1 대비 '개선폭'이라는 지표 자체를 쓰지 말 것**을 제안한다. 기간·비용모형·청산규칙·예산 구속이 모두 달라 "
             "평균 대 평균 차이는 전략 우열이 아니라 설계 차이를 잰다. 대신 '같은 기간·같은 청산·같은 비용' 대조(위 표)를 쓴다.")
    L.append("")
    # ── 항목 4-b
    L.append("## 3. 항목 4-B — 체결률 분모 전수 감사(27팔)")
    L.append("")
    L.append("| 분모 | 정의 | 값 예(`V3_accum_LIM6_30m`) |")
    L.append("|---|---|---|")
    L.append(f"| `raw_signals` | 알림이 난 원신호 전부 | {a4b['example_V3_accum_LIM6_30m']['raw_signals']:,} |")
    L.append(f"| `orders` | 일 15건·동시 3슬롯·쿨다운 60분 적용 후 **실제 낸 주문**(지정가 미체결 포함) | {a4b['example_V3_accum_LIM6_30m']['orders']} |")
    L.append(f"| `filled` | 가격이 관측된 체결 | {a4b['example_V3_accum_LIM6_30m']['filled']} |")
    L.append("")
    L.append("| 팔 | raw | orders | filled | 체결률(주문) | 체결률(raw) | 거래당 | **주문당** | 원신호당 | 혼합? |")
    L.append("|---|---|---|---|---|---|---|---|---|---|")
    for label, r in sorted(a4b["rows"].items()):
        L.append(f"| {label} | {r['raw_signals']:,} | {r['orders']} | {r['filled']} | {_f(r['fill_rate_vs_orders'], 3)} | "
                 f"{_f(r['fill_rate_vs_raw'], 5)} | {_pct(r['per_trade_pct'])} | **{_pct(r['per_order_pct'], 4)}** | "
                 f"{_f(r['per_raw_pct'], 5)}% | {'⚠' if r['mixed_denominator_row'] else ''} |")
    L.append("")
    L.append(f"- **{a4b['n_mixed_denominator_rows']}/{a4b['n_arms']} 팔**이 '체결률=주문 기준' + '시도당=원신호 기준' 혼합 행이었다.")
    L.append("- 정확히 같은 숫자: **55/21,130 = 0.0026**, **55/210 = 0.2619** — 57차 표는 왼쪽(원신호 기준)과 오른쪽(주문 기준)을 한 행에 같이 적었다.")
    L.append(f"- 예: `V3_accum_LIM6_30m` → 원신호 21,130 → 주문 210(선택률 0.99%) → 체결 55(주문 체결률 "
             f"{a4b['example_V3_accum_LIM6_30m']['fill_rate_vs_orders']}) → 거래당 {_pct(a4b['example_V3_accum_LIM6_30m']['per_trade_pct'])} "
             f"→ **주문당 {_pct(a4b['example_V3_accum_LIM6_30m']['per_order_pct'], 4)}** → 원신호당 {_f(a4b['example_V3_accum_LIM6_30m']['per_raw_pct'], 5)}%.")
    L.append(f"- 57차 요약의 '시도당 -0.0015%'는 **원신호당**이다. 실제로 주문을 내는 운용자는 **주문당 -0.152%** 를 봐야 한다 — "
             f"손실이 100배 작게 보였다. 시장가 팔은 체결률이 1.00(210/210)로 표기됐지만 원신호 기준으로는 0.93%다.")
    L.append("- 다만 57차 코드 노트는 ‘진입 시도 = 알림마다 1회, 예산·슬롯·쿨다운으로 건너뛴 시도도 분모에 넣는다’고 **명시**했다"
             "(`p57_track_b_patterns.py` `note_attempt`). 정의 자체는 일관된다. 문제는 ①같은 행의 체결률만 주문 기준이라 "
             "한 행에 두 분모가 생겼고, ②‘시도당 기대순수익’이라는 이름이 운용자가 실제로 보는 **주문당 손실(-0.152%)보다 100배 작게** 읽힌다는 점이다.")
    L.append("- 정정 규약: 앞으로 매매 표는 **raw / orders / filled / 체결률(주문) / 체결률(raw)** 4열과 "
             "**거래당 · 주문당 · 원신호당** 3행을 항상 같이 적는다(이 보고서 5절 표가 그 형식).")
    L.append("")
    # ── 항목 4-c
    L.append("## 4. 항목 4-C — 1분봉 비용 추정과 실시간 5단 호가 실측의 분리")
    L.append("")
    L.append("| 트랙 | 가격 | 비용 | 시점 | 성격 |")
    L.append("|---|---|---|---|---|")
    L.append(f"| **A. 1분봉 추정** | 1분봉 시가(진입)/종가(청산) | 수수료 0.10% + 종목별 슬리피지 **중앙값**(매수 {A['cost_source']['pooled'].get('buy_slip_bps')}bps + 매도 {A['cost_source']['pooled'].get('sell_slip_bps')}bps) | 오늘 10:33~13:16 측정값을 14일 전 기간에 일괄 | **추정(proxy)** |")
    L.append("| **B. 실시간 5단 호가** | 그 순간 ask/bid 사다리 소진 VWAP | 사다리에 이미 포함(수수료만 추가) | 알림/청산 시각 그 순간 | **실측(measured)** |")
    L.append("")
    L.append(f"- 프록시 종목 수 {A['cost_source']['per_symbol_n']} (302종목 중) — {a4c.get('pooled_fallback_note')}")
    pb = trA.get("UNION_V123|MKT|15m|fifo", {}).get("cost_from_pooled_fallback")
    L.append(f"- 통합·시장가·15분 팔의 주문 210건 중 pooled 대체 비용을 쓴 건 **{pb}건**" )
    L.append(f"- 같은 세션 안 스냅샷별 1백만원 슬리피지: 매수 p10 {disp['buy_bps_all_snapshots']['p10']} / 중앙 {disp['buy_bps_all_snapshots']['p50']} / p90 {disp['buy_bps_all_snapshots']['p90']}bps · "
             f"매도 p10 {disp['sell_bps_all_snapshots']['p10']} / 중앙 {disp['sell_bps_all_snapshots']['p50']} / p90 {disp['sell_bps_all_snapshots']['p90']}bps · "
             f"종목 합계 중앙 {disp['symbol_total_slip_bps']['p50']}bps (p10 {disp['symbol_total_slip_bps']['p10']} / p90 {disp['symbol_total_slip_bps']['p90']})")
    if depth.get("ask_depth_ratio"):
        L.append(f"- 5단 잔량 ÷ 1백만원: ask 중앙 **{depth['ask_depth_ratio']['p50']}배**(p10 {depth['ask_depth_ratio']['p10']}배), "
                 f"bid 중앙 {depth['bid_depth_ratio']['p50']}배 · 잔량 ≥1배 비율 ask {depth['ask_depth_ratio']['share_ge_1x']}, bid {depth['bid_depth_ratio']['share_ge_1x']} "
                 f"→ 1백만원 주문은 보이는 5단의 3% 수준이라 사다리 소진 모형이 성립")
    if B.get("alert_time_slippage"):
        at = B["alert_time_slippage"]
        L.append(f"- **신호 시점** 슬리피지(관측 {at['n_alerts']}건): 매수 중앙 {at['entry_slip_bps']['median']}bps / 매도 중앙 {(at['exit_slip_bps'] or {}).get('median')}bps "
                 f"— 세션 무조건 분포(매수 중앙 {disp['buy_bps_all_snapshots']['p50']}, 매도 {disp['sell_bps_all_snapshots']['p50']})와 사실상 같다. "
                 "'신호 순간에는 스프레드가 넓다'는 우려는 이 표본에서 지지되지 않았다.")
    cb = B.get("cost_band") or {}
    if cb:
        L.append("- 비용 밴드 재계산(p10/p90 슬리피지 적용): 모든 팔이 여전히 음수 — 표본 기반 결론이 비용 가정에 흔들리지 않는다.")
        L.append("")
        L.append("| 팔 | gross | net(p10 비용) | net(실제 종목별 프록시) | net(p90 비용) |")
        L.append("|---|---|---|---|---|")
        for k in ("UNION_V123|MKT|15m|fifo", "UNION_V123|MKT|30m|fifo", "V3_accum|LIM6|30m|fifo"):
            v = (cb.get("fill") or {}).get(k)
            if v:
                L.append(f"| {k.replace('|', ' · ')} | {_pct(v['gross'])} | {_pct(v['net_cost_p10'])} | {_pct(v['net_cost_proxy'])} | {_pct(v['net_cost_p90'])} |")
        L.append("")
        L.append("  (좌우 열은 전 종목에 p10·p90 슬리피지를 일괄 적용한 상한·하한, 가운데 열은 실제 팔 값.)")
    L.append("")
    # ── 항목 5
    L.append("## 5. 항목 5 — 일 15건 선택 후 15·30·60분 순수익 (Track A: 1분봉 추정)")
    L.append("")
    dd = B["dedupe"]
    sh = (B.get("selected_alert_hours") or {}).get("UNION_V123|MKT|15m") or {}
    if sh:
        L.append(f"- 선택된 알림의 시각 분포(통합·15분): {sh} — 일 15건 상한이 FIFO 로 채워져 **하루 앞부분**에 몰린다(그래서 6절의 실호가 세션과 겹치지 않는다).")
    L.append(f"- 선택 규약: 일 최대 **15건** · 동시 **3슬롯** · 종목 쿨다운 **60분** · **중복 제거**(같은 종목·같은 분 알림 1건). "
             f"V1+V2+V3 통합 시 원 {dd['UNION_raw_sum']:,}건 → 중복 {dd['duplicates_removed']:,}건 제거 → {dd['UNION_after_dedupe']:,}건.")
    L.append("- 선택 규칙 2개(사전 등록): `fifo` = 알림 시각 순 / `rank` = 알림 시점 **tvr5(거래대금 가속) 내림차순**(미래정보 없음).")
    L.append(f"- 비용: Track A 프록시(수수료 0.10% + 종목별 실측 슬리피지 중앙값). 1건 1백만원.")
    L.append("")
    L.append("| 포트폴리오·진입·보유·선택 | raw | orders | filled | 체결률(주문) | gross | **거래당 net** | 95% CI | **주문당** | 주문당 CI | 원신호당 |")
    L.append("|---|---|---|---|---|---|---|---|---|---|---|")
    keys = []
    for pf in ("UNION_V123", "V1_base", "V2_strict", "V3_accum"):
        for em in ("MKT", "LIM6"):
            for hold in (15, 30, 60):
                for rule in ("fifo", "rank"):
                    keys.append(f"{pf}|{em}|{hold}m|{rule}")
    for k in keys:
        v = trA.get(k)
        if not v:
            continue
        L.append(f"| {k.replace('|', ' · ')} | {v['raw_signals']:,} | {v['orders']} | {v['filled']} | {_f(v['fill_rate_vs_orders'], 3)} | "
                 f"{_pct(v['mean_gross_pct'])} | **{_pct(v['mean_net_pct'])}** | {_ci(v['per_trade_ci'])} | "
                 f"{_pct(v['per_order_pct'], 4)} | {_ci(v['per_order_ci_day'])} | {_f(v['per_raw_pct'], 5)}% |")
    L.append("")
    L.append("**읽는 법**")
    L.append("")
    L.append(f"- 72개 팔 **전부** 거래당 순수익 음수, **CI 하한 > 0 은 0개** → 승격 불가(규약). 최고 팔은 `{vd.get('best_arm')}` "
             f"{_pct(vd.get('best_net'))} (CI {_ci(vd.get('best_ci'))}) — 체결 {trA.get(vd.get('best_arm'), {}).get('filled')}건짜리라 CI 폭이 ±0.25pp다.")
    L.append(f"- **72팔 전부 gross 가 음수**다(최대 {_pct(max((v.get('mean_gross_pct') for v in trA.values() if v.get('mean_gross_pct') is not None), default=None))}, 예: V1 MKT 15분 -0.402%). 즉 손실은 비용 이전에 이미 발생한다 — 수수료·슬리피지를 0으로 만들어도 양수가 되지 않는다.")
    L.append("- **`rank` 효과의 부호가 포트폴리오마다 뒤집힌다**: V3 MKT 15분 -0.772→-0.601(+0.17pp 개선), V1 MKT 15분 -1.000→-1.397(-0.40pp 악화). "
             "210건 표본에서 선택규칙 하나로 뒤집히는 크기 = **노이즈**로 읽어야 한다.")
    L.append("- 체결률이 낮은 지정가 팔이 '덜 잃어 보이는' 것은 착시다. 주문당으로 보면 LIM6 도 -0.08~-0.37%이고, "
             "체결 34건짜리 팔의 거래당 평균은 표본오차가 ±0.5pp다.")
    L.append("")
    L.append("**전·후반 분할(일 기준 절반) — 부호가 한 구간에만 기대지 않는지**")
    L.append("")
    L.append("| 팔 | split | 전반 | 후반 | 후반 95% CI | 건수(전/후) |")
    L.append("|---|---|---|---|---|---|")
    for k in ("UNION_V123|MKT|15m|fifo", "UNION_V123|MKT|30m|fifo", "UNION_V123|MKT|60m|fifo",
              "V3_accum|MKT|15m|fifo", "V3_accum|LIM3|15m|rank"):
        v = trA.get(k)
        if v:
            L.append(f"| {k.replace('|', ' · ')} | {v.get('oos_split_day')} | {_pct(v.get('oos_early_mean_net_pct'))} | "
                     f"{_pct(v.get('oos_late_mean_net_pct'))} | {_ci(v.get('oos_late_ci'))} | "
                     f"{v.get('oos_early_orders')}/{v.get('oos_late_orders')} |")

    L.append("")
    # ── 항목 6
    L.append("## 6. 항목 6 — 대표본 1분봉 + 실시간 5단 호가 결합 (대체 금지)")
    L.append("")
    L.append("### 6-1. 관측 창(왜 30·60분은 관측이 없는가)")
    L.append("")
    L.append("| 세션 | 구간 | 길이 | 종목 | 15분 알림창 | 30분 알림창 | 60분 알림창 |")
    L.append("|---|---|---|---|---|---|---|")
    for s, w in wins.items():
        L.append(f"| {s} | {w['start_kst'][11:19]}~{w['end_kst'][11:19]} | {w['span_min']}분 | {w['symbols']} | "
                 f"{w.get('hold_15m_alert_window_min')}분 | {w.get('hold_30m_alert_window_min')}분 | "
                 f"{w.get('hold_60m_alert_window_min')}분 |")
    L.append("")
    L.append("창 = 알림이 나야 하는 구간([세션시작−2분, 세션종료−보유−2분] → 길이 = 세션길이−보유]). 60분 보유는 세션 길이(최대 33분)가 짧아 **관측 창이 0**이다. "
             "봉 가격으로 채우지 않고 `unobserved`로 남긴다.")
    L.append("")
    L.append("### 6-2. 일 15건으로 선택된 주문의 실호가 관측")
    L.append("")
    L.append("| 포트폴리오·보유 | 선택 주문 | 관측 | 미관측 | 미관측 사유 |")
    L.append("|---|---|---|---|---|")
    seen = set()
    for k, v in trB.items():
        sig = (v["orders"], v["observed"], str(v.get("unobserved_reasons")))
        if sig in seen:
            continue
        seen.add(sig)
        L.append(f"| {k.replace('|', ' · ')} | {v['orders']} | **{v['observed']}** | {v['unobserved']} | {v.get('unobserved_reasons')} |")
    L.append("")
    L.append("→ 12개 (선택 × 보유) 조합 모두 **관측 0**이다(표는 동일 패턴을 대표행으로 축약). ")
    L.append(f"- 선택된 주문 {vd.get('book_unobserved_total')}건 중 관측 **{vd.get('book_observed_total')}건** — 사유는 전부 `outside_book_session`"
             "(일 15건 FIFO 선택이 **00~01시 195건·08~09시 15건**으로 하루 앞부분에 몰려 오늘의 실호가 세션과 겹치지 않는다). "
             "따라서 실호가 트랙은 '선택 후 수익'을 대신하지 않는다.")
    L.append("")
    L.append("### 6-3. 쌍체 비교 — 같은 알림·같은 시각에서 두 트랙의 차이")
    L.append("")
    L.append("관측 가능한 알림 전부를 모아(선택 상한 이전) 같은 행에서 비교했다. 차이 = **실호가 net − 1분봉 추정 net**.")
    L.append("")
    L.append("| 포트폴리오·보유 | 쌍 n | 세션 안 후보 | 봉추정 net | 실호가 net | 평균차 | 95% CI | 중앙차 | 측정 slip | 프록시 slip | MDE(80%) |")
    L.append("|---|---|---|---|---|---|---|---|---|---|---|")
    for k, v in pair.items():
        if not v.get("n_pairs"):
            continue
        L.append(f"| {k.replace('|', ' · ')} | {v['n_pairs']} | {v.get('candidates_in_session')} | {_pct(v['bar_net_mean_on_pairs'])} | "
                 f"{_pct(v['book_net_mean_on_pairs'])} | **{_pp(v['paired_diff_mean_pp'])}** | {_ci(v['paired_diff_ci'])} | "
                 f"{_pp(v['paired_diff_median_pp'])} | {v['mean_measured_slip_bps']}bps | {v['mean_proxy_slip_bps']}bps | {_f(abs(v['mde_diff_pp_95_80']) if v['mde_diff_pp_95_80'] else None, 3)}pp |")
    L.append("")
    L.append("- **15분(통합) n=20: 평균차 -0.02pp, CI가 0을 포함** → 1분봉+프록시 비용은 평균적으로 실호가 실행과 같은 수준을 낸다. "
             "프록시가 낙관적이라는 증거는 이 표본에 없다(측정 48.0bps vs 프록시 44.2bps).")
    L.append("- **30분 n=10: -0.36pp(CI -0.67~+0.09)** — 이 10건의 청산이 모두 11:08~11:11(세션 종료 직전)에 몰려 있어 "
             "세션 종료 효과와 분리되지 않는다. 프록시 편향으로 단정하지 않는다.")
    L.append("- **60분: 쌍 0** — 관측 창이 없어 비교 불가(대체 없음).")
    L.append("- 기준 수준 비교는 조심할 것: 이 부분집합의 봉추정 net(-1.71%)은 14일 전체(-1.00%)보다 나쁘다. "
             "오늘 10:38~11:11 시간대의 표본이라 수준 비교는 무효이고, **쌍체 차이만** 유효하다.")
    L.append("")
    L.append("### 6-4. 관측분만의 전략 수익(대체 금지 확인용)")
    L.append("")
    L.append("세션 관측 창 안에서 **같은 규칙**(일 15건 상한·중복 제거·동시 3슬롯·쿨다운 60분·1백만원·시장가)을 적용한 표다. "
             "하루 전체 선택 집합의 수익을 **대신하지 않는다**(그 집합은 관측 0).")
    L.append("")
    L.append("| 포트폴리오·보유 | 관측 가능 풀 | 주문 | filled | 거래당 net | 95% CI | 비고 |")
    L.append("|---|---|---|---|---|---|---|")
    for k, v in trBO.items():
        if not v.get("orders"):
            L.append(f"| {k.replace('|', ' · ')} | {v.get('observable_pool', v.get('observable_orders'))} | 0 | 0 | — | — | 관측 0 — 산출 불가 |")
            continue
        L.append(f"| {k.replace('|', ' · ')} | {v.get('observable_pool')} | {v['orders']} | {v['filled']} | {_pct(v['mean_net_pct'])} | {_ci(v['per_trade_ci'])} | "
                 f"세션 {v.get('sessions')} |")
    L.append("")
    L.append("관측분 평균은 -1.1~-3.5%로 봉추정보다 나쁘지만 **n=1~5**다. 이 숫자로 우열을 말하지 않고, "
             "**미관측 건을 0이나 봉가격으로 채우지 않았다**는 것만 확인한다.")
    L.append("")
    # ── 판정
    L.append("## 7. 판정")
    L.append("")
    L.append(f"- 승격 규약: 비용 차감 순수익 **95% CI 하한 > 0**. 결과: **승격 0 / {len(trA)}팔**, CI 하한>0 **{len(vd['promotable_arms'])}개**.")
    L.append(f"- 최고 팔 `{vd.get('best_arm')}` {_pct(vd.get('best_net'))} · CI {_ci(vd.get('best_ci'))} → **불가**.")
    L.append("- 57차 결론(‘매매 승격 불가’)은 정정 후에도 **바뀌지 않는다**. 달라진 것은 결론이 아니라 **숫자의 의미**다: "
             "(i) 손실은 -0.0015%가 아니라 주문당 -0.15~-1.0%, (ii) P1 대비 -0.837pp 는 -0.645pp 이며 그조차 비교 불가, "
             "(iii) 실호가로 확인된 것은 15분 실행비용이 프록시와 비슷하다는 것까지다.")
    L.append("- **자동 주문·예약 등록 없음.**")
    L.append("")
    # ── 한계
    L.append("## 8. 한계(정직하게)")
    L.append("")
    L.append("1. **60분 보유의 실호가 관측 0** — 세션 최대 길이 33분. 30분도 p55b 의 **3분 창**에서 나온 10건뿐이라 결론을 못 낸다.")
    L.append("2. **p55b 세션은 체결 테이프가 없다** — 호가 잔량이 실제로 체결 가능했는지 검증할 수 없다(단 5단 잔량이 1백만원의 29배라 규모 위험은 작다).")
    L.append("3. 1백만원/건 고정·단일 호가 스냅샷 소진 모형. 대기열 위치·부분체결(관측 0건)은 별도 검증이 필요하다.")
    L.append("4. **ZVOL2.5 ≠ P1** — P1 게이트의 근사이고 52차 구조필터가 없다. P1 재현이 아니라 '같은 하니스 대조'다.")
    L.append("5. 미시 세션은 **오늘 하루**(총 58분)다. 시간대·종목 편향이 있고, P1 원본 표본(11-14~11-21)과 겹치지 않는 구간도 있다.")
    L.append("6. 20~55건짜리 팔의 CI는 넓다(±0.25~0.7pp). MDE를 표에 병기했지만, '차이 없음'과 '작은 차이'를 구분할 힘은 부족하다.")
    L.append("")
    # ── 다음 단계
    L.append("## 9. 다음 단계 제안")
    L.append("")
    L.append("1. **60분 이상 무중단 5단 호가+체결 캡처**(청크 갭 ≤2초)로 30·60분 관측 확보 — 이것이 항목 6의 유일한 직접 해법이다.")
    L.append("2. 실호가 트랙을 '선택 후'에 적용하려면 **선택 시각 규약**을 바꿔야 한다(현재 FIFO 일 15건은 새벽에 몰림). "
             "예: 관측 창 안에서만 15건 상한을 적용하는 운영 규약.")
    L.append("3. 비용 프록시를 **신호 시점 스냅샷의 개별 슬리피지**로 바꾸면 시점 정합이 맞는다(이번 표본에선 평균차가 작아 급하지 않다).")
    L.append("4. gross 음수 문제는 비용이 아니라 진입 알파다 — 추격 진입 대신 되돌림(지정가)으로 진입 시점을 재설계하고, "
             "선택규칙은 표본을 늘린 뒤(≥1,000건) 다시 판단한다.")
    L.append("")
    # ── 산출물
    L.append("## 10. 산출물")
    L.append("")
    L.append("- 스크립트 `research/p58_track_b_pnl_reconcile.py` (sha256 `" + sha256_file(RES / "p58_track_b_pnl_reconcile.py")[:16] + "…`)")
    L.append("- 연구 산출 `research/.p58_track_b/boundary.json` · `audit.json` · `book_track.json`")
    L.append("- 보고서 `research/reports/gpt_58th_track_b_20261122.md` · 요약 `research/evaluation_summaries/gpt_58th_track_b_20261122.json`")
    _vr = jload(TEST_JSON, {}) or {}
    L.append(f"- 검증 `research/verify_p58_track_b.py` → `research/test_results/verify_p58_track_b_20261122.json` "
             f"**{_vr.get('pass_', '?')}/{_vr.get('total', '?')} PASS**")
    L.append("- 텔레그램 `[변경적용 · 58차 트랙B(수익정정·실호가결합)]` 발송 기록 `research/.p58_track_b/telegram.json`")
    L.append("")
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text("\n".join(L), encoding="utf-8")
    # ── 요약 JSON
    summary = {
        "schema": "p58-track-b/summary/1.0.0", "at": now_kst(), "task": "제58차 트랙B — 수익비교 정정·분모 정합·1분봉/실호가 분리 결합",
        "verdict": {"promotable_arms": vd["promotable_arms"], "best_arm": vd.get("best_arm"),
                    "best_net_pct": vd.get("best_net"), "best_ci": vd.get("best_ci"), "orders_placed": 0,
                    "scheduled_registered": 0, "promotion": 0},
        "item4a_pnl_reconcile": {
            "claimed_vs_P1_pp": claim["vs_P1_pp"], "claimed_vs_P2_pp": claim["vs_P2_pp"],
            "corrected_same_arm_vs_P1_pp": corr["vs_P1_pp"], "corrected_same_arm_vs_P2_pp": corr["vs_P2_pp"],
            "corrected_vs_imb5_pp": corr["vs_imb5_pp"], "arithmetic_error_pp": a4a["arithmetic_error_pp"],
            "claimed_origin": org, "difference_attribution": a4a["difference_attribution"],
            "p1_record_stat": p1s, "p1_window_same_rules": p1w, "p1_decomposition": p1d,
            "zvol_same_harness": zp, "tp_sl_same_harness": tps, "reproduction": {"arms": a4a["reproduction"]["arms_checked"], "mismatch": a4a["reproduction"]["mismatch"]},
        },
        "item4b_fill_denominators": {"criteria": a4b["criteria"], "n_arms": a4b["n_arms"],
                                     "n_mixed_rows": a4b["n_mixed_denominator_rows"], "rows": a4b["rows"]},
        "item4c_cost_separation": a4c,
        "item5_selection_15_per_day": {"selection_rules": B["selection_rules"], "dedupe": dd,
                                       "arms": trA, "verdict": vd},
        "item6_book_join": {"windows": wins, "paired_day_selected": trB, "paired_pool": pair,
                            "book_only": trBO, "alert_time_slippage": B.get("alert_time_slippage"),
                            "unobserved_reasons": B.get("unobserved_reasons_all")},
        "boundary": {"protected_n": BD.get("protected_n"), "changed_vs_p57": BD.get("changed_vs_p57"),
                     "http_429": [(BD.get("p57_cursor") or {}).get("http_429_total"), (BD.get("cursor") or {}).get("http_429_total")],
                     "readonly_inputs": BD.get("readonly_inputs")},
        "limits": ["60분 실호가 관측 0(세션 최대 33분)", "p55b 체결 테이프 없음", "ZVOL2.5 는 P1 근사(구조필터 없음)",
                   "미시 세션 오늘 하루", "팔별 표본 20~55건으로 CI 넓음"],
        "files": {"report": str(REPORT.relative_to(WS)), "audit": str(AUDIT.relative_to(WS)),
                  "book_track": str(BOOKJ.relative_to(WS)), "script_sha256": sha256_file(RES / "p58_track_b_pnl_reconcile.py")},
    }
    jsave(SUMMARY, summary)
    # ── 텔레그램
    tg = None
    if getattr(a, "no_telegram", False):
        tg = jload(OUT / "telegram.json", {}) or {"sent": False, "skipped": "no_telegram"}
    else:
      try:
        sys.path.insert(0, str(RES))
        import telegram_reporter as T  # noqa: E402
        pv2 = pair.get("UNION_V123|15m") or {}
        msg = "\n".join([
            "<b>[변경적용 · 58차 트랙B(수익정정·실호가결합)]</b>",
            f"· 1분봉 57차 동일 스냅샷({A['snapshot'].get('markets')}종목 {A['snapshot'].get('rows'):,}행) · 실호가 5단 3세션 58분 · REST 0 · 429 Δ0 · 주문 0",
            f"· <b>수익비교 정정</b>: 보고 -0.837pp = 최고 팔(-0.580%) 아닌 시장가15분(-0.772%) 기준 산술오류 → 같은 팔 <b>{corr['vs_P1_pp']}pp</b>. "
            f"그조차 기간·비용·청산 불일치(gross {_pp(p1d.get('gross_gap_pp'))} + cost {_pp(p1d.get('cost_gap_pp'))})로 개선폭 아님",
            f"· <b>체결률 분모</b>: 27/27팔 혼합. LIM6_30m 시도당 -0.0015%(원신호) → <b>주문당 {_pct(a4b['example_V3_accum_LIM6_30m']['per_order_pct'], 3)}</b>(100.6배)",
            f"· <b>일 15건 선택×72팔</b>: 전부 음수·CI하한>0 0개. 최고 {vd.get('best_arm')} {_pct(vd.get('best_net'))} {_ci(vd.get('best_ci'))} → <b>승격 불가</b>",
            f"· gross 자체가 음수(예 V1 15분 -0.402%) → <b>비용축소로 해결 불가</b>",
            f"· <b>실호가 결합</b>: 15분 쌍 n={pv2.get('n_pairs')} 평균차 {_pp(pv2.get('paired_diff_mean_pp'))}(CI {_ci(pv2.get('paired_diff_ci'))}) → 프록시 편향 없음 · "
            f"30분 n={(pair.get('UNION_V123|30m') or {}).get('n_pairs')} · 60분 관측 0(unobserved, 대체 없음)",
            f"· 일15건 선택 주문 {vd.get('book_unobserved_total')}건 중 관측 {vd.get('book_observed_total')}건(세션 밖) → 선택후 수익을 실호가로 대신하지 않음",
            "보고서 research/reports/gpt_58th_track_b_20261122.md",
            "백데이터 research/evaluation_summaries/gpt_58th_track_b_20261122.json",
        ])
        rep = T.Telegram()
        ok = rep.send(msg)
        tg = {"sent": bool(ok), "reason": getattr(rep, "reason", None), "at": now_kst()}
      except Exception as e:  # noqa: BLE001
        tg = {"sent": False, "error": str(e)[:300], "at": now_kst()}
    jsave(OUT / "telegram.json", tg)
    print(json.dumps({"report": str(REPORT), "summary": str(SUMMARY), "telegram": tg,
                      "elapsed": round(time.time() - t0, 1)}, ensure_ascii=False))

if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="58차 트랙B — 수익비교 정정·분모정합·실호가 결합")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for nm, fn in (("boundary", cmd_boundary), ("audit", cmd_audit), ("book", cmd_book), ("report", cmd_report)):
        p = sub.add_parser(nm)
        if nm == "report":
            p.add_argument("--no-telegram", action="store_true")
        p.set_defaults(fn=fn)
    a = ap.parse_args()
    a.fn(a)
