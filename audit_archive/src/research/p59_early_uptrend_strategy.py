#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p59_early_uptrend_strategy.py — GPT 제59차 「핵심 연구 방향 재정의 —
급등 이전 선행 매수 전략」(`#11964`) 수행 스크립트.

경계(불변)
  · 운영 3시장 수집기·예약작업·동결 전략(P1/P2)·예산·D70c·모의투자·실거래 코드·운영 원장 **무수정**.
  · `research/p58_*` · `research/.p58_*` · `research/.p57_track_b/` 는 **읽기 전용**(1분봉 npz 참조만).
  · 쓰기 경로: `research/p59_early_uptrend_strategy.py` · `research/verify_p59_early_uptrend.py`
    · `research/.p59_early/` · `research/reports/gpt_59th_early_uptrend_20261122.md`
    · `research/evaluation_summaries/gpt_59th_early_uptrend_20261122.json`
    · `research/test_results/verify_p59_early_uptrend_20261122.json`
  · REST 0건(로컬 1분봉 캐시만) · 유료 호스트 0 · 예약 등록 0 · 자동주문 0.

사전 고정 정의 (결과를 보기 전에 이 파일에 확정)
  · 1분봉 그리드: 종목별 절대분(minute) 그리드. 무거래 분은 직전 체결가 ffill + 거래량 0
    (56·57차 관행 동일, `fill60` 특징으로 무거래 비중을 모델·필터에 노출).
  · 사건 E_h: 종가 기준 h분 동안 thr% 이상. **시각 정확형**(t[i]-t[i-h]==h*60)만 채택(58차 감사에서
    내부결측 0 → clean). E5(+3%/5분) · E15(+5%/15분) · E60(+5%/60분).
  · 급등 에피소드: 같은 종목에서 시간 창이 겹치는 사건(타입 무관)을 병합. 대표 시작점
    `A = min S`(가장 이른 창 시작) — 선행시간 측정에 **가장 엄격한** 기준.
    `surge5` = E15·E60을 포함한 에피소드(+5% 이상 급등), `pop3` = E5만 있는 에피소드.
  · 판단시각 `decision_at` = 5분 격자 틱 시각(마지막 마감봉까지만 사용).
    실제 진입 `entry_at` = decision_at + 300초 봉의 시가(다음 스캔 주기 체결, 57차 관행).
  · 실제 데이터 수신시각 `first_received_at` = `bar_receipts`의 (market, bar_ts) 수신 시각.
    유효 판단시각 = max(봉 마감, 수신시각)을 다음 5분 틱으로 올림.
  · 비용(57차 실측): 왕복 = 스프레드 + 매수슬리피지 + 매도슬리피지 + 수수료 10bp.
    보수(대표) = 스프레드 포함, 경량(민감도) = 슬리피지+수수료만.
  · DEV = 2026-11-18 00:00 KST 이전, OOS = 이후(모델·문턱·변형 선택은 DEV만 사용).

사용
  prep    1분봉 → 절대분 그리드 특징·5분틱 패널·사건 전 구간 특징 (.p59_early/*.npz, events.json)
  item1   E5/E15/E60 발생 15·30·60·120분 전 구조 (가격·거래대금·상대강도·변동성·저점구조)
  item2   상승추세 최초 형성 탐지 변형 5종 + 3군(급등/단순소폭/비급등) 비교 + 실시간 식별성
  item3   5분 주기 전 종목 스캐너 설계 + 15~240분 성과·MFE·MAE + 15건/3종목 제약 순수익·자금묶임
  report  보고서(.md)·백데이터(.json)·텔레그램
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p59_early"
P57 = RES / ".p57_track_b"
BARS_NPZ = P57 / "ops_bars.npz"                 # 읽기 전용
COST_JSON = P57 / "cost_table.json"             # 읽기 전용
OPS_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"

REPORT = RES / "reports" / "gpt_59th_early_uptrend_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_59th_early_uptrend_20261122.json"
TEST_JSON = RES / "test_results" / "verify_p59_early_uptrend_20261122.json"
SCRIPT = RES / "p59_early_uptrend_strategy.py"

SURGES = [(5, 3.0), (15, 5.0), (60, 5.0)]
SURGE_NAME = {5: "E5(5분+3%)", 15: "E15(15분+5%)", 60: "E60(60분+5%)"}
HORIZONS = (15, 30, 60, 120, 180, 240)
TICK = 300
ENTRY_DELAY = 300
WARMUP_MIN = 130        # 특징 최대 창(120분) + 10
FWD_MARGIN_MIN = 250    # 전방 최대 240분 + 10
DEV_CUT = datetime(2026, 11, 18, 0, 0, tzinfo=KST)
FEE_RT_BPS = 10.0       # 업비트 0.05% × 2
LIQ_MIN_KRW = 1_000_000  # 60분 거래대금 최소(진입 가능 유동성)
BUDGET_PER_DAY = 15
MAX_POSITIONS = 3

FEATS = [
    "r5", "r15", "r30", "r60", "r120",
    "vol15", "vol60", "volx",
    "tv5", "tv30", "tv60", "tv120", "tvx", "ltv60",
    "rng15", "rng30", "rng60", "rng120", "comp",
    "disthi60", "disthi120",
    "hl15", "hl30", "supdist30",
    "ma_ratio", "ma20slope15", "brk30", "brk60", "fill60",
    "rs_pct15", "rs_pct30", "rs_pct60", "rs_pct120", "rs_med15", "rs_med60",
]
RS_SRC = {"rs_pct15": "r15", "rs_pct30": "r30", "rs_pct60": "r60", "rs_pct120": "r120"}

MODEL_FEATS = ["r15", "tvx", "comp", "hl15", "rs_pct15", "disthi60", "volx", "ltv60", "fill60", "r60"]


# ══════════════════════════════════════════════════════ 공용
def now_kst() -> str:
    return datetime.now(KST).isoformat(timespec="seconds")


def kst_str(ts_s) -> str:
    return datetime.fromtimestamp(float(ts_s), KST).strftime("%Y-%m-%d %H:%M")


def day_of(ts_s) -> str:
    return datetime.fromtimestamp(float(ts_s), KST).strftime("%Y-%m-%d")


def jload(p, default=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def jsave(p: Path, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    return obj


def sha256_file(p) -> str | None:
    try:
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for blk in iter(lambda: f.read(1 << 20), b""):
                h.update(blk)
        return h.hexdigest()
    except Exception:  # noqa: BLE001
        return None


def r4(x, d=4):
    v = None
    try:
        v = float(x)
    except Exception:  # noqa: BLE001
        return None
    if not math.isfinite(v):
        return None
    return round(v, d)


def q(a, probs=(10, 25, 50, 75, 90)) -> dict:
    a = np.asarray(a, dtype=float)
    a = a[np.isfinite(a)]
    if a.size == 0:
        return {f"p{p}": None for p in probs} | {"n": 0, "mean": None}
    d = {f"p{p}": r4(np.percentile(a, p)) for p in probs}
    d["mean"] = r4(a.mean())
    d["n"] = int(a.size)
    return d


def rank01(a: np.ndarray) -> np.ndarray:
    """1D → 0~1 백분위(동률 평균). NaN 유지."""
    a = np.asarray(a, dtype=float)
    out = np.full(a.shape, np.nan)
    ok = np.isfinite(a)
    n = int(ok.sum())
    if n == 0:
        return out
    v = a[ok]
    order = np.argsort(v, kind="mergesort")
    sv = v[order]
    ranks = np.empty(n, dtype=float)
    i = 0
    while i < n:
        j = i
        while j + 1 < n and sv[j + 1] == sv[i]:
            j += 1
        ranks[i:j + 1] = (i + j) / 2.0
        i = j + 1
    r = np.empty(n, dtype=float)
    r[order] = ranks
    out[ok] = r / max(n - 1, 1)
    return out


def col_pct(M: np.ndarray) -> np.ndarray:
    """(S,T) → 열(시각)별 횡단면 백분위 0~1."""
    S, T = M.shape
    out = np.full((S, T), np.nan, dtype=np.float32)
    for t in range(T):
        col = M[:, t]
        ok = np.isfinite(col)
        n = int(ok.sum())
        if n < 5:
            continue
        v = col[ok]
        order = np.argsort(v, kind="mergesort")
        sv = v[order]
        ranks = np.empty(n, dtype=float)
        i = 0
        while i < n:
            j = i
            while j + 1 < n and sv[j + 1] == sv[i]:
                j += 1
            ranks[i:j + 1] = (i + j) / 2.0
            i = j + 1
        r = np.empty(n, dtype=float)
        r[order] = ranks
        tmp = out[:, t]
        tmp[ok] = (r / max(n - 1, 1)).astype(np.float32)
        out[:, t] = tmp
    return out


def auc(pos, neg) -> float | None:
    pos = np.asarray(pos, dtype=float)
    neg = np.asarray(neg, dtype=float)
    pos = pos[np.isfinite(pos)]
    neg = neg[np.isfinite(neg)]
    if pos.size < 5 or neg.size < 5:
        return None
    N = pos.size + neg.size
    a = np.concatenate([pos, neg])
    r = rank01(a) * (N - 1)          # 0-기준 평균순위
    s = r[:pos.size].sum()
    n1, n0 = pos.size, neg.size
    return round(float((s - n1 * (n1 - 1) / 2.0) / (n1 * n0)), 4)


def roll_max_T(A: np.ndarray, k: int) -> np.ndarray:
    out = A.copy()
    for s in range(1, k):
        out[:, s:] = np.maximum(out[:, s:], A[:, :-s])
    return out


def boot_ci(x, groups, n_boot: int = 2000, seed: int = 59, alpha: float = 0.05):
    x = np.asarray(x, dtype=float)
    g = np.asarray(groups)
    ok = np.isfinite(x)
    x, g = x[ok], g[ok]
    if x.size < 5:
        return None, None, None
    uniq = np.unique(g)
    idx = {u: np.where(g == u)[0] for u in uniq}
    rng = np.random.default_rng(seed)
    means = np.empty(n_boot)
    for b in range(n_boot):
        pick = rng.choice(uniq, size=uniq.size, replace=True)
        sel = np.concatenate([idx[u] for u in pick])
        means[b] = x[sel].mean()
    return (r4(np.percentile(means, 100 * alpha / 2)),
            r4(np.percentile(means, 100 * (1 - alpha / 2))), r4(x.mean()))


def fit_logit(X: np.ndarray, y: np.ndarray, lam: float = 1.0, iters: int = 30) -> dict:
    """L2 로지스틱 회귀(IRLS). X는 표준화 완료 가정."""
    Xb = np.hstack([np.ones((X.shape[0], 1), dtype=np.float32), X.astype(np.float32)])
    w = np.zeros(Xb.shape[1], dtype=np.float64)
    for _ in range(iters):
        z = Xb @ w.astype(np.float32)
        z = np.clip(z, -30, 30)
        p = 1.0 / (1.0 + np.exp(-z))
        W = p * (1 - p) + 1e-9
        g = Xb.T @ (y - p) - lam * w
        H = (Xb * W[:, None]).T @ Xb + lam * np.eye(Xb.shape[1])
        try:
            step = np.linalg.solve(H, g)
        except np.linalg.LinAlgError:
            break
        w += step
        if np.max(np.abs(step)) < 1e-8:
            break
    return {"w": w.tolist(), "iters": _}


def logit_predict(model: dict, X: np.ndarray) -> np.ndarray:
    w = np.asarray(model["w"], dtype=np.float32)
    Xb = np.hstack([np.ones((X.shape[0], 1), dtype=np.float32), X.astype(np.float32)])
    z = np.clip(Xb @ w, -30, 30)
    return 1.0 / (1.0 + np.exp(-z))


# ══════════════════════════════════════════════════════ 1분봉 로딩
def load_bars() -> dict:
    z = np.load(BARS_NPZ)
    bars: dict = {}
    for k in z.files:
        mk, f = k.split("|", 1)
        bars.setdefault(mk, {})[f] = z[k]
    return bars


def load_cost() -> dict:
    ct = jload(COST_JSON, {}) or {}
    per = ct.get("per_symbol") or {}
    pooled = {"spread_bps": 40.3, "buy_slip_bps": 24.6, "sell_slip_bps": 25.0}
    out = {}
    for mk, v in per.items():
        sp = float(v.get("spread_bps", pooled["spread_bps"]))
        bs = float(v.get("buy_slip_bps", pooled["buy_slip_bps"]))
        ss = float(v.get("sell_slip_bps", pooled["sell_slip_bps"]))
        out[mk] = {"full_bps": round(sp + bs + ss + FEE_RT_BPS, 2),
                   "light_bps": round(bs + ss + FEE_RT_BPS, 2)}
    return {"per_symbol": out,
            "pooled": {"full_bps": round(40.3 + 24.6 + 25.0 + FEE_RT_BPS, 2),
                       "light_bps": round(24.6 + 25.0 + FEE_RT_BPS, 2)},
            "method": "왕복 = 스프레드 + 매수슬리피지 + 매도슬리피지 + 수수료 10bp(57차 실측 계승)"}


def cost_pct(cost: dict, mk: str, kind: str = "full") -> float:
    d = cost["per_symbol"].get(mk) or cost["pooled"]
    return float(d["full_bps" if kind == "full" else "light_bps"]) / 100.0  # bps → %p


# ══════════════════════════════════════════════════════ 그리드·특징
def to_grid(t, o, h, l, c, v) -> dict:
    t0, t1 = int(t[0]), int(t[-1])
    n = (t1 - t0) // 60 + 1
    tt = t0 + np.arange(n, dtype=np.int64) * 60
    src = np.clip(np.searchsorted(t, tt, side="right") - 1, 0, None)
    has = t[src] == tt
    return {"t0": t0, "n": n, "o": o[src], "h": h[src], "l": l[src], "c": c[src],
            "v": np.where(has, v[src], 0.0), "has": has}


def grid_features(g: dict) -> dict:
    c, h, l, v = g["c"], g["h"], g["l"], g["v"]
    n = g["n"]
    S = lambda a: pd.Series(a, copy=False)  # noqa: E731
    eps = 1e-12

    def ret(k):
        a = np.full(n, np.nan)
        a[k:] = c[k:] / np.maximum(c[:-k], eps) - 1.0
        return a

    lr = np.zeros(n)
    lr[1:] = np.log(np.maximum(c[1:], eps) / np.maximum(c[:-1], eps))
    lr_s = S(lr)
    vol15 = lr_s.rolling(15).std().to_numpy()
    vol60 = lr_s.rolling(60).std().to_numpy()

    tv = c * v
    tv_s = S(tv)
    tv5 = tv_s.rolling(5).sum().to_numpy()
    tv30 = tv_s.rolling(30).sum().to_numpy()
    tv60 = tv_s.rolling(60).sum().to_numpy()
    tv120 = tv_s.rolling(120).sum().to_numpy()
    base5 = tv60 / 12.0
    tvx = np.where(base5 > 1e-6, tv5 / np.maximum(base5, 1e-9), np.nan)

    hmax = lambda k: S(h).rolling(k).max().to_numpy()  # noqa: E731
    lmin = lambda k: S(l).rolling(k).min().to_numpy()  # noqa: E731
    h15, h60, h120 = hmax(15), hmax(60), hmax(120)
    l5, l10, l30, l60, l120 = lmin(5), lmin(10), lmin(30), lmin(60), lmin(120)
    l15 = lmin(15)
    rng15 = (h15 - l15) / np.maximum(c, eps)
    rng30 = (S(h).rolling(30).max().to_numpy() - lmin(30)) / np.maximum(c, eps)
    rng60 = (h60 - l60) / np.maximum(c, eps)
    rng120 = (h120 - l120) / np.maximum(c, eps)
    comp = np.where(rng120 > 1e-6, rng15 / np.maximum(rng120, 1e-9), np.nan)

    sh = lambda a, k: np.concatenate([np.full(k, np.nan), a[:-k]]) if k < n else np.full(n, np.nan)  # noqa: E731
    # 저점 구조: 5분 저점 > 직전 5분 저점(15분 관점), 10분 저점의 3연속 상승(30분 관점)
    hl15 = np.where(np.arange(n) >= 9, (l5 > sh(l5, 5)).astype(float), np.nan)
    l10_p1, l10_p2 = sh(l10, 10), sh(l10, 20)
    hl30 = np.where(np.arange(n) >= 29,
                    (l10 > l10_p1).astype(float) + (l10_p1 > l10_p2).astype(float), np.nan)

    supdist30 = c / np.maximum(l30, eps) - 1.0
    ma5 = S(c).rolling(5).mean().to_numpy()
    ma20 = S(c).rolling(20).mean().to_numpy()
    ma_ratio = ma5 / np.maximum(ma20, eps) - 1.0
    ma20slope15 = ma20 / np.maximum(sh(ma20, 15), eps) - 1.0

    brk30 = c / np.maximum(sh(hmax(30), 1), eps) - 1.0
    brk60 = c / np.maximum(sh(hmax(60), 1), eps) - 1.0
    fill60 = S(g["has"].astype(float)).rolling(60).mean().to_numpy()

    return {
        "r5": ret(5), "r15": ret(15), "r30": ret(30), "r60": ret(60), "r120": ret(120),
        "vol15": vol15, "vol60": vol60,
        "volx": np.where(vol60 > 1e-9, vol15 / np.maximum(vol60, 1e-12), np.nan),
        "tv5": tv5, "tv30": tv30, "tv60": tv60, "tv120": tv120, "tvx": tvx,
        "ltv60": np.log1p(np.maximum(tv60, 0)),
        "rng15": rng15, "rng30": rng30, "rng60": rng60, "rng120": rng120, "comp": comp,
        "disthi60": c / np.maximum(h60, eps) - 1.0,
        "disthi120": c / np.maximum(h120, eps) - 1.0,
        "hl15": hl15, "hl30": hl30, "supdist30": supdist30,
        "ma_ratio": ma_ratio, "ma20slope15": ma20slope15, "brk30": brk30, "brk60": brk60,
        "fill60": fill60,
    }


def fwd_of_grid(g: dict, H: int) -> dict:
    o, h, l, c = g["o"], g["h"], g["l"], g["c"]
    n = g["n"]
    rmax = pd.Series(h).rolling(H).max().to_numpy()
    rmin = pd.Series(l).rolling(H).min().to_numpy()
    mfe = np.full(n, np.nan)
    mae = np.full(n, np.nan)
    gross = np.full(n, np.nan)
    k = n - H + 1
    if k > 0:
        base = np.maximum(o[:k], 1e-12)
        mfe[:k] = rmax[H - 1:] / base - 1.0
        mae[:k] = rmin[H - 1:] / base - 1.0
        gross[:k] = c[H - 1:] / base - 1.0
    return {"mfe": mfe, "mae": mae, "gross": gross}


# ══════════════════════════════════════════════════════ 사건·에피소드
def detect_events(t, c, h: int, thr: float) -> list[int]:
    n = len(t)
    if n <= h:
        return []
    ok = (t[h:] - t[:-h]) == h * 60
    r = c[h:] / np.maximum(c[:-h], 1e-12) - 1.0
    idx = np.where(ok & np.isfinite(r) & (r * 100.0 >= thr))[0] + h
    out, last = [], -10 ** 9          # 같은 급등은 h봉 안 1회만(57·58차 정의 동일)
    for i in idx:
        if i - last > h:
            out.append(int(i))
            last = int(i)
    return out


def build_episodes(ev_by_type: dict, bars: dict) -> list[dict]:
    by_mk: dict = {}
    for h, _thr in SURGES:
        for mk, idxs in (ev_by_type.get(h) or {}).items():
            t = bars[mk]["t"]
            for i in idxs:
                by_mk.setdefault(mk, []).append(
                    {"h": h, "i": int(i), "S": int(t[i]) - h * 60, "E": int(t[i])})
    eps: list[dict] = []
    for mk, evs in by_mk.items():
        evs.sort(key=lambda e: (e["S"], e["E"]))
        cur = None
        for e in evs:
            if cur is None or e["S"] > cur["end"]:
                if cur:
                    eps.append(cur)
                cur = {"mk": mk, "A": e["S"], "end": e["E"],
                       "types": {e["h"]}, "first_complete": e["E"]}
            else:
                cur["end"] = max(cur["end"], e["E"])
                cur["types"].add(e["h"])
                cur["first_complete"] = min(cur["first_complete"], e["E"])
        if cur:
            eps.append(cur)
    for ep in eps:
        ep["types"] = sorted(ep["types"])
        ep["surge5"] = bool(15 in ep["types"] or 60 in ep["types"])
        ep["A_kst"] = kst_str(ep["A"])
    eps.sort(key=lambda e: (e["mk"], e["A"]))
    return eps


# ══════════════════════════════════════════════════════ prep
def stage_prep(verbose: bool = True) -> dict:
    t_start = time.monotonic()
    bars = load_bars()
    mks = sorted(bars.keys())
    nmk = len(mks)
    cost = load_cost()
    jsave(OUT / "cost_used.json", cost)

    ev_by_type: dict = {}
    ev_stats: dict = {}
    for h, thr in SURGES:
        d, tot = {}, 0
        for mk in mks:
            b = bars[mk]
            idxs = detect_events(b["t"], b["c"], h, thr)
            if idxs:
                d[mk] = idxs
                tot += len(idxs)
        ev_by_type[h] = d
        ev_stats[SURGE_NAME[h]] = {"h": h, "thr": thr, "n_events": tot, "n_markets": len(d)}
    episodes = build_episodes(ev_by_type, bars)
    jsave(OUT / "events.json", {
        "built_kst": now_kst(), "types": ev_stats, "n_episodes": len(episodes),
        "n_surge5_episodes": sum(1 for e in episodes if e["surge5"]),
        "n_pop3_episodes": sum(1 for e in episodes if not e["surge5"]),
        "episodes": episodes,
    })

    gmin = min(int(b["t"][0]) for b in bars.values())
    gmax = max(int(b["t"][-1]) for b in bars.values())
    n_abs = (gmax - gmin) // 60 + 1
    t_lo = (int(math.ceil(gmin / TICK)) * TICK) + WARMUP_MIN * 60
    t_hi = gmax - FWD_MARGIN_MIN * 60
    ticks = np.arange(t_lo, t_hi + 1, TICK, dtype=np.int64)
    nT = len(ticks)
    tick_abs = ((ticks - gmin) // 60).astype(np.int64)

    RA = {k: np.full((nmk, n_abs), np.nan, dtype=np.float32) for k in RS_SRC}
    RMED = {k: np.full(n_abs, np.nan, dtype=np.float32) for k in RS_SRC}
    panel = {f: np.full((nmk, nT), np.nan, dtype=np.float32) for f in FEATS}
    fwd = {H: {k: np.full((nmk, nT), np.nan, dtype=np.float32)
               for k in ("mfe", "mae", "gross")} for H in HORIZONS}
    valid = np.zeros((nmk, nT), dtype=bool)
    ev_rows: dict = {h: [] for h, _ in SURGES}

    build_ms = 0.0
    for si, mk in enumerate(mks):
        b = bars[mk]
        t, o, h_, l_, c_, v_ = b["t"], b["o"], b["h"], b["l"], b["c"], b["v"]
        t1 = time.monotonic()
        g = to_grid(t, o, h_, l_, c_, v_)
        F = grid_features(g)
        build_ms += (time.monotonic() - t1) * 1000.0
        n = g["n"]
        off = (g["t0"] - gmin) // 60
        for k, src in RS_SRC.items():
            RA[k][si, off:off + n] = F[src].astype(np.float32)

        idx = (ticks - g["t0"]) // 60 - 1
        ok = (idx >= 0) & (idx < n)
        safe = np.clip(idx, 0, n - 1)
        ok &= np.isfinite(F["r60"][safe])
        valid[si] = ok
        for f in FEATS:
            if f.startswith("rs_"):
                continue
            panel[f][si] = np.where(ok, F[f][safe], np.nan).astype(np.float32)
        be = (ticks + ENTRY_DELAY - g["t0"]) // 60
        for H in HORIZONS:
            fw = fwd_of_grid(g, H)
            sok = ok & (be >= 0) & (be + H - 1 < n)
            sbe = np.clip(be, 0, n - 1)
            for key in mfe_key_triplet():
                fwd[H][key][si] = np.where(sok, fw[key][sbe], np.nan).astype(np.float32)

        for hh, _thr in SURGES:
            for i in (ev_by_type[hh].get(mk) or []):
                S = int(t[i]) - hh * 60
                j = (S - g["t0"]) // 60 - 1
                if j < 0 or j >= n:
                    continue
                row = {"mk": mk, "S": S, "E": int(t[i]), "abs_min": int((S - gmin) // 60)}
                for f in FEATS:
                    if f.startswith("rs_"):
                        continue
                    row[f] = r4(F[f][j])
                ev_rows[hh].append(row)

    # 횡단면 상대강도(절대분 기준)
    RAp = {}
    for k in RS_SRC:
        RAp[k] = col_pct(RA[k])
        with np.errstate(all="ignore"):
            RMED[k] = np.nanmedian(RA[k], axis=0)
        del RA[k]
    for si in range(nmk):
        for k in RS_SRC:
            panel[k][si] = RAp[k][si, tick_abs]
        panel["rs_med15"][si] = (panel["r15"][si] - RMED["rs_pct15"][tick_abs]).astype(np.float32)
        panel["rs_med60"][si] = (panel["r60"][si] - RMED["rs_pct60"][tick_abs]).astype(np.float32)

    for hh, _thr in SURGES:
        for row in ev_rows[hh]:
            si = mks.index(row["mk"]) if row["mk"] in mks else None
            am = row["abs_min"]
            if si is None or not (0 <= am < n_abs):
                continue
            for k in RS_SRC:
                row[k] = r4(RAp[k][si, am])
            row["rs_med15"] = r4(row.get("r15") - RMED["rs_pct15"][am]) if row.get("r15") is not None else None
            row["rs_med60"] = r4(row.get("r60") - RMED["rs_pct60"][am]) if row.get("r60") is not None else None

    X = np.stack([panel[f] for f in FEATS], axis=2)
    del panel
    np.savez(OUT / "panel.npz", X=X, valid=valid, ticks=ticks, mks=np.array(mks),
             **{f"fwd_{H}_{k}": fwd[H][k] for H in HORIZONS for k in mfe_key_triplet()})
    del X, RAp, RMED
    jsave(OUT / "event_rows.json",
          {SURGE_NAME[hh]: ev_rows[hh] for hh, _ in SURGES})

    meta = {
        "built_kst": now_kst(), "markets": nmk,
        "rows": int(sum(len(b["t"]) for b in bars.values())),
        "span_days": round((gmax - gmin) / 86400.0, 3),
        "span_kst": [kst_str(gmin), kst_str(gmax)],
        "n_ticks": int(nT), "tick_sec": TICK,
        "tick_kst": [kst_str(ticks[0]), kst_str(ticks[-1])],
        "valid_cells": int(valid.sum()), "valid_share": r4(float(valid.mean())),
        "elapsed_sec": r4(time.monotonic() - t_start, 1),
        "feature_build_ms_per_symbol": r4(build_ms / nmk, 2),
        "surges": ev_stats, "n_episodes": len(episodes),
        "n_surge5": sum(1 for e in episodes if e["surge5"]),
        "n_event_rows": {SURGE_NAME[hh]: len(ev_rows[hh]) for hh, _ in SURGES},
        "features": FEATS,
    }
    jsave(OUT / "prep_meta.json", meta)
    if verbose:
        print(json.dumps({k: meta[k] for k in ("markets", "rows", "span_days", "n_ticks",
                                               "valid_cells", "valid_share", "elapsed_sec",
                                               "feature_build_ms_per_symbol", "n_surge5")},
                         ensure_ascii=False))
    return meta


def mfe_key_triplet():
    return ("mfe", "mae", "gross")


# ══════════════════════════════════════════════════════ 공용 로딩
def load_panel():
    z = np.load(OUT / "panel.npz")
    X = z["X"]
    F = {f: X[:, :, i] for i, f in enumerate(FEATS)}
    mks = [str(m) for m in z["mks"]]
    ticks = z["ticks"]
    valid = z["valid"]
    fwd = {H: {k: z[f"fwd_{H}_{k}"] for k in mfe_key_triplet()} for H in HORIZONS}
    return {"F": F, "mks": mks, "ticks": ticks, "valid": valid, "fwd": fwd}


def dev_mask(ticks) -> np.ndarray:
    return np.asarray(ticks) < int(DEV_CUT.timestamp())


def eps_by_market(episodes) -> dict:
    d: dict = {}
    for e in episodes:
        d.setdefault(e["mk"], []).append(e)
    return d


def anchor_arrays(ep_by_mk: dict, mks: list, which: str = "surge5"):
    return {mk: np.array(sorted(e["A"] for e in ep_by_mk.get(mk, [])
                               if e["surge5"] == (which == "surge5")), dtype=np.int64)
            for mk in mks}


def near_surge_mask(ep_by_mk: dict, mks: list, ticks, pad: int = 7200) -> np.ndarray:
    """급등 에피소드 시작 A 2h 이내(전후) 틱은 대조군에서 제외."""
    nmk, nT = len(mks), len(ticks)
    out = np.zeros((nmk, nT), dtype=bool)
    for si, mk in enumerate(mks):
        A = np.array(sorted(e["A"] for e in ep_by_mk.get(mk, [])), dtype=np.int64)
        if A.size == 0:
            continue
        lo = np.searchsorted(A, ticks - pad, side="left")
        hi = np.searchsorted(A, ticks + pad, side="right")
        out[si] = hi > lo
    return out


def y_surge_mask(anchor: dict, mks: list, ticks, horizon: int = 7200,
                 min_lead: int = 0) -> np.ndarray:
    """y=1: 같은 종목 급등 에피소드 시작 A가 (tick+min_lead, tick+horizon] 안에 있음."""
    nmk, nT = len(mks), len(ticks)
    out = np.zeros((nmk, nT), dtype=bool)
    for si, mk in enumerate(mks):
        A = anchor.get(mk, np.array([], dtype=np.int64))
        if A.size == 0:
            continue
        lo = np.searchsorted(A, ticks + min_lead, side="right")
        has = lo < A.size
        sel = np.where(has)[0]
        ok = np.zeros(nT, dtype=bool)
        ok[sel] = (A[lo[sel]] - ticks[sel]) <= horizon
        out[si] = ok
    return out


def first_of_runs(row: np.ndarray, gap: int) -> np.ndarray:
    idx = np.where(row)[0]
    if idx.size == 0:
        return idx
    keep = [int(idx[0])]
    last = int(idx[0])
    for i in idx[1:]:
        if i - last > gap:
            keep.append(int(i))
            last = int(i)
    return np.array(keep, dtype=np.int64)


def next_tick(x: float) -> float:
    return float(math.ceil(x / TICK) * TICK)


def receipt_map() -> dict:
    """(market, bar_ts) → 최소 수신시각. 없으면 키 없음."""
    out: dict = {}
    try:
        con = sqlite3.connect(f"file:{OPS_DB}?mode=ro", uri=True)
        con.execute("PRAGMA query_only=1")
        for mk, ts, recv in con.execute(
                "select market, bar_ts, min(received_at) from bar_receipts group by market, bar_ts"):
            out[(str(mk), int(ts))] = int(recv)
        con.close()
    except Exception as e:  # noqa: BLE001
        print(json.dumps({"receipt_error": str(e)[:200]}, ensure_ascii=False))
    return out


# ══════════════════════════════════════════════════════ item2
VARIANTS = {
    "A_brk30": {"desc": "30분 고점 돌파 + 거래대금 2배 + 15분 +0.3%",
               "f": lambda F, ne: (F["brk30"] > 0) & (F["tvx"] >= 2.0) & (F["r15"] > 0.003) & ne},
    "B_hl_vol": {"desc": "저점 상승 + 거래대금 1.5배 + 15분 +0.3% + MA5>MA20",
                "f": lambda F, ne: (F["hl15"] >= 1) & (F["tvx"] >= 1.5) & (F["r15"] > 0.003) & (F["ma_ratio"] > 0) & ne},
    "C_comp": {"desc": "횡보압축(comp≤0.6) + 거래대금 2배 + 60분 상승 + MA 위",
              "f": lambda F, ne: (F["comp"] <= 0.6) & (F["tvx"] >= 2.0) & (F["r60"] > 0) & (F["ma_ratio"] > 0) & ne},
    "D_combo": {"desc": "15분 +0.3% + 거래대금 1.5배 + 저점상승 + MA 위 + 60분 고점 −1% 이내",
               "f": lambda F, ne: (F["r15"] > 0.003) & (F["tvx"] >= 1.5) & (F["hl15"] >= 1) & (F["ma_ratio"] > 0) & (F["brk60"] > -0.01) & ne},
    "E_lowonly": {"desc": "저점 상승 + 거래대금 1.3배 + 5분 상승 + MA 위(돌파 미요구)",
                  "f": lambda F, ne: (F["hl15"] >= 1) & (F["tvx"] >= 1.3) & (F["r5"] > 0) & (F["ma_ratio"] > 0) & ne},
}


def sanitize(F: dict) -> dict:
    return {k: np.nan_to_num(v, nan=-9e9, posinf=9e9, neginf=-9e9) for k, v in F.items()}


def variant_flags(F: dict, valid: np.ndarray, name: str, cooldown: int = 12,
                  max_r5_30m: float = 0.03) -> np.ndarray:
    Fs = sanitize(F)
    r5max = roll_max_T(Fs["r5"], 6)
    ne = (r5max < max_r5_30m) & valid          # 이미 급등 중이 아닐 것
    raw = VARIANTS[name]["f"](Fs, ne) & valid
    out = np.zeros_like(raw)
    for si in range(raw.shape[0]):
        idx = first_of_runs(raw[si], cooldown)
        out[si, idx] = True
    return out


def stage_item2() -> dict:
    t00 = time.monotonic()
    P = load_panel()
    F, mks, ticks = P["F"], P["mks"], P["ticks"]
    valid, fwd = P["valid"], P["fwd"]
    evs = jload(OUT / "events.json", {}) or {}
    eps = evs.get("episodes") or []
    ep_by_mk = eps_by_market(eps)
    anchors = anchor_arrays(ep_by_mk, mks, "surge5")
    dev = dev_mask(ticks)
    y1 = y_surge_mask(anchors, mks, ticks, horizon=7200, min_lead=0)
    y_pre = y_surge_mask(anchors, mks, ticks, horizon=7200, min_lead=ENTRY_DELAY)
    mfe120 = fwd[120]["mfe"]
    gross60 = fwd[60]["gross"]
    cost = load_cost()
    cost_full = np.array([cost_pct(cost, mk, "full") for mk in mks], dtype=np.float32)[:, None]

    res = {"built_kst": now_kst(), "defs": {
        "y": "같은 종목 surge5 에피소드 시작 A가 (tick, tick+120분] 안",
        "not_extended": "최근 30분 내 5분 +3% 없음",
        "cooldown": "동일 종목 60분",
        "groups": "surge=y1 / mild=비급등 & 120분 MFE ≥ +1% / flat=그 외",
    }, "variants": {}}

    n_valid = int(valid.sum())
    base_all = r4(float(y1[valid].mean()))
    liq_ok = valid & (np.nan_to_num(F["tv60"], nan=0) >= LIQ_MIN_KRW)
    base_liq = r4(float(y1[liq_ok].mean())) if liq_ok.sum() else None
    res["base_rates"] = {"all_valid": base_all, "liquid_only": base_liq,
                        "n_liquid_cells": int(liq_ok.sum())}

    flags = {}
    for name in VARIANTS:
        fl = variant_flags(F, valid, name)
        flags[name] = fl
        tr = np.argwhere(fl)
        nd = int((fl & dev[None, :]).sum())
        no = int((fl & (~dev)[None, :]).sum())
        n = int(fl.sum())
        v = {"desc": VARIANTS[name]["desc"], "n_triggers": n, "n_dev": nd, "n_oos": no}
        if n:
            yy = y1[tr[:, 0], tr[:, 1]]
            gg = gross60[tr[:, 0], tr[:, 1]]
            net = gg - np.array([cost_pct(cost, mks[s]) for s in tr[:, 0]])
            dd = dev[tr[:, 1]]
            v.update({
                "precision": r4(yy.mean()),
                "mean_gross60_pct": r4(np.nanmean(gg)),
                "mean_net60_pct": r4(np.nanmean(net)),
                "mfe120_median_pct": r4(np.nanmedian(mfe120[tr[:, 0], tr[:, 1]])),
                "dev_precision": r4(yy[dd].mean()) if dd.any() else None,
                "oos_precision": r4(yy[~dd].mean()) if (~dd).any() else None,
                "dev_net60": r4(np.nanmean(net[dd])) if dd.any() else None,
                "oos_net60": r4(np.nanmean(net[~dd])) if (~dd).any() else None,
                "triggers_per_day": r4(n / 13.259),
            })
            # 동일종목 기준선(기기·유동성 효과 제거)
            syms = np.unique(tr[:, 0])
            sub = y1[syms][valid[syms]]
            v["base_same_symbol"] = r4(float(sub.mean())) if sub.size else None
            if v["base_same_symbol"]:
                v["lift_same_symbol"] = r4(v["precision"] / v["base_same_symbol"])
        res["variants"][name] = v

    # 변형 선택: DEV 순수익 최대(최소 150건), 동률이면 lift
    cands = [(k, v) for k, v in res["variants"].items()
             if v.get("n_dev", 0) >= 150 and v.get("dev_net60") is not None]
    cands.sort(key=lambda kv: (kv[1]["dev_net60"], kv[1].get("lift_same_symbol") or 0), reverse=True)
    best = cands[0][0] if cands else max(res["variants"], key=lambda k: res["variants"][k]["n_triggers"])
    res["selected"] = {"variant": best, "rule": "DEV 순수익(60분 보유, 비용차감) 최대 · 최소 150건"}
    fl = flags[best]

    # 3군 비교(트리거 시점)
    tr = np.argwhere(fl)
    yy = y1[tr[:, 0], tr[:, 1]]
    mm = mfe120[tr[:, 0], tr[:, 1]]
    grp = np.where(yy, "surge", np.where(np.nan_to_num(mm, nan=-9) >= 0.01, "mild", "flat"))
    res["groups_at_triggers"] = {"variant": best, "counts": {g: int((grp == g).sum())
                                                              for g in ("surge", "mild", "flat")},
                                "share": {g: r4((grp == g).mean()) for g in ("surge", "mild", "flat")}}
    CMP = ["r5", "r15", "r30", "r60", "r120", "tvx", "ltv60", "volx", "comp", "hl15", "hl30",
           "supdist30", "disthi60", "fill60", "rs_pct15", "rs_pct60", "ma_ratio", "brk30"]
    cmp_tbl = {}
    dd = dev[tr[:, 1]]
    for f in CMP:
        vals = F[f][tr[:, 0], tr[:, 1]]
        row = {}
        for g in ("surge", "mild", "flat"):
            row[g] = q(vals[grp == g])
        row["auc_surge_vs_mild"] = auc(vals[(grp == "surge") & dd], vals[(grp == "mild") & dd])
        row["auc_surge_vs_mild_oos"] = auc(vals[(grp == "surge") & (~dd)], vals[(grp == "mild") & (~dd)])
        row["auc_surge_vs_flat_oos"] = auc(vals[(grp == "surge") & (~dd)], vals[(grp == "flat") & (~dd)])
        cmp_tbl[f] = row
    res["feature_compare"] = cmp_tbl

    # surge vs mild 판별 모형(DEV 학습 → OOS AUC)
    sel_feats = ["r15", "r60", "tvx", "comp", "hl15", "hl30", "supdist30", "disthi60",
                 "volx", "fill60", "rs_pct15", "ltv60"]
    sel = (grp != "flat")
    Xs = np.column_stack([F[f][tr[sel, 0], tr[sel, 1]] for f in sel_feats])
    ys = (grp[sel] == "surge").astype(np.float32)
    dd2 = dev[tr[sel, 1]]
    okx = np.isfinite(Xs).all(axis=1)
    mu = np.nanmean(Xs[okx & dd2], axis=0)
    sd = np.nanstd(Xs[okx & dd2], axis=0)
    sd[sd == 0] = 1.0
    Xz = (Xs - mu) / sd
    m = fit_logit(Xz[okx & dd2], ys[okx & dd2], lam=2.0, iters=30)
    pz = logit_predict(m, np.nan_to_num(Xz, nan=0.0))
    auc_dev = auc(pz[okx & dd2 & (ys == 1)], pz[okx & dd2 & (ys == 0)])
    auc_oos = auc(pz[okx & (~dd2) & (ys == 1)], pz[okx & (~dd2) & (ys == 0)])
    res["surge_vs_mild_model"] = {
        "features": sel_feats, "coef_z": dict(zip(sel_feats, [r4(x, 3) for x in m["w"][1:]])),
        "dev_auc": auc_dev, "oos_auc": auc_oos,
        "n_dev": int((okx & dd2).sum()), "n_oos": int((okx & (~dd2)).sum()),
        "note": "표준화 계수 = 1 SD 변화당 로그오즈. 양수면 급등(대폭등) 쪽."}

    # ── 실시간 식별성: 에피소드별 최초 전조 → 선행시간
    recv = receipt_map()
    rlags = []
    ep_rows = []
    for ep in eps:
        if not ep["surge5"]:
            continue
        mk = ep["mk"]
        si = mks.index(mk)
        A = ep["A"]
        cand = np.where(fl[si])[0]
        if cand.size == 0:
            ep_rows.append({"mk": mk, "A": A, "lead_dec": None})
            continue
        tt = ticks[cand]
        ok = (tt >= A - 7200) & (tt < A)
        if not ok.any():
            ep_rows.append({"mk": mk, "A": A, "lead_dec": None})
            continue
        ti = int(cand[np.where(ok)[0][0]])
        t_dec = int(ticks[ti])
        lead_dec = (A - t_dec) / 60.0
        lead_exec = (A - (t_dec + ENTRY_DELAY)) / 60.0
        bar_ts = t_dec - 60
        rv = recv.get((mk, bar_ts))
        if rv is not None:
            rlags.append(rv - t_dec)
            lead_rec = (A - next_tick(max(t_dec, rv))) / 60.0
        else:
            lead_rec = None
        # 수신 지연 p50 가정 적용(전 표본 민감도)
        lead_rec50 = (A - next_tick(t_dec + 199.0)) / 60.0
        ep_rows.append({"mk": mk, "A": A, "ti": ti, "lead_dec": r4(lead_dec, 1),
                        "lead_exec": r4(lead_exec, 1), "lead_rec": r4(lead_rec, 1),
                        "lead_rec50": r4(lead_rec50, 1), "has_receipt": rv is not None})
    ld = np.array([r["lead_dec"] for r in ep_rows if r.get("lead_dec") is not None], dtype=float)
    le = np.array([r["lead_exec"] for r in ep_rows if r.get("lead_exec") is not None], dtype=float)
    lr = np.array([r["lead_rec"] for r in ep_rows if r.get("lead_rec") is not None], dtype=float)
    lr50 = np.array([r["lead_rec50"] for r in ep_rows if r.get("lead_rec50") is not None], dtype=float)
    n_ep = len([e for e in eps if e["surge5"]])

    def lead_block(a):
        return {"n": int(a.size), "median": r4(np.median(a), 1) if a.size else None,
                "p25": r4(np.percentile(a, 25), 1) if a.size else None,
                "p75": r4(np.percentile(a, 75), 1) if a.size else None,
                "share_ge_30": r4((a >= 30).mean()) if a.size else None,
                "share_ge_60": r4((a >= 60).mean()) if a.size else None,
                "share_ge_120": r4((a >= 120).mean()) if a.size else None,
                "share_30_120": r4(((a >= 30) & (a <= 120)).mean()) if a.size else None,
                "share_le_0": r4((a <= 0).mean()) if a.size else None}

    res["identifiability"] = {
        "n_surge5_episodes": n_ep,
        "discovered": int(ld.size),
        "discovery_rate": r4(ld.size / n_ep) if n_ep else None,
        "lead_decision_min": lead_block(ld),
        "lead_executable_min": lead_block(le),
        "lead_receipt_min": lead_block(lr),
        "lead_receipt50_assumed_min": lead_block(lr50),
        "receipt_coverage": {"episodes_with_receipt": int(len(lr)),
                             "of_discovered": int(ld.size),
                             "bar_lag_sec_median": r4(np.median(rlags), 0) if rlags else None},
        "headline_discovery_30_120_pct": r4(((ld >= 30) & (ld <= 120)).mean()) if ld.size else None,
    }
    jsave(OUT / "item2_episodes.json", ep_rows[:4000])
    res["elapsed_sec"] = r4(time.monotonic() - t00, 1)
    jsave(OUT / "item2.json", res)
    print(json.dumps({"base": res["base_rates"], "selected": best,
                      "variants": {k: {kk: vv for kk, vv in v.items() if kk != "desc"}
                                   for k, v in res["variants"].items()},
                      "ident": res["identifiability"]}, ensure_ascii=False)[:2600])
    return res


# ══════════════════════════════════════════════════════ item1
def stage_item1() -> dict:
    t0m = time.monotonic()
    ev = jload(OUT / "event_rows.json", {}) or {}
    evs = jload(OUT / "events.json", {}) or {}
    P = load_panel()
    F, mks, ticks = P["F"], P["mks"], P["ticks"]
    ep_by_mk = eps_by_market(evs.get("episodes") or [])
    near = near_surge_mask(ep_by_mk, mks, ticks, pad=7200)
    ctrl = (~near) & P["valid"]
    rng = np.random.default_rng(59)
    cs = rng.choice(np.where(ctrl.ravel())[0], size=min(60000, int(ctrl.sum())), replace=False)
    ctrl_idx = (cs // len(ticks), cs % len(ticks))

    MAP = {
        15: {"price": "r15", "value": "tv30", "tvx": "tvx", "rs_pct": "rs_pct15",
             "rs_med": "rs_med15", "vol": "rng15"},
        30: {"price": "r30", "value": "tv30", "tvx": "tvx", "rs_pct": "rs_pct30",
             "rs_med": "rs_med15", "vol": "rng30"},
        60: {"price": "r60", "value": "tv60", "tvx": "tvx", "rs_pct": "rs_pct60",
             "rs_med": "rs_med60", "vol": "rng60"},
        120: {"price": "r120", "value": "tv120", "tvx": "tvx", "rs_pct": "rs_pct120",
              "rs_med": "rs_med60", "vol": "rng120"},
    }
    STRUCT = ["hl15", "hl30", "supdist30", "comp", "disthi60", "volx", "fill60"]

    # 동일종목 내 백분위(기기·유동성 효과 제거): 급등 전 값이 그 종목의 조용한 시각 분포에서
    # 어느 위치인가. 0.5 = 차이 없음, 1.0 = 항상 최고.
    quiet = P["valid"] & (~near)
    sym_sorted = {}
    for si, mk in enumerate(mks):
        col = P["F"]
        idxs = np.where(quiet[si])[0]
        sym_sorted[mk] = {f: np.sort(F[f][si, idxs][np.isfinite(F[f][si, idxs])])
                          for f in FEATS}

    def same_symbol_pct(mk: str, f: str, v: float):
        arr = sym_sorted.get(mk, {}).get(f)
        if arr is None or arr.size < 30 or v is None or not np.isfinite(v):
            return None
        return float(np.searchsorted(arr, v, side="right") / arr.size)

    out = {"built_kst": now_kst(), "n_control_cells": int(ctrl.sum()),
           "control_rule": "급등 에피소드 시작 A의 전후 2시간 밖 + 특징 유효 셀",
           "by_type": {}}
    for tname, rows in ev.items():
        if not rows:
            continue
        ent = {"n_events": len(rows), "windows": {}, "structure_at_S": {}}
        for W, mp in MAP.items():
            w = {}
            for role, f in mp.items():
                a = np.array([r.get(f) for r in rows if r.get(f) is not None], dtype=float)
                c = F[f][ctrl_idx[0], ctrl_idx[1]]
                w[role] = {"feature": f, "event": q(a), "control": q(c), "auc": auc(a, c),
                           "median_lift": r4(np.nanmedian(a) / np.nanmedian(c))
                           if np.nanmedian(c) not in (0, None) and np.isfinite(np.nanmedian(c)) else None}
            ent["windows"][str(W)] = w
        for f in STRUCT:
            a = np.array([r.get(f) for r in rows if r.get(f) is not None], dtype=float)
            c = F[f][ctrl_idx[0], ctrl_idx[1]]
            ent["structure_at_S"][f] = {"event": q(a), "control": q(c), "auc": auc(a, c)}
        # 동일종목 내 백분위(유동성·기기 효과 제거한 진짜 전조)
        ss = {}
        for f in FEATS:
            vals = [same_symbol_pct(r["mk"], f, r.get(f)) for r in rows]
            vals = np.array([v for v in vals if v is not None], dtype=float)
            if vals.size:
                ss[f] = {"n": int(vals.size), "mean_pct": r4(vals.mean()),
                         "median_pct": r4(np.median(vals)),
                         "share_ge_0.8": r4((vals >= 0.8).mean()),
                         "share_ge_0.95": r4((vals >= 0.95).mean())}
        ent["same_symbol_pct"] = ss
        out["by_type"][tname] = ent
    out["elapsed_sec"] = r4(time.monotonic() - t0m, 1)
    jsave(OUT / "item1.json", out)
    print(json.dumps({k: {"n": v["n_events"],
                          "r15": (v["windows"]["15"]["price"]["event"].get("p50"),
                                  v["windows"]["15"]["price"]["control"].get("p50"),
                                  v["windows"]["15"]["price"]["auc"])}
                    for k, v in out["by_type"].items()}, ensure_ascii=False))
    return out


# ══════════════════════════════════════════════════════ item3
TRIGGER_FEATS = ["r15", "r30", "r60", "tvx", "comp", "hl15", "hl30", "supdist30",
                 "disthi60", "volx", "fill60", "rs_pct15", "rs_pct60", "ltv60"]
PORT_H = (15, 30, 60, 120, 180, 240)
P_THR_Q = (0.0, 0.5, 0.8, 0.9, 0.95)
N_DAYS = 13.259
DEV_DAY = "2026-11-18"


def train_trigger_model(F: dict, flags: np.ndarray, y1: np.ndarray, dev: np.ndarray) -> dict:
    """전조 트리거 셀에서 '120분 내 급등 시작' 확률 모형(DEV 학습)."""
    idx = np.argwhere(flags)
    X = np.column_stack([np.asarray(F[f][idx[:, 0], idx[:, 1]], dtype=float) for f in TRIGGER_FEATS])
    y = y1[idx[:, 0], idx[:, 1]].astype(np.float64)
    dd = dev[idx[:, 1]]
    ok = np.isfinite(X).all(axis=1)
    tr = dd & ok
    mu = X[tr].mean(axis=0)
    sd = X[tr].std(axis=0)
    sd[sd == 0] = 1.0
    Xz = np.clip((X - mu) / sd, -8, 8)
    Xz = np.nan_to_num(Xz, nan=0.0, posinf=8.0, neginf=-8.0)
    m = fit_logit(Xz[tr], y[tr], lam=8.0, iters=40)
    p = logit_predict(m, Xz)
    te = (~dd) & ok
    return {"idx": idx, "p": p, "y": y, "dev": dd, "ok": ok, "model": m,
            "auc_dev": auc(p[tr & (y == 1)], p[tr & (y == 0)]),
            "auc_oos": auc(p[te & (y == 1)], p[te & (y == 0)]),
            "n_train": int(tr.sum()), "n_pos_train": int((tr & (y == 1)).sum()),
            "n_oos": int(te.sum()), "n_pos_oos": int((te & (y == 1)).sum())}


def calib_table(p: np.ndarray, y: np.ndarray, mask: np.ndarray, nb: int = 10) -> dict:
    pp, yy = p[mask], y[mask]
    if pp.size < 50:
        return {}
    qs = np.quantile(pp, np.linspace(0.0, 1.0, nb + 1))
    qs[0] -= 1e-9
    qs[-1] += 1e-9
    out = {}
    for b in range(nb):
        s = (pp >= qs[b]) & (pp < qs[b + 1])
        if s.sum():
            out[str(b + 1)] = {"n": int(s.sum()), "p_mean": r4(float(pp[s].mean()), 5),
                               "y_rate": r4(float(yy[s].mean()))}
    return out


def run_portfolio(flags: np.ndarray, Pm: np.ndarray, fwd: dict, ticks, mks, cost: dict,
                  H: int, thr: float, liq: np.ndarray, kind: str = "full",
                  tag: str = "") -> dict:
    """5분 틱 시뮬레이션: 일 15건 예산 + 동시 3종목 + 확률 내림차순 진입."""
    nmk, nT = flags.shape
    step = H // 5
    gross, mfe, mae = fwd[H]["gross"], fwd[H]["mfe"], fwd[H]["mae"]
    day_used: dict = {}
    positions: list = []
    trades: list = []
    blocked: list = []
    conc = np.zeros(nT, dtype=np.int16)
    for ti in range(nT):
        if positions:
            positions = [x for x in positions if x > ti]
        day = day_of(ticks[ti])
        used = day_used.get(day, 0)
        cand = (np.where(flags[:, ti] & liq[:, ti] & (Pm[:, ti] >= thr))[0]
                if used < BUDGET_PER_DAY else np.array([], dtype=np.int64))
        if cand.size:
            order = cand[np.argsort(-Pm[cand, ti], kind="stable")]
            for s in order:
                g = gross[s, ti]
                if not np.isfinite(g):
                    continue
                c = cost_pct(cost, mks[s], kind)
                net = float(g) * 100.0 - c
                if used >= BUDGET_PER_DAY:
                    blocked.append({"ti": int(ti), "day": day, "mk": mks[s], "net": r4(net),
                                    "p": r4(float(Pm[s, ti]), 5), "why": "budget"})
                    continue
                if len(positions) >= MAX_POSITIONS:
                    blocked.append({"ti": int(ti), "day": day, "mk": mks[s], "net": r4(net),
                                    "p": r4(float(Pm[s, ti]), 5), "why": "slot"})
                    continue
                positions.append(ti + 1 + step)
                day_used[day] = used + 1
                used += 1
                trades.append({"ti": int(ti), "si": int(s), "mk": mks[s], "day": day,
                               "p": r4(float(Pm[s, ti]), 5), "gross": r4(float(g) * 100.0),
                               "net": r4(net),
                               "net_light": r4(float(g) * 100.0 - cost_pct(cost, mks[s], "light")),
                               "mfe": r4(float(mfe[s, ti]) * 100.0),
                               "mae": r4(float(mae[s, ti]) * 100.0)})
        conc[ti] = min(len(positions), MAX_POSITIONS)

    net = np.array([t["net"] for t in trades], dtype=float)
    netl = np.array([t["net_light"] for t in trades], dtype=float)
    tday = np.array([t["day"] for t in trades])
    lo, hi, mu = boot_ci(net, tday)
    anet = np.array([t["net"] for t in trades] + [b["net"] for b in blocked], dtype=float)
    aday = np.array([t["day"] for t in trades] + [b["day"] for b in blocked])
    alo, ahi, amu = boot_ci(anet, aday)
    bb = np.array([b["net"] for b in blocked if b["why"] == "budget"], dtype=float)
    bs = np.array([b["net"] for b in blocked if b["why"] == "slot"], dtype=float)
    oo = np.array([t["day"] >= DEV_DAY for t in trades], dtype=bool)
    olo = ohi = omu = None
    if oo.any():
        olo, ohi, omu = boot_ci(net[oo], tday[oo])
    dlo = dhi = dmu = None
    if (~oo).any():
        dlo, dhi, dmu = boot_ci(net[~oo], tday[~oo])
    mf = np.array([t["mfe"] for t in trades], dtype=float)
    cst = np.array([cost_pct(cost, mks[t["si"]], kind) for t in trades], dtype=float)
    # 날짜별 마지막 체결 시각(예산 소진일만)
    worst = {}
    for t in trades:
        worst[t["day"]] = t
    exh_h = sorted(int(datetime.fromtimestamp(float(ticks[t["ti"]]), KST).hour) for d, t in worst.items()
                   if day_used.get(d, 0) >= BUDGET_PER_DAY)
    return {
        "tag": tag, "H_min": H, "thr": r4(thr, 6), "n_trades": len(trades),
        "trades_per_day": r4(len(trades) / N_DAYS),
        "gross_mean_pct": r4(np.mean([t["gross"] for t in trades])) if trades else None,
        "cost_pct_mean": r4(float(np.mean(cst))) if trades else None,
        "net_mean_pct": mu, "net_ci95": [lo, hi],
        "net_median_pct": r4(np.median(net)) if trades else None,
        "net_light_mean_pct": r4(np.mean(netl)) if trades else None,
        "n_attempts": int(anet.size), "per_attempt_net_pct": amu,
        "per_attempt_ci95": [alo, ahi],
        "n_blocked": len(blocked), "n_blocked_budget": int(bb.size), "n_blocked_slot": int(bs.size),
        "blocked_mean_net_budget": r4(float(np.mean(bb))) if bb.size else None,
        "blocked_mean_net_slot": r4(float(np.mean(bs))) if bs.size else None,
        "hit_gt0": r4(float(np.mean(net > 0))) if trades else None,
        "hit_ge_1pct": r4(float(np.mean(net >= 1.0))) if trades else None,
        "hit_ge_2pct": r4(float(np.mean(net >= 2.0))) if trades else None,
        "mfe_median_pct": r4(float(np.median(mf))) if trades else None,
        "mae_median_pct": r4(float(np.median([t["mae"] for t in trades]))) if trades else None,
        "share_mfe_ge_cost": r4(float(np.mean(mf >= cst))) if trades else None,
        "dev_net_pct": dmu, "dev_ci95": [dlo, dhi], "n_dev_trades": int((~oo).sum()),
        "oos_net_pct": omu, "oos_ci95": [olo, ohi], "n_oos_trades": int(oo.sum()),
        "occupancy_mean": r4(float(conc.mean()) / MAX_POSITIONS),
        "share_ticks_full": r4(float((conc == MAX_POSITIONS).mean())),
        "budget_exhausted_hour_median": (sorted(exh_h)[len(exh_h) // 2] if exh_h else None),
        "days_budget_bound": int(len(exh_h)), "trades": trades[:800],
    }


def capital_lock(trades: list, ticks, cost: dict, H: int) -> dict:
    """자금묶임: 진입가 아래 체류 분, +1% 도달 시간, 미달성 시간 = 자금이 묶인 채 성과 0."""
    bars = load_bars()
    cache: dict = {}
    rows = []
    for t in trades:
        mk = t["mk"]
        if mk not in cache:
            b = bars.get(mk)
            if not b:
                continue
            cache[mk] = to_grid(b["t"], b["o"], b["h"], b["l"], b["c"], b["v"])
        g = cache[mk]
        be = int((ticks[t["ti"]] + ENTRY_DELAY - g["t0"]) // 60)
        if be < 0 or be + H > g["n"]:
            continue
        entry = float(g["o"][be])
        cl = g["c"][be:be + H]
        hi = g["h"][be:be + H]
        below = int((cl < entry).sum())
        up1 = np.where(cl >= entry * 1.01)[0]
        up2 = np.where(hi >= entry * 1.02)[0]
        mfe = float(np.max(hi) / entry - 1.0) * 100.0
        rows.append({"below": below, "t_up1": int(up1[0]) + 1 if up1.size else None,
                     "t_up2": int(up2[0]) + 1 if up2.size else None,
                     "mfe": mfe, "net": t["net"], "p": t.get("p"),
                     "mae": t.get("mae")})
    if not rows:
        return {"n": 0}
    below = np.array([x["below"] for x in rows], dtype=float)
    tu1 = np.array([x["t_up1"] for x in rows if x["t_up1"] is not None], dtype=float)
    mfe = np.array([x["mfe"] for x in rows], dtype=float)
    net = np.array([x["net"] for x in rows], dtype=float)
    n = len(rows)
    slot_min = n * H
    never1 = float(np.mean([x["t_up1"] is None for x in rows]))
    wrong = [x for x in rows if x["t_up1"] is None]
    right = [x for x in rows if x["t_up1"] is not None]
    return {
        "n": n, "H_min": H,
        "slot_minutes": int(slot_min),
        "slot_minutes_per_day": r4(slot_min / N_DAYS, 1),
        "below_entry_min_mean": r4(float(below.mean()), 1),
        "below_entry_share_of_hold": r4(float(below.mean()) / H),
        "under_water_minutes_per_day": r4(float(below.sum()) / N_DAYS, 1),
        "share_never_up1": r4(never1),
        "minutes_to_up1_median": r4(float(np.median(tu1)), 1) if tu1.size else None,
        "minutes_to_up1_p25": r4(float(np.percentile(tu1, 25)), 1) if tu1.size else None,
        "minutes_to_up1_p75": r4(float(np.percentile(tu1, 75)), 1) if tu1.size else None,
        "wasted_min_per_trade": r4(H * never1, 1),
        "wasted_min_per_day": r4(H * never1 * n / N_DAYS, 1),
        "wrong_n": len(wrong), "wrong_net_mean_pct": r4(float(np.mean([x["net"] for x in wrong]))) if wrong else None,
        "wrong_mfe_median_pct": r4(float(np.median([x["mfe"] for x in wrong]))) if wrong else None,
        "right_n": len(right), "right_net_mean_pct": r4(float(np.mean([x["net"] for x in right]))) if right else None,
        "mfe_median_pct": r4(float(np.median(mfe))),
        "net_per_slot_minute": r4(float(net.sum()) / max(slot_min, 1), 6),
        "efficiency_pct_per_day_per_slot": r4(float(net.sum()) / N_DAYS / MAX_POSITIONS, 3),
        "note": "자금묶임 = 3슬롯을 점유한 채 진입가 아래로 체류한 시간 + +1%에 도달하지 못해 "
                "성과 없이 반납한 시간. 잘못된 예측 1건 = 슬롯 1개를 H분 통째로 잠금.",
    }


def oracle_ceiling(eps: list, cost: dict) -> dict:
    """완벽한 타이밍(급등 창 시작 A 봉 시가 매수) 상한 — 전략 성과와의 간극 측정."""
    bars = load_bars()
    cache: dict = {}
    mfe, r2, r5, r10, g60, g120, n = [], [], [], [], [], [], 0
    tgt_net = {"2pct": [], "5pct": []}
    mk_list = []
    for ep in eps:
        if not ep.get("surge5"):
            continue
        mk = ep["mk"]
        if mk not in cache:
            b = bars.get(mk)
            if not b:
                continue
            cache[mk] = to_grid(b["t"], b["o"], b["h"], b["l"], b["c"], b["v"])
        g = cache[mk]
        be = int((int(ep["A"]) - g["t0"]) // 60)
        if be < 0 or be + 121 > g["n"]:
            continue
        entry = float(g["o"][be])
        if not np.isfinite(entry) or entry <= 0:
            continue
        n += 1
        mk_list.append(mk)
        hh = g["h"][be:be + 121]
        cc = g["c"][be:be + 121]
        rr = hh / entry - 1.0
        mfe.append(float(np.max(rr)) * 100.0)
        r2.append(bool((rr >= 0.02).any()))
        r5.append(bool((rr >= 0.05).any()))
        r10.append(bool((rr >= 0.10).any()))
        g60.append(float(cc[59] / entry - 1.0) * 100.0)
        g120.append(float(cc[120] / entry - 1.0) * 100.0)
        for key, tgt in (("2pct", 0.02), ("5pct", 0.05)):
            i = np.argmax(rr >= tgt) if (rr >= tgt).any() else None
            px = float(cc[int(i)]) if i is not None else float(cc[-1])
            tgt_net[key].append((px / entry - 1.0) * 100.0)
    if n == 0:
        return {"n_episodes": 0}
    cst = float(np.mean([cost_pct(cost, mk) for mk in mk_list]))
    out = {
        "n_episodes": n,
        "entry": "급등 창 시작 A 봉 시가(사후 완벽 타이밍)",
        "mfe120_median_pct": r4(float(np.median(mfe))),
        "mfe120_mean_pct": r4(float(np.mean(mfe))),
        "share_reach_2pct": r4(float(np.mean(r2))),
        "share_reach_5pct": r4(float(np.mean(r5))),
        "share_reach_10pct": r4(float(np.mean(r10))),
        "gross60_median_pct": r4(float(np.median(g60))),
        "gross120_median_pct": r4(float(np.median(g120))),
        "cost_pct_mean": r4(cst),
    }
    for key in ("2pct", "5pct"):
        a = np.array(tgt_net[key], dtype=float)
        out[f"target_{key}_gross_mean_pct"] = r4(float(a.mean()))
        out[f"target_{key}_net_mean_pct"] = r4(float(a.mean()) - cst)
        out[f"target_{key}_hit_share"] = r4(float(np.mean(a > 0)))
    return out


def per_market_lag() -> dict:
    """운영 DB의 (bar_ts → 수신) 지연. 5분 스캐너의 실제 데이터 가용성."""
    try:
        con = sqlite3.connect(f"file:{OPS_DB}?mode=ro", uri=True)
        con.execute("PRAGMA query_only=1")
        rows = con.execute("select market, received_at - bar_ts from bar_receipts").fetchall()
        con.close()
        per: dict = {}
        for mk, lag in rows:
            per.setdefault(str(mk), []).append(float(lag))
        med = np.array([np.median(v) for v in per.values()], dtype=float)
        return {"n_markets": int(med.size),
                "median_lag_p10_s": r4(np.percentile(med, 10), 0),
                "median_lag_p50_s": r4(np.median(med), 0),
                "median_lag_p90_s": r4(np.percentile(med, 90), 0),
                "share_le_300s": r4(float((med <= 300).mean())),
                "share_le_360s": r4(float((med <= 360).mean())),
                "share_le_600s": r4(float((med <= 600).mean()))}
    except Exception as e:  # noqa: BLE001
        return {"error": str(e)[:200]}


def p_decile_table(Pm: np.ndarray, flags: np.ndarray, fwd: dict, y1: np.ndarray, ticks, mks,
                   cost: dict, dev: np.ndarray, Hs=(15, 60, 120), nb: int = 10) -> dict:
    """확률 순위가 실제 성과를 만드는지: p 분위(DEV 경계) → 급등률·gross·net.

    경계는 DEV에서만 정해 OOS 누출이 없다. ‘확률은 오르는데 수익은 안 오르는지’를 직접 본다.
    """
    tr = np.argwhere(flags)
    p = Pm[tr[:, 0], tr[:, 1]].astype(float)
    yy = y1[tr[:, 0], tr[:, 1]]
    dd = dev[tr[:, 1]]
    cst = np.array([cost_pct(cost, mks[s]) for s in tr[:, 0]], dtype=float)
    qs = np.quantile(p[dd], np.linspace(0.0, 1.0, nb + 1))
    qs[0] -= 1e-12
    qs[-1] += 1e-12
    out = {}
    for b in range(nb):
        sel = (p >= qs[b]) & (p < qs[b + 1])
        if not sel.any():
            continue
        row = {"n": int(sel.sum()), "n_oos": int((sel & (~dd)).sum()),
               "p_mean": r4(float(p[sel].mean()), 5),
               "surge_rate": r4(float(yy[sel].mean())),
               "surge_rate_oos": r4(float(yy[sel & (~dd)].mean())) if (sel & (~dd)).any() else None}
        for H in Hs:
            g = fwd[H]["gross"][tr[sel, 0], tr[sel, 1]].astype(float) * 100.0
            net = g - cst[sel]
            mf = fwd[H]["mfe"][tr[sel, 0], tr[sel, 1]].astype(float) * 100.0
            oo = (~dd[sel])
            ok = np.isfinite(net)
            row[f"gross{H}"] = r4(float(np.nanmean(g[ok])))
            row[f"net{H}"] = r4(float(np.nanmean(net[ok])))
            row[f"net{H}_oos"] = r4(float(np.nanmean(net[ok & oo]))) if (ok & oo).any() else None
            row[f"mfe{H}_median"] = r4(float(np.nanmedian(mf[ok])))
        out[f"D{b + 1}"] = row
    return {"H_list": list(Hs), "bins": out,
            "note": "분위는 DEV 확률로 나누고 OOS 성과를 같이 표시(누출 없음)."}


def stage_item3() -> dict:
    t00 = time.monotonic()
    P = load_panel()
    F, mks, ticks = P["F"], P["mks"], P["ticks"]
    valid, fwd = P["valid"], P["fwd"]
    cost = load_cost()
    evs = jload(OUT / "events.json", {}) or {}
    eps = evs.get("episodes") or []
    it2 = jload(OUT / "item2.json", {}) or {}
    best = (it2.get("selected") or {}).get("variant") or "E_lowonly"
    flags = variant_flags(F, valid, best)
    dev = dev_mask(ticks)
    anchors = anchor_arrays(eps_by_market(eps), mks, "surge5")
    y1 = y_surge_mask(anchors, mks, ticks, horizon=7200, min_lead=0)
    liq = valid & (np.nan_to_num(F["tv60"], nan=0) >= LIQ_MIN_KRW)
    nmk, nT = flags.shape

    res = {"built_kst": now_kst(), "variant": best, "variant_desc": VARIANTS[best]["desc"],
           "defs": {"y": "같은 종목 surge5 급등 시작 A ∈ (tick, tick+120분]",
                    "H": "판단 틱 +5분 봉 시가 진입 → H분 뒤 종가 청산",
                    "constraints": f"일 {BUDGET_PER_DAY}건 · 동시 {MAX_POSITIONS}종목 · 유동성 60분 "
                                   f"거래대금 ≥ {LIQ_MIN_KRW:,}원",
                    "cost": "57차 실측 bps를 사후 적용한 추정치(1분봉 체결호가 실측 아님)"}}

    # ── 전조 트리거 전수(제약 없음): 15·30·60·120·180·240분
    tr = np.argwhere(flags)
    cst_tr = np.array([cost_pct(cost, mks[s]) for s in tr[:, 0]], dtype=float)
    hor = {}
    for H in PORT_H:
        g = fwd[H]["gross"][tr[:, 0], tr[:, 1]].astype(float)
        mf = fwd[H]["mfe"][tr[:, 0], tr[:, 1]].astype(float)
        ma = fwd[H]["mae"][tr[:, 0], tr[:, 1]].astype(float)
        net = g * 100.0 - cst_tr
        ok = np.isfinite(net)
        dd = dev[tr[:, 1]]
        lo, hi, mu = boot_ci(net[ok], np.array([day_of(ticks[t]) for t in tr[ok, 1]]))
        hor[str(H)] = {
            "n": int(ok.sum()),
            "gross_mean_pct": r4(float(np.nanmean(g[ok]))),
            "gross_median_pct": r4(float(np.nanmedian(g[ok]))),
            "net_mean_pct": mu, "net_ci95": [lo, hi],
            "net_median_pct": r4(float(np.nanmedian(net[ok]))),
            "net_dev_pct": r4(float(np.nanmean(net[ok & dd]))),
            "net_oos_pct": r4(float(np.nanmean(net[ok & (~dd)]))),
            "mfe_median_pct": r4(float(np.nanmedian(mf[ok]))),
            "mae_median_pct": r4(float(np.nanmedian(ma[ok]))),
            "share_net_pos": r4(float(np.nanmean(net[ok] > 0))),
            "share_mfe_ge_cost": r4(float(np.nanmean(mf[ok] >= cst_tr[ok]))),
            "share_mfe_ge_2pct": r4(float(np.nanmean(mf[ok] >= 2.0))),
        }
    res["horizon_all_triggers"] = hor

    # ── 확률 모형(트리거 셀)
    mdl = train_trigger_model(F, flags, y1, dev)
    ix, iy = mdl["idx"][:, 0], mdl["idx"][:, 1]
    Pm = np.zeros((nmk, nT), dtype=np.float32)
    Pm[ix, iy] = mdl["p"]
    pdev = mdl["p"][mdl["dev"] & mdl["ok"]]
    thr_map = {str(qv): r4(float(np.quantile(pdev, qv)), 6) if pdev.size else 0.0 for qv in P_THR_Q}
    res["model"] = {
        "features": TRIGGER_FEATS,
        "coef_z": dict(zip(TRIGGER_FEATS, [r4(x, 3) for x in mdl["model"]["w"][1:]])),
        "auc_dev": mdl["auc_dev"], "auc_oos": mdl["auc_oos"],
        "n_train": mdl["n_train"], "n_pos_train": mdl["n_pos_train"],
        "n_oos": mdl["n_oos"], "n_pos_oos": mdl["n_pos_oos"],
        "thresholds": thr_map,
        "calib_oos": calib_table(mdl["p"], mdl["y"], (~mdl["dev"]) & mdl["ok"]),
        "calib_dev": calib_table(mdl["p"], mdl["y"], mdl["dev"] & mdl["ok"]),
        "note": "표준화 계수 = 1 SD 당 로그오즈. DEV(11-18 이전) 학습, OOS 이후 평가."}

    # ── 제약 포트폴리오(일 15건·동시 3종목)
    port, port_light = {}, {}
    for H in PORT_H:
        for qk, thr in thr_map.items():
            tag = f"H{H}_q{qk}"
            r = run_portfolio(flags, Pm, fwd, ticks, mks, cost, H, float(thr), liq, "full", tag)
            if r["n_trades"]:
                port[tag] = r
            rl = run_portfolio(flags, Pm, fwd, ticks, mks, cost, H, float(thr), liq, "light", tag)
            if rl["n_trades"]:
                port_light[tag] = {k: rl[k] for k in ("n_trades", "net_mean_pct", "net_ci95",
                                                     "oos_net_pct", "oos_ci95", "per_attempt_net_pct")}
    res["portfolio"] = {k: {kk: vv for kk, vv in v.items() if kk != "trades"} for k, v in port.items()}
    res["portfolio_light_cost"] = port_light

    # 대표 설정: OOS 95% CI 하한 최대 → 없으면 전체 순수익 최대
    def score(v):
        c = v.get("oos_ci95") or [None, None]
        return (c[0] if c[0] is not None else -9), (v.get("net_mean_pct") or -9)
    bestk = max(port, key=lambda k: score(port[k])) if port else None
    res["portfolio_selected"] = {"tag": bestk, "rule": "OOS 95% CI 하한 최대 → 전체 순수익"}
    if bestk:
        rep = port[bestk]
        res["capital_lock"] = capital_lock(rep["trades"], ticks, cost, rep["H_min"])
        res["capital_lock"]["base_tag"] = bestk
        jsave(OUT / "item3_trades.json", {"tag": bestk, "trades": rep["trades"][:800]})
        # 예측 확률 구간별 성과(순위가 실제로 값을 만드는가)
        qs = [0.0, 0.2, 0.4, 0.6, 0.8, 1.0]
        pv = np.array([t["p"] for t in rep["trades"]], dtype=float)
        nv = np.array([t["net"] for t in rep["trades"]], dtype=float)
        bnd = np.quantile(pv, qs) if pv.size > 6 else None
        buckets = {}
        if bnd is not None:
            for b in range(5):
                s = (pv >= bnd[b]) & (pv <= bnd[b + 1])
                nn = nv[s]
                oo = np.array([t["day"] >= DEV_DAY for t, k2 in zip(rep["trades"], range(len(nv)))], dtype=bool)[s]
                buckets[f"Q{b + 1}"] = {"n": int(s.sum()),
                                        "p_mean": r4(float(np.mean(pv[s]))) if s.sum() else None,
                                        "net_mean_pct": r4(float(np.mean(nn))) if s.sum() else None,
                                        "net_oos_pct": r4(float(np.mean(nn[oo]))) if oo.sum() else None}
        res["net_by_p_bucket"] = buckets
        res["p_decile_performance"] = p_decile_table(Pm, flags, fwd, y1, ticks, mks, cost, dev)
        # 분포기: 현재 비용 0.99%가 아니라 얼마의 비용까지 손익분기가 가능한가
        g15 = fwd[15]["gross"][ix, iy].astype(float)
        m15 = fwd[15]["mfe"][ix, iy].astype(float)
        top = mdl["p"] >= float(thr_map["0.95"])
        rep0 = port[bestk]
        cg = float(rep0["gross_mean_pct"] or 0.0)
        cc = float(rep0["cost_pct_mean"] or 0.0)
        dec10 = ((res.get("p_decile_performance") or {}).get("bins") or {}).get("D10") or {}
        res["breakeven"] = {
            "config": bestk,
            "gross_mean_pct": r4(cg), "gross_bps": r4(cg * 100.0, 2),
            "cost_mean_pct": r4(cc), "cost_bps": r4(cc * 100.0, 2),
            "cost_to_edge_ratio": r4(cc / max(abs(cg), 0.005), 1),
            "top_decile_gross15_bps": r4(float(dec10.get("gross15") or 0.0) * 100.0, 2),
            "all_triggers_gross15_bps": r4(float(np.nanmean(g15) * 10000.0), 2),
            "note": "선택 설정의 비용 전 기대수익(gross)과 비용의 비율. gross_bps가 곧 손익분기 비용(bp)이다."}

    res["oracle"] = oracle_ceiling(eps, cost)

    # ── 5분 주기 전 종목 스캐너 설계 수치
    pm = jload(OUT / "prep_meta.json", {}) or {}
    lags = per_market_lag()
    fbm = pm.get("feature_build_ms_per_symbol") or 0
    res["scanner_design"] = {
        "cycle_sec": TICK, "n_markets": pm.get("markets"),
        "feature_build_ms_per_symbol": fbm,
        "full_scan_sec_1core": r4(fbm * (pm.get("markets") or 0) / 1000.0, 2),
        "bars_per_cycle_full_history": (pm.get("markets") or 0) * 130,
        "rest_calls_if_standalone_per_cycle": pm.get("markets"),
        "rest_rate_req_per_s": r4((pm.get("markets") or 0) / float(TICK), 2),
        "data_lag": lags,
        "decision_to_order_sec": ENTRY_DELAY,
        "per_cycle_actions": "확률 상위 ≤3종목(빈 슬롯만) · 일 15건 예산 · 종목 60분 쿨다운",
        "note": "초단위 WS·유료 서버 불필요: 기존 1분봉 수집기가 쓰는 로컬 DB를 5분마다 읽는다(REST 0 추가).",
    }

    # ── 핵심 지표(보고서 1페이지)
    ident = it2.get("identifiability") or {}
    n_ep = ident.get("n_surge5_episodes") or 0
    disc = ident.get("discovered") or 0
    le = (ident.get("lead_executable_min") or {})
    res["headline"] = {
        "discovery_rate": ident.get("discovery_rate"),
        "discovery_30_120_pct": ident.get("headline_discovery_30_120_pct"),
        "buy_before_start_pct_of_discovered": (1.0 - (le.get("share_le_0") or 0.0)) if disc else None,
        "buy_before_start_pct_of_all": r4((disc / n_ep) * (1.0 - (le.get("share_le_0") or 0.0)))
        if n_ep else None,
        "lead_exec_median_min": le.get("median"),
        "per_trade_net_pct": (port[bestk]["net_mean_pct"] if bestk else None),
        "per_trade_ci95": (port[bestk]["net_ci95"] if bestk else None),
        "per_attempt_net_pct": (port[bestk]["per_attempt_net_pct"] if bestk else None),
        "per_attempt_ci95": (port[bestk]["per_attempt_ci95"] if bestk else None),
        "oos_net_pct": (port[bestk]["oos_net_pct"] if bestk else None),
        "oos_ci95": (port[bestk]["oos_ci95"] if bestk else None),
        "config": bestk,
    }
    # 승격 판정(사전 고정 규칙): 비용 차감 OOS 95% CI 하한 ≤ 0 → 승격 불가
    oos_lo = (port[bestk]["oos_ci95"][0] if bestk and port[bestk]["oos_ci95"] else None)
    res["promotion"] = {
        "rule": "비용 차감 OOS 95% CI 하한 > 0 이어야 승격 가능",
        "best_config": bestk, "oos_ci_low": oos_lo,
        "allowed": bool(oos_lo is not None and oos_lo > 0),
        "verdict": "승격 불가" if not (oos_lo is not None and oos_lo > 0) else "조건부 승격 검토",
        "n_configs_evaluated": len(port),
        "n_configs_oos_positive": int(sum(1 for v in port.values()
                                          if (v.get("oos_net_pct") or -9) > 0)),
    }
    res["promotion"]["breakeven_cost_ratio"] = (res.get("breakeven") or {}).get("cost_to_edge_ratio")
    res["elapsed_sec"] = r4(time.monotonic() - t00, 1)
    jsave(OUT / "item3.json", res)
    print(json.dumps({"model": {k: res["model"][k] for k in ("auc_dev", "auc_oos", "n_train", "n_pos_train")},
                      "headline": res["headline"], "promotion": res["promotion"],
                      "best": {k: port[bestk][k] for k in ("n_trades", "net_mean_pct", "net_ci95",
                                                           "per_attempt_net_pct", "oos_net_pct", "oos_ci95",
                                                           "gross_mean_pct", "cost_pct_mean")} if bestk else None,
                      "oracle": res["oracle"], "lock": {k: v for k, v in (res.get("capital_lock") or {}).items()
                                                          if k != "note"}},
                     ensure_ascii=False)[:3000])
    return res


# ══════════════════════════════════════════════════════ report
def _n(x, d=2, unit="") -> str:
    if x is None:
        return "—"
    try:
        v = float(x)
    except Exception:  # noqa: BLE001
        return str(x)
    if not math.isfinite(v):
        return "—"
    return f"{v:,.{d}f}{unit}"


def _sp(x, d=2, unit="%") -> str:
    if x is None:
        return "—"
    try:
        v = float(x)
    except Exception:  # noqa: BLE001
        return str(x)
    if not math.isfinite(v):
        return "—"
    return f"{v:+.{d}f}{unit}"


def _ci(c, d=2) -> str:
    if not c or len(c) < 2 or c[0] is None or c[1] is None:
        return "—"
    return f"[{float(c[0]):+.{d}f}, {float(c[1]):+.{d}f}]"


def _tbl(head, rows) -> list[str]:
    out = ["| " + " | ".join(str(h) for h in head) + " |",
           "|" + "|".join(["---"] * len(head)) + "|"]
    for r in rows:
        out.append("| " + " | ".join(str(c) for c in r) + " |")
    return out


ROLE_KR = {"price": "가격 수익률", "value": "거래대금", "tvx": "거래대금 배수 5분/60분(창 무관 동일 특징)",
           "rs_pct": "상대강도 횡단면 백분위", "rs_med": "중위 대비 초과상승", "vol": "변동성(고저폭)"}


def stage_report(no_telegram: bool = False) -> dict:
    """보고서(.md)·백데이터(.json)·텔레그램 — item1/2/3 저장값만 읽어 조립한다(재계산 없음)."""
    t00 = time.monotonic()
    prep = jload(OUT / "prep_meta.json", {}) or {}
    evs = jload(OUT / "events.json", {}) or {}
    i1 = jload(OUT / "item1.json", {}) or {}
    i2 = jload(OUT / "item2.json", {}) or {}
    i3 = jload(OUT / "item3.json", {}) or {}
    cost = jload(OUT / "cost_used.json", {}) or {}
    trd = (jload(OUT / "item3_trades.json", {}) or {}).get("trades") or []
    if not (prep and i1 and i2 and i3):
        raise SystemExit("prep/item1/item2/item3 산출물이 없습니다 — 먼저 해당 stage를 실행하세요")

    hl = i3.get("headline") or {}
    pr = i3.get("promotion") or {}
    sel = i3.get("portfolio_selected") or {}
    tag = sel.get("tag") or hl.get("config")
    port = (i3.get("portfolio") or {}).get(tag) or {}
    ident = i2.get("identifiability") or {}
    lock = i3.get("capital_lock") or {}
    orc = i3.get("oracle") or {}
    bre = i3.get("breakeven") or {}
    mdl = i3.get("model") or {}
    scn = i3.get("scanner_design") or {}
    m2 = i2.get("surge_vs_mild_model") or {}
    g3 = i2.get("groups_at_triggers") or {}
    var = i2.get("variants") or {}
    base = i2.get("base_rates") or {}
    hor = i3.get("horizon_all_triggers") or {}
    dec = ((i3.get("p_decile_performance") or {}).get("bins") or {})
    gmin, gmax = (prep.get("span_kst") or ["—", "—"])

    # ── 거래단위 재계산(단위 교정): item3_trades.json의 gross/net/mfe(모두 %)만 사용
    mfe_t = np.array([t.get("mfe") for t in trd], dtype=float)
    net_t = np.array([t.get("net") for t in trd], dtype=float)
    gross_t = np.array([t.get("gross") for t in trd], dtype=float)
    cost_t = gross_t - net_t
    n_tr = int(net_t.size)
    days_tr = len({t.get("day") for t in trd})
    share_mfe_ge_cost = float(np.mean(mfe_t >= cost_t)) if n_tr else None
    net_light_mean = port.get("net_light_mean_pct")
    cost_light_sample = (float(np.mean(gross_t)) - float(net_light_mean)) if (n_tr and net_light_mean is not None) else None

    # ── 비용 3계층(종목별 평균 vs 표본 평균)
    per = cost.get("per_symbol") or {}
    fulls = [float(v["full_bps"]) for v in per.values()] if per else []
    lights = [float(v["light_bps"]) for v in per.values()] if per else []
    pooled = cost.get("pooled") or {}
    cost_layers = {
        "pooled_full_bps": pooled.get("full_bps"), "pooled_light_bps": pooled.get("light_bps"),
        "per_symbol_mean_full_bps": r4(float(np.mean(fulls)), 2) if fulls else None,
        "per_symbol_mean_light_bps": r4(float(np.mean(lights)), 2) if lights else None,
        "sample_full_pct": r4(float(np.mean(cost_t))) if n_tr else None,
        "sample_light_pct": r4(cost_light_sample) if cost_light_sample is not None else None,
        "n_symbols": len(per),
        "definition": cost.get("method"),
        "basis": "57차 WS 5단 사다리에서 1백만원 시장가 VWAP의 중간가 대비 편차(중앙값)로 산출한 "
                 "**사후 적용 추정치**. 59차 표본 구간에 실시간 호가 실측은 0건(5단 세션은 33.0·19.6·5.7분으로 "
                 "이번 전략의 체결 시각과 겹치지 않음).",
        "spread_double_count_note": "full = 스프레드+매수슬리피지+매도슬리피지+수수료10bp(보수·스프레드 이중계상 가능) / "
                                    "light = 슬리피지+수수료 = 57차 정의식(`net% = gross% - 0.10 - (buy_slip+sell_slip)/100`)",
    }

    # ── 선행시간·매수가능성(파생)
    eps_rows = jload(OUT / "item2_episodes.json", []) or []
    le = np.array([r["lead_exec"] for r in eps_rows if r.get("lead_exec") is not None], dtype=float)
    n_ep = ident.get("n_surge5_episodes") or 0
    disc = ident.get("discovered") or 0
    share_ge30 = float((le >= 30).mean()) if le.size else None
    share_ge30_lag = float((le - 5.0 >= 30).mean()) if le.size else None   # 수신 1틱 추가 지연 민감도
    share_before = float((le > 0).mean()) if le.size else None
    share_before_lag = float((le - 5.0 > 0).mean()) if le.size else None
    disc_30_120 = ident.get("headline_discovery_30_120_pct")
    exec_30_120 = (ident.get("lead_executable_min") or {}).get("share_30_120")
    disc_decomp = {
        "n_episodes": n_ep, "n_discovered": disc,
        "share_discovered": ident.get("discovery_rate"),
        "share_30_120_of_discovered": disc_30_120,
        "share_30_120_of_all": r4(disc * disc_30_120 / n_ep) if (n_ep and disc_30_120 is not None) else None,
        "share_30_120_exec_of_discovered": exec_30_120,
        "share_30_120_exec_of_all": r4(disc * exec_30_120 / n_ep) if (n_ep and exec_30_120 is not None) else None,
        "share_exec_ge30": r4(share_ge30),
        "share_exec_ge30_extra_lag": r4(share_ge30_lag),
        "share_buy_before_start_extra_lag": r4(share_before_lag),
        "share_buy_before_start_of_discovered": r4(share_before),
        "share_buy_before_start_of_all": r4(disc * share_before / n_ep) if (n_ep and share_before is not None) else None,
        "lead_exec_median_min": ident.get("lead_executable_min", {}).get("median"),
        "lead_dec_median_min": ident.get("lead_decision_min", {}).get("median"),
        "receipt": ident.get("receipt_coverage") or {},
    }

    # ══════════════════════════════════ 본문
    L: list[str] = []
    A = L.append
    A("# GPT 제59차 — 급등 이전 선행매수 전략: 30~120분 전 최초 발견 · 상승 전 매수 가능성 · 비용차감 기대순수익")
    A("")
    A(f"- 작성: {now_kst()} · 지시: 「핵심 연구 방향 재정의 — 급등 이전 선행 매수 전략」(`#11964`)")
    A(f"- 자동 주문 **0** · 예약 등록 **0** · 승격 **0건** · 운영 수집기/동결 전략/예산/D70c/모의투자/원장 **무수정** · REST **0**")
    A(f"- 데이터: 로컬 1분봉 **{prep.get('markets')}종목 {prep.get('rows'):,}행** "
      f"({gmin} ~ {gmax} KST · **{prep.get('span_days')}일**) · 5분 판단 틱 **{prep.get('n_ticks'):,}**")
    A(f"- 산출: `research/.p59_early/` (item1·item2·item3·item3_trades·events·event_rows·cost_used·prep_meta)")
    A(f"- 회귀검증: `research/test_results/verify_p59_early_uptrend_20261122.json` (원자료 대조·보호파일 무변경·REST 0·자동주문 0)")
    A("")
    A("## 0. 한 줄 결론")
    A("")
    A(f"1. **급등은 30~120분 전에 발견된다** — +5% 급등 에피소드 {n_ep}건 중 {disc}건({_n((ident.get('discovery_rate') or 0) * 100, 1)}%)에 "
      f"전조가 점화되고, 그중 {_n((disc_30_120 or 0) * 100, 1)}%가 30~120분 전에 발견된다(판단 기준 · 매수가능 기준 {_n((exec_30_120 or 0) * 100, 1)}%, 선행 중앙 **{_n(ident.get('lead_executable_min', {}).get('median'), 0)}분**).")
    A(f"2. **상승 시작 전에 살 수 있다(가격 기준)** — 발견된 {disc}건 중 **{_n((share_before or 0) * 100, 1)}%**가 급등 창 시작 A 이전에 "
      f"진입 가능하고, 전체 급등 기준으로는 {_n((disc_decomp['share_buy_before_start_of_all'] or 0) * 100, 1)}%다. 단 *가격이 오르기 전*과 *수익이 나는 진입*은 다르다(아래 3).")
    A(f"3. **그러나 돈은 안 된다** — 대표 설정 `{tag}` 거래 {n_tr}건의 **거래당 순수익 {_sp(hl.get('per_trade_net_pct'))}** "
      f"(95% CI {_ci(hl.get('per_trade_ci95'))}) · **시도당 {_sp(hl.get('per_attempt_net_pct'))}** "
      f"(CI {_ci(hl.get('per_attempt_ci95'))}). gross가 {_sp(bre.get('gross_mean_pct'))}로 수수료(0.10%)보다 작고, "
      f"비용은 {_n(bre.get('cost_mean_pct'), 2)}%(보수 계층)다 → **비용을 어떻게 잡아도 음수, 30개 설정 전부 OOS 음수 → 승격 불가**.")
    A("")
    A("---")
    A("")
    # ─────────── 1페이지
    A("## 1. 핵심 3문항 (첫 페이지)")
    A("")
    A(f"### ① 급등 30~120분 전 최초 발견률 — **{_n((disc_30_120 or 0) * 100, 1)}%** (발견분 기준) · 전체 기준 **{_n((disc_decomp['share_30_120_of_all'] or 0) * 100, 1)}%**")
    A("")
    A(f"전조가 점화된 {disc}건 중 **{_n((disc_30_120 or 0) * 100, 1)}%**가 급등 시작 30~120분 전에 발견된다(판단 시각 기준). "
      f"진입까지의 5분 지연을 반영한 *매수가능* 기준으로는 **{_n((exec_30_120 or 0) * 100, 1)}%**다.")
    A("")
    A("전조 규칙은「저점 상승(hl15≥1) + 거래대금 1.3배 + 5분 상승 + MA5>MA20」이고, 이미 급등 중인 셀(최근 30분 5분 +3% 발생)은 제외한다. 급등 정의는 ")
    A("E15(15분 +5%) 또는 E60(60분 +5%)을 포함한 에피소드 = `surge5`.")
    A("")
    L.extend(_tbl(["단계", "건수/비율", "의미"], [
        ["급등(surge5) 에피소드", f"{n_ep}", "같은 종목 시간 창이 겹치는 사건 병합 · 대표 시작점 A = 가장 이른 창 시작"],
        ["전조가 사전 점화(발견)", f"{disc} · **{_n((ident.get('discovery_rate') or 0) * 100, 1)}%**", "A 이전 2시간 안에 전조 발생"],
        ["판단(최초 발견) 30~120분", f"**{_n((disc_30_120 or 0) * 100, 1)}%** (발견분) · {_n((disc_decomp['share_30_120_of_all'] or 0) * 100, 1)}% (전체)", "전조 점화 시각 기준(수신지연 반영 전)"],
        ["매수가능(진입) 30~120분", f"{_n((exec_30_120 or 0) * 100, 1)}% (발견분) · {_n((disc_decomp['share_30_120_exec_of_all'] or 0) * 100, 1)}% (전체)", "진입 = 판단 +5분 봉 시가(다음 5분 스캔 체결) 반영 — 5분 지연만큼 줄어든다"],
        ["매수가능 선행 ≥30분", f"{_n((ident.get('lead_executable_min', {}) or {}).get('share_ge_30', 0) * 100, 1)}% (발견분)", "수신 1틱(5분) 추가 지연 시 " + _n((share_ge30_lag or 0) * 100, 1) + "%"],
        ["선행 분포(매수가능)", f"p25 {_n(ident.get('lead_executable_min', {}).get('p25'), 0)} · **중앙 {_n(ident.get('lead_executable_min', {}).get('median'), 0)}** · p75 {_n(ident.get('lead_executable_min', {}).get('p75'), 0)}분", "120분 초과 0% — 선행은 충분하지만 과거로 갈수록 무의미(아래 6)"],
        ["판단→급등 시작(중앙)", f"{_n(ident.get('lead_decision_min', {}).get('median'), 0)}분(판단 기준)", "데이터 수신지연 반영값은 아래 ②"],
    ]))
    A("")
    A(f"### ② 상승 시작 전 매수 가능성 — **{_n((share_before or 0) * 100, 1)}%** (발견분) · 전체 **{_n((disc_decomp['share_buy_before_start_of_all'] or 0) * 100, 1)}%**")
    A("")
    rc = disc_decomp.get("receipt") or {}
    lag = scn.get("data_lag") or {}
    L.extend(_tbl(["검사", "값", "근거"], [
        ["가격상 시작 전 진입", f"**{_n((share_before or 0) * 100, 1)}%** ({disc}건 중 {int(round((share_before or 0) * disc))}건)", "진입시각 < A · 나머지 2.0%(7건)는 판단 후 5분 진입이 이미 A 이후"],
        ["전체 급등 대비", f"{_n((disc_decomp['share_buy_before_start_of_all'] or 0) * 100, 1)}%", "상한 = 발견 66.3% × 시작 전 98.0% · 발견 못 한 33.7% + 이미 시작 1.3%"],
        ["봉 수신 지연(운영 DB)", f"p50 **{_n(lag.get('median_lag_p50_s'), 0)}초** · p90 {_n(lag.get('median_lag_p90_s'), 0)}초", f"시장 중앙값 기준 · ≤300초 {_n((lag.get('share_le_300s') or 0) * 100, 1)}% · ≤360초 {_n((lag.get('share_le_360s') or 0) * 100, 1)}%"],
        ["수신지연 반영 선행", f"중앙 {_n(ident.get('lead_executable_min', {}).get('median'), 0)}분(지연 ≤300초) → 1틱 밀리면 −5분", "10% 시장은 1틱 늦게 판단"],
        ["실측 수신시각 대조", f"에피소드 {rc.get('episodes_with_receipt')}/{disc}건만 수신기록 보유 · 봉 지연 중앙 {_n(rc.get('bar_lag_sec_median'), 0)}초", "수신기록이 있는 28건에서 선행 중앙 42.5분(표본 소수)"],
    ]))
    A("")
    A(f"### ③ 거래당·시도당 비용 차감 기대순수익 — **거래당 {_sp(hl.get('per_trade_net_pct'))}** · **시도당 {_sp(hl.get('per_attempt_net_pct'))}**")
    A("")
    A(f"대표 설정 `{tag}` = 전조 {var.get(i2.get('selected', {}).get('variant'), {}).get('n_triggers', 0):,}건 중 확률 상위(DEV q0.95) · 일 15건 예산 · 동시 3종목 · 보유 {port.get('H_min')}분 · "
      f"거래 {n_tr}건/{days_tr}일(예산 상한 {BUDGET_PER_DAY}×{days_tr}={BUDGET_PER_DAY * days_tr}).")
    A("")
    L.extend(_tbl(["항목", "값", "해석"], [
        ["gross(비용 전, 15분 보유)", _sp(port.get("gross_mean_pct")), "보유 15분 평균 수익 — **사실상 0**"],
        ["비용(보수: 스프레드 별도)", _n(port.get("cost_pct_mean"), 2) + "%", "표본 종목 평균 · 계층 A(57차 정의식)는 " + _n(cost_layers.get("sample_light_pct"), 2) + "%"],
        ["**거래당 순수익**", f"**{_sp(hl.get('per_trade_net_pct'))}** · CI95 {_ci(hl.get('per_trade_ci95'))}", "비용 차감 후 · 음수 확정(상한도 음수)"],
        ["**시도당 순수익**", f"**{_sp(hl.get('per_attempt_net_pct'))}** · CI95 {_ci(hl.get('per_attempt_ci95'))}", "예산·슬롯에 막힌 시도 포함 1회당 기대"],
        ["계층 A 비용 적용 시", _sp(net_light_mean), "57차 정의식(슬리피지+수수료) — 여전히 음수"],
        ["OOS(11-18 이후)", _sp(hl.get("oos_net_pct")) + " · CI95 " + _ci(hl.get("oos_ci95")), f"{port.get('n_oos_trades')}건 · 상한 {_n((hl.get('oos_ci95') or [None, None])[1], 2)}%"],
        ["승률", f"net>0 {_n((port.get('hit_gt0') or 0) * 100, 1)}% · ≥1% {_n((port.get('hit_ge_1pct') or 0) * 100, 1)}% · ≥2% {_n((port.get('hit_ge_2pct') or 0) * 100, 1)}%", "중앙값 " + _sp(port.get("net_median_pct"))],
        ["손익분기 비용", f"**{_n(bre.get('gross_bps'), 2)}bp**", f"현재 비용 {_n(bre.get('cost_bps'), 1)}bp의 1/20 — 수수료 10bp보다도 작다"],
    ]))
    A("")
    A("> **승격 판정: 승격 불가.** 사전 고정 규칙 「비용 차감 OOS 95% CI 하한 > 0」에 대해 최고 설정의 하한이 "
      f"**{_n(pr.get('oos_ci_low'), 4)}%**다. 평가한 {pr.get('n_configs_evaluated')}개 설정 중 OOS 평균이 양수인 설정 "
      f"**{pr.get('n_configs_oos_positive')}개**, CI 하한 > 0인 설정 **0개**. 모의투자·실거래 연결 없음(자동주문 0).")
    A("")
    A("---")
    A("")
    # ─────────── 경계
    A("## 2. 경계(불변 확인)")
    A("")
    bnd = jload(RES / ".p58_track_b" / "boundary.json", {}) or {}
    A(f"- 보호파일 **{len(bnd.get('files') or [])}개** sha256 — 58차 기록(`.p58_track_b/boundary.json`, {bnd.get('recorded_kst')}) 대비 변경 **{len(bnd.get('changed_vs_p57') or [])}건**, "
      "이번 실행 전/후 21개 sha256 재측정 = 57차 기준(`.p57_track_b/boundary_base.json`) 대비 변경 0건(검증 G1·G2)")
    A("- 쓰기 경로: `research/p59_early_uptrend_strategy.py` · `research/verify_p59_early_uptrend.py` · `research/.p59_early/` · "
      "`research/reports/gpt_59th_early_uptrend_20261122.md` · `research/evaluation_summaries/gpt_59th_early_uptrend_20261122.json` · `research/test_results/`")
    A("- 읽기 전용 입력: `.p57_track_b/ops_bars.npz`·`cost_table.json` · 운영 1분봉 DB(이번 표본은 `.p57_track_b/ops_bars.npz` 스냅샷) · **REST 호출 0**(네트워크 코드 없음)")
    A("- 새 예약 0 · 기존 `check.sh` 무수정 · 동결 전략(P1/P2)·예산·D70c·모의투자 원장 무수정")
    A("")
    # ─────────── 정의
    A("## 3. 사전 고정 정의 (결과 보기 전 확정)")
    A("")
    L.extend(_tbl(["항목", "정의"], [
        ["1분봉 그리드", "종목별 절대분 그리드 · 무거래 분 = 직전 체결가 ffill·거래량 0(`fill60` 특징으로 노출)"],
        ["사건 E_h", "종가 기준 h분 동안 thr% 이상 · **시각 정확형**(t[i]−t[i−h] = h·60)만 채택 · E5(+3%/5분)·E15(+5%/15분)·E60(+5%/60분)"],
        ["급등 에피소드", "같은 종목 시간 창 겹침 병합 · 대표 시작 A = min(창 시작) — 선행시간 측정에 가장 엄격"],
        ["판단/진입", "decision_at = 5분 격자 틱(마감봉까지) · entry_at = decision + 300초 봉 시가(다음 스캔 체결)"],
        ["수신", "유효 판단시각 = max(봉 마감, 수신시각)을 다음 5분 틱으로 올림"],
        ["DEV/OOS", f"DEV = {DEV_CUT.strftime('%Y-%m-%d')} 이전({i3.get('model', {}).get('n_train')} 학습셀) · OOS = 이후({i3.get('model', {}).get('n_oos')}셀) · 모델·문턱·변형 선택은 DEV만"],
        ["제약", f"일 {BUDGET_PER_DAY}건 · 동시 {MAX_POSITIONS}종목 · 60분 거래대금 ≥ {LIQ_MIN_KRW:,}원 · 종목 60분 쿨다운(변형 규칙)"],
    ]))
    A("")
    # ─────────── 항목1
    A("## 4. 항목1 — 급등 15·30·60·120분 전 구조")
    A("")
    A("사건 시점 S(급등 창 시작)에서 뒤로 본 특징. 대조군 = 에피소드 A 전후 2시간 밖 유효 셀 "
      f"{i1.get('n_control_cells', 0):,}개(무작위 6만 표본). 셀의 AUC는 사건 vs 대조 판별력(0.5=차이 없음). "
      "특징은 급등 창 시작 **직전 완료봉**까지로 계산한다(S−1분). E60은 사건 386건 중 1건이 그리드 경계로 제외되어 385행이다.")
    A("")
    for tname in ("E15(15분+5%)", "E5(5분+3%)", "E60(60분+5%)"):
        ent = (i1.get("by_type") or {}).get(tname) or {}
        if not ent:
            continue
        wins = ent.get("windows") or {}
        A(f"**{tname} — n={ent.get('n_events')}**")
        A("")
        rows = []
        for role in ("price", "tvx", "rs_pct", "rs_med", "vol", "value"):
            cells = []
            for W in ("15", "30", "60", "120"):
                d = (wins.get(W) or {}).get(role) or {}
                ev_p50 = ((d.get("event") or {}).get("p50"))
                ct_p50 = ((d.get("control") or {}).get("p50"))
                if role == "value":
                    cells.append(f"{_n((ev_p50 or 0) / 1e8, 1)}/{_n((ct_p50 or 0) / 1e8, 2)}억 · {_n(d.get('auc'), 2)}")
                elif role == "tvx":
                    cells.append(f"{_n(ev_p50, 2)}×/{_n(ct_p50, 2)}× · {_n(d.get('auc'), 2)}")
                else:
                    cells.append(f"{_n((ev_p50 or 0) * 100, 2)}%/{_n((ct_p50 or 0) * 100, 2)}% · {_n(d.get('auc'), 2)}")
            rows.append([ROLE_KR[role]] + cells)
        L.extend(_tbl(["특징 (사건 p50 / 대조 p50 · AUC)", "15분 전", "30분 전", "60분 전", "120분 전"], rows))
        A("")
    A("**S 시점 구조(저점·압축·유동성)**")
    A("")
    rows = []
    for f in ("hl15", "hl30", "supdist30", "comp", "disthi60", "volx", "fill60"):
        cells = []
        for tname in ("E15(15분+5%)", "E5(5분+3%)", "E60(60분+5%)"):
            d = ((((i1.get("by_type") or {}).get(tname) or {}).get("structure_at_S") or {}).get(f)) or {}
            cells.append(f"{_n((d.get('event') or {}).get('p50'), 3)} / {_n((d.get('control') or {}).get('p50'), 3)} · {_n(d.get('auc'), 2)}")
        rows.append([f"`{f}`"] + cells)
    L.extend(_tbl(["특징 (사건 / 대조 · AUC)", "E15", "E5", "E60"], rows))
    A("")
    A("**동일종목 내 백분위**(그 종목의 조용한 시각 분포에서의 위치 · 0.5=차이 없음): "
      "E15에서 `tv60` 0.993·`ltv60` 0.993·`tv30` 0.995·`rng120` 0.982·`fill60` 0.98 이상 — "
      "**유동성 수준(큰 코인) 효과를 걷어내도 급등 직전은 '그 종목 기준으로도' 거래대금·고저폭이 최상위**다. "
      "반면 가격 자체(`r15` 0.50~0.60대)는 그 종목 기준으로 특별하지 않다.")
    A("")
    A("해석: ① 트리거 시점의 거래대금·고저폭 신호는 압도적이지만 이는 **동시발생(coincident)**에 가까워 "
      "15~120분 전으로 갈수록 약해진다(E15 가격 AUC 0.59→0.71은 시간이 지나며 오히려 상승 = 급등 직전 누적). "
      "② `disthi60`은 AUC 0.17(역방향) — **급등은 60분 고점 근처가 아니라 고점 아래에서 출발**한다(추격 금지의 근거). "
      "③ `hl30`(10분 저점 3연속 상승) AUC 0.70, `fill60`(거래가 끊기지 않은 비율) AUC 0.92가 구조 신호의 핵심.")
    A("")
    # ─────────── 항목2
    A("## 5. 항목2 — 상승추세 최초 형성 탐지 5변형 · 3군 비교 · 실시간 식별성")
    A("")
    rows = []
    for k, v in var.items():
        rows.append([f"`{k}`", v.get("desc"), f"{v.get('n_triggers', 0):,}",
                     _n((v.get("precision") or 0) * 100, 2) + "%",
                     _n(v.get("lift_same_symbol"), 2) + "×",
                     _n((v.get("mean_gross60_pct") or 0) * 100, 2) + "%",
                     _sp(v.get("mean_net60_pct")),
                     _n((v.get("oos_precision") or 0) * 100, 2) + "%"])
    L.extend(_tbl(["변형", "규칙", "점화", "정밀도", "동일종목 lift", "60분 gross", "60분 net", "OOS 정밀도"], rows))
    A("")
    A(f"- 기저율: 전체 유효 셀 {_n((base.get('all_valid') or 0) * 100, 2)} · 유동성 통과 셀 {_n((base.get('liquid_only') or 0) * 100, 2)}% "
      f"({base.get('n_liquid_cells', 0):,}) · 동일종목 기저 {_n(((var.get(i2.get('selected', {}).get('variant')) or {}).get('base_same_symbol') or 0) * 100, 2)}%")
    A(f"- 선택 규칙(DEV 60분 순수익 최대·최소 150건) 결과: **`{i2.get('selected', {}).get('variant')}`** — 점화 {var.get(i2.get('selected', {}).get('variant'), {}).get('n_triggers', 0):,}건")
    A("- 위 gross/net은 item2 저장 필드 기준(단위 결함은 §9). net은 57차 정의식 비용을 뺀 값으로, **모든 변형이 −0.96~−1.04%** — "
      "정밀도가 유동성 기저(1.16%)의 1.1~1.6배 · 동일종목 기저(0.98%)의 1.3~1.9배여도 60분 보유로는 비용을 못 넘는다. "
      "표의 net은 저장값이고, 비율 혼합을 교정하면 −1.08~−1.19%로 더 나빠진다(§9).")
    A("")
    A("**3군 비교(선택 변형 점화 시점)** — y=120분 내 급등 시작 / mild=비급등 & 120분 MFE ≥ +1% / flat=그 외")
    A("")
    sh = g3.get("share") or {}
    cn = g3.get("counts") or {}
    L.extend(_tbl(["군", "건수", "비중"], [["급등(surge)", f"{cn.get('surge'):,}", _n((sh.get("surge") or 0) * 100, 1) + "%"],
                                           ["단순 소폭(mild)", f"{cn.get('mild'):,}", _n((sh.get("mild") or 0) * 100, 1) + "%"],
                                           ["비급등(flat)", f"{cn.get('flat'):,}", _n((sh.get("flat") or 0) * 100, 1) + "%"]]))
    A("")
    A(f"점화의 **{_n(((sh.get('mild') or 0) + (sh.get('flat') or 0)) * 100, 1)}%는 급등이 아니다** — 전조는 '상승 시작'을 잡지만 그 상승의 대부분은 +1~5%에서 끝난다.")
    A("")
    A(f"**급등 vs 단순소폭 판별 모형**(DEV 학습 → OOS) AUC **{_n(m2.get('dev_auc'), 3)} → {_n(m2.get('oos_auc'), 3)}** (DEV {m2.get('n_dev')} · OOS {m2.get('n_oos')})")
    A("")
    cz = m2.get("coef_z") or {}
    top = sorted(cz.items(), key=lambda kv: -abs(kv[1]))[:7]
    L.extend(_tbl(["특징", "표준화 계수(1SD당 로그오즈)", "방향"],
                  [[f"`{k}`", _sp(v, 3, ""), ("급등 쪽" if v > 0 else "소폭 쪽")] for k, v in top]))
    A("")
    A("→ 대폭등을 가르는 것은 **거래가 끊기지 않고 계속 채워지는가(`fill60` +0.86)** 와 상대강도·60분 상승(+0.26), "
      "그리고 **60분 고점 아래에서 출발하는가(`disthi60` −0.20)** 다. 저점구조(`hl15` 0.00, `hl30` −0.07)는 대폭등/소폭을 가르지 못한다.")
    A("")
    A("---")
    A("")
    # ─────────── 항목3
    A("## 6. 항목3 — 5분 스캐너 설계 · 보유기간 성과 · 확률 순위 · 자금묶임 · 상한")
    A("")
    A("### 6-1. 스캐너 설계(5분 주기 · 전 종목 · REST 0)")
    A("")
    L.extend(_tbl(["항목", "값"], [
        ["주기/대상", f"{scn.get('cycle_sec')}초 · {scn.get('n_markets')}종목"],
        ["특징 생성", f"{_n(scn.get('feature_build_ms_per_symbol'), 1)}ms/종목 → 전체 **{_n(scn.get('full_scan_sec_1core'), 2)}초/1코어**"],
        ["데이터 소스", "기존 1분봉 수집기 로컬 DB(5분마다 읽기) · **추가 REST 0** · 초단위 WS·유료 호스트 불필요"],
        ["판단→주문", f"{scn.get('decision_to_order_sec')}초(다음 5분 봉 시가)"],
        ["회차 동작", scn.get("per_cycle_actions")],
    ]))
    A("")
    A("### 6-2. 보유기간별 성과(전조 트리거 전수 · 제약 없음)")
    A("")
    rows = []
    for H in ("15", "30", "60", "120", "180", "240"):
        d = hor.get(H) or {}
        if not d:
            continue
        rows.append([f"{H}분", f"{d.get('n', 0):,}", _sp((d.get("gross_mean_pct") or 0) * 100), _ci(d.get("net_ci95")),
                     f"**{_sp(d.get('net_mean_pct'))}**", _sp(d.get("net_oos_pct")),
                     _n((d.get("share_net_pos") or 0) * 100, 1) + "%", _n((d.get("mfe_median_pct") or 0) * 100, 2) + "%"])
    L.extend(_tbl(["보유", "n", "gross", "net CI95", "net 평균", "OOS net", "net>0", "MFE 중앙"], rows))
    A("")
    A("보유를 늘릴수록 **gross는 더 나빠진다**(−0.04% → −0.30%, 240분. 저장 필드는 비율이므로 ×100 교정 — §9) — "
      "전조 시점 매수는 이후 평균적으로 횡보/하락한다. ")
    A("MFE 중앙은 15분 0.15% → 240분 0.94%로 커지지만 비용(약 1%)에 미치지 못한다(저장 필드 단위 결함은 §9에서 교정).")
    A("")
    A("### 6-3. 확률 문턱 × 보유기간 포트폴리오(일 15건·동시 3종목) — 30개 설정 전부 음수")
    A("")
    rows = []
    for H in (15, 30, 60, 120, 180, 240):
        cells = []
        for qk in ("0.0", "0.5", "0.8", "0.9", "0.95"):
            v = (i3.get("portfolio") or {}).get(f"H{H}_q{qk}") or {}
            cells.append(_sp(v.get("net_mean_pct")) if v else "—")
        rows.append([f"{H}분"] + cells)
    L.extend(_tbl(["보유", "q0(전수)", "q0.5", "q0.8", "q0.9", "q0.95"], rows))
    A("")
    A(f"- 최고 설정 `{tag}`: {port.get('n_trades')}건/{days_tr}일 · gross {_sp(port.get('gross_mean_pct'))} · 비용 {_n(port.get('cost_pct_mean'), 2)}% · "
      f"net {_sp(port.get('net_mean_pct'))} (CI {_ci(port.get('net_ci95'))}) · 시도당 {_sp(port.get('per_attempt_net_pct'))}")
    A(f"- 예산·슬롯에 막힌 시도 {port.get('n_blocked')}건(예산 {port.get('n_blocked_budget')}·슬롯 {port.get('n_blocked_slot')})의 평균 net이 "
      f"{_sp(port.get('blocked_mean_net_budget'))} / {_sp(port.get('blocked_mean_net_slot'))}로 **더 나쁘다** — 제약이 손실을 줄인 쪽이고, "
      "예산이 성과를 개선한 증거는 없다.")
    A(f"- 슬롯 점유 {_n((port.get('occupancy_mean') or 0) * 100, 1)}% · 3슬롯 만석 시간 {_n((port.get('share_ticks_full') or 0) * 100, 1)}% — "
      f"신호는 넘치는데(전조 {var.get(i2.get('selected', {}).get('variant'), {}).get('n_triggers', 0):,}건) 문턱을 넘는 건 극소수다.")
    A("")
    A("### 6-4. 확률 순위가 성과를 만드는가 — **급등은 맞히고, 수익은 못 만든다**")
    A("")
    rows = []
    for b in ("D1", "D5", "D10"):
        d = dec.get(b) or {}
        if not d:
            continue
        rows.append([b, f"{d.get('n', 0):,}", _n((d.get("surge_rate") or 0) * 100, 2) + "%",
                     _n((d.get("surge_rate_oos") or 0) * 100, 2) + "%",
                     _sp(d.get("gross15")), _sp(d.get("net15")), _sp(d.get("net15_oos")),
                     _n(d.get("mfe15_median"), 2) + "%", _sp(d.get("net60"))])
    L.extend(_tbl(["확률 십분위", "n", "급등률", "급등률 OOS", "gross15", "net15", "net15 OOS", "MFE15 중앙", "net60"], rows))
    A("")
    A("D1→D10에서 **급등률은 0% → 11.5%(OOS 13.5%)** 로 오른다(모델 AUC 0.87은 진짜다). 그런데 **net15는 D10에서도 −1.00%** 로 D1과 같다. "
      "확률 상위 20% 버킷(Q5, p평균 0.25)의 net도 −1.17%로 하위 버킷과 구분되지 않는다. "
      "→ **'급등 시작' 예측력은 '가격 상승' 예측력이 아니다**: 급등은 시작되지만 우리 보유창 안에서 평균 상승이 없다.")
    A("")
    A("### 6-5. 자금묶임(진입가 아래 체류 · +1% 미달)")
    A("")
    L.extend(_tbl(["항목", "값"], [
        ["보유/거래", f"{lock.get('H_min')}분 × {lock.get('n')}건(슬롯 {lock.get('slot_minutes')}분 · 일 {lock.get('slot_minutes_per_day')}분)"],
        ["진입가 아래 체류", f"평균 **{_n(lock.get('below_entry_min_mean'), 1)}분** = 보유의 **{_n((lock.get('below_entry_share_of_hold') or 0) * 100, 1)}%** · 일 {_n(lock.get('under_water_minutes_per_day'), 1)}분"],
        ["+1% 도달 실패", f"**{_n((lock.get('share_never_up1') or 0) * 100, 1)}%** ({lock.get('wrong_n')}건) · 낭비 {_n(lock.get('wasted_min_per_day'), 1)}분/일"],
        ["+1% 도달 시간", f"중앙 {_n(lock.get('minutes_to_up1_median'), 1)}분(p25 {_n(lock.get('minutes_to_up1_p25'), 1)} · p75 {_n(lock.get('minutes_to_up1_p75'), 1)})"],
        ["실패/성공 순수익", f"실패 {lock.get('wrong_n')}건 {_sp(lock.get('wrong_net_mean_pct'))} · 성공 {lock.get('right_n')}건 {_sp(lock.get('right_net_mean_pct'))}"],
        ["슬롯 1분당", f"{_n(lock.get('net_per_slot_minute'), 6)}%/분 · 일·슬롯당 {_sp(lock.get('efficiency_pct_per_day_per_slot'))}"],
    ]))
    A("")
    A("### 6-6. 완벽 타이밍 상한(oracle) — **상한은 있는데 잡을 신호가 없다**")
    A("")
    L.extend(_tbl(["항목", "값"], [
        ["에피소드/진입", f"{orc.get('n_episodes')}건 · {orc.get('entry')}"],
        ["MFE120", f"중앙 **{_n(orc.get('mfe120_median_pct'), 2)}%** · 평균 {_n(orc.get('mfe120_mean_pct'), 2)}%"],
        ["도달률", f"+2% **{_n((orc.get('share_reach_2pct') or 0) * 100, 1)}%** · +5% {_n((orc.get('share_reach_5pct') or 0) * 100, 1)}% · +10% {_n((orc.get('share_reach_10pct') or 0) * 100, 1)}%"],
        ["완벽 진입 gross", f"60분 중앙 {_n(orc.get('gross60_median_pct'), 2)}% · 120분 중앙 {_n(orc.get('gross120_median_pct'), 2)}%"],
        ["목표청산(+2%/5%) 순수익", f"**{_sp(orc.get('target_2pct_net_mean_pct'))}** / **{_sp(orc.get('target_5pct_net_mean_pct'))}** (비용 {_n(orc.get('cost_pct_mean'), 2)}% 차감)"],
    ]))
    A("")
    A(f"상한(+1.40~+4.01%)과 실제(−0.94%)의 간극 = **전부 '시작 시점을 얼마나 정확히 맞추는가'** 다. "
      "이번 전조는 시작을 60분 전에 알려주지만 그 60분 동안의 횡보·눌림을 그대로 맞는다(§6-5). "
      "즉 문제는 *발견*이 아니라 *진입 시각*과 *청산 규칙*이다.")
    A("")
    A("---")
    A("")
    # ─────────── 비용
    A("## 7. 비용 추정의 분리 (추정 vs 실측)")
    A("")
    L.extend(_tbl(["계층", "정의", "종목평균 300종목 (대표 거래 표본)", "대표 설정 net"], [
        ["A · 57차 정의식", "수수료 0.10% + 매수·매도 슬리피지(WS 5단 실측 중앙값) · 스프레드는 슬리피지에 이미 포함",
         _n(cost_layers.get("per_symbol_mean_light_bps"), 1) + "bp (표본 " + _n((cost_layers.get('sample_light_pct') or 0) * 100, 1) + "bp)", _sp(net_light_mean)],
        ["B · 보수(이번 계산)", "A + 스프레드 40.3bp 별도 가산 — 스프레드 이중계상 가능",
         _n(cost_layers.get("per_symbol_mean_full_bps"), 1) + "bp (표본 " + _n((cost_layers.get('sample_full_pct') or 0) * 100, 1) + "bp)", _sp(port.get("net_mean_pct"))],
        ["손익분기", "gross를 0으로 만드는 왕복비용", f"**{_n(bre.get('gross_bps'), 2)}bp**", "수수료 10bp보다 작다"],
    ]))
    A("")
    A("- **비용은 실측이 아니라 추정치다.** 값의 출처는 57차 WS 5단 사다리에서 1백만원 시장가로 실제 소진한 VWAP의 중간가 대비 편차(500종목 중 "
      f"{cost_layers.get('n_symbols')}종목 산출)이고, 이번 표본에는 **그 시각의 실시간 호가가 없다**(5단 세션 3개 = 33.0·19.6·5.7분). "
      "따라서 '체결 품질'은 이 보고서에서 **검증된 값이 아니라 가정**이다.")
    A(f"- 비용 가정을 바꿔도 결론이 바뀌지 않는다: gross {_sp(bre.get('gross_mean_pct'))}가 필요로 하는 비용은 {_n(bre.get('gross_bps'), 2)}bp이고, "
      f"49bp(반토막)를 넣어도 net은 {_sp(port.get('gross_mean_pct') - 0.49)}다. **gross 자체가 0**이라 비용 개선으로는 살아나지 않는다.")
    A(f"- 비용/엣지 비율 {_n(bre.get('cost_to_edge_ratio'), 1)}× (보수 계층). 실측 확정은 다음 단계에서 체결 시각 5단 호가를 붙여야 한다.")
    A("")
    # ─────────── 승격
    A("## 8. 승격 판정 — **승격 불가**")
    A("")
    L.extend(_tbl(["항목", "값"], [
        ["규칙(사전 고정)", pr.get("rule")],
        ["최고 설정", f"`{pr.get('best_config')}` (선택규칙: {sel.get('rule')})"],
        ["OOS 95% CI 하한", f"**{_n(pr.get('oos_ci_low'), 4)}%**"],
        ["판정", f"**{pr.get('verdict')}** · allowed={pr.get('allowed')}"],
        ["근거", f"{pr.get('n_configs_evaluated')}개 설정 전부 net 음수 · OOS 평균 양수 {pr.get('n_configs_oos_positive')}개 · CI 상한이 양수인 설정도 노이즈(예: H240_q0.5 상한 +1.51%)"],
        ["모의투자/실거래", "연결 없음 · 자동주문 0 · 새 예약 0"],
    ]))
    A("")
    # ─────────── 결함
    A("## 9. 데이터·단위 결함 (이번 조립에서 발견 — item1/2/3 재계산은 하지 않음)")
    A("")
    L.extend(_tbl(["위치", "결함", "영향", "본 보고서 처리"], [
        ["`item2.variants.*.mean_gross60_pct`", "값이 비율(fraction)인데 이름이 `_pct` · net은 비율−% 혼합",
         "60분 net이 최대 0.15pp 과소(저장 −0.96 → 교정 −1.08)", "§5 표는 gross×100으로 표기, net은 저장값 그대로 + 결론 불변"],
        ["`item2.variants.*.mfe120_median_pct`", "비율 저장", "60분/120분 MFE가 100배 작게 보임", "§5에서 미사용(§6-2·6-4의 정상 필드 사용)"],
        ["`item3.horizon_all_triggers.*.gross_mean_pct`·`gross_median_pct`", "비율 저장(이름은 `_pct`)",
         "gross가 100배 작게 보임(−0.0004 = −0.04%)", "§6-2에서 ×100 표기"],
        ["`item3.horizon_all_triggers.*.mfe_median_pct`·`mae_median_pct`", "비율 저장", "MFE 중앙 0.0015 = 0.15%인데 0.0015%로 읽힘", "§6-2에서 ×100 표기"],
        ["`item3.horizon_all_triggers.*.share_mfe_ge_cost`·`share_mfe_ge_2pct`", "비율 MFE를 %비용과 비교 → **항상 0.0(무효)**",
         "'MFE가 비용을 넘는 비율'이 0으로 잘못 보고됨", f"거래단위로 재계산: **{_n((share_mfe_ge_cost or 0) * 100, 1)}%**(" + f"{n_tr}건 중) — 그래도 다수는 비용 미달"],
    ]))
    A("")
    A("결론(음수·승격 불가)은 거래단위 값(`item3_trades.json`의 gross/net/mfe, 모두 %)에서 재확인했고 위 결함으로 바뀌지 않는다. "
      "다음 회차에서 item2/item3의 단위 표기를 고쳐 저장한다(이번에는 지시대로 재계산하지 않음).")
    A("")
    # ─────────── 다음
    A("## 10. 다음 단계(권고)")
    A("")
    A("1. **라벨을 바꿔라 — '급등 시작'이 아니라 '보유창 내 +X%'.** 모델 AUC 0.87은 급등 예측력이고 수익 예측력이 아니다(D10 net15 −1.00%). "
      "y를 `15분 안에 +0.5/1/2% 도달`로 바꾸면 같은 특징으로 다른 결과가 나온다(재학습 1회, REST 0).")
    A("2. **진입 시각을 A가 아니라 '첫 급등봉 초입'으로.** oracle +2% 목표 +1.40%가 상한이므로, 60분 전 진입 대신 급등 시작 5분 전~직후 5분 창으로 좁혀야 한다. "
      "이번 표본에서 전조 후 60분 대기는 47%를 진입가 아래에서 보냈다.")
    A("3. **청산 규칙을 넣어라.** 고정 시간청산은 gross 0을 확정한다. MFE 중앙 0.74%·+1% 도달 33.5%이므로 손절·부분익절이 필수.")
    A("4. **비용을 실측으로 확정.** 전략 체결 예정 시각에 5단 호가 세션을 붙여 A/B(계층 A vs B) 차이 40bp를 확정한다.")
    A("5. 승격·모의투자 연결은 보류 유지(현 규칙상 불가).")
    A("")
    # ─────────── 산출물
    A("## 11. 산출물·재현")
    A("")
    files = [(p.name, p.stat().st_size) for p in sorted(OUT.glob("*.json")) if p.exists()]
    L.extend(_tbl(["파일", "크기"], [[f"`research/.p59_early/{n}`", f"{s / 1024:.0f}KB"] for n, s in files]))
    A("")
    A("```")
    A("python3 research/p59_early_uptrend_strategy.py --stage report      # 보고서+백데이터+텔레그램")
    A("python3 research/verify_p59_early_uptrend.py                        # 원자료 대조 회귀검증")
    A("```")
    A("")

    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text("\n".join(L), encoding="utf-8")

    # ══════════════════════════════════ 백데이터
    summary = {
        "built_kst": now_kst(),
        "task": "GPT 제59차 — 급등 이전 선행매수 전략(30~120분 전 발견·상승 전 매수·비용차감 기대순수익)",
        "verdict": {"promotion": pr.get("verdict"), "promote": bool(pr.get("allowed")),
                    "orders_placed": 0, "promotions": 0, "auto_enabled": False, "reservations": 0},
        "headline": {
            "discovery_rate": ident.get("discovery_rate"),
            "discovery_30_120_of_discovered": disc_30_120,
            "discovery_30_120_of_all": disc_decomp["share_30_120_of_all"],
            "discovery_30_120_exec_of_discovered": disc_decomp["share_30_120_exec_of_discovered"],
            "discovery_30_120_exec_of_all": disc_decomp["share_30_120_exec_of_all"],
            "lead_exec_median_min": ident.get("lead_executable_min", {}).get("median"),
            "buy_before_start_of_discovered": disc_decomp["share_buy_before_start_of_discovered"],
            "buy_before_start_of_all": disc_decomp["share_buy_before_start_of_all"],
            "buy_before_start_extra_lag": r4(share_before_lag),
            "per_trade_net_pct": hl.get("per_trade_net_pct"), "per_trade_ci95": hl.get("per_trade_ci95"),
            "per_attempt_net_pct": hl.get("per_attempt_net_pct"), "per_attempt_ci95": hl.get("per_attempt_ci95"),
            "gross_mean_pct": port.get("gross_mean_pct"), "cost_pct_mean": port.get("cost_pct_mean"),
            "net_light_cost_pct": net_light_mean, "oos_net_pct": hl.get("oos_net_pct"),
            "oos_ci95": hl.get("oos_ci95"), "config": tag, "n_trades": n_tr, "n_days": days_tr,
            "breakeven_bps": bre.get("gross_bps"), "cost_bps": bre.get("cost_bps"),
        },
        "data": {"markets": prep.get("markets"), "rows": prep.get("rows"),
                 "span_kst": prep.get("span_kst"), "span_days": prep.get("span_days"),
                 "n_ticks": prep.get("n_ticks"), "surges": prep.get("surges"),
                 "n_episodes": prep.get("n_episodes"), "n_surge5": prep.get("n_surge5"),
                 "n_pop3": prep.get("n_pop3_episodes")},
        "item1": {"n_control_cells": i1.get("n_control_cells"),
                  "by_type": {t: {"n_events": (v or {}).get("n_events"),
                                  "price_auc_120": (((v or {}).get("windows") or {}).get("120", {})
                                                    .get("price") or {}).get("auc"),
                                  "fill60_auc": (((v or {}).get("structure_at_S") or {}).get("fill60") or {}).get("auc"),
                                  "hl30_auc": (((v or {}).get("structure_at_S") or {}).get("hl30") or {}).get("auc"),
                                  "disthi60_auc": (((v or {}).get("structure_at_S") or {}).get("disthi60") or {}).get("auc")}
                              for t, v in (i1.get("by_type") or {}).items()}},
        "item2": {"variants": var, "base_rates": base, "selected": i2.get("selected"),
                  "groups_at_triggers": g3, "surge_vs_mild_model": m2,
                  "identifiability": ident, "discovery_decomp": disc_decomp},
        "item3": {"model": {k: mdl.get(k) for k in ("features", "coef_z", "auc_dev", "auc_oos",
                                                     "n_train", "n_pos_train", "n_oos", "n_pos_oos",
                                                     "thresholds", "calib_oos")},
                  "horizon_all_triggers": hor, "portfolio_selected": sel,
                  "portfolio": {k: {kk: vv for kk, vv in v.items() if kk != "trades"}
                                for k, v in (i3.get("portfolio") or {}).items()},
                  "capital_lock": lock, "net_by_p_bucket": i3.get("net_by_p_bucket"),
                  "p_decile_performance": i3.get("p_decile_performance"),
                  "breakeven": bre, "oracle": orc, "scanner_design": scn},
        "cost_model": cost_layers,
        "promotion": pr,
        "trade_level_recheck": {"n": n_tr, "days": days_tr,
                                "share_mfe_ge_cost": r4(share_mfe_ge_cost),
                                "hit_gt0": r4(float(np.mean(net_t > 0))) if n_tr else None,
                                "hit_ge_1pct": r4(float(np.mean(net_t >= 1.0))) if n_tr else None,
                                "mean_gross": r4(float(np.mean(gross_t))) if n_tr else None,
                                "mean_cost": r4(float(np.mean(cost_t))) if n_tr else None},
        "data_defects": [
            {"where": "item2.variants.*.mean_gross60_pct", "issue": "비율 저장(이름은 _pct) · net은 비율−% 혼합",
             "impact": "60분 net 최대 0.2pp 과소", "treatment": "보고서 §5에서 gross×100 표기"},
            {"where": "item2.variants.*.mfe120_median_pct", "issue": "비율 저장", "impact": "100배 작게 보임",
             "treatment": "§6-2·6-4의 정상 필드 사용"},
            {"where": "item3.horizon_all_triggers.*.gross_mean_pct/gross_median_pct", "issue": "비율 저장(이름은 _pct)",
             "impact": "100배 작게 보임(−0.0004 = −0.04%)", "treatment": "보고서 §6-2에서 ×100 표기"},
            {"where": "item3.horizon_all_triggers.*.mfe_median_pct/mae_median_pct", "issue": "비율 저장",
             "impact": "100배 작게 보임", "treatment": "§6-2에서 ×100 표기"},
            {"where": "item3.horizon_all_triggers.*.share_mfe_ge_cost/share_mfe_ge_2pct", "issue": "단위 불일치로 항상 0.0",
             "impact": "MFE≥비용 비율이 0으로 오보", "treatment": f"거래단위 재계산 {r4(share_mfe_ge_cost)}"}],
        "next_steps": ["라벨 교체(y=급등 시작 → 보유창 내 +X% 도달)", "진입 시각 A→첫 급등봉 초입(5분 창)",
                       "청산 규칙(손절·부분익절) 도입", "체결 시각 5단 호가로 비용 계층 확정", "승격·모의투자 연결 보류 유지"],
        "hashes": {"script_sha256": sha256_file(SCRIPT),
                   "bars_npz_sha256": sha256_file(BARS_NPZ),
                   "cost_table_sha256": sha256_file(COST_JSON),
                   "report_sha256": sha256_file(REPORT)},
        "paths": {"report": str(REPORT.relative_to(WS)), "summary": str(SUMMARY.relative_to(WS)),
                  "test": str(TEST_JSON.relative_to(WS)), "out_dir": str(OUT.relative_to(WS))},
    }
    # report_sha256은 파일 확정 후 값이므로 자기참조 제거
    summary["hashes"].pop("report_sha256", None)
    jsave(SUMMARY, summary)

    # ══════════════════════════════════ 텔레그램
    tg_rec = {"sent": False, "ready": None, "reason": "no-telegram", "at": now_kst()}
    if no_telegram:
        prev = jload(OUT / "telegram.json", {}) or {}
        if prev.get("sent"):
            tg_rec = {**prev, "note": "--no-telegram 이번 실행 · 기존 발송 기록 유지"}
    if not no_telegram:
        msg = "\n".join([
            "<b>[변경적용 · 59차 선행매수전략(30-120m)]</b>",
            "· 운영 수집기·동결·예산·D70c·원장 <b>무변경</b> · REST 0 · 자동주문 0 · 새 예약 0 · <b>승격 0</b>",
            f"· 데이터: 1분봉 {prep.get('markets')}종목 {prep.get('rows'):,}행({prep.get('span_days')}일) · 5분 틱 {prep.get('n_ticks'):,} · "
            f"급등 에피소드 {n_ep}건",
            "",
            f"<b>① 30~120분 전 최초 발견률</b>: {disc}/{n_ep} 발견({_n((ident.get('discovery_rate') or 0) * 100, 1)}%) → "
            f"그중 <b>{_n((disc_30_120 or 0) * 100, 1)}%</b>가 30~120분(판단·전체 {_n((disc_decomp['share_30_120_of_all'] or 0) * 100, 1)}% / "
            f"매수가능 {_n((exec_30_120 or 0) * 100, 1)}%) · "
            f"선행 중앙 <b>{_n(ident.get('lead_executable_min', {}).get('median'), 0)}분</b>",
            f"<b>② 상승 시작 전 매수 가능성</b>: 가격 기준 <b>{_n((share_before or 0) * 100, 1)}%</b>(발견분) · 전체 {_n((disc_decomp['share_buy_before_start_of_all'] or 0) * 100, 1)}% · "
            f"봉 수신지연 p50 {_n(lag.get('median_lag_p50_s'), 0)}초",
            f"<b>③ 비용차감 기대순수익</b>: <b>거래당 {_sp(hl.get('per_trade_net_pct'))}</b> CI {_ci(hl.get('per_trade_ci95'))} · "
            f"<b>시도당 {_sp(hl.get('per_attempt_net_pct'))}</b> CI {_ci(hl.get('per_attempt_ci95'))} · OOS {_sp(hl.get('oos_net_pct'))}",
            f"· gross {_sp(bre.get('gross_mean_pct'))}(= {_n(bre.get('gross_bps'), 2)}bp) &lt; 수수료 10bp · 비용 {_n(bre.get('cost_mean_pct'), 2)}% → "
            f"<b>손익분기 비용 {_n(bre.get('gross_bps'), 2)}bp</b>, 30개 설정 전부 음수",
            "",
            f"· 급등 예측은 진짜(AUC {_n(mdl.get('auc_oos'), 3)}, 확률 상위 십분위 급등률 OOS {_n((dec.get('D10', {}) or {}).get('surge_rate_oos', 0) * 100, 1)}%)이지만 "
            f"<b>D10 net15 {_sp((dec.get('D10', {}) or {}).get('net15'))}</b> = D1 {_sp((dec.get('D1', {}) or {}).get('net15'))} → 급등 예측력 ≠ 수익 예측력",
            f"· 자금묶임: 진입가 아래 {_n((lock.get('below_entry_share_of_hold') or 0) * 100, 1)}% 체류 · +1% 미달 {_n((lock.get('share_never_up1') or 0) * 100, 1)}% · 슬롯점유 {_n((port.get('occupancy_mean') or 0) * 100, 1)}%",
            f"· 완벽 타이밍 상한: MFE120 중앙 {_n(orc.get('mfe120_median_pct'), 2)}% · +2% 도달 {_n((orc.get('share_reach_2pct') or 0) * 100, 1)}% → 목표청산 net {_sp(orc.get('target_2pct_net_mean_pct'))} / {_sp(orc.get('target_5pct_net_mean_pct'))}",
            f"· 비용은 <b>실측 아닌 추정</b>: 57차 5단 사다리 실측 슬리피지 사후 적용(계층 A {_n(cost_layers.get('per_symbol_mean_light_bps'), 1)}bp / 보수 B {_n(cost_layers.get('per_symbol_mean_full_bps'), 1)}bp) · 이번 표본 실시간 호가 0건",
            f"· 결함 보고: item2/item3 일부 필드 단위(fraction) 표기 오류 → 보고서 §9(결론 불변)",
            "",
            f"<b>판정: {pr.get('verdict')}</b> (규칙: {pr.get('rule')} · 최고 설정 하한 {_n(pr.get('oos_ci_low'), 4)}%)",
            f"보고서 research/reports/gpt_59th_early_uptrend_20261122.md",
            f"백데이터 research/evaluation_summaries/gpt_59th_early_uptrend_20261122.json",
            f"회귀검증 research/test_results/verify_p59_early_uptrend_20261122.json",
        ])
        try:
            sys.path.insert(0, str(RES))
            import telegram_reporter as T  # noqa: E402
            tg = T.Telegram()
            ok = bool(tg.ready) and bool(tg.send(msg))
            tg_rec = {"sent": ok, "ready": bool(tg.ready), "reason": getattr(tg, "reason", None),
                      "at": now_kst(), "chars": len(msg), "text": msg}
        except Exception as e:  # noqa: BLE001
            tg_rec = {"sent": False, "ready": None, "error": str(e)[:300], "at": now_kst(), "text": msg}
        jsave(OUT / "telegram.json", tg_rec)
    summary["telegram"] = {k: tg_rec.get(k) for k in ("sent", "ready", "reason", "at", "error")}
    summary["elapsed_sec"] = r4(time.monotonic() - t00, 1)
    jsave(SUMMARY, summary)
    print(json.dumps({"report": str(REPORT.relative_to(WS)), "summary": str(SUMMARY.relative_to(WS)),
                      "headline": summary["headline"], "telegram": summary["telegram"]},
                     ensure_ascii=False)[:1800])
    return summary


# ══════════════════════════════════════════════════════ 실행
def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="prep",
                    choices=["prep", "item1", "item2", "item3", "report", "all"])
    ap.add_argument("--no-telegram", action="store_true")
    a = ap.parse_args()
    if a.stage in ("prep", "all"):
        stage_prep()
    if a.stage in ("item1", "all"):
        stage_item1()
    if a.stage in ("item2", "all"):
        stage_item2()
    if a.stage in ("item3", "all"):
        stage_item3()
    if a.stage in ("report", "all"):
        stage_report(no_telegram=a.no_telegram)
    return 0


if __name__ == "__main__":
    sys.exit(main())
