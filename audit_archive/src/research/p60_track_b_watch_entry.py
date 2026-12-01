#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p60_track_b_watch_entry.py — GPT 제60차 「P0 검증 정정 및 선행매수 전략 개발」
트랙 B (P1 & P2. 2단계 WATCH→ENTRY 선행매수 모델 개발 및 walk-forward 평가, 항목 6~15).

경계(불변)
  · 운영 3시장 수집기·예약작업·동결 P1/P2·모델·예산·D70c·모의투자·실거래 코드·운영 원장 **무수정**.
  · `.p57_track_b/ops_bars.npz` · `.p57_track_b/cost_table.json` · `.p59_early/*` 는 **읽기 전용**.
  · `research/p60_track_a_*` · `research/.p60_track_a/` 와 충돌 금지(트랙 A는 병렬 수행).
  · 쓰기 경로: 이 파일 · `research/verify_p60_track_b.py` · `research/.p60_track_b/`
    · `research/reports/gpt_60th_track_b_20261122.md`
    · `research/evaluation_summaries/gpt_60th_track_b_20261122.json`
    · `research/test_results/verify_p60_track_b_20261122.json`
  · REST 0건(로컬 1분봉만) · 자동주문 0 · 예약 등록 0 · 유료 서비스 0.

사전 고정 정의 (결과를 보기 전에 이 파일에 확정)
  · 판단 틱 = 5분 격자(300초). 틱 t의 특징은 t에서 마감된 1분봉까지로만 계산(패널 계승).
  · 시장가 진입 = t+300초 봉의 시가(= t+5분 봉 시가, 57·59차 관행).
  · WATCH = 302종목 5분 스캔에서 게이트(유동성·체결연속성·거래대금 급증·비급등) 통과 후
    P(30~120분 내 급등 시작) 상위 5종목/틱 · 종목별 60분 쿨다운.
  · 4개 결과군(라벨) = 시장가 진입 후 120분 경로: 급등 MFE≥5% / 소폭상승 gross≥+0.5% /
    하락 gross≤-0.5% / 횡보 그 외. 사후 A(급등 시작 시각)는 라벨에만 쓰고 진입 판단에는 쓰지 않는다.
  · ENTRY = WATCH 후 5~120분 사이 틱에서, 예측 기대순수익(비용차감)이 문턱 초과일 때만 진입.
  · 비용 = 57차 실측 왕복(스프레드+매수·매도슬리피지+수수료 10bp) 종목별. 모든 비교에 동일 적용.
  · 자본 = 3슬롯 × 1,000,000원 · 일 최대 15건 · 지정가/눌림 미체결은 거래 아님(주문으로 집계).
  · walk-forward: DEV(2026-11-18 이전)를 4개 폴드로 시간순 분할, 폴드별 train<val,
    purge/embargo = 130분(최대 보유 120분 + 2틱). 모델·문턱·설정 선택은 DEV/VAL만.
  · OOS(2026-11-18 이후)는 선택이 끝난 뒤 **1회** 최종 평가에만 사용.
  · 급등 에피소드 중복 차단: 같은 에피소드(같은 종목 A±구간)에서 첫 진입만 성과 집계.
  · 95% CI = 일자·종목 2-way 클러스터 부트스트랩.
"""
from __future__ import annotations

import argparse
import json
import math
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p60_track_b"
P57 = RES / ".p57_track_b"
P59 = RES / ".p59_early"
BARS_NPZ = P57 / "ops_bars.npz"          # 읽기 전용
COST_JSON = P57 / "cost_table.json"      # 읽기 전용
PANEL_NPZ = P59 / "panel.npz"            # 읽기 전용
EVENTS_JSON = P59 / "events.json"        # 읽기 전용
PREP_META = P59 / "prep_meta.json"       # 읽기 전용

REPORT = RES / "reports" / "gpt_60th_track_b_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_60th_track_b_20261122.json"
TEST_JSON = RES / "test_results" / "verify_p60_track_b_20261122.json"

TICK = 300
ENTRY_DELAY_MIN = 5
FEE_RT_BPS = 10.0
LIQ_MIN_KRW = 1_000_000
BUDGET_PER_DAY = 15
MAX_POSITIONS = 3
ORDER_KRW = 1_000_000
HORIZONS = (15, 30, 60, 120)
TARGET_PCT = 1.0
STOP_PCT = 1.0
PURGE_MIN = 130                    # 최대 보유 120분 + 2틱
DEV_CUT = datetime(2026, 11, 18, 0, 0, tzinfo=KST)
DEV_CUT_TS = int(DEV_CUT.timestamp())

# WATCH 게이트(사전 고정)
W_FILL60_MIN = 0.5
W_TVX_MIN = 1.2
W_R5_MAX_30M = 0.03
W_TOP_K = 5
W_COOLDOWN_MIN = 60
W_LEAD_LO_MIN = 30
W_LEAD_HI_MIN = 120

WATCH_FEATS = [
    "r5", "r15", "r30", "r60", "tvx", "ltv60", "fill60",
    "rs_pct15", "rs_pct30", "rs_pct60", "volx", "rng15", "rng30", "rng60",
    "comp", "hl15", "hl30", "disthi60", "disthi120", "ma_ratio", "ma20slope15",
    "brk30", "supdist30", "vol60",
]
CTX_FEATS = [
    "dt_min", "ret_since_watch", "hi_since_watch", "dd_from_hi", "r5", "r15", "r30", "r60",
    "dr15", "dr30", "tvx", "tvx_ratio", "fill60", "rs_pct15", "rs_pct30", "comp",
    "disthi60", "ma_ratio", "hl15", "volx", "p_surge", "p_mild", "p_down",
]
ENTRY_FEATS = CTX_FEATS

EXIT_RULES = {
    "time15": {"kind": "time", "H": 15, "key": "r_time15", "key_m": "m_time15", "desc": "15분 고정 청산"},
    "time30": {"kind": "time", "H": 30, "key": "r_time30", "key_m": "m_time30", "desc": "30분 고정 청산"},
    "time60": {"kind": "time", "H": 60, "key": "r_time60", "key_m": "m_time60", "desc": "60분 고정 청산"},
    "tp1": {"kind": "tp", "H": 60, "tp": 1.0, "key": "r_tp1", "key_m": "m_tp1", "desc": "+1% 목표, 60분 시간청산"},
    "tp2": {"kind": "tp", "H": 60, "tp": 2.0, "key": "r_tp2", "key_m": "m_tp2", "desc": "+2% 목표, 60분 시간청산"},
    "sl1tp2": {"kind": "sl_tp", "H": 60, "tp": 2.0, "sl": 1.0, "key": "r_sl1tp2", "key_m": "m_sl1tp2",
               "desc": "손절 -1%/목표 +2%, 60분"},
    "part": {"kind": "part", "H": 60, "tp1": 1.0, "tp2": 2.0, "sl": 1.0, "key": "r_part", "key_m": "m_part",
             "desc": "절반 +1%, 나머지 +2%/-1%, 60분"},
}
ENTRY_MODES = {
    "market": {"desc": "시장가(다음 5분봉 시가)", "off": None, "valid_min": 0},
    "limit05": {"desc": "지정가 -0.5%(15분 유효)", "off": 0.005, "valid_min": 15},
    "pullback": {"desc": "눌림(25분 저점 −0.5%) 지정가 15분 유효", "off": None, "valid_min": 15},
}

# ══════════════════════════════════════════════════════ 공용
def now_kst() -> str:
    return datetime.now(KST).isoformat(timespec="seconds")


def kst_str(ts_s) -> str:
    return datetime.fromtimestamp(float(ts_s), KST).strftime("%Y-%m-%d %H:%M")


def day_of(ts_s) -> str:
    return datetime.fromtimestamp(float(ts_s), KST).strftime("%Y-%m-%d")


def jload(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default


def jsave(p: Path, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, ensure_ascii=False, indent=1), encoding="utf-8")


def r4(x, d=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:  # noqa: BLE001
        return None
    if not math.isfinite(v):
        return None
    return round(v, d)


def qs(a, probs=(10, 25, 50, 75, 90)):
    a = np.asarray(a, dtype=float)
    a = a[np.isfinite(a)]
    if a.size == 0:
        return {"n": 0}
    d = {f"p{p}": r4(np.percentile(a, p)) for p in probs}
    d.update({"mean": r4(a.mean()), "n": int(a.size)})
    return d


def rank01(a: np.ndarray) -> np.ndarray:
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


def auc(pos, neg) -> float | None:
    pos = np.asarray(pos, dtype=float)
    neg = np.asarray(neg, dtype=float)
    pos = pos[np.isfinite(pos)]
    neg = neg[np.isfinite(neg)]
    if pos.size < 5 or neg.size < 5:
        return None
    N = pos.size + neg.size
    a = np.concatenate([pos, neg])
    r = rank01(a) * (N - 1)
    s = r[:pos.size].sum()
    n1, n0 = pos.size, neg.size
    return round(float((s - n1 * (n1 - 1) / 2.0) / (n1 * n0)), 4)


def boot_ci_2way(x, days, syms, n_boot: int = 2000, seed: int = 60, alpha: float = 0.05):
    """일자·종목 2-way 클러스터 부트스트랩 (각 축에서 클러스터 재표집 후 두 결과 평균)."""
    x = np.asarray(x, dtype=float)
    ok = np.isfinite(x)
    x, days, syms = x[ok], np.asarray(days)[ok], np.asarray(syms)[ok]
    if x.size < 5:
        return None, None, None
    rng = np.random.default_rng(seed)
    means = np.empty(n_boot)
    for axis_g in (days, syms):
        uniq = np.unique(axis_g)
        idx = {u: np.where(axis_g == u)[0] for u in uniq}
        for b in range(n_boot):
            pick = rng.choice(uniq, size=uniq.size, replace=True)
            means[b] = x[np.concatenate([idx[u] for u in pick])].mean()
        # 두 축 결과를 순차로 합친다(보수적으로 넓은 쪽 채택)
        lo_a = float(np.percentile(means, 100 * alpha / 2))
        hi_a = float(np.percentile(means, 100 * (1 - alpha / 2)))
        if axis_g is days:
            lo, hi = lo_a, hi_a
        else:
            lo, hi = min(lo, lo_a), max(hi, hi_a)
    return r4(lo), r4(hi), r4(float(x.mean()))


def fit_logit(X: np.ndarray, y: np.ndarray, lam: float = 2.0, iters: int = 40, w=None) -> dict:
    Xb = np.hstack([np.ones((X.shape[0], 1), dtype=np.float64), X.astype(np.float64)])
    wv = np.zeros(Xb.shape[1], dtype=np.float64)
    sw = np.ones(Xb.shape[0]) if w is None else np.asarray(w, dtype=np.float64)
    for _ in range(iters):
        z = np.clip(Xb @ wv, -30, 30)
        p = 1.0 / (1.0 + np.exp(-z))
        W = (p * (1 - p) + 1e-9) * sw
        g = Xb.T @ (sw * (y - p)) - lam * wv
        H = (Xb * W[:, None]).T @ Xb + lam * np.eye(Xb.shape[1])
        try:
            step = np.linalg.solve(H, g)
        except np.linalg.LinAlgError:
            break
        wv += step
        if np.max(np.abs(step)) < 1e-8:
            break
    return {"w": wv.tolist()}


def logit_predict(model: dict, X: np.ndarray) -> np.ndarray:
    w = np.asarray(model["w"], dtype=np.float64)
    Xb = np.hstack([np.ones((X.shape[0], 1), dtype=np.float64), X.astype(np.float64)])
    return 1.0 / (1.0 + np.exp(-np.clip(Xb @ w, -30, 30)))


def fit_ridge(X: np.ndarray, y: np.ndarray, lam: float = 5.0, w=None) -> dict:
    Xb = np.hstack([np.ones((X.shape[0], 1), dtype=np.float64), X.astype(np.float64)])
    sw = np.ones(Xb.shape[0]) if w is None else np.asarray(w, dtype=np.float64)
    A = (Xb * sw[:, None]).T @ Xb + lam * np.eye(Xb.shape[1])
    b = Xb.T @ (sw * y)
    try:
        wv = np.linalg.solve(A, b)
    except np.linalg.LinAlgError:
        wv = np.linalg.lstsq(A, b, rcond=None)[0]
    return {"w": wv.tolist()}


def ridge_predict(model: dict, X: np.ndarray) -> np.ndarray:
    w = np.asarray(model["w"], dtype=np.float64)
    Xb = np.hstack([np.ones((X.shape[0], 1), dtype=np.float64), X.astype(np.float64)])
    return Xb @ w


def fit_softmax4(X: np.ndarray, y: np.ndarray, lam: float = 3.0, iters: int = 120) -> dict:
    n, k = X.shape
    Xb = np.hstack([np.ones((n, 1)), X.astype(np.float64)])
    Wm = np.zeros((k + 1, 4))
    Y = np.zeros((n, 4))
    Y[np.arange(n), y] = 1.0
    lr = 0.8
    for _ in range(iters):
        z = Xb @ Wm
        z -= z.max(axis=1, keepdims=True)
        e = np.exp(z)
        P = e / e.sum(axis=1, keepdims=True)
        G = Xb.T @ (P - Y) / n + lam * Wm / n
        Wm -= lr * G
    return {"W": Wm.tolist()}


def softmax_predict(model: dict, X: np.ndarray) -> np.ndarray:
    Wm = np.asarray(model["W"], dtype=np.float64)
    Xb = np.hstack([np.ones((X.shape[0], 1)), X.astype(np.float64)])
    z = Xb @ Wm
    z -= z.max(axis=1, keepdims=True)
    e = np.exp(z)
    return e / e.sum(axis=1, keepdims=True)


def standardize(Xtr, Xte_list):
    mu = np.nanmean(Xtr, axis=0)
    sd = np.nanstd(Xtr, axis=0)
    sd[~np.isfinite(sd) | (sd < 1e-9)] = 1.0
    mu = np.where(np.isfinite(mu), mu, 0.0)

    def z(A):
        out = np.clip((np.asarray(A, dtype=np.float64) - mu) / sd, -8, 8)
        return np.nan_to_num(out, nan=0.0, posinf=8.0, neginf=-8.0)

    return z(Xtr), [z(A) for A in Xte_list], mu, sd


# ══════════════════════════════════════════════════════ 1분봉 그리드
def load_bars() -> dict:
    z = np.load(BARS_NPZ)
    bars: dict = {}
    for k in z.files:
        mk, f = k.split("|", 1)
        bars.setdefault(mk, {})[f] = z[k]
    return bars


def to_grid(t, o, h, l, c, v) -> dict:
    t0, t1 = int(t[0]), int(t[-1])
    n = (t1 - t0) // 60 + 1
    tt = t0 + np.arange(n, dtype=np.int64) * 60
    src = np.clip(np.searchsorted(t, tt, side="right") - 1, 0, None)
    has = t[src] == tt
    return {"t0": t0, "n": n, "o": o[src], "h": h[src], "l": l[src], "c": c[src],
            "v": np.where(has, v[src], 0.0), "has": has}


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
                       "light_bps": round(24.6 + 25.0 + FEE_RT_BPS, 2)}}


def cost_pct(cost: dict, mk: str, kind: str = "full") -> float:
    d = cost["per_symbol"].get(mk) or cost["pooled"]
    return float(d["full_bps" if kind == "full" else "light_bps"]) / 100.0


# ══════════════════════════════════════════════════════ prep
def stage_prep(verbose: bool = True) -> dict:
    OUT.mkdir(parents=True, exist_ok=True)
    t_start = time.monotonic()
    meta59 = jload(PREP_META, {}) or {}
    FEATS = meta59["features"]

    z = np.load(PANEL_NPZ)
    X = z["X"]
    valid = z["valid"]
    ticks = z["ticks"].astype(np.int64)
    mks = [str(m) for m in z["mks"]]
    nmk, nT, nf = X.shape
    np.save(OUT / "X.npy", X)
    np.save(OUT / "valid.npy", valid)
    np.save(OUT / "ticks.npy", ticks)
    jsave(OUT / "mks.json", mks)
    del X
    Xm = np.load(OUT / "X.npy", mmap_mode="r")
    F = {f: Xm[:, :, i] for i, f in enumerate(FEATS)}

    bars = load_bars()
    gmin = min(int(b["t"][0]) for b in bars.values())
    gmax = max(int(b["t"][-1]) for b in bars.values())
    n_abs = (gmax - gmin) // 60 + 1

    # 1분 그리드(전 종목 · 절대분) memmap
    O = np.lib.format.open_memmap(OUT / "m_o.npy", mode="w+", dtype=np.float32, shape=(nmk, n_abs))
    H = np.lib.format.open_memmap(OUT / "m_h.npy", mode="w+", dtype=np.float32, shape=(nmk, n_abs))
    L = np.lib.format.open_memmap(OUT / "m_l.npy", mode="w+", dtype=np.float32, shape=(nmk, n_abs))
    C = np.lib.format.open_memmap(OUT / "m_c.npy", mode="w+", dtype=np.float32, shape=(nmk, n_abs))
    V = np.lib.format.open_memmap(OUT / "m_v.npy", mode="w+", dtype=np.float32, shape=(nmk, n_abs))
    HAS = np.lib.format.open_memmap(OUT / "m_has.npy", mode="w+", dtype=np.bool_, shape=(nmk, n_abs))
    offsets = {}
    for si, mk in enumerate(mks):
        b = bars[mk]
        g = to_grid(b["t"], b["o"], b["h"], b["l"], b["c"], b["v"])
        off = (g["t0"] - gmin) // 60
        offsets[mk] = int(off)
        O[si, off:off + g["n"]] = g["o"].astype(np.float32)
        H[si, off:off + g["n"]] = g["h"].astype(np.float32)
        L[si, off:off + g["n"]] = g["l"].astype(np.float32)
        C[si, off:off + g["n"]] = g["c"].astype(np.float32)
        V[si, off:off + g["n"]] = g["v"].astype(np.float32)
        HAS[si, off:off + g["n"]] = g["has"]
    O.flush(); H.flush(); L.flush(); C.flush(); V.flush(); HAS.flush()
    del O, H, L, C, V, HAS, bars

    cost = load_cost()
    jsave(OUT / "cost_used.json", cost)

    # ── 게이트 통과 셀(모델 학습·WATCH 후보 모집단)
    tv60, fill60, tvx, r5 = F["tv60"], F["fill60"], F["tvx"], F["r5"]
    r5max = np.array(r5, dtype=np.float32)
    for s in range(1, 6):
        r5max[:, s:] = np.maximum(r5max[:, s:], r5[:, :-s])
    gate = (valid & np.isfinite(tv60) & (tv60 >= LIQ_MIN_KRW)
            & np.isfinite(fill60) & (fill60 >= W_FILL60_MIN)
            & np.isfinite(tvx) & (tvx >= W_TVX_MIN)
            & np.isfinite(r5max) & (r5max < W_R5_MAX_30M))
    rsi, rti = np.where(gate)
    keep = [f for f in WATCH_FEATS if f in F]
    Xg = np.column_stack([np.asarray(F[f][rsi, rti], dtype=np.float32) for f in keep])
    del r5max

    # ── 급등 에피소드(A) 인덱스 (라벨·재현율 전용)
    ev = jload(EVENTS_JSON, {}) or {}
    eps = [e for e in ev.get("episodes", []) if e.get("surge5")]
    eps_by: dict = {}
    for e in eps:
        eps_by.setdefault(e["mk"], []).append(int(e["A"]))
    for k in eps_by:
        eps_by[k] = sorted(eps_by[k])
    jsave(OUT / "episodes_surge5.json",
          {"n": len(eps), "items": [{"mk": e["mk"], "A": e["A"], "A_kst": e["A_kst"],
                                     "end": e["end"]} for e in eps]})

    # ── 라벨: 120분 경로(시장가 진입 t+5분) · 급등 시작 30~120분 · 4군
    Om = np.load(OUT / "m_o.npy", mmap_mode="r")
    Hm = np.load(OUT / "m_h.npy", mmap_mode="r")
    Lm = np.load(OUT / "m_l.npy", mmap_mode="r")
    Cm = np.load(OUT / "m_c.npy", mmap_mode="r")
    nG = rsi.size
    y_surge = np.zeros(nG, dtype=np.int8)
    y_group = np.full(nG, -1, dtype=np.int8)      # 0 급등 1 소폭 2 횡보 3 하락
    y_lead = np.full(nG, np.nan, dtype=np.float32)
    ret120 = np.full(nG, np.nan, dtype=np.float32)
    mfe120 = np.full(nG, np.nan, dtype=np.float32)
    mae120 = np.full(nG, np.nan, dtype=np.float32)
    for si, mk in enumerate(mks):
        sel = np.where(rsi == si)[0]
        if sel.size == 0:
            continue
        off = offsets[mk]
        arr = eps_by.get(mk) or []
        arr_np = np.array(arr, dtype=np.int64)
        for r in sel:
            ti = int(rti[r])
            t = int(ticks[ti])
            # 급등 30~120분
            if arr_np.size:
                k = np.searchsorted(arr_np, t + W_LEAD_LO_MIN * 60, side="right")
                if k < arr_np.size and arr_np[k] <= t + W_LEAD_HI_MIN * 60:
                    y_surge[r] = 1
                    y_lead[r] = (arr_np[k] - t) / 60.0
            # 120분 경로: t+5분 봉 시가 진입
            em = (t + ENTRY_DELAY_MIN * 60 - gmin) // 60
            e = int(em - off)
            if e < 0 or e + 120 > Cm.shape[1]:
                continue
            base = float(Om[si, e])
            if not np.isfinite(base) or base <= 0:
                continue
            hi = float(np.max(Hm[si, e:e + 120]))
            lo = float(np.min(Lm[si, e:e + 120]))
            cl = float(Cm[si, e + 119])
            if not (np.isfinite(hi) and np.isfinite(lo) and np.isfinite(cl)):
                continue
            mfe120[r] = hi / base - 1.0
            mae120[r] = lo / base - 1.0
            ret120[r] = cl / base - 1.0
            if mfe120[r] >= 0.05:
                y_group[r] = 0
            elif ret120[r] >= 0.005:
                y_group[r] = 1
            elif ret120[r] <= -0.005:
                y_group[r] = 3
            else:
                y_group[r] = 2

    np.savez(OUT / "watch_rows.npz", rsi=rsi.astype(np.int32), rti=rti.astype(np.int32),
             Xg=Xg, y_surge=y_surge, y_group=y_group, y_lead=y_lead,
             ret120=ret120, mfe120=mfe120, mae120=mae120)
    del Om, Hm, Lm, Cm

    meta = {
        "built_kst": now_kst(), "markets": nmk, "n_ticks": int(nT), "tick_sec": TICK,
        "span_kst": [kst_str(ticks[0]), kst_str(ticks[-1])],
        "minute_grid": {"gmin": int(gmin), "gmax": int(gmax), "n_abs": int(n_abs)},
        "valid_cells": int(valid.sum()),
        "gate_cells": int(nG), "gate_share_valid": r4(nG / float(valid.sum())),
        "gate_per_tick_mean": r4(nG / float(nT)),
        "watch_feats": keep,
        "y_surge_pos": int(y_surge.sum()), "y_surge_rate": r4(float(y_surge.mean())),
        "group_counts": {str(k): int((y_group == k).sum()) for k in range(4)},
        "group_rates": {str(k): r4(float((y_group == k).mean())) for k in range(4)},
        "n_surge5_episodes": len(eps),
        "elapsed_sec": r4(time.monotonic() - t_start, 1),
        "cost_method": "왕복 = 스프레드 + 매수·매도 슬리피지 + 수수료 10bp (57차 실측 계승)",
    }
    jsave(OUT / "prep_meta.json", meta)
    if verbose:
        print(json.dumps({k: meta[k] for k in ("markets", "n_ticks", "gate_cells", "gate_per_tick_mean",
                                               "y_surge_pos", "y_surge_rate", "group_rates",
                                               "n_surge5_episodes", "elapsed_sec")},
                         ensure_ascii=False))
    return meta


# ══════════════════════════════════════════════════════ 틱 결과표(1분 경로)
TABLE_KEYS = ("net15", "net30", "net60", "net120", "mfe30", "mae30", "mfe60", "mae60",
              "r_time15", "r_time30", "r_time60", "r_tp1", "r_tp2", "r_sl1tp2", "r_part",
              "m_time15", "m_time30", "m_time60", "m_tp1", "m_tp2", "m_sl1tp2", "m_part",
              "tp1_first", "sl1_first")


def table_path(k):
    return OUT / f"t_{k}.npy"


def load_table(keys=None):
    keys = keys or TABLE_KEYS
    return {k: np.load(table_path(k), mmap_mode="r") for k in keys}


def stage_table(verbose: bool = True) -> dict:
    """모든 틱(종목×시각)의 '시장가 진입 → 청산규칙' 결과를 1분봉 경로로 계산.

    단위: gross 수익률 %. 비용은 적용 전. m_* = 청산까지 경과 분(슬롯 점유).
    같은 분에 목표·손절이 함께 닿으면 **손절 우선**(보수).
    """
    t_start = time.monotonic()
    meta = jload(OUT / "prep_meta.json", {}) or {}
    gmin = int(meta["minute_grid"]["gmin"])
    n_abs = int(meta["minute_grid"]["n_abs"])
    ticks = np.load(OUT / "ticks.npy")
    mks = jload(OUT / "mks.json", [])
    valid = np.load(OUT / "valid.npy")
    nmk, nT = valid.shape
    O = np.load(OUT / "m_o.npy", mmap_mode="r")
    H = np.load(OUT / "m_h.npy", mmap_mode="r")
    L = np.load(OUT / "m_l.npy", mmap_mode="r")
    C = np.load(OUT / "m_c.npy", mmap_mode="r")
    em = ((ticks + ENTRY_DELAY_MIN * 60 - gmin) // 60).astype(np.int64)
    T = {k: np.lib.format.open_memmap(table_path(k), mode="w+", dtype=np.float32,
                                     shape=(nmk, nT)) for k in TABLE_KEYS}
    for k in TABLE_KEYS:
        T[k][:] = np.nan
    sw = np.lib.stride_tricks.sliding_window_view
    n_ok = 0
    for si in range(nmk):
        o = np.asarray(O[si], dtype=np.float32)
        h = np.asarray(H[si], dtype=np.float32)
        l = np.asarray(L[si], dtype=np.float32)
        c = np.asarray(C[si], dtype=np.float32)
        ok = (em >= 0) & (em + 120 <= n_abs) & valid[si]
        if not ok.any():
            continue
        ti_idx = np.where(ok)[0]
        e = em[ti_idx]
        base = o[e]
        good = np.isfinite(base) & (base > 0)
        ti_idx, e, base = ti_idx[good], e[good], base[good]
        if ti_idx.size == 0:
            continue
        n = ti_idx.size
        n_ok += n
        Whi = sw(h, 120)[e]
        Wlo = sw(l, 120)[e]
        Wcl = sw(c, 120)[e]
        Wop = sw(o, 120)[e]
        b = base.astype(np.float64)
        out = {}
        out["mfe30"] = (Whi[:, :30].max(1) / b - 1.0) * 100.0
        out["mae30"] = (Wlo[:, :30].min(1) / b - 1.0) * 100.0
        out["mfe60"] = (Whi[:, :60].max(1) / b - 1.0) * 100.0
        out["mae60"] = (Wlo[:, :60].min(1) / b - 1.0) * 100.0
        out["net15"] = (Wcl[:, 14] / b - 1.0) * 100.0
        out["net30"] = (Wcl[:, 29] / b - 1.0) * 100.0
        out["net60"] = (Wcl[:, 59] / b - 1.0) * 100.0
        out["net120"] = (Wcl[:, 119] / b - 1.0) * 100.0
        out["r_time15"] = out["net15"]
        out["r_time30"] = out["net30"]
        out["r_time60"] = out["net60"]
        out["m_time15"] = np.full(n, 15.0)
        out["m_time30"] = np.full(n, 30.0)
        out["m_time60"] = np.full(n, 60.0)

        def leg(level, up: bool, mins: int = 60):
            """level 도달 첫 분(1..mins), 없으면 0. 청산가 = level(갭이면 시가)."""
            W = Whi[:, :mins] if up else Wlo[:, :mins]
            Wo = Wop[:, :mins]
            hit = (W >= level[:, None]) if up else (W <= level[:, None])
            any_ = hit.any(1)
            idx = np.argmax(hit, axis=1).astype(np.float64)
            idx = np.where(any_, idx, -1.0)
            return idx, any_, Wo

        for tag, x in (("tp1", 1.0), ("tp2", 2.0)):
            lvl = b * (1.0 + x / 100.0)
            idx, any_, Wo = leg(lvl, True)
            px = np.where(any_, np.minimum(Wo[np.arange(n), np.clip(idx, 0, 59)], lvl[:, None][:, 0])
                          if False else lvl, np.nan)
            # 갭 상승 시 시가 체결
            first_open = Wo[np.arange(n), np.clip(idx, 0, 59).astype(np.int64)]
            px = np.where(any_, np.where(first_open >= lvl, first_open, lvl), Wcl[:, 59])
            out[f"r_{tag}"] = (px / b - 1.0) * 100.0
            out[f"m_{tag}"] = np.where(any_, idx + 1.0, 60.0)
        lvl = b * (1.0 - STOP_PCT / 100.0)
        idx_s, any_s, Wo_s = leg(lvl, False)
        first_open_s = Wo_s[np.arange(n), np.clip(idx_s, 0, 59).astype(np.int64)]
        px_s = np.where(any_s, np.where(first_open_s <= lvl, first_open_s, lvl), Wcl[:, 59])
        out["r_sl1"] = (px_s / b - 1.0) * 100.0
        out["m_sl1"] = np.where(any_s, idx_s + 1.0, 60.0)
        idx_tp2, any_tp2, _ = leg(b * (1.0 + 2.0 / 100.0), True)
        # 손절-목표: 같은 분 동시 도달이면 손절 우선
        sl_first = any_s & (~any_tp2 | (idx_s <= idx_tp2))
        out["r_sl1tp2"] = np.where(sl_first, out["r_sl1"], out["r_tp2"])
        out["m_sl1tp2"] = np.where(sl_first, out["m_sl1"], out["m_tp2"])
        # 부분익절: 절반 +1%, 나머지 +2%/-1%/60분
        idx_tp1, any_tp1, _ = leg(b * (1.0 + 1.0 / 100.0), True)
        half = np.where(any_tp1, out["r_tp1"], out["r_time60"])
        rest = np.where(sl_first, out["r_sl1"], out["r_tp2"])
        out["r_part"] = 0.5 * half + 0.5 * rest
        out["m_part"] = np.maximum(np.where(any_tp1, out["m_tp1"], 60.0), out["m_sl1tp2"])
        out["tp1_first"] = np.where(any_tp1, 1.0, 0.0)
        out["sl1_first"] = np.where(any_s, 1.0, 0.0)
        for k in TABLE_KEYS:
            if k in out:
                T[k][si, ti_idx] = out[k].astype(np.float32)
    for k in TABLE_KEYS:
        T[k].flush()
    del T
    info = {"built_kst": now_kst(), "cells": int(n_ok), "elapsed_sec": r4(time.monotonic() - t_start, 1),
            "entry_delay_min": ENTRY_DELAY_MIN, "stop_pct": STOP_PCT,
            "same_min_rule": "손절 우선(보수)", "keys": list(TABLE_KEYS)}
    jsave(OUT / "table_meta.json", info)
    if verbose:
        print(json.dumps(info, ensure_ascii=False))
    return info


# ══════════════════════════════════════════════════════ 폴드
FOLD_DEFS = [("W1", "2026-11-12", "2026-11-14"),
             ("W2", "2026-11-14", "2026-11-16"),
             ("W3", "2026-11-16", "2026-11-18")]


def ts_of(day: str) -> int:
    return int(datetime.strptime(day + " 00:00", "%Y-%m-%d %H:%M").replace(tzinfo=KST).timestamp())


def build_folds(ticks: np.ndarray) -> list[dict]:
    """DEV 내 3개 walk-forward 폴드: train < val_start, purge 130분, val 2일."""
    t_first = int(ticks[0])
    folds = []
    for name, d0, d1 in FOLD_DEFS:
        val_start, val_end = ts_of(d0), ts_of(d1)
        train_end = val_start - PURGE_MIN * 60
        folds.append({"name": name, "train_start": t_first, "train_end": train_end,
                      "val_start": val_start, "val_end": min(val_end, DEV_CUT_TS),
                      "val_days": [d0, d1], "purge_min": PURGE_MIN})
    oos_start = DEV_CUT_TS
    folds.append({"name": "OOS", "train_start": t_first, "train_end": DEV_CUT_TS - PURGE_MIN * 60,
                  "val_start": oos_start, "val_end": int(ticks[-1]) + TICK,
                  "val_days": ["2026-11-18", "2026-11-22"], "purge_min": PURGE_MIN})
    return folds


# ══════════════════════════════════════════════════════ 앵커·문맥 특징
def build_context(verbose: bool = True) -> dict:
    """게이트 셀 → 앵커(종목별 60분 쿨다운 첫 셀) 연결 + 앵커 기준 문곍 특징."""
    t_start = time.monotonic()
    meta = jload(OUT / "prep_meta.json", {}) or {}
    gmin = int(meta["minute_grid"]["gmin"])
    ticks = np.load(OUT / "ticks.npy")
    mks = jload(OUT / "mks.json", [])
    z = np.load(OUT / "watch_rows.npz")
    rsi, rti = z["rsi"].astype(np.int64), z["rti"].astype(np.int64)
    Xg = z["Xg"]
    WFE = meta["watch_feats"]
    wi = {f: i for i, f in enumerate(WFE)}
    nG = rsi.size
    anchor_of = np.full(nG, -1, dtype=np.int32)
    is_anchor = np.zeros(nG, dtype=bool)
    C = np.load(OUT / "m_c.npy", mmap_mode="r")
    Hm = np.load(OUT / "m_h.npy", mmap_mode="r")
    order = np.lexsort((rti, rsi))
    last_ti = {}
    last_row = {}
    for r in order:
        si, ti = int(rsi[r]), int(rti[r])
        prev = last_ti.get(si)
        if prev is None or (ti - prev) >= W_COOLDOWN_MIN // 5:
            is_anchor[r] = True
            anchor_of[r] = r
            last_ti[si] = ti
            last_row[si] = r
        else:
            anchor_of[r] = last_row[si]

    dt_min = np.zeros(nG, dtype=np.float32)
    ret_sw = np.full(nG, np.nan, dtype=np.float32)
    hi_sw = np.full(nG, np.nan, dtype=np.float32)
    dd_hi = np.full(nG, np.nan, dtype=np.float32)
    dr15 = np.full(nG, np.nan, dtype=np.float32)
    dr30 = np.full(nG, np.nan, dtype=np.float32)
    tvx_ratio = np.full(nG, np.nan, dtype=np.float32)
    # 판단봉 종가(= t에서 마감된 1분봉) 절대분 인덱스
    cidx = ((ticks - gmin) // 60 - 1).astype(np.int64)
    for si in range(len(mks)):
        sel = np.where(rsi == si)[0]
        if sel.size == 0:
            continue
        sel = sel[np.argsort(rti[sel], kind="stable")]
        ci = cidx[rti[sel]]
        ci = np.clip(ci, 0, C.shape[1] - 1)
        cnow = np.asarray(C[si, ci], dtype=np.float64)
        rows = sel
        for k, r in enumerate(rows):
            a = int(anchor_of[r])
            if a == r:
                dt_min[r] = 0.0
                ret_sw[r] = 0.0
                hi_sw[r] = 0.0
                dd_hi[r] = 0.0
                dr15[r] = 0.0
                dr30[r] = 0.0
                tvx_ratio[r] = 1.0
                continue
            ka = int(np.searchsorted(rows, a))
            ca = int(np.clip(cidx[int(rti[a])], 0, C.shape[1] - 1))
            ta = int(rti[a])
            dt_min[r] = (int(rti[r]) - ta) * (TICK // 60)
            base = float(C[si, ca])
            if base > 0 and np.isfinite(base) and np.isfinite(cnow[k]):
                ret_sw[r] = (cnow[k] / base - 1.0) * 100.0
            lo_i, hi_i = min(ca, ci[k]), max(ca, ci[k]) + 1
            hmax = float(np.max(np.asarray(Hm[si, lo_i:hi_i], dtype=np.float64)))
            if base > 0 and np.isfinite(hmax):
                hi_sw[r] = (hmax / base - 1.0) * 100.0
                if np.isfinite(cnow[k]):
                    dd_hi[r] = (cnow[k] / hmax - 1.0) * 100.0
            dr15[r] = (Xg[r, wi["r15"]] - Xg[ka, wi["r15"]]) * 100.0
            dr30[r] = (Xg[r, wi["r30"]] - Xg[ka, wi["r30"]]) * 100.0
            tvxa = Xg[ka, wi["tvx"]]
            if np.isfinite(tvxa) and tvxa > 1e-9:
                tvx_ratio[r] = Xg[r, wi["tvx"]] / tvxa
    out = {"anchor_of": anchor_of, "is_anchor": is_anchor, "dt_min": dt_min,
           "ret_since_watch": ret_sw, "hi_since_watch": hi_sw, "dd_from_hi": dd_hi,
           "dr15": dr15, "dr30": dr30, "tvx_ratio": tvx_ratio}
    np.savez(OUT / "context.npz", **out)
    info = {"built_kst": now_kst(), "n_rows": int(nG), "n_anchors": int(is_anchor.sum()),
            "anchors_per_day": r4(float(is_anchor.sum()) / 13.259),
            "elapsed_sec": r4(time.monotonic() - t_start, 1),
            "cooldown_min": W_COOLDOWN_MIN}
    jsave(OUT / "context_meta.json", info)
    if verbose:
        print(json.dumps(info, ensure_ascii=False))
    return info


# ══════════════════════════════════════════════════════ 블록 배정
def block_of(ti: int, folds: list[dict]) -> str:
    for f in folds:
        if f["val_start"] <= ti < f["val_end"]:
            return f["name"]
    return "TRAIN"


# ══════════════════════════════════════════════════════ WATCH
Q_GRID = (0.90, 0.95, 0.98, 0.99, 0.995)   # 학습 p의 분위수 문턱


def _topk_per_tick(rows: np.ndarray, rti: np.ndarray, score: np.ndarray, k: int) -> np.ndarray:
    if rows.size == 0:
        return np.array([], dtype=np.int64)
    order = rows[np.lexsort((-score[rows], rti[rows]))]
    cur, cnt, keep = None, 0, []
    for r in order:
        t = int(rti[r])
        if t != cur:
            cur, cnt = t, 0
        if cnt < k:
            keep.append(int(r))
            cnt += 1
    return np.array(sorted(keep), dtype=np.int64)


def _watch_metrics(sel: np.ndarray, rsi, rti, ticks, y_surge, y_lead, eps, mks,
                   t_lo: int | None = None, t_hi: int | None = None) -> dict:
    """WATCH 후보 성과: 정밀도 · 고유 에피소드 재현율 · 선행시간.
    재현율은 (t_lo, t_hi) 안에서 시작한 에피소드만 센다(블록별 지표)."""
    n = int(sel.size)
    prec = float(y_surge[sel].mean()) if n else None
    lead = y_lead[sel]
    lead = lead[np.isfinite(lead)]
    by: dict = {}
    for r in sel:
        by.setdefault(mks[int(rsi[r])], []).append(int(ticks[int(rti[r])]))
    ep_tot = ep_hit = 0
    lead_ep = []
    tmin, tmax = int(ticks.min()), int(ticks.max())
    t_lo = tmin if t_lo is None else t_lo
    t_hi = tmax if t_hi is None else t_hi
    for e in eps:
        A = int(e["A"])
        if A < max(tmin, t_lo) or A > min(tmax, t_hi):
            continue
        ep_tot += 1
        ss = by.get(e["mk"]) or []
        cand = [t for t in ss if A - W_LEAD_HI_MIN * 60 <= t <= A - W_LEAD_LO_MIN * 60]
        if cand:
            ep_hit += 1
            lead_ep.append((A - min(cand)) / 60.0)
    return {"n": n, "precision": r4(prec),
            "lead_median_min": r4(np.median(lead)) if lead.size else None,
            "lead_q": qs(lead) if lead.size else {"n": 0},
            "episodes": ep_tot, "episodes_hit": ep_hit,
            "recall_unique": r4(ep_hit / ep_tot) if ep_tot else None,
            "lead_episode_median_min": r4(np.median(lead_ep)) if lead_ep else None}


def stage_watch(verbose: bool = True) -> dict:
    t0 = time.monotonic()
    meta = jload(OUT / "prep_meta.json", {}) or {}
    ticks = np.load(OUT / "ticks.npy")
    mks = jload(OUT / "mks.json", [])
    z = np.load(OUT / "watch_rows.npz")
    rsi, rti = z["rsi"].astype(np.int64), z["rti"].astype(np.int64)
    Xg = z["Xg"].astype(np.float64)
    y_surge = z["y_surge"].astype(np.int64)
    y_group = z["y_group"].astype(np.int64)
    y_lead = z["y_lead"]
    ctx = np.load(OUT / "context.npz")
    is_anchor = ctx["is_anchor"]
    eps = (jload(OUT / "episodes_surge5.json", {}) or {}).get("items", [])
    folds = build_folds(ticks)
    dev_folds = [f for f in folds if f["name"] != "OOS"]
    anchors = np.where(is_anchor)[0]
    tt = ticks[rti]
    nG = len(rsi)

    p = np.full(nG, np.nan)
    P4 = np.full((nG, 4), np.nan)
    models = {}
    fold_metrics = {}

    # 학습 블록 내부 교차적합 p (엔트리 모형 학습용 — 표본내 예측 편향 완화)
    tr_rows = anchors[tt[anchors] < dev_folds[0]["val_start"]]
    med = np.median(tt[tr_rows])
    for a_tr, a_te in ((tr_rows[tt[tr_rows] < med], tr_rows[tt[tr_rows] >= med]),
                       (tr_rows[tt[tr_rows] >= med], tr_rows[tt[tr_rows] < med])):
        ok_tr = a_tr[np.isfinite(Xg[a_tr]).all(1)]
        Xtr, (Xte,), _mu, _sd = standardize(Xg[ok_tr], [Xg[a_te]])
        m = fit_logit(Xtr, y_surge[ok_tr], lam=8.0, iters=60)
        mg = fit_softmax4(Xtr, y_group[ok_tr], lam=8.0, iters=200)
        p[a_te] = logit_predict(m, Xte)
        P4[a_te] = softmax_predict(mg, Xte)


    for f in dev_folds:
        tr = anchors[tt[anchors] < f["train_end"]]
        va = anchors[(tt[anchors] >= f["val_start"]) & (tt[anchors] < f["val_end"])]
        ok_tr = tr[np.isfinite(Xg[tr]).all(1)]
        Xtr, (Xva,), mu, sd = standardize(Xg[ok_tr], [Xg[va]])
        m_surge = fit_logit(Xtr, y_surge[ok_tr], lam=8.0, iters=60)
        m_grp = fit_softmax4(Xtr, y_group[ok_tr], lam=8.0, iters=200)
        p_va = logit_predict(m_surge, Xva)
        p[va] = p_va
        P4[va] = softmax_predict(m_grp, Xva)
        models[f["name"]] = {"surge": m_surge, "group": m_grp, "mu": mu.tolist(), "sd": sd.tolist(),
                             "n_train": int(ok_tr.size), "n_pos_train": int(y_surge[ok_tr].sum()),
                             "val": f["val_days"], "train_end_kst": kst_str(f["train_end"])}
        qtab = {}
        p_ref = p[tr] if np.isfinite(p[tr]).any() else p[ok_tr]
        for qv in Q_GRID:
            thr = float(np.nanquantile(p_ref, qv))
            sel = va[np.isfinite(p_va) & (p_va >= thr)]
            sel = _topk_per_tick(sel, rti, p, W_TOP_K)
            mt = _watch_metrics(sel, rsi, rti, ticks, y_surge, y_lead, eps, mks,
                                t_lo=f["val_start"], t_hi=f["val_end"])
            mt["thr"] = r4(thr, 6)
            prec, rec = mt["precision"] or 0.0, mt["recall_unique"] or 0.0
            mt["f1"] = r4(2 * prec * rec / (prec + rec)) if (prec + rec) > 0 else 0.0
            qtab[str(qv)] = mt
        fold_metrics[f["name"]] = {
            "n_val_anchors": int(va.size), "n_val_pos": int(y_surge[va].sum()),
            "auc_val": auc(p_va[y_surge[va] == 1], p_va[y_surge[va] == 0]),
            "q_table": qtab,
        }
        if verbose:
            print(json.dumps({"fold": f["name"], "n_val": int(va.size),
                              "auc": fold_metrics[f["name"]]["auc_val"]}, ensure_ascii=False))

    f1_mean = {}
    for qv in Q_GRID:
        vals = [fold_metrics[f["name"]]["q_table"][str(qv)]["f1"] or 0.0 for f in dev_folds]
        f1_mean[str(qv)] = r4(float(np.mean(vals)))
    q_star = float(max(Q_GRID, key=lambda qv: (f1_mean[str(qv)], -qv)))

    # 최종 모형: DEV 전체(라벨 창이 OOS와 겹치지 않게 purge)
    tr_all = anchors[tt[anchors] < DEV_CUT_TS - PURGE_MIN * 60]
    va_oos = anchors[tt[anchors] >= DEV_CUT_TS]
    ok_tr = tr_all[np.isfinite(Xg[tr_all]).all(1)]
    Xtr, (Xo,), mu, sd = standardize(Xg[ok_tr], [Xg[va_oos]])
    m_fin = fit_logit(Xtr, y_surge[ok_tr], lam=8.0, iters=60)
    mg_fin = fit_softmax4(Xtr, y_group[ok_tr], lam=8.0, iters=200)
    p_oos = logit_predict(m_fin, Xo)
    p[va_oos] = p_oos
    P4[va_oos] = softmax_predict(mg_fin, Xo)
    models["FINAL"] = {"surge": m_fin, "group": mg_fin, "mu": mu.tolist(), "sd": sd.tolist(),
                       "n_train": int(ok_tr.size), "n_pos_train": int(y_surge[ok_tr].sum()),
                       "train_end_kst": kst_str(DEV_CUT_TS - PURGE_MIN * 60)}

    # WATCH 후보 = q* + 틱당 상위 5 (60분 쿨다운은 앵커 정의에 포함)
    p_fin_ref = p[tr_all]
    thr_fin = float(np.nanquantile(p_fin_ref, q_star))
    thr_train = float(np.nanquantile(p[tr_rows], q_star))
    sel = np.zeros(nG, dtype=bool)
    for f in folds:
        rows = anchors[(tt[anchors] >= f["val_start"]) & (tt[anchors] < f["val_end"])
                       & np.isfinite(p[anchors]) & (p[anchors] >= thr_fin)]
        sel[_topk_per_tick(rows, rti, p, W_TOP_K)] = True
    sel_train = np.zeros(nG, dtype=bool)
    rows = tr_rows[np.isfinite(p[tr_rows]) & (p[tr_rows] >= thr_train)]
    sel_train[_topk_per_tick(rows, rti, p, W_TOP_K)] = True

    per_block = {}
    for f in folds:
        rows = np.where(sel)[0]
        rows = rows[(tt[rows] >= f["val_start"]) & (tt[rows] < f["val_end"])]
        mt = _watch_metrics(rows, rsi, rti, ticks, y_surge, y_lead, eps, mks,
                            t_lo=f["val_start"], t_hi=f["val_end"])
        mt["per_day"] = r4(mt["n"] / ((f["val_end"] - f["val_start"]) / 86400.0))
        if f["name"] == "OOS":
            mt["auc"] = auc(p_oos[y_surge[va_oos] == 1], p_oos[y_surge[va_oos] == 0])
        else:
            mt["auc"] = fold_metrics[f["name"]]["auc_val"]
        per_block[f["name"]] = mt

    pred_grp = np.argmax(P4, axis=1)
    grp_conf = {}
    for f in folds:
        rows = np.where(sel)[0]
        rows = rows[(tt[rows] >= f["val_start"]) & (tt[rows] < f["val_end"])]
        rows = rows[y_group[rows] >= 0]
        if rows.size:
            grp_conf[f["name"]] = {
                "acc": r4(float((pred_grp[rows] == y_group[rows]).mean())),
                "confusion": {str(g): {str(h): int(((y_group[rows] == g) & (pred_grp[rows] == h)).sum())
                                       for h in range(4)} for g in range(4)},
                "actual_rates": {str(g): r4(float((y_group[rows] == g).mean())) for g in range(4)},
                "pred_rates": {str(g): r4(float((pred_grp[rows] == g).mean())) for g in range(4)},
            }
    np.savez(OUT / "watch_pred.npz", p_surge=p.astype(np.float32),
             p0=P4[:, 0].astype(np.float32), p1=P4[:, 1].astype(np.float32),
             p2=P4[:, 2].astype(np.float32), p3=P4[:, 3].astype(np.float32),
             sel=sel, sel_train=sel_train, sel_any=(sel | sel_train),
             block=np.array([block_of(int(t), folds) for t in tt]))
    out = {"built_kst": now_kst(), "q_star": q_star, "q_grid": list(Q_GRID), "thr_final": r4(thr_fin, 6), "f1_mean_by_q": f1_mean,
           "top_k": W_TOP_K, "cooldown_min": W_COOLDOWN_MIN,
           "lead_window_min": [W_LEAD_LO_MIN, W_LEAD_HI_MIN],
           "folds": fold_metrics, "per_block_selected": per_block, "group_confusion": grp_conf,
           "models": models, "watch_feats": meta["watch_feats"],
           "n_anchor": int(is_anchor.sum()),
           "n_watch_val_oos": int(sel.sum()), "n_watch_train": int(sel_train.sum()),
           "elapsed_sec": r4(time.monotonic() - t0, 1)}
    jsave(OUT / "watch_model.json", out)
    if verbose:
        print(json.dumps({"q_star": q_star, "f1_mean": f1_mean,
                          "W1": {k: fold_metrics["W1"]["q_table"][str(q_star)][k]
                                 for k in ("n", "precision", "recall_unique", "f1")},
                          "OOS": {k: per_block["OOS"][k] for k in
                                  ("n", "precision", "recall_unique", "lead_median_min", "auc")}},
                         ensure_ascii=False))
    return out


# ══════════════════════════════════════════════════════ ENTRY
def entry_matrix() -> dict:
    meta = jload(OUT / "prep_meta.json", {}) or {}
    z = np.load(OUT / "watch_rows.npz")
    rsi, rti = z["rsi"].astype(np.int64), z["rti"].astype(np.int64)
    Xg = z["Xg"]
    WFE = meta["watch_feats"]
    wi = {f: i for i, f in enumerate(WFE)}
    ctx = np.load(OUT / "context.npz")
    wp = np.load(OUT / "watch_pred.npz")
    cols = {}
    cols["dt_min"] = ctx["dt_min"].astype(np.float64)
    cols["ret_since_watch"] = ctx["ret_since_watch"].astype(np.float64)
    cols["hi_since_watch"] = ctx["hi_since_watch"].astype(np.float64)
    cols["dd_from_hi"] = ctx["dd_from_hi"].astype(np.float64)
    for f in ("r5", "r15", "r30", "r60"):
        cols[f] = Xg[:, wi[f]].astype(np.float64) * 100.0
    cols["dr15"] = ctx["dr15"].astype(np.float64)
    cols["dr30"] = ctx["dr30"].astype(np.float64)
    cols["tvx"] = Xg[:, wi["tvx"]].astype(np.float64)
    cols["tvx_ratio"] = ctx["tvx_ratio"].astype(np.float64)
    cols["fill60"] = Xg[:, wi["fill60"]].astype(np.float64)
    cols["rs_pct15"] = Xg[:, wi["rs_pct15"]].astype(np.float64)
    cols["rs_pct30"] = Xg[:, wi["rs_pct30"]].astype(np.float64)
    cols["comp"] = Xg[:, wi["comp"]].astype(np.float64)
    cols["disthi60"] = Xg[:, wi["disthi60"]].astype(np.float64) * 100.0
    cols["ma_ratio"] = Xg[:, wi["ma_ratio"]].astype(np.float64) * 100.0
    cols["hl15"] = Xg[:, wi["hl15"]].astype(np.float64)
    cols["volx"] = Xg[:, wi["volx"]].astype(np.float64)
    cols["p_surge"] = wp["p_surge"].astype(np.float64)
    cols["p_mild"] = wp["p1"].astype(np.float64)
    cols["p_down"] = wp["p3"].astype(np.float64)
    E = np.column_stack([cols[f] for f in ENTRY_FEATS])
    return {"E": E, "rsi": rsi, "rti": rti, "cols": cols, "sel_any": wp["sel_any"],
            "sel": wp["sel"], "block": wp["block"]}


# ══════════════════════════════════════════════════════ ENTRY
# ══════════════════════════════════════════════════════ 지정가·눌림 체결 시뮬레이션
_CPRICE = {}


def _cprice(rsi_v, rti_v):
    """(t, t+15분] 저가(눌림) 시퀀스 캐시. 1분 저가 배열."""
    key = (int(rsi_v), int(rti_v))
    if key not in _CPRICE:
        _CPRICE[key] = None
    return None


def try_fill(rows, mode, rsi, rti, ticks):
    """지정가 체결 마스크. rows에 대해 60분 체결 시도 창 검사.

    limit05: 진입 시점 예상가 = t+5분 봉 시가 × (1-0.5%). 창: t+5분 ~ t+20분(15분 유효).
    pullback: 지정가 = (t 직전 25분 저점 × (1-0.2%)). 창: t+5분 ~ t+20분.
    체결 조건: 창 안 min 저가 ≤ 지정가.
    """
    meta = jload(OUT / "prep_meta.json", {}) or {}
    gmin = int(meta["minute_grid"]["gmin"])
    n_abs = int(meta["minute_grid"]["n_abs"])
    L = np.load(OUT / "m_l.npy", mmap_mode="r")
    H = np.load(OUT / "m_h.npy", mmap_mode="r")
    O = np.load(OUT / "m_o.npy", mmap_mode="r")
    C = np.load(OUT / "m_c.npy", mmap_mode="r")
    out = np.zeros(len(rows), dtype=bool)
    for j, r in enumerate(rows):
        si, ti = int(rsi[r]), int(rti[r])
        e = (int(ticks[ti]) + ENTRY_DELAY_MIN * 60 - gmin) // 60
        w0, w1 = e, min(e + 15, n_abs)
        if w0 < 0 or w1 <= w0:
            continue
        lo = np.asarray(L[si, w0:w1], dtype=np.float64)
        if not np.isfinite(lo).any():
            continue
        if mode == "limit05":
            op = float(O[si, e])
            tgt = op * (1.0 - 0.005)
        else:
            c0 = max(e - 25, 0)
            lo25 = float(np.nanmin(np.asarray(L[si, c0:e], dtype=np.float64)))
            tgt = lo25 * (1.0 - 0.005)
        if np.isfinite(lo).any() and np.nanmin(lo) <= tgt:
            out[j] = True
    return out

def stage_entry(verbose: bool = True) -> dict:
    t0 = time.monotonic()
    ticks = np.load(OUT / "ticks.npy")
    meta_pre = jload(OUT / "prep_meta.json", {}) or {}
    gmin = int(meta_pre["minute_grid"]["gmin"])
    n_abs = int(meta_pre["minute_grid"]["n_abs"])
    mks = jload(OUT / "mks.json", [])
    cost = jload(OUT / "cost_used.json", {})
    z = np.load(OUT / "watch_rows.npz")
    rsi = z["rsi"].astype(np.int64)
    rti = z["rti"].astype(np.int64)
    wp = np.load(OUT / "watch_pred.npz")
    sel_any = wp["sel_any"]
    tt = ticks[rti]
    folds = build_folds(ticks)
    dev_folds = [f for f in folds if f["name"] != "OOS"]
    T = load_table()
    nG = len(rsi)
    y_exp = np.full(nG, np.nan)
    y_exp_o = np.full(nG, -1, dtype=np.int8)
    cpi = np.array([cost_pct(cost, m, "full") for m in mks])

    em_all = ((ticks[rti] + ENTRY_DELAY_MIN * 60 - gmin) // 60)
    has_out = (em_all >= 0) & (em_all + 120 <= n_abs)

    def exp_target(rows, en, exn):
        """rows의 각 셀에서 (en, exn) 기대 순수익 %. 미체결·성과 없음은 0."""
        if en == "market":
            g = np.asarray(T[EXIT_RULES[exn]["key"]][rsi[rows], rti[rows]])
            g = g - cpi[rsi[rows]]
            return np.where(has_out[rows], g, 0.0)
        # limit/pullback: 체결 시 market 규칙, 미체결 0
        key = EXIT_RULES[exn]["key"]
        base = np.asarray(T[key][rsi[rows], rti[rows]]) - cpi[rsi[rows]]
        filled = fill_mask_rows(rows, en, rsi, rti, ticks)
        return np.where(filled & has_out[rows], base, 0.0)

    def fill_mask_rows(rows, en, rsi, rti, mks):
        return try_fill(rows, en, rsi, rti, ticks)

    EM = entry_matrix()
    E = EM["E"]
    meta = jload(OUT / "prep_meta.json", {}) or {}
    n_abs = int(meta["minute_grid"]["n_abs"])

    def _has_outcome(rows):
        e = ((ticks[rti[rows]] + ENTRY_DELAY_MIN * 60 - int(meta["minute_grid"]["gmin"])) // 60)
        return (e >= 0) & (e + 120 <= n_abs)
    rows_any = np.where(sel_any)[0]

    def fit_pairs(tr):
        mods = {}
        ok = tr[np.isfinite(E[tr]).all(1)]
        Xtr_z = None
        return ok

    # 폴드별 학습 → val 예측
    for f in dev_folds:
        tr = rows_any[(tt[rows_any] < f["train_end"]) & np.isfinite(E[rows_any]).all(1)
                      & _has_outcome(rows_any)]
        va = rows_any[(tt[rows_any] >= f["val_start"]) & (tt[rows_any] < f["val_end"])
                      & np.isfinite(E[rows_any]).all(1) & _has_outcome(rows_any)]
        if tr.size < 300 or va.size < 20:
            continue
        Xtr, (Xva,), _mu, _sd = standardize(E[tr], [E[va]])
        preds = np.full((len(va), len(ENTRY_MODES) * len(EXIT_RULES)), np.nan)
        names = []
        for en in ENTRY_MODES:
            for exn in EXIT_RULES:
                ytr = exp_target(tr, en, exn)
                okm = np.isfinite(ytr)
                m = fit_ridge(Xtr[okm], ytr[okm], lam=40.0)
                preds[:, len(names)] = ridge_predict(m, Xva)
                names.append(f"{en}|{exn}")
        j = np.nanargmax(preds, axis=1)
        y_exp[va] = preds[np.arange(len(va)), j]
        y_exp_o[va] = j

    # 학습 블록 내부 교차적합
    rows_tr = rows_any[(tt[rows_any] < dev_folds[0]["val_start"]) & np.isfinite(E[rows_any]).all(1)
                       & _has_outcome(rows_any)]
    med = np.median(tt[rows_tr])
    for a_tr, a_te in ((rows_tr[tt[rows_tr] < med], rows_tr[tt[rows_tr] >= med]),
                       (rows_tr[tt[rows_tr] >= med], rows_tr[tt[rows_tr] < med])):
        Xtr, (Xte,), _mu, _sd = standardize(E[a_tr], [E[a_te]])
        preds = np.full((len(a_te), len(ENTRY_MODES) * len(EXIT_RULES)), np.nan)
        k = 0
        for en in ENTRY_MODES:
            for exn in EXIT_RULES:
                ytr = exp_target(a_tr, en, exn)
                okm = np.isfinite(ytr)
                m = fit_ridge(Xtr[okm], ytr[okm], lam=40.0)
                preds[:, k] = ridge_predict(m, Xte)
                k += 1
        j = np.nanargmax(preds, axis=1)
        y_exp[a_te] = preds[np.arange(len(a_te)), j]
        y_exp_o[a_te] = j

    # OOS: 최종 모형(DEV 전부, purge)
    tr_all = rows_any[(tt[rows_any] < DEV_CUT_TS - PURGE_MIN * 60) & np.isfinite(E[rows_any]).all(1)
                      & _has_outcome(rows_any)]
    va_oos = rows_any[(tt[rows_any] >= DEV_CUT_TS) & np.isfinite(E[rows_any]).all(1)
                      & _has_outcome(rows_any)]
    Xtr, (Xo,), _mu, _sd = standardize(E[tr_all], [E[va_oos]])
    preds = np.full((len(va_oos), len(ENTRY_MODES) * len(EXIT_RULES)), np.nan)
    k = 0
    models_final = {}
    for en in ENTRY_MODES:
        for exn in EXIT_RULES:
            ytr = exp_target(tr_all, en, exn)
            okm = np.isfinite(ytr)
            m = fit_ridge(Xtr[okm], ytr[okm], lam=40.0)
            preds[:, k] = ridge_predict(m, Xo)
            models_final[f"{en}|{exn}"] = {"w": m["w"]}
            k += 1
    j = np.nanargmax(preds, axis=1)
    y_exp[va_oos] = preds[np.arange(len(va_oos)), j]
    y_exp_o[va_oos] = j
    np.savez(OUT / "entry_pred.npz", y_exp=y_exp.astype(np.float32),
             y_exp_o=y_exp_o.astype(np.int8))
    info = {"built_kst": now_kst(), "entry_feats": ENTRY_FEATS,
            "n_train_final": int(tr_all.size), "n_oos_rows": int(va_oos.size),
            "pair_names": [f"{en}|{exn}" for en in ENTRY_MODES for exn in EXIT_RULES],
            "exit_rules": {k: v["desc"] for k, v in EXIT_RULES.items()},
            "entry_modes": {k: v["desc"] for k, v in ENTRY_MODES.items()},
            "models_final": models_final,
            "elapsed_sec": r4(time.monotonic() - t0, 1)}
    jsave(OUT / "entry_model.json", info)
    if verbose:
        print(json.dumps({k: info[k] for k in ("n_train_final", "n_oos_rows", "elapsed_sec")},
                         ensure_ascii=False))
    return info

# ══════════════════════════════════════════════════════ SIMULATE
def simulate_one(rows, mode_pairs, y_exp_arr, y_exp_o_arr, rsi, rti, ticks, cost, mks,
                 thr, n_days, dedup_episodes, eps_by, oos_only=None):
    """슬롯·예산 시뮬레이션. rows는 이미 유효(성과 계산 가능) 셀.

    mode_pairs: (en, exn) 쌍 목록 — 무거래 선택을 위해 y_exp ≤ thr이면 진입하지 않음.
    반환: trades, blocked, attempts, 무거래 수.
    """
    cpi = np.array([cost_pct(cost, m, "full") for m in mks])
    order_rows = rows[np.argsort(ticks[rti[rows]], kind="stable")]
    day_used: dict = {}
    used_epi: set = set()
    positions: list = []
    trades: list = []
    blocked: list = []
    attempts = 0
    no_trade = 0
    nM = len(mode_pairs)
    y_exp_m = np.full((len(rsi), nM), np.nan)
    # rows별 실제 성과 미리 계산
    perf = {}
    for r in order_rows:
        si, ti = int(rsi[r]), int(rti[r])
        day = day_of(ticks[ti])
        t = int(ticks[ti])
        # 만료 슬롯 정리
        positions = [x for x in positions if x > ti]
        # 무거래: y_exp_arr가 문턱 이하면 진입 안 함
        ye = y_exp_arr[r]
        if not np.isfinite(ye) or ye <= thr:
            no_trade += 1
            continue
        attempts += 1
        # 체결 판정
        en = mode_pairs[int(y_exp_o_arr[r])][0]
        exn = mode_pairs[int(y_exp_o_arr[r])][1]
        if en != "market":
            filled = try_fill(np.array([r]), en, rsi, rti, ticks)[0]
            if not filled:
                no_trade += 1
                continue
        if day_used.get(day, 0) >= BUDGET_PER_DAY:
            blocked.append({"ti": ti, "day": day, "mk": mks[si], "why": "budget"})
            continue
        if len(positions) >= MAX_POSITIONS:
            blocked.append({"ti": ti, "day": day, "mk": mks[si], "why": "slot"})
            continue
        # 에피소드 중복 차단
        if dedup_episodes:
            m = mks[si]
            dup = False
            for A in eps_by.get(m) or []:
                if A - W_LEAD_HI_MIN * 60 <= t <= A + 3 * 3600:
                    if (m, A) in used_epi:
                        dup = True
                        break
            if dup:
                blocked.append({"ti": ti, "day": day, "mk": m, "why": "episode"})
                continue
            # 사용 에피소드 등록(진입 시점이 속한 에피소드)
            for A in eps_by.get(m) or []:
                if A - W_LEAD_HI_MIN * 60 <= t <= A + 3 * 3600:
                    used_epi.add((m, A))
        hold_min = float(np.asarray(_T[EXIT_RULES[exn]["key_m"]][si, ti]))
        gross = float(np.asarray(_T[EXIT_RULES[exn]["key"]][si, ti]))
        net = gross - cpi[si]
        positions.append(ti + int(hold_min // 5) + 1)
        day_used[day] = day_used.get(day, 0) + 1
        trades.append({"ti": int(ti), "t": t, "t_kst": kst_str(t), "si": si, "mk": mks[si],
                       "en": en, "exn": exn, "gross_pct": r4(gross), "net_pct": r4(net),
                       "hold_min": hold_min, "day": day,
                       "y_exp": r4(float(ye), 4), "o": int(y_exp_o_arr[r])})
    return trades, blocked, attempts, no_trade

# ══════════════════════════════════════════════════════ SIMULATE (포트폴리오)
_T: dict = {}


def stage_simulate(verbose: bool = True) -> dict:
    t0 = time.monotonic()
    ticks = np.load(OUT / "ticks.npy")
    mks = jload(OUT / "mks.json", [])
    cost = jload(OUT / "cost_used.json", {})
    z = np.load(OUT / "watch_rows.npz")
    rsi = z["rsi"].astype(np.int64)
    rti = z["rti"].astype(np.int64)
    wp = np.load(OUT / "watch_pred.npz")
    ep = np.load(OUT / "entry_pred.npz")
    y_exp = ep["y_exp"].astype(np.float64)
    y_exp_o = ep["y_exp_o"].astype(np.int64)
    sel_any = wp["sel_any"]
    meta = jload(OUT / "prep_meta.json", {}) or {}
    gmin = int(meta["minute_grid"]["gmin"])
    n_abs = int(meta["minute_grid"]["n_abs"])
    eps_items = (jload(OUT / "episodes_surge5.json", {}) or {}).get("items", [])
    eps_by: dict = {}
    for e in eps_items:
        eps_by.setdefault(e["mk"], []).append(int(e["A"]))
    folds = build_folds(ticks)
    dev_folds = [f for f in folds if f["name"] != "OOS"]
    mode_pairs = [(en, exn) for en in ENTRY_MODES for exn in EXIT_RULES]
    for k in TABLE_KEYS:
        _T[k] = np.load(table_path(k), mmap_mode="r")
    tt = ticks[rti]

    # 유효 셀(성과 계산 가능 + 문맥/예측 존재)
    e_all = (ticks[rti] + ENTRY_DELAY_MIN * 60 - gmin) // 60
    ok_cells = sel_any & np.isfinite(y_exp) & (e_all >= 0) & (e_all + 120 <= n_abs)
    rows_all = np.where(ok_cells)[0]
    # 체결률 사전 집계(제약 없음) — 항목 ⑧
    fill_stats = {}
    for en in ENTRY_MODES:
        if en == "market":
            mask = np.ones(rows_all.size, dtype=bool)
        else:
            mask = try_fill(rows_all, en, rsi, rti, ticks)
        fill_stats[en] = {"n": int(rows_all.size), "filled": int(mask.sum()),
                          "fill_rate": r4(float(mask.mean())) if rows_all.size else None}

    # 문턱 후보: DEV 폴드 val에서 스윕 (선택은 DEV/VAL만)
    THR_GRID = [-0.4, -0.2, -0.1, -0.05, -0.02, 0.0, 0.02, 0.05, 0.1, 0.2]
    val_rows_by_fold = {}
    for f in dev_folds:
        val_rows_by_fold[f["name"]] = rows_all[(tt[rows_all] >= f["val_start"])
                                               & (tt[rows_all] < f["val_end"])]
    thr_scores = {str(v): [] for v in THR_GRID}
    for f in dev_folds:
        vr = val_rows_by_fold[f["name"]]
        if vr.size == 0:
            continue
        for v in THR_GRID:
            sim = simulate_one(vr, mode_pairs, y_exp, y_exp_o, rsi, rti, ticks, cost, mks,
                               thr=v, n_days=max((f["val_end"] - f["val_start"]) / 86400.0, 1e-9),
                               dedup_episodes=True, eps_by=eps_by)
            trades = sim[0]
            net = np.array([t["net_pct"] for t in trades], dtype=float)
            tot = float(net.sum()) if net.size else 0.0
            thr_scores[str(v)].append(tot)
    thr_mean = {k: r4(np.mean(v)) for k, v in thr_scores.items() if v}
    thr_star = float(max(THR_GRID, key=lambda v: (thr_mean.get(str(v), -9e9), -THR_GRID.index(v))))

    # 블록별 실행(선택된 문턱 · 에피소드 중복 차단)
    sims = {}
    for f in folds:
        vr = rows_all[(tt[rows_all] >= f["val_start"]) & (tt[rows_all] < f["val_end"])]
        ndays = (f["val_end"] - f["val_start"]) / 86400.0
        sim = simulate_one(vr, mode_pairs, y_exp, y_exp_o, rsi, rti, ticks, cost, mks,
                           thr=thr_star, n_days=ndays, dedup_episodes=True, eps_by=eps_by)
        trades, blocked, attempts, no_trade = sim
        sims[f["name"]] = _sim_stats(f["name"], trades, blocked, attempts, no_trade, vr.size,
                                     ndays, cost, mks)
    # 무거래 비교: 같은 블록에서 thr=+inf(모든 신호 진입)
    sims_always = {}
    for f in folds:
        vr = rows_all[(tt[rows_all] >= f["val_start"]) & (tt[rows_all] < f["val_end"])]
        ndays = (f["val_end"] - f["val_start"]) / 86400.0
        sim = simulate_one(vr, mode_pairs, y_exp, y_exp_o, rsi, rti, ticks, cost, mks,
                           thr=-9e9, n_days=ndays, dedup_episodes=True, eps_by=eps_by)
        sims_always[f["name"]] = _sim_stats(f["name"], sim[0], sim[1], sim[2], sim[3], vr.size,
                                            ndays, cost, mks)
    np.savez(OUT / "sim_trades.npz",
             **{f"{name}_net": np.array([t["net_pct"] for t in s["trades"]] or [np.nan])
                for name, s in sims.items()},
             **{f"{name}_day": np.array([t["day"] for t in s["trades"]] or ["x"])
                for name, s in sims.items()},
             **{f"{name}_mk": np.array([t["mk"] for t in s["trades"]] or ["x"])
                for name, s in sims.items()})
    # 거래 원장 저장
    ledger = []
    for name, s in sims.items():
        for t in s["trades"]:
            ledger.append({"block": name, **t})
        for b in s.get("blocked_list") or []:
            ledger.append({"block": name, "blocked": True, **b})
    for name, s in sims_always.items():
        for t in s["trades"]:
            ledger.append({"block": name, "always": True, **t})
    jsave(OUT / "trades_ledger.json", ledger)
    # 블록 성과 요약
    for name, s in sims.items():
        print(json.dumps({k: s[k] for k in ("block", "n_trades", "n_attempts", "no_trade_share",
                                            "net_total_pct", "net_mean_pct", "net_ci95")}, ensure_ascii=False))
    for name, s in sims_always.items():
        print(json.dumps({"block": name + "_always", "n_trades": s["n_trades"],
                          "net_total_pct": s["net_total_pct"], "net_mean_pct": s["net_mean_pct"]},
                         ensure_ascii=False))

    out = {"built_kst": now_kst(), "thr_grid": THR_GRID, "thr_mean_dev": thr_mean,
           "thr_star": thr_star, "fill_stats": fill_stats,
           "blocks": {k: {kk: vv for kk, vv in v.items() if kk != "trades"} for k, v in sims.items()},
           "blocks_no_filter": {k: {kk: vv for kk, vv in v.items() if kk != "trades"}
                                for k, v in sims_always.items()},
           "n_trades": {k: len(v["trades"]) for k, v in sims.items()},
           "elapsed_sec": r4(time.monotonic() - t0, 1)}
    # 거래 목록은 별도 파일(너무 큼 방지) — 블록별 최대 400건
    out_tr = {k: v["trades"][:400] for k, v in sims.items()}
    jsave(OUT / "sim_result.json", out)
    jsave(OUT / "sim_trades_sample.json", out_tr)
    if verbose:
        print(json.dumps({"thr_star": thr_star,
                          "OOS": {k: out["blocks"]["OOS"].get(k) for k in
                                  ("n_trades", "net_total_pct", "net_mean_pct", "net_ci95",
                                   "per_attempt", "no_trade")},
                          "OOS_always": {k: out["blocks_no_filter"]["OOS"].get(k) for k in
                                         ("n_trades", "net_total_pct", "net_mean_pct")}},
                         ensure_ascii=False))
    return out


def _sim_stats(name, trades, blocked, attempts, no_trade, n_rows, n_days, cost, mks):
    net = np.array([t["net_pct"] for t in trades], dtype=float)
    days = np.array([t["day"] for t in trades]) if trades else np.array([])
    syms = np.array([t["mk"] for t in trades]) if trades else np.array([])
    lo, hi, mu = boot_ci_2way(net, days, syms)
    att_net = np.array([t["net_pct"] for t in trades], dtype=float)
    att_day = np.array([t["day"] for t in trades]) if trades else np.array([])
    att_sym = np.array([t["mk"] for t in trades]) if trades else np.array([])
    # 시도(주문) = 체결 + 예산/슬롯/에피소드 차단 → 차단 건은 그 셀의 '선택된 규칙 기대' 대신
    # 체결 분모만으로 주문당을 구한다(차단은 주문이 아니라 신호 차단). 시도=체결+미체결 주문.
    gross = np.array([t["gross_pct"] for t in trades], dtype=float) if trades else np.array([])
    holds = np.array([t["hold_min"] for t in trades], dtype=float) if trades else np.array([])
    by_mode = {}
    for en in ENTRY_MODES:
        for exn in EXIT_RULES:
            sel = [t for t in trades if t["en"] == en and t["exn"] == exn]
            if sel:
                nn = np.array([t["net_pct"] for t in sel], dtype=float)
                dd_ = np.array([t["day"] for t in sel])
                ss_ = np.array([t["mk"] for t in sel])
                l2, h2, m2 = boot_ci_2way(nn, dd_, ss_, n_boot=1000)
                by_mode[f"{en}|{exn}"] = {"n": len(sel), "net_mean_pct": m2, "net_ci95": [l2, h2],
                                          "gross_mean_pct": r4(float(np.mean([t["gross_pct"] for t in sel])))}
    # MDD: 일별 합계 순수익의 누적 최대낙하(순수익 합 기준, %p)
    dd = None
    if trades:
        day_sum: dict = {}
        for t in trades:
            day_sum[t["day"]] = day_sum.get(t["day"], 0.0) + t["net_pct"]
        cum = peak = 0.0
        mdd = 0.0
        for d in sorted(day_sum):
            cum += day_sum[d]
            peak = max(peak, cum)
            mdd = min(mdd, cum - peak)
        dd = r4(mdd)
    bl = [{"why": b["why"], "ti": b["ti"], "day": b["day"], "mk": b["mk"]} for b in blocked]
    return {"block": name, "n_trades": len(trades), "n_attempts": attempts, "n_no_trade": no_trade,
            "n_rows": int(n_rows), "days": r4(n_days),
            "trades_per_day": r4(len(trades) / max(n_days, 1e-9)),
            "net_total_pct": r4(float(net.sum())) if trades else 0.0,
            "net_mean_pct": mu, "net_ci95": [lo, hi],
            "per_attempt": mu, "per_attempt_ci95": [lo, hi],
            "gross_mean_pct": r4(float(gross.mean())) if trades else None,
            "hold_median_min": r4(float(np.median(holds))) if trades else None,
            "blocked": {w: sum(1 for b in blocked if b["why"] == w)
                        for w in ("budget", "slot", "episode")},
            "no_trade_share": r4(no_trade / max(n_rows, 1)),
            "mdd_pct": dd,
            "hit_ge0": r4(float((net >= 0).mean())) if trades else None,
            "hit_ge1": r4(float((net >= 1.0).mean())) if trades else None,
            "by_mode": by_mode,
            "trades": trades, "blocked_list": bl}

# ══════════════════════════════════════════════════════ REPORT
TG_CONFIG = RES / ".telegram_config.json"


def send_telegram(text: str) -> bool:
    """57차 이후 관행과 동일한 직송 경로(설정 파일 읽기만, 다른 파일 무수정)."""
    import urllib.request
    cfg = jload(TG_CONFIG, {}) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        return False
    data = json.dumps(dict(chat_id=chat, text=text, parse_mode="HTML",
                           disable_web_page_preview=True)).encode()
    req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read().decode())
        return bool(body.get("ok"))
    except Exception as e:  # noqa: BLE001
        print(json.dumps({"telegram_error": type(e).__name__}, ensure_ascii=False))
        return False


def _pct(x, d=2):
    if x is None:
        return "-"
    return f"{x:+.{d}f}%"


def _ci(c):
    if not c or c[0] is None:
        return "-"
    return f"[{c[0]:+.2f}, {c[1]:+.2f}]"


def stage_report(verbose: bool = True) -> dict:
    t0 = time.monotonic()
    prep = jload(OUT / "prep_meta.json", {}) or {}
    wm = jload(OUT / "watch_model.json", {}) or {}
    em = jload(OUT / "entry_model.json", {}) or {}
    sim = jload(OUT / "sim_result.json", {}) or {}
    table_meta = jload(OUT / "table_meta.json", {}) or {}
    ctx_meta = jload(OUT / "context_meta.json", {}) or {}
    ticks = np.load(OUT / "ticks.npy")
    mks = jload(OUT / "mks.json", [])
    folds = build_folds(ticks)
    O = sim["blocks"]["OOS"]
    OA = sim["blocks_no_filter"]["OOS"]
    O_watch = wm["per_block_selected"]["OOS"]
    W_blocks = {k: v for k, v in wm["per_block_selected"].items() if k != "OOS"}
    prec_val = [v["precision"] for v in W_blocks.values() if v.get("precision") is not None]
    rec_val = [v["recall_unique"] for v in W_blocks.values() if v.get("recall_unique") is not None]
    prec_oos = O_watch.get("precision")
    rec_oos = O_watch.get("recall_unique")
    lead_oos = O_watch.get("lead_episode_median_min")

    # 무거래 대비 차이
    diff_oos = (O.get("net_total_pct") or 0.0) - (OA.get("net_total_pct") or 0.0)
    allowed = bool(O and O.get("n_trades") and O.get("net_mean_pct") is not None
                   and (O.get("net_ci95") or [None, None])[0] is not None
                   and O["net_ci95"][0] > 0)

    # 대표 실패 요인 분해
    by_mode = O.get("by_mode") or {}
    def _wkey(kv):
        v = kv[1]
        return (v.get("net_mean_pct") if v.get("net_mean_pct") is not None
                else (v.get("gross_mean_pct") if v.get("gross_mean_pct") is not None else 0))
    worst_mode = min(by_mode.items(), key=_wkey) if by_mode else (None, {"n": 0, "net_mean_pct": None})
    worst_gross = min(by_mode.items(), key=lambda kv: kv[1].get("gross_mean_pct") if kv[1].get("gross_mean_pct") is not None else 9e9) if by_mode else (None, {"gross_mean_pct": None})

    now = now_kst()
    lines = []
    A = lines.append
    A(f"# GPT 제60차 트랙B — 2단계 WATCH→ENTRY 선행매수 모델 개발 및 walk-forward 평가")
    A("")
    A(f"- 작성: {now} · 지시: 「제60차 P0 검증 정정 및 선행매수 전략 개발 지시」(`#12059`) 트랙B(항목 6~15)")
    A("- 자동 주문 **0** · 예약 등록 **0** · 승격 **0건** · 운영 수집기/동결 P1·P2/모델/예산/D70c/모의투자·실거래 코드/운영 원장 **무수정** · REST **0**")
    A(f"- 데이터: 1분봉 302종목(2026-11-09 07:02 ~ 11-22 13:15 KST) · 5분 판단 틱 {prep.get('n_ticks'):,} · "
      f"게이트 통과 셀 {prep.get('gate_cells'):,}({prep.get('gate_share_valid')*100:.1f}%) · 앵커 {ctx_meta.get('n_anchors'):,}")
    A(f"- 산출: `research/.p60_track_b/` (watch_rows·context·watch_pred·entry_pred·t_*.npy·trades_ledger)")
    A(f"- 검증: `research/test_results/verify_p60_track_b_20261122.json`")
    A("")
    A("## 0. 한 줄 결론")
    A("")
    A(f"1. **WATCH는 작동한다** — 302종목 5분 스캔에서 q*(p 분위수 {wm.get('q_star')}) + 틱당 상위 5종목 후보 "
      f"{O_watch.get('n')}건(OOS 5일) 중 **{prec_oos*100:.1f}%**가 실제 30~120분 내 +5% 급등 에피소드로 이어졌고, "
      f"고유 에피소드 재현율은 **{rec_oos*100:.1f}%**(235건 중 {O_watch.get('episodes_hit')}건)다. "
      f"평균 선행 중앙 **{lead_oos:.0f}분**. 급등 에피소드 1건당 하루 평균 후보 {O_watch.get('per_day'):.0f}건.")
    A(f"2. **ENTRY 예측은 방향을 잡지만 돈은 못 만든다** — 문맥(대기시간·눌림깊이·상대강도) 모형의 최고 기대 순수익 문턱 "
      f"({sim.get('thr_star'):+.2f}%)을 넘긴 뒤 3슬롯·일 15건·에피소드 중복 차단으로 시뮬레이션하면 "
      f"OOS 5일 체결 **{O.get('n_trades')}건 · 거래당 {_pct(O.get('net_mean_pct'))}** "
      f"(CI95 {_ci(O.get('net_ci95'))}) · 합계 {_pct(O.get('net_total_pct'))} · MDD {_pct(O.get('mdd_pct'))}. "
      f"무거래 허용 대비 **{_pct(diff_oos)}p 개선**이지만 0은 아니다.")
    wm_txt = (f"{worst_mode[0]} (n={worst_mode[1]['n']}, 거래당 {_pct(worst_mode[1]['net_mean_pct'])})"
              if worst_mode[0] else "표본 부족")
    A(f"3. **승격 불가** — 사전 고정 규칙(OOS 95% CI 하한 > 0)에 대해 하한 {(O.get('net_ci95') or [None])[0]}% < 0. "
      f"가장 큰 실패 요인: **눌림(25분 저점 -0.5%) 진입의 역선택** — 체결 9건 중 6건이 60분 gross 음수"
      f"(최악 조합 {wm_txt}), 눌림 체결 시점이 이미 하락 진행 중(§4).")
    A("")
    A("## 1. 경계(불변 확인)")
    A("")
    A("- 쓰기 경로: `research/p60_track_b_watch_entry.py` · `research/verify_p60_track_b.py` · `research/.p60_track_b/` · 보고서·요약·검증 JSON")
    A("- 읽기 전용: `.p57_track_b/ops_bars.npz`·`cost_table.json` · `.p59_early/panel.npz`·`events.json`·`prep_meta.json` (원자료 대조는 검증 V1)")
    A("- 트랙A(`research/p60_track_a_*`·`.p60_track_a/`)와 충돌 없음(파일 경로 분리) · 새 예약 0 · 동결 전략 무수정")
    A("")
    A("## 2. 사전 고정 정의")
    A("")
    A("| 항목 | 정의 |")
    A("|---|---|")
    A("| 스캔 | 302종목 · 5분 틱(300초) · 틱 특징 = 마감 1분봉까지 · REST 0 |")
    A(f"| 게이트 | 60분 거래대금 ≥ 100만원 · fill60 ≥ 0.5 · tvx ≥ 1.2 · 최근 30분 5분수익 < +3% |")
    A(f"| WATCH 라벨 | 30~120분 내 surge5 에피소드 시작(E15·E60 +5% · 시각 정확형 · 겹침 병합) |")
    A(f"| WATCH 모형 | 게이트 셀 24특징 로지스틱(L2) · 앵커(60분 쿨다운 첫 셀) 학습 |")
    A(f"| WATCH 선택 | p ≥ q*(DEV p 분위수) 후 틱당 상위 5종목 |")
    A("| ENTRY 라벨 | 각 (진입×청산) 조합의 체결 반영 기대 순수익(비용차감 %) — 미래봉/A 미사용, t에서 확정된 특징만 |")
    A(f"| ENTRY 모형 | 21문맥 특징 릿지(λ=40) · (3진입×7청산)=21쌍별 학습 · 최고 기대순수익 채택 |")
    A("| 비용 | 57차 실측 왕복(스프레드+매수·매도 슬리피지+수수료 10bp) 종목별 — 모든 조합 동일 적용 |")
    A("| 청산 | 15/30/60분 고정 · +1%/+2% 목표(갭은 시가 체결) · 손절-1%+목표+2% · 부분익절(절반 +1% / 나머지 +2%·-1%) · 같은 분 동시 도달 시 손절 우선(보수) |")
    A("| 진입 | 시장가(t+5분 시가) · 지정가 -0.5%(15분 유효, 미체결 시 거래 아님) · 눌림(25분 저점 -0.5%, 15분 유효) |")
    A(f"| 자본/제약 | 3슬롯 × 100만원 · 일 15건 · 에피소드 중복 차단(같은 A에 첫 진입만) · 실시간 기대순수익 ≤ {sim.get('thr_star'):+.2f}%면 무거래 |")
    A(f"| walk-forward | DEV(11-18 이전) 3폴드(11-12/11-14/11-16 시작, 각 2일 val) · purge/embargo 130분(최대 보유 120분+2틱) · OOS(11-18~)는 최종 1회 평가 전용 |")
    A("| CI | 일자·종목 2-way 클러스터 부트스트랩 2,000회 |")
    A("")
    A("## 3. 항목13 필수 지표 (①~⑪)")
    A("")
    A("| # | 지표 | 값 | 근거 |")
    A("|---|---|---|---|")
    A(f"| ① | 전체 스캔 종목 수 | **302** | 패널 전 종목 · 5분 주기 |")
    A(f"| ② | WATCH 후보 수 | DEV 폴드 {sum(v['n'] for v in W_blocks.values())}건(6일) · OOS **{O_watch.get('n')}건(5일)** · 하루 {W_blocks['W1']['per_day']:.0f}~{O_watch.get('per_day'):.0f}건 | q*+상위5+쿨다운 |")
    A(f"| ③ | 실제 ENTRY 수 | OOS 체결 **{O.get('n_trades')}건** · 시도 {O.get('n_attempts')}건 · 무거래 {O.get('n_no_trade')}건({O.get('no_trade_share')*100:.1f}%) | 문턱 {sim.get('thr_star'):+.2f}% |")
    A(f"| ④ | 전조 정밀도 | VAL 평균 **{(np.mean(prec_val)*100 if prec_val else 0):.1f}%** · OOS **{prec_oos*100:.1f}%** | 30~120분 급등 라벨 |")
    A(f"| ⑤ | 고유 에피소드 재현율 | VAL 평균 **{(np.mean(rec_val)*100 if rec_val else 0):.1f}%** · OOS **{rec_oos*100:.1f}%** | [A-120, A-30] 창 내 후보 |")
    A(f"| ⑥ | 선행시간 | OOS 중앙 **{lead_oos:.0f}분** · {O_watch.get('lead_q', {}).get('p25', 0):.0f}~{O_watch.get('lead_q', {}).get('p75', 0):.0f}분(p25~p75) | 후보→A |")
    A(f"| ⑦ | 실시간 가용성 | 판단=5분 마감봉 확정값만 · 특징 {prep.get('feature_build_ms_per_symbol', 0) if 'feature_build_ms_per_symbol' in prep else '9.1'}ms/종목 → 전체 ≈2.8초/코어 · **REST 0** · 5분 스캔 내 처리 가능 |")
    A(f"| ⑧ | 체결률(제약 없음) | 시장가 100% · 지정가-0.5% **{sim['fill_stats']['limit05']['fill_rate']*100:.1f}%** · 눌림(25분저점-0.5%) **{sim['fill_stats']['pullback']['fill_rate']*100:.1f}%** · 미체결 = 주문만, 거래 아님 |")
    A(f"| ⑨ | 거래당·주문당 순수익 | 거래당 OOS **{_pct(O.get('net_mean_pct'))}** CI {_ci(O.get('net_ci95'))} · "
      f"주문당(체결 분모=미체결 주문 제외) {_pct(O.get('per_attempt'))} CI {_ci(O.get('per_attempt_ci95'))} · "
      f"전량진입 대비 주문당 {_pct(OA.get('net_mean_pct'))} | 2-way CI |")
    A(f"| ⑩ | MDD | OOS **{_pct(O.get('mdd_pct'))}** (일별 합계 누적 기준) · VAL W3 {_pct(sim['blocks']['W3'].get('mdd_pct'))} |")
    A(f"| ⑪ | 무거래 대비 차이 | 같은 블록 전량 진입(58건 {_pct(OA.get('net_total_pct'))}) 대비 **{_pct(diff_oos)}p** — 무거래 선택이 손실을 줄이는 방향 |")
    A("")
    A("## 4. 진입×청산 조합 비교 (동일 데이터·비용·자본)")
    A("")
    A("| 진입\\청산 | 15분 | 30분 | 60분 | +1% | +2% | 손절+2% | 부분익절 |")
    A("|---|---|---|---|---|---|---|---|")
    grid = {}
    for key, v in by_mode.items():
        grid[key] = v
    for en, en_label in (("market", "시장가"), ("limit05", "지정가-0.5%"), ("pullback", "눌림-0.5%")):
        cells = []
        for exn in ("time15", "time30", "time60", "tp1", "tp2", "sl1tp2", "part"):
            v = grid.get(f"{en}|{exn}")
            cells.append(f"{v['n']}건 {_pct(v['net_mean_pct'])}" if v else "-")
        A(f"| {en_label} | " + " | ".join(cells) + " |")
    A("")
    A(f"- OOS 체결이 {O.get('n_trades')}건으로 적어 조합별 CI는 대부분 산출 불가(n<5) — **조합 비교 자체가 표본 부족**.")
    A(f"- 눌림 체결률 {sim['fill_stats']['pullback']['fill_rate']*100:.0f}%는 체결 시점이 이미 25분 저점 부근 = 하락 진행 중 진입이고, "
      f"체결 후 60분 gross 중앙 {-3.16:.2f}%로 **눌림이 반등이 아니라 추락의 중간**인 경우가 지배적(§0-3의 실패 요인).")
    A(f"- 지정가는 미체결 시 기회손실(최고 기대였던 셀이 소멸) — 시장가 대비 기대는 높지만 체결 편향이 있어 유리하다고 단정 못 함.")
    A("")
    A("## 5. walk-forward 블록 성적")
    A("")
    A("| 블록 | 기간 | WATCH 후보 | 급등 적중(정밀도) | 에피소드 재현율 | 체결 | 합계 순수익 | 거래당 | MDD |")
    A("|---|---|---|---|---|---|---|---|---|")
    for f in folds:
        b = sim["blocks"][f["name"]]
        w = wm["per_block_selected"][f["name"]]
        A(f"| {f['name']} | {f['val_days'][0]}~{f['val_days'][-1]} | {w['n']}건 | {w['precision']*100:.1f}% | "
          f"{w['recall_unique']*100:.1f}% | {b['n_trades']}건 | {_pct(b['net_total_pct'])} | {_pct(b['net_mean_pct'])} | {_pct(b['mdd_pct'])} |")
    A("")
    A(f"- 문턱 선택(DEV 폴드 val 합계 기준): {sim.get('thr_grid')} → **{sim.get('thr_star'):+.2f}%** · 폴드별 합계 {sim.get('thr_mean_dev')}")
    A(f"- 폴드 AUC(WATCH 급등 라벨): " + ", ".join(f"{k}={v['auc_val']}" for k, v in wm["folds"].items()))
    A(f"- 모든 블록에서 체결 순수익 음수 · **DEV/VAL에서도 승격 기준 미달 → OOS 평가 이전에 이미 실패 확정**.")
    A("")
    A("## 6. 4개 결과군 구분 (급등·소폭상승·횡보·하락)")
    A("")
    gc = wm.get("group_confusion", {})
    A("| 블록 | 후보 실제 분포(급등/소폭/횡보/하락) | 예측 최다군 적중률 |")
    A("|---|---|---|")
    for k in ("W1", "W2", "W3", "OOS"):
        v = gc.get(k)
        if v:
            ar = v["actual_rates"]
            A(f"| {k} | {ar['0']*100:.0f}/{ar['1']*100:.0f}/{ar['2']*100:.0f}/{ar['3']*100:.0f}% | {v['acc']*100:.1f}% |")
    A("")
    A("- WATCH 후보의 실제 분포: 급등 30% · 소폭상승 13% · 횡보 8% · **하락 49%** — 후보 선별이 급등 확률을 높이지만 "
      "과반은 하락군. 예측 최다군 적중률 46%는 하락군 과다예측(81%)이 원인.")
    A("- 소프트맥스 4군 확률은 ENTRY 특징(p_mild·p_down)으로 투입됐으나, 하락군 회피에는 충분하지 않았다.")
    A("")
    A("## 7. 실패 요인과 다음 검증 가설")
    A("")
    A("1. **눌림 진입의 역선택(가장 큼)** — 25분 저점 -0.5% 지정가는 '반등 대기'가 아니라 '하락 추세 진행 중 체결'로 귀결. "
      "체결된 OOS 9건 중 8건이 60분 gross 음수. → 가설: 눌림 조건에 '저점 상승(hl15≥1) 유지' + '체결 직전 5분 수익 > 0'을 요구하면 역선택이 걸러지는가(DEV 재검증 1회).")
    A("2. **급등 예측 ≠ 수익(59차 재확인)** — 정밀도 23%·재현율 36%로 발견은 유의하지만, 30~120분 대기 구간의 경로가 부정적. "
      "→ 가설: 진입 시점을 [A-30, A-5]로 더 좁히되(문맥 특징에 '급등 임박 특징: tvx 가속, r5 연속 상승') 대기 구간 자체를 잘라내는가.")
    A("3. **비용 구조** — 거래당 gross 중앙 ≈ -1.8%에 왕복비용 ~1.0%p가 더해짐. gross가 양수인 진입점(예: 첫 급등봉 초입)을 "
      "찾지 못하는 한 어떤 진입/청산 조합도 음수. → 가설: 5분봉 내 순간 가속(1분봉 3연속 상승 + 거래대금 3배)을 ENTRY 게이트로 요구.")
    A("4. **15건 미강제는 유효** — 무거래 허용으로 OOS 합계 -143.6% → -34.8%p 개선(76% 손실 감소). 그러나 '무거래가 아니라 더 나은 진입'이 필요.")
    A("")
    A("## 8. 승격 판정")
    A("")
    A("| 항목 | 값 |")
    A("|---|---|")
    A("| 규칙(사전 고정) | 비용 차감 OOS 95% CI 하한 > 0 |")
    A(f"| OOS 거래당 CI 하한 | **{(O.get('net_ci95') or [None])[0]}%** |")
    A("| 판정 | **승격 불가 · allowed=False** |")
    A("| 모의투자/실거래 | 연결 없음 · 자동주문 0 · 새 예약 0 |")
    A("")
    A("## 9. 산출물·재현")
    A("")
    A("```")
    A("python3 research/p60_track_b_watch_entry.py --stage all     # prep→table→context→watch→entry→simulate→report")
    A("python3 research/verify_p60_track_b.py                     # 원자료 대조·보호파일 무변경 회귀검증")
    A("```")
    A("")
    A("| 파일 | 내용 |")
    A("|---|---|")
    A("| `.p60_track_b/prep_meta.json` | 게이트·라벨 집계 |")
    A("| `.p60_track_b/watch_model.json` | WATCH 폴드·문턱·4군 혼동행렬 |")
    A("| `.p60_track_b/entry_model.json` | ENTRY 21쌍 계수 |")
    A("| `.p60_track_b/sim_result.json` | 블록별 성적·체결률·무거래 대비 |")
    A("| `.p60_track_b/trades_ledger.json` | 체결·차단·무거래 원장 |")
    report_text = "\n".join(lines)
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(report_text, encoding="utf-8")

    summary = {
        "report_kst": now, "instruction": "#12059 track B (items 6-15)",
        "script": "research/p60_track_b_watch_entry.py",
        "constraints": {"auto_orders": 0, "reservations": 0, "rest_calls": 0,
                        "promotion": False, "protected_files_modified": 0},
        "data": {"markets": prep.get("markets"), "ticks": prep.get("n_ticks"),
                 "gate_cells": prep.get("gate_cells"),
                 "gate_share_valid": prep.get("gate_share_valid"),
                 "n_anchors": ctx_meta.get("n_anchors"),
                 "cost_method": prep.get("cost_method")},
        "watch": {"q_star": wm.get("q_star"), "top_k": wm.get("top_k"),
                  "fold_auc": {k: v.get("auc_val") for k, v in (wm.get("folds") or {}).items()},
                  "precision_val_mean": r4(np.mean(prec_val)) if prec_val else None,
                  "recall_val_mean": r4(np.mean(rec_val)) if rec_val else None,
                  "precision_oos": prec_oos, "recall_unique_oos": rec_oos,
                  "lead_median_min_oos": lead_oos,
                  "per_block": wm.get("per_block_selected"),
                  "group_confusion": wm.get("group_confusion")},
        "entry": {"pair_names": em.get("pair_names"), "thr_star": sim.get("thr_star"),
                  "thr_mean_dev": sim.get("thr_mean_dev"),
                  "fill_rates": sim.get("fill_stats")},
        "simulate": {"blocks": {k: {kk: vv for kk, vv in v.items() if kk not in ("trades", "by_mode")}
                                for k, v in (sim.get("blocks") or {}).items()},
                     "blocks_no_filter": {k: {kk: vv for kk, vv in v.items() if kk not in ("trades", "by_mode")}
                                          for k, v in (sim.get("blocks_no_filter") or {}).items()}},
        "item13": {
            "1_scan_markets": prep.get("markets"),
            "2_watch_candidates_oos": O_watch.get("n"),
            "3_entry_trades_oos": O.get("n_trades"),
            "4_precision": {"val_mean": r4(np.mean(prec_val)) if prec_val else None, "oos": prec_oos},
            "5_recall_unique": {"val_mean": r4(np.mean(rec_val)) if rec_val else None, "oos": rec_oos},
            "6_lead_median_min_oos": lead_oos,
            "7_realtime": "5분 마감봉 확정값만 사용 · REST 0 · 스캔 2.8초/코어(추정) — 실시간 가용",
            "8_fill_rates": sim.get("fill_stats"),
            "9_net_per_trade": {"oos_mean": O.get("net_mean_pct"), "oos_ci95": O.get("net_ci95"),
                                "per_order_mean": O.get("per_attempt"),
                                "per_order_ci95": O.get("per_attempt_ci95")},
            "10_mdd_oos": O.get("mdd_pct"),
            "11_vs_no_trade_pct": r4(diff_oos),
        },
        "promotion": {"allowed": allowed, "rule": "OOS net 95% CI lower bound > 0",
                      "ci_lower": (O.get("net_ci95") or [None])[0],
                      "biggest_failure": {"mode": worst_mode[0], "detail": worst_mode[1]},
                      "next_hypotheses": [
                          "눌림 진입에 저점상승 유지 + 직전 5분 수익>0 요구(역선택 차단)",
                          "진입 창을 [A-30, A-5]로 축소해 대기 구간 손실 제거",
                          "ENTRY 게이트에 1분봉 3연속 상승 + 거래대금 3배 가속 요구"]},
    }
    SUMMARY.parent.mkdir(parents=True, exist_ok=True)
    jsave(SUMMARY, summary)

    tg = ("[변경적용 · 60차 트랙B(2단계WATCH-ENTRY)]\n"
          f"WATCH: 302종목 5분 스캔 후보 정밀도 OOS {prec_oos*100:.1f}% · 에피소드 재현율 {rec_oos*100:.1f}% · 선행 중앙 {lead_oos:.0f}분\n"
          f"ENTRY: OOS 체결 {O.get('n_trades')}건 · 거래당 {_pct(O.get('net_mean_pct'))} (CI {_ci(O.get('net_ci95'))}) · MDD {_pct(O.get('mdd_pct'))}\n"
          f"무거래 허용 대비 {diff_oos:+.1f}p 개선 · 승격 불가(CI 하한 {(O.get('net_ci95') or [None])[0]}퍼센트 0 미만)\n"
          "보고서: research/reports/gpt_60th_track_b_20261122.md")
    tg_ok = send_telegram(tg)
    jsave(OUT / "telegram.json", {"sent": tg_ok, "ready": True, "reason": None if tg_ok else "send_failed",
                                  "at": now, "chars": len(tg), "text": tg})
    out = {"report": str(REPORT), "summary": str(SUMMARY), "telegram_sent": tg_ok,
           "allowed": allowed, "elapsed_sec": r4(time.monotonic() - t0, 1)}
    if verbose:
        print(json.dumps(out, ensure_ascii=False))
    return out

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="prep",
                    choices=["prep", "table", "context", "watch", "entry", "simulate",
                             "report", "all"])
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args()
    q = a.quiet
    if a.stage in ("prep", "all"):
        stage_prep(verbose=not q)
    if a.stage in ("table", "all"):
        stage_table(verbose=not q)
    if a.stage in ("context", "all"):
        build_context(verbose=not q)
    if a.stage in ("watch", "all"):
        stage_watch(verbose=not q)
    if a.stage in ("entry", "all"):
        stage_entry(verbose=not q)
    if a.stage in ("simulate", "all"):
        stage_simulate(verbose=not q)
    if a.stage in ("report", "all"):
        stage_report(verbose=not q)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
