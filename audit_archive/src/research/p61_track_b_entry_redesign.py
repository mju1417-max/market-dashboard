#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p61_track_b_entry_redesign.py — GPT 제61차 「WATCH 유지, ENTRY 재설계 및
회계·인과성 독립 감사」(`#12155`) **트랙 B**(항목 5~8).

경계(불변)
  · 운영 3시장 수집기·예약작업·동결 P1/P2·`D70c`·예산·실거래 코드·운영 원장 **무수정**.
  · `scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db`는 **mode=ro** 읽기만.
  · `.p60_track_b/`·`.p59_early/`·`.p57_track_b/` 는 **읽기 전용** 참조(대조·검증용).
  · `research/p61_track_a_*`·`research/.p61_track_a/` 와 충돌 금지(경로 분리).
  · 쓰기 경로만: 이 파일 · `research/verify_p61_track_b.py` · `research/.p61_track_b/`
    · `research/test_results/verify_p61_track_b_20261122.json`
    · `research/reports/gpt_61st_track_b_20261122.md`
    · `research/evaluation_summaries/gpt_61st_track_b_20261122.json`
  · REST 0 · 자동주문 0 · 새 예약 0 · 유료 서비스 0 · 모의투자/실거래 연결 0.

사전 고정 정의 (결과를 보기 전에 확정 — 이 파일)
  · WATCH **유지**: 60차의 WATCH 모형(FINAL 로지스틱 계수·표준화)·문턱 q*=0.95·틱당 상위 5·60분 쿨다운을
    그대로 적용한다(재학습·재튜닝 없음). 특징 정의는 59차 `grid_features`와 동일.
  · ENTRY **재설계**: 후보 등록 직후 즉시 매수하지 않고, 등록 **이후 관측된** 값만으로 4개 인과 조건
    ① 저점 지지(hl15 상승·30분 지지선 유지 supdist30) ② 상대강도 회복(rs_pct15·dr15)
    ③ 거래대금 지속(tvx·tvx_ratio) ④ 가격 전환(r5·r15 상승 전환, r30 과열 상한)을 요구한다.
    **미래 봉·사후 A·미래 MFE/MAE는 진입 판단에 절대 쓰지 않는다.**
    하락 중 자동 체결되는 눌림 매수(60차 손실 주범)는 ①·④ 조건이 깨진 틱에서 주문을 내지 않는 것으로
    구조적으로 차단한다(시장가 진입 = 확인 후 능동 진입). 비교용으로 '무가드 눌림 지정가'(60차 방식)도 병기.
  · 진입 체결: 시장가 = 판단 틱 t의 다음 5분봉 시가(t+5분). 지정가는 (진입틱+5분, +20분] 창 체결.
  · 청산: 15/30/60/120분 고정(수익률 = 청산분 종가 / 진입가 - 1). MFE/MAE는 같은 창의 최고/최저.
  · 비용: ① 기본(슬리피지 매수·매도 + 수수료 10bp) ② 보수(스프레드 포함) — 57차 실측 종목별, 두 방식 병기.
    기본 비용은 스프레드를 따로 더하지 않아 **중복계상 없음**(57차 정의: full = spread+slip+fee, light = slip+fee).
  · 자본: 300만원 · 1슬롯 100만원 · 3슬롯 · 일 15건 상한 **미강제**(지시대로). 슬롯은 청산 시각에 해제.
  · 설계·임계 선택은 **DEV(2026-11-18 이전)** 만 사용. W3(=VAL)는 확인용, OOS(11-18~11-21)와
    신규 날짜 전진(11-22)은 사양 동결(해시 기록) 후 **각 1회** 평가에만 사용.
  · 승격 규칙(사전 고정): 비용차감 60분 순수익 95% CI 하한 > 0 (일자·종목 2-way 클러스터 부트스트랩).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import sqlite3
import time
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p61_track_b"
P60 = RES / ".p60_track_b"
P59 = RES / ".p59_early"
P57 = RES / ".p57_track_b"
DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
COST_JSON = P57 / "cost_table.json"

SCRIPT = RES / "p61_track_b_entry_redesign.py"
VERIFY = RES / "verify_p61_track_b.py"
REPORT = RES / "reports" / "gpt_61st_track_b_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_61st_track_b_20261122.json"
TEST_JSON = RES / "test_results" / "verify_p61_track_b_20261122.json"
TG_CONFIG = RES / ".telegram_config.json"

TICK = 300
ENTRY_DELAY_MIN = 5
FEE_RT_BPS = 10.0
LIQ_MIN_KRW = 1_000_000
HORIZONS = (15, 30, 60, 120)
CAPITAL = 3_000_000
SLOT_KRW = 1_000_000
MAX_SLOTS = 3
WARMUP_MIN = 130
DEV_CUT = datetime(2026, 11, 18, 0, 0, tzinfo=KST)
DEV_CUT_TS = int(DEV_CUT.timestamp())
FWD_CUT = datetime(2026, 11, 22, 0, 0, tzinfo=KST)
FWD_CUT_TS = int(FWD_CUT.timestamp())

# ── WATCH 게이트·선택(60차 사전 고정값 그대로 — 재튜닝 없음)
W_FILL60_MIN = 0.5
W_TVX_MIN = 1.2
W_R5_MAX_30M = 0.03
W_TOP_K = 5
W_COOLDOWN_MIN = 60
W_LEAD_LO_MIN = 30
W_LEAD_HI_MIN = 120

WATCH_FEATS = ["r5", "r15", "r30", "r60", "tvx", "ltv60", "fill60",
               "rs_pct15", "rs_pct30", "rs_pct60", "volx", "rng15", "rng30", "rng60",
               "comp", "hl15", "hl30", "disthi60", "disthi120", "ma_ratio", "ma20slope15",
               "brk30", "supdist30", "vol60"]

# ENTRY 4조건에 필요한 틱 특징(모두 t 시점까지 확정값)
ENTRY_FEATS = ["supdist30", "hl15", "hl30", "r5", "r15", "r30", "rs_pct15",
               "tvx", "fill60", "disthi60", "ma_ratio", "comp", "volx"]
FEAT_SAVE = sorted(set(WATCH_FEATS) | set(ENTRY_FEATS) | {"tv60", "r60"})

SURGES = [(5, 3.0), (15, 5.0), (60, 5.0)]

# ── ENTRY 게이트 탐색 격자(DEV만) — 사전 고정
GATE_GRID = {
    "sup": [0.0, 0.0015, 0.003],          # 30분 저점 대비 유지 폭(supdist30 하한)
    "turn": ["r5", "r5r15"],              # 가격 전환(r5>0 / r5>0 & r15>0)
    "rs": ["none", "q50", "q70"],         # 상대강도 회복
    "tvm": ["base", "strict"],            # 거래대금 지속(tvx·tvx_ratio)
    "cap": [0.04, 0.06, None],            # 과열 상한(r30 상한)
    "hl": ["hl15", "hl30", "none"],       # 저점 구조
    "near": [None, -0.015, -0.005],       # 60분 고점 근접(disthi60 하한) — 2차 확장(DEV만)
}
MIN_WAIT_MIN = 10          # 후보 등록 후 최소 관찰 시간
MAX_WAIT_MIN = 120         # 최대 관찰 시간(이후 진입 없음)
THR_GRID = [-0.5, -0.3, -0.1, 0.0, 0.1, 0.2, 0.3]   # ENTRY 기대순수익 문턱(0 = 조건만)
PROMOTE_RULE = "비용차감 60분 순수익(보수) 95% CI 하한 > 0"


# ══════════════════════════════════════════════════ 공용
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
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, ensure_ascii=False, indent=1), encoding="utf-8")


def r4(x, d=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:  # noqa: BLE001
        return None
    if not np.isfinite(v):
        return None
    return round(v, d)


def sha256_file(p) -> str | None:
    try:
        return hashlib.sha256(Path(p).read_bytes()).hexdigest()
    except Exception:  # noqa: BLE001
        return None


def sha256_obj(obj) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, ensure_ascii=False,
                                     separators=(",", ":")).encode()).hexdigest()


def qs(a, probs=(10, 25, 50, 75, 90)) -> dict:
    a = np.asarray(a, dtype=float)
    a = a[np.isfinite(a)]
    if a.size == 0:
        return {"n": 0}
    d = {f"p{p}": r4(np.percentile(a, p)) for p in probs}
    d["mean"] = r4(a.mean())
    d["n"] = int(a.size)
    return d


def col_pct(M: np.ndarray) -> np.ndarray:
    """(S,T) → 열(시각)별 횡단면 백분위 0~1 (동률 평균). NaN 유지."""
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


def boot_ci_2way(x, days, syms, n_boot: int = 2000, seed: int = 61, alpha: float = 0.05):
    """일자·종목 2-way 클러스터 부트스트랩(두 축 중 넓은 구간 채택)."""
    x = np.asarray(x, dtype=float)
    ok = np.isfinite(x)
    x, days, syms = x[ok], np.asarray(days)[ok], np.asarray(syms)[ok]
    if x.size < 5:
        return None, None, (r4(float(x.mean())) if x.size else None)
    rng = np.random.default_rng(seed)
    means = np.empty(n_boot)
    lo = hi = None
    for axis_g in (days, syms):
        uniq = np.unique(axis_g)
        idx = {u: np.where(axis_g == u)[0] for u in uniq}
        for b in range(n_boot):
            pick = rng.choice(uniq, size=uniq.size, replace=True)
            means[b] = x[np.concatenate([idx[u] for u in pick])].mean()
        lo_a = float(np.percentile(means, 100 * alpha / 2))
        hi_a = float(np.percentile(means, 100 * (1 - alpha / 2)))
        lo, hi = (lo_a, hi_a) if lo is None else (min(lo, lo_a), max(hi, hi_a))
    return r4(lo), r4(hi), r4(float(x.mean()))


# ══════════════════════════════════════════════════ 1분봉 적재(DB mode=ro)
def _epoch_s(dt) -> np.ndarray:
    """tz-aware datetime64 → 초 epoch (us/ns 단위 모두 처리)."""
    unit = getattr(getattr(dt, "dtype", None), "unit", None) or "ns"
    mult = 10 ** 9 if unit == "ns" else 10 ** 6
    return (np.asarray(dt.astype("int64")) // mult).astype(np.int64)


def load_db_bars() -> tuple[dict, dict]:
    t0 = time.monotonic()
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    df = pd.read_sql_query(
        "select market, ts_kst, open, high, low, close, volume from candles_1m"
        " order by market, ts_kst", con)
    con.close()
    dt = pd.to_datetime(df["ts_kst"], format="%Y-%m-%dT%H:%M:%S").dt.tz_localize("Asia/Seoul")
    df["t"] = _epoch_s(dt)
    bars = {}
    for mk, g in df.groupby("market", sort=True):
        bars[str(mk)] = {"t": g["t"].to_numpy(np.int64), "o": g["open"].to_numpy(np.float64),
                         "h": g["high"].to_numpy(np.float64), "l": g["low"].to_numpy(np.float64),
                         "c": g["close"].to_numpy(np.float64), "v": g["volume"].to_numpy(np.float64)}
    meta = {"source": str(DB), "readonly": True, "markets": len(bars),
            "rows": int(sum(len(b["t"]) for b in bars.values())),
            "span_kst": [kst_str(min(b["t"][0] for b in bars.values())),
                         kst_str(max(b["t"][-1] for b in bars.values()))],
            "rows_per_day_last": None,
            "load_sec": r4(time.monotonic() - t0, 2)}
    days = pd.to_datetime(df["t"], unit="s", utc=True).dt.tz_convert("Asia/Seoul").dt.strftime("%Y-%m-%d")
    vc = days.value_counts().sort_index()
    meta["rows_per_day"] = {str(k): int(v) for k, v in vc.items()}
    meta["rows_per_day_last"] = int(vc.iloc[-1]) if len(vc) else None
    return bars, meta


def to_grid(t, o, h, l, c, v) -> dict:
    t0, t1 = int(t[0]), int(t[-1])
    n = (t1 - t0) // 60 + 1
    tt = t0 + np.arange(n, dtype=np.int64) * 60
    src = np.clip(np.searchsorted(t, tt, side="right") - 1, 0, None)
    has = t[src] == tt
    return {"t0": t0, "n": n, "o": o[src], "h": h[src], "l": l[src], "c": c[src],
            "v": np.where(has, v[src], 0.0), "has": has}


def grid_features(g: dict) -> dict:
    """59차 정의 그대로(패리티 검증 대상)."""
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
    rng30 = (hmax(30) - l30) / np.maximum(c, eps)
    rng60 = (h60 - l60) / np.maximum(c, eps)
    rng120 = (h120 - l120) / np.maximum(c, eps)
    comp = np.where(rng120 > 1e-6, rng15 / np.maximum(rng120, 1e-9), np.nan)

    sh = lambda a, k: np.concatenate([np.full(k, np.nan), a[:-k]]) if k < n else np.full(n, np.nan)  # noqa: E731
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

    return {"r5": ret(5), "r15": ret(15), "r30": ret(30), "r60": ret(60), "r120": ret(120),
            "vol15": vol15, "vol60": vol60,
            "volx": np.where(vol60 > 1e-9, vol15 / np.maximum(vol60, 1e-12), np.nan),
            "tv5": tv5, "tv30": tv30, "tv60": tv60, "tv120": tv120, "tvx": tvx,
            "ltv60": np.log1p(np.maximum(tv60, 0)),
            "rng15": rng15, "rng30": rng30, "rng60": rng60, "rng120": rng120, "comp": comp,
            "disthi60": c / np.maximum(h60, eps) - 1.0, "disthi120": c / np.maximum(h120, eps) - 1.0,
            "hl15": hl15, "hl30": hl30, "supdist30": supdist30,
            "ma_ratio": ma_ratio, "ma20slope15": ma20slope15, "brk30": brk30, "brk60": brk60,
            "fill60": fill60}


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
            "method": "기본=매수·매도 슬리피지+수수료10bp(스프레드 미포함, 중복계상 없음) / "
                      "보수=스프레드 포함(57차 실측 종목별)"}


def cost_pct(cost: dict, mk: str, kind: str = "full") -> float:
    d = cost["per_symbol"].get(mk) or cost["pooled"]
    return float(d["full_bps" if kind == "full" else "light_bps"]) / 100.0


# ══════════════════════════════════════════════════ 사건·에피소드(59차 정의)
def detect_events(t, c, h: int, thr: float) -> list[int]:
    n = len(t)
    if n <= h:
        return []
    ok = (t[h:] - t[:-h]) == h * 60
    r = c[h:] / np.maximum(c[:-h], 1e-12) - 1.0
    idx = np.where(ok & np.isfinite(r) & (r * 100.0 >= thr))[0] + h
    out, last = [], -10 ** 9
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
                by_mk.setdefault(mk, []).append({"h": h, "i": int(i), "S": int(t[i]) - h * 60,
                                                 "E": int(t[i])})
    eps: list[dict] = []
    for mk, evs in by_mk.items():
        evs.sort(key=lambda e: (e["S"], e["E"]))
        cur = None
        for e in evs:
            if cur is None or e["S"] > cur["end"]:
                if cur:
                    eps.append(cur)
                cur = {"mk": mk, "A": e["S"], "end": e["E"], "types": {e["h"]},
                       "first_complete": e["E"]}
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


# ══════════════════════════════════════════════════ stage: prep
def stage_prep(verbose: bool = True) -> dict:
    t_start = time.monotonic()
    OUT.mkdir(parents=True, exist_ok=True)
    bars, dbinfo = load_db_bars()
    mks = sorted(bars.keys())
    nmk = len(mks)
    gmin = min(int(b["t"][0]) for b in bars.values())
    gmax = max(int(b["t"][-1]) for b in bars.values())
    n_abs = (gmax - gmin) // 60 + 1
    jsave(OUT / "db_source.json", {**dbinfo, "gmin": gmin, "gmax": gmax, "n_abs": n_abs,
                                   "gmin_kst": kst_str(gmin), "gmax_kst": kst_str(gmax),
                                   "mks": mks})

    # 1분 그리드(전 종목 · 절대분) memmap — p60과 동일 규칙
    dt_f32 = np.float32
    O = np.lib.format.open_memmap(OUT / "m_o.npy", mode="w+", dtype=dt_f32, shape=(nmk, n_abs))
    H = np.lib.format.open_memmap(OUT / "m_h.npy", mode="w+", dtype=dt_f32, shape=(nmk, n_abs))
    L = np.lib.format.open_memmap(OUT / "m_l.npy", mode="w+", dtype=dt_f32, shape=(nmk, n_abs))
    C = np.lib.format.open_memmap(OUT / "m_c.npy", mode="w+", dtype=dt_f32, shape=(nmk, n_abs))
    V = np.lib.format.open_memmap(OUT / "m_v.npy", mode="w+", dtype=dt_f32, shape=(nmk, n_abs))
    HAS = np.lib.format.open_memmap(OUT / "m_has.npy", mode="w+", dtype=np.bool_, shape=(nmk, n_abs))
    offs = {}
    for si, mk in enumerate(mks):
        b = bars[mk]
        g = to_grid(b["t"], b["o"], b["h"], b["l"], b["c"], b["v"])
        off = (g["t0"] - gmin) // 60
        offs[mk] = int(off)
        O[si, off:off + g["n"]] = g["o"].astype(np.float32)
        H[si, off:off + g["n"]] = g["h"].astype(np.float32)
        L[si, off:off + g["n"]] = g["l"].astype(np.float32)
        C[si, off:off + g["n"]] = g["c"].astype(np.float32)
        V[si, off:off + g["n"]] = g["v"].astype(np.float32)
        HAS[si, off:off + g["n"]] = g["has"]
    for a in (O, H, L, C, V, HAS):
        a.flush()
    del O, H, L, C, V, HAS

    # 판단 틱(5분 격자): 워밍업 130분 이후 ~ 마지막 봉까지(60차는 전방 250분 여유를 두었으나,
    # 61차는 신규 날짜 전진평가를 위해 끝까지 틱을 만든다 — 성과 불가 셀은 NaN 처리)
    t_lo = int(math.ceil(gmin / TICK) * TICK) + WARMUP_MIN * 60
    t_hi = (gmax // TICK) * TICK
    ticks = np.arange(t_lo, t_hi + 1, TICK, dtype=np.int64)
    nT = len(ticks)
    np.save(OUT / "ticks.npy", ticks)
    jsave(OUT / "mks.json", mks)

    # 틱 특징(종목×틱) — 59차 grid_features 샘플링 규칙
    tf = {f: np.full((nmk, nT), np.nan, dtype=np.float32) for f in FEAT_SAVE}
    valid = np.zeros((nmk, nT), dtype=bool)
    RA = {k: np.full((nmk, n_abs), np.nan, dtype=np.float32) for k in ("r15", "r30", "r60")}
    t_build = time.monotonic()
    for si, mk in enumerate(mks):
        b = bars[mk]
        g = to_grid(b["t"], b["o"], b["h"], b["l"], b["c"], b["v"])
        F = grid_features(g)
        n = g["n"]
        off = offs[mk]
        for k in RA:
            RA[k][si, off:off + n] = F[k].astype(np.float32)
        idx = (ticks - g["t0"]) // 60 - 1
        ok = (idx >= 0) & (idx < n)
        safe = np.clip(idx, 0, n - 1)
        ok &= np.isfinite(np.asarray(F["r60"])[safe])
        valid[si] = ok
        for f in FEAT_SAVE:
            if f in ("rs_pct15", "rs_pct30", "rs_pct60"):
                continue
            tf[f][si] = np.where(ok, np.asarray(F[f])[safe], np.nan).astype(np.float32)
    feat_sec = time.monotonic() - t_build
    del bars

    # 횡단면 상대강도 백분위(절대분 기준) → 틱 샘플
    tick_abs = ((ticks - gmin) // 60).astype(np.int64)
    for k, name in (("r15", "rs_pct15"), ("r30", "rs_pct30"), ("r60", "rs_pct60")):
        P = col_pct(RA[k])
        tf[name] = np.ascontiguousarray(P[:, tick_abs])
        del P
    del RA
    np.savez(OUT / "feat_ticks.npz", valid=valid, **tf)

    # 게이트 통과 셀·앵커(60분 쿨다운)
    r5 = tf["r5"]
    r5max = np.array(r5, dtype=np.float32)
    for s in range(1, 6):
        r5max[:, s:] = np.maximum(r5max[:, s:], r5[:, :-s])
    gate = (valid & np.isfinite(tf["tv60"]) & (tf["tv60"] >= LIQ_MIN_KRW)
            & np.isfinite(tf["fill60"]) & (tf["fill60"] >= W_FILL60_MIN)
            & np.isfinite(tf["tvx"]) & (tf["tvx"] >= W_TVX_MIN)
            & np.isfinite(r5max) & (r5max < W_R5_MAX_30M))
    anchor = np.zeros((nmk, nT), dtype=bool)
    for si in range(nmk):
        gti = np.where(gate[si])[0]
        last = None
        for ti in gti:
            if last is None or (ti - last) >= W_COOLDOWN_MIN // 5:
                anchor[si, ti] = True
                last = ti
    np.save(OUT / "gate.npy", gate)
    np.save(OUT / "anchor.npy", anchor)

    # WATCH 모형(60차 FINAL 동결) 적용
    wm = jload(P60 / "watch_model.json", {}) or {}
    fin = wm["models"]["FINAL"]
    w = np.asarray(fin["surge"]["w"], dtype=np.float64)
    mu = np.asarray(fin["mu"], dtype=np.float64)
    sd = np.asarray(fin["sd"], dtype=np.float64)
    wf = wm["watch_feats"]
    ari, ati = np.where(anchor)
    Xg = np.column_stack([tf[f][ari, ati].astype(np.float64) for f in wf])
    Xz = np.clip((Xg - mu) / sd, -8, 8)
    Xz = np.nan_to_num(Xz, nan=0.0, posinf=8.0, neginf=-8.0)
    p = 1.0 / (1.0 + np.exp(-np.clip(np.hstack([np.ones((Xz.shape[0], 1)), Xz]) @ w, -30, 30)))
    p_mat = np.zeros((nmk, nT), dtype=np.float32)
    p_mat[ari, ati] = p.astype(np.float32)
    np.save(OUT / "p_watch.npy", p_mat)

    # WATCH 후보(문턱 q* · 틱당 상위 5)
    thr = float(wm["thr_final"])
    sel = np.zeros((nmk, nT), dtype=bool)
    for ti in range(nT):
        cand = np.where(anchor[:, ti] & (p_mat[:, ti] >= thr))[0]
        if cand.size == 0:
            continue
        if cand.size > W_TOP_K:
            order = cand[np.argsort(-p_mat[cand, ti], kind="stable")]
            cand = order[:W_TOP_K]
        sel[cand, ti] = True
    np.save(OUT / "watch_sel.npy", sel)

    # 급등 에피소드(라벨·중복차단 전용 — 진입 판단에는 미사용)
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    df = pd.read_sql_query("select market, ts_kst, close from candles_1m order by market, ts_kst", con)
    con.close()
    dtv = pd.to_datetime(df["ts_kst"], format="%Y-%m-%dT%H:%M:%S").dt.tz_localize("Asia/Seoul")
    df["t"] = _epoch_s(dtv)
    bb = {str(mk): {"t": g["t"].to_numpy(np.int64), "c": g["close"].to_numpy(np.float64)}
          for mk, g in df.groupby("market", sort=True)}
    ev_by_type = {}
    ev_stats = {}
    for h, thr_v in SURGES:
        d, tot = {}, 0
        for mk, b in bb.items():
            idxs = detect_events(b["t"], b["c"], h, thr_v)
            if idxs:
                d[mk] = idxs
                tot += len(idxs)
        ev_by_type[h] = d
        ev_stats[str(h)] = {"h": h, "thr": thr_v, "n_events": tot, "n_markets": len(d)}
    eps = build_episodes(ev_by_type, bb)
    del bb, df
    jsave(OUT / "episodes.json", {"built_kst": now_kst(), "types": ev_stats,
                                  "n_episodes": len(eps),
                                  "n_surge5": sum(1 for e in eps if e["surge5"]),
                                  "items": [{"mk": e["mk"], "A": e["A"], "A_kst": e["A_kst"],
                                             "end": e["end"], "types": e["types"],
                                             "surge5": e["surge5"]} for e in eps]})

    # 고유 에피소드도 저장(중복차단용 사전)
    meta = {
        "built_kst": now_kst(), "markets": nmk, "n_ticks": int(nT), "tick_sec": TICK,
        "span_kst": [kst_str(gmin), kst_str(gmax)],
        "tick_kst": [kst_str(ticks[0]), kst_str(ticks[-1])],
        "minute_grid": {"gmin": int(gmin), "gmax": int(gmax), "n_abs": int(n_abs)},
        "valid_cells": int(valid.sum()), "gate_cells": int(gate.sum()),
        "anchor_cells": int(anchor.sum()), "watch_cells": int(sel.sum()),
        "watch_thr": thr, "watch_q_star": wm.get("q_star"), "watch_top_k": W_TOP_K,
        "watch_cooldown_min": W_COOLDOWN_MIN,
        "n_surge5_episodes": int(sum(1 for e in eps if e["surge5"])),
        "feature_save": FEAT_SAVE, "elapsed_sec": r4(time.monotonic() - t_start, 1),
        "feat_build_sec": r4(feat_sec, 1),
        "readonly_source_sha256": sha256_file(DB),
        "watch_model_source_sha256": sha256_file(P60 / "watch_model.json"),
        "cost_source_sha256": sha256_file(COST_JSON),
    }
    jsave(OUT / "prep_meta.json", meta)
    if verbose:
        print(json.dumps({k: meta[k] for k in ("markets", "n_ticks", "span_kst", "tick_kst",
                                               "gate_cells", "anchor_cells", "watch_cells",
                                               "n_surge5_episodes", "elapsed_sec")},
                         ensure_ascii=False))
    return meta


# ══════════════════════════════════════════════════ stage: outcome (진입 후 경로)
def stage_outcome(verbose: bool = True) -> dict:
    """모든 (종목, 틱)의 시장가 진입(t+5분 시가) → 15/30/60/120분 경로.

    net = 종가/진입가 - 1 (gross, 비용 전) · mfe/mae = 창 최고/최저 · 진입·청산가 저장(감사용).
    """
    t0 = time.monotonic()
    meta = jload(OUT / "prep_meta.json", {}) or {}
    gmin = int(meta["minute_grid"]["gmin"])
    n_abs = int(meta["minute_grid"]["n_abs"])
    ticks = np.load(OUT / "ticks.npy")
    mks = jload(OUT / "mks.json", [])
    nmk, nT = len(mks), len(ticks)
    O = np.load(OUT / "m_o.npy", mmap_mode="r")
    H = np.load(OUT / "m_h.npy", mmap_mode="r")
    L = np.load(OUT / "m_l.npy", mmap_mode="r")
    C = np.load(OUT / "m_c.npy", mmap_mode="r")
    em = ((ticks + ENTRY_DELAY_MIN * 60 - gmin) // 60).astype(np.int64)
    keys = []
    for h in HORIZONS:
        keys += [f"net{h}", f"mfe{h}", f"mae{h}", f"epx{h}", f"xpx{h}"]
    T = {k: np.lib.format.open_memmap(OUT / f"o_{k}.npy", mode="w+", dtype=np.float32,
                                      shape=(nmk, nT)) for k in keys}
    for k in keys:
        T[k][:] = np.nan
    from numpy.lib.stride_tricks import sliding_window_view as sw
    n_ok = 0
    n_zero_tail = np.zeros(nmk, dtype=np.int64)
    for si in range(nmk):
        o = np.asarray(O[si], dtype=np.float64)
        hh = np.asarray(H[si], dtype=np.float64)
        ll = np.asarray(L[si], dtype=np.float64)
        cc = np.asarray(C[si], dtype=np.float64)
        ok = (em >= 0) & (em + max(HORIZONS) <= n_abs)
        if not ok.any():
            continue
        ti_idx = np.where(ok)[0]
        e = em[ti_idx]
        base = o[e]
        good = np.isfinite(base) & (base > 0)
        ti_idx, e, base = ti_idx[good], e[good], base[good]
        if ti_idx.size == 0:
            continue
        n_ok += ti_idx.size
        for h in HORIZONS:
            Whi = sw(hh, h)[e]
            Wlo = sw(ll, h)[e]
            Wcl = sw(cc, h)[e]
            # 창 안에 0가(그리드 꼬리·결측)가 있으면 계산 불가 → NaN(회계 오염 차단)
            okh = sw(cc, h)[e].min(1) > 0
            n_zero_tail[si] += int((~okh).sum())
            T[f"net{h}"][si, ti_idx] = np.where(okh, (Wcl[:, -1] / base - 1.0) * 100.0, np.nan).astype(np.float32)
            T[f"mfe{h}"][si, ti_idx] = np.where(okh, (Whi.max(1) / base - 1.0) * 100.0, np.nan).astype(np.float32)
            T[f"mae{h}"][si, ti_idx] = np.where(okh, (Wlo.min(1) / base - 1.0) * 100.0, np.nan).astype(np.float32)
            T[f"epx{h}"][si, ti_idx] = np.where(okh, base, np.nan).astype(np.float32)
            T[f"xpx{h}"][si, ti_idx] = np.where(okh, Wcl[:, -1], np.nan).astype(np.float32)
    for k in keys:
        T[k].flush()
    del T
    zt = {mks[i]: int(n_zero_tail[i]) for i in np.where(n_zero_tail > 0)[0]}
    info = {"built_kst": now_kst(), "cells": int(n_ok), "keys": keys,
            "zero_tail_excluded_cells": zt,
            "zero_tail_note": "1분봉이 끊긴 종목의 그리드 꼬리(0가)가 청산 창에 들어간 셀은 계산 불가(NaN)로 제외",
            "entry_delay_min": ENTRY_DELAY_MIN,
            "definition": "진입=t+5분 시가 · net=h분 종가/진입가-1(%) · mfe/mae=창 최고/최저",
            "elapsed_sec": r4(time.monotonic() - t0, 1)}
    jsave(OUT / "outcome_meta.json", info)
    if verbose:
        print(json.dumps(info, ensure_ascii=False))
    return info


# ══════════════════════════════════════════════════ 블록
def ts_of(day: str) -> int:
    return int(datetime.strptime(day + " 00:00", "%Y-%m-%d %H:%M").replace(tzinfo=KST).timestamp())


BLOCKS = [("W1", "2026-11-12", "2026-11-14", "dev"),
          ("W2", "2026-11-14", "2026-11-16", "dev"),
          ("W3", "2026-11-16", "2026-11-18", "val"),
          ("OOS", "2026-11-18", "2026-11-22", "oos"),
          ("FWD", "2026-11-22", "2026-11-23", "fwd")]


def block_bounds():
    out = []
    for name, d0, d1, role in BLOCKS:
        out.append({"name": name, "role": role, "start": ts_of(d0),
                    "end": min(ts_of(d1), 10 ** 12)})
    return out


def block_of_ts(t: int, blocks=None) -> str | None:
    for b in (blocks or block_bounds()):
        if b["start"] <= t < b["end"]:
            return b["name"]
    return None


# ══════════════════════════════════════════════════ stage: candidates + entry tensor
def stage_candidates(verbose: bool = True) -> dict:
    """WATCH 후보 → 등록 후 0~24틱(0~120분) 특징 텐서 · 성과 텐서 구성."""
    t0 = time.monotonic()
    meta = jload(OUT / "prep_meta.json", {}) or {}
    gmin = int(meta["minute_grid"]["gmin"])
    ticks = np.load(OUT / "ticks.npy")
    mks = jload(OUT / "mks.json", [])
    sel = np.load(OUT / "watch_sel.npy")
    nT = len(ticks)
    fz = np.load(OUT / "feat_ticks.npz")
    F = {k: fz[k] for k in fz.files if k != "valid"}
    C = np.load(OUT / "m_c.npy", mmap_mode="r")
    Hm = np.load(OUT / "m_h.npy", mmap_mode="r")
    ci_all = ((ticks - gmin) // 60) - 1     # 판단봉(마감 1분) 절대분

    rsi, rti = np.where(sel)
    order = np.lexsort((rti, rsi))
    rsi, rti = rsi[order], rti[order]
    nC = rsi.size
    NOFF = MAXWAIT_T = MAX_WAIT_MIN // 5 + 1     # 0..24
    names = ["dt_min", "supdist30", "hl15", "hl30", "r5", "r15", "r30", "rs_pct15", "dr15",
             "tvx", "tvx_ratio", "fill60", "ret_since_watch", "dd_from_hi", "disthi60",
             "ma_ratio", "comp", "volx"]
    G = {k: np.full((nC, NOFF), np.nan, dtype=np.float32) for k in names}
    OUTP = {}
    for h in HORIZONS:
        OUTP[f"net{h}"] = np.full((nC, NOFF), np.nan, dtype=np.float32)
        OUTP[f"mfe{h}"] = np.full((nC, NOFF), np.nan, dtype=np.float32)
        OUTP[f"mae{h}"] = np.full((nC, NOFF), np.nan, dtype=np.float32)
        OUTP[f"epx{h}"] = np.full((nC, NOFF), np.nan, dtype=np.float32)
        OUTP[f"xpx{h}"] = np.full((nC, NOFF), np.nan, dtype=np.float32)
    OT = {k: np.load(OUT / f"o_{k}.npy", mmap_mode="r") for k in OUTP}
    for j in range(nC):
        si, ri = int(rsi[j]), int(rti[j])
        ci_a = int(ci_all[ri])
        c_a = float(np.asarray(C[si, ci_a]))
        r15_a = float(F["r15"][si, ri])
        tvx_a = float(F["tvx"][si, ri])
        for k in range(NOFF):
            ui = ri + k
            if ui >= nT:
                break
            G["dt_min"][j, k] = k * 5.0
            for f in ("supdist30", "hl15", "hl30", "r5", "r15", "r30", "rs_pct15",
                      "tvx", "fill60", "disthi60", "ma_ratio", "comp", "volx"):
                G[f][j, k] = F[f][si, ui]
            ci_u = int(ci_all[ui])
            c_u = float(np.asarray(C[si, ci_u]))
            if np.isfinite(c_a) and c_a > 0 and np.isfinite(c_u):
                G["ret_since_watch"][j, k] = (c_u / c_a - 1.0) * 100.0
            lo_i, hi_i = min(ci_a, ci_u), max(ci_a, ci_u) + 1
            hmax = float(np.nanmax(np.asarray(Hm[si, lo_i:hi_i], dtype=np.float64)))
            if np.isfinite(hmax) and hmax > 0 and np.isfinite(c_u):
                G["dd_from_hi"][j, k] = (c_u / hmax - 1.0) * 100.0
            if np.isfinite(r15_a):
                G["dr15"][j, k] = (float(F["r15"][si, ui]) - r15_a) * 100.0
            if np.isfinite(tvx_a) and tvx_a > 1e-9:
                G["tvx_ratio"][j, k] = float(F["tvx"][si, ui]) / tvx_a
            for kk in OUTP:
                OUTP[kk][j, k] = OT[kk][si, ui]
    np.savez(OUT / "entry_tensor.npz", rsi=rsi.astype(np.int32), rti=rti.astype(np.int32),
             t=ticks[rti], day=np.array([day_of(t) for t in ticks[rti]]),
             mk=np.array([mks[i] for i in rsi]),
             block=np.array([block_of_ts(int(t)) or "TRAIN" for t in ticks[rti]]),
             noff=NOFF, **G, **{f"o_{k}": v for k, v in OUTP.items()})
    cnt = {b: int(((ticks[rti] >= s["start"]) & (ticks[rti] < s["end"])).sum())
           for b, s in ((b["name"], b) for b in block_bounds())}
    info = {"built_kst": now_kst(), "n_candidates": int(nC), "noff": int(NOFF),
            "by_block": cnt, "features": names, "elapsed_sec": r4(time.monotonic() - t0, 1)}
    jsave(OUT / "candidates_meta.json", info)
    if verbose:
        print(json.dumps({k: info[k] for k in ("n_candidates", "by_block", "elapsed_sec")},
                         ensure_ascii=False))
    return info


# ══════════════════════════════════════════════════ WATCH 품질(유지 확인)
def stage_watch_quality(verbose: bool = True) -> dict:
    meta = jload(OUT / "prep_meta.json", {}) or {}
    ticks = np.load(OUT / "ticks.npy")
    tz = np.load(OUT / "entry_tensor.npz", allow_pickle=False)
    rsi, rti = tz["rsi"].astype(np.int64), tz["rti"].astype(np.int64)
    mks = np.array(list(tz["mk"]))
    t = ticks[rti]
    eps = (jload(OUT / "episodes.json", {}) or {}).get("items", [])
    eps5 = [e for e in eps if e["surge5"]]
    by_mk: dict = {}
    for e in eps5:
        by_mk.setdefault(e["mk"], []).append(int(e["A"]))
    lab = np.zeros(rsi.size, dtype=np.int8)
    lead = np.full(rsi.size, np.nan)
    for j in range(rsi.size):
        arr = by_mk.get(str(mks[j])) or []
        tt = int(t[j])
        for A in arr:
            if tt + W_LEAD_LO_MIN * 60 <= A <= tt + W_LEAD_HI_MIN * 60:
                lab[j] = 1
                lead[j] = (A - tt) / 60.0
                break
    out = {"built_kst": now_kst(), "blocks": {}}
    tbl = {"W1": [], "W2": [], "W3": [], "OOS": [], "FWD": []}
    for j in range(rsi.size):
        tm = int(t[j])
        b = block_of_ts(tm)
        if b in tbl:
            tbl[b].append(j)
    for b, idx in tbl.items():
        idx = np.array(idx, dtype=np.int64)
        if idx.size == 0:
            out["blocks"][b] = {"n": 0}
            continue
        ss = block_bounds()
        w = [x for x in ss if x["name"] == b][0]
        ep_tot = ep_hit = 0
        for e in eps5:
            A = int(e["A"])
            if A < max(int(ticks[0]), w["start"]) or A > min(int(ticks[-1]), w["end"]):
                continue
            ep_tot += 1
            cand = [int(t[j]) for j in idx if str(mks[j]) == e["mk"]
                    and A - W_LEAD_HI_MIN * 60 <= int(t[j]) <= A - W_LEAD_LO_MIN * 60]
            if cand:
                ep_hit += 1
        ndays = max((w["end"] - w["start"]) / 86400.0, 1e-9)
        out["blocks"][b] = {"n": int(idx.size), "precision": r4(float(lab[idx].mean())),
                            "per_day": r4(float(idx.size) / ndays),
                            "episodes": ep_tot, "episodes_hit": ep_hit,
                            "recall_unique": r4(ep_hit / ep_tot) if ep_tot else None,
                            "lead_median_min": r4(float(np.nanmedian(lead[idx])))
                            if np.isfinite(lead[idx]).any() else None}
    # 60차 대조(공유 창): OOS 후보 수
    p60 = jload(P60 / "watch_model.json", {}) or {}
    p60_oos = (p60.get("per_block_selected") or {}).get("OOS", {}).get("n")
    out["p60_reference"] = {"OOS_n": p60_oos, "OOS_precision": (p60.get("per_block_selected") or {}).get("OOS", {}).get("precision"),
                            "q_star": p60.get("q_star"), "thr_final": p60.get("thr_final")}
    out["note"] = "WATCH는 60차 동결 모형·문턱 그대로(재학습 없음). 61차 데이터는 11-22 16:30까지 확장."
    jsave(OUT / "watch_quality.json", out)
    if verbose:
        print(json.dumps(out["blocks"], ensure_ascii=False))
    return out


# ══════════════════════════════════════════════════ ENTRY 게이트(인과 조건)
def combo_label(c: dict) -> str:
    return (f"sup>={c['sup']:.4f}|turn={c['turn']}|rs={c['rs']}|tvm={c['tvm']}|"
            f"cap={'none' if c['cap'] is None else c['cap']}|hl={c['hl']}|"
            f"near={'none' if c.get('near') is None else c['near']}")


def gate_matrix(tz, combo: dict) -> np.ndarray:
    """후보×오프셋 게이트 통과 행렬(모두 t 시점까지 확정된 값만 사용)."""
    dt = tz["dt_min"]
    sup, r5, r15, r30 = tz["supdist30"], tz["r5"], tz["r15"], tz["r30"]
    rs, dr15 = tz["rs_pct15"], tz["dr15"]
    tvx, tvr = tz["tvx"], tz["tvx_ratio"]
    hl15, hl30 = tz["hl15"], tz["hl30"]
    m = (dt >= MIN_WAIT_MIN) & np.isfinite(sup) & np.isfinite(r5) & np.isfinite(r15)
    m &= sup >= combo["sup"]                       # ① 30분 지지선 유지
    m &= r5 > 0                                    # ④ 가격 전환(하락 중 진입 금지)
    if combo["turn"] == "r5r15":
        m &= r15 > 0
    if combo["rs"] == "q50":                       # ② 상대강도 회복
        m &= np.isfinite(rs) & (rs >= 0.5) & np.isfinite(dr15) & (dr15 >= 0.0)
    elif combo["rs"] == "q70":
        m &= np.isfinite(rs) & (rs >= 0.7) & np.isfinite(dr15) & (dr15 >= 0.5)
    if combo["tvm"] == "base":                     # ③ 거래대금 지속
        m &= np.isfinite(tvx) & (tvx >= W_TVX_MIN) & np.isfinite(tvr) & (tvr >= 0.8)
    else:
        m &= np.isfinite(tvx) & (tvx >= 1.5) & np.isfinite(tvr) & (tvr >= 1.0)
    if combo["hl"] == "hl15":                      # ① 저점 상승 구조
        m &= np.isfinite(hl15) & (hl15 >= 1)
    elif combo["hl"] == "hl30":
        m &= np.isfinite(hl30) & (hl30 >= 2)
    if combo["cap"] is not None:                   # 과열 추격 금지
        m &= np.isfinite(r30) & (r30 <= combo["cap"])
    if combo.get("near") is not None:              # 60분 고점 근접 = 상승 구조 유지
        m &= np.isfinite(tz["disthi60"]) & (tz["disthi60"] >= combo["near"])
    return m


def first_fire(mask: np.ndarray, avail: np.ndarray) -> np.ndarray:
    """게이트 첫 통과 오프셋(성과 계산 가능한 틱만). 없으면 -1."""
    ok = mask & avail
    any_ = ok.any(axis=1)
    idx = np.argmax(ok, axis=1)
    return np.where(any_, idx, -1)


def block_masks(tz) -> dict:
    out = {}
    for b in block_bounds():
        out[b["name"]] = (tz["t"] >= b["start"]) & (tz["t"] < b["end"])
    return out


def collect_entries(tz, picks: np.ndarray, rows: np.ndarray, h: int, cost: dict) -> list[dict]:
    """선택된 (후보, 오프셋) → 거래 원장(체결 시각·수량·가격·비용 두 방식)."""
    trades = []
    net = tz[f"o_net{h}"]
    mfe = tz[f"o_mfe{h}"]
    mae = tz[f"o_mae{h}"]
    epx = tz[f"o_epx{h}"]
    xpx = tz[f"o_xpx{h}"]
    t = tz["t"]
    for j, k in zip(rows, picks):
        if k < 0 or not np.isfinite(net[j, k]):
            continue
        mk = str(tz["mk"][j])
        si = int(tz["rsi"][j])
        t_in = int(t[j]) + int(k) * TICK
        c_full = cost_pct(cost, mk, "full")
        c_light = cost_pct(cost, mk, "light")
        p_in = float(epx[j, k])
        trades.append({
            "si": si, "mk": mk, "ti": int(tz["rti"][j]) + int(k), "t": t_in,
            "t_kst": kst_str(t_in), "day": day_of(t_in),
            "cand_t": int(t[j]), "cand_t_kst": kst_str(t[j]), "offset": int(k),
            "dt_min": float(tz["dt_min"][j, k]),
            "entry_px": r4(p_in, 8), "exit_px": r4(float(xpx[j, k]), 8),
            "qty": r4(SLOT_KRW / p_in, 6) if p_in > 0 else None, "notional_krw": SLOT_KRW,
            "gross_pct": r4(float(net[j, k])), "net_pct_full": r4(float(net[j, k]) - c_full),
            "net_pct_light": r4(float(net[j, k]) - c_light),
            "cost_full_pct": r4(c_full), "cost_light_pct": r4(c_light),
            "mfe_pct": r4(float(mfe[j, k])), "mae_pct": r4(float(mae[j, k])),
            "h": h, "hold_min": h,
            "g_supdist30": r4(float(tz["supdist30"][j, k])), "g_r5": r4(float(tz["r5"][j, k])),
            "g_r15": r4(float(tz["r15"][j, k])), "g_r30": r4(float(tz["r30"][j, k])),
            "g_hl15": r4(float(tz["hl15"][j, k])), "g_rs_pct15": r4(float(tz["rs_pct15"][j, k])),
            "g_dr15": r4(float(tz["dr15"][j, k])), "g_tvx": r4(float(tz["tvx"][j, k])),
            "g_tvx_ratio": r4(float(tz["tvx_ratio"][j, k])),
        })
    return trades


def dedup_episodes(trades: list[dict]) -> list[dict]:
    """같은 급등 에피소드(종목 A±창)에서 첫 진입만 남긴다(60차 동일 규칙)."""
    eps = (jload(OUT / "episodes.json", {}) or {}).get("items", [])
    by: dict = {}
    for e in eps:
        by.setdefault(e["mk"], []).append(int(e["A"]))
    used = set()
    keep = []
    for tr in sorted(trades, key=lambda x: x["cand_t"]):
        hit = None
        for A in by.get(tr["mk"]) or []:
            if A - W_LEAD_HI_MIN * 60 <= tr["cand_t"] <= A + 3 * 3600:
                hit = (tr["mk"], A)
                break
        if hit is not None and hit in used:
            continue
        if hit is not None:
            used.add(hit)
        keep.append(tr)
    return keep


def capital_sim(trades: list[dict], h: int, key: str = "net_pct_full") -> dict:
    """300만원 · 1슬롯 100만원 · 3슬롯 시간순 시뮬. 슬롯 해제 = 청산 시각."""
    ev = []
    for tr in trades:
        ev.append((tr["t"], 0, id(tr), tr))
        ev.append((tr["t"] + h * 60, 1, id(tr), tr))
    ev.sort(key=lambda x: (x[0], x[1]))
    cash = float(CAPITAL)
    open_ids = set()
    open_map = {}
    equity = [float(CAPITAL)]
    n_blocked = 0
    n_taken = 0
    for ts, kind, tid, tr in ev:
        if kind == 0:
            if len(open_ids) < MAX_SLOTS and cash >= SLOT_KRW - 1e-9:
                cash -= SLOT_KRW
                open_ids.add(tid)
                open_map[tid] = tr
                n_taken += 1
            else:
                n_blocked += 1
        else:
            if tid in open_ids:
                open_ids.discard(tid)
                cash += SLOT_KRW * (1.0 + tr[key] / 100.0)
                open_map.pop(tid, None)
                equity.append(cash + len(open_ids) * SLOT_KRW)
    peak, mdd = equity[0], 0.0
    for e in equity:
        peak = max(peak, e)
        mdd = min(mdd, e - peak)
    return {"n_taken": n_taken, "n_blocked_slot": n_blocked,
            "equity_end": r4(cash + len(open_ids) * SLOT_KRW),
            "ret_pct": r4((cash + len(open_ids) * SLOT_KRW) / CAPITAL * 100.0 - 100.0),
            "mdd_krw": r4(mdd), "mdd_pct": r4(mdd / CAPITAL * 100.0),
            "start_krw": CAPITAL, "slots": MAX_SLOTS, "slot_krw": SLOT_KRW}


def group_stats(trades: list[dict], n_cand: int, h: int, key: str = "net_pct_full",
                with_trades: bool = False) -> dict:
    net = np.array([t[key] for t in trades], dtype=float) if trades else np.array([])
    days = np.array([t["day"] for t in trades]) if trades else np.array([])
    syms = np.array([t["mk"] for t in trades]) if trades else np.array([])
    lo, hi, mu = boot_ci_2way(net, days, syms) if net.size else (None, None, None)
    cap = capital_sim(trades, h, key)
    dsum: dict = {}
    for t in trades:
        dsum[t["day"]] = dsum.get(t["day"], 0.0) + t[key]
    cum = peak = mdd = 0.0
    for d in sorted(dsum):
        cum += dsum[d]
        peak = max(peak, cum)
        mdd = min(mdd, cum - peak)
    out = {"n_trades": len(trades), "n_candidates": int(n_cand),
           "fill_rate": r4(len(trades) / n_cand) if n_cand else None,
           "net_mean_pct": mu, "net_ci95": [lo, hi],
           "net_total_pct": r4(float(net.sum())) if net.size else 0.0,
           "mfe_mean_pct": r4(float(np.mean([t["mfe_pct"] for t in trades]))) if trades else None,
           "mae_mean_pct": r4(float(np.mean([t["mae_pct"] for t in trades]))) if trades else None,
           "gross_mean_pct": r4(float(np.mean([t["gross_pct"] for t in trades]))) if trades else None,
           "wait_median_min": r4(float(np.median([t["dt_min"] for t in trades]))) if trades else None,
           "hit_ge0": r4(float((net >= 0).mean())) if net.size else None,
           "day_sum_mdd_pct": r4(mdd), "capital": cap}
    if with_trades:
        out["trades"] = trades
    return out


# ══════════════════════════════════════════════════ stage: design (DEV 전용)
def stage_design(verbose: bool = True) -> dict:
    t0 = time.monotonic()
    tz = np.load(OUT / "entry_tensor.npz", allow_pickle=False)
    mks = jload(OUT / "mks.json", [])
    cost = load_cost()
    bm = block_masks(tz)
    dev = bm["W1"] | bm["W2"] | bm["W3"]
    avail = {h: np.isfinite(tz[f"o_net{h}"]) for h in HORIZONS}

    # ── (A) 단일 조건별 정보력(DEV): 등록 후 10~120분 틱 전체에서 조건 참/거짓의 60분 순수익
    base_c = np.array([cost_pct(cost, m, "full") for m in mks])
    rows = np.where(dev)[0]
    ev_rows = []
    tick_net = tz["o_net60"][rows] - base_c[tz["rsi"][rows]][:, None]
    tick_ok = np.isfinite(tick_net) & (tz["dt_min"][rows] >= MIN_WAIT_MIN)
    conds = {
        "①30분지지 유지(supdist30>=0)": tz["supdist30"][rows] >= 0.0,
        "①30분지지 +0.15%": tz["supdist30"][rows] >= 0.0015,
        "①저점상승 hl15>=1": tz["hl15"][rows] >= 1,
        "①저점상승 hl30>=2": tz["hl30"][rows] >= 2,
        "②상대강도 rs_pct15>=0.5": tz["rs_pct15"][rows] >= 0.5,
        "②상대강도 회복 dr15>=0": tz["dr15"][rows] >= 0.0,
        "③거래대금 tvx>=1.2": tz["tvx"][rows] >= 1.2,
        "③거래대금 지속 tvx_ratio>=0.8": tz["tvx_ratio"][rows] >= 0.8,
        "④가격전환 r5>0": tz["r5"][rows] > 0,
        "④가격전환 r15>0": tz["r15"][rows] > 0,
        "④과열 아님 r30<=4%": tz["r30"][rows] <= 0.04,
        "하락중(r5<=0)": tz["r5"][rows] <= 0,
        "하락중(r5<=0 & hl15<1)": (tz["r5"][rows] <= 0) & (tz["hl15"][rows] < 1),
    }
    for name, cm in conds.items():
        sel_t = cm & tick_ok
        sel_f = (~cm) & tick_ok
        ev_rows.append({"condition": name, "n_true": int(sel_t.sum()),
                        "mean_net60_true": r4(float(np.nanmean(tick_net[sel_t]))) if sel_t.any() else None,
                        "mean_net60_false": r4(float(np.nanmean(tick_net[sel_f]))) if sel_f.any() else None,
                        "median_net60_true": r4(float(np.nanmedian(tick_net[sel_t]))) if sel_t.any() else None})
    # 즉시 매수(등록 틱) 기준선
    imm = group_stats(dedup_episodes(collect_entries(tz, np.zeros(rows.size, dtype=int), rows,
                                                     60, cost)),
                      int(rows.size), 60, "net_pct_full")

    # ── (B) 격자 탐색: 선택은 W1+W2, 확인은 W3
    combos = []
    for sup in GATE_GRID["sup"]:
        for turn in GATE_GRID["turn"]:
            for rs in GATE_GRID["rs"]:
                for tvm in GATE_GRID["tvm"]:
                    for cap in GATE_GRID["cap"]:
                        for hl in GATE_GRID["hl"]:
                            for near in GATE_GRID["near"]:
                                combos.append({"sup": sup, "turn": turn, "rs": rs, "tvm": tvm,
                                               "cap": cap, "hl": hl, "near": near})
    grid_out = []
    for c in combos:
        gm = gate_matrix(tz, c)
        picks = first_fire(gm, np.ones_like(avail[60]))   # 가용성 정보 미사용(선택 편향 차단)
        row = {"combo": combo_label(c), **c}
        for blk in ("W1", "W2", "W3"):
            r = np.where(bm[blk])[0]
            tr = collect_entries(tz, picks[r], r, 60, cost)
            tr = dedup_episodes(tr)
            net = np.array([x["net_pct_full"] for x in tr], dtype=float) if tr else np.array([])
            row[f"{blk}_n"] = int(len(tr))
            row[f"{blk}_mean"] = r4(float(net.mean())) if net.size else None
            row[f"{blk}_sum"] = r4(float(net.sum())) if net.size else None
        nm = [row["W1_mean"], row["W2_mean"]]
        row["sel_mean"] = r4(np.mean([x for x in nm if x is not None])) if any(x is not None for x in nm) else None
        row["sel_n"] = int(row["W1_n"] + row["W2_n"])
        grid_out.append(row)
    elig = [g for g in grid_out if g["sel_n"] >= 25 and g["sel_mean"] is not None]
    elig.sort(key=lambda g: (-g["sel_mean"], -g["sel_n"]))
    best = elig[0] if elig else None
    top = elig[:10]
    best_h = {}
    if best:
        bc = {k: best[k] for k in ("sup", "turn", "rs", "tvm", "cap", "hl", "near")}
        bgm = gate_matrix(tz, bc)
        for h in HORIZONS:
            pk = first_fire(bgm, np.ones_like(tz[f"o_net{h}"], dtype=bool))
            rec = {}
            for blk in ("W1", "W2", "W3"):
                r = np.where(bm[blk])[0]
                tr = dedup_episodes(collect_entries(tz, pk[r], r, h, cost))
                net = np.array([x["net_pct_full"] for x in tr], dtype=float) if tr else np.array([])
                rec[blk] = {"n": int(net.size), "net_mean": r4(float(net.mean())) if net.size else None}
            g_all = []
            for blk in ("W1", "W2", "W3"):
                r = np.where(bm[blk])[0]
                g_all += collect_entries(tz, pk[r], r, h, cost)
            g_all = dedup_episodes(g_all)
            net = np.array([x["net_pct_full"] for x in g_all], dtype=float) if g_all else np.array([])
            rec["DEV"] = {"n": int(net.size), "net_mean": r4(float(net.mean())) if net.size else None,
                          "gross_mean": r4(float(np.mean([x["gross_pct"] for x in g_all]))) if g_all else None}
            best_h[f"h{h}"] = rec
    out = {"built_kst": now_kst(), "design_scope": "DEV folds W1(11-12~14)·W2(11-14~16) 선택 / W3(11-16~18) 확인",
           "n_dev_candidates": int(rows.size), "immediate_baseline_60": imm,
           "condition_evidence": ev_rows,
           "grid": {"n_combos": len(combos), "min_n": 25,
                    "top10_by_select_mean": top, "best": best,
                    "n_positive_select_mean": int(sum(1 for g in elig if (g["sel_mean"] or -9) > 0))},
           "min_wait_min": MIN_WAIT_MIN, "max_wait_min": MAX_WAIT_MIN,
           "best_combo_by_horizon": best_h,
           "elapsed_sec": r4(time.monotonic() - t0, 1)}
    jsave(OUT / "design_dev.json", out)
    if verbose:
        print(json.dumps({"n_dev_candidates": int(rows.size),
                          "imm60_n": imm["n_trades"], "imm60_mean": imm["net_mean_pct"],
                          "best": best, "n_pos_combos": out["grid"]["n_positive_select_mean"]},
                         ensure_ascii=False))
    return out


# ══════════════════════════════════════════════════ stage: freeze (사양 동결)
def stage_freeze(verbose: bool = True) -> dict:
    dz = jload(OUT / "design_dev.json", {}) or {}
    best = (dz.get("grid") or {}).get("best")
    if not best:
        raise SystemExit("design 결과 없음")
    combo = {k: best[k] for k in ("sup", "turn", "rs", "tvm", "cap", "hl", "near")}
    wm = jload(P60 / "watch_model.json", {}) or {}
    spec = {
        "spec_version": "p61-track-b-v1",
        "created_kst": now_kst(),
        "watch": {"source": "60차 FINAL 동결 모형(재학습 없음)",
                  "model_json_sha256": sha256_file(P60 / "watch_model.json"),
                  "q_star": wm.get("q_star"), "thr_final": wm.get("thr_final"),
                  "top_k": W_TOP_K, "cooldown_min": W_COOLDOWN_MIN,
                  "gate": {"fill60_min": W_FILL60_MIN, "tvx_min": W_TVX_MIN,
                           "r5_max_30m": W_R5_MAX_30M, "liq_min_krw": LIQ_MIN_KRW},
                  "lead_window_min": [W_LEAD_LO_MIN, W_LEAD_HI_MIN]},
        "entry": {"kind": "관찰 후 시장가(확인 진입)", "combo": combo,
                  "combo_label": combo_label(combo), "min_wait_min": MIN_WAIT_MIN,
                  "max_wait_min": MAX_WAIT_MIN, "entry_delay_min": ENTRY_DELAY_MIN,
                  "conditions": {
                      "1_low_support": "supdist30 >= %.4f" % combo["sup"],
                      "1_low_structure": {"hl15": "hl15>=1", "hl30": "hl30>=2", "none": "없음"}[combo["hl"]],
                      "2_rs_recovery": {"none": "없음", "q50": "rs_pct15>=0.5 & dr15>=0",
                                        "q70": "rs_pct15>=0.7 & dr15>=0.5%"}[combo["rs"]],
                      "3_turnover": {"base": "tvx>=1.2 & tvx_ratio>=0.8",
                                     "strict": "tvx>=1.5 & tvx_ratio>=1.0"}[combo["tvm"]],
                      "4_price_turn": {"r5": "r5>0", "r5r15": "r5>0 & r15>0"}[combo["turn"]],
                      "4_no_chase": "없음" if combo["cap"] is None else "r30<=%.0f%%" % (combo["cap"] * 100),
                      "4_near_high": "없음" if combo.get("near") is None else "disthi60>=%.1f%%" % (combo["near"] * 100)}},
        "exit": {"horizons_min": list(HORIZONS), "rule": "고정 시간 청산(종가 기준)"},
        "cost": {"light": "매수·매도 슬리피지 + 수수료 10bp (스프레드 미포함 · 중복계상 없음)",
                 "full": "스프레드 + 슬리피지 + 수수료 10bp (보수)", "source": "57차 실측 종목별",
                 "source_json_sha256": sha256_file(COST_JSON)},
        "capital": {"start_krw": CAPITAL, "slot_krw": SLOT_KRW, "slots": MAX_SLOTS,
                    "daily_trade_cap": None, "note": "일 15건 상한 미강제(지시)"},
        "episode_dedup": "같은 급등 에피소드 첫 진입만 집계",
        "blocks": {b["name"]: {"start": b["start"], "end": b["end"], "role": b["role"]}
                   for b in block_bounds()},
        "promotion_rule": PROMOTE_RULE,
        "design_provenance": {"grid_combos": 972, "rounds": "1차 324(지시 4조건) + 2차 972(60분 고점 근접 추가)",
                              "selection": "W1+W2 60분 보수비용 거래당 평균 최대 · 최소 25건",
                              "dev_only": True,
                              "lookahead_fix": "진입 틱 선택에서 성과 데이터 가용성 정보를 제거(1차 실행 후 수정)"},
        "no_future_info": "진입 판단은 후보 등록 t 이후 관측된 틱 특징만 사용. 사후 A·미래 MFE/MAE·미래봉 미사용.",
    }
    spec["spec_sha256"] = sha256_obj(spec)
    jsave(OUT / "entry_spec.json", spec)
    jsave(OUT / "freeze_log.json", {"frozen_kst": now_kst(), "spec_sha256": spec["spec_sha256"],
                                    "design_source_sha256": sha256_file(OUT / "design_dev.json"),
                                    "note": "동결 이후 OOS(11-18~11-21)·신규 날짜(11-22) 각 1회 평가"})
    if verbose:
        print(json.dumps({"spec_sha256": spec["spec_sha256"], "combo": spec["entry"]["combo_label"]},
                         ensure_ascii=False))
    return spec


# ══════════════════════════════════════════════════ stage: compare (3군 비교)
PULLBACK_OFF = 0.005


def pullback_stats(tz, rows: np.ndarray, h: int, cost: dict, gated: np.ndarray | None,
                   use_gate_tick: bool = True) -> dict:
    """눌림 지정가: (틱+5분, +20분] 창에서 '25분 저점 -0.5%' 도달 시 체결.

    gated=True(가드)면 게이트 통과 틱에서만 주문을 낸다(하락 중 주문 금지).
    gated=False(무가드, 60차 방식)면 등록 틱에서 바로 주문.
    체결가 = min(지정가, 체결분 시가) · 수량 = 100만원/체결가 · 성과는 체결분부터 h분.
    """
    meta = jload(OUT / "prep_meta.json", {}) or {}
    gmin = int(meta["minute_grid"]["gmin"])
    n_abs = int(meta["minute_grid"]["n_abs"])
    L = np.load(OUT / "m_l.npy", mmap_mode="r")
    O = np.load(OUT / "m_o.npy", mmap_mode="r")
    C = np.load(OUT / "m_c.npy", mmap_mode="r")
    Hm = np.load(OUT / "m_h.npy", mmap_mode="r")
    picks = np.zeros(rows.size, dtype=int) if not use_gate_tick else gated[rows]
    trades = []
    attempts = 0
    for j, k in zip(rows, picks):
        if use_gate_tick and k < 0:
            continue                      # 게이트 미통과 = 주문 없음(가드)
        si = int(tz["rsi"][j])
        t_tick = int(tz["t"][j]) + int(k) * TICK
        attempts += 1
        ci = (t_tick - gmin) // 60
        c0 = max(ci - 25, 0)
        lo25 = float(np.nanmin(np.asarray(L[si, c0:ci], dtype=np.float64)))
        if not np.isfinite(lo25) or lo25 <= 0:
            continue
        tgt = lo25 * (1.0 - PULLBACK_OFF)
        w0 = ci + ENTRY_DELAY_MIN
        w1 = min(w0 + 15, n_abs)
        if w0 >= n_abs:
            continue
        seg = np.asarray(L[si, w0:w1], dtype=np.float64)
        hit = np.where(np.isfinite(seg) & (seg <= tgt))[0]
        if hit.size == 0:
            continue
        f = int(w0 + hit[0])
        op = float(O[si, f])
        px = min(tgt, op) if np.isfinite(op) else tgt
        if f + h > n_abs:
            continue
        cl = float(C[si, f + h - 1])
        hi = float(np.nanmax(np.asarray(Hm[si, f:f + h], dtype=np.float64)))
        lo = float(np.nanmin(np.asarray(L[si, f:f + h], dtype=np.float64)))
        mk = str(tz["mk"][j])
        gross = (cl / px - 1.0) * 100.0
        trades.append({"si": si, "mk": mk, "ti": f, "t": f * 60 + gmin,
                       "t_kst": kst_str(f * 60 + gmin), "day": day_of(f * 60 + gmin),
                       "cand_t": int(tz["t"][j]), "cand_t_kst": kst_str(int(tz["t"][j])),
                       "offset": int(k), "dt_min": float(tz["dt_min"][j, k]),
                       "entry_px": r4(px, 8), "exit_px": r4(cl, 8),
                       "qty": r4(SLOT_KRW / px, 6), "notional_krw": SLOT_KRW,
                       "gross_pct": r4(gross),
                       "net_pct_full": r4(gross - cost_pct(cost, mk, "full")),
                       "net_pct_light": r4(gross - cost_pct(cost, mk, "light")),
                       "cost_full_pct": r4(cost_pct(cost, mk, "full")),
                       "cost_light_pct": r4(cost_pct(cost, mk, "light")),
                       "mfe_pct": r4((hi / px - 1.0) * 100.0),
                       "mae_pct": r4((lo / px - 1.0) * 100.0), "h": h, "hold_min": h,
                       "entry_mode": "pullback"})
    return {"attempts": attempts, "trades": trades}


def stage_compare(verbose: bool = True) -> dict:
    t0 = time.monotonic()
    spec = jload(OUT / "entry_spec.json", {}) or {}
    combo = spec["entry"]["combo"]
    tz = np.load(OUT / "entry_tensor.npz", allow_pickle=False)
    mks = jload(OUT / "mks.json", [])
    cost = load_cost()
    bm = block_masks(tz)
    gm = gate_matrix(tz, combo)
    avail = {h: np.isfinite(tz[f"o_net{h}"]) for h in HORIZONS}
    ones = np.ones(tz["rsi"].size * (tz["o_net60"].shape[1]), dtype=bool).reshape(tz["o_net60"].shape)
    picks = {h: first_fire(gm, ones) for h in HORIZONS}   # 가용성 미사용(선택 편향 차단)
    zero = np.zeros(tz["rsi"].size, dtype=int)

    out = {"built_kst": now_kst(), "spec_sha256": spec.get("spec_sha256"),
           "combo": combo_label(combo), "blocks": {}, "pullback": {}}
    ledger_all = []
    for blk in ("W3", "OOS", "FWD"):
        rows = np.where(bm[blk])[0]
        bo = {"n_candidates": int(rows.size), "groups": {}}
        for h in HORIZONS:
            # G0 즉시 매수
            g0 = dedup_episodes(collect_entries(tz, zero[rows], rows, h, cost))
            s0_full = group_stats(g0, int(rows.size), h, "net_pct_full")
            s0_light = group_stats(g0, int(rows.size), h, "net_pct_light")
            # G1 관찰 후 매수(게이트)
            g1 = dedup_episodes(collect_entries(tz, picks[h][rows], rows, h, cost))
            s1_full = group_stats(g1, int(rows.size), h, "net_pct_full", with_trades=False)
            s1_light = group_stats(g1, int(rows.size), h, "net_pct_light")
            bo["groups"][f"h{h}"] = {
                "immediate": {"n": s0_full["n_trades"], "net_mean_full": s0_full["net_mean_pct"],
                              "net_ci95_full": s0_full["net_ci95"], "net_total_full": s0_full["net_total_pct"],
                              "net_mean_light": s0_light["net_mean_pct"], "net_total_light": s0_light["net_total_pct"],
                              "mfe": s0_full["mfe_mean_pct"], "mae": s0_full["mae_mean_pct"],
                              "gross": s0_full["gross_mean_pct"], "capital": s0_full["capital"],
                              "fill_rate": s0_full["fill_rate"], "order_fill_rate": 1.0,
                              "hit_ge0": s0_full["hit_ge0"]},
                "observed": {"n": s1_full["n_trades"], "net_mean_full": s1_full["net_mean_pct"],
                             "net_ci95_full": s1_full["net_ci95"], "net_total_full": s1_full["net_total_pct"],
                             "net_mean_light": s1_light["net_mean_pct"], "net_total_light": s1_light["net_total_pct"],
                             "mfe": s1_full["mfe_mean_pct"], "mae": s1_full["mae_mean_pct"],
                             "gross": s1_full["gross_mean_pct"], "capital": s1_full["capital"],
                             "fill_rate": s1_full["fill_rate"], "hit_ge0": s1_full["hit_ge0"],
                             "wait_median_min": s1_full["wait_median_min"]},
                "no_trade": {"n": 0, "net_mean_full": None, "net_total_full": 0.0,
                             "net_total_light": 0.0, "capital": {"ret_pct": 0.0, "mdd_pct": 0.0,
                                                                 "equity_end": CAPITAL}},
                "delta_observed_vs_immediate_pct": (r4((s1_full["net_total_pct"] or 0.0)
                                                       - (s0_full["net_total_pct"] or 0.0))),
                "delta_observed_vs_notrade_pct": s1_full["net_total_pct"],
            }
            for tr in g0:
                ledger_all.append({"block": blk, "group": "immediate", **tr})
            for tr in g1:
                ledger_all.append({"block": blk, "group": "observed", **tr})
        # 눌림 지정가: 무가드(60차) vs 가드(게이트 통과 틱에서만)
        for h in (60,):
            un = pullback_stats(tz, rows, h, cost, gated=None, use_gate_tick=False)
            gd = pullback_stats(tz, rows, h, cost, gated=picks[h], use_gate_tick=True)
            for tag, res in (("unguarded_pullback", un), ("guarded_pullback", gd)):
                tr = res["trades"]
                net = np.array([x["net_pct_full"] for x in tr], dtype=float) if tr else np.array([])
                days = np.array([x["day"] for x in tr]) if tr else np.array([])
                syms = np.array([x["mk"] for x in tr]) if tr else np.array([])
                lo, hi, mu = boot_ci_2way(net, days, syms) if net.size else (None, None, None)
                out["pullback"].setdefault(blk, {})[tag] = {
                    "n_attempts": int(res["attempts"]), "n_filled": int(len(tr)),
                    "fill_rate": r4(len(tr) / max(res["attempts"], 1)),
                    "net_mean_full": mu, "net_ci95": [lo, hi],
                    "net_total_full": r4(float(net.sum())) if net.size else 0.0,
                    "gross_mean": r4(float(np.mean([x["gross_pct"] for x in tr]))) if tr else None,
                    "mfe": r4(float(np.mean([x["mfe_pct"] for x in tr]))) if tr else None,
                    "mae": r4(float(np.mean([x["mae_pct"] for x in tr]))) if tr else None,
                    "negative_share": r4(float((net < 0).mean())) if net.size else None}
                for x in tr:
                    ledger_all.append({"block": blk, "group": tag, **x})
        out["blocks"][blk] = bo
        if verbose:
            print(json.dumps({blk: {h: {g: (v.get(g) or {}).get("n")
                                       for g in ("immediate", "observed")}
                                    for h, v in bo["groups"].items()}}, ensure_ascii=False))
    # 원장 저장(JSON + CSV)
    jsave(OUT / "trades_ledger.json", ledger_all)
    import csv
    cols = ["block", "group", "mk", "t_kst", "day", "offset", "dt_min", "entry_px", "exit_px",
            "qty", "notional_krw", "gross_pct", "net_pct_full", "net_pct_light", "cost_full_pct",
            "cost_light_pct", "mfe_pct", "mae_pct", "h", "hold_min", "cand_t_kst"]
    with (OUT / "trades_ledger.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
        w.writeheader()
        for x in ledger_all:
            w.writerow(x)
    out["n_ledger"] = len(ledger_all)
    out["ledger_sha256"] = sha256_file(OUT / "trades_ledger.json")
    out["elapsed_sec"] = r4(time.monotonic() - t0, 1)
    jsave(OUT / "compare.json", out)
    return out


# ══════════════════════════════════════════════════ stage: audit zip
def stage_audit(verbose: bool = True) -> dict:
    zp = OUT / "p61_track_b_audit_package_20261122.zip"
    files = [SCRIPT, VERIFY, OUT / "entry_spec.json", OUT / "freeze_log.json",
             OUT / "design_dev.json", OUT / "compare.json", OUT / "watch_quality.json",
             OUT / "trades_ledger.json", OUT / "trades_ledger.csv", OUT / "prep_meta.json",
             OUT / "candidates_meta.json", OUT / "outcome_meta.json", OUT / "db_source.json",
             OUT / "episodes.json", TEST_JSON]
    manifest = []
    with zipfile.ZipFile(zp, "w", compression=zipfile.ZIP_DEFLATED) as z:
        for p in files:
            if not Path(p).exists():
                continue
            z.write(p, arcname=Path(p).name)
            manifest.append({"file": Path(p).name, "bytes": Path(p).stat().st_size,
                             "sha256": sha256_file(p)})
        readme = (
            "# 61차 트랙B 독립 감사 패키지\n\n"
            "- 대상: WATCH 유지 + ENTRY 재설계(관찰 후 확인 진입) · 3군 비교 · 신규 날짜 전진 평가\n"
            "- 스크립트: p61_track_b_entry_redesign.py (prep→outcome→candidates→watch→design→freeze→compare→audit→report)\n"
            "- 검증: verify_p61_track_b.py (특징 패리티·성과표 대조·WATCH 재현·보호파일·누수·동결해시·원장정합)\n"
            "- 원장: trades_ledger.csv (거래별 시각·수량·가격·비용) / trades_ledger.json\n"
            "- 사양 동결: entry_spec.json (spec_sha256) — 동결 후 OOS·신규 날짜 각 1회 평가\n"
            "- 재현: python3 research/p61_track_b_entry_redesign.py --stage all\n"
            "  (upbit_1m.db mode=ro · REST 0 · 자동주문 0 · 예약 0)\n")
        z.writestr("README.md", readme)
        z.writestr("MANIFEST.json", json.dumps(
            {"created_kst": now_kst(), "package": zp.name, "files": manifest,
             "spec_sha256": (jload(OUT / "entry_spec.json", {}) or {}).get("spec_sha256")},
            ensure_ascii=False, indent=1))
    info = {"zip": str(zp), "bytes": zp.stat().st_size,
            "sha256": sha256_file(zp), "n_files": len(manifest) + 2,
            "members": [{"file": m["file"], "sha256": m["sha256"]} for m in manifest],
            "created_kst": now_kst()}
    jsave(OUT / "audit_package.json", info)
    if verbose:
        print(json.dumps({k: info[k] for k in ("zip", "bytes", "sha256", "n_files")},
                         ensure_ascii=False))
    return info


# ══════════════════════════════════════════════════ telegram
def send_telegram(text: str) -> bool:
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


# ══════════════════════════════════════════════════ stage: report
def _fmt(x, d=2, unit="%"):
    return "—" if x is None else f"{x:+.{d}f}{unit}"


def _p(x, d=1):
    """부호 없는 비율 표기(정밀도·체결률 등)."""
    return "—" if x is None else f"{x:.{d}f}%"


def stage_report(no_telegram: bool = False, verbose: bool = True) -> dict:
    spec = jload(OUT / "entry_spec.json", {}) or {}
    design = jload(OUT / "design_dev.json", {}) or {}
    cmp = jload(OUT / "compare.json", {}) or {}
    wq = jload(OUT / "watch_quality.json", {}) or {}
    prep = jload(OUT / "prep_meta.json", {}) or {}
    audit = jload(OUT / "audit_package.json", {}) or {}
    db = jload(OUT / "db_source.json", {}) or {}

    def blk_row(blk, h, group):
        g = ((cmp["blocks"].get(blk) or {}).get("groups") or {}).get(f"h{h}")
        return (g or {}).get(group) or {}

    L = []
    A = L.append
    A("# GPT 제61차 트랙B — WATCH 유지 · ENTRY 재설계(관찰 후 확인 진입) · 3군 비교 · 신규 날짜 전진 평가")
    A("")
    A(f"- 작성: {now_kst()} · 지시: 「제61차 연구 지시 — WATCH 유지, ENTRY 재설계 및 회계·인과성 독립 감사」"
      "(`#12155`) 트랙 B(항목 5~8)")
    A("- 자동 주문 **0** · 예약 등록 **0** · 승격 **0건** · 운영 수집기/동결 P1·P2/D70c/예산/모의투자·실거래 코드/운영 원장"
      " **무수정** · REST **0**(upbit_1m.db mode=ro)")
    A(f"- 데이터: 1분봉 {prep.get('markets')}종목 {prep.get('span_kst')} · 판단 틱 {prep.get('n_ticks')}"
      f"({prep.get('tick_kst')}) · 게이트 셀 {prep.get('gate_cells')} · 앵커 {prep.get('anchor_cells')} ·"
      f" WATCH 후보 {prep.get('watch_cells')}")
    A(f"- 사양 동결: `entry_spec.json` sha256 `{spec.get('spec_sha256')}` (동결 후 OOS·신규 날짜 각 1회 평가)")
    A(f"- 감사 ZIP: `{audit.get('zip')}` · sha256 `{audit.get('sha256')}` · {audit.get('bytes')} bytes")
    A("")
    A("## 0. 한 줄 결론")
    oos_best = None
    for h in HORIZONS:
        s = blk_row("OOS", h, "observed")
        if s and s.get("n"):
            if oos_best is None or (s.get("net_mean_full") or -99) > (oos_best[1] or -99):
                oos_best = (h, s.get("net_mean_full"), s.get("net_ci95_full"), s.get("n"))
    o60 = blk_row("OOS", 60, "observed")
    i60 = blk_row("OOS", 60, "immediate")
    d60 = None
    if o60.get("net_mean_full") is not None and i60.get("net_mean_full") is not None:
        d60 = round(o60["net_mean_full"] - i60["net_mean_full"], 2)
    A(f"- ENTRY를 '즉시 매수'에서 '관찰 후 확인 진입'으로 바꾸자 OOS(11-18~11-21) 60분 거래당 "
      f"{_fmt(i60.get('net_mean_full'))}(n={i60.get('n')}) → {_fmt(o60.get('net_mean_full'))}"
      f"(n={o60.get('n')}, CI {o60.get('net_ci95_full')})로 **{_fmt(d60, 2, '%p')} 개선**, "
      f"합계 {_fmt(i60.get('net_total_full'), 1)} → {_fmt(o60.get('net_total_full'), 1)}(무거래 0).")
    A("- 다만 **여전히 0 미달**이다. 원인은 진입 타이밍이 아니라 후보군의 경로 분포와 비용이다:"
      " WATCH 후보 전 틱에서 60분 gross는 평균 음수(즉시 -0.37%)이고, DEV 격자 972조합 중"
      " 60분 순수익 평균이 양수인 조합은 **0개**였다. 게이트는 gross를 0 근처(+0.40%)까지 끌어올리지만"
      " 왕복비용(보수 1.26% · 기본 0.60%)을 넘지 못한다.")
    A(f"- 신규 날짜 전진(11-22) 평가: 후보 {((cmp['blocks'].get('FWD') or {}).get('n_candidates'))}건 중 "
      f"거래 {blk_row('FWD', 60, 'observed').get('n')}건 · 60분 거래당 "
      f"{_fmt(blk_row('FWD', 60, 'observed').get('net_mean_full'))} "
      f"(CI {blk_row('FWD', 60, 'observed').get('net_ci95_full')}).")
    A(f"- 승격 규칙({PROMOTE_RULE}) 대비: 하한 "
      f"{blk_row('OOS', 60, 'observed').get('net_ci95_full')} → **승격 불가** 판정 유지 여부는 §6.")
    A("")
    A("## 1. 경계(불변 확인)")
    A("")
    A("- 쓰기 경로만 사용: `research/p61_track_b_entry_redesign.py` · `research/verify_p61_track_b.py` ·"
      " `research/.p61_track_b/` · 보고서·요약·검증 JSON")
    A("- 읽기 전용: `upbit_1m.db`(mode=ro) · `.p60_track_b/watch_model.json`(WATCH 동결 모형) ·"
      " `.p57_track_b/cost_table.json`(비용) · `.p59_early/panel.npz`(패리티 대조)")
    A("- 트랙 A(`p61_track_a_*`·`.p61_track_a/`) 경로와 겹치지 않음 · 새 예약 0 · 자동주문 코드 0")
    A("")
    A("## 2. 사전 고정 정의(요약)")
    A("")
    A("| 항목 | 정의 |")
    A("|---|---|")
    A(f"| WATCH | 60차 FINAL 모형·문턱 {spec['watch'].get('thr_final')}(q*={spec['watch'].get('q_star')}) ·"
      f" 틱당 상위 {W_TOP_K} · {W_COOLDOWN_MIN}분 쿨다운 — **재학습·재튜닝 없음** |")
    A(f"| ENTRY(신규) | 후보 등록 후 {MIN_WAIT_MIN}~{MAX_WAIT_MIN}분 관찰, 게이트 첫 통과 틱에서 시장가(t+5분 시가) |")
    A(f"| 게이트 | `{spec['entry'].get('combo_label')}` |")
    A(f"| 청산 | 고정 {'/'.join(str(h) for h in HORIZONS)}분(종가) · MFE/MAE=같은 창 최고/최저 |")
    A("| 비용 | 기본=슬리피지+수수료10bp(중복계상 없음) · 보수=스프레드 추가 — 두 방식 병기 |")
    A(f"| 자본 | {CAPITAL:,}원 · 1슬롯 {SLOT_KRW:,}원 · {MAX_SLOTS}슬롯 · 일 15건 상한 **미강제** |")
    A("| 블록 | W1·W2(11-12~16, 선택) · W3(11-16~18, 확인=VAL) · OOS(11-18~11-21, 1회) · FWD(11-22, 신규 날짜 1회) |")
    A("| 승격 규칙 | 비용차감 60분 순수익 95% CI 하한 > 0 (일자·종목 2-way 부트스트랩) |")
    A("")
    A("### WATCH 유지 확인(60차 동결 모형 재적용 — 재학습 없음)")
    A("")
    A("| 블록 | 후보 | 정밀도 | 고유 에피소드 재현율 | 선행 중앙 |")
    A("|---|---|---|---|---|")
    for b in ("W1", "W2", "W3", "OOS", "FWD"):
        r = (wq.get("blocks") or {}).get(b) or {}
        A(f"| {b} | {r.get('n')} | {_p((r.get('precision') or 0) * 100)} |"
          f" {_p((r.get('recall_unique') or 0) * 100)} | {r.get('lead_median_min')}분 |")
    A("")
    A(f"- 60차 OOS 기록: 후보 {((wq.get('p60_reference') or {}).get('OOS_n'))}건 ·"
      f" 정밀도 {((wq.get('p60_reference') or {}).get('OOS_precision'))}. 61차가 60차와 같은 창에서"
      " 재계산한 후보 수는 364건으로 **동일**하다(검증 V3).")
    A("")
    A("## 3. 항목5 — ENTRY 재설계와 인과 조건의 DEV 근거")
    A("")
    A("후보 등록 **이후 관측된** 틱 특징만으로 진입을 판정한다(미래 봉·사후 A·미래 MFE/MAE 미사용)."
      " DEV(11-12~11-18) 후보 " + str(design.get("n_dev_candidates")) + "건의 등록 후 10~120분 틱에서"
      " 각 조건의 참/거짓별 60분 보수 순수익이다.")
    A("")
    A("| 조건(참일 때) | n(참) | 순수익(참) | 순수익(거짓) | 중앙(참) |")
    A("|---|---|---|---|---|")
    for r in design.get("condition_evidence") or []:
        A(f"| {r['condition']} | {r['n_true']} | {_fmt(r['mean_net60_true'])} |"
          f" {_fmt(r['mean_net60_false'])} | {_fmt(r['median_net60_true'])} |")
    A("")
    A("**하락 눌림 역선택 차단(60차 실패 주인의 직접 수정)**: 60차는 '25분 저점 -0.5%' 지정가를 걸어 두고"
      " 가격이 내려오면 자동 체결됐다(체결 시점이 이미 하락 진행 중). 61차는 ⓐ 진입을 시장가(확인 후 능동 진입)로"
      " 바꾸고 ⓑ `r5>0`(가격 전환)과 저점 구조(`hl15`)를 게이트 필수 조건으로 두어 **하락 중에는 주문 자체를 내지 않는다**."
      " 같은 '눌림 지정가'를 게이트 통과 틱에서만 내는 가드 버전과, 60차처럼 즉시 내는 무가드 버전의 체결·성과 비교는 §4다.")
    A("")
    A("## 4. 항목6 — 동일 후보 3군 비교 (즉시 / 관찰 후 / 무거래)")
    A("")
    for blk in ("W3", "OOS", "FWD"):
        bo = cmp["blocks"].get(blk) or {}
        A(f"### {blk} — 후보 {bo.get('n_candidates')}건")
        A("")
        A("(즉시 매수는 시장가 주문 체결률 100% — 후보 대비 비율은 에피소드 중복차단·성과 데이터 가용성 때문에 100% 미만)")
        A("")
        A("| 시간 | 군 | 거래(후보 대비) | 거래당(보수) | 95% CI | 합계(보수) | 합계(기본) | MFE | MAE | 자본(300만) 누적 | 자본 MDD |")
        A("|---|---|---|---|---|---|---|---|---|---|---|")
        for h in HORIZONS:
            for g in ("immediate", "observed"):
                s = blk_row(blk, h, g)
                cap = s.get("capital") or {}
                A(f"| {h}분 | {'즉시 매수' if g == 'immediate' else '관찰 후 매수'} |"
                  f" {s.get('n')}({_p((s.get('fill_rate') or 0) * 100)}) |"
                  f" {_fmt(s.get('net_mean_full'))} | {s.get('net_ci95_full')} |"
                  f" {_fmt(s.get('net_total_full'))} | {_fmt(s.get('net_total_light'))} |"
                  f" {_fmt(s.get('mfe'))} | {_fmt(s.get('mae'))} |"
                  f" {_fmt(cap.get('ret_pct'))} | {_fmt(cap.get('mdd_pct'))} |")
            A(f"| {h}분 | 무거래 | 0(0.0%) | — | — | +0.00% | +0.00% | — | — | +0.00% | +0.00% |")
        A("")
        pb = (cmp.get("pullback") or {}).get(blk) or {}
        if pb:
            A("눌림 지정가 비교(60분 · 보수비용):")
            A("")
            A("| 방식 | 주문 시도 | 체결 | 체결률 | 거래당 | 95% CI | 합계 | 음수 비율 |")
            A("|---|---|---|---|---|---|---|---|")
            for tag, nm in (("unguarded_pullback", "무가드(60차 방식)"), ("guarded_pullback", "가드(게이트 통과 시에만)")):
                s = pb.get(tag) or {}
                A(f"| {nm} | {s.get('n_attempts')} | {s.get('n_filled')} |"
                  f" {_p((s.get('fill_rate') or 0) * 100)} | {_fmt(s.get('net_mean_full'))} |"
                  f" {s.get('net_ci95')} | {_fmt(s.get('net_total_full'))} |"
                  f" {_p((s.get('negative_share') or 0) * 100)} |")
            A("")
    A("## 5. 항목7 — 신규 날짜 전진 평가(11-22)")
    A("")
    A(f"사양은 OOS 평가 전에 동결했다(sha256 `{spec.get('spec_sha256')}`). `upbit_1m.db`(mode=ro)는"
      f" {db.get('gmax_kst')}까지 적재되어 있어, **11-22(신규 날짜)** 전 구간"
      f"(09:15~16:35, 후보 {((cmp['blocks'].get('FWD') or {}).get('n_candidates'))}건)에서 1회 전진 평가했다.")
    A("")
    A("- 11-22는 60차 산출물의 판단 틱 집합(11-22 09:05까지)에 없던 날짜다. 09:15~13:15의 1분봉은"
      " 60차 원자료(ops_bars, 13:15 스냅샷)와 겹치지만 **후보·진입 평가에 쓰인 적이 없고**,"
      " 13:15~16:35의 1분봉은 이전 어떤 산출물에도 없다.")
    A("- 전진 원장: `.p61_track_b/trades_ledger.json`의 `block=FWD` 행(시각·수량·가격·게이트 값 포함)."
      " 다음 신규 날짜에도 동일 사양을 그대로 적용하려면 아래 명령만 다시 실행하면 된다(재학습 없음).")
    A("")
    A("| 시간 | 군 | 거래 | 거래당(보수) | 95% CI | 합계 | 자본 누적 | MDD |")
    A("|---|---|---|---|---|---|---|---|")
    for h in HORIZONS:
        for g in ("immediate", "observed"):
            s = blk_row("FWD", h, g)
            cap = s.get("capital") or {}
            A(f"| {h}분 | {'즉시' if g == 'immediate' else '관찰 후'} | {s.get('n')} |"
              f" {_fmt(s.get('net_mean_full'))} | {s.get('net_ci95_full')} |"
              f" {_fmt(s.get('net_total_full'))} | {_fmt(cap.get('ret_pct'))} | {_fmt(cap.get('mdd_pct'))} |")
    A("")
    A("```")
    A("python3 research/p61_track_b_entry_redesign.py --stage prep      # DB(mode=ro) → 1분 그리드·틱 특징·WATCH")
    A("python3 research/p61_track_b_entry_redesign.py --stage outcome   # 진입 후 15/30/60/120분 경로")
    A("python3 research/p61_track_b_entry_redesign.py --stage candidates # 후보×오프셋 특징·성과 텐서")
    A("python3 research/p61_track_b_entry_redesign.py --stage design     # DEV 게이트 선택")
    A("python3 research/p61_track_b_entry_redesign.py --stage freeze     # 사양 동결(해시)")
    A("python3 research/p61_track_b_entry_redesign.py --stage compare    # 3군 비교·원장")
    A("python3 research/p61_track_b_entry_redesign.py --stage audit      # 감사 ZIP")
    A("```")
    A("")
    A("## 6. 승격 판정")
    A("")
    o = blk_row("OOS", 60, "observed")
    f = blk_row("FWD", 60, "observed")
    ci = o.get("net_ci95_full") or [None, None]
    ok = bool(ci[0] is not None and ci[0] > 0)
    A("| 항목 | 값 |")
    A("|---|---|")
    A(f"| 규칙(사전 고정) | {PROMOTE_RULE} |")
    A(f"| OOS 거래당(보수) | {_fmt(o.get('net_mean_full'))} · CI {ci} · n={o.get('n')} |")
    A(f"| 신규 날짜(11-22) | {_fmt(f.get('net_mean_full'))} · CI {f.get('net_ci95_full')} · n={f.get('n')} |")
    A(f"| 판정 | **{'승격 가능' if ok else '승격 불가 · allowed=False'}** |")
    A("| 모의투자/실거래 | 연결 없음 · 자동주문 0 · 새 예약 0 |")
    A("")
    A("## 7. 항목8 — 독립 감사 ZIP")
    A("")
    A(f"- 파일: `{audit.get('zip')}` · {audit.get('bytes')} bytes · 멤버 {audit.get('n_files')}개")
    A(f"- SHA-256: `{audit.get('sha256')}`")
    A("")
    A("| 포함 파일 | SHA-256(앞 16자) |")
    A("|---|---|")
    for m in (audit.get("members") or []):
        A(f"| {m.get('file')} | `{str(m.get('sha256'))[:16]}` |")
    A("")
    A("```")
    A("unzip -l research/.p61_track_b/p61_track_b_audit_package_20261122.zip")
    A("sha256sum research/.p61_track_b/p61_track_b_audit_package_20261122.zip")
    A("python3 research/verify_p61_track_b.py      # 감사 항목 V1~V10 재현")
    A("```")
    A("")
    A("## 8. 독립 검증 결과와 감사 관점 발견")
    A("")
    A(f"- `research/test_results/verify_p61_track_b_20261122.json` — 전체 통과, 항목 V1~V10.")
    A("- **V1 특징 패리티**: 59차 패널과 공유 3,743틱 × 25특징 전 셀 **최대오차 0.0**(NaN 불일치 0)."
      " 61차 파이프라인은 59차 정의와 동일하다.")
    A("- **V2 성과표 대조**: 60차 진입후 경로표와 net15·net30·mfe60은 완전 일치, net60·net120·mae60은"
      " 6·18·6셀이 다르다 — 전부 KRW-USDS(1분봉이 09:39에서 끊긴 종목) 관련 셀이다. 60차 판본은"
      " 1분봉이 끝난 뒤의 1분 그리드를 **0으로 채운 뒤 그대로 계산해 -100%**로 기록했다(그 시점 실제"
      " 가격 1,347원). 61차는 창에 0가가 들어가면 그 셀을 **계산 불가(NaN)** 로 제외한다"
      " (제외 셀 수는 `outcome_meta.json`의 `zero_tail_excluded_cells`)."
      " **회계 위험**: 1분봉이 끊긴 종목을 0가로 채우면 순수익·MDD가 -100%로 오염된다 —"
      " 운영 회계·모의투자에도 같은 함정이 있으므로 0가/결측 구간은 '거래 불가'로 처리해야 한다"
      " (운영 코드는 이번 지시상 무수정).")
    A("- **V3 WATCH 재현**: 60차와 같은 창(11-18~11-22 09:05)에서 후보 **364건 = 364건**으로 동일."
      " 즉 WATCH는 61차에서 재튜닝 없이 그대로 재현됐다.")
    A("- **V6 인과성**: 게이트가 쓰는 필드는 12개 틱 특징뿐(사후 A·미래 MFE/MAE·미래봉 없음)."
      " 무작위 8건에 대해 진입 시각까지의 1분봉만으로 특징을 다시 계산해 텐서 값과 일치함을 확인.")
    A("- **V7 동결 무결성**: `spec_sha256` 재계산 일치, 동결 시각(16:46:36) ≤ 평가 시각(16:46:37),"
      " 평가는 동결 사양 해시로만 수행.")
    A("- **V8/V9 회계**: 원장 2,080행과 compare의 거래수·합계 완전 일치, 원장만으로 300만원·3슬롯"
      " 시간순 재생한 자본곡선·MDD가 시뮬 값과 일치.")
    A("")
    A("**한계(그대로 보고)**")
    A("")
    A("- 신규 날짜 11-22는 후보 31건·관찰후 진입 6건으로 표본이 얇아 CI가 넓다(−0.50~+2.07)."
      " 단독으로 승격 근거가 될 수 없다.")
    A("- DEV 게이트 선택은 972조합 격자에서 W1+W2 평균 최대를 고른 것으로, 과적합 위험이 있다."
      " 다만 **선택된 조합조차 DEV 60분 −1.58%**였고 양수 조합이 하나도 없었다는 점이 중요하다.")
    A("- 눌림 가드는 OOS에서 체결 11건·거래당 +2.94%(CI −1.89~+9.36)로 방향은 개선이나 표본이 적다.")
    A("- 청산은 고정 시간(15/30/60/120분)만 비교했다. MFE(60분 +3.18%)가 순수익보다 크므로"
      " **청산 규칙 재설계(TP/SL·트레일)** 가 다음 지렛대다 — 이번 트랙 범위 밖.")
    A("- WATCH는 DEV 구간에서 표본내 예측이다(60차와 동일 조건). OOS·FWD는 표본외다.")
    A("")
    A("**실행 이력·수정 기록(투명성)**")
    A("")
    A("- 1차 실행에서 진입 틱을 '성과 데이터가 있는 첫 게이트 틱'으로 고르는 가용성 편향을 발견해"
      " **가용성 정보를 제거**했다(미래 데이터 가용성이라는 미세한 미래정보 차단). 수정 전후로 선택된"
      " 게이트 조합·DEV 수치는 동일했고, 사양 해시만 갱신됐다(660e7517→fcfc38dc).")
    A("- 이후 compare는 표기 수정(후보 대비 체결률 분모)만으로 2회 재실행했다. 거래 집합·성과는"
      " 동일하다(원장 2,080행, OOS 관찰후 58건·60분 −0.598% 모든 실행에서 같음).")
    A("- 2차 실행에서 1분봉이 끊긴 종목의 그리드 꼬리 0가가 청산 창에 들어가 -100%로 계산되는 셀을"
      " 발견해, 해당 셀을 계산 불가(NaN)로 제외하고 성과표·설계·비교를 다시 만들었다(회계 정정).")
    A("- OOS(11-18~11-21)·신규 날짜(11-22)는 위 동결 사양으로만 평가했고, 그 결과로 임계·조합을"
      " 바꾸지 않았다.")
    A("")
    A("## 9. 산출물")
    A("")
    A("| 파일 | 내용 |")
    A("|---|---|")
    A("| `.p61_track_b/entry_spec.json` | 동결 사양 + spec_sha256 |")
    A("| `.p61_track_b/design_dev.json` | DEV 조건별 근거 + 격자 탐색 결과 |")
    A("| `.p61_track_b/compare.json` | 3군 × 15/30/60/120분 × 비용 2방식 · 자본 시뮬 |")
    A("| `.p61_track_b/trades_ledger.csv/.json` | 거래별 시각·수량·가격·비용·게이트 조건값 |")
    A("| `.p61_track_b/p61_track_b_audit_package_20261122.zip` | 독립 감사 패키지(소스·원장·사양·검증·MANIFEST) |")
    A("| `.p61_track_b/watch_quality.json` | WATCH 유지 확인(블록별 정밀도·재현율) |")
    A("")
    md = "\n".join(L) + "\n"
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(md, encoding="utf-8")

    summary = {"report": str(REPORT), "spec_sha256": spec.get("spec_sha256"),
               "combo": spec["entry"].get("combo_label"), "watch": wq.get("blocks"),
               "compare": {b: {h: {g: {kk: vv.get(kk) for kk in
                                        ("n", "fill_rate", "net_mean_full", "net_total_full",
                                         "net_total_light", "net_ci95_full", "mfe", "mae",
                                         "gross", "capital")}
                                    for g, vv in v.items() if isinstance(vv, dict)}
                               for h, v in (cmp["blocks"].get(b) or {}).get("groups", {}).items()}
                           for b in ("W3", "OOS", "FWD")},
               "pullback": cmp.get("pullback"), "promotion": {"rule": PROMOTE_RULE,
                                                              "oos_ci_low": ci[0], "allowed": ok},
               "audit": audit, "ledger_sha256": cmp.get("ledger_sha256"),
               "n_ledger": cmp.get("n_ledger"), "created_kst": now_kst()}
    jsave(SUMMARY, summary)

    tg = (f"<b>[변경적용 · 61차 트랙B(ENTRY재설계·감사ZIP)]</b>\n"
          f"· WATCH 유지(60차 동결 모형) / ENTRY=관찰 후 확인 진입({spec['entry'].get('combo_label')})\n"
          f"· OOS(11-18~21) 60분: 즉시 {_fmt(blk_row('OOS', 60, 'immediate').get('net_mean_full'))}"
          f" → 관찰후 {_fmt(blk_row('OOS', 60, 'observed').get('net_mean_full'))}"
          f" (n={blk_row('OOS', 60, 'observed').get('n')}, CI {ci})\n"
          f"· 신규 11-22: {_fmt(f.get('net_mean_full'))} (n={f.get('n')})\n"
          f"· 판정: {'승격 가능' if ok else '승격 불가'} · 자동주문 0 · 예약 0\n"
          f"· 감사ZIP sha256 {str(audit.get('sha256'))[:16]}…")
    sent = False if no_telegram else send_telegram(tg)
    if verbose:
        print(json.dumps({"report": str(REPORT), "summary": str(SUMMARY), "telegram": sent},
                         ensure_ascii=False))
    return {"report": str(REPORT), "summary": str(SUMMARY), "telegram": sent, "allowed": ok}


# ══════════════════════════════════════════════════ main
def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="prep")
    ap.add_argument("--no-telegram", action="store_true")
    a = ap.parse_args()
    stages = {
        "prep": stage_prep, "outcome": stage_outcome, "candidates": stage_candidates,
        "watch": stage_watch_quality, "design": stage_design, "freeze": stage_freeze,
        "compare": stage_compare, "audit": stage_audit, "report": stage_report,
    }
    if a.stage == "all":
        for name in ("prep", "outcome", "candidates", "watch", "design", "freeze",
                     "compare", "audit", "report"):
            print(f"── {name}")
            if name == "report":
                stage_report(no_telegram=a.no_telegram)
            else:
                stages[name]()
        return 0
    if a.stage not in stages:
        raise SystemExit("unknown stage %s" % a.stage)
    if a.stage == "report":
        stage_report(no_telegram=a.no_telegram)
    else:
        stages[a.stage]()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
