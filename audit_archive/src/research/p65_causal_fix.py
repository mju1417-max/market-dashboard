#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p65_causal_fix.py — 65차 트랙A 항목1: 64차 트랙B 인과성 3건 교정 + 수정 전/후 비교.

교정 3건 (GPT 제65차 의견 1절)
  (a) 후보 선정의 미래 1분봉 존재 여부 `has[tm+1]` 제거
      → 64차: `elig = has[tm] & has[tm+1] & ...` (판단 시점에 미래 봉 존재를 미리 앎)
      → 65차: 정보 컷오프(수신 지연 반영) 시점까지의 봉만으로 후보 자격 판정.
        진입가는 결정 이후 **첫 거래 봉 시가**(첫 체결)로 두고, 30분 내 체결이 없으면 NO_ENTRY로 따로 센다.
  (b) 시장 저변동 문턱: 평가기간 전체 분위수 → 해당 시점 이전 데이터만 쓰는 인과적 확장/이동 분위수
      → 64차: `q20 = quantile(mkt_vol60[평가구간 전체], 0.2)`
      → 65차: `q20(t) = quantile(mkt_vol60[과거 W분(또는 확장창)], 0.2)` — t 이후 정보 0.
  (c) 실제 봉 수신시각(receive_at)과 예측 판단 가능 시점의 분리
      → 64차: 봉 tm의 종가까지 판단에 사용(= 마감 즉시 수신 가정, 실측과 다름)
      → 65차: 판단시점 T에서 사용 가능한 마지막 봉 = `at = tm-1-ceil(δ/60)`.
        δ는 운영 수집기 `bar_receipts` 실측 지연(중앙 194초·p90 555초)을 쓰고,
        δ=0/60/120/194/300초 민감도를 분리 보고. 90일 공식 데이터에는 receive_at이 없으므로
        `REPLAY_DELAY_ASSUMED`로 명시하고, 원장 재생 구간(11-19~11-21)은 실측 receive_at을 쓴다.

산출
  research/.p65_track_a/before/cand_XX.parquet   (64차 재현)
  research/.p65_track_a/after/cand_XX.parquet    (교정: δ=0/194/300 특징 블록 동시 생성)
  research/.p65_track_a/causal_fix.json          (수정 전/후 비교 수치)

CLI
  python3 research/p65_causal_fix.py --stage ctx
  python3 research/p65_causal_fix.py --stage prep --variant before|after [--batches N]
  python3 research/p65_causal_fix.py --stage compare [--jobs 2]
"""
from __future__ import annotations

import argparse
import glob
import hashlib
import json
import math
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

ROOT = Path("<WORKSPACE>/research")
DATA = ROOT / ".p64_long_data"          # 64차 공식 90일 1분봉(읽기 전용)
OUT = ROOT / ".p65_track_a"
COST_FILE = ROOT / ".p64_track_a" / "p04_cost_version.json"
OP_DB = Path("<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db")
KST = timezone(timedelta(hours=9))
UTC = timezone.utc

DAY0 = "20260824"
DAY_END = "20261121"
NDAYS = 90
MIN0 = int(datetime.strptime(DAY0, "%Y%m%d").replace(tzinfo=UTC).timestamp())
NMIN = NDAYS * 1440
TICK_STEP = 5
NTICK = NMIN // TICK_STEP

SPLIT = {"DEV": ("20260824", "20261006"), "VAL": ("20261008", "20261023"),
         "OOS": ("20261025", "20261108"), "RETRO": ("20261109", "20261121")}
PURGE_MIN = 4320                        # 최대 예측기간 72h → 경계 purge/embargo 3일

GATE = {"min_price": 10.0, "min_tv60": 3_000_000.0, "min_fill60": 20, "hist_min": 1440}
HORIZONS = (120, 360, 1440, 4320)
LEVELS = (5, 10, 20)
DELAYS = (0, 194, 300)                  # 초 — 0=64차 가정, 194=실측 중앙, 300=실측 p90 근사
DELAY_BASE = 194
NO_ENTRY_MAX_MIN = 30
COMBOS = [(1, 1), (2, 1), (3, 1), (2, 2), (3, 2)]

FEATURES = ["ret5", "ret15", "ret30", "ret60", "rng15", "rng30", "rng60", "rngz",
            "ltv15", "ltv60", "tvz24", "accel", "supdist30", "disthi60", "hl30",
            "ma15", "ma60", "fill60", "rs_pct60", "excess60", "corr60",
            "mkt_ret60", "mkt_vol60", "breadth5", "logprice", "hour_sin", "hour_cos"]
SL_COLUMNS = ("o11", "o21", "o31", "o22", "o32", "tpfirst21", "t_tp2", "t_sl1", "t_tp1", "t_sl2")


def now_kst():
    return datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def _jd(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return float(o)
    if isinstance(o, np.ndarray):
        return o.tolist()
    return str(o)


def jsave(p: Path, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=_jd), encoding="utf-8")
    tmp.replace(p)


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def r4(x, d=4):
    try:
        if x is None or (isinstance(x, float) and not math.isfinite(x)):
            return None
        return round(float(x), d)
    except Exception:
        return None


def log2_arr(w: np.ndarray) -> np.ndarray:
    return np.floor(np.log2(np.maximum(w, 1))).astype(np.int64)


LOG2_TAB = log2_arr(np.arange(0, 5000))


# ══════════════════════════════════════════════════ 희소 테이블(구간 최대/최소)
def sparse_table(arr: np.ndarray, op) -> list[np.ndarray]:
    """sp[k][i] = op(arr[i : i+2^k]).  O(N log N) 메모리."""
    sp = [arr.astype(np.float64)]
    k = 1
    n = len(arr)
    while (1 << k) <= n:
        half = 1 << (k - 1)
        prev = sp[-1]
        cur = op(prev[:-half], prev[half:])
        sp.append(cur)
        k += 1
    return sp


def range_op(sp: list[np.ndarray], starts: np.ndarray, wins: np.ndarray, op) -> np.ndarray:
    """[starts, starts+wins) 구간 op.  starts·wins 벡터."""
    starts = starts.astype(np.int64)
    wins = np.maximum(wins.astype(np.int64), 1)
    k = np.minimum(LOG2_TAB[np.minimum(wins, 4999)], len(sp) - 1)
    out = np.full(len(starts), -np.inf if op is np.maximum else np.inf, dtype=np.float64)
    for kk in np.unique(k):
        m = k == kk
        s = starts[m]
        w = wins[m]
        out[m] = op(sp[kk][s], sp[kk][s + w - (1 << int(kk))])
    return out


def first_touch(sp: list[np.ndarray], starts: np.ndarray, wins: np.ndarray,
                thr: np.ndarray) -> np.ndarray:
    """[starts, starts+wins) 안에서 값 ≥ thr 인 첫 오프셋. 없으면 -1."""
    best = range_op(sp, starts, wins, np.maximum)
    hit = best >= thr
    out = np.full(len(starts), -1, dtype=np.int32)
    if not hit.any():
        return out
    idx = np.where(hit)[0]
    s = starts[idx].astype(np.int64)
    w = wins[idx].astype(np.int64)
    t = thr[idx]
    lo = np.zeros(len(idx), dtype=np.int64)          # prefix lo: 미달
    hi = w.copy()                                     # prefix hi: 도달
    while True:
        act = (hi - lo) > 1
        if not act.any():
            break
        mid = (lo + hi) // 2
        rm = range_op(sp, s, mid, np.maximum)
        ok = rm >= t
        hi = np.where(act & ok, mid, hi)
        lo = np.where(act & ~ok, mid, lo)
    out[idx] = hi.astype(np.int32)
    return out


# ══════════════════════════════════════════════════ 비용·시장 맥락
def load_costs():
    d = json.loads(COST_FILE.read_text(encoding="utf-8"))
    per = {x["mk"]: {"base_bps": float(x["trackA_base_bps"]),
                     "stress_bps": float(x["trackA_stress_bps"])}
           for x in d["cost_decomposition"]["per_symbol"]}
    return per, sha256_file(COST_FILE), d["cost_decomposition"]["mean"]


def bar_groups():
    import polars as pl
    for fp in sorted(glob.glob(str(DATA / "bars" / "batch_*.parquet"))):
        yield fp, pl.read_parquet(fp)


def market_context(mks_order: list[str]):
    import polars as pl
    mi = pl.read_parquet(DATA / "market_index.parquet").sort("ts")
    idx_min = mi["idx"].to_numpy()
    r_min = mi["ret_mean"].to_numpy()
    tick_min = np.arange(0, NMIN, TICK_STEP)
    close5 = np.full((len(mks_order), NTICK), np.nan, dtype=np.float32)
    pos = {m: i for i, m in enumerate(mks_order)}
    for fp, df in bar_groups():
        for sub in df.partition_by("market"):
            mk = sub["market"][0]
            ts = sub["ts"].to_numpy()
            c = sub["close"].to_numpy()
            j = np.searchsorted(ts, MIN0 + tick_min * 60, side="right") - 1
            ok = j >= 0
            close5[pos[mk], ok] = c[j[ok]].astype(np.float32)
    with np.errstate(divide="ignore", invalid="ignore"):
        ret60 = close5 / np.roll(close5, 12, axis=1) - 1.0
    ret60[:, :12] = np.nan
    m60 = np.full(NTICK, np.nan)
    ok = tick_min >= 60
    m60[ok] = idx_min[tick_min[ok]] - idx_min[tick_min[ok] - 60]
    mvol = np.full(NTICK, np.nan)
    cs = np.concatenate([[0.0], np.cumsum(np.abs(r_min))])
    ok2 = tick_min >= 60
    mvol[ok2] = (cs[tick_min[ok2] + 1] - cs[tick_min[ok2] - 59]) / 60.0
    rs = np.full_like(ret60, np.nan)
    breadth = np.zeros(NTICK, dtype=np.float32)
    for t in range(NTICK):
        col = ret60[:, t]
        good = np.isfinite(col)
        n = good.sum()
        if n < 30:
            continue
        v = col[good]
        order = np.argsort(np.argsort(v))
        rs[good, t] = order / max(n - 1, 1)
        breadth[t] = float(np.sum(v >= 0.05))
    return {"tick_min": tick_min, "ret60": ret60, "rs": rs, "m60": m60, "mvol": mvol,
            "breadth": breadth, "idx_min": idx_min, "r_min": r_min, "close5": close5}


# ══════════════════════════════════════════════════ 종목 1개 → 후보 행
def prepare_arrays(sub):
    ts = sub["ts"].to_numpy().astype(np.int64)
    o = sub["open"].to_numpy(); h = sub["high"].to_numpy()
    l = sub["low"].to_numpy(); c = sub["close"].to_numpy()
    tv = sub["acc_trade_price"].to_numpy()
    mi = ((ts - MIN0) // 60).astype(np.int64)
    ok = (mi >= 0) & (mi < NMIN)
    mi, o, h, l, c, tv = mi[ok], o[ok], h[ok], l[ok], c[ok], tv[ok]
    if len(mi) < 200:
        return None
    has = np.zeros(NMIN, dtype=bool)
    has[mi] = True
    O = np.full(NMIN, np.nan); Hh = np.full(NMIN, np.nan)
    Ll = np.full(NMIN, np.nan); C = np.full(NMIN, np.nan); TV = np.zeros(NMIN)
    O[mi] = o; Hh[mi] = h; Ll[mi] = l; C[mi] = c; TV[mi] = tv
    idx = np.where(has, np.arange(NMIN), -1)
    last = np.maximum.accumulate(idx)
    Cf = np.where(last >= 0, C[np.maximum(last, 0)], np.nan)
    hf = np.where(has, Hh, -np.inf)
    lf = np.where(has, Ll, np.inf)
    cs_tv = np.concatenate([[0.0], np.cumsum(TV)])
    cs_has = np.concatenate([[0], np.cumsum(has.astype(np.int32))])
    return {"ts_raw": ts, "has": has, "O": O, "Hh": Hh, "Ll": Ll, "C": C, "TV": TV,
            "Cf": Cf, "hf": hf, "lf": lf, "cs_tv": cs_tv, "cs_has": cs_has}


def feature_block(A, at, ctx, slot, cost_bps):
    """at: 정보 컷오프 봉 인덱스(이 봉까지 알고 판단). 64차 FEATURES 26개 + logprice 등."""
    at = at.astype(np.int64)
    Cf, has, C = A["Cf"], A["has"], A["C"]
    cs_tv, cs_has = A["cs_tv"], A["cs_has"]
    spH, spL = A["spH"], A["spL"]
    w = lambda n: range_op(spH, at - n + 1, np.full(len(at), n), np.maximum)
    wn = lambda n: range_op(spL, at - n + 1, np.full(len(at), n), np.minimum)
    F = {}
    with np.errstate(invalid="ignore", divide="ignore"):
        F["ret5"] = Cf[at] / Cf[at - 5] - 1
        F["ret15"] = Cf[at] / Cf[at - 15] - 1
        F["ret30"] = Cf[at] / Cf[at - 30] - 1
        F["ret60"] = Cf[at] / Cf[at - 60] - 1
        mx15, mn15 = w(15), wn(15)
        mx30, mn30 = w(30), wn(30)
        mx60, mn60 = w(60), wn(60)
        F["rng15"] = (mx15 - mn15) / Cf[at]
        F["rng30"] = (mx30 - mn30) / Cf[at]
        F["rng60"] = (mx60 - mn60) / Cf[at]
        F["ltv15"] = np.log10(1 + (cs_tv[at + 1] - cs_tv[at + 1 - 15]))
        F["ltv60"] = np.log10(1 + (cs_tv[at + 1] - cs_tv[at + 1 - 60]))
        tv24 = (cs_tv[at + 1] - cs_tv[at + 1 - 1440]) / 24.0
        F["tvz24"] = F["ltv60"] - np.log10(1 + tv24)
        F["accel"] = ((cs_tv[at + 1] - cs_tv[at + 1 - 15])) / np.maximum(
            (cs_tv[at + 1] - cs_tv[at + 1 - 60]) / 4.0, 1e-9)
        F["supdist30"] = Cf[at] / mn30 - 1
        F["disthi60"] = Cf[at] / mx60 - 1
        F["hl30"] = (Cf[at] - mn30) / np.maximum(mx30 - mn30, 1e-12)
        F["fill60"] = (cs_has[at + 1] - cs_has[at + 1 - 60]) / 60.0
        csum = np.concatenate([[0.0], np.cumsum(np.where(has, C, 0.0))])
        nsum = np.concatenate([[0], np.cumsum(has.astype(np.int32))])
        for ww, key in ((15, "ma15"), (60, "ma60")):
            s = csum[at + 1] - csum[at + 1 - ww]
            n = np.maximum(nsum[at + 1] - nsum[at + 1 - ww], 1)
            F[key] = Cf[at] / (s / n) - 1
        ww = 60
        s_r, s_m, s_rr, s_mm, s_rm = A["corr_cum"]
        sr, sm = s_r[at + 1] - s_r[at + 1 - ww], s_m[at + 1] - s_m[at + 1 - ww]
        srr, smm = s_rr[at + 1] - s_rr[at + 1 - ww], s_mm[at + 1] - s_mm[at + 1 - ww]
        srm = s_rm[at + 1] - s_rm[at + 1 - ww]
        cov = srm - sr * sm / ww
        vr = srr - sr * sr / ww
        vm = smm - sm * sm / ww
        F["corr60"] = cov / np.sqrt(np.maximum(vr * vm, 1e-18))
        # rngz: 24h(288틱) 기준 rng15 z — 과거만
        pos = np.minimum(at // TICK_STEP, NTICK - 1)
        r15a = A["r15a"]
        c1, c2, cg = A["r15_cum"]
        lo = np.maximum(pos - 288, 0)
        n24 = np.maximum(cg[pos + 1] - cg[lo], 1)
        m24 = (c1[pos + 1] - c1[lo]) / n24
        var24 = np.maximum((c2[pos + 1] - c2[lo]) / n24 - m24 * m24, 1e-12)
        F["rngz"] = (r15a[pos] - m24) / np.sqrt(var24)
        F["rs_pct60"] = ctx["rs"][slot, pos]
        F["mkt_ret60"] = ctx["m60"][pos]
        F["excess60"] = F["ret60"] - F["mkt_ret60"]
        F["mkt_vol60"] = ctx["mvol"][pos]
        F["breadth5"] = ctx["breadth"][pos]
        F["logprice"] = np.log10(Cf[at])
        hod = (at % 1440) / 1440.0
        F["hour_sin"] = np.sin(2 * np.pi * hod)
        F["hour_cos"] = np.cos(2 * np.pi * hod)
    F = {k: np.nan_to_num(np.asarray(v, dtype=np.float32), nan=0.0, posinf=0.0, neginf=0.0)
         for k, v in F.items()}
    return F


def add_static(A, ctx):
    """r15a(5분 격자 rng15)·24h z용 누적합·시장 상관용 누적합 — 전부 과거만."""
    ticks = np.arange(0, NMIN, TICK_STEP)
    spH, spL = A["spH"], A["spL"]
    mx = range_op(spH, ticks - 14, np.full(len(ticks), 15), np.maximum)
    mn = range_op(spL, ticks - 14, np.full(len(ticks), 15), np.minimum)
    with np.errstate(invalid="ignore", divide="ignore"):
        r15 = np.where(np.isfinite(mx) & np.isfinite(mn),
                       (mx - mn) / np.maximum(A["Cf"][ticks], 1e-12), np.nan)
    v = np.nan_to_num(r15, nan=0.0)
    g = np.isfinite(r15).astype(float)
    A["r15a"] = v.astype(np.float32)
    A["r15_cum"] = (np.concatenate([[0.0], np.cumsum(v)]),
                    np.concatenate([[0.0], np.cumsum(v * v)]),
                    np.concatenate([[0.0], np.cumsum(g)]))
    has, C = A["has"], A["C"]
    r1 = np.zeros(NMIN)
    good = has.copy()
    good[1:] &= has[:-1]
    r1[1:] = np.where(good[1:], np.log(np.maximum(C[1:], 1e-12) / np.maximum(C[:-1], 1e-12)), 0.0)
    r1[~good] = 0.0
    mm = ctx["r_min"]
    A["corr_cum"] = (np.concatenate([[0.0], np.cumsum(r1)]),
                     np.concatenate([[0.0], np.cumsum(mm)]),
                     np.concatenate([[0.0], np.cumsum(r1 * r1)]),
                     np.concatenate([[0.0], np.cumsum(mm * mm)]),
                     np.concatenate([[0.0], np.cumsum(r1 * mm)]))


def label_block(A, e, P0, horizons=HORIZONS):
    """진입봉 e(시가 P0) 이후 구간 라벨. MFE/MAE/기간말/도달·도달시간."""
    spH, spL, Cf = A["spH"], A["spL"], A["Cf"]
    n = len(e)
    L = {}
    with np.errstate(invalid="ignore", divide="ignore"):
        for H in horizons:
            mx = range_op(spH, e, np.full(n, H), np.maximum)
            mn = range_op(spL, e, np.full(n, H), np.minimum)
            L[f"mfe{H}"] = mx / P0 - 1
            L[f"mae{H}"] = mn / P0 - 1
            endi = np.minimum(e + H - 1, NMIN - 1)
            L[f"r{H}"] = Cf[endi] / P0 - 1
            for lv in LEVELS:
                t = first_touch(spH, e, np.full(n, H), P0 * (1 + lv / 100.0))
                L[f"hit{lv}_{H}"] = (t >= 0).astype(np.int8)
                L[f"t{lv}_{H}"] = t
            # 먼저 -3% 하락이 +5%보다 앞서는가(하방 위험)
            t3 = first_touch(A["spN"], e, np.full(n, H), -(P0 * 0.97))
            t5 = L["t5_" + str(H)]
            a = t3 >= 0
            b = t5 >= 0
            ta = np.where(a, t3, 10 ** 6)
            tb = np.where(b, t5, 10 ** 6)
            L[f"t3_{H}"] = t3
            L[f"d3_{H}"] = (a & (~b | (ta < tb))).astype(np.int8)
    # 120분 TP/SL 조합(64차 비교용) — TP는 고가 최대, SL은 저가 최소(부호 반전 테이블)
    for tp in (1, 2, 3):
        L[f"t{tp}_120"] = first_touch(spH, e, np.full(n, 120), P0 * (1 + tp / 100.0))
    spN = A["spN"]
    for sl in (1, 2):
        t = first_touch(spN, e, np.full(n, 120), -(P0 * (1 - sl / 100.0)))
        L[f"t_sl{sl}"] = t
        L[f"hitsl{sl}"] = (t >= 0).astype(np.int8)
    for tp, sl in COMBOS:
        a = L[f"t{tp}_120"] >= 0
        b = L[f"t_sl{sl}"] >= 0
        ta = np.where(a, L[f"t{tp}_120"], 10 ** 6)
        tb = np.where(b, L[f"t_sl{sl}"], 10 ** 6)
        first_tp = a & (~b | (ta < tb))
        first_sl = b & (~a | (tb <= ta))
        L[f"o{tp}{sl}"] = np.where(first_tp, tp / 100.0,
                                   np.where(first_sl, -sl / 100.0, L["r120"]))
        if (tp, sl) == (2, 1):
            L["tpfirst21"] = first_tp.astype(np.int8)
    return L


def symbol_rows(mk, sub, ctx, slot, cost, variant, delays, horizons=HORIZONS):
    A = prepare_arrays(sub.sort("ts"))
    if A is None:
        return None, {"skip": "short"}
    A["spH"] = sparse_table(A["hf"], np.maximum)
    A["spL"] = sparse_table(A["lf"], np.minimum)
    A["spN"] = sparse_table(-A["lf"], np.maximum)
    add_static(A, ctx)
    HMAX = max(horizons)
    tm = np.arange(GATE["hist_min"], NMIN - HMAX - 2, TICK_STEP)
    has, Cf, C, O = A["has"], A["Cf"], A["C"], A["O"]
    # 진입봉: 결정 시점 이후 첫 거래 봉(첫 체결) — 30분 내 체결 없으면 NO_ENTRY
    haspos = np.where(has)[0]
    j = np.searchsorted(haspos, tm, side="left")
    jc = np.minimum(j, len(haspos) - 1)
    e_any = np.where(j < len(haspos), haspos[jc], -1)
    ok_entry = e_any >= 0
    if NO_ENTRY_MAX_MIN is not None:
        ok_entry &= (e_any - tm) <= NO_ENTRY_MAX_MIN
    e_any = np.where(ok_entry, e_any, 0)
    if variant == "before":
        elig = has[tm] & has[tm + 1] & np.isfinite(Cf[tm]) & (C[tm] >= GATE["min_price"])
        tv60 = A["cs_tv"][tm + 1] - A["cs_tv"][tm + 1 - 60]
        fill60 = A["cs_has"][tm + 1] - A["cs_has"][tm + 1 - 60]
        elig &= (tv60 >= GATE["min_tv60"]) & (fill60 >= GATE["min_fill60"])
        keep = elig & has[tm + 1]
        e = (tm + 1)[keep]
        at = tm[keep]
        ef = {0: np.ones(int(keep.sum()), dtype=np.int8)}
    else:
        ats = {}
        ef = {}
        for d in delays:
            Li = int(math.ceil(d / 60.0))
            at = tm - 1 - Li
            ok = at >= GATE["hist_min"] - 1
            atc = np.where(ok, at, GATE["hist_min"] - 1)
            el = np.isfinite(Cf[atc]) & (C[atc] >= GATE["min_price"]) & ok & ok_entry
            tv60 = A["cs_tv"][atc + 1] - A["cs_tv"][atc + 1 - 60]
            fill60 = A["cs_has"][atc + 1] - A["cs_has"][atc + 1 - 60]
            el &= (tv60 >= GATE["min_tv60"]) & (fill60 >= GATE["min_fill60"])
            ats[d] = atc
            ef[d] = el.astype(np.int8)
            if d == delays[0]:
                keep = el.copy()
            else:
                keep |= el
        ats = {d: ats[d][keep] for d in delays}
        ef = {d: ef[d][keep] for d in delays}
        e = e_any[keep]
    tm_k = tm[keep]
    if len(e) == 0:
        return None, {"skip": "no_cand"}
    P0 = O[e]
    good = np.isfinite(P0) & (P0 > 0)
    cols = {"ts": (MIN0 + tm_k * 60).astype(np.int64), "slot": np.full(len(e), slot, dtype=np.int16),
            "market": np.full(len(e), mk), "e": e.astype(np.int64), "px": P0.astype(np.float32),
            "px_asof": Cf[np.minimum(ats[delays[0]] if variant != "before" else tm_k, NMIN - 1)].astype(np.float32),
            "cost_bps": np.full(len(e), cost["base_bps"], np.float32)}
    if variant == "before":
        F = feature_block(A, tm_k, ctx, slot, cost["base_bps"])
        for k, v in F.items():
            cols[f"f_d0_{k}"] = v
    else:
        for d in delays:
            F = feature_block(A, ats[d], ctx, slot, cost["base_bps"])
            for k, v in F.items():
                cols[f"f_d{d}_{k}"] = v
    for d, v in ef.items():
        cols[f"elig_d{d}"] = v
    cols["gap"] = np.clip(e - tm_k, -1, 32000).astype(np.int16)
    cols["has_next"] = has[np.minimum(tm_k + 1, NMIN - 1)].astype(np.int8)
    Lb = label_block(A, e, P0, horizons)
    for k, v in Lb.items():
        cols[k] = np.where(good, v, np.nan) if v.dtype != np.int8 else v.astype(np.int8)
    cols["good_entry"] = good.astype(np.int8)
    for k in list(cols):
        if cols[k].dtype == np.float64:
            cols[k] = cols[k].astype(np.float32)
    # 유효 행만
    pk = "f_d0_ret60" if variant == "before" else f"f_d{delays[0]}_ret60"
    m = good & np.isfinite(cols[pk])
    for k in cols:
        cols[k] = cols[k][m]
    return cols, {"bars": int(len(sub)), "cand": int(len(e)), "rows": int(m.sum()),
                  "no_entry": int((~ok_entry[keep]).sum()) if variant != "before" else 0}


# ══════════════════════════════════════════════════ stages
def stage_ctx():
    mks = sorted(json.loads((DATA / "plan.json").read_text())["universe"]["current_krw_list"])
    ctx = market_context(mks)
    np.save(OUT / "mkt_ret60.npy", ctx["ret60"])
    np.save(OUT / "mkt_rs.npy", ctx["rs"])
    np.save(OUT / "mkt_m60.npy", ctx["m60"])
    np.save(OUT / "mkt_mvol.npy", ctx["mvol"])
    np.save(OUT / "mkt_breadth.npy", ctx["breadth"])
    np.save(OUT / "mkt_r1min.npy", ctx["r_min"])
    jsave(OUT / "ctx_meta.json", {"n_tick": NTICK, "tick_step": TICK_STEP, "universe": mks,
                                  "built_kst": now_kst()})
    print(json.dumps({"stage": "ctx", "symbols": len(mks)}, ensure_ascii=False))


def load_ctx(mks):
    return {"ret60": np.load(OUT / "mkt_ret60.npy"), "rs": np.load(OUT / "mkt_rs.npy"),
            "m60": np.load(OUT / "mkt_m60.npy"), "mvol": np.load(OUT / "mkt_mvol.npy"),
            "breadth": np.load(OUT / "mkt_breadth.npy"),
            "r_min": np.load(OUT / "mkt_r1min.npy")}


def stage_prep(variant: str, max_batches: int = 0, verbose=True):
    import polars as pl
    t0 = time.monotonic()
    outd = OUT / variant
    outd.mkdir(parents=True, exist_ok=True)
    cost, cost_sha, cost_mean = load_costs()
    meta = json.loads((OUT / "ctx_meta.json").read_text())
    mks = meta["universe"]
    ctx = load_ctx(mks)
    stats = {"variant": variant, "symbols": 0, "rows": 0, "cand": 0, "skips": 0,
             "per_symbol": {}, "no_entry": 0}
    delays = [0] if variant == "before" else list(DELAYS)
    bfiles = sorted(glob.glob(str(DATA / "bars" / "batch_*.parquet")))
    if max_batches:
        bfiles = bfiles[:max_batches]
    for bi, fp in enumerate(bfiles):
        outp = outd / f"cand_{bi:02d}.parquet"
        if outp.exists():
            continue
        df = pl.read_parquet(fp)
        frames = []
        for sub in df.partition_by("market"):
            mk = sub["market"][0]
            r, st = symbol_rows(mk, sub, ctx, mks.index(mk), cost[mk], variant, delays)
            if r is None:
                stats["skips"] += 1
                continue
            frames.append(pl.DataFrame(r))
            stats["symbols"] += 1
            stats["rows"] += st["rows"]
            stats["cand"] += st["cand"]
            stats["no_entry"] += st.get("no_entry", 0)
            stats["per_symbol"][mk] = {k: st[k] for k in ("bars", "cand", "rows") if k in st}
        if frames:
            pl.concat(frames, how="diagonal_relaxed").write_parquet(outp, compression="zstd")
        if verbose:
            print(json.dumps({"variant": variant, "batch": bi, "symbols": stats["symbols"],
                              "rows": stats["rows"], "elapsed_s": round(time.monotonic() - t0, 1)},
                             ensure_ascii=False), flush=True)
    # 재개 실행에서도 총계가 맞도록 파일에서 다시 센다
    import pyarrow.parquet as pq
    tot_rows, tot_cand, tot_syms, nfiles = 0, 0, set(), 0
    for f in sorted(glob.glob(str(outd / "cand_*.parquet"))):
        md = pq.ParquetFile(f).metadata
        tot_rows += md.num_rows
        nfiles += 1
        dd = pq.read_table(f, columns=["market"])["market"].to_pylist()
        tot_syms |= set(dd)
    stats["rows"], stats["cand"], stats["symbols"], stats["files"] = tot_rows, tot_cand, len(tot_syms), nfiles
    jsave(outd / "prep_stats.json", {**stats, "cost_sha256": cost_sha, "cost_mean": cost_mean,
                                     "gate": GATE, "delays": delays, "splits": SPLIT,
                                     "purge_min": PURGE_MIN, "built_kst": now_kst(),
                                     "elapsed_s": round(time.monotonic() - t0, 1)})
    print(json.dumps({"stage": "prep", "variant": variant, "rows": stats["rows"],
                      "elapsed_s": round(time.monotonic() - t0, 1)}, ensure_ascii=False))


# ══════════════════════════════════════════════════ 비교: 수정 전 vs 수정 후
DAY_LIST = [(datetime.strptime(DAY0, "%Y%m%d") + timedelta(days=i)).strftime("%Y%m%d")
            for i in range(NDAYS)]
FEAT_KEYS = [f for f in FEATURES]
CMP_LABELS = ["hit5_120", "hit10_120", "hit20_120", "o21", "tpfirst21", "mfe120", "mae120", "r120",
              "hit5_360", "hit5_1440", "hit5_4320", "mfe360", "mfe1440", "mfe4320",
              "mae1440", "r360", "r1440", "r4320", "t5_1440", "t5_4320"]


def day_index_of(ts: np.ndarray) -> np.ndarray:
    return ((ts - MIN0) // 86400).astype(np.int16)


def split_masks_purged(day: np.ndarray) -> dict:
    """최대 예측기간(72h)에 맞춘 purge: 다음 구간 시작 3일 전까지만 학습·평가에 쓴다."""
    idx = {k: (DAY_LIST.index(a), DAY_LIST.index(b)) for k, (a, b) in SPLIT.items()}
    order = ["DEV", "VAL", "OOS", "RETRO"]
    out = {}
    for i, k in enumerate(order):
        lo, hi = idx[k]
        if i + 1 < len(order):
            hi = min(hi, idx[order[i + 1]][0] - 1 - PURGE_MIN // 1440)
        out[k] = (day >= lo) & (day <= hi)
    out["_windows"] = {k: [DAY_LIST[v[0]], DAY_LIST[v[1]]] for k, v in idx.items()}
    return out


def load_combo(variant: str, delay: int):
    import polars as pl
    files = sorted(glob.glob(str(OUT / variant / "cand_*.parquet")))
    cols = ["ts", "market", "slot", "px", "cost_bps", "gap", "has_next"]
    cols += [f"f_d{delay}_{k}" for k in FEAT_KEYS]
    cols += [c for c in CMP_LABELS]
    if variant == "after":
        cols.append(f"elig_d{delay}")
    lf = pl.scan_parquet(files).select([pl.col(c) for c in cols])
    if variant == "after":
        lf = lf.filter(pl.col(f"elig_d{delay}") == 1).drop(f"elig_d{delay}")
    return lf.collect()


def causal_thresholds(mode="expanding", q=0.2, min_days=7):
    mv = np.load(OUT / "mkt_mvol.npy")
    tick_day = (np.arange(NTICK) * TICK_STEP) // 1440
    thr = np.full(NDAYS, np.nan)
    for d in range(NDAYS):
        if mode == "expanding":
            m = tick_day < d
            if d < min_days:
                continue
        else:
            m = (tick_day >= d - 7) & (tick_day < d)
        v = mv[m]
        v = v[np.isfinite(v)]
        if len(v) < 200:
            continue
        thr[d] = float(np.quantile(v, q))
    return thr


def cooldown_filter(slot: np.ndarray, ts: np.ndarray, minutes=120):
    o = np.lexsort((ts, slot))
    keep = np.zeros(len(ts), dtype=bool)
    last = {}
    for j in o:
        s = int(slot[j]); t = int(ts[j])
        if s in last and t - last[s] < minutes * 60:
            continue
        keep[j] = True
        last[s] = t
    return keep


def _auc(y, p):
    from sklearn.metrics import roc_auc_score
    y = np.asarray(y).astype(int)
    if y.min() == y.max():
        return None
    return float(roc_auc_score(y, p))


def stage_compare_one(variant: str, delay: int):
    import polars as pl
    import lightgbm as lgb
    from sklearn.metrics import brier_score_loss
    t0 = time.monotonic()
    df = load_combo(variant, delay)
    ts = df["ts"].to_numpy()
    day = day_index_of(ts)
    masks = split_masks_purged(day)
    slot = df["slot"].to_numpy()
    cost = df["cost_bps"].to_numpy().astype(np.float64)
    X = df[[f"f_d{delay}_{k}" for k in FEAT_KEYS]].to_numpy().astype(np.float32)
    lab = {c: df[c].to_numpy() for c in CMP_LABELS}
    gap = df["gap"].to_numpy()
    df_has_next = df["has_next"].to_numpy()
    del df
    net21 = lab["o21"] * 100.0 - cost / 100.0
    y_ev = lab["hit5_120"].astype(np.int8)
    y_pr = (net21 > 0).astype(np.int8)
    mD = masks["DEV"] & np.isfinite(X[:, 0]) & np.isfinite(net21)
    res = {"variant": variant, "delay_s": delay, "rows": int(len(ts)),
           "splits": {k: int(masks[k].sum()) for k in ("DEV", "VAL", "OOS", "RETRO")},
           "windows": masks["_windows"], "purge_min": PURGE_MIN,
           "n_dev_fit": int(mD.sum()), "base_event5_120": r4(float(y_ev[mD].mean())),
           "base_profit": r4(float(y_pr[mD].mean()))}
    models = {}
    for lname, y in (("event5_120", y_ev), ("profit_tp2sl1", y_pr)):
        gb = lgb.LGBMClassifier(n_estimators=200, learning_rate=0.05, num_leaves=31,
                                min_child_samples=300, subsample=0.8, colsample_bytree=0.8,
                                n_jobs=2, random_state=65, verbose=-1)
        gb.fit(X[mD], y[mD])
        models[lname] = gb
        row = {"DEV_auc": r4(_auc(y[mD], gb.predict_proba(X[mD])[:, 1]))}
        for mk in ("VAL", "OOS", "RETRO"):
            m = masks[mk] & np.isfinite(X[:, 0]) & np.isfinite(net21)
            if m.sum() < 100:
                row[mk] = None
                continue
            p = gb.predict_proba(X[m])[:, 1]
            row[mk] = {"n": int(m.sum()), "base_rate": r4(float(y[m].mean())),
                       "auc": r4(_auc(y[m], p)), "brier": r4(float(brier_score_loss(y[m], p)))}
            if mk == "OOS":
                row["OOS"]["calib"] = []
                qs = np.quantile(p, np.linspace(0, 1, 11)); qs[0], qs[-1] = -1, 2
                bins = np.clip(np.digitize(p, qs) - 1, 0, 9)
                for b in range(10):
                    mm = bins == b
                    if mm.sum() == 0:
                        continue
                    row["OOS"]["calib"].append({"bin": b, "n": int(mm.sum()),
                                                "pred": r4(float(p[mm].mean())),
                                                "obs": r4(float(y[m][mm].mean()))})
            del p
        res[lname] = row
    # 경제성: OOS 전체·상위 10%
    mO = masks["OOS"] & np.isfinite(X[:, 0]) & np.isfinite(net21)
    res["oos_net21_mean_all"] = r4(float(net21[mO].mean()))
    for lname, gb in models.items():
        p = gb.predict_proba(X[mO])[:, 1]
        thr = np.quantile(p, 0.90)
        sel = p >= thr
        res[f"oos_net21_top10_{lname}"] = r4(float(net21[mO][sel].mean()))
        res[f"oos_sel_rate_top10_{lname}"] = r4(float(lab["hit5_120"][mO][sel].mean()))
        del p
    # ── 신호 S1~S5 (저변동 문턱: 64차=구간 전체 분위수 / 65차=인과적 과거 분위수)
    Fd = {k: X[:, FEAT_KEYS.index(k)].astype(np.float64) for k in
          ("rngz", "tvz24", "supdist30", "ma15", "rs_pct60", "mkt_vol60")}
    S1 = (Fd["supdist30"] <= 0.005) & (Fd["ma15"] > 0) & (Fd["rs_pct60"] >= 0.8)
    S2 = Fd["rngz"] >= 1.0
    S3 = (Fd["rngz"] <= -0.5) & (Fd["tvz24"] >= 0.176)
    thr_exp = causal_thresholds("expanding")
    thr_roll = causal_thresholds("rolling")
    res["lowvol_threshold"] = {}
    for mk in ("VAL", "OOS", "RETRO"):
        m = masks[mk] & np.isfinite(X[:, 0]) & np.isfinite(net21)
        mv = Fd["mkt_vol60"][m]
        q_split = float(np.nanquantile(mv, 0.2))
        thr_row = thr_exp[np.clip(day[m], 0, NDAYS - 1)]
        thr_row_r = thr_roll[np.clip(day[m], 0, NDAYS - 1)]
        S4_old = mv <= q_split
        S4_new = mv <= np.where(np.isfinite(thr_row), thr_row, q_split)
        S4_roll = mv <= np.where(np.isfinite(thr_row_r), thr_row_r, q_split)
        S2m, S1m, S3m = S2[m], S1[m], S3[m]
        sl, ts_ = slot[m], ts[m]
        out = {"n": int(m.sum()), "q20_split_wide": r4(q_split),
               "q20_causal_expanding_range": [r4(np.nanmin(thr_row)), r4(np.nanmax(thr_row))],
               "q20_causal_rolling7d_range": [r4(np.nanmin(thr_row_r)), r4(np.nanmax(thr_row_r))],
               "share_S4_split_wide": r4(float(S4_old.mean())),
               "share_S4_causal": r4(float(S4_new.mean())),
               "signals": {}}
        for sname, smask_old, smask_new in (
                ("S4_lowvol", S4_old, S4_new),
                ("S5_volexp_lowvol", S2m & S4_old, S2m & S4_new),
                ("S1_structure", S1m, S1m), ("S2_volexp", S2m, S2m), ("S3_compress", S3m, S3m)):
            d = {}
            for tag, sm in (("split_wide", smask_old), ("causal", smask_new)):
                if sm.sum() < 20:
                    d[tag] = {"n": int(sm.sum()), "net21_mean": None}
                    continue
                cd = cooldown_filter(sl[sm], ts_[sm], 120)
                d[tag] = {"n": int(cd.sum()),
                          "net21_mean": r4(float(net21[m][sm][cd].mean())),
                          "event5_rate": r4(float(y_ev[m][sm][cd].mean()))}
            out["signals"][sname] = d
        res["lowvol_threshold"][mk] = out
    # ── (a) has[tm+1] 효과: gap≠1 행(64차가 버린 후보)
    g = gap
    m_all = masks["OOS"] | masks["VAL"]
    hn = df_has_next
    res["has_next_effect"] = {
        "rows_total": int(len(ts)),
        "share_has_next_false": r4(float((hn == 0).mean())),
        "share_gap0": r4(float((g == 0).mean())),
        "share_gap1": r4(float((g == 1).mean())),
        "share_gap_gt1": r4(float((g > 1).mean())),
        "event5_120_has_next_true": r4(float(y_ev[m_all][hn[m_all] == 1].mean())),
        "event5_120_has_next_false": r4(float(y_ev[m_all][hn[m_all] == 0].mean())),
        "net21_has_next_true": r4(float(net21[m_all][hn[m_all] == 1].mean())),
        "net21_has_next_false": r4(float(net21[m_all][hn[m_all] == 0].mean())),
        "n_has_next_false": int((hn == 0).sum()),
    }
    res["elapsed_s"] = round(time.monotonic() - t0, 1)
    outp = OUT / "compare" / f"{variant}_d{delay}.json"
    jsave(outp, res)
    print(json.dumps({"combo": f"{variant}_d{delay}", "rows": res["rows"],
                      "event5_oos": (res["event5_120"]["OOS"] or {}).get("auc"),
                      "profit_oos": (res["profit_tp2sl1"]["OOS"] or {}).get("auc"),
                      "net21_all": res["oos_net21_mean_all"],
                      "elapsed_s": res["elapsed_s"]}, ensure_ascii=False))
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True,
                    choices=["ctx", "prep", "compare", "compare-all", "final"])
    ap.add_argument("--delay", type=int, default=194)
    ap.add_argument("--variant", default="after")
    ap.add_argument("--batches", type=int, default=0)
    a = ap.parse_args()
    if a.stage == "ctx":
        stage_ctx()
    elif a.stage == "prep":
        stage_prep(a.variant, a.batches)
    elif a.stage == "compare":
        stage_compare_one(a.variant, a.delay)
