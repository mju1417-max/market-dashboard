#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p64_track_b_research.py — 64차 트랙B P1-2·P1-3 연구.

데이터: `research/.p64_long_data/` (공식 90일 1분봉, 300종목, 13.64M봉)
  · P1-2: 급등(사건) 예측과 매매 수익 예측의 분리 — 실제 진입 가능 시점(5분 격자)에서
    TP(+1/2/3%) 선도달 vs SL(-1/2%) 선도달 확률·소요시간·MFE/MAE·비용 후 기대수익.
  · P1-3: ENTRY/EXIT 최소 실험 — 무거래/즉시매수/관찰 후 매수/고정청산 vs SL·TP·트레일링.
  · 선행시간(A까지) vs 가격 도달시간(+5%·TP) 분리.
  · 사건·비사건 모두에서 성공 매수 vs 실패 매수의 사전(인과) 차이.

경계: 운영 DB mode=ro, 수집기·동결전략·예산·모의투자/실거래 코드·트랙A 영역 무수정. 주문 0.
비용: 트랙A 확정 `research/.p64_track_a/p04_cost_version.json`
      base = 10bp + buy_slip + sell_slip, stress = base + impact_obs×(√2−1).

CLI
  python3 research/p64_track_b_research.py --stage prep [--batches 0]
  python3 research/p64_track_b_research.py --stage model
  python3 research/p64_track_b_research.py --stage episodes
  python3 research/p64_track_b_research.py --stage strategies
  python3 research/p64_track_b_research.py --stage bundle
"""
from __future__ import annotations

import argparse
import glob
import hashlib
import json
import math
import time
import warnings
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

ROOT = Path("<WORKSPACE>/research")
DATA = ROOT / ".p64_long_data"
OUT = ROOT / ".p64_track_b"
CAND = OUT / "cand"
COST_FILE = ROOT / ".p64_track_a" / "p04_cost_version.json"
TG_CFG = ROOT / ".telegram_config.json"
KST = timezone(timedelta(hours=9))
UTC = timezone.utc

DAY0 = "20260824"
DAY_END = "20261121"
NDAYS = 90
MIN0 = int(datetime.strptime(DAY0, "%Y%m%d").replace(tzinfo=UTC).timestamp())   # 1분 격자 0
NMIN = NDAYS * 1440
TICK_STEP = 5                      # 후보 판단 격자(분)
NTICK = NMIN // TICK_STEP

# 사전 분리(UTC 일) — 11-09~11-21은 기존 개발 구간이라 최종 OOS에서 제외(RETRO)
SPLIT = {
    "DEV": ("20260824", "20261006"),
    "VAL": ("20261008", "20261023"),
    "OOS": ("20261025", "20261108"),
    "RETRO": ("20261109", "20261121"),
}
EMBARGO_DAYS = ["20261007", "20261024"]

GATE = {"min_price": 10.0, "min_tv60": 3_000_000.0, "min_fill60": 20, "hist_min": 1440}
H = 120                            # 최대 보유(분)
TP_LEVELS = (1, 2, 3)
SL_LEVELS = (1, 2)
COMBOS = [(1, 1), (2, 1), (3, 1), (2, 2), (3, 2)]

FEATURES = ["ret5", "ret15", "ret30", "ret60", "rng15", "rng30", "rng60", "rngz",
            "ltv15", "ltv60", "tvz24", "accel", "supdist30", "disthi60", "hl30",
            "ma15", "ma60", "fill60", "rs_pct60", "excess60", "corr60",
            "mkt_ret60", "mkt_vol60", "breadth5", "logprice", "hour_sin", "hour_cos",
            "cost_bps"]


def now_kst():
    return datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def _json_default(o):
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
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=_json_default),
                   encoding="utf-8")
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


def day_list():
    return [(datetime.strptime(DAY0, "%Y%m%d") + timedelta(days=i)).strftime("%Y%m%d")
            for i in range(NDAYS)]


def split_of(day: str) -> str:
    for k, (a, b) in SPLIT.items():
        if a <= day <= b:
            return k
    return "EMBARGO"


def load_costs():
    d = json.loads(COST_FILE.read_text(encoding="utf-8"))
    per = {x["mk"]: {"base_bps": float(x["trackA_base_bps"]),
                     "stress_bps": float(x["trackA_stress_bps"]),
                     "spread_bps": float(x.get("spread_used_bps") or 0.0),
                     "impact_bps": float(x.get("impact_obs_bps") or 0.0)}
           for x in d["cost_decomposition"]["per_symbol"]}
    return per, sha256_file(COST_FILE), d["cost_decomposition"]["mean"]


# ══════════════════════════════════════════════════════════ 공통 데이터
def bar_groups():
    """배치 파일별 (market, DataFrame) — 호출마다 1배치(≈25종목, 20MB)."""
    import polars as pl
    for fp in sorted(glob.glob(str(DATA / "bars" / "batch_*.parquet"))):
        yield fp, pl.read_parquet(fp)


def market_context(mks_order: list[str]):
    """5분 격자 시장 특징(수익률·상대강도·breadth·변동성)."""
    import polars as pl
    mi = pl.read_parquet(DATA / "market_index.parquet").sort("ts")
    idx_min = mi["idx"].to_numpy()
    r_min = mi["ret_mean"].to_numpy()
    tick_min = np.arange(0, NMIN, TICK_STEP)
    assert len(tick_min) == NTICK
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
        ret60 = close5 / np.roll(close5, 12, axis=1) - 1.0   # 12틱 = 60분
    ret60[:, :12] = np.nan
    # 시장 지수 60분 수익률(분 단위 idx 차)
    m60 = np.full(NTICK, np.nan)
    ok = tick_min >= 60
    m60[ok] = idx_min[tick_min[ok]] - idx_min[tick_min[ok] - 60]
    mvol = np.full(NTICK, np.nan)
    cs = np.concatenate([[0.0], np.cumsum(np.abs(r_min))])
    ok2 = tick_min >= 60
    mvol[ok2] = (cs[tick_min[ok2] + 1] - cs[tick_min[ok2] - 59]) / 60.0
    # 상대강도 백분위·breadth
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
    ctx = {"tick_min": tick_min, "ret60": ret60, "rs": rs, "m60": m60, "mvol": mvol,
           "breadth": breadth, "idx_min": idx_min, "r_min": r_min, "close5": close5}
    return ctx


# ══════════════════════════════════════════════════════════ prep
def symbol_table(mk: str, df, ctx: dict, slot: int, cost: dict):
    """한 종목: 후보(5분 격자) 특징·라벨. df는 종목 내 ts 오름차순."""
    warnings.filterwarnings("ignore", category=RuntimeWarning)
    ts = df["ts"].to_numpy().astype(np.int64)
    o = df["open"].to_numpy(); h = df["high"].to_numpy()
    l = df["low"].to_numpy(); c = df["close"].to_numpy()
    tv = df["acc_trade_price"].to_numpy()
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
    # forward-fill 종가(마지막 체결가)
    idx = np.where(has, np.arange(NMIN), -1)
    last = np.maximum.accumulate(idx)
    Cf = np.where(last >= 0, C[np.maximum(last, 0)], np.nan)
    hf = np.where(has, Hh, -np.inf)
    lf = np.where(has, Ll, np.inf)
    # 후보 격자
    tm = np.arange(GATE["hist_min"], NMIN - H - 2, TICK_STEP)
    elig = has[tm] & has[tm + 1] & np.isfinite(Cf[tm]) & (C[tm] >= GATE["min_price"])
    # 게이트 집계용
    def _wmax(arr, w, at):
        v = np.lib.stride_tricks.sliding_window_view(arr, w)
        out = np.full(len(at), np.nan)
        okw = at >= w - 1
        if okw.any():
            out[okw] = np.maximum.reduce(v[at[okw] - (w - 1)], axis=1)
        return out

    def _wmin(arr, w, at):
        v = np.lib.stride_tricks.sliding_window_view(arr, w)
        out = np.full(len(at), np.nan)
        okw = at >= w - 1
        if okw.any():
            out[okw] = np.minimum.reduce(v[at[okw] - (w - 1)], axis=1)
        return out

    cs_tv = np.concatenate([[0.0], np.cumsum(TV)])
    cs_has = np.concatenate([[0], np.cumsum(has.astype(np.int32))])
    tv60 = cs_tv[tm + 1] - cs_tv[tm + 1 - 60]
    fill60 = cs_has[tm + 1] - cs_has[tm + 1 - 60]
    elig &= (tv60 >= GATE["min_tv60"]) & (fill60 >= GATE["min_fill60"])
    at = tm[elig]
    if len(at) == 0:
        return None
    with np.errstate(invalid="ignore", divide="ignore"):
        F = {}
        F["ret5"] = Cf[at] / Cf[at - 5] - 1
        F["ret15"] = Cf[at] / Cf[at - 15] - 1
        F["ret30"] = Cf[at] / Cf[at - 30] - 1
        F["ret60"] = Cf[at] / Cf[at - 60] - 1
        mx15, mn15 = _wmax(hf, 15, at), _wmin(lf, 15, at)
        mx30, mn30 = _wmax(hf, 30, at), _wmin(lf, 30, at)
        mx60, mn60 = _wmax(hf, 60, at), _wmin(lf, 60, at)
        F["rng15"] = (mx15 - mn15) / Cf[at]
        F["rng30"] = (mx30 - mn30) / Cf[at]
        F["rng60"] = (mx60 - mn60) / Cf[at]
        F["ltv15"] = np.log10(1 + (cs_tv[at + 1] - cs_tv[at + 1 - 15]))
        F["ltv60"] = np.log10(1 + (cs_tv[at + 1] - cs_tv[at + 1 - 60]))
        tv24 = (cs_tv[at + 1] - cs_tv[at + 1 - 1440]) / 24.0
        F["tvz24"] = np.log10(1 + (cs_tv[at + 1] - cs_tv[at + 1 - 60])) - np.log10(1 + tv24)
        F["accel"] = ((cs_tv[at + 1] - cs_tv[at + 1 - 15])) / np.maximum(
            (cs_tv[at + 1] - cs_tv[at + 1 - 60]) / 4.0, 1e-9)
        F["supdist30"] = Cf[at] / mn30 - 1
        F["disthi60"] = Cf[at] / mx60 - 1
        F["hl30"] = (Cf[at] - mn30) / np.maximum(mx30 - mn30, 1e-12)
        F["fill60"] = (cs_has[at + 1] - cs_has[at + 1 - 60]) / 60.0
        # 이동평균(체결 있는 분만)
        csum = np.concatenate([[0.0], np.cumsum(np.where(has, C, 0.0))])
        nsum = np.concatenate([[0], np.cumsum(has.astype(np.int32))])
        for w, key in ((15, "ma15"), (60, "ma60")):
            s = csum[at + 1] - csum[at + 1 - w]
            n = np.maximum(nsum[at + 1] - nsum[at + 1 - w], 1)
            F[key] = Cf[at] / (s / n) - 1
        # 1분 수익률 상관(시장)
        r1 = np.zeros(NMIN)
        good = has.copy()
        good[1:] &= has[:-1]
        r1[1:] = np.where(good[1:], np.log(np.maximum(C[1:], 1e-12) / np.maximum(C[:-1], 1e-12)), 0.0)
        r1[~good] = 0.0
        mm = ctx["r_min"]
        w = 60
        s_r = np.concatenate([[0.0], np.cumsum(r1)])
        s_m = np.concatenate([[0.0], np.cumsum(mm)])
        s_rr = np.concatenate([[0.0], np.cumsum(r1 * r1)])
        s_mm = np.concatenate([[0.0], np.cumsum(mm * mm)])
        s_rm = np.concatenate([[0.0], np.cumsum(r1 * mm)])
        def _wc(s):
            return s[at + 1] - s[at + 1 - w]
        sr, sm, srr, smm, srm = _wc(s_r), _wc(s_m), _wc(s_rr), _wc(s_mm), _wc(s_rm)
        cov = srm - sr * sm / w
        vr = srr - sr * sr / w
        vm = smm - sm * sm / w
        F["corr60"] = cov / np.sqrt(np.maximum(vr * vm, 1e-18))
        # rngz: 24시간(288틱) 대비 rng15 z
        ticks = ctx["tick_min"]
        # 후보 시점의 24h rng15 평균/표준 — 5분 격자 전체 rng15를 먼저 만든다
        allt = ticks
        mx15a, mn15a = _wmax(hf, 15, allt), _wmin(lf, 15, allt)
        r15a = np.where(np.isfinite(mx15a) & np.isfinite(mn15a),
                        (mx15a - mn15a) / np.maximum(Cf[allt], 1e-12), np.nan)
        v = np.nan_to_num(r15a, nan=0.0)
        g = np.isfinite(r15a).astype(float)
        c1 = np.concatenate([[0.0], np.cumsum(v)])
        c2 = np.concatenate([[0.0], np.cumsum(v * v)])
        cg = np.concatenate([[0.0], np.cumsum(g)])
        pos_t = at // TICK_STEP
        lo = np.maximum(pos_t - 288, 0)
        n24 = np.maximum(cg[pos_t + 1] - cg[lo], 1)
        m24 = (c1[pos_t + 1] - c1[lo]) / n24
        var24 = np.maximum((c2[pos_t + 1] - c2[lo]) / n24 - m24 * m24, 1e-12)
        F["rngz"] = (r15a[pos_t] - m24) / np.sqrt(var24)
        F["rs_pct60"] = ctx["rs"][slot, pos_t]
        F["excess60"] = F["ret60"] - ctx["m60"][pos_t]
        F["mkt_ret60"] = ctx["m60"][pos_t]
        F["mkt_vol60"] = ctx["mvol"][pos_t]
        F["breadth5"] = ctx["breadth"][pos_t]
        F["logprice"] = np.log10(Cf[at])
        hod = (at % 1440) / 1440.0
        F["hour_sin"] = np.sin(2 * np.pi * hod)
        F["hour_cos"] = np.cos(2 * np.pi * hod)
        F["cost_bps"] = np.full(len(at), cost["base_bps"])
    # ── 라벨: 진입 = t+1분 시가, 창 = 진입분 포함 120분
    e = at + 1
    vH = np.lib.stride_tricks.sliding_window_view(hf, H)[e]
    vL = np.lib.stride_tricks.sliding_window_view(lf, H)[e]
    P0 = O[e]
    good = np.isfinite(P0) & (P0 > 0)
    with np.errstate(invalid="ignore", divide="ignore"):
        MFE = np.maximum.reduce(vH, axis=1) / P0 - 1
        MAE = np.minimum.reduce(vL, axis=1) / P0 - 1
        L = {}
        for hz in (15, 30, 60, 120):
            hm = np.maximum.reduce(vH[:, :hz], axis=1) / P0 - 1
            lm = np.minimum.reduce(vL[:, :hz], axis=1) / P0 - 1
            L[f"mfe{hz}"] = hm
            L[f"mae{hz}"] = lm
            L[f"r{hz}"] = Cf[at + hz] / P0 - 1
        tp_hit, sl_hit, tp_t, sl_t = {}, {}, {}, {}
        for tp in TP_LEVELS:
            tp_hit[tp] = vH >= (P0 * (1 + tp / 100.0))[:, None]
            tp_t[tp] = np.argmax(tp_hit[tp], axis=1).astype(np.int16)
            tp_t[tp][~tp_hit[tp].any(axis=1)] = -1
        for sl in SL_LEVELS:
            sl_hit[sl] = vL <= (P0 * (1 - sl / 100.0))[:, None]
            sl_t[sl] = np.argmax(sl_hit[sl], axis=1).astype(np.int16)
            sl_t[sl][~sl_hit[sl].any(axis=1)] = -1
        for tp in TP_LEVELS:
            L[f"t_tp{tp}"] = tp_t[tp]
        for sl in SL_LEVELS:
            L[f"t_sl{sl}"] = sl_t[sl]
        for tp, sl in COMBOS:
            a = tp_hit[tp].any(axis=1)
            b = sl_hit[sl].any(axis=1)
            first_tp = a & (~b | (tp_t[tp] < sl_t[sl]))
            first_sl = b & (~a | (sl_t[sl] <= tp_t[tp]))
            out = np.where(first_tp, tp / 100.0,
                           np.where(first_sl, -sl / 100.0, L["r120"]))
            L[f"o{tp}{sl}"] = out
            L[f"tpfirst{tp}{sl}"] = first_tp
        # 트레일링 1%·1.5% (진입 후 고점 대비, 초기 -1% 하한)
        peak = np.maximum.accumulate(np.concatenate([P0[:, None], vH], axis=1), axis=1)[:, :-1]
        for tr, key in ((0.01, "otrail1"), (0.015, "otrail15")):
            stop = np.maximum(P0[:, None] * 0.99, peak * (1 - tr))
            hit = vL <= stop
            hh = hit.any(axis=1)
            L[key] = np.where(hh, stop[np.arange(len(stop)), np.argmax(hit, axis=1)] / P0 - 1,
                              L["r120"])
        # 30분 고정 + 1% 손절
        hit30 = vL[:, :30] <= (P0 * 0.99)[:, None]
        L["osl30"] = np.where(hit30.any(axis=1), -0.01, L["r30"])
        # +5% 도달 시각(사건)
        hit5 = vH >= (P0 * 1.05)[:, None]
        L["t_tp5"] = np.argmax(hit5, axis=1).astype(np.int16)
        L["t_tp5"][~hit5.any(axis=1)] = -1
        L["event5"] = hit5.any(axis=1)
    cols = {"ts": MIN0 + at * 60, "slot": np.full(len(at), slot, np.int16),
            "entry_ts": MIN0 + e * 60, "entry_px": P0}
    for k in FEATURES:
        cols[k] = np.where(good, F[k], np.nan)
    for k, v in L.items():
        if v.dtype == bool:
            cols[k] = v.astype(np.int8)
        elif k.startswith(("mfe", "mae", "r", "o")):
            cols[k] = np.where(good, v, np.nan)
        else:
            cols[k] = v
    # 유효 행만
    keep = good & np.isfinite(cols["ret60"]) & np.isfinite(cols["rng15"])
    for k in cols:
        cols[k] = cols[k][keep]
    return cols


def stage_prep(verbose=True, max_batches=0):
    import polars as pl
    t0 = time.monotonic()
    OUT.mkdir(parents=True, exist_ok=True)
    CAND.mkdir(parents=True, exist_ok=True)
    cost, cost_sha, cost_mean = load_costs()
    mks = json.loads((DATA / "plan.json").read_text())["universe"]["current_krw_list"]
    mks = sorted(mks)
    ctx = market_context(mks)
    np.save(OUT / "mkt_ret60.npy", ctx["ret60"])
    np.save(OUT / "mkt_rs.npy", ctx["rs"])
    jsave(OUT / "ctx_meta.json", {"n_tick": NTICK, "tick_step": TICK_STEP,
                                  "m60_tail": [r4(x) for x in ctx["m60"][-5:]],
                                  "breadth_sum": float(ctx["breadth"].sum())})
    stats = {"symbols": 0, "rows": 0, "per_symbol": {}, "skips": 0}
    day_arr = np.array(day_list())
    bfiles = sorted(glob.glob(str(DATA / "bars" / "batch_*.parquet")))
    if max_batches:
        bfiles = bfiles[:max_batches]
    for bi, fp in enumerate(bfiles):
        outp = CAND / f"cand_{bi:02d}.parquet"
        if outp.exists():
            continue
        df = pl.read_parquet(fp)
        frames = []
        for sub in df.partition_by("market"):
            mk = sub["market"][0]
            slot = mks.index(mk)
            r = symbol_table(mk, sub.sort("ts"), ctx, slot, cost[mk])
            if r is None:
                stats["skips"] += 1
                continue
            n = len(r["ts"])
            if n == 0:
                stats["skips"] += 1
                continue
            r = dict(r)
            r["market"] = [mk] * n
            frames.append(pl.DataFrame(r))
            stats["symbols"] += 1
            stats["rows"] += n
            stats["per_symbol"][mk] = {"cand": n, "bars": int(len(sub)),
                                       "base_bps": cost[mk]["base_bps"]}
        if frames:
            pl.concat(frames, how="diagonal_relaxed").write_parquet(outp, compression="zstd")
        if verbose:
            print(json.dumps({"batch": bi, "symbols": stats["symbols"], "rows": stats["rows"],
                              "elapsed_s": round(time.monotonic() - t0, 1)}, ensure_ascii=False),
                  flush=True)
    jsave(OUT / "prep_stats.json", {**stats, "cost_sha256": cost_sha, "cost_mean": cost_mean,
                                    "gate": GATE, "features": FEATURES, "built_kst": now_kst(),
                                    "elapsed_s": round(time.monotonic() - t0, 1)})
    if verbose:
        print(json.dumps({"stage": "prep", "rows": stats["rows"], "symbols": stats["symbols"],
                          "elapsed_s": round(time.monotonic() - t0, 1)}))
    return stats

# ══════════════════════════════════════════════════════════ 공통 로더
def day_index_of(ts: np.ndarray) -> np.ndarray:
    return ((ts - MIN0) // 86400).astype(np.int16)


def split_masks(day_idx: np.ndarray) -> dict:
    days = day_list()
    out = {}
    for k, (a, b) in SPLIT.items():
        ia = days.index(a); ib = days.index(b)
        out[k] = (day_idx >= ia) & (day_idx <= ib)
    out["EMBARGO"] = ~(out["DEV"] | out["VAL"] | out["OOS"] | out["RETRO"])
    return out


def load_cand(cols: list[str] | None = None):
    import polars as pl
    lf = pl.scan_parquet(str(CAND / "*.parquet"))
    if cols:
        lf = lf.select(cols)
    return lf.collect()


def boot_ci(x: np.ndarray, groups: np.ndarray, n_boot=2000, seed=64):
    rng = np.random.default_rng(seed)
    ug = np.unique(groups)
    idx = {g: np.where(groups == g)[0] for g in ug}
    means = []
    for _ in range(n_boot):
        pick = rng.choice(ug, size=len(ug), replace=True)
        vals = np.concatenate([x[idx[g]] for g in pick])
        if len(vals):
            means.append(float(np.nanmean(vals)))
    if not means:
        return [None, None]
    return [r4(np.percentile(means, 2.5)), r4(np.percentile(means, 97.5))]


def auc_score(y: np.ndarray, p: np.ndarray):
    from sklearn.metrics import roc_auc_score
    y = np.asarray(y).astype(int)
    if y.min() == y.max():
        return None
    return float(roc_auc_score(y, p))


def qtab(x, ps=(5, 10, 25, 50, 75, 90, 95)):
    x = np.asarray(x, dtype=float)
    x = x[np.isfinite(x)]
    if len(x) == 0:
        return None
    return {f"p{p}": r4(np.percentile(x, p)) for p in ps}


# ══════════════════════════════════════════════════════════ model
def stage_model(verbose=True):
    t0 = time.monotonic()
    import polars as pl
    import gc
    from sklearn.linear_model import LogisticRegression
    import lightgbm as lgb
    keys = ("o11", "o21", "o31", "o22", "o32", "otrail1", "otrail15", "osl30",
            "r15", "r30", "r60", "r120", "event5", "tpfirst11", "tpfirst21", "tpfirst31",
            "tpfirst22", "tpfirst32", "mfe15", "mae15", "mfe30", "mae30", "mfe60",
            "mae60", "mfe120", "mae120", "t_tp5", "t_tp1", "t_tp2", "t_tp3", "t_sl1", "t_sl2")
    lf = pl.scan_parquet(str(CAND / "*.parquet")).select(
        [pl.col("ts").cast(pl.Int64), pl.col("slot").cast(pl.Int16)]
        + [pl.col(f).cast(pl.Float32) for f in FEATURES]
        + [pl.col(k).cast(pl.Float32) for k in keys]
        + [pl.col("market")])
    df = lf.collect()
    ts = df["ts"].to_numpy()
    slot_arr = df["slot"].to_numpy()
    market_arr = df["market"].to_numpy()
    ltv60 = df["ltv60"].to_numpy()  # FEATURES에 포함
    day = day_index_of(ts)
    masks = split_masks(day)
    cost = df["cost_bps"].to_numpy().astype(np.float32)
    Y = {k: df[k].to_numpy().astype(np.float32) for k in keys}
    X = np.column_stack([df[f].to_numpy().astype(np.float32) for f in FEATURES])
    del df
    gc.collect()
    n = len(ts)
    split_n = {k: int(m.sum()) for k, m in masks.items()}

    def combo_table(mask):
        out = {}
        for tp, sl in COMBOS:
            o = Y[f"o{tp}{sl}"][mask]
            tf = Y[f"tpfirst{tp}{sl}"][mask] > 0.5
            gross = o * 100.0
            net_b = gross - cost[mask] / 100.0
            net_s = gross - (cost[mask] + (cost[mask] - 10.0) * (math.sqrt(2) - 1)) / 100.0
            sl_first = np.abs(o + sl / 100.0) < 1e-6
            neither = ~tf & ~sl_first
            out[f"TP{tp}/SL{sl}"] = {
                "n": int(mask.sum()), "p_tp_first": r4(tf.mean()),
                "p_sl_first": r4(sl_first.mean()), "p_neither_120": r4(neither.mean()),
                "gross_mean_pct": r4(gross.mean()), "net_base_mean_pct": r4(net_b.mean()),
                "net_stress_mean_pct": r4(net_s.mean()),
                "net_base_median_pct": r4(np.median(net_b)),
                "win_rate_net_base": r4((net_b > 0).mean())}
        return out

    tpsl = {k: combo_table(m) for k, m in masks.items() if k in ("DEV", "VAL", "OOS", "RETRO")}
    mO = masks["OOS"]

    def qq(a):
        a = a[np.isfinite(a)]
        return qtab(a, (10, 25, 50, 75, 90))

    horizon = {k: {"q": qtab(Y[k][mO], (10, 25, 50, 75, 90)),
                   "mean": r4(np.nanmean(Y[k][mO]))}
               for k in ("mfe15", "mae15", "mfe30", "mae30", "mfe60", "mae60",
                         "mfe120", "mae120", "r15", "r30", "r60", "r120")}
    horizon["event5_rate"] = r4(Y["event5"][mO].mean())
    for k in ("t_tp5", "t_tp1", "t_tp2", "t_tp3", "t_sl1"):
        horizon[f"time_to_{k[2:]}_min"] = qq(Y[k][mO][Y[k][mO] >= 0])

    net21 = Y["o21"] * 100.0 - cost / 100.0
    net30 = Y["r30"] * 100.0 - cost / 100.0
    net21s = Y["o21"] * 100.0 - (cost + (cost - 10.0) * (math.sqrt(2) - 1)) / 100.0
    labels = {"event5": (Y["event5"] > 0.5).astype(np.int8),
              "profit_tp2sl1_base": (net21 > 0).astype(np.int8),
              "profit_tp2sl1_stress": (net21s > 0).astype(np.int8),
              "win30_base": (net30 > 0).astype(np.int8),
              "bigwin_tp2sl1_1pct": (net21 >= 1.0).astype(np.int8)}
    Yk = {k: Y[k] for k in ("event5", "o21", "r30", "tpfirst21")}
    del Y
    gc.collect()

    feat_idx = [i for i, f in enumerate(FEATURES) if f != "cost_bps"]
    feats_used = [FEATURES[i] for i in feat_idx]
    mD = masks["DEV"]
    mu = X[mD][:, feat_idx].mean(axis=0).astype(np.float32)
    sd = X[mD][:, feat_idx].std(axis=0).astype(np.float32)
    sd[sd == 0] = 1.0
    Xs = np.empty((n, len(feat_idx)), dtype=np.float32)
    chunk = 200_000
    for a in range(0, n, chunk):
        b = min(a + chunk, n)
        Xs[a:b] = (X[a:b][:, feat_idx] - mu) / sd
    del X
    gc.collect()
    XD = Xs[mD]

    def calib(y, p, nbin=10):
        qs = np.quantile(p, np.linspace(0, 1, nbin + 1))
        qs[0], qs[-1] = -1, 2
        bins = np.clip(np.digitize(p, qs) - 1, 0, nbin - 1)
        out = []
        for b in range(nbin):
            mm = bins == b
            if mm.sum() == 0:
                continue
            out.append({"bin": b, "n": int(mm.sum()), "pred": r4(p[mm].mean()),
                        "obs": r4(y[mm].mean())})
        return out

    eval_tbl, oos_pred, imp = {}, {}, {}
    for lname, y in labels.items():
        lr = LogisticRegression(C=0.5, max_iter=300, n_jobs=1)
        lr.fit(XD, y[mD])
        gb = lgb.LGBMClassifier(n_estimators=200, learning_rate=0.05, num_leaves=31,
                                min_child_samples=300, subsample=0.8, colsample_bytree=0.8,
                                n_jobs=2, random_state=64, verbose=-1)
        gb.fit(XD, y[mD])
        eval_tbl[lname] = {}
        for mk in ("VAL", "OOS"):
            m = masks[mk]
            p_lr = lr.predict_proba(Xs[m])[:, 1]
            p_gb = gb.predict_proba(Xs[m])[:, 1]
            eval_tbl[lname][mk] = {
                "n": int(m.sum()), "base_rate": r4(y[m].mean()),
                "auc_lr": r4(auc_score(y[m], p_lr)), "auc_gb": r4(auc_score(y[m], p_gb)),
                "brier_gb": r4(np.mean((p_gb - y[m]) ** 2)), "calib_gb": calib(y[m], p_gb)}
            if mk == "OOS" and lname in ("event5", "profit_tp2sl1_base"):
                oos_pred[lname] = p_gb
            del p_lr, p_gb
        # DEV 지표(재현용, 예측 저장 안 함)
        p_dev = gb.predict_proba(XD)[:, 1]
        eval_tbl[lname]["DEV"] = {"n": int(mD.sum()), "base_rate": r4(y[mD].mean()),
                                  "auc_gb": r4(auc_score(y[mD], p_dev)),
                                  "brier_gb": r4(np.mean((p_dev - y[mD]) ** 2))}
        del p_dev
        imp[lname] = sorted(zip(feats_used, gb.feature_importances_), key=lambda x: -x[1])[:12]
        gc.collect()
    econ = {}
    oos_idx = np.where(mO)[0]
    for lname, p in oos_pred.items():
        for q in (0.05, 0.10, 0.20):
            thr = np.quantile(p, 1 - q)
            sel = oos_idx[p >= thr]
            econ[f"{lname}_top{int(q * 100)}"] = {
                "n": int(len(sel)), "p21_net_base_mean": r4(net21[sel].mean()),
                "p21_net_base_median": r4(np.median(net21[sel])),
                "win30_base_mean": r4(net30[sel].mean()),
                "event_rate": r4(Yk["event5"][sel].mean()),
                "tp21_first": r4(Yk["tpfirst21"][sel].mean()),
                "ci_day": boot_ci(net21[sel], day[sel])}
        econ[f"{lname}_all_oos"] = {"n": int(mO.sum()), "p21_net_base_mean": r4(net21[mO].mean()),
                                    "ci_day": boot_ci(net21[mO], day[mO])}
    # 비용 분위·종목 분산 (OOS): 비용이 낮으면 살아나는가?
    def quint(arr, net, net2):
        qs = np.nanquantile(arr, [0, .2, .4, .6, .8, 1.0])
        out = []
        for i in range(5):
            m = (arr >= qs[i]) & ((arr <= qs[i + 1]) if i == 4 else (arr < qs[i + 1]))
            if m.sum() == 0:
                continue
            out.append({"q": i, "lo": r4(qs[i]), "hi": r4(qs[i + 1]), "n": int(m.sum()),
                        "net30_mean": r4(net[m].mean()), "net21_mean": r4(net2[m].mean()),
                        "win30": r4((net[m] > 0).mean())})
        return out
    by_cost = quint(cost[mO], net30[mO], net21[mO])
    mkt = market_arr[mO]; n30 = net30[mO]
    tot = {}
    for s_, v in zip(mkt, n30):
        a = tot.setdefault(s_, [0.0, 0])
        a[0] += v; a[1] += 1
    means = sorted([(k, v[0] / v[1], v[1]) for k, v in tot.items() if v[1] >= 200],
                   key=lambda x: -x[1])
    symdisp = {"n_symbols_n200": len(means), "n_positive": int(sum(1 for x in means if x[1] > 0)),
               "best": [{"market": k, "net30_mean": r4(m), "n": n} for k, m, n in means[:5]],
               "worst": [{"market": k, "net30_mean": r4(m), "n": n} for k, m, n in means[-3:]]}
    uni = {}
    for j, f in enumerate(feats_used):
        uni[f] = {"auc_event5": r4(auc_score(labels["event5"][mO], Xs[mO, j])),
                  "auc_profit21": r4(auc_score(labels["profit_tp2sl1_base"][mO], Xs[mO, j]))}

    def success_split(mask):
        out = {}
        for ctx_name, ctx_m in (("event", mask & (Yk["event5"] > 0.5)),
                                ("nonevent", mask & (Yk["event5"] <= 0.5))):
            s = net21[ctx_m] > 0
            if s.sum() < 30 or (~s).sum() < 30:
                out[ctx_name] = {"n": int(ctx_m.sum()), "note": "표본 부족"}
                continue
            Xc = Xs[ctx_m]
            aucs = {}
            for j, f in enumerate(feats_used):
                a = auc_score(s, Xc[:, j])
                if a is not None:
                    aucs[f] = r4(a)
            out[ctx_name] = {"n_success": int(s.sum()), "n_fail": int((~s).sum()),
                             "success_rate": r4(s.mean()),
                             "top_auc": sorted(aucs.items(), key=lambda x: -abs(x[1] - 0.5))[:6]}
        return out
    success = {mk: success_split(masks[mk]) for mk in ("VAL", "OOS")}
    pair = {}
    for mk in ("VAL", "OOS"):
        m = masks[mk]
        t = ts[m]; s = net21[m] > 0; ev = Yk["event5"][m] > 0.5
        order = np.argsort(t, kind="mergesort")
        t_s, s_s, ev_s, X_s = t[order], s[order], ev[order], Xs[m][order]
        lo = np.searchsorted(t_s, t_s, side="left"); hi = np.searchsorted(t_s, t_s, side="right")
        out_mk = {}
        for ctx, cond in (("all", np.ones(len(t_s), bool)), ("event", ev_s), ("nonevent", ~ev_s)):
            diffs = np.zeros(len(feats_used)); npairs = 0
            for a, b in zip(lo, hi):
                if b - a < 2:
                    continue
                cc = cond[a:b]
                if cc.sum() < 2:
                    continue
                ss = s_s[a:b] & cc
                if ss.sum() == 0 or (cc & ~s_s[a:b]).sum() == 0:
                    continue
                diffs += X_s[a:b][ss].mean(axis=0) - X_s[a:b][cc & ~s_s[a:b]].mean(axis=0)
                npairs += 1
            out_mk[ctx] = {"n_pairs_same_tick": int(npairs),
                           "diff_success_minus_fail": ({f: r4(v) for f, v in zip(feats_used, diffs / max(npairs, 1))}
                                                       if npairs else {})}
        pair[mk] = out_mk
    out = {"stage": "model", "built_kst": now_kst(),
           "elapsed_s": round(time.monotonic() - t0, 1), "rows": n,
           "split_rows": split_n, "features_used": feats_used, "tpsl": tpsl,
           "horizon_oos": horizon, "labels_eval": eval_tbl, "economics": econ,
           "importance_profit": imp["profit_tp2sl1_base"],
           "importance_event": imp["event5"],
           "univariate_oos": uni, "success_preentry": success, "matched_pairs": pair,
           "cost_quintile_oos": by_cost, "symbol_dispersion_oos": symdisp}
    jsave(OUT / "model.json", out)
    np.savez_compressed(OUT / "pred_oos.npz", ts=ts[mO], slot=slot_arr[mO],
                        p_event=oos_pred["event5"], p_profit=oos_pred["profit_tp2sl1_base"],
                        net21=net21[mO], net30=net30[mO], event5=Yk["event5"][mO],
                        o21=Yk["o21"][mO], cost=cost[mO])
    if verbose:
        print(json.dumps({"stage": "model", "rows": n, "split": split_n,
                          "auc_oos": {k: v["OOS"]["auc_gb"] for k, v in eval_tbl.items()},
                          "elapsed_s": out["elapsed_s"]}, ensure_ascii=False))
    return out


# ══════════════════════════════════════════════════════════ episodes (선행시간 vs 가격도달)
def build_symbol_episodes(mk: str, df, slot):
    """+5% 이동(30/60/120분) 에피소드. A = 이동 시작 시각, end = 완성 시각."""
    ts = df["ts"].to_numpy().astype(np.int64)
    c = df["close"].to_numpy()
    mi = ((ts - MIN0) // 60).astype(np.int64)
    ok = (mi >= 0) & (mi < NMIN)
    mi, c = mi[ok], c[ok]
    has = np.zeros(NMIN, dtype=bool); has[mi] = True
    C = np.full(NMIN, np.nan); C[mi] = c
    idx = np.where(has, np.arange(NMIN), -1)
    last = np.maximum.accumulate(idx)
    Cf = np.where(last >= 0, C[np.maximum(last, 0)], np.nan)
    evs = []
    for h in (30, 60, 120):
        t = np.arange(h, NMIN)
        good = has[t] & has[t - h]
        with np.errstate(invalid="ignore", divide="ignore"):
            r = Cf[t] / Cf[t - h] - 1
        hit = good & np.isfinite(r) & (r >= 0.05)
        ts_hit = t[hit]
        prev = -10 ** 9
        for x in ts_hit:
            if x - prev > h:
                evs.append({"S": int(x - h), "E": int(x), "h": {int(h)}})
                prev = int(x)
            else:
                evs[-1]["E"] = int(x); evs[-1]["h"].add(int(h))
    evs.sort(key=lambda e: (e["S"], e["E"]))
    merged = []
    for e in evs:
        if merged and e["S"] <= merged[-1]["E"]:
            merged[-1]["E"] = max(merged[-1]["E"], e["E"])
            merged[-1]["h"] |= e["h"]
        else:
            merged.append({"S": e["S"], "E": e["E"], "h": set(e["h"])})
    return [{"market": mk, "slot": slot, "A_ts": MIN0 + m["S"] * 60,
             "end_ts": MIN0 + m["E"] * 60, "types": sorted(m["h"])} for m in merged]


def stage_episodes(verbose=True):
    import polars as pl
    t0 = time.monotonic()
    cols = ["ts", "slot", "market", "entry_ts", "t_tp5", "t_tp1", "t_tp2", "mfe120", "mae120", "event5",
            "ret15", "rngz", "supdist30", "ma15", "rs_pct60", "tvz24", "rng60",
            "cost_bps", "o21"]
    df = load_cand(cols)
    ts = df["ts"].to_numpy(); slot = df["slot"].to_numpy()
    by_slot = {}
    for s in np.unique(slot):
        m = slot == s
        order = np.argsort(ts[m], kind="mergesort")
        by_slot[int(s)] = tuple(arr[m][order] for arr in (
            ts, df["entry_ts"].to_numpy(), df["t_tp5"].to_numpy(), df["t_tp1"].to_numpy(),
            df["t_tp2"].to_numpy(),
            df["mfe120"].to_numpy(), df["mae120"].to_numpy(), df["ret15"].to_numpy(),
            df["rngz"].to_numpy(), df["supdist30"].to_numpy(), df["ma15"].to_numpy(),
            df["rs_pct60"].to_numpy(), df["tvz24"].to_numpy(), df["rng60"].to_numpy(),
            df["cost_bps"].to_numpy(), df["o21"].to_numpy()))
    mks = json.loads((DATA / "plan.json").read_text())["universe"]["current_krw_list"]
    mslot = {m: i for i, m in enumerate(sorted(mks))}
    eps = []
    for fp in sorted(glob.glob(str(DATA / "bars" / "batch_*.parquet"))):
        bdf = pl.read_parquet(fp, columns=["market", "ts", "close"])
        for sub in bdf.partition_by("market"):
            mk = sub["market"][0]
            eps.extend(build_symbol_episodes(mk, sub.sort("ts"), mslot[mk]))
    rec = []
    for e in eps:
        a = by_slot.get(e["slot"])
        if a is None:
            continue
        (tsa, ents, ttp5, ttp1, ttp2, mfe, mae, r15, rngz, supd, ma15, rsp, tvz, rng60,
         cost, o21) = a
        lo = np.searchsorted(tsa, e["A_ts"] - 120 * 60)
        hi = np.searchsorted(tsa, e["A_ts"] - 300)
        base = {k: e[k] for k in ("market", "A_ts", "end_ts", "types")}
        if hi <= lo:
            rec.append({**base, "candidate": False})
            continue
        rec.append({**base, "candidate": True, "n_cand_window": int(hi - lo)})
        # 임의 후보(가장 이른 것) — '아무 때나 잡아도 선행처럼 보인다'는 대조
        j0 = lo
        # 신호별 첫 발생
        for tag in ("any", "s1", "s2", "s3"):
            j = None
            for jj in range(lo, hi):
                if tag == "any":
                    j = jj; break
                if tag == "s1" and (supd[jj] <= 0.005) and (ma15[jj] > 0) and (rsp[jj] >= 0.8):
                    j = jj; break
                if tag == "s2" and rngz[jj] >= 1.0:
                    j = jj; break
                if tag == "s3" and (rngz[jj] <= -0.5) and (tvz[jj] >= 0.176):
                    j = jj; break
            if j is None:
                rec[-1][f"{tag}"] = None
                continue
            tt = int(ttp5[j]); t1 = int(ttp1[j]); t2 = int(ttp2[j])
            rec[-1][tag] = {
                "lead_min": r4((e["A_ts"] - tsa[j]) / 60.0),
                "entry_ts": int(ents[j]),
                "t_tp5_min": tt if tt >= 0 else None,
                "t_tp1_min": t1 if t1 >= 0 else None,
                "t_tp2_min": t2 if t2 >= 0 else None,
                "tp5_before_A": bool(tt >= 0 and ents[j] + tt * 60 <= e["A_ts"]),
                "tp5_after_A_min": (r4((ents[j] + tt * 60 - e["A_ts"]) / 60.0)
                                    if tt >= 0 and ents[j] + tt * 60 > e["A_ts"] else None),
                "mfe120": r4(mfe[j]), "mae120": r4(mae[j]), "rng60": r4(rng60[j]),
                "rngz": r4(rngz[j]), "cost_bps": r4(cost[j]),
                "o21_net_base": r4(o21[j] * 100 - cost[j] / 100.0)}
    cand = [r for r in rec if r.get("candidate")]
    def agg(tag):
        items = [r[tag] for r in cand if r.get(tag)]
        if not items:
            return {"n": 0}
        def qv(key):
            v = np.array([x[key] for x in items if x.get(key) is not None], dtype=float)
            return qtab(v, (10, 25, 50, 75, 90)) if len(v) else None
        return {"n": len(items), "rate_of_episodes": r4(len(items) / max(len(cand), 1)),
                "lead_min": qv("lead_min"), "time_to_tp5_min": qv("t_tp5_min"),
                "time_to_tp1_min": qv("t_tp1_min"), "time_to_tp2_min": qv("t_tp2_min"),
                "tp5_before_A_rate": r4(np.mean([x["tp5_before_A"] for x in items])),
                "tp5_after_A_min": qv("tp5_after_A_min"),
                "mfe120": qv("mfe120"), "mae120": qv("mae120"),
                "o21_net_base_mean": r4(np.mean([x["o21_net_base"] for x in items]))}
    signals = {tag: agg(tag) for tag in ("any", "s1", "s2", "s3")}
    out = {"stage": "episodes", "built_kst": now_kst(),
           "elapsed_s": round(time.monotonic() - t0, 1),
           "n_episodes": len(rec), "n_with_candidate": len(cand),
           "n_by_type": {str(h): int(sum(1 for r in rec if h in r["types"])) for h in (30, 60, 120)},
           "signals": signals,
           "definition": {"A": "+5% 이동(30/60/120분) 시작 시각", "lead": "신호 발생 t → A까지(분)",
                          "time_to_tp5": "신호 진입(다음 분 시가) → +5% 고가 도달(분)",
                          "tp5_before_A": "진입 후 +5%가 A 이전에 먼저 닿았는가"}}
    jsave(OUT / "episodes.json", out)
    jsave(OUT / "episodes_detail.json", {"n": len(rec), "items": rec[:5000]})
    if verbose:
        print(json.dumps({k: out[k] for k in ("n_episodes", "n_with_candidate", "signals")},
                         ensure_ascii=False))
    return out


# ══════════════════════════════════════════════════════════ strategies (P1-3)
SIGNALS = {
    "S0_all": "게이트 통과 전체(기준선)",
    "S1_structure": "supdist30≤0.5% & ma15>0 & rs_pct60≥0.8 (구조)",
    "S2_volexp": "rngz≥1.0 (변동성 확대)",
    "S3_compress": "rngz≤−0.5 & tvz24≥0.176 (압축+활성)",
    "S4_lowvol": "시장 저변동 국면(60분 시장변동성 하위 20%)",
    "S5_volexp_lowvol": "S2 ∩ S4",
}
STRATS = ["no_trade", "fixed30", "fixed60", "fixed120", "tp1sl1", "tp2sl1", "tp3sl1",
          "tp2sl2", "trail1", "trail15", "sl1_30", "obs15_fixed30", "obs15_tp2sl1"]


def _strategy_returns(Y, mask, base_bps, stress_bps, obs_map, col):
    """전략별 gross 수익(소수). obs_map: (slot,ts) → obs 행 인덱스(없으면 -1)."""
    n = int(mask.sum())
    g = {k: np.full(n, np.nan) for k in STRATS}
    g["no_trade"][:] = 0.0
    g["fixed30"] = Y["r30"][mask]
    g["fixed60"] = Y["r60"][mask]
    g["fixed120"] = Y["r120"][mask]
    g["tp1sl1"] = Y["o11"][mask]
    g["tp2sl1"] = Y["o21"][mask]
    g["tp3sl1"] = Y["o31"][mask]
    g["tp2sl2"] = Y["o22"][mask]
    g["trail1"] = Y["otrail1"][mask]
    g["trail15"] = Y["otrail15"][mask]
    g["sl1_30"] = Y["osl30"][mask]
    # 관찰 후 매수: t에서 15분 관찰(mae15>-1%) 후 t+15에서 ret15>0이면 t+16 시가 매수
    idx = np.where(mask)[0]
    obs = obs_map[idx]
    ok = (obs >= 0) & (Y["mae15"][idx] > -0.01) & (Y["ret15"][obs] > 0)
    o_f30 = np.full(n, np.nan); o_p21 = np.full(n, np.nan)
    o_f30[ok] = Y["r30"][obs[ok]]
    o_p21[ok] = Y["o21"][obs[ok]]
    g["obs15_fixed30"] = o_f30
    g["obs15_tp2sl1"] = o_p21
    return g


def _stats(x, day, cost_bps, idx):
    m = np.isfinite(x)
    x = x[m]
    idx = idx[m]
    if len(x) == 0:
        return {"n": 0}
    cb = cost_bps[idx]
    net_b = x * 100 - cb / 100.0
    net_s = x * 100 - (cb + (cb - 10.0) * (math.sqrt(2) - 1)) / 100.0
    return {"n": int(len(x)), "gross_mean_pct": r4(x.mean() * 100),
            "net_base_mean_pct": r4(net_b.mean()), "net_base_median_pct": r4(np.median(net_b)),
            "net_stress_mean_pct": r4(net_s.mean()),
            "win_rate_base": r4((net_b > 0).mean()),
            "sum_base_pct": r4(net_b.sum()),
            "ci_day_base": boot_ci(net_b, day[idx])}


def _sens(x, day, market, cost_bps, idx):
    """민감도: 최고 1·3건 제외, 상위 수익 종목 제외, 거래일 제외, 체결 +10/20bp."""
    m = np.isfinite(x)
    x = x[m]; idx = idx[m]
    d = day[idx]; mk = market[idx]; cb = cost_bps[idx]
    net = x * 100 - cb / 100.0
    out = {"n": int(len(net))}
    if len(net) == 0:
        return out
    order = np.argsort(-net)
    out["mean"] = r4(net.mean())
    out["ex_best1"] = r4(np.delete(net, order[0]).mean()) if len(net) > 1 else None
    out["ex_best3"] = r4(np.delete(net, order[:3]).mean()) if len(net) > 3 else None
    tot = {}
    for s, v in zip(mk, net):
        tot[s] = tot.get(s, 0.0) + v
    top3 = {s for s, _ in sorted(tot.items(), key=lambda kv: -kv[1])[:3]}
    keep = np.array([s not in top3 for s in mk])
    out["ex_top3_symbols"] = r4(net[keep].mean()) if keep.any() else None
    top10 = {s for s, _ in sorted(tot.items(), key=lambda kv: -kv[1])[:10]}
    keep10 = np.array([s not in top10 for s in mk])
    out["ex_top10_symbols"] = r4(net[keep10].mean()) if keep10.any() else None
    days = np.unique(d)
    lodo = [float(net[d != dd].mean()) for dd in days if (d != dd).any()]
    out["lodo_min"] = r4(min(lodo)); out["lodo_max"] = r4(max(lodo))
    out["fill10bp"] = r4(net.mean() - 0.10); out["fill20bp"] = r4(net.mean() - 0.20)
    return out


def stage_strategies(verbose=True):
    t0 = time.monotonic()
    cols = ["ts", "slot", "market", "cost_bps", "mae15", "ret15", "rngz", "supdist30",
            "ma15", "rs_pct60", "tvz24", "mkt_vol60"] + [
            "r30", "r60", "r120", "o11", "o21", "o31", "o22", "o32", "otrail1",
            "otrail15", "osl30"]
    df = load_cand(cols)
    ts = df["ts"].to_numpy(); slot = df["slot"].to_numpy()
    day = day_index_of(ts)
    masks = split_masks(day)
    market = df["market"].to_numpy()
    cost = df["cost_bps"].to_numpy().astype(np.float32)
    Y = {k: df[k].to_numpy().astype(np.float32) for k in
         ("r30", "r60", "r120", "o11", "o21", "o31", "o22", "otrail1", "otrail15",
          "osl30", "mae15", "ret15")}
    F = {k: df[k].to_numpy() for k in ("rngz", "supdist30", "ma15", "rs_pct60", "tvz24",
                                       "mkt_vol60")}
    # 관찰 후 매수용 (slot, ts) → 행
    key = slot.astype(np.int64) * 10 ** 12 + (ts // 60)
    order = np.argsort(key)
    key_s = key[order]
    def lookup(sl, t):
        q = sl.astype(np.int64) * 10 ** 12 + (t // 60)
        pos = np.searchsorted(key_s, q)
        out = np.full(len(q), -1)
        ok = (pos < len(key_s)) & (key_s[np.minimum(pos, len(key_s) - 1)] == q)
        out[ok] = order[pos[ok]]
        return out
    splits = {k: masks[k] for k in ("OOS", "VAL", "RETRO")}
    res = {"stage": "strategies", "built_kst": now_kst(),
           "signals": SIGNALS, "strategies": STRATS,
           "splits": {k: int(v.sum()) for k, v in splits.items()},
           "results": {}, "sensitivity": {}, "cooldown_min": 120}
    for sp, msk in splits.items():
        res["results"][sp] = {}
        # 시장 저변동 국면: 해당 구간 mkt_vol60 하위 20%
        mv = F["mkt_vol60"][msk]
        q20 = float(np.nanquantile(mv, 0.2)) if np.isfinite(mv).any() else None
        sigs = {
            "S0_all": np.ones(msk.sum(), dtype=bool),
            "S1_structure": (F["supdist30"][msk] <= 0.005) & (F["ma15"][msk] > 0)
                            & (F["rs_pct60"][msk] >= 0.8),
            "S2_volexp": F["rngz"][msk] >= 1.0,
            "S3_compress": (F["rngz"][msk] <= -0.5) & (F["tvz24"][msk] >= 0.176),
            "S4_lowvol": (F["mkt_vol60"][msk] <= q20) if q20 is not None else np.zeros(msk.sum(), bool),
        }
        sigs["S5_volexp_lowvol"] = sigs["S2_volexp"] & sigs["S4_lowvol"]
        idx_all = np.where(msk)[0]
        obs_all = lookup(slot[idx_all], ts[idx_all] + 900)
        obs_map = np.full(len(ts), -1, dtype=np.int64)
        obs_map[idx_all] = obs_all
        for sname, sbool in sigs.items():
            idx = idx_all[sbool]
            if len(idx) == 0:
                continue
            # 120분 쿨다운(종목 내 중복 진입 제거)
            o = np.lexsort((ts[idx], slot[idx]))
            keep = []
            last = {}
            for j in idx[o]:
                s = int(slot[j]); t = int(ts[j])
                if s in last and t - last[s] < 7200:
                    continue
                keep.append(j); last[s] = t
            keep = np.array(keep)
            mask_k = np.zeros(len(ts), dtype=bool); mask_k[keep] = True
            g = _strategy_returns(Y, mask_k, cost, cost, obs_map, None)
            res["results"][sp][sname] = {}
            for st in STRATS:
                if st == "no_trade":
                    res["results"][sp][sname][st] = {
                        "n": int(len(keep)), "gross_mean_pct": 0.0, "net_base_mean_pct": 0.0,
                        "net_base_median_pct": 0.0, "net_stress_mean_pct": 0.0,
                        "win_rate_base": 0.0, "sum_base_pct": 0.0, "ci_day_base": [0.0, 0.0]}
                else:
                    res["results"][sp][sname][st] = _stats(g[st], day, cost, keep)
            if sp == "OOS":
                res["sensitivity"][sname] = {st: _sens(g[st], day, market, cost, keep)
                                             for st in ("fixed30", "tp2sl1", "trail1",
                                                        "sl1_30", "obs15_tp2sl1")}
            if verbose:
                print(json.dumps({"split": sp, "signal": sname, "n": int(len(keep)),
                                  "fixed30": res["results"][sp][sname]["fixed30"].get("net_base_mean_pct"),
                                  "tp2sl1": res["results"][sp][sname]["tp2sl1"].get("net_base_mean_pct"),
                                  "trail1": res["results"][sp][sname]["trail1"].get("net_base_mean_pct")},
                                 ensure_ascii=False), flush=True)
        res["results"][sp]["_lowvol_threshold"] = r4(q20)
    jsave(OUT / "strategies.json", res)
    if verbose:
        print(json.dumps({"stage": "strategies", "elapsed_s": round(time.monotonic() - t0, 1)},
                         ensure_ascii=False))
    return res


# ══════════════════════════════════════════════════════════ bundle (요약·보고서·텔레그램)
def _f(x, d=2, sign=True):
    if x is None:
        return "—"
    try:
        return (f"%+.{d}f" % float(x)) if sign else (f"%.{d}f" % float(x))
    except Exception:
        return str(x)


def _pct(x, d=2):
    return _f(x, d, True) + "%"


def send_telegram(text: str) -> bool:
    cfg = {}
    try:
        cfg = json.loads(TG_CFG.read_text(encoding="utf-8"))
    except Exception:
        return False
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        return False
    data = json.dumps({"chat_id": chat, "text": text, "parse_mode": "HTML",
                       "disable_web_page_preview": True}).encode()
    req = __import__("urllib.request", fromlist=["Request"]).Request(
        "https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
        headers={"Content-Type": "application/json"})
    try:
        with __import__("urllib.request", fromlist=["urlopen"]).urlopen(req, timeout=10) as r:
            return bool(json.loads(r.read().decode()).get("ok"))
    except Exception:
        return False


def stage_bundle(verbose=True, send=False):
    t0 = time.monotonic()
    prep = json.loads((OUT / "prep_stats.json").read_text())
    mdl = json.loads((OUT / "model.json").read_text())
    eps = json.loads((OUT / "episodes.json").read_text())
    stg = json.loads((OUT / "strategies.json").read_text())
    cov = json.loads((DATA / "coverage.json").read_text())
    probe = json.loads((DATA / "probe.json").read_text())
    plan = json.loads((DATA / "plan.json").read_text())
    verify = None
    vp = ROOT / "test_results" / "verify_p64_track_b_20261122.json"
    if vp.exists():
        verify = json.loads(vp.read_text())
    import polars as _pl
    sd = _pl.read_parquet(DATA / "symbol_days.parquet", columns=["rows"])
    rr = sd["rows"].to_numpy()
    cov_detail = {"file_days": int(sd.height), "bars_total": int(rr.sum()),
                  "bars_per_fileday_mean": r4(float(rr.mean()), 1),
                  "bars_per_fileday_median": r4(float(np.median(rr)), 1),
                  "bars_p10": r4(float(np.percentile(rr, 10)), 1),
                  "bars_p75": r4(float(np.percentile(rr, 75)), 1),
                  "filedays_under100_share": r4(float((rr < 100).mean()) * 100, 1),
                  "filedays_full1440": int((rr >= 1440).sum()),
                  "fill_vs_1440_pct": r4(rr.sum() / (sd.height * 1440) * 100, 2)}
    _ft = sorted(r["fetched_kst"] for r in json.loads((DATA / "probe.json").read_text())
                .get("_none", []) or []) if False else None
    _man = {}
    for _line in open(DATA / "manifest.jsonl", encoding="utf-8"):
        _r = json.loads(_line)
        if _r.get("status") == "ok":
            _man[(_r["market"], _r["date_utc"])] = _r
    _times = sorted(x["fetched_kst"] for x in _man.values())
    dl = {"first": _times[0][:19], "last": _times[-1][:19],
          "minutes": r4((datetime.fromisoformat(_times[-1]) - datetime.fromisoformat(_times[0]))
                        .total_seconds() / 60, 1),
          "files_per_sec": r4(len(_times) / max((datetime.fromisoformat(_times[-1])
                                                 - datetime.fromisoformat(_times[0])).total_seconds(), 1), 1)}
    cost = prep["cost_mean"]
    oos = mdl["tpsl"]["OOS"]
    ev = mdl["labels_eval"]
    summary = {
        "meta": {"round": 64, "track": "B", "built_kst": now_kst(),
                 "instruction": "GPT 제64차 핵심 연구 지시 #12468 트랙B(P1-1·P1-2·P1-3)",
                 "cost_version": {"source": str(COST_FILE.relative_to(ROOT)),
                                  "sha256": prep["cost_sha256"],
                                  "base_bps_mean": cost["trackA_base_bps"],
                                  "stress_bps_mean": cost["trackA_stress_bps"],
                                  "definition": "base=10bp+buy_slip+sell_slip, stress=base+impact_obs×(√2−1)"}},
        "data": {"source": "crix-data.upbit.com 공식 ZIP + .checksum(sha256)",
                 "window_utc": [DAY0, DAY_END], "days": NDAYS,
                 "symbols_current_krw": plan["universe"]["current_krw"],
                 "symbols_with_data": cov["totals"]["symbols"],
                 "files_expected": plan["expected_files"],
                 "files_ok": probe["files_ok"], "files_no_file": probe["status_counts"].get("no_file", 0),
                 "bytes_ok": probe["bytes_ok"],
                 "checksum_pass": probe["checksum_recorded_pass"],
                 "rehash_sample": {"n": probe["rehash_sample"]["n"],
                                   "mismatch": probe["rehash_sample"]["mismatch"]},
                 "bars": cov["totals"]["bars"],
                 "fill_vs_expected_pct": cov["totals"]["fill_vs_expected_pct"],
                 "coverage_detail": cov_detail, "download": dl,
                 "excluded_symbols": {"n": 32, "reason": "중앙가 10원 미만(틱 노이즈 제외 규칙)으로 후보 0"},
                 "no_file_all_prelisting": True,
                 "listing_api_match_22": all(x["days_diff"] == 0 for x in
                                             probe["listed_during_window"]["api_cross_check"]),
                 "db_overlap": {k: probe["db_overlap"][k] for k in
                                ("n_pairs", "bars_mismatch", "max_close_abs_diff", "max_tv_abs_diff",
                                 "bar_level_identical")},
                 "delisted_registry": plan["delisted_registry"],
                 "survivorship_note": "현재 KRW 300종목 기준 — 상장폐지 KRW-SOPH·KRW-ZIL은 API 404·파일 403(과거까지 소실)"},
        "split": {"definition": SPLIT, "embargo_days": EMBARGO_DAYS,
                  "rows": mdl["split_rows"],
                  "note": "11-09~11-21은 기존 개발 구간이라 최종 OOS에서 제외(RETRO)"},
        "p12_tpsl": {"tables": mdl["tpsl"], "horizon_oos": mdl["horizon_oos"],
                     "cost_base_bps_mean": cost["trackA_base_bps"],
                     "cost_stress_bps_mean": cost["trackA_stress_bps"]},
        "p12_model": {"capability": "27개 사전 특징(비용 제외) · DEV 학습 · VAL/OOS 평가",
                      "auc": {k: {mk: v[mk].get("auc_gb") for mk in ("VAL", "OOS")}
                              for k, v in ev.items()},
                      "base_rate": {k: {mk: v[mk].get("base_rate") for mk in ("VAL", "OOS")}
                                    for k, v in ev.items()},
                      "economics": mdl["economics"],
                      "calibration_profit_oos": ev["profit_tp2sl1_base"]["OOS"]["calib_gb"],
                      "univariate_oos": mdl["univariate_oos"],
                      "importance_profit": mdl["importance_profit"],
                      "importance_event": mdl["importance_event"],
                      "cost_quintile_oos": mdl["cost_quintile_oos"],
                      "symbol_dispersion_oos": mdl["symbol_dispersion_oos"]},
        "p12_success_fail": {"preentry": mdl["success_preentry"],
                             "matched_pairs": mdl["matched_pairs"]},
        "lead_time": eps,
        "p13_strategies": {"signals": stg["signals"], "strategies": stg["strategies"],
                           "cooldown_min": stg["cooldown_min"],
                           "OOS": stg["results"]["OOS"], "VAL": stg["results"]["VAL"],
                           "RETRO": stg["results"]["RETRO"],
                           "sensitivity_OOS": stg["sensitivity"]},
        "verification": {"path": str(vp.relative_to(ROOT)) if vp.exists() else None,
                         "summary": (verify or {}).get("summary")},
        "boundaries": {"orders": 0, "paid_services": 0, "new_schedules": 0,
                       "raw_deletion": 0, "operational_code_modified": 0, "track_a_modified": 0},
    }
    jsave(ROOT / "evaluation_summaries" / "gpt_64th_track_b_20261122.json", summary)

    # ── 보고서
    L = []
    A = L.append
    A("# GPT 제64차 트랙B — 공식 90일 1분봉 · 생존편향 · 장기 선행 · EXIT 실험")
    A("")
    A(f"- 작성: {now_kst()} · 지시: GPT 「제64차 핵심 연구 지시」(`#12468`) 트랙B(P1-1·P1-2·P1-3)")
    A(f"- 데이터: 업비트 공식 ZIP 90일(2026-08-24~11-21 UTC) × 현재 KRW "
      f"{plan['universe']['current_krw']}종목 = **{probe['files_ok']:,}파일 / {cov['totals']['bars']:,}봉** "
      f"(체크섬 {probe['checksum_recorded_pass']:,}/{probe['files_ok']:,} 일치, 재해시 표본 {probe['rehash_sample']['n']}건 불일치 {probe['rehash_sample']['mismatch']})")
    A(f"- 비용: 트랙A 확정 `p04_cost_version.json`(sha256 `{prep['cost_sha256'][:16]}…`) — "
      f"base **{cost['trackA_base_bps']:.2f}bp**, stress **{cost['trackA_stress_bps']:.2f}bp** (스프레드 이중계상 0)")
    _tg_sent = False
    try:
        _sr = json.loads((OUT / "telegram_sent.json").read_text())
        _tg_sent = bool(_sr.get("sent") and _sr.get("text_sha256") == hashlib.sha256(
            (OUT / "telegram.txt").read_text(encoding="utf-8").encode()).hexdigest())
    except Exception:
        _tg_sent = False
    A("- 텔레그램 `[변경적용 · 64차 트랙B(공식90일데이터·장기선행·EXIT실험)]` " +
      ("**발송 완료**" if _tg_sent else "(미발송)"))
    A(f"- 검증: **({(verify or {}).get('summary',{}).get('passed','?')}/"
      f"{(verify or {}).get('summary',{}).get('total','?')} 통과)** `research/test_results/verify_p64_track_b_20261122.json`")
    A("- 자동주문 **0** · 유료 서비스 **0** · 신규 예약 **0** · 원시데이터 삭제 **0** · "
      "운영 수집기/동결전략/`D70c`/예산/모의투자·실거래 코드/트랙A 영역 **무수정**")
    A("")
    A("## 0. 한 줄 결론")
    A("")
    A(f"**공식 90일 데이터는 완전하게 확보했다(체크섬 100%, 운영 DB와 봉 단위 완전일치). "
      f"그 위에서 \"급등 예측\"은 강하게 재현된다(사건 +5% 120분 AUC {_f(ev['event5']['OOS']['auc_gb'],3,False)}). "
      f"그러나 \"수익 예측\"은 별개다(TP2/SL1 net>0 AUC {_f(ev['profit_tp2sl1_base']['OOS']['auc_gb'],3,False)}). "
      f"비용 후 기대값은 TP/SL 5조합 전부 음수(-0.54~-0.56%/건, stress -0.72~-0.74%)이고, "
      f"사전 고정한 12개 매매 전략도 OOS 전부 음수이며, 거래 200건 이상 162종목 중 "
      f"비용 후 플러스 종목은 0개다.**")
    A("")
    A("## 1. P1-1 — 공식 90일 1분봉 독립 데이터셋")
    A("")
    A("| 항목 | 값 |")
    A("|---|---|")
    A(f"| 소스 | `crix-data.upbit.com` ZIP(1종목×1일×1분) + `.checksum`(sha256) |")
    A(f"| 기간(UTC) | {DAY0}~{DAY_END} · {NDAYS}일 |")
    A(f"| 종목 | 현재 KRW {plan['universe']['current_krw']} (데이터 존재 {cov['totals']['symbols']}) |")
    A(f"| 파일 | 요청 {plan['expected_files']:,} · 성공 **{probe['files_ok']:,}** · 없음 {probe['status_counts'].get('no_file',0):,} |")
    A(f"| 용량 | {probe['bytes_ok']/1e6:,.1f}MB (원본 ZIP 보존) |")
    A(f"| 체크섬 | 기록 전건 일치 {probe['checksum_recorded_pass']:,} · 표본 재해시 {probe['rehash_sample']['n']}건 불일치 {probe['rehash_sample']['mismatch']} |")
    A(f"| 봉 | **{cov['totals']['bars']:,}** · 전체 격자 대비 {cov['totals']['fill_vs_expected_pct']}% |")
    A(f"| 운영 DB 대조 | 시장×일 {probe['db_overlap']['n_pairs']:,}쌍 · 행수 불일치 **{probe['db_overlap']['bars_mismatch']}** · 최대 종가차 {probe['db_overlap']['max_close_abs_diff']} · 봉 단위 표본 {probe['db_overlap']['bar_level_identical']}/{len(probe['db_overlap']['bar_level_sample'])} 완전일치 |")
    A("")
    A("### 1.1 결측의 정체 — \"무거래\"이며 수집 실패가 아니다")
    A("")
    A(f"- 전체 격자(300종목×90일×1,440분) 대비 채움률 {cov['totals']['fill_vs_expected_pct']}%는 "
      "비유동 종목의 무거래 분이 대부분이다. 업비트는 체결이 없는 분에 봉을 만들지 않는다.")
    A(f"- 파일이 있는 **{cov_detail['file_days']:,} 시장×일**만 보면 채움률 **{cov_detail['fill_vs_1440_pct']}%** — "
      f"일별 봉수 중앙 {cov_detail['bars_per_fileday_median']:.0f}개(p10 {cov_detail['bars_p10']:.0f}, p75 {cov_detail['bars_p75']:.0f}), "
      f"100봉 미만인 시장×일 {cov_detail['filedays_under100_share']}%, 1,440봉이 꽉 찬 시장×일 {cov_detail['filedays_full1440']}건. "
      "즉 '결측'은 대부분 그 분에 체결이 없었다는 뜻이다.")
    A(f"- 수집은 24스레드·재시도·체크섬 검증으로 **{dl['minutes']:.1f}분**에 완료({dl['files_per_sec']:.1f}파일/초), "
      "원본 ZIP 307MB(디스크 할당 449MB) + Parquet 약 520MB, 총 973MB로 디스크·시간 부담이 작았다.")
    A(f"- 파일이 아예 없는 {probe['status_counts'].get('no_file',0):,}건은 **전부 상장 전 날짜**다"
      f"(22종목). 상장일 이후 누락은 **0건**이며, 22종목 전부 공식 파일 첫날 = API 첫날(차이 0일)로 교차 확인했다.")
    A(f"- 부분 커버 22종목: {', '.join(x['market'] for x in probe['listed_during_window']['items'][:8])} 등 "
      f"(90일 중 일부만 상장).")
    A("")
    A("### 1.2 생존편향 — 별도 기록")
    A("")
    A("| 종목 | 상태 | 근거 |")
    A("|---|---|---|")
    for d in plan["delisted_registry"]:
        A(f"| {d['market']} | 상장폐지 | API 캔들 HTTP {d['api_candle_http']} · 공식 파일 HTTP {d['file_http']} · "
          f"우리 DB {d['db_rows']}봉({d['db_first_bar']}~{d['db_last_bar']}) |")
    A("")
    A("- 공식 소스는 **상장폐지 종목의 과거까지 삭제**한다. 따라서 이 90일 데이터셋은 "
      "\"현재 상장 300종목\" 기준이며, 그 자체로 **생존편향을 가진 낙관적 표본**이다. "
      "우리 운영 DB의 SOPH·ZIL 원시 봉은 그 구간을 보존하는 유일한 기록이므로 삭제·덮어쓰기 금지 대상이다.")
    A("- 창 안에서 상장한 22종목은 상장 전 기간이 없으므로, 장기 횡단면 통계(순위·breadth)는 "
      "해당 종목의 초기 구간을 비대칭적으로 포함한다(상장 직후 24시간은 이력 부족으로 후보에서 빠진다).")
    A("")
    A("### 1.3 해시·버전 보존")
    A("")
    A("- `research/.p64_long_data/manifest.jsonl`: 1파일 = (market, date_utc, unit, url, bytes, sha256, "
      "source_checksum, checksum_match, status, fetched_kst, http_code). append-only.")
    A("- 원본 ZIP·체크섬은 `raw/{market}/{date}.zip(.checksum)`에 그대로 보존, 파싱 산출은 "
      "`day/`(일별) · `bars/batch_*.parquet`(종목 정렬 25종목 배치) · `market_index.parquet`(1분 시장지수).")
    A("- `plan.json`에 소스 URL 템플릿·생성 지연(다음 날 01:00Z)·기대 파일 수를 고정 기록.")
    A("- 원본 버전 식별자는 **sha256**이다(일 단위 파일은 불변, 재배포 시 해시가 바뀐다). "
      "`checksum_match`가 false인 파일은 1회 재수신 후 재검증하며, 그래도 불일치면 `status=checksum_mismatch`로 격리한다(이번 0건).")
    A("")
    A("## 2. 사전 분리 (DEV/VAL/OOS) — 11-09~11-21 최종 OOS 금지")
    A("")
    A("| 구간 | 날짜(UTC) | 후보 행 |")
    A("|---|---|---|")
    for k in ("DEV", "VAL", "OOS", "RETRO", "EMBARGO"):
        if k == "EMBARGO":
            A(f"| {k} | {', '.join(EMBARGO_DAYS)} (경계일) | {mdl['split_rows'].get(k,0):,} |")
        else:
            a, b = SPLIT[k]
            A(f"| {k} | {a} ~ {b} | {mdl['split_rows'].get(k,0):,} |")
    A("")
    A("- 경계 1일(10-07·10-24)은 **embargo**로 제외(라벨 최대 120분 + 일 단위 자기상관 차단).")
    A("- **11-09~11-21은 RETRO**: 이미 여러 차례 개발에 쓰인 구간이라 최종 OOS 주장에 쓰지 않고, "
      "안정성 참고로만 표기했다.")
    A(f"- 후보 정의: 5분 격자 판단 시점 t에서 ①t·t+1분 봉 존재 ②가격≥10원 ③최근 60분 거래대금≥300만원 "
      f"④최근 60분 봉≥20개 ⑤24시간 이력. 진입 = t+1분 **시가**, 창 = 진입분 포함 120분, "
      "동시 터치는 **SL 우선(비관적)**.")
    A(f"- 후보 {mdl['rows']:,}행 / {prep['symbols']}종목. 나머지 {300 - prep['symbols']}종목은 "
      "중앙가 10원 미만(사용자 규칙: 서브-10원 틱 노이즈 제외)으로 후보 0 — 유동성 미달이 아니다.")
    A("")
    A("## 3. P1-2 — 급등 예측과 매매 수익 예측의 분리")
    A("")
    A("### 3.1 비용 후 기대값 — TP/SL 선도달 확률 (OOS)")
    A("")
    A("| 조합 | n | TP 선도달 | SL 선도달 | 120분 내 미도달 | gross 평균 | **net base 평균** | net stress 평균 | net base 중앙 | 승률 |")
    A("|---|---|---|---|---|---|---|---|---|---|")
    for k, v in oos.items():
        A(f"| {k} | {v['n']:,} | **{v['p_tp_first']*100:.1f}%** | {v['p_sl_first']*100:.1f}% | "
          f"{v['p_neither_120']*100:.1f}% | {_pct(v['gross_mean_pct'],3)} | **{_pct(v['net_base_mean_pct'])}** | "
          f"{_pct(v['net_stress_mean_pct'])} | {_pct(v['net_base_median_pct'])} | {v['win_rate_net_base']*100:.1f}% |")
    A("")
    A("- **어떤 조합도 비용 후 플러스가 아니다.** gross는 -0.02~-0.04%로 사실상 0인데 "
      f"왕복비용이 평균 {cost['trackA_base_bps']:.2f}bp(0.63%)라 기대값이 통째로 마이너스다.")
    A("- DEV/VAL/RETRO에서도 net base 평균은 -0.51~-0.62%로 동일한 부호·크기다(구간 안정성).")
    A(f"- 체결 프록시 민감도(트랙A P0-1): 진입가를 1분봉 시가에서 **+10bp/+20bp** 밀어 가정하면 "
      f"모든 net이 각각 **-0.10%p/-0.20%p** 더 나빠진다(TP/SL 문턱도 같이 밀리지만 방향은 동일). "
      f"가장 유리한 가정(시가 그대로)에서도 전 조합이 음수다.")
    A("")
    A("### 3.2 도달 시간·MFE/MAE (OOS, 120분)")
    A("")
    hz = mdl["horizon_oos"]
    A("| 지표 | p10 | p25 | 중앙 | p75 | p90 |")
    A("|---|---|---|---|---|---|")
    for key, label in (("mfe15", "MFE 15분"), ("mae15", "MAE 15분"), ("mfe30", "MFE 30분"),
                       ("mae30", "MAE 30분"), ("mfe60", "MFE 60분"), ("mae60", "MAE 60분"),
                       ("mfe120", "MFE 120분"), ("mae120", "MAE 120분")):
        q = hz[key]["q"]
        A(f"| {label} | {_pct(q['p10']*100)} | {_pct(q['p25']*100)} | **{_pct(q['p50']*100)}** | "
          f"{_pct(q['p75']*100)} | {_pct(q['p90']*100)} |")
    A("")
    A("| 목표 도달 시간 | p10 | p25 | 중앙 | p75 | p90 |")
    A("|---|---|---|---|---|---|")
    for key, label in (("time_to_tp1_min", "+1% 도달"), ("time_to_tp2_min", "+2% 도달"),
                       ("time_to_tp3_min", "+3% 도달"), ("time_to_tp5_min", "+5% 도달"),
                       ("time_to_sl1_min", "-1% 도달")):
        q = hz[key]
        A(f"| {label} | {q['p10']:.0f}분 | {q['p25']:.0f}분 | **{q['p50']:.0f}분** | {q['p75']:.0f}분 | {q['p90']:.0f}분 |")
    A("")
    A(f"- 120분 MFE 중앙 **{_pct(hz['mfe120']['q']['p50']*100)}**, MAE 중앙 **{_pct(hz['mae120']['q']['p50']*100)}** — "
      "상승 여지와 하락 여지가 거의 대칭이다. 여기에 왕복 0.63% 비용이 붙으면 중앙 거래는 구조적으로 손실이다.")
    A(f"- +1%/-1% 도달 시간 중앙이 각각 {hz['time_to_tp1_min']['p50']:.0f}분/"
      f"{hz['time_to_sl1_min']['p50']:.0f}분으로 **거의 같다** — 방향 예측 없이 고정 TP/SL을 거는 것만으로는 "
      "손익분기 승률(비용 포함 약 55~60%)을 넘길 수 없다.")
    A(f"- +5% 사건은 후보의 {hz['event5_rate']*100:.1f}%에서 120분 내 발생한다.")
    A("")
    A("### 3.3 급등 예측 vs 수익 예측 — 같은 특징, 다른 판별력")
    A("")
    A("| 라벨 | OOS 기저율 | VAL AUC | **OOS AUC(LightGBM)** |")
    A("|---|---|---|---|")
    names = {"event5": "+5% 사건(120분)",
             "profit_tp2sl1_base": "TP2가 SL1보다 먼저(net base>0)",
             "profit_tp2sl1_stress": "TP2가 SL1보다 먼저(net stress>0)",
             "win30_base": "30분 고정청산 net>0",
             "bigwin_tp2sl1_1pct": "TP2 선도달 & net≥+1%"}
    for k, lab in names.items():
        A(f"| {lab} | {ev[k]['OOS']['base_rate']*100:.1f}% | {_f(ev[k]['VAL']['auc_gb'],3,False)} | "
          f"**{_f(ev[k]['OOS']['auc_gb'],3,False)}** |")
    A("")
    A("- **사건 예측은 강하다(AUC 0.852).** 그러나 같은 특징으로 \"이기는 거래\"는 거의 못 가른다(0.545). "
      "\"오를 종목\"과 \"돈이 되는 진입\"은 같은 질문이 아니라는 것이 90일 독립 표본에서 재확인됐다.")
    A("- 단변량에서도 동일: `rng60`은 사건 AUC **0.806**인데 수익 AUC **0.525**, `disthi60`은 사건 0.311(역방향)인데 "
      "수익 0.477, `corr60`만 수익 쪽에서 0.531로 약간 앞선다(전체 27개 특징 중 최대 0.53).")
    A("- 모델 상위 decile 경제성(OOS):")
    A("")
    A("| 선택 | n | net(TP2/SL1, base) | 30분 net | 사건률 | TP2 선도달 |")
    A("|---|---|---|---|---|---|")
    for k, v in mdl["economics"].items():
        if not k.endswith(("_top5", "_top10")):
            continue
        A(f"| {k} | {v['n']:,} | {_pct(v['p21_net_base_mean'])} | {_pct(v.get('win30_base_mean'))} | "
          f"{(v.get('event_rate') or 0)*100:.1f}% | {(v.get('tp21_first') or 0)*100:.1f}% |")
    A("")
    A(f"- 전체(OOS) 기준선: TP2/SL1 net {_pct(mdl['economics']['profit_tp2sl1_base_all_oos']['p21_net_base_mean'])}.")
    A("- **사건 모델 상위 5%는 오히려 전체보다 나쁘다(-0.74% vs -0.55%).** 급등 확률이 높은 구간은 "
      "변동성도 같이 커져 SL 선도달이 늘기 때문이다. 수익 모델 상위 10%는 -0.47%로 조금 낫지만 여전히 음수이고, "
      "보정표에서 상위 decile 예측 40.7% vs 실제 33.7%로 **과신**한다.")
    A("- 비용 분위별(OOS, 30분 net):")
    A("")
    A("| 비용 5분위 | 비용 범위(bp) | n | net30 평균 | 승률 |")
    A("|---|---|---|---|---|")
    for v in mdl["cost_quintile_oos"]:
        A(f"| Q{v['q']+1} | {v['lo']:.1f}~{v['hi']:.1f} | {v['n']:,} | {_pct(v['net30_mean'])} | {v['win30']*100:.1f}% |")
    A("")
    sd = mdl["symbol_dispersion_oos"]
    A(f"- 종목별(거래 200건 이상 {sd['n_symbols_n200']}종목): **비용 후 평균 플러스 0종목.** "
      f"가장 나은 {sd['best'][0]['market']}도 {_pct(sd['best'][0]['net30_mean'])}. "
      "비용이 가장 낮은 20%조차 -0.23%(gross≈0)다 — **방향성 기대값이 사실상 0이고, 비용이 부호를 결정한다.** "
      "따라서 비용을 조금 줄이는 것만으로는 플러스로 돌아서지 않는다.")
    A("")
    A("## 4. 선행시간 vs 실제 가격 도달시간 (분리)")
    A("")
    A(f"90일 동안 +5% 이동(30/60/120분) 에피소드 **{eps['n_episodes']:,}건**, 그중 후보가 있는 "
      f"{eps['n_with_candidate']:,}건. 신호별로 A 직전 120분 창에서 **첫 발생**을 잡아 측정했다.")
    A("")
    A("| 신호 | 에피소드 내 발생률 | 선행 t→A 중앙 | 진입→+1% 중앙 | 진입→+2% 중앙 | 진입→+5% 중앙 | +5%가 A 이전 | A→+5% 중앙 | net(TP2/SL1) |")
    A("|---|---|---|---|---|---|---|---|---|")
    for tag, lab in (("any", "아무 후보(대조)"), ("s1", "S1 구조"), ("s2", "S2 변동성확대"), ("s3", "S3 압축")):
        s = eps["signals"][tag]
        if not s.get("n"):
            continue
        A(f"| {lab} | {s['rate_of_episodes']*100:.1f}% | **{s['lead_min']['p50']:.0f}분** | "
          f"{s['time_to_tp1_min']['p50']:.0f}분 | {s['time_to_tp2_min']['p50']:.0f}분 | "
          f"{s['time_to_tp5_min']['p50']:.0f}분 | {s['tp5_before_A_rate']*100:.1f}% | "
          f"{s['tp5_after_A_min']['p50']:.0f}분 | {_pct(s['o21_net_base_mean'])} |")
    A("")
    A("- **\"선행 100분\" 같은 수치는 신호 없이 아무 후보나 잡아도 나온다** (대조군 중앙 116분). "
      "창의 시작을 잡으면 그만큼 선행이 길어 보일 뿐이다.")
    A("- 실제 신호는 A보다 중앙 **63~93분** 먼저 뜬다. 하지만 가격이 +5%에 닿는 것은 "
      "진입 후 중앙 **39~91분**이고, 그 상승의 완성(A→+5%)은 A 이후 **약 60분**이다. "
      "즉 \"탐지 선행\"과 \"수익 도달\"은 최소 한 시간 이상 떨어져 있다.")
    A("- 진입이 A보다 앞서도 +5%가 A 이전에 먼저 닿는 비율은 2~10%뿐이다. "
      "선행 탐지가 곧 조기 수익이 아니다.")
    A("- 에피소드 진입의 net(TP2/SL1) 평균은 -0.34~-0.56% — 에피소드를 맞혀도 비용 후 마이너스다.")
    A("")
    A("## 5. 성공 매수 vs 실패 매수의 사전(인과) 차이")
    A("")
    A("성공 = TP2/SL1 비용 후 > 0. 사건(120분 +5%)과 비사건을 나눠 **진입 전 특징만** 비교했다.")
    A("")
    A("| 구간 | 맥락 | 성공/실패 | 성공률 | 최대 단변량 AUC |")
    A("|---|---|---|---|---|")
    for mk in ("VAL", "OOS"):
        for ctx in ("event", "nonevent"):
            c = mdl["success_preentry"][mk].get(ctx, {})
            if not c.get("n_success"):
                continue
            top = c["top_auc"][0]
            A(f"| {mk} | {ctx} | {c['n_success']:,}/{c['n_fail']:,} | {c['success_rate']*100:.1f}% | "
              f"{top[0]} {_f(top[1],3)} |")
    A("")
    pr = mdl["matched_pairs"]["OOS"]
    A("**같은 시각(같은 분) 페어 — 성공−실패 특징 차이(OOS):**")
    A("")
    A("| 맥락 | 페어 수 | rng15 | ret15 | supdist30 | disthi60 | ltv60 |")
    A("|---|---|---|---|---|---|---|")
    for ctx in ("all", "event", "nonevent"):
        d = pr[ctx]
        df_ = d["diff_success_minus_fail"]
        A(f"| {ctx} | {d['n_pairs_same_tick']:,} | {_f(df_.get('rng15'),3)} | {_f(df_.get('ret15'),3)} | "
          f"{_f(df_.get('supdist30'),3)} | {_f(df_.get('disthi60'),3)} | {_f(df_.get('ltv60'),3)} |")
    A("")
    A("- **같은 시각 안에서는** 사건 후보 중 성공이 더 **조용한** 쪽이다(rng15 −0.90, ltv60 −0.43, "
      "supdist30 −0.88, 고점과 거리 +0.48). 반면 전체를 뭉뚱그리면 부호가 뒤집힌다(rng15 +0.13). "
      "이는 \"사건 후보는 원래 변동성이 크고, 사건은 성공률이 높다\"는 **구성 효과** 때문이다.")
    A("- 63차에서 제안된 H1~H5(진입 전 특징 가설)는 **이 표본에서 성공/실패 판정을 하지 않았다** — "
      "발견에 쓰인 11-09~11-21(RETRO)이 포함돼 있어 같은 기간 재평가가 되기 때문이다. 여기서는 "
      "가설 검정이 아니라 '사전 특징으로 가를 수 있는가'만 기술했다.")
    A("- 결론: 성공/실패를 가르는 안정적인 사전 특징은 **없다**(맥락 내 AUC ≤0.54). "
      "같은 시각 비교에서 보이는 차이는 표본 선택(어떤 후보가 사건 후보인가)의 그림자이지, "
      "전이 가능한 진입 규칙이 아니다.")
    A("")
    A("## 6. P1-3 — ENTRY·EXIT 최소 실험 (OOS)")
    A("")
    A("사전 고정 신호 6개(전체·구조·변동성확대·압축·저변동·변동성×저변동) × 전략 12개, "
      "종목 내 120분 쿨다운. 동시 터치는 SL 우선.")
    A("")
    A("| 신호 | n | 무거래 | 30분 고정 | TP2/SL1 | 트레일1% | SL1+30분 | 관찰15→TP2/SL1 |")
    A("|---|---|---|---|---|---|---|---|")
    for sname in stg["signals"]:
        d = stg["results"]["OOS"].get(sname)
        if not d:
            continue
        A(f"| {sname} | {d['fixed30']['n']:,} | 0.00% | {_pct(d['fixed30']['net_base_mean_pct'])} | "
          f"{_pct(d['tp2sl1']['net_base_mean_pct'])} | {_pct(d['trail1']['net_base_mean_pct'])} | "
          f"{_pct(d['sl1_30']['net_base_mean_pct'])} | {_pct(d['obs15_tp2sl1'].get('net_base_mean_pct'))} |")
    A("")
    A(f"- OOS 최선 조합은 **S1 구조 × 관찰 후 매수 TP2/SL1 {_pct(stg['results']['OOS']['S1_structure']['obs15_tp2sl1']['net_base_mean_pct'])}** "
      f"로, 같은 신호 즉시매수({_pct(stg['results']['OOS']['S1_structure']['tp2sl1']['net_base_mean_pct'])})보다 약 0.13%p 낫다. "
      "다만 여전히 마이너스이고, 진입 건수는 300건으로 줄어든다(관찰 조건 통과율 17%).")
    _f120 = {sn: stg["results"]["OOS"][sn]["fixed120"]["net_base_mean_pct"]
             for sn in ("S0_all", "S1_structure")}
    A(f"- 참고: 즉시매수 후 120분 보유(고정)는 전체 {_pct(_f120['S0_all'])}, "
      f"S1 {_pct(_f120['S1_structure'])} — 보유를 늘려도 비용을 넘지 못한다.")
    A("- 12개 매매 전략 **전부 OOS·VAL·RETRO에서 음수**다. 트레일링은 고정청산보다 조금 덜 나쁘지만 "
      "(예: 전체 −0.53% vs −0.57%) 비용을 넘지 못한다. 트레일링이 살리는 것은 손실 폭이지 기대값이 아니다.")
    A("")
    A("### 6.1 민감도 (OOS, 30분 고정)")
    A("")
    A("| 신호 | 평균 | 최고1건 제외 | 최고3건 제외 | 상위3종목 제외 | 상위10종목 제외 | 거래일 제외 범위 | 체결 +10bp | +20bp |")
    A("|---|---|---|---|---|---|---|---|---|")
    for sname, d in stg["sensitivity"].items():
        v = d["fixed30"]
        A(f"| {sname} | {_pct(v['mean'])} | {_pct(v['ex_best1'])} | {_pct(v['ex_best3'])} | "
          f"{_pct(v['ex_top3_symbols'])} | {_pct(v.get('ex_top10_symbols'))} | "
          f"{_pct(v['lodo_min'])}~{_pct(v['lodo_max'])} | "
          f"{_pct(v['fill10bp'])} | {_pct(v['fill20bp'])} |")
    A("")
    A("- 어떤 민감도(최고 1·3건 제외, 상위 수익 종목 전체 제외, 거래일 제외, 체결가 +10/20bp)에서도 "
      "부호가 바뀌지 않는다. 이익이 특정 거래·종목·날짜에 몰려서 생긴 착시가 아니라, "
      "**구조적으로 비용이 기대값을 넘는 상태**다.")
    A("")
    A("## 7. 독립 검증")
    A("")
    if verify:
        A("| 검사 | 결과 | 내용 |")
        A("|---|---|---|")
        for c in verify.get("checks", []):
            A(f"| {c['id']} | {'PASS' if c['pass'] else 'FAIL'} | {c['desc']} |")
        A("")
        A(f"전체 **{verify['summary']['passed']}/{verify['summary']['total']} 통과** — "
          f"`research/test_results/verify_p64_track_b_20261122.json`")
    else:
        A("- (검증 실행 전 — `research/verify_p64_track_b.py` 결과가 이 절에 들어간다.)")
    A("")
    A("## 8. 산출물")
    A("")
    A("| 파일 | 내용 |")
    A("|---|---|")
    A("| `research/p64_track_b_long_data.py` | 공식 90일 수집·체크섬·Parquet·커버리지·생존편향 |")
    A("| `research/p64_track_b_research.py` | 후보·특징·라벨 → TP/SL·모델·에피소드·전략 |")
    A("| `research/verify_p64_track_b.py` | 독립 검증 V1~V13 |")
    A("| `research/.p64_long_data/` | 원본 ZIP·체크섬·manifest·day/bars/market_index·coverage·probe |")
    A("| `research/.p64_track_b/` | 후보 테이블·model.json·episodes.json·strategies.json·pred_oos.npz |")
    A("| `research/reports/gpt_64th_track_b_20261122.md` | 이 보고서 |")
    A("| `research/evaluation_summaries/gpt_64th_track_b_20261122.json` | 기계 판독용 요약(백데이터) |")
    A("| `research/test_results/verify_p64_track_b_20261122.json` | 검증 결과 |")
    A("")
    A("## 9. 한계와 다음")
    A("")
    A("- **생존편향**: 공식 소스 기준이라 상장폐지 종목이 빠진 낙관적 표본이다. SOPH·ZIL만 별도 기록했고, "
      "그 이전에 폐지된 종목은 이번 창에는 등장하지 않아 확인할 수 없다. 장기 백테스트 해석 시 항상 명시해야 한다.")
    A("- **체결 프록시**: 진입은 1분봉 시가, 청산은 TP/SL 가격 그대로 체결된다고 가정했다. "
      "실제 지정가/시장가 체결·부분체결·호가 잔량은 반영되지 않는다. 트랙A 정의대로 +10/20bp 민감도를 함께 냈고, "
      "그 방향으로도 결론은 바뀌지 않는다.")
    A("- **비용**: 1백만원 시장가 실측 슬리피지 기반이다. 주문 규모가 커지면 비용은 더 나빠진다.")
    A("- **비보유 구간**: 후보는 5분 격자이며 120분 창 밖은 보지 않는다. 더 긴 스윙(수 시간~일)은 이 실험 범위가 아니다.")
    A("- 다음 후보(제안, 미실행): ① 지정가(메이커) 진입 실험 — 스프레드/수수료 구조가 달라지면 기대값 부호가 바뀔 수 있다 "
      "② 이벤트 후 첫 눌림 진입(추격 금지) ③ 저비용 상위 종목 한정·보유 연장 ④ 상장폐지 레지스트리 확장"
      "(폐지일·마지막 체결·사유) ⑤ 1분봉 `trade_price` 컬럼명 정정(내용은 `acc_trade_price`).")
    A("")
    A("---")
    A("재현: `python3 research/p64_track_b_long_data.py --stage all` → "
      "`python3 research/p64_track_b_research.py --stage prep|model|episodes|strategies|bundle` → "
      "`python3 research/verify_p64_track_b.py`")
    report = "\n".join(L) + "\n"
    rp = ROOT / "reports" / "gpt_64th_track_b_20261122.md"
    rp.parent.mkdir(parents=True, exist_ok=True)
    rp.write_text(report, encoding="utf-8")

    # ── 텔레그램
    tp = (ROOT / ".p64_track_b" / "telegram.txt")
    msg = "\n".join([
        "<b>[변경적용 · 64차 트랙B(공식90일데이터·장기선행·EXIT실험)]</b>",
        f"· 검증 <b>{(verify or {}).get('summary',{}).get('passed','?')}/{(verify or {}).get('summary',{}).get('total','?')}</b> · 주문 0 · 운영/동결/트랙A <b>무수정</b>",
        "",
        "<b>1) 공식 90일 데이터</b>",
        f"· {probe['files_ok']:,}파일({probe['bytes_ok']/1e6:.0f}MB) 체크섬 <b>{probe['checksum_recorded_pass']:,}/{probe['files_ok']:,}</b> · {cov['totals']['bars']:,}봉",
        f"· 파일없음 {probe['status_counts'].get('no_file',0)}건 = 전부 상장 전(22종목, API 교차 22/22) · 상장 후 누락 0",
        f"· 운영DB 대조 {probe['db_overlap']['n_pairs']:,}쌍 불일치 {probe['db_overlap']['bars_mismatch']} · 봉단위 {probe['db_overlap']['bar_level_identical']}/{len(probe['db_overlap']['bar_level_sample'])} 일치",
        "· 생존편향: KRW-SOPH·ZIL API 404·파일 403(과거 소실) 별도 기록",
        "",
        "<b>2) P1-2 예측=수익 아님</b>",
        f"· OOS TP2가 SL1보다 먼저 <b>{oos['TP2/SL1']['p_tp_first']*100:.1f}%</b> vs SL1 먼저 {oos['TP2/SL1']['p_sl_first']*100:.1f}%",
        f"· 비용 후 TP/SL 5조합 전부 <b>{_pct(oos['TP2/SL1']['net_base_mean_pct'])}</b> 안팎(stress {_pct(oos['TP2/SL1']['net_stress_mean_pct'])})",
        f"· 사건 +5% AUC <b>{_f(ev['event5']['OOS']['auc_gb'],3,False)}</b> vs 수익 TP2/SL1 AUC <b>{_f(ev['profit_tp2sl1_base']['OOS']['auc_gb'],3,False)}</b>",
        f"· 비용 최저 20%도 {_pct(mdl['cost_quintile_oos'][0]['net30_mean'])} · 200건↑ 162종목 중 플러스 <b>0</b>",
        "",
        "<b>3) 선행 vs 도달시간</b>",
        f"· 에피소드 {eps['n_episodes']:,}건 · 신호 선행 중앙 <b>63~93분</b>",
        f"· 진입→+5% 중앙 39~91분 · A→+5% 약 60분 · A 이전 +5%는 2~10%뿐",
        "",
        "<b>4) EXIT 실험</b>",
        f"· 12매매전략 전부 OOS 음수 · 최선 S1×관찰후매수 {_pct(stg['results']['OOS']['S1_structure']['obs15_tp2sl1']['net_base_mean_pct'])}",
        "· 트레일링은 손실 폭만 줄임 · 최고1·3건/상위종목/거래일 제외에도 부호 불변",
        "",
        "보고서: research/reports/gpt_64th_track_b_20261122.md"])
    tg = msg
    tp.write_text(tg, encoding="utf-8")
    sent = send_telegram(tg) if send else False
    sent_rec = {}
    _sp = OUT / "telegram_sent.json"
    if _sp.exists():
        sent_rec = json.loads(_sp.read_text())
    tg_sha = hashlib.sha256(tg.encode()).hexdigest()
    if sent:
        jsave(_sp, {"sent": True, "at": now_kst(), "chars": len(tg), "text_sha256": tg_sha})
        sent_rec = {"sent": True, "at": now_kst(), "chars": len(tg), "text_sha256": tg_sha}
    already = bool(sent_rec.get("sent") and sent_rec.get("text_sha256") == tg_sha)
    jsave(OUT / "telegram.json", {"sent": bool(sent or already), "sent_now": sent,
                                  "at": sent_rec.get("at") or now_kst(), "chars": len(tg),
                                  "text": tg})
    if verbose:
        print(json.dumps({"stage": "bundle", "report": str(rp), "telegram_sent": sent,
                          "elapsed_s": round(time.monotonic() - t0, 1)}, ensure_ascii=False))
    return summary


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="prep")
    ap.add_argument("--batches", type=int, default=0)
    ap.add_argument("--send", action="store_true", help="텔레그램 실제 발송")
    a = ap.parse_args()
    if a.stage == "prep":
        stage_prep(max_batches=a.batches)
    elif a.stage == "model":
        stage_model()
    elif a.stage == "episodes":
        stage_episodes()
    elif a.stage == "strategies":
        stage_strategies()
    elif a.stage == "bundle":
        stage_bundle(send=a.send)
