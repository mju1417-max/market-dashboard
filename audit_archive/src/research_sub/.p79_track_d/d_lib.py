#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙D 공통 라이브러리 — 이벤트 추출·대조군·청산 시뮬·시장지수.

경계: 모든 SQLite 는 mode=ro + PRAGMA query_only=ON (d_common.ro). 산출물은 .p79_track_d 아래만.
"""
from __future__ import annotations

import glob
import time

import numpy as np

import d_common as C

ARCH = "<WORKSPACE>/research/.p64_long_data/bars"
HROWS = 132


class FwdRange:
    """(entry_ts, entry_ts+H분] 안 완결봉의 고가최대/저가최소 — 시간 정확."""

    def __init__(self, ts, h, l):
        self.ts, self.m = ts, int(ts.size)
        m = self.m
        self.entry = np.r_[ts[1:], ts[-1]]
        A = np.full((HROWS, m), -np.inf, dtype=np.float32)
        B = np.full((HROWS, m), np.inf, dtype=np.float32)
        for d in range(1, min(HROWS, m - 1) + 1):
            A[d - 1, :m - d] = h[d:]
            B[d - 1, :m - d] = l[d:]
        self.M = np.maximum.accumulate(A, axis=0)
        self.N = np.minimum.accumulate(B, axis=0)
        del A, B
        self._D = {}

    def D(self, H):
        if H not in self._D:
            k = np.searchsorted(self.ts, self.entry + H * 60 - 60, side="right") - 1
            self._D[H] = (k - np.arange(self.m)).astype(int)
        return self._D[H]

    def hi(self, H):
        D = self.D(H); ok = D > 0
        out = np.full(self.m, np.nan)
        idx = np.flatnonzero(ok)
        out[idx] = self.M[np.clip(D[idx] - 1, 0, HROWS - 1), idx]
        return out, ok

    def lo(self, H):
        D = self.D(H); ok = D > 0
        out = np.full(self.m, np.nan)
        idx = np.flatnonzero(ok)
        out[idx] = self.N[np.clip(D[idx] - 1, 0, HROWS - 1), idx]
        return out, ok


def grid_market_index(batch_iter=None, min_sym=10, log=print, step=300):
    """아카이브 90일용 as-of 시장 중앙값(5분 격자). 값은 격자 분 봉까지의 정보만.

    step=300초: 각 종목의 5분 배수 분봉 종가로 30/60분 수익률을 만들고 같은 격자 행의
    종목 중앙값을 시장값으로 쓴다. 메모리 3.1GB 환경 제약 때문에 분(60초) 격자 대신 5분 격자.
    """
    import polars as pl
    fs = sorted(glob.glob(f"{ARCH}/*.parquet"))
    tmin, tmax = None, None
    for f in fs:
        d = pl.read_parquet(f, columns=["ts"])
        lo = int(d["ts"].min()); hi = int(d["ts"].max())
        tmin = lo if tmin is None else min(tmin, lo)
        tmax = hi if tmax is None else max(tmax, hi)
    tmin, tmax = (tmin // step) * step, (tmax // step) * step
    n_g = (tmax - tmin) // step + 2
    mats = {"30": np.full((n_g, 300), np.nan, np.float32),
            "60": np.full((n_g, 300), np.nan, np.float32)}
    colmap = {}
    t0 = time.time()
    it = batch_iter if batch_iter is not None else C.iter_archive_batches()
    for fn, store in it:
        for s, d in store.items():
            if s not in colmap:
                colmap[s] = len(colmap)
            j = colmap[s]
            ts, c = d["ts"], d["c"]
            use = (ts % step) == 0
            if use.sum() < 10:
                continue
            tsg, cg = ts[use], c[use]
            pos = ((tsg - tmin) // step).astype(np.int64)
            for span, key in ((1800, "30"), (3600, "60")):
                k = np.searchsorted(ts, tsg - span, side="right") - 1
                ok = k >= 0
                kk = np.where(ok, k, 0)
                ref = ts[kk]
                stale = np.where(ok, tsg - ref, 10 ** 9) > span + step
                good = ok & (~stale) & (pos >= 0) & (pos < n_g)
                r = (cg[good] / c[kk[good]] - 1.0) * 100.0
                mats[key][pos[good], j] = r.astype(np.float32)
        log(f"  grid {fn} {time.time()-t0:.0f}s")
        del store
    out = {}
    for key, mat in mats.items():
        cnt = np.isfinite(mat).sum(axis=1)
        med = np.full(n_g, np.nan, np.float32)
        rows = np.flatnonzero(cnt >= min_sym)
        for a in range(0, rows.size, 4000):
            blk = rows[a:a + 4000]
            sub = mat[blk]
            med[blk] = np.nanmedian(sub, axis=1)
        out[f"med{key}"] = med
        out[f"cnt{key}"] = cnt
    out["ts_grid"] = tmin + np.arange(n_g, dtype=np.int64) * step
    out.update(tmin=int(tmin), tmax=int(tmax), symbols=len(colmap), min_sym=min_sym, step=step)
    return out


class GridLookup:
    """시각 → 시장 중앙값(가장 가까운 과거 분 격자). 미래정보 없음."""

    def __init__(self, g):
        self.ts, self.m30, self.m60 = g["ts_grid"], g["med30"], g["med60"]

    def at(self, ts):
        ts = np.asarray(ts, dtype=np.int64)
        j = np.clip(np.searchsorted(self.ts, ts, side="right") - 1, 0, len(self.ts) - 1)
        lag = ts - self.ts[j]
        ok = (lag >= 0) & (lag <= 300)
        return (np.where(ok, self.m30[j], np.nan).astype(np.float64),
                np.where(ok, self.m60[j], np.nan).astype(np.float64))


FEATS = ["ret_5", "ret_15", "ret_30", "ret_60", "ret_120", "rng_15", "rng_60", "rng_240",
         "range_comp_15_120", "pos240", "close_pos_5", "dist_hi60", "volx_5", "volx_15",
         "voldry_60_240", "tv_z2", "ma20_gap", "rel30", "mkt_med30", "slope_60", "ipos",
         "day_open_gap", "log_turnover", "atr_pct_60"]


def event_rows(market, s, d, f, fr, ent_o, sends, data_end, price_floor, turnover_floor,
               cooldown=3600, ths=(2.0, 3.0, 5.0)):
    """한 종목의 +2/+3/+5% 급등 사건(전방 30분, 에피소드 첫 봉, 쿨다운) → dict 목록."""
    ts, o, h, l, c, v = d["ts"], d["o"], d["h"], d["l"], d["c"], d["v"]
    m = c.size
    hi30, ok30 = fr.hi(30)
    with np.errstate(invalid="ignore", divide="ignore"):
        g30 = (hi30 / ent_o - 1.0) * 100.0
    # 결측 방어: 창 안에 최소 5봉이 있고, 진입봉이 신호봉과 300초 이내로 인접해야 한다.
    #   (세션 마지막 봉에서 다음 세션 시가를 진입가로 쓰는 누수를 막는다 — V1 검증에서 적발)
    D30 = fr.D(30)
    ok_win = (D30 >= 5) & (i_next_ok := np.r_[np.diff(ts) <= 300, False])
    out = []
    for th in ths:
        cand = np.flatnonzero(np.isfinite(g30) & (g30 >= th) & (ent_o >= price_floor) & ok_win)
        lastt = -10 ** 18
        for i in cand:
            t = int(ts[i])
            if t - lastt < cooldown:
                continue
            lastt = t
            rec = dict(market=market, symbol=s, th=th, ts=t, day=C.day_str(int(d["days"][i]), market),
                       hour=str(int(d["mins"][i] // 60)), idx=int(i), gain30=float(g30[i]))
            # 사건 시점 상태
            rec["entry_px"] = float(ent_o[i]); rec["entry_ts"] = int(ts[i + 1])
            rec["ret_5"] = f["ret_5"][i]; rec["ret_15"] = f["ret_15"][i]
            rec["ret_30"] = f["ret_30"][i]; rec["ret_60"] = f["ret_60"][i]
            rec["done_before"] = float(f["ret_30"][i]) if np.isfinite(f["ret_30"][i]) else np.nan
            rec["turnover_60"] = f["turnover_60"][i]
            rec["atr_pct_60"] = f["atr_pct_60"][i]
            rec["turnover_ok"] = int(np.isfinite(f["turnover_60"][i]) and f["turnover_60"][i] >= turnover_floor)
            rec["elig"] = int(np.isfinite(f["turnover_60"][i]) and f["turnover_60"][i] >= turnover_floor
                              and c[i] >= price_floor and i >= C.MIN_HIST)
            # 사건 전 시점 특징(-5/-15/-30/-60봉)
            for lag in (5, 10, 15, 20, 30, 45, 60):
                j = i - lag
                for k in ("ret_5", "ret_15", "ret_30", "ret_60", "volx_5", "volx_15", "tv_z2",
                          "rng_60", "rel30", "dist_hi60", "close_pos_5", "log_turnover", "pos240",
                          "rng_15", "range_comp_15_120", "voldry_60_240", "ma20_gap"):
                    rec[f"p{lag}_{k}"] = float(f[k][j]) if j >= 0 and np.isfinite(f[k][j]) else np.nan
            # 결과
            ses = sends.get(int(d["days"][i]))
            lab = C.labels(ts, h, l, c, i, rec["entry_ts"], rec["entry_px"], ses, data_end)
            for H in (30, 60, 120):
                rec[f"fmax{H}"] = lab[H]["fmax"]; rec[f"fmin{H}"] = lab[H]["fmin"]
                rec[f"fret{H}"] = lab[H]["fret"]; rec[f"st{H}"] = lab[H]["status"]
            ft = lab["first_touch"]
            for kk in ("t2", "t3", "t5", "t_adv"):
                rec[kk] = ft.get(kk, np.nan)
            rec["race"] = ft["race"]
            rec["lo20"] = float(np.min(l[max(0, i - 19):i + 1]))
            rec["hi120"] = float(np.max(h[i + 1:i + 121])) if i + 1 < m else np.nan
            out.append(rec)
    return out


def pop_row(market, s, d, f, fr, ent_o, sends, data_end, i):
    """무편향 모집단 표본(모든 적격봉) — 규칙 정밀도·알림예산 계산용."""
    rec = dict(market=market, symbol=s, ts=int(d["ts"][i]), day=C.day_str(int(d["days"][i]), market),
               hour=str(int(d["mins"][i] // 60)), entry_px=float(ent_o[i]))
    for k in FEATS:
        rec[k] = float(f[k][i]) if np.isfinite(f[k][i]) else np.nan
    ses = sends.get(int(d["days"][i]))
    lab = C.labels(d["ts"], d["h"], d["l"], d["c"], i, int(d["ts"][i + 1]), float(ent_o[i]), ses, data_end)
    for H in (30, 60, 120):
        rec[f"fmax{H}"] = lab[H]["fmax"]; rec[f"fret{H}"] = lab[H]["fret"]
    rec["fmin60"] = lab[60]["fmin"]
    rec["race"] = lab["first_touch"]["race"]
    rec["t2"] = lab["first_touch"].get("t2", np.nan)
    rec["t5"] = lab["first_touch"].get("t5", np.nan)
    return rec


def ctrl_row(market, s, d, f, fr, ent_o, sends, data_end, i):
    rec = dict(market=market, symbol=s, ts=int(d["ts"][i]), day=C.day_str(int(d["days"][i]), market),
               hour=str(int(d["mins"][i] // 60)), entry_px=float(ent_o[i]))
    for k in FEATS:
        rec[k] = float(f[k][i]) if np.isfinite(f[k][i]) else np.nan
    ses = sends.get(int(d["days"][i]))
    lab = C.labels(d["ts"], d["h"], d["l"], d["c"], i, int(d["ts"][i + 1]), float(ent_o[i]), ses, data_end)
    rec["fmax60"] = lab[60]["fmax"]; rec["fret120"] = lab[120]["fret"]
    rec["race"] = lab["first_touch"]["race"]
    rec["t2"] = lab["first_touch"].get("t2", np.nan)
    return rec


# ─────────────────────────────────────────────────────────── 청산 시뮬
def _win(ts, entry_ts, H, sess_end, data_end):
    return C._win_bounds(ts, entry_ts, H, sess_end, data_end)


def exit_variants(ts, o, h, l, c, j0, entry_px, atr_pct, sess_end, data_end,
                  atr_mult=1.5, trail_mult=1.0, prior_bars=20):
    """동일 진입에서 청산규칙별 손익(비용 전 %). 진입봉 j0(진입가 기준)부터 관측."""
    res = {}

    def time_exit(H, tag):
        k, te, oe, st = _win(ts, int(ts[j0]), H, sess_end, data_end)
        if k < j0:
            res[tag] = dict(net=np.nan, exit_ts=np.nan, hold=np.nan, reason=st)
            return
        res[tag] = dict(net=(float(c[k]) / entry_px - 1.0) * 100.0, exit_ts=int(ts[k] + 60),
                        hold=float(ts[k] + 60 - ts[j0]) / 60.0,
                        reason="SESSION_END" if st == "CENSORED" else "TIME")

    time_exit(60, "FIX60")
    time_exit(120, "FIX120")

    k120, _, _, st120 = _win(ts, int(ts[j0]), 120, sess_end, data_end)
    if k120 < j0:
        for tag in ("TP2SL15", "PRIORLOW", "TRAIL", "BE_TRAIL", "TP2_TRAIL"):
            res[tag] = dict(net=np.nan, exit_ts=np.nan, hold=np.nan, reason=st120)
        return res
    seg_o, seg_h, seg_l, seg_c = o[j0:k120 + 1], h[j0:k120 + 1], l[j0:k120 + 1], c[j0:k120 + 1]
    seg_t = ts[j0:k120 + 1]
    n = seg_c.size
    tp = entry_px * 1.02
    sl = entry_px * 0.985

    def px_at(k, stop_px):
        """지정가 청산: 갭이면 시가, 아니면 정지가."""
        return min(stop_px, float(seg_o[k])) if float(seg_o[k]) < stop_px else stop_px

    # 1) TP2/SL1.5 (기존) — SL 우선 보수
    hit_sl = np.flatnonzero(seg_l <= sl); hit_tp = np.flatnonzero(seg_h >= tp)
    a = int(hit_sl[0]) if hit_sl.size else 10 ** 9
    b = int(hit_tp[0]) if hit_tp.size else 10 ** 9
    if a == b == 10 ** 9:
        res["TP2SL15"] = dict(net=(float(seg_c[-1]) / entry_px - 1.0) * 100.0, exit_ts=int(seg_t[-1] + 60),
                              hold=float(seg_t[-1] + 60 - ts[j0]) / 60.0, reason="TIME")
    elif a <= b:
        res["TP2SL15"] = dict(net=(px_at(a, sl) / entry_px - 1.0) * 100.0, exit_ts=int(seg_t[a] + 60),
                              hold=float(seg_t[a] + 60 - ts[j0]) / 60.0, reason="SL")
    else:
        res["TP2SL15"] = dict(net=(px_at(b, tp) / entry_px - 1.0) * 100.0, exit_ts=int(seg_t[b] + 60),
                              hold=float(seg_t[b] + 60 - ts[j0]) / 60.0, reason="TP")

    # 2) 직전 20봉 저점 이탈
    lo_prior = float(np.min(l[max(0, j0 - prior_bars):j0])) if j0 > 0 else float(seg_l[0])
    lvl = lo_prior * 0.999
    hit = np.flatnonzero(seg_l <= lvl)
    if hit.size:
        k = int(hit[0])
        res["PRIORLOW"] = dict(net=(px_at(k, lvl) / entry_px - 1.0) * 100.0, exit_ts=int(seg_t[k] + 60),
                               hold=float(seg_t[k] + 60 - ts[j0]) / 60.0, reason="PRIORLOW")
    else:
        res["PRIORLOW"] = dict(net=(float(seg_c[-1]) / entry_px - 1.0) * 100.0, exit_ts=int(seg_t[-1] + 60),
                               hold=float(seg_t[-1] + 60 - ts[j0]) / 60.0, reason="TIME")

    # 3) ATR 추적(trailing from running max, 초기 손절 = 진입가 - atr_mult*ATR)
    if np.isfinite(atr_pct) and atr_pct > 0:
        step = atr_mult * atr_pct / 100.0 * entry_px      # 가격 단위
        stop = entry_px - step
        runmax = entry_px
        ex = None
        for k in range(n):
            if k > 0:
                stop = max(stop, runmax - step)
            if float(seg_l[k]) <= stop:
                ex = (k, px_at(k, stop), "TRAIL")
                break
            runmax = max(runmax, float(seg_h[k]))
        if ex is None:
            res["TRAIL"] = dict(net=(float(seg_c[-1]) / entry_px - 1.0) * 100.0, exit_ts=int(seg_t[-1] + 60),
                                hold=float(seg_t[-1] + 60 - ts[j0]) / 60.0, reason="TIME")
        else:
            k, px, rs = ex
            res["TRAIL"] = dict(net=(px / entry_px - 1.0) * 100.0, exit_ts=int(seg_t[k] + 60),
                                hold=float(seg_t[k] + 60 - ts[j0]) / 60.0, reason=rs)
    else:
        res["TRAIL"] = dict(net=np.nan, exit_ts=np.nan, hold=np.nan, reason="NO_ATR")

    # 4) 본전 보호 후 ATR 추적(진입 +0.8% 도달 시 손절을 진입가로)
    step = (trail_mult * atr_pct / 100.0 * entry_px) if (np.isfinite(atr_pct) and atr_pct > 0) else np.nan
    if np.isfinite(step) and step > 0:
        stop = entry_px * 0.985
        runmax = entry_px
        armed = False
        ex = None
        for k in range(n):
            if float(seg_h[k]) >= entry_px * 1.008:
                armed = True
            if armed:
                stop = max(stop, entry_px, runmax - step)
            if float(seg_l[k]) <= stop:
                ex = (k, px_at(k, stop), "BE_TRAIL"); break
            runmax = max(runmax, float(seg_h[k]))
        if ex is None:
            res["BE_TRAIL"] = dict(net=(float(seg_c[-1]) / entry_px - 1.0) * 100.0, exit_ts=int(seg_t[-1] + 60),
                                   hold=float(seg_t[-1] + 60 - ts[j0]) / 60.0, reason="TIME")
        else:
            k, px, rs = ex
            res["BE_TRAIL"] = dict(net=(px / entry_px - 1.0) * 100.0, exit_ts=int(seg_t[k] + 60),
                                   hold=float(seg_t[k] + 60 - ts[j0]) / 60.0, reason=rs)
    else:
        res["BE_TRAIL"] = dict(net=np.nan, exit_ts=np.nan, hold=np.nan, reason="NO_ATR")

    # 5) TP2 절반 익절 + 나머지 ATR 추적
    if np.isfinite(atr_pct) and atr_pct > 0 and hit_tp.size:
        kt = int(hit_tp[0])
        step2 = 1.0 * atr_pct / 100.0 * entry_px
        stop = entry_px; runmax = entry_px; ex = None
        for k in range(kt, n):
            if k > kt:
                stop = max(stop, runmax - step2)
            if float(seg_l[k]) <= stop:
                ex = (k, px_at(k, stop)); break
            runmax = max(runmax, float(seg_h[k]))
        tail = (ex[1] / entry_px - 1.0) * 100.0 if ex else (float(seg_c[-1]) / entry_px - 1.0) * 100.0
        kend = ex[0] if ex else n - 1
        res["TP2_TRAIL"] = dict(net=0.5 * 2.0 + 0.5 * tail, exit_ts=int(seg_t[kend] + 60),
                                hold=float(seg_t[kend] + 60 - ts[j0]) / 60.0, reason="TP2_TRAIL")
    else:
        base = res["TRAIL"]
        res["TP2_TRAIL"] = dict(net=base["net"], exit_ts=base["exit_ts"], hold=base["hold"], reason="NO_TP")
    return res


def matched_diff(ev, ctrl, keys, feats):
    """유동성·변동성 십분위(×hour) 층화 대조군 대비 표준화 평균차(사건−대조)."""
    import pandas as pd
    def prep(d, is_ev):
        x = d.copy()
        x["liq_q"] = pd.qcut(x["log_turnover"], 10, labels=False, duplicates="drop")
        x["vol_q"] = pd.qcut(x["rng_60"], 10, labels=False, duplicates="drop")
        x["cell"] = x["liq_q"].astype(str) + "|" + x["vol_q"].astype(str) + "|" + x["hour"].astype(str)
        x["is_ev"] = is_ev
        return x
    a = prep(pd.DataFrame(ev), 1); b = prep(pd.DataFrame(ctrl), 0)
    out = {}
    for k in feats:
        av = a[k].astype(float); bv = b[k].astype(float)
        # 층화: 대조군 셀 평균으로 사건을 조정
        cm = b.groupby("cell")[k].mean()
        am = a.groupby("cell")[k].mean()
        common = am.index.intersection(cm.index)
        diff = float(np.nanmean(am.loc[common].values - cm.loc[common].values)) if len(common) else np.nan
        sd = float(bv.std())
        out[k] = dict(ev_mean=float(np.nanmean(av)), ctrl_mean=float(np.nanmean(bv)),
                      adj_diff=diff, smd=diff / sd if sd and np.isfinite(diff) else None,
                      cells=int(len(common)))
    return out
