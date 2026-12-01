#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""98차 — '10분+ 조용한 선행' 전용 라벨(labd) 기반 미시구조·조용한매집·동조화 특징 확장 패널 (읽기 전용).

P97 패널(`research/.p97/panel_*.npz`)은 라벨(lab0/labd)·순손익(net 8종)·기존 특징 33개를 담고 있으나
원시 OHLCV를 저장하지 않아 새 특징을 사후 계산할 수 없다. 따라서 **P97과 동일한 규칙**으로 다시 스캔하되
아래 36개 신규 인과 특징(룩어헤드 0)을 함께 저장한다.

신규 특징 (전부 t 시점까지 확정된 봉만 사용)
 (a) 매수압력/흡수 프록시 12: clv5 clv15 clvw5 lws5 lws15 udtv5 udtv15 udn15 er5 er15 body5 vwapd5
 (b) 조용한 매집 10: qa5 qa15 qa30 tvr5 tvr15 rngsq5 rngsq15 tvslope15 nz15 chg15
 (b') 압력 변화 2: clvdif lwsdif
 (c) 동시간대 동조화 12: mkt5 mkt15 mkt60 br5 lead5 lead15 lag5 lag15 rk5 rk15 mkacc nxs

경계: 모든 DB mode=ro (KR/US는 shim도 query_only). 운영 쓰기 0.
산출: research/.p98/panel_{MKT}.npz · build_meta.json
"""
from __future__ import annotations

import datetime as dt
import json
import os
import sqlite3
import sys
import time

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
sys.path.insert(0, os.path.join(WS, "research"))
import online_evaluator as OE  # noqa: E402
import us_history as UH  # noqa: E402
import kr_history as KH  # noqa: E402

OUT = os.path.join(WS, "research", ".p98")
sys.path.insert(0, OUT)
KST = dt.timezone(dt.timedelta(hours=9))
KS = [2, 3, 5]
HOLD = 60
HOLD2 = 120
BATCH = 150
WARM = 60

MARKETS = {
    "UP": dict(src="sqlite",
               db=os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.replica.db"),
               table="candles_1m", key="market", ts_expr="CAST(strftime('%s', ts_utc) AS INTEGER)",
               price_min=10.0, tv60_min=1e7, fee=0.0005, slip=0.0005),
    "KR": dict(src="kr", db=None, table="candles_1m_all", key="symbol", ts_expr="ts_utc",
               price_min=1000.0, tv60_min=5e7, fee=0.0010, slip=0.0005),
    "US": dict(src="us", db=None, table="candles_1m_all", key="symbol", ts_expr="ts_utc",
               price_min=1.0, tv60_min=1e5, fee=0.0005, slip=0.0005),
}

FN = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "z_ret15", "pct5", "vol_ratio", "z_vol", "vcontract",
      "range_pos", "dist_high60", "log_tv60", "ret_from_open", "up_frac10", "tv5_share", "prior15", "ret1_sum5"]
XN = ["r1", "r3", "r10", "tv1", "tv3", "tv5", "tv15", "tv30", "log_tv60x", "tvacc", "dist_dh", "daypos"]
FULL = FN + XN + ["rs60", "rs15", "breadth"]

NEWN = ["clv5", "clv15", "clvw5", "lws5", "lws15", "udtv5", "udtv15", "udn15", "er5", "er15", "body5", "vwapd5",
        "qa5", "qa15", "qa30", "tvr5", "tvr15", "rngsq5", "rngsq15", "tvslope15", "nz15", "chg15", "clvdif", "lwsdif",
        "mkt5", "mkt15", "mkt60", "br5", "lead5", "lead15", "lag5", "lag15", "rk5", "rk15", "mkacc", "nxs"]


def log(*a):
    print(*a, flush=True)


def open_conn(cfg):
    if cfg["src"] == "us":
        return UH.connect_us()
    if cfg["src"] == "kr":
        return KH.connect_kr()
    c = sqlite3.connect(f"file:{cfg['db']}?mode=ro", uri=True, timeout=60)
    c.execute("pragma busy_timeout=60000")
    c.execute("pragma temp_store=MEMORY")
    return c


def iter_batches(mkt):
    cfg = MARKETS[mkt]
    t0 = time.time()
    con = open_conn(cfg)
    try:
        key, table = cfg["key"], cfg["table"]
        syms = sorted(str(r[0]) for r in con.execute(f"select distinct {key} from {table}"))
        log(f"[{mkt}] 심볼 {len(syms)}")
        for i in range(0, len(syms), BATCH):
            chunk = syms[i:i + BATCH]
            ph = ",".join("?" * len(chunk))
            q = (f"select {key} as s, {cfg['ts_expr']} as ts, open, high, low, close, volume from {table} "
                 f"where {key} in ({ph}) order by {key}, ts")
            df = pd.read_sql_query(q, con, params=chunk)
            if df.empty:
                continue
            df["tv"] = df["close"] * df["volume"]
            out = {}
            for m, g in df.groupby("s", sort=False):
                out[str(m)] = dict(ts=g["ts"].to_numpy(np.int64), o=g["open"].to_numpy(float),
                                   h=g["high"].to_numpy(float), l=g["low"].to_numpy(float),
                                   c=g["close"].to_numpy(float), v=g["volume"].to_numpy(float),
                                   tv=g["tv"].to_numpy(float))
            del df
            if (i // BATCH) % 10 == 0:
                log(f"[{mkt}] batch {i // BATCH + 1}/{(len(syms) - 1) // BATCH + 1} · {round(time.time() - t0)}s")
            yield out
    finally:
        con.close()


def win_stats(hs, ls, ix, a, b):
    w = b - a + 1
    mx = pd.Series(hs).rolling(w, min_periods=w).max().to_numpy()[ix + b]
    mn = pd.Series(ls).rolling(w, min_periods=w).min().to_numpy()[ix + b]
    ok = (ix + b) < len(hs)
    mx = np.where(ok & np.isfinite(mx), mx, np.nan)
    mn = np.where(ok & np.isfinite(mn), mn, np.nan)
    return mx, mn


def touch_profile(hs, ls, ix, d, ent, levels_up, level_dn, w):
    n = len(ix)
    jt = {lv: np.zeros(n, np.int16) for lv in levels_up}
    jd = np.zeros(n, np.int16)
    cmax = np.full(n, -np.inf)
    cmin = np.full(n, np.inf)
    L = len(hs)
    for j in range(1, w + 1):
        pos = ix + d + j
        valid = pos < L
        p = np.minimum(pos, L - 1)
        cmax = np.where(valid, np.maximum(cmax, hs[p]), cmax)
        cmin = np.where(valid, np.minimum(cmin, ls[p]), cmin)
        for lv in levels_up:
            hit = (jt[lv] == 0) & valid & (cmax >= ent * (1 + lv / 100.0))
            jt[lv][hit] = j
        hitd = (jd == 0) & valid & (cmin <= ent * (1 - level_dn / 100.0))
        jd[hitd] = j
    return jt, jd


def exit_net(exit_px, ent, fee, slip):
    return (((exit_px * (1 - fee) * (1 - slip)) / (ent * (1 + fee) * (1 + slip)) - 1.0) * 100.0)


def tp_sl_exit(ent, jt, jd, jtp, close_j, tp_pct):
    tpl = ent * (1 + tp_pct / 100.0)
    sll = ent * (1 - 3.0 / 100.0)
    hit_tp = (jt[tp_pct] > 0) & ((jd == 0) | (jt[tp_pct] < jd))
    return np.where(hit_tp, tpl, np.where(jd > 0, sll, close_j))


def _catx(parts):
    """메모리 절약형 연결: 조각을 소비하며 결과에 채우고 즉시 해제한다."""
    total = int(sum(len(p) for p in parts))
    out = np.empty((total,) + tuple(parts[0].shape[1:]), dtype=parts[0].dtype)
    pos = 0
    for i, p in enumerate(parts):
        n = len(p)
        out[pos:pos + n] = p
        parts[i] = None
        pos += n
    return out


def _pre(x):
    return np.concatenate([[0.0], np.cumsum(np.asarray(x, dtype=np.float64))])


def _wsum(p, i, k):
    a = np.maximum(i - k + 1, 0)
    return p[i + 1] - p[a]


def new_feats_within(o, h, l, c, v, tv, i):
    """t까지 인과인 미시구조·조용한매집 24개 특징."""
    eps = 1e-12
    rng = (h - l) / np.maximum(c, eps)
    clv = np.where(h > l, (2 * c - h - l) / np.maximum(h - l, eps), 0.0)
    upf = (c > o).astype(float)
    body = (c - o) / np.maximum(c, eps)
    lw = np.maximum(np.minimum(o, c) - l, 0.0)
    uw = np.maximum(h - np.maximum(o, c), 0.0)
    dc = np.abs(np.diff(c, prepend=c[0]))
    s = np.sign(np.diff(np.log(np.maximum(c, eps)), prepend=np.log(max(c[0], eps))))
    chg = (s != np.r_[s[0], s[:-1]]).astype(float)
    chg[0] = 0.0
    P_rng, P_tv, P_v = _pre(rng), _pre(tv), _pre(v)
    P_clv, P_clvt = _pre(clv), _pre(tv * clv)
    P_lw, P_uw = _pre(lw), _pre(uw)
    P_up, P_upv = _pre(upf), _pre(np.where(c > o, tv, 0.0))
    P_dnv = _pre(np.where(c < o, tv, 0.0))
    P_dc, P_body = _pre(dc), _pre(body)
    P_nz, P_chg = _pre((v > 0).astype(float)), _pre(chg)

    tv5, tv15, tv30, tv60 = (_wsum(P_tv, i, k) for k in (5, 15, 30, 60))
    v5 = _wsum(P_v, i, 5)
    rng5 = _wsum(P_rng, i, 5) / 5.0
    rng15 = _wsum(P_rng, i, 15) / 15.0
    rng30 = _wsum(P_rng, i, 30) / 30.0
    rng60 = _wsum(P_rng, i, 60) / 60.0
    clv5 = _wsum(P_clv, i, 5) / 5.0
    clv15 = _wsum(P_clv, i, 15) / 15.0
    clvw5 = _wsum(P_clvt, i, 5) / np.maximum(tv5, 1e-9)
    lw5, uw5 = _wsum(P_lw, i, 5), _wsum(P_uw, i, 5)
    lw15, uw15 = _wsum(P_lw, i, 15), _wsum(P_uw, i, 15)
    lws5 = lw5 / (lw5 + uw5 + 1e-9)
    lws15 = lw15 / (lw15 + uw15 + 1e-9)
    udtv5 = np.log((_wsum(P_upv, i, 5) + 1e-6) / (_wsum(P_dnv, i, 5) + 1e-6))
    udtv15 = np.log((_wsum(P_upv, i, 15) + 1e-6) / (_wsum(P_dnv, i, 15) + 1e-6))
    udn15 = _wsum(P_up, i, 15) / 15.0
    er5 = np.abs(c[i] - c[np.maximum(i - 5, 0)]) / np.maximum(_wsum(P_dc, i, 5), 1e-12)
    er15 = np.abs(c[i] - c[np.maximum(i - 15, 0)]) / np.maximum(_wsum(P_dc, i, 15), 1e-12)
    body5 = _wsum(P_body, i, 5) / 5.0
    vwapd5 = c[i] / np.maximum(tv5 / np.maximum(v5, 1e-9), 1e-12) - 1.0
    qa5 = (np.log(np.maximum(12.0 * tv5 / np.maximum(tv60, 1e-9), 1e-12))
           - np.log(np.maximum(rng5 / np.maximum(rng60, 1e-12), 1e-12)))
    qa15 = (np.log(np.maximum(4.0 * tv15 / np.maximum(tv60, 1e-9), 1e-12))
            - np.log(np.maximum(rng15 / np.maximum(rng60, 1e-12), 1e-12)))
    qa30 = (np.log(np.maximum(2.0 * tv30 / np.maximum(tv60, 1e-9), 1e-12))
            - np.log(np.maximum(rng30 / np.maximum(rng60, 1e-12), 1e-12)))
    tvr5 = np.clip(12.0 * tv5 / np.maximum(tv60, 1e-9), 0, 50)
    tvr15 = np.clip(4.0 * tv15 / np.maximum(tv60, 1e-9), 0, 50)
    rngsq5 = rng5 / np.maximum(rng60, 1e-12)
    rngsq15 = rng15 / np.maximum(rng60, 1e-12)
    nz15 = _wsum(P_nz, i, 15) / 15.0
    chg15 = _wsum(P_chg, i, 15) / 15.0
    clvdif = clv5 - clv15
    lwsdif = lws5 - lws15
    idx15 = i[:, None] - 14 + np.arange(15)[None, :]
    mat = tv[idx15]
    rk = mat.argsort(1).argsort(1).astype(np.float64) + 1.0
    d = rk - np.arange(1, 16)[None, :]
    tvslope15 = 1.0 - 6.0 * (d * d).sum(1) / (15.0 * (15.0 ** 2 - 1.0))
    cols = [clv5, clv15, clvw5, lws5, lws15, udtv5, udtv15, udn15, er5, er15, body5, vwapd5,
            qa5, qa15, qa30, tvr5, tvr15, rngsq5, rngsq15, tvslope15, nz15, chg15, clvdif, lwsdif]
    return np.stack(cols, 1).astype(np.float32)


def cross_feats(ts, ret5, ret15, ret60, log_tv60):
    """동시간대(같은 ts) 단면 동조화 12개 — 같은 봉 시점 값만 사용(인과)."""
    df = pd.DataFrame({"ts": ts, "r5": (ret5 * 100.0).astype("float32"),
                       "r15": (ret15 * 100.0).astype("float32"), "r60": (ret60 * 100.0).astype("float32"),
                       "ltv": log_tv60.astype("float32")})
    g = df.groupby("ts", sort=False)
    mkt5 = g["r5"].transform("median").to_numpy()
    mkt15 = g["r15"].transform("median").to_numpy()
    mkt60 = g["r60"].transform("median").to_numpy()
    br5 = df.assign(u=(df["r5"] > 0).astype(float)).groupby("ts", sort=False)["u"].transform("mean").to_numpy()
    rk5 = g["r5"].rank(pct=True).to_numpy()
    rk15 = g["r15"].rank(pct=True).to_numpy()
    lead = g["ltv"].rank(pct=True).to_numpy() >= 0.9
    lead5 = df.assign(x=np.where(lead, df["r5"], np.nan)).groupby("ts", sort=False)["x"].transform("mean").to_numpy()
    lead15 = df.assign(x=np.where(lead, df["r15"], np.nan)).groupby("ts", sort=False)["x"].transform("mean").to_numpy()
    nxs = g["r5"].transform("size").to_numpy().astype(float)
    lag5 = lead5 - ret5 * 100.0
    lag15 = lead15 - ret15 * 100.0
    mkacc = mkt5 - mkt15 / 3.0
    small = nxs < 5
    out = np.empty((len(ts), 12), np.float32)
    for j, col in enumerate([mkt5, mkt15, mkt60, br5, lead5, lead15, lag5, lag15, rk5, rk15, mkacc,
                             np.log1p(nxs)]):
        out[:, j] = col.astype(np.float32)
    out[small] = np.nan
    return out


def build_market(mkt):
    t0 = time.time()
    cfg = MARKETS[mkt]
    acc = {k: [] for k in
           ["sym", "ts", "day", "tod", "F", "X", "NW", "c", "ent1", "ent3", "ent5", "lab0", "labd", "diag", "net"]}
    n_sym = n_seg = n_raw = 0
    sym_names = []
    for batch in iter_batches(mkt):
        for sym, a in batch.items():
            n_sym += 1
            sym_names.append(sym)
            ts, o, h, l, c, v, tv = a["ts"], a["o"], a["h"], a["l"], a["c"], a["v"], a["tv"]
            if len(ts) < 260:
                continue
            good = np.isfinite(o) & np.isfinite(h) & np.isfinite(l) & np.isfinite(c) & (c > 0)
            if not good.all():
                ts, o, h, l, c, v, tv = ts[good], o[good], h[good], l[good], c[good], v[good], tv[good]
            if len(ts) < 260:
                continue
            si = n_sym - 1
            pv = np.concatenate([[0.0], np.cumsum(tv)])
            for (s0, e0) in OE.segments(ts):
                L = e0 - s0
                if L < WARM + 5 + HOLD + 3:
                    continue
                n_seg += 1
                lt, lo_, lh, ll, lc, lv, ltv = (x[s0:e0] for x in (ts, o, h, l, c, v, tv))
                pl = pv[s0:e0 + 1] - pv[s0]
                idx = np.arange(WARM, L - 66, dtype=np.int64)
                if len(idx) == 0:
                    continue
                n_raw += len(idx)
                feats, _ = OE.compute_feats(mkt, lt, lo_, lh, ll, lc, lv, ltv, idx)
                dint, tod = OE.day_tod(mkt, lt[idx])
                sess = OE.sess_of(mkt, tod)
                tv60 = pl[idx + 1] - pl[idx - 59]
                price = lc[idx]
                base = ((price >= cfg["price_min"]) & (tv60 >= cfg["tv60_min"])
                        & (sess == ("24h" if mkt == "UP" else "reg")) & np.isfinite(feats[:, 3]))
                k = np.flatnonzero(base)
                if len(k) == 0:
                    continue
                ii = idx[k]
                ct = lc[ii]
                ent1 = lo_[ii + 1].astype(float)
                ent3 = lo_[ii + 3].astype(float)
                ent5 = lo_[ii + 5].astype(float)

                def ret(kk):
                    return (lc[ii] / lc[np.maximum(ii - kk, 0)] - 1.0) * 100.0
                r1, r3, r10 = ret(1), ret(3), ret(10)
                tv1 = pl[ii + 1] - pl[ii]
                tv3 = pl[ii + 1] - pl[np.maximum(ii - 2, 0)]
                tv5 = pl[ii + 1] - pl[np.maximum(ii - 4, 0)]
                tv15 = pl[ii + 1] - pl[np.maximum(ii - 14, 0)]
                tv30 = pl[ii + 1] - pl[np.maximum(ii - 29, 0)]
                tv60b = tv60[k]
                tvacc = tv5 / np.maximum(tv60b / 4.0, 1e-9)
                dint_all, _ = OE.day_tod(mkt, lt)
                dh = pd.Series(lh).groupby(dint_all).cummax().to_numpy()[ii]
                dl = pd.Series(ll).groupby(dint_all).cummin().to_numpy()[ii]
                dist_dh = (lc[ii] / np.maximum(dh, 1e-12) - 1.0) * 100.0
                daypos = (lc[ii] - dl) / np.maximum(dh - dl, 1e-9)
                extra = np.stack([r1, r3, r10, tv1, tv3, tv5, tv15, tv30, np.log1p(tv60b), tvacc,
                                  dist_dh, daypos], 1).astype(np.float32)
                nf = new_feats_within(lo_, lh, ll, lc, lv, ltv, ii)

                def pct(x, ref):
                    return (x / ref - 1.0) * 100.0
                mx_1_9, _ = win_stats(lh, ll, ii, 1, 9)
                mx_1_10, _ = win_stats(lh, ll, ii, 1, 10)
                mx_1_60, mn_1_60 = win_stats(lh, ll, ii, 1, 60)
                mx_10_40, _ = win_stats(lh, ll, ii, 10, 40)
                mx_10_60, _ = win_stats(lh, ll, ii, 10, 60)
                close_k = {kk: lc[np.minimum(ii + kk, len(lc) - 1)] for kk in (5, 10, 20, 30)}
                rem10 = win_stats(lh, ll, ii, 6, 15)[0]
                rem20 = win_stats(lh, ll, ii, 6, 25)[0]
                rem30 = win_stats(lh, ll, ii, 6, 35)[0]
                rem60, low60 = win_stats(lh, ll, ii, 6, 65)
                rem3_60 = win_stats(lh, ll, ii, 4, 63)[0]
                diag = np.stack([
                    pct(ent3, ct), pct(ent5, ct),
                    pct(close_k[5], ct), pct(close_k[10], ct), pct(close_k[20], ct), pct(close_k[30], ct),
                    pct(mx_1_9, ct), pct(mx_1_10, ct), pct(mx_1_60, ct),
                    pct(mx_10_40, ct), pct(mx_10_60, ct),
                    pct(rem10, ent5), pct(rem20, ent5), pct(rem30, ent5), pct(rem60, ent5),
                    pct(low60, ent5),
                    pct(rem3_60, ent3),
                ], 1).astype(np.float32)

                lab0 = np.stack([(mx_1_60 >= ct * (1 + K / 100.0)).astype(np.int8) for K in KS], 1)
                quiet = mx_1_9 < ct * 1.01
                labd = np.stack([((mx_10_40 >= ct * (1 + K / 100.0)) & quiet).astype(np.int8) for K in KS], 1)

                close1 = lc[np.minimum(ii + 1 + HOLD, len(lc) - 1)]
                close3 = lc[np.minimum(ii + 3 + HOLD, len(lc) - 1)]
                close5 = lc[np.minimum(ii + 5 + HOLD, len(lc) - 1)]
                ok1 = (ii + 1 + HOLD) < len(lc)
                ok3 = (ii + 3 + HOLD) < len(lc)
                ok5 = (ii + 5 + HOLD) < len(lc)
                close1 = np.where(ok1, close1, np.nan)
                close3 = np.where(ok3, close3, np.nan)
                close5 = np.where(ok5, close5, np.nan)

                jt1, jd1 = touch_profile(lh, ll, ii, 1, ent1, [3], 3.0, HOLD)
                jt3, jd3 = touch_profile(lh, ll, ii, 3, ent3, [3], 3.0, HOLD)
                jt5, jd5 = touch_profile(lh, ll, ii, 5, ent5, [1, 2, 3, 5], 3.0, HOLD2)

                n1h = exit_net(close1, ent1, cfg["fee"], cfg["slip"])
                n3h = exit_net(close3, ent3, cfg["fee"], cfg["slip"])
                n5h = exit_net(close5, ent5, cfg["fee"], cfg["slip"])
                n0tp3 = exit_net(tp_sl_exit(ent1, jt1, jd1, None, close1, 3), ent1, cfg["fee"], cfg["slip"])
                n3tp3 = exit_net(tp_sl_exit(ent3, jt3, jd3, None, close3, 3), ent3, cfg["fee"], cfg["slip"])
                jt5_60 = {lv: np.where(np.minimum(vv, 99) <= HOLD, np.minimum(vv, 99), 0) for lv, vv in jt5.items()}
                jd5_60 = np.where(np.minimum(jd5, 99) <= HOLD, np.minimum(jd5, 99), 0)
                n5tp3 = exit_net(tp_sl_exit(ent5, jt5_60, jd5_60, None, close5, 3), ent5, cfg["fee"], cfg["slip"])
                close5_120 = lc[np.minimum(ii + 5 + HOLD2, len(lc) - 1)]
                ok5b = (ii + 5 + HOLD2) < len(lc)
                close5_120 = np.where(ok5b, close5_120, np.nan)
                n5tp5_120 = exit_net(tp_sl_exit(ent5, jt5, jd5, None, close5_120, 5), ent5, cfg["fee"], cfg["slip"])
                fillj = np.zeros(len(ii), np.int16)
                cm = np.full(len(ii), np.inf)
                for j in range(1, 11):
                    pos = np.minimum(ii + j, len(lc) - 1)
                    cm = np.minimum(cm, ll[pos])
                    hit = (fillj == 0) & (cm <= ct)
                    fillj[hit] = j
                lim_exit_idx = ii + fillj + HOLD
                lim_ok = (fillj > 0) & (lim_exit_idx < len(lc))
                lim_exit = np.where(lim_ok, lc[np.minimum(lim_exit_idx, len(lc) - 1)], np.nan)
                n_lim = exit_net(lim_exit, ct, cfg["fee"], cfg["slip"])

                nets = np.stack([n1h, n3h, n5h, n0tp3, n3tp3, n5tp3, n5tp5_120, n_lim], 1).astype(np.float32)
                acc["sym"].append(np.full(len(ii), si, np.int32))
                acc["ts"].append(lt[ii].astype(np.int64))
                acc["day"].append(dint[k].astype(np.int64))
                acc["tod"].append(tod[k].astype(np.int16))
                acc["F"].append(feats[k])
                acc["X"].append(extra)
                acc["NW"].append(nf)
                acc["c"].append(ct.astype(np.float32))
                acc["ent1"].append(ent1.astype(np.float32))
                acc["ent3"].append(ent3.astype(np.float32))
                acc["ent5"].append(ent5.astype(np.float32))
                acc["lab0"].append(lab0)
                acc["labd"].append(labd)
                acc["diag"].append(diag)
                acc["net"].append(nets)

    out = {k: _catx(v) for k, v in acc.items()}
    del acc
    out["symbols"] = np.array(sym_names)
    df = pd.DataFrame({"ts": out["ts"], "r60": out["F"][:, 3].astype(float),
                       "r15": out["F"][:, 1].astype(float), "r5": out["F"][:, 0].astype(float)})
    g = df.groupby("ts")[["r60", "r15", "r5"]].median()
    breadth = df.assign(up=(df["r5"] > 0).astype(float)).groupby("ts")["up"].mean()
    key = pd.Series(out["ts"])
    out["rs60"] = (df["r60"].to_numpy(float) - key.map(g["r60"]).to_numpy(float)).astype(np.float32)
    out["rs15"] = (df["r15"].to_numpy(float) - key.map(g["r15"]).to_numpy(float)).astype(np.float32)
    out["breadth"] = key.map(breadth).to_numpy(float).astype(np.float32)
    _n = len(out["ts"])
    _nf = np.empty((_n, 36), np.float32)
    _nf[:, :24] = out["NW"]
    del out["NW"]
    _nf[:, 24:] = cross_feats(out["ts"], out["F"][:, 0], out["F"][:, 1], out["F"][:, 3], out["F"][:, 12])
    out["NF"] = _nf
    out["FN"] = np.array(FULL)
    out["NFN"] = np.array(NEWN)
    out["NETN"] = np.array(["h60_E1", "h60_E3", "h60_E5", "tp3sl3_E1", "tp3sl3_E3", "tp3sl3_E5",
                            "tp5sl3h120_E5", "limit_h60"])
    out["DIAGN"] = np.array(["d3", "d5", "cls5", "cls10", "cls20", "cls30", "fmax1_9", "fmax1_10", "fmax1_60",
                             "fmax10_40", "fmax10_60", "remE5_10", "remE5_20", "remE5_30", "remE5_60",
                             "lowE5_60", "remE3_60"])
    import p98_io
    p98_io.save_panel(mkt, out)
    days = pd.to_datetime(np.unique(out["day"]) * 86400, unit="s", utc=True).tz_convert(KST)
    meta = dict(market=mkt, rows=int(len(out["ts"])), raw_rows=int(n_raw), symbols=int(n_sym), segments=int(n_seg),
                fee_rt_pct=round((1 - (1 - cfg["fee"]) * (1 - cfg["slip"])) * 2 * 100, 4),
                price_min=cfg["price_min"], tv60_min=cfg["tv60_min"],
                source=("us_history.candles_1m_all" if cfg["src"] == "us" else
                        "kr_history.candles_1m_all" if cfg["src"] == "kr" else cfg["db"]),
                first_day=str(days[0].date()), last_day=str(days[-1].date()), n_days=int(len(days)),
                nan_share={nm: round(float(np.isnan(out["NF"][:, j]).mean()), 5) for j, nm in enumerate(NEWN)},
                uni_h60_E5=round(float(np.nanmean(out["net"][:, 2])), 4),
                base_labd3=round(float(out["labd"][:, 1].mean()), 5),
                base_labd5=round(float(out["labd"][:, 2].mean()), 5),
                seconds=round(time.time() - t0, 1))
    log(f"[{mkt}] 패널 {meta['rows']:,}행(원{meta['raw_rows']:,}) · 종목 {n_sym} · 구간 {n_seg} · "
        f"{meta['seconds']}s · {meta['first_day']}~{meta['last_day']} ({meta['n_days']}일) · "
        f"h60_E5 {meta['uni_h60_E5']} · labd5 {meta['base_labd5']}")
    return meta


def main(argv):
    os.makedirs(OUT, exist_ok=True)
    targets = argv[1:] or list(MARKETS)
    p = os.path.join(OUT, "build_meta.json")
    meta = json.load(open(p)) if os.path.exists(p) else {}
    for m in targets:
        meta[m] = build_market(m)
        json.dump(meta, open(p, "w"), ensure_ascii=False, indent=1)
    log(json.dumps(meta, ensure_ascii=False, indent=1)[:2000])


if __name__ == "__main__":
    main(sys.argv)
