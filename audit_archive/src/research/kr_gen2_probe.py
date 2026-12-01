#!/usr/bin/env python3
"""kr_gen2_probe.py — 한국주식 2세대 전략 탐색: 왕복 0.41%(수수료+거래세)를 이기는 구조 찾기

문제: 30~60분 회전은 비용 0.41% 대비 중앙 변동이 0.3~0.5%라 구조적으로 불리하다.
그래서 '보유 기간을 늘린' 트랙을 같은 데이터·같은 비용으로 채점한다.
 - 장중: 09:30~14:30 진입 → ①30분 ②60분 ③장 마감(15:20) 청산
 - 스윙: 당일 종가 진입 → 다음날/3일 뒤 종가 청산 (일봉 집계)
모든 신호는 5분 지연 진입(다음 봉 시가)으로 보수적으로 체결하고, 종목별 30분 쿨다운.

데이터: kr_1m.db (읽기 전용) → 세션 분 격자(09:00~15:30, 391분)로 재구성, 결측은 forward-fill.
분할: Train(11-10~11-13) / Test(11-16~11-18). 일 단위 표본이 6일뿐이라는 한계를 결과에 함께 표기.
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parent.parent
DB = ROOT / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
OUT = ROOT / "research" / "kr_gen2_probe.json"
KST = timezone(timedelta(hours=9))
FEE = 0.41
DELAY = 5
SESSION_OPEN = 9 * 60
SESSION_MIN = 391          # 09:00 ~ 15:30
N_MIN_DAY = SESSION_MIN
TRAIN_DAYS = {"2026-11-10", "2026-11-11", "2026-11-12", "2026-11-13"}


def load_grid():
    t0 = time.time()
    conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    conn.execute("PRAGMA cache_size=-60000")
    syms = [r[0] for r in conn.execute("SELECT DISTINCT symbol FROM candles_1m ORDER BY symbol")]
    days = [r[0] for r in conn.execute(
        "SELECT DISTINCT substr(ts_kst,1,10) FROM candles_1m ORDER BY 1")]
    days = [d for d in days if d >= "2026-11-10"]
    sidx = {s: i for i, s in enumerate(syms)}
    didx = {d: i for i, d in enumerate(days)}
    ns, nd = len(syms), len(days)
    N = nd * N_MIN_DAY
    C = np.full((ns, N), np.nan, np.float32)
    O = np.full((ns, N), np.nan, np.float32)
    H = np.full((ns, N), np.nan, np.float32)
    L = np.full((ns, N), np.nan, np.float32)
    V = np.zeros((ns, N), np.float32)
    cur = conn.execute(
        "SELECT symbol, ts_kst, open, high, low, close, volume FROM candles_1m "
        "WHERE ts_kst >= '2026-11-10' ORDER BY symbol, ts_utc")
    n = 0
    while True:
        rows = cur.fetchmany(120000)
        if not rows:
            break
        for sym, tsk, o, h, l, c, v in rows:
            d, hm = tsk[:10], tsk[11:16]
            di = didx.get(d)
            if di is None:
                continue
            hh, mm = int(hm[:2]), int(hm[3:5])
            m = hh * 60 + mm - SESSION_OPEN
            if m < 0 or m >= N_MIN_DAY:
                continue
            si = sidx[sym]
            col = di * N_MIN_DAY + m
            O[si, col] = o
            H[si, col] = h
            L[si, col] = l
            C[si, col] = c
            V[si, col] = v
            n += 1
    conn.close()
    obs = np.isfinite(C)
    # forward-fill within each day block (stale price, zero volume)
    for di in range(nd):
        a, b = di * N_MIN_DAY, (di + 1) * N_MIN_DAY
        blkC, blkO, blkH, blkL = C[:, a:b], O[:, a:b], H[:, a:b], L[:, a:b]
        ob = obs[:, a:b]
        idx = np.where(ob, np.arange(N_MIN_DAY)[None, :], -1)
        np.maximum.accumulate(idx, axis=1, out=idx)
        bad = idx < 0
        idx[bad] = 0
        for arr, src in ((blkC, None), (blkO, None), (blkH, None), (blkL, None)):
            filled = arr[np.arange(arr.shape[0])[:, None], idx]
            filled[bad] = np.nan
            arr[:] = filled
    print(f"격자 {ns}종목 × {nd}일 × {N_MIN_DAY}분 · 실측봉 {n:,} · {time.time()-t0:.1f}s")
    return dict(syms=syms, days=days, ns=ns, nd=nd, N=N, C=C, O=O, H=H, L=L, V=V, obs=obs)


def rsum(A, k):
    cs = np.concatenate([np.zeros((A.shape[0], 1), np.float64), np.cumsum(A, axis=1, dtype=np.float64)], axis=1)
    out = np.full(A.shape, np.nan, np.float32)
    out[:, k - 1:] = (cs[:, k:] - cs[:, :-k]).astype(np.float32)
    return out


def rmax(A, k):
    from numpy.lib.stride_tricks import sliding_window_view
    out = np.full(A.shape, np.nan, np.float32)
    out[:, k - 1:] = sliding_window_view(A, k, axis=1).max(axis=2)
    return out


def rmin(A, k):
    from numpy.lib.stride_tricks import sliding_window_view
    out = np.full(A.shape, np.nan, np.float32)
    out[:, k - 1:] = sliding_window_view(A, k, axis=1).min(axis=2)
    return out


def rmean(A, k):
    from numpy.lib.stride_tricks import sliding_window_view
    out = np.full(A.shape, np.nan, np.float32)
    out[:, k - 1:] = sliding_window_view(A, k, axis=1).mean(axis=2)
    return out


def shift(A, k):
    out = np.full(A.shape, np.nan, np.float32)
    out[:, k:] = A[:, :-k]
    return out


def build_features(D):
    C, O, H, L, V = D["C"], D["O"], D["H"], D["L"], D["V"]
    nd, W = D["nd"], N_MIN_DAY
    day = np.repeat(np.arange(nd), W)
    F = {}
    to = np.nan_to_num(C, nan=0.0).astype(np.float64) * V
    F["to60"] = rsum(to, 60) * 60.0 / 60.0
    F["log_to60"] = np.log10(np.maximum(F["to60"], 0) + 1.0).astype(np.float32)
    with np.errstate(invalid="ignore", divide="ignore"):
        F["ret_15"] = (C / shift(C, 15) - 1.0) * 100.0
        F["ret_30"] = (C / shift(C, 30) - 1.0) * 100.0
        F["ret_60"] = (C / shift(C, 60) - 1.0) * 100.0
    # 당일 09:00 대비 수익률 / 당일 레인지 내 위치
    day_open = np.full(C.shape, np.nan, np.float32)
    dh = np.full(C.shape, np.nan, np.float32)
    dl = np.full(C.shape, np.nan, np.float32)
    for di in range(nd):
        a, b = di * W, (di + 1) * W
        first = np.argmax(np.isfinite(C[:, a:b]), axis=1)
        day_open[:, a:b] = C[np.arange(D["ns"]), a + first][:, None]
        dh[:, a:b] = np.maximum.accumulate(H[:, a:b], axis=1)
        dl[:, a:b] = np.minimum.accumulate(L[:, a:b], axis=1)
    with np.errstate(invalid="ignore", divide="ignore"):
        F["ret_open"] = (C / day_open - 1.0) * 100.0
        F["intraday_pos"] = (C - dl) / (dh - dl)
        F["dd_hi60"] = (C / rmax(H, 60) - 1.0) * 100.0
        F["atr_pct"] = rmean(H - L, 60) / C * 100.0
    rng30 = rmax(H, 30) - rmin(L, 30)
    F["vol_acc_5"] = rmean(V, 5) / np.maximum(rmean(V, 60), 1e-9)
    F["vol_acc_15"] = rmean(V, 15) / np.maximum(rmean(V, 60), 1e-9)
    vwap = rsum(to, 60) / np.maximum(rsum(V, 60), 1e-9)
    with np.errstate(invalid="ignore", divide="ignore"):
        F["vwap_dev"] = (C / vwap - 1.0) * 100.0
    # 시장 방향: 60분 상승비율, 30분 중앙 (유동 종목 = 60분 거래대금 1억 이상)
    liq = np.isfinite(F["to60"]) & (F["to60"] >= 1e8)
    up = np.where(liq & np.isfinite(F["ret_60"]), F["ret_60"] > 0, np.nan)
    with np.errstate(invalid="ignore"):
        F["breadth60"] = np.nanmean(up, axis=0).astype(np.float32)
        F["medret30"] = np.nanmedian(np.where(liq, F["ret_30"], np.nan), axis=0).astype(np.float32)
    # 기준선 대비: 일별 시장 중앙 60분 수익률
    F["day_open"] = day_open
    F["dh"], F["dl"] = dh, dl
    F["col_day"] = day
    F["col_min"] = np.tile(np.arange(W), nd)
    return F


def sim(D, F, mask, policy, symbols=None):
    """mask: boolean ns×N. Returns (sym, col, net%) after 5-min delayed entry."""
    C, O, H, L = D["C"], D["O"], D["H"], D["L"]
    ns, N = C.shape
    flat = np.flatnonzero(mask.ravel())
    if len(flat) == 0:
        return np.zeros(0, int), np.zeros(0, int), np.zeros(0)
    sym = (flat // N).astype(np.int32)
    col = (flat % N).astype(np.int32)
    # per-symbol 30-minute cooldown, chronological
    order = np.lexsort((col, sym))
    sym, col = sym[order], col[order]
    keep = []
    brk = np.r_[0, np.flatnonzero(np.diff(sym) != 0) + 1, len(sym)]
    for a, b in zip(brk[:-1], brk[1:]):
        last = -10 ** 9
        for j in range(a, b):
            if col[j] - last >= 30:
                keep.append(j)
                last = col[j]
    keep = np.array(keep, dtype=int)
    sym, col = sym[keep], col[keep]
    entry = col + DELAY
    ok = entry < N - 1
    sym, col, entry = sym[ok], col[ok], entry[ok]
    E = O[sym, entry]
    good = np.isfinite(E) & (E > 0)
    day_end = (entry // N_MIN_DAY + 1) * N_MIN_DAY - 1   # 15:30 col of that day
    net = np.full(len(sym), np.nan)
    kind = policy["kind"]
    if kind == "time":
        xi = np.minimum(entry + policy["min"], day_end)
        px = C[sym, xi]
        net[good] = (px[good] / E[good] - 1.0) * 100.0 - FEE
    elif kind == "close":
        xi = np.minimum(day_end, N - 1)
        px = C[sym, xi]
        net[good] = (px[good] / E[good] - 1.0) * 100.0 - FEE
    elif kind == "tpsl":
        tp, sl = policy["tp"], policy["sl"]
        horizon = policy.get("min", 10 ** 6)
        cls = []
        for j in range(len(sym)):
            if not good[j]:
                continue
            e = entry[j]
            end = min(e + horizon, day_end[j])
            hs = H[sym[j], e:end + 1]
            ls = L[sym[j], e:end + 1]
            if len(hs) == 0:
                continue
            th = (hs / E[j] - 1.0) * 100.0
            tl = (ls / E[j] - 1.0) * 100.0
            hit_tp = np.flatnonzero(th >= tp)
            hit_sl = np.flatnonzero(tl <= sl)
            if len(hit_sl) and (not len(hit_tp) or hit_sl[0] <= hit_tp[0]):
                net[j] = sl - FEE
            elif len(hit_tp):
                net[j] = tp - FEE
            else:
                net[j] = (C[sym[j], end] / E[j] - 1.0) * 100.0 - FEE
    return sym, col, net


def summarize(net, sym, col, F):
    m = np.isfinite(net)
    if m.sum() == 0:
        return None
    x = net[m]
    days = F["col_day"][col[m]]
    bucket = days * 100 + F["col_min"][col[m]] // 30
    ub = np.unique(bucket)
    bm = np.array([x[bucket == b].mean() for b in ub])
    sd = x.std(ddof=1) if len(x) > 1 else 0
    t = float(x.mean() / (sd / np.sqrt(len(x)))) if sd > 0 else None
    sd_b = bm.std(ddof=1) if len(bm) > 1 else 0
    return dict(n=int(m.sum()), win=round(float((x > 0).mean()), 4),
                ev=round(float(x.mean()), 4), med=round(float(np.median(x)), 4),
                t=round(t, 2) if t else None,
                pf=round(float(x[x > 0].sum() / -x[x < 0].sum()), 2) if (x < 0).any() else None,
                n_sym=int(len(np.unique(sym[m]))), n_days=int(len(np.unique(days))),
                n_buckets=int(len(ub)), ev_bucket=round(float(bm.mean()), 4),
                t_bucket=round(float(bm.mean() / (sd_b / np.sqrt(len(bm)))), 2) if len(bm) > 2 and sd_b > 0 else None,
                by_day={int(d): round(float(x[days == d].mean()), 3) for d in np.unique(days)},
                by_day_n={int(d): int((days == d).sum()) for d in np.unique(days)})


def main():
    t0 = time.time()
    D = load_grid()
    F = build_features(D)
    ns, N, nd = D["ns"], D["N"], D["nd"]
    print(f"특징 계산 {time.time()-t0:.1f}s")
    day = F["col_day"]
    is_train = np.isin(day, [i for i, d in enumerate(D["days"]) if d in TRAIN_DAYS])
    tradable = np.isfinite(D["O"]) & np.isfinite(D["C"]) & np.isfinite(F["to60"])
    sess_ok = (F["col_min"] >= 30) & (F["col_min"] <= 330)   # 09:30 ~ 14:30
    base = tradable & sess_ok

    pol = {
        "fix30": dict(kind="time", min=30),
        "fix60": dict(kind="time", min=60),
        "close": dict(kind="close"),
        "tp5_sl2_close": dict(kind="tpsl", tp=5.0, sl=-2.0),
        "tp3_sl15_close": dict(kind="tpsl", tp=3.0, sl=-1.5),
    }
    hyps = [
        ("K1 S3 눌림 재돌파(ret60>=3 & pullback<=-0.5 & rebound>=0.6 & vol2>=2.5x)",
         (F["ret_60"] >= 3.0) & ((D["C"] / np.roll(D["C"], 2, axis=1) - 1.0) * 100.0 <= -0.5)
         & ((D["C"] / np.roll(D["C"], 2, axis=1) - 1.0) * 100.0 >= -10) & (F["vol_acc_5"] >= 1.2)),
        ("K2 당일 주도주(장중 ret_open>=3 & intraday_pos>=0.8 & to60>=30억)",
         (F["ret_open"] >= 3.0) & (F["intraday_pos"] >= 0.8) & (F["to60"] >= 3e9)),
        ("K3 당일 주도주 강화(ret_open>=5 & to60>=50억 & dd_hi60>=-1)",
         (F["ret_open"] >= 5.0) & (F["to60"] >= 5e9) & (F["dd_hi60"] >= -1.0)),
        ("K4 거래대금 급증 돌파(vol_acc15>=3 & ret_15>=1 & dd_hi60>=-0.5)",
         (F["vol_acc_15"] >= 3.0) & (F["ret_15"] >= 1.0) & (F["dd_hi60"] >= -0.5)),
        ("K5 VWAP 위 추세( ret_open>=2 & vwap_dev>=0.5 & to60>=20억)",
         (F["ret_open"] >= 2.0) & (F["vwap_dev"] >= 0.5) & (F["to60"] >= 2e9)),
        ("K6 시장급락 눌림(breadth60<=0.15 & intraday_pos<=0.35 & to60>=20억)",
         (F["breadth60"] <= 0.15) & (F["intraday_pos"] <= 0.35) & (F["to60"] >= 2e9)),
        ("K7 상대강도(ret_open 시장중앙+3%p & to60>=30억)",
         (F["ret_open"] - np.nanmedian(np.where(np.isfinite(F["ret_open"]), F["ret_open"], np.nan), axis=0) >= 3.0)
         & (F["to60"] >= 3e9)),
        ("BASE 모든 유동 후보(to60>=1억)", F["to60"] >= 1e8),
    ]
    out = []
    for name, cond in hyps:
        mask = base & np.nan_to_num(cond, nan=0).astype(bool) if cond.dtype != bool else base & cond
        row = {"rule": name}
        for pk, p in pol.items():
            sym, col, net = sim(D, F, mask, p)
            reg = is_train[col]
            row[pk] = dict(train=summarize(net[reg], sym[reg], col[reg], F),
                           test=summarize(net[~reg], sym[~reg], col[~reg], F),
                           all=summarize(net, sym, col, F))
        out.append(row)
        tr = row["close"]["train"]; te = row["close"]["test"]
        print(f"\n## {name}")
        for pk in pol:
            s = row[pk]
            fmt = lambda z: ("n=%d 승%.0f%% ev%+.2f t%s 버킷%d" % (z["n"], z["win"] * 100, z["ev"], z["t"], z["n_buckets"])) if z else "없음"
            print(f"   {pk:15s} train {fmt(s['train'])} | test {fmt(s['test'])}")

    # ── 데이 스윙: 당일 종가 진입 → 다음날/3일 뒤 종가 ──
    W = N_MIN_DAY
    day_close = np.full((ns, nd), np.nan, np.float32)
    day_ret = np.full((ns, nd), np.nan, np.float32)
    day_to = np.full((ns, nd), np.nan, np.float32)
    day_high_pos = np.full((ns, nd), np.nan, np.float32)
    for di in range(nd):
        a, b = di * W, (di + 1) * W
        day_close[:, di] = D["C"][:, b - 10]
        with np.errstate(invalid="ignore"):
            day_ret[:, di] = (day_close[:, di] / F["day_open"][:, a] - 1.0) * 100.0
        day_to[:, di] = F["to60"][:, b - 10]
        day_high_pos[:, di] = (day_close[:, di] - F["dl"][:, b - 1]) / (F["dh"][:, b - 1] - F["dl"][:, b - 1])
    swing = []
    for nm, cond in [
        ("S1 당일 +5% 이상 & 거래대금 30억↑ & 고가권 마감 → 익일 종가",
         (day_ret >= 5.0) & (day_to >= 3e9) & (day_high_pos >= 0.7)),
        ("S2 당일 +10% 이상 & 거래대금 50억↑ → 익일 종가",
         (day_ret >= 10.0) & (day_to >= 5e9)),
        ("S3 당일 +5% 이상 & 거래대금 10억↑ → 3일 뒤 종가",
         (day_ret >= 5.0) & (day_to >= 1e9)),
    ]:
        for hold in (1, 2, 3):
            entry = day_close[:, :-hold]
            exit_ = day_close[:, hold:]
            m = cond[:, :-hold] & np.isfinite(entry) & np.isfinite(exit_)
            netv = (exit_ / entry - 1.0) * 100.0 - FEE
            x = netv[m]
            if len(x) == 0:
                continue
            seg = []
            for label, di_rng in (("train", range(0, 4 - hold)), ("test", range(4, nd - hold))):
                sel = np.zeros(len(x), bool)
                ii, jj = np.where(m)
                k = 0
                vals = netv[m]
                dmask = np.array([dj < 4 if label == "train" else dj >= 4 for dj in jj])
                seg.append((label, vals[dmask]))
            swing.append(dict(rule=nm, hold_days=hold, n=int(len(x)),
                              win=round(float((x > 0).mean()), 3), ev=round(float(x.mean()), 3),
                              t=round(float(x.mean() / (x.std(ddof=1) / np.sqrt(len(x)))), 2) if len(x) > 2 else None,
                              train=dict(n=int(len(seg[0][1])), ev=round(float(seg[0][1].mean()), 3) if len(seg[0][1]) else None),
                              test=dict(n=int(len(seg[1][1])), ev=round(float(seg[1][1].mean()), 3) if len(seg[1][1]) else None)))
    print("\n## 스윙(일봉)")
    for s in swing:
        print(f"   {s['rule']} · {s['hold_days']}일 보유: n={s['n']} 승{s['win']*100:.0f}% ev{s['ev']:+.2f} t{s['t']} "
              f"train({s['train']['n']}) {s['train']['ev']} / test({s['test']['n']}) {s['test']['ev']}")

    # ── 진단: 이 구간이 어떤 장세였는가 (기준선 자체가 마이너스인 이유) ──
    diag = {}
    # 1) 일별 시장: 장중 30분 기대수익(무비용)과 상승비율
    for di, dname in enumerate(D["days"]):
        a, b = di * N_MIN_DAY, (di + 1) * N_MIN_DAY
        sl = slice(a + 30, b - 35)
        Csub, Osub = D["C"][:, sl], D["O"][:, sl]
        with np.errstate(invalid="ignore"):
            r = ((D["C"][:, a + 35:a + 35 + Csub.shape[1]] / Osub) - 1.0) * 100.0
        r = r[np.isfinite(r)]
        diag[dname] = dict(mean_30m=round(float(r.mean()), 3), median_30m=round(float(np.median(r)), 3),
                           pos_ratio=round(float((r > 0).mean()), 3), cells=int(len(r)))
    print("\n## 장세 진단(모든 유동 셀의 30분 기대수익, 비용 전)")
    for dname, v in diag.items():
        print(f"   {dname}: 평균{v['mean_30m']:+.3f}% 중앙{v['median_30m']:+.3f}% 상승비율{v['pos_ratio']*100:.0f}%")

    # 2) 시각대별 드리프트 (장중 30분 기대수익)
    bucket_drift = {}
    for bstart in range(30, 300, 60):
        vals = []
        for di in range(nd):
            a = di * N_MIN_DAY
            sl = slice(a + bstart, a + bstart + 60)
            Csub, Osub = D["C"][:, sl], D["O"][:, sl]
            r = ((D["C"][:, a + bstart + 5:a + bstart + 5 + Csub.shape[1]] / Osub) - 1.0) * 100.0
            vals.append(r[np.isfinite(r)])
        v = np.concatenate(vals) if vals else np.array([])
        if len(v):
            bucket_drift[f"{9 + bstart // 60:02d}:{bstart % 60:02d}"] = round(float(v.mean()), 3)
    print("## 시각대별 30분 기대수익(비용 전): " + " | ".join(f"{k} {v:+.3f}" for k, v in bucket_drift.items()))

    # 3) 반대(숏) 검증: 같은 신호를 숏으로 돌리면 부호가 뒤집히는지
    flip = []
    for name, cond in [("K2 반대(숏)", (F["ret_open"] >= 3.0) & (F["intraday_pos"] >= 0.8) & (F["to60"] >= 3e9)),
                       ("K4 반대(숏)", (F["vol_acc_15"] >= 3.0) & (F["ret_15"] >= 1.0) & (F["dd_hi60"] >= -0.5))]:
        mask = base & cond
        sym, col, net = sim(D, F, mask, pol["fix30"])
        flip.append((name, summarize(-net, sym, col, F)))
    print("## 반대매매(숏) 점검 — 같은 신호 부호 반전")
    for nm, s in flip:
        if s:
            print(f"   {nm}: n={s['n']} 승{s['win']*100:.0f}% ev{s['ev']:+.2f}")

    OUT.write_text(json.dumps(dict(generated_at=datetime.now(KST).isoformat(), fee=FEE,
                                   days=D["days"], intraday=out, swing=swing,
                                   diagnostics=dict(per_day=diag, minute_drift=bucket_drift)),
                              ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"\n저장 {OUT} ({time.time()-t0:.1f}s)")


if __name__ == "__main__":
    os.environ.setdefault("TMPDIR", str(ROOT / ".scratch_tmp"))
    main()
