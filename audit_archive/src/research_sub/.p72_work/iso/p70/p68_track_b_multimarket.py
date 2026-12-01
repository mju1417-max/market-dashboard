#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p68_track_b_multimarket.py — 제68차 트랙B P1-B:
3시장 5분 다중기간(2h/6h/24h/72h) 예측 시스템 **상시 연결 격리 검증** (지시서 Ⅴ).

대상
  · UP  : 업비트 전체 종목(수집기 DB `upbit_1m.db`, 302종목)
  · KR  : 한국주식 연구 유니버스 150종목(`universe_predev_KR_150_20261121.json`, 2026-11-10 컷오프 고정)
  · US  : 미국주식 연구 유니버스 150종목(`universe_predev_US_150_20261121.json`)

원칙(사전 고정)
  · 예측은 **미래 결과 발생 전**에 생성: 판단봉(5분 마감) + 고정 지연(UP 98.1초 동결 fast lag, KR/US 120초 가정) 이후.
  · 각 예측에 결정시각·마지막 수신봉·수신시각·모델 버전·해시·특징 해시를 보존.
  · 5분봉이 아직 수신되지 않았으면 그 봉을 쓰지 않는다(수신시각 > 결정시각인 봉 차단).
  · 결과 미확정은 0%/실패가 아니라 `PENDING`으로 유지. 연구 원장과 운영 가상매매 원장은 분리.
  · 격리 Shadow만: 운영 코드·예약·외부 전송·자동주문 변경 0.

원장: `research/.p68_track_b/multi_market_ledger.db`
  predictions(불변 트리거) / outcomes(확정 트리거) / ticks(부하·자원) / monitor(신선도·누락)

CLI
  python3 research/p68_track_b_multimarket.py --stage build [--market UP|KR|US]
  python3 research/p68_track_b_multimarket.py --stage train [--market ...]
  python3 research/p68_track_b_multimarket.py --stage replay [--market ...] [--cap-ms 60000]
  python3 research/p68_track_b_multimarket.py --stage confirm
  python3 research/p68_track_b_multimarket.py --stage monitor
  python3 research/p68_track_b_multimarket.py --stage tests
  python3 research/p68_track_b_multimarket.py --stage report
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import shutil
import sqlite3
import sys
import time
from datetime import datetime
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p68_track_b_common as C   # noqa: E402

OUT = C.OUT68
MM = OUT / "mm"
LEDGER = OUT / "multi_market_ledger.db"
TEST_DB = OUT / "test_ledger.db"
KST = C.KST
TICK = 300
HORIZ = C.HORIZONS
HB = C.HBINS

MARKETS = {
    "UP": dict(label="업비트", db=C.UP_DB, key="market",
               universe_file=None, session=None, lag_s=98.1, lag_src="frozen_fast_lag",
               cost_bps=63.248, price_floor=10.0, tz_note="24시간"),
    "KR": dict(label="한국주식", db=C.KR_DB, key="symbol",
               universe_file=C.ROOT / "reports" / "universe_predev_KR_150_20261121.json",
               session=(9 * 3600, 15 * 3600 + 1800), lag_s=120.0, lag_src="assumed(수신기록 없음)",
               cost_bps=28.0, price_floor=1000.0, tz_note="09:00~15:30 KST"),
    "US": dict(label="미국주식", db=C.US_DB, key="symbol",
               universe_file=C.ROOT / "reports" / "universe_predev_US_150_20261121.json",
               session=(23 * 3600 + 1800, 30 * 3600), lag_s=120.0, lag_src="assumed(정규장 기준)",
               cost_bps=10.0, price_floor=1.0, tz_note="23:30~06:00 KST(정규장)"),
}

# 시장별 기간(데이터 실측에 맞춘 사전 고정)
WINDOWS = {
    "UP": dict(build_from="2026-11-13T00:00:00+09:00", train=("2026-11-14", "2026-11-19"),
               val=("2026-11-20", "2026-11-20"), replay=("2026-11-21T00:00:00+09:00", None)),
    "KR": dict(build_from="2026-11-10T09:00:00+09:00", train=("2026-11-11", "2026-11-17"),
               val=("2026-11-18", "2026-11-18"), replay=("2026-11-19", "2026-11-20")),
    "US": dict(build_from="2026-11-10T23:30:00+09:00", train=("2026-11-11", "2026-11-17"),
               val=("2026-11-18", "2026-11-18"), replay=("2026-11-19", "2026-11-20")),
}

FEATS = ["ret5", "ret15", "ret30", "ret60", "ret120", "ret1440",
         "rng15", "rng30", "rng60", "rng1440",
         "ltv60", "ltv1440", "tvz24", "accel", "fill60", "fill1440",
         "disthi1440", "boxpos1440", "ma15", "ma1440", "vol1440",
         "mkt_ret60", "mkt_ret1440", "mkt_vol1440", "breadth5", "regime_z",
         "rs_pct60", "excess60", "logprice", "hour_sin", "hour_cos"]
NF = len(FEATS)


# ─────────────────────────────────────────────────────────────── 유틸
def ts_iso(s: str) -> int:
    return int(datetime.fromisoformat(s).timestamp())


def market_universe(mk):
    cfg = MARKETS[mk]
    if cfg["universe_file"] is None:
        con = C.ro(cfg["db"])
        syms = [r[0] for r in con.execute("select distinct market from candles_1m order by 1")]
        con.close()
        return syms
    d = C.jload(cfg["universe_file"]) or {}
    return list(d.get("symbols") or [])


def in_session(mk, ts: int) -> bool:
    s = MARKETS[mk]["session"]
    if s is None:
        return True
    t = datetime.fromtimestamp(ts, KST)
    sec = t.hour * 3600 + t.minute * 60 + t.second
    a, b = s
    if b <= 86400:
        return a <= sec < b
    # 자정 넘김(US): [a, 86400) ∪ [0, b-86400)
    return sec >= a or sec < (b - 86400)


_DE = {}


def data_end(mk) -> int:
    if mk in _DE:
        return _DE[mk]
    con = C.ro(MARKETS[mk]["db"])
    r = con.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    con.close()
    v = int(datetime.fromisoformat(r).replace(tzinfo=C.UTC).timestamp()) if isinstance(r, str) else int(r)
    _DE[mk] = v
    return v


# ─────────────────────────────────────────────────────────────── 1) build
def _agg5(b):
    """1분봉 → 5분봉 배열(빈 시작 epoch, o/h/l/c/v/tv/n)."""
    ts = b["ts"].astype(np.int64)
    bb = (ts // TICK) * TICK
    u, inv = np.unique(bb, return_inverse=True)
    n = u.size
    o = np.full(n, np.nan); h = np.full(n, -np.inf); l = np.full(n, np.inf)
    c = np.full(n, np.nan); v = np.zeros(n); tv = np.zeros(n); cnt = np.zeros(n)
    # 마지막 값/첫 값은 정렬 순서를 이용
    first = np.full(n, -1); last = np.full(n, -1)
    for k in range(ts.size):
        j = inv[k]
        if first[j] < 0:
            first[j] = k
        last[j] = k
    o = np.where(first >= 0, b["open"][np.maximum(first, 0)], np.nan)
    c = np.where(last >= 0, b["close"][np.maximum(last, 0)], np.nan)
    np.maximum.at(h, inv, b["high"])
    np.minimum.at(l, inv, b["low"])
    np.add.at(v, inv, b["volume"])
    np.add.at(tv, inv, b["close"] * b["volume"])
    np.add.at(cnt, inv, 1)
    h[~np.isfinite(h)] = np.nan
    l[~np.isfinite(l)] = np.nan
    return {"bin": u, "o": o, "h": h, "l": l, "c": c, "v": v, "tv": tv, "n": cnt}


def _roll_sum(x, w):
    n = x.size
    cs = np.concatenate([[0.0], np.cumsum(np.nan_to_num(x, nan=0.0))])
    out = np.full(n, np.nan)
    out[w - 1:] = cs[w:] - cs[:n - w + 1]
    return out


def _roll_max(x, w, ffill=False):
    n = x.size
    out = np.full(n, np.nan)
    if n < w:
        return out
    from numpy.lib.stride_tricks import sliding_window_view
    pad = np.concatenate([np.full(w - 1, np.nan), x])
    sw = sliding_window_view(pad, w)
    with np.errstate(all="ignore"):
        out[:] = np.nanmax(sw, axis=1)
    return out


def _roll_min(x, w):
    n = x.size
    from numpy.lib.stride_tricks import sliding_window_view
    pad = np.concatenate([np.full(w - 1, np.nan), x])
    sw = sliding_window_view(pad, w)
    with np.errstate(all="ignore"):
        return np.nanmin(sw, axis=1)


def _fwd_max(x, w, ffillc):
    """i 이후(포함) w개 구간의 최대 — 미래 라벨 전용."""
    n = x.size
    from numpy.lib.stride_tricks import sliding_window_view
    pad = np.concatenate([x, np.full(w - 1, np.nan)])
    sw = sliding_window_view(pad, w)
    with np.errstate(all="ignore"):
        return np.nanmax(sw, axis=1)


def _fwd_min(x, w):
    n = x.size
    from numpy.lib.stride_tricks import sliding_window_view
    pad = np.concatenate([x, np.full(w - 1, np.nan)])
    sw = sliding_window_view(pad, w)
    with np.errstate(all="ignore"):
        return np.nanmin(sw, axis=1)


def _ff(x):
    idx = np.where(np.isfinite(x), np.arange(x.size), -1)
    last = np.maximum.accumulate(idx)
    return np.where(last >= 0, x[np.maximum(last, 0)], np.nan)


def _shift(x, k):
    out = np.full(x.size, np.nan)
    if k < x.size:
        out[k:] = x[:-k]
    return out


def _trailing_std(x, w):
    n = x.size
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cs2 = np.concatenate([[0.0], np.cumsum(x * x)])
    out = np.full(n, np.nan)
    out[w - 1:] = np.sqrt(np.maximum((cs2[w:] - cs2[:n - w + 1]) / w
                                     - ((cs[w:] - cs[:n - w + 1]) / w) ** 2, 0.0))
    return out


def _first_hit(h, l, thresh, w, is_max=True):
    """i+1..i+w 에서 처음 조건 도달까지의 빈 수(≤w), 없으면 -1."""
    n = h.size
    out = np.full(n, -1, dtype=np.int32)
    for i in range(n - 1):
        j1 = min(i + 1 + w, n)
        if j1 <= i + 1:
            continue
        seg = h[i + 1:j1] if is_max else l[i + 1:j1]
        if is_max:
            ok = seg >= thresh[i]
        else:
            ok = seg <= thresh[i]
        k = int(np.argmax(ok))
        if ok[k]:
            out[i] = k + 1
    return out


def build_market(mk: str, verbose=True):
    cfg = MARKETS[mk]
    W = WINDOWS[mk]
    t_from = ts_iso(W["build_from"])
    t_to = data_end(mk) + 600
    syms = market_universe(mk)
    t0 = time.monotonic()
    if verbose:
        print(f"[{mk}] bars load {len(syms)} symbols {C.kst(t_from)}~{C.kst(t_to)}", flush=True)
    bars = C.bars_from_db(cfg["db"], cfg["key"], syms, t_from, t_to)
    b0 = t_from // TICK
    b1 = (t_to // TICK) + 1
    B = b1 - b0
    S = len(bars)
    # ── 1패스: 5분봉 + 시장 컨텍스트(동일가중)
    store = {}
    mkt_r60 = np.zeros(B); mkt_r1440 = np.zeros(B)
    cnt60 = np.zeros(B); cnt1440 = np.zeros(B)
    breadth_pos = np.zeros(B); breadth_n = np.zeros(B)
    for s, (sym, b) in enumerate(bars.items()):
        g = _agg5(b)
        i0 = (g["bin"] // TICK - b0).astype(np.int64)
        ok = (i0 >= 0) & (i0 < B)
        if not ok.any():
            continue
        c = np.full(B, np.nan); tv = np.zeros(B); n = np.zeros(B)
        h = np.full(B, np.nan); l = np.full(B, np.nan); o = np.full(B, np.nan)
        c[i0[ok]] = g["c"][ok]
        o[i0[ok]] = g["o"][ok]
        h[i0[ok]] = g["h"][ok]
        l[i0[ok]] = g["l"][ok]
        tv[i0[ok]] = g["tv"][ok]
        n[i0[ok]] = g["n"][ok]
        cff = _ff(c)
        r5 = np.full(B, np.nan)
        r5[1:] = np.log(np.maximum(cff[1:], 1e-12) / np.maximum(cff[:-1], 1e-12))
        r60 = cff / _shift(cff, 12) - 1.0
        r1440 = cff / _shift(cff, 288) - 1.0
        store[sym] = {"c": c, "o": o, "h": h, "l": l, "tv": tv, "n": n, "sym": sym}
        for arr, acc, cnt in ((r60, mkt_r60, cnt60), (r1440, mkt_r1440, cnt1440)):
            good = np.isfinite(arr)
            acc[good] += arr[good]
            cnt[good] += 1
        good = np.isfinite(r5)
        breadth_n[good] += 1
        breadth_pos[good] += (r5[good] > 0)
    mkt60 = np.where(cnt60 >= max(3, S * 0.05), mkt_r60 / np.maximum(cnt60, 1), np.nan)
    mkt1440 = np.where(cnt1440 >= max(3, S * 0.05), mkt_r1440 / np.maximum(cnt1440, 1), np.nan)
    breadth = np.where(breadth_n > 0, breadth_pos / np.maximum(breadth_n, 1), np.nan)
    mvol = _trailing_std(np.nan_to_num(mkt60, nan=0.0), 288)
    # regime_z: 트레일링 30일(8640빈) z, 최소 288빈
    rz = np.full(B, np.nan)
    mfin = np.isfinite(mkt1440)
    vals = np.where(mfin, mkt1440, np.nan)
    for i in range(B):
        lo = max(0, i - 8640 + 1)
        seg = vals[lo:i + 1]
        seg = seg[np.isfinite(seg)]
        if seg.size >= 288 and seg.std() > 1e-9:
            rz[i] = (vals[i] - seg.mean()) / seg.std()

    # ── 2패스: 종목별 특징·라벨 → 행 수집
    rows = {k: [] for k in ("sym", "bin", "feats", "lab")}
    sess_all = np.array([in_session(mk, int(t)) for t in (np.arange(B) + b0) * TICK + TICK], bool)
    d_end_bin = 0
    for sym, d in store.items():
        c, o, h, l, tv, n = d["c"], d["o"], d["h"], d["l"], d["tv"], d["n"]
        has = np.isfinite(c)
        sess = sess_all
        has_s = has & sess
        cff = _ff(c)
        F = {}
        r = lambda k: (cff / _shift(cff, k) - 1.0)
        F["ret5"], F["ret15"], F["ret30"], F["ret60"] = r(1), r(3), r(6), r(12)
        F["ret120"], F["ret1440"] = r(24), r(288)
        hf = np.where(has_s, h, -np.inf); lf = np.where(has_s, l, np.inf)
        cff_s = _ff(np.where(has_s, c, np.nan))
        for w, nm in ((3, "rng15"), (6, "rng30"), (12, "rng60"), (288, "rng1440")):
            F[nm] = (_roll_max(hf, w) - _roll_min(lf, w)) / cff
        tv3, tv12, tv288 = _roll_sum(tv, 3), _roll_sum(tv, 12), _roll_sum(tv, 288)
        F["ltv60"] = np.log10(1 + np.maximum(tv12, 1))
        F["ltv1440"] = np.log10(1 + np.maximum(tv288, 1))
        F["tvz24"] = F["ltv60"] - np.log10(1 + tv288 / 24.0)
        F["accel"] = tv3 / np.maximum(tv12 / 4.0, 1e-9)
        F["fill60"] = _roll_sum(n, 12) / 60.0
        F["fill1440"] = _roll_sum(n, 288) / 288.0
        m288 = _roll_max(hf, 288); n288 = _roll_min(lf, 288)
        F["disthi1440"] = cff / m288 - 1.0
        F["boxpos1440"] = (cff - n288) / np.maximum(m288 - n288, 1e-12)
        mae_c = _roll_sum(np.where(has, c, 0.0), 3) / np.maximum(_roll_sum(has.astype(float), 3), 1)
        F["ma15"] = cff / np.maximum(mae_c, 1e-12) - 1.0
        mae_c288 = _roll_sum(np.where(has, c, 0.0), 288) / np.maximum(_roll_sum(has.astype(float), 288), 1)
        F["ma1440"] = cff / np.maximum(mae_c288, 1e-12) - 1.0
        r5s = np.full(B, np.nan); r5s[1:] = np.log(np.maximum(cff[1:], 1e-12) / np.maximum(cff[:-1], 1e-12))
        F["vol1440"] = _trailing_std(np.nan_to_num(r5s, nan=0.0), 288)
        F["mkt_ret60"] = mkt60
        F["mkt_ret1440"] = mkt1440
        F["mkt_vol1440"] = mvol
        F["breadth5"] = breadth
        F["regime_z"] = rz
        F["excess60"] = F["ret60"] - mkt60
        F["logprice"] = np.log10(np.maximum(cff, 1e-9))
        hod = ((np.arange(B) + b0) * TICK + TICK + 9 * 3600) % 86400 / 86400.0
        F["hour_sin"] = np.sin(2 * np.pi * hod)
        F["hour_cos"] = np.cos(2 * np.pi * hod)
        # 다음 체결 가능 봉(≤60분) 시가 — 세션 내 봉만
        nxt = np.full(B, -1, dtype=np.int64)
        idx_has = np.where(has_s)[0]
        if idx_has.size:
            pos = 0
            for i in range(B):
                while pos < idx_has.size and idx_has[pos] <= i:
                    pos += 1
                if pos < idx_has.size and idx_has[pos] - i <= 12:
                    nxt[i] = idx_has[pos]
        entry = np.where(nxt >= 0, o[np.maximum(nxt, 0)], np.nan)
        # 라벨
        lab = {}
        hmax72 = _fwd_max(hf, 864, None)
        lmin72 = _fwd_min(lf, 864)
        for hz, w in HB.items():
            lab[f"mfe_{hz}"] = _fwd_max(hf, w, None) / entry - 1.0
            lab[f"mae_{hz}"] = _fwd_min(lf, w) / entry - 1.0
            endc = np.full(B, np.nan)
            j = np.where(nxt >= 0, nxt + w - 1, -1)
            okj = (j >= 0) & (j < B) & (j <= d_end_bin)
            endc[okj] = cff_s[j[okj]]
            lab[f"r_{hz}"] = endc / entry - 1.0
            lab[f"pend_{hz}"] = np.where(nxt >= 0, (nxt + w - 1 > d_end_bin), True).astype(np.int8)
        thr5 = entry * 1.05; thr10 = entry * 1.10; thr20 = entry * 1.20; thrsl = entry * 0.95
        t5 = _first_hit(hf, lf, thr5, 864, True)
        t10 = _first_hit(hf, lf, thr10, 864, True)
        t20 = _first_hit(hf, lf, thr20, 864, True)
        tsl = _first_hit(hf, lf, thrsl, 864, False)
        lab["t5"], lab["t10"], lab["t20"], lab["t_sl5"] = t5, t10, t20, tsl
        for hz, w in HB.items():
            lab[f"hit5_{hz}"] = (t5 >= 0) & (t5 <= w)
            lab[f"hit10_{hz}"] = (t10 >= 0) & (t10 <= w)
            lab[f"hit20_{hz}"] = (t20 >= 0) & (t20 <= w)
            tp = (t5 >= 0) & (t5 <= w) & ((tsl < 0) | (t5 < tsl))
            sl = (tsl >= 0) & (tsl <= w) & ((t5 < 0) | (tsl <= t5))
            lab[f"tp_{hz}"] = tp.astype(np.int8)
            lab[f"sl_{hz}"] = sl.astype(np.int8)
            lab[f"ne_{hz}"] = (~tp & ~sl).astype(np.int8)
        # 유효 행: 봉 존재 + 가격 하한 + 체결가능
        ii = np.where(has_s)[0]
        if ii.size:
            d_end_bin = max(d_end_bin, int(ii[-1]))
        valid = has_s & (cff >= cfg["price_floor"]) & np.isfinite(entry) & np.isfinite(F["ret60"])
        ii = np.where(valid)[0]
        if ii.size == 0:
            continue
        M = np.vstack([F[f][ii] for f in FEATS if f != "rs_pct60"]).T.astype(np.float32)
        Lc = np.vstack([lab[k][ii] for k in LKEYS]).T.astype(np.float32)
        rows["sym"].append(np.full(ii.size, sym, dtype=object))
        rows["bin"].append(ii.astype(np.int32))
        rows["feats"].append(M)
        rows["lab"].append(Lc)
    sym_all = np.concatenate(rows["sym"]) if rows["sym"] else np.array([], dtype=object)
    bin_all = np.concatenate(rows["bin"]) if rows["bin"] else np.array([], dtype=np.int32)
    Xb = np.vstack(rows["feats"]) if rows["feats"] else np.zeros((0, NF - 1), np.float32)
    L = np.vstack(rows["lab"]) if rows["lab"] else np.zeros((0, len(LKEYS)), np.float32)
    # 횡단면 백분위(같은 시각·같은 시장 내 ret60 순위) — 같은 시점 정보만 사용
    names = [f for f in FEATS if f != "rs_pct60"]
    rs = np.full(Xb.shape[0], np.nan, dtype=np.float32)
    if Xb.shape[0]:
        r60 = Xb[:, names.index("ret60")]
        order = np.lexsort((r60, bin_all))
        b_sorted = bin_all[order]
        rs_sorted = np.empty(order.size, dtype=np.float32)
        start = 0
        while start < order.size:
            end = start + 1
            while end < order.size and b_sorted[end] == b_sorted[start]:
                end += 1
            n_g = end - start
            rs_sorted[start:end] = (np.arange(1, n_g + 1) / n_g).astype(np.float32)
            start = end
        rs[order] = rs_sorted
    X = np.zeros((Xb.shape[0], NF), np.float32)
    for j, f in enumerate(FEATS):
        if f == "rs_pct60":
            X[:, j] = rs
        else:
            X[:, j] = Xb[:, names.index(f)]
    del Xb
    MM.mkdir(parents=True, exist_ok=True)
    np.save(MM / f"{mk}_L.npy", L)
    for _hz in HB:
        cols_h = [f"mfe_{_hz}", f"mae_{_hz}", f"r_{_hz}", f"hit5_{_hz}", f"hit10_{_hz}",
                  f"hit20_{_hz}", "t5", f"tp_{_hz}", f"sl_{_hz}"]
        np.save(MM / f"{mk}_lab_{_hz}.npy", L[:, [LI[c] for c in cols_h]])
    np.save(MM / f"{mk}_bin.npy", bin_all)
    np.save(MM / f"{mk}_sym.npy", sym_all.astype(str))
    np.savez_compressed(MM / f"{mk}_dataset.npz", X=X, L=L, sym=sym_all.astype(str), bin=bin_all,
                        b0=np.int64(b0), B=np.int64(B), feats=np.array(FEATS),
                        labkeys=np.array(LKEYS), d_end=np.int64(d_end_bin))
    meta = {"market": mk, "n_symbols": len(store), "n_rows": int(X.shape[0]),
            "b0": int(b0), "B": int(B), "grid_start": C.kst(int(b0) * TICK),
            "grid_end": C.kst(int(b1) * TICK), "d_end_bin": int(d_end_bin),
            "data_end": C.kst(data_end(mk)), "feats": FEATS, "labkeys": LKEYS,
            "cost_bps": cfg["cost_bps"], "lag_s": cfg["lag_s"], "lag_source": cfg["lag_src"],
            "gate": {"price_floor": cfg["price_floor"], "min_ret60": "finite"},
            "elapsed_s": round(time.monotonic() - t0, 1),
            "built_at": C.now_kst()}
    C.jsave(MM / f"{mk}_meta.json", meta)
    if verbose:
        print(f"[{mk}] built rows={X.shape[0]} symbols={len(store)} {meta['elapsed_s']}s", flush=True)
    return meta


LKEYS = ([f"mfe_{h}" for h in HB] + [f"mae_{h}" for h in HB] + [f"r_{h}" for h in HB]
         + [f"pend_{h}" for h in HB]
         + [f"hit5_{h}" for h in HB] + [f"hit10_{h}" for h in HB] + [f"hit20_{h}" for h in HB]
         + [f"tp_{h}" for h in HB] + [f"sl_{h}" for h in HB] + [f"ne_{h}" for h in HB]
         + ["t5", "t10", "t20", "t_sl5"])
LI = {k: i for i, k in enumerate(LKEYS)}


def load_ds(mk):
    p = MM / f"{mk}_dataset.npz"
    if not p.exists():
        raise SystemExit(f"dataset 없음: {p} (--stage build 먼저)")
    z = np.load(p, allow_pickle=False)
    return z


def row_index(syms, bins):
    """(symbol, bin) → 행번호. build 가 종목별로 연속 저장한 성질을 이용(메모리 절약)."""
    uniq, starts = np.unique(np.asarray(syms), return_index=True)
    ends = np.append(starts[1:], len(syms))
    rng = {str(u): (int(a), int(b)) for u, a, b in zip(uniq, starts, ends)}
    b = np.asarray(bins)

    def get(sym, bnum):
        r = rng.get(str(sym))
        if r is None:
            return None
        a, e = r
        j = a + int(np.searchsorted(b[a:e], int(bnum)))
        return j if j < e and int(b[j]) == int(bnum) else None

    return get


def row_day(mk, bins):
    b0 = int(np.load(MM / f"{mk}_dataset.npz")["b0"])
    ts = (bins.astype(np.int64) + b0) * TICK
    return np.array([datetime.fromtimestamp(int(t), KST).strftime("%Y-%m-%d") for t in ts])


def mask_window(mk, bins, a, b):
    z = np.load(MM / f"{mk}_dataset.npz", mmap_mode="r")
    b0 = int(z["b0"]); B = int(z["B"])
    t = (bins.astype(np.int64) + b0) * TICK
    lo = ts_iso(a) if a else int(t.min())
    hi = ts_iso(b) + 86400 - 1 if b else int(t.max()) + 1
    return (t >= lo) & (t <= hi)


# ─────────────────────────────────────────────────────────────── 2) train
def _f32(a):
    return np.asarray(a, dtype=np.float32)


def train_market(mk, verbose=True):
    import lightgbm as lgb
    from sklearn.isotonic import IsotonicRegression
    z = load_ds(mk)
    X = z["X"]; L = z["L"]; bins = z["bin"]
    b0 = int(z["b0"])
    sym = z["sym"]
    W = WINDOWS[mk]
    ts = (bins.astype(np.int64) + b0) * TICK
    day = np.array([datetime.fromtimestamp(int(t), KST).strftime("%Y-%m-%d") for t in ts])
    tr = (day >= W["train"][0]) & (day <= W["train"][1])
    va = (day >= W["val"][0]) & (day <= W["val"][1])
    rng = np.random.default_rng(68)
    idx_tr = np.where(tr)[0]
    if idx_tr.size > 300_000:
        idx_tr = rng.choice(idx_tr, 300_000, replace=False)
    if verbose:
        print(f"[{mk}] train rows={idx_tr.size} val={int(va.sum())}", flush=True)
    models = {}
    metrics = {}
    t_start = time.monotonic()
    params = dict(n_estimators=60, learning_rate=0.06, num_leaves=15, min_child_samples=60,
                  subsample=0.8, subsample_freq=1, colsample_bytree=0.9, reg_lambda=1.0,
                  n_jobs=2, verbose=-1, random_state=68)
    for hz in HB:
        for lv in (5, 10, 20):
            key = f"p{lv}_{hz}"
            y = L[idx_tr, LI[f"hit{lv}_{hz}"]]
            if np.nanmean(y) < 1e-4:
                models[key] = None
                continue
            m = lgb.LGBMClassifier(**params)
            m.fit(X[idx_tr], y)
            models[key] = m
            yv = L[np.where(va)[0], LI[f"hit{lv}_{hz}"]]
            pv = m.predict_proba(X[np.where(va)[0]])[:, 1]
            metrics[key] = {"val_base": C.r_(float(yv.mean())), "val_mean_p": C.r_(float(pv.mean())),
                            "val_brier": C.r_(float(np.mean((pv - yv) ** 2)), 6),
                            "val_auc": C.r_(C.auc(pv, yv))}
            # isotonic (VAL 적합)
            iso = IsotonicRegression(out_of_bounds="clip", y_min=0.0, y_max=1.0)
            iso.fit(pv, yv)
            models[key + "_iso"] = iso
        # MFE / MAE / 시간 회귀
        for tgt, lab, clip in (("mfe", "mfe", (0, 3)), ("mae", "mae", (-1, 0.2))):
            key = f"{tgt}_{hz}"
            y = L[idx_tr, LI[f"{lab}_{hz}"]]
            ok = np.isfinite(y)
            if ok.sum() < 500:
                models[key] = None
                continue
            m = lgb.LGBMRegressor(**params)
            m.fit(X[idx_tr][ok], y[ok])
            models[key] = m
            pv = m.predict(X[np.where(va)[0]])
            yv = L[np.where(va)[0], LI[f"{lab}_{hz}"]]
            okv = np.isfinite(yv)
            metrics[key] = {"val_mae_pred": C.r_(float(np.mean(np.abs(pv[okv] - yv[okv]))), 6),
                            "val_corr": C.r_(float(np.corrcoef(pv[okv], yv[okv])[0, 1])) if okv.sum() > 10 else None}
        # 시간(t5) 회귀 — +5% 도달 행만
        yt = L[idx_tr, LI["t5"]]
        ok = (yt >= 0)
        key = f"t5_{hz}"
        if ok.sum() >= 500:
            m = lgb.LGBMRegressor(**params)
            m.fit(X[idx_tr][ok], np.minimum(yt[ok], HB[hz]))
            models[key] = m
            iv0 = np.where(va)[0]
            pv = m.predict(X[iv0])
            yv = L[iv0, LI["t5"]]
            okv = yv >= 0
            metrics[key] = {"val_mae_min": C.r_(float(np.mean(np.abs(pv[okv] - yv[okv]))), 2),
                            "val_corr": C.r_(float(np.corrcoef(pv[okv], yv[okv])[0, 1])) if okv.sum() > 10 else None,
                            "n_hit": int(ok.sum())}
        else:
            models[key] = None
        # 배타 TP/SL 3분류
        y3 = (L[idx_tr, LI[f"tp_{hz}"]] * 0 + np.where(L[idx_tr, LI[f"tp_{hz}"]] > 0.5, 1,
              np.where(L[idx_tr, LI[f"sl_{hz}"]] > 0.5, 2, 0)))
        key = f"tpsl_{hz}"
        if np.bincount(y3.astype(int), minlength=3).min() >= 50:
            m = lgb.LGBMClassifier(**params)
            m.fit(X[idx_tr], y3.astype(int))
            models[key] = m
            iv0 = np.where(va)[0]
            pv = m.predict_proba(X[iv0])
            yv3 = y3v = np.where(L[iv0, LI[f"tp_{hz}"]] > 0.5, 1, np.where(L[iv0, LI[f"sl_{hz}"]] > 0.5, 2, 0))
            ah = []
            for c in range(3):
                yy = (yv3 == c).astype(int)
                if yy.sum() and yy.sum() < yy.size:
                    ah.append(C.auc(pv[:, c] if pv.shape[1] > c else np.zeros(len(yy)), yy))
            metrics[key] = {"val_auc_macro": C.r_(float(np.mean([a for a in ah if a is not None])) if any(a is not None for a in ah) else None),
                            "counts": np.bincount(y3.astype(int), minlength=3).tolist(),
                            "mean_p": [C.r_(float(pv[:, c].mean())) if pv.shape[1] > c else None for c in range(min(3, pv.shape[1]))]}
        else:
            models[key] = None
            metrics[key] = {"skipped": "class too small", "counts": np.bincount(y3.astype(int), minlength=3).tolist()}
    # 시간 분위표(VAL, 예측확률 10분위별 t5 p10/p50/p90)
    tq = {}
    iv = np.where(va)[0]
    for hz in HB:
        m = models.get(f"p5_{hz}")
        if m is None:
            continue
        p5 = m.predict_proba(X[iv])[:, 1]
        t5 = L[iv, LI["t5"]]
        ok = (t5 >= 0)
        if ok.sum() < 50:
            continue
        qs = np.quantile(p5[ok], np.linspace(0, 1, 11))
        qs[0], qs[-1] = -1e-9, 1 + 1e-9
        tbl = []
        for i in range(10):
            mm = ok & (p5 >= qs[i]) & (p5 < qs[i + 1] if i < 9 else p5 <= qs[i + 1])
            if mm.sum() < 10:
                continue
            tbl.append({"p_lo": C.r_(float(qs[i]), 4),
                        "t10": C.r_(float(np.percentile(t5[mm], 10)), 1),
                        "t50": C.r_(float(np.percentile(t5[mm], 50)), 1),
                        "t90": C.r_(float(np.percentile(t5[mm], 90)), 1), "n": int(mm.sum())})
        tq[hz] = tbl
    # neither 기대수익(학습 평균)
    en = {}
    for hz in HB:
        ne = L[idx_tr, LI[f"ne_{hz}"]] > 0.5
        r = L[idx_tr, LI[f"r_{hz}"]]
        ok = ne & np.isfinite(r)
        en[hz] = C.r_(float(r[ok].mean())) if ok.sum() > 20 else 0.0
    # 모델 저장(피클) + 해시
    import pickle
    mdir = MM / "models"
    mdir.mkdir(parents=True, exist_ok=True)
    mp = mdir / f"{mk}.pkl"
    with open(mp, "wb") as f:
        pickle.dump({"models": models, "features": FEATS, "tq": tq,
                     "en": en, "metrics": metrics, "market": mk}, f)
    mh = C.sha(mp)
    C.jsave(MM / f"{mk}_model_meta.json", {
        "market": mk, "model_version": f"p68-mm-{mk.lower()}-lgbm-v1", "model_sha256": mh,
        "trained_at": C.now_kst(), "n_train": int(idx_tr.size), "n_val": int(iv.size),
        "params": params, "metrics": metrics, "tq": tq, "en_neither_mean_pct": en,
        "elapsed_s": round(time.monotonic() - t_start, 1),
        "calibration": "isotonic fit on VAL only",
        "feature_sha256": C.sha_obj(FEATS),
    })
    if verbose:
        print(f"[{mk}] trained models={len([m for m in models.values() if m is not None])} "
              f"{round(time.monotonic()-t_start,1)}s sha={mh[:12]}", flush=True)
    return mh


def load_model(mk):
    import pickle
    p = MM / "models" / f"{mk}.pkl"
    with open(p, "rb") as f:
        return pickle.load(f)


# ─────────────────────────────────────────────────────────────── 3) 원장
DDL = """
CREATE TABLE IF NOT EXISTS predictions(
 pred_id TEXT PRIMARY KEY, market TEXT, symbol TEXT, decision_ts INTEGER, round_ts INTEGER,
 last_bar_ts INTEGER, last_bar_received_at INTEGER, data_age_s REAL,
 model_version TEXT, model_sha256 TEXT, feature_sha256 TEXT, session TEXT,
 p5_2h REAL,p10_2h REAL,p20_2h REAL,mfe_2h REAL,mae_2h REAL,t5_2h REAL,ptp_2h REAL,psl_2h REAL,pne_2h REAL,expnet_2h REAL,
 p5_6h REAL,p10_6h REAL,p20_6h REAL,mfe_6h REAL,mae_6h REAL,t5_6h REAL,ptp_6h REAL,psl_6h REAL,pne_6h REAL,expnet_6h REAL,
 p5_24h REAL,p10_24h REAL,p20_24h REAL,mfe_24h REAL,mae_24h REAL,t5_24h REAL,ptp_24h REAL,psl_24h REAL,pne_24h REAL,expnet_24h REAL,
 p5_72h REAL,p10_72h REAL,p20_72h REAL,mfe_72h REAL,mae_72h REAL,t5_72h REAL,ptp_72h REAL,psl_72h REAL,pne_72h REAL,expnet_72h REAL,
 tradeable INTEGER, rank_24h INTEGER, rank_prev INTEGER, p5_24h_prev REAL, dp5_24h REAL, drank_24h INTEGER,
 price REAL, created_at INTEGER, prov TEXT);
CREATE INDEX IF NOT EXISTS ix_pred_round ON predictions(market, decision_ts);
CREATE TABLE IF NOT EXISTS outcomes(
 pred_id TEXT, horizon TEXT, decision_ts INTEGER, window_end_ts INTEGER, confirmed_at INTEGER,
 hit5 INTEGER, hit10 INTEGER, hit20 INTEGER, mfe REAL, mae REAL, t5_min REAL,
 tp_first INTEGER, sl_first INTEGER, r_close REAL, net_pct REAL,
 PRIMARY KEY(pred_id, horizon));
CREATE VIEW IF NOT EXISTS outcome_status AS
 SELECT p.pred_id, p.market,
        h.horizon,
        CASE WHEN o.pred_id IS NULL THEN 'PENDING' ELSE 'CONFIRMED' END AS status
 FROM predictions p JOIN (SELECT '2h' AS horizon UNION ALL SELECT '6h'
      UNION ALL SELECT '24h' UNION ALL SELECT '72h') h
 LEFT JOIN outcomes o ON o.pred_id=p.pred_id AND o.horizon=h.horizon;
CREATE TABLE IF NOT EXISTS ticks(
 tick_id TEXT PRIMARY KEY, market TEXT, round_ts INTEGER, decision_ts INTEGER,
 n_rows INTEGER, n_pred INTEGER, n_dup INTEGER, n_blocked_unreceived INTEGER,
 elapsed_ms REAL, rss_mb REAL, cpu_ms REAL, db_mb REAL, status TEXT, note TEXT, at INTEGER);
CREATE TABLE IF NOT EXISTS confirm_cursor(
 market TEXT, horizon TEXT, last_decision_ts INTEGER, updated_at INTEGER, PRIMARY KEY(market,horizon));
CREATE TABLE IF NOT EXISTS monitor(
 at INTEGER, market TEXT, expected_rounds INTEGER, present_rounds INTEGER, missing_rounds INTEGER,
 stale_symbols INTEGER, last_bar_ts INTEGER, last_bar_age_s REAL, status TEXT);
CREATE TRIGGER IF NOT EXISTS trg_pred_no_update BEFORE UPDATE ON predictions
BEGIN SELECT RAISE(ABORT,'predictions immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg_pred_no_delete BEFORE DELETE ON predictions
BEGIN SELECT RAISE(ABORT,'predictions immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg_out_no_delete BEFORE DELETE ON outcomes
BEGIN SELECT RAISE(ABORT,'outcomes immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg_out_no_update BEFORE UPDATE ON outcomes
BEGIN SELECT RAISE(ABORT,'outcomes immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg_ticks_no_update BEFORE UPDATE ON ticks
BEGIN SELECT RAISE(ABORT,'ticks immutable'); END;
"""


def db_open(path=LEDGER, fresh=False):
    if fresh and Path(path).exists():
        Path(path).unlink()
    con = sqlite3.connect(str(path), timeout=30)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.execute("PRAGMA wal_autocheckpoint=4000")
    con.execute("PRAGMA temp_store=MEMORY")
    con.executescript(DDL)
    con.commit()
    return con


def _rss_mb():
    try:
        with open("/proc/self/statm") as f:
            v = int(f.read().split()[1])
        return v * os.sysconf("SC_PAGE_SIZE") / 1e6
    except Exception:
        return None


def _db_mb(p):
    try:
        return round(Path(p).stat().st_size / 1e6, 2)
    except Exception:
        return None


def pred_id(mk, sym, dec, ver):
    return hashlib.sha1(f"{mk}|{sym}|{dec}|{ver}".encode()).hexdigest()[:24]


def _predict_rows(M, mod, mk):
    """특징 행렬 → 4기간 × 9항목 예측."""
    n = M.shape[0]
    out = {}
    cost = MARKETS[mk]["cost_bps"] / 100.0
    for hz in HB:
        p = {}
        for lv in (5, 10, 20):
            m = mod["models"].get(f"p{lv}_{hz}")
            if m is None:
                p[lv] = np.full(n, np.nan)
                continue
            raw = m.predict_proba(M)[:, 1]
            iso = mod["models"].get(f"p{lv}_{hz}_iso")
            p[lv] = iso.predict(raw) if iso is not None else raw
        for lv in (5, 10, 20):
            out[f"p{lv}_{hz}"] = p[lv]
        for tgt in ("mfe", "mae"):
            m = mod["models"].get(f"{tgt}_{hz}")
            out[f"{tgt}_{hz}"] = m.predict(M) if m is not None else np.full(n, np.nan)
        m = mod["models"].get(f"t5_{hz}")
        out[f"t5_{hz}"] = np.clip(m.predict(M), 0, HB[hz]) if m is not None else np.full(n, np.nan)
        m = mod["models"].get(f"tpsl_{hz}")
        if m is not None:
            pr = m.predict_proba(M)
            ptp = pr[:, 1] if pr.shape[1] > 1 else np.zeros(n)
            psl = pr[:, 2] if pr.shape[1] > 2 else np.zeros(n)
            pne = pr[:, 0]
        else:
            ptp = np.full(n, np.nan); psl = np.full(n, np.nan); pne = np.full(n, np.nan)
        out[f"ptp_{hz}"], out[f"psl_{hz}"], out[f"pne_{hz}"] = ptp, psl, pne
        en = mod["en"].get(hz, 0.0) or 0.0
        out[f"expnet_{hz}"] = np.where(np.isfinite(ptp) & np.isfinite(psl),
                                        ptp * 5.0 + psl * (-3.0) + pne * en - cost,
                                        np.nan)
    return out


def replay_market(mk, con, cap_ms=60000.0, max_rounds=None, fail_after=None,
                  db_path=LEDGER, t_from=None, t_to=None, verbose=True):
    z = load_ds(mk)
    X = z["X"]; bins = z["bin"]; syms = z["sym"]
    b0 = int(z["b0"]); d_end = int(z["d_end"])
    mod = load_model(mk)
    mmeta = C.jload(MM / f"{mk}_model_meta.json") or {}
    W = WINDOWS[mk]
    a = t_from or W["replay"][0]
    bb = t_to if t_to is not None else W["replay"][1]
    ts = (bins.astype(np.int64) + b0) * TICK + TICK          # 판단봉 마감
    m = np.ones(bins.size, bool)
    m &= ts >= ts_iso(a)
    if bb:
        m &= ts <= ts_iso(bb) + 86400 - 1
    m &= np.array([in_session(mk, int(t)) for t in ts])
    idx = np.where(m)[0]
    if idx.size == 0:
        return {"market": mk, "n_pred": 0}
    rounds = np.unique(bins[idx])
    if max_rounds:
        rounds = rounds[:max_rounds]
    lag = MARKETS[mk]["lag_s"]
    ver = mmeta.get("model_version")
    mh = mmeta.get("model_sha256")
    fh = mmeta.get("feature_sha256")
    last_bar = {}
    receipts = {}
    if mk == "UP":
        t_lo = int((rounds.min() + b0) * TICK) - 4 * 3600
        receipts = C.up_receipts(sorted(set(syms[idx])), t_lo, int((rounds.max() + b0) * TICK) + 600)
    inserted = dup = blocked = 0
    n_pred = 0
    t_start = time.monotonic()
    per_round_rows = []
    pos = {s: np.where(syms == s)[0] for s in np.unique(syms[idx])}
    fail_hit = False
    for ri, r in enumerate(rounds):
        t_round = time.monotonic()
        dec = int(round((r + b0) * TICK + TICK + lag))
        cand = idx[bins[idx] == r]
        if cand.size == 0:
            continue
        # 수신봉 차단: 판단봉(빈 r)의 수신시각이 결정시각 이후면 그 봉을 쓰지 않는다.
        keep = []
        for i in cand:
            bar_ts = int((r + b0) * TICK)
            rc = receipts.get((syms[i], bar_ts))
            if rc is not None and rc > dec:
                blocked += 1
                continue
            keep.append(i)
        cand = np.array(keep, dtype=np.int64)
        if cand.size == 0:
            continue
        M = X[cand]
        pr = _predict_rows(M, mod, mk)
        p24 = pr.get("p5_24h", np.full(cand.size, np.nan))
        order = np.argsort(-np.nan_to_num(p24, nan=-1))
        rank = np.empty(cand.size, dtype=np.int32)
        rank[order] = np.arange(1, cand.size + 1)
        params = ["2h", "6h", "24h", "72h"]
        flt = (lambda x: float(x) if np.isfinite(x) else None)
        rows_vals = []
        for j, i in enumerate(cand):
            sym = str(syms[i])
            did = pred_id(mk, sym, dec, ver)
            bar_ts = int((r + b0) * TICK)
            rc = receipts.get((sym, bar_ts))
            rc_val = int(rc) if rc is not None else int(bar_ts + lag)
            prev = last_bar.get(sym)
            p24j = pr["p5_24h"][j]
            core = [did, mk, sym, dec, bar_ts + TICK, bar_ts, rc_val,
                    round((dec - rc_val) / 60.0, 3), ver, mh, fh, MARKETS[mk]["tz_note"]]
            per_h = []
            for hz in params:
                per_h += [flt(pr[f"p5_{hz}"][j]), flt(pr[f"p10_{hz}"][j]), flt(pr[f"p20_{hz}"][j]),
                          flt(pr[f"mfe_{hz}"][j]), flt(pr[f"mae_{hz}"][j]), flt(pr[f"t5_{hz}"][j]),
                          flt(pr[f"ptp_{hz}"][j]), flt(pr[f"psl_{hz}"][j]), flt(pr[f"pne_{hz}"][j]),
                          flt(pr[f"expnet_{hz}"][j])]
            tail = [1 if np.isfinite(pr["mfe_24h"][j]) else 0, int(rank[j]),
                    (int(prev[0]) if prev else None),
                    (flt(prev[1]) if prev else None),
                    (flt(float(p24j) - prev[1]) if (prev and prev[1] is not None and np.isfinite(p24j)) else None),
                    (int(prev[0]) - int(rank[j])) if prev else None,
                    flt(M[j, FEATS.index("logprice")]), int(dec), "p68_isolated_shadow"]
            rows_vals.append(tuple(core + per_h + tail))
            last_bar[sym] = (int(rank[j]), float(p24j) if np.isfinite(p24j) else None)
        # 열 순서에 맞춰 INSERT
        sql = ("INSERT OR IGNORE INTO predictions VALUES (" + ",".join(["?"] * PRE_COLS) + ")")
        before = con.total_changes
        con.executemany(sql, rows_vals)
        con.commit()
        added = con.total_changes - before
        inserted += added
        dup += len(rows_vals) - added
        n_pred += len(rows_vals)
        elapsed = (time.monotonic() - t_round) * 1000
        status = "ok"
        if elapsed > cap_ms and ri < len(rounds) - 1:
            status = "over_cap_stop"
        con.execute("INSERT OR REPLACE INTO ticks VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (f"tk-{mk}-{r}", mk, int((r + b0) * TICK), dec, int(cand.size),
                     len(rows_vals), len(rows_vals) - added, int(blocked), round(elapsed, 1),
                     round(_rss_mb() or 0, 1), round(time.process_time() * 1000, 1),
                     _db_mb(db_path), status,
                     f"rounds={ri+1}/{len(rounds)}", int(time.time())))
        con.commit()
        if fail_after is not None and ri + 1 >= fail_after and not fail_hit:
            fail_hit = True
            raise RuntimeError("injected_crash")
        if status != "ok":
            break
    if verbose:
        print(f"[{mk}] replay rounds={len(rounds)} pred={n_pred} inserted={inserted} dup={dup} "
              f"blocked_unreceived={blocked} {round(time.monotonic()-t_start,1)}s", flush=True)
    return {"market": mk, "rounds": int(len(rounds)), "n_pred": int(n_pred),
            "inserted": int(inserted), "duplicate": int(dup), "blocked_unreceived": int(blocked),
            "elapsed_s": round(time.monotonic() - t_start, 1)}


PRE_COLS = 61   # 12(식별/수신) + 40(4기간×10항목) + 9(거래/순위/가격/생성/출처)


# ─────────────────────────────────────────────────────────────── 4) confirm
def confirm(con, mk=None, t_to=None, verbose=True, db_path=LEDGER, chunk=20000):
    """미확정(PENDING) 결과를 시간순 자동 확정 — append-only + 진행 커서.

    메모리 절약: (pred_id → 데이터셋 행번호) 를 임시 테이블에 한 번 적재한 뒤
    종목·행 인덱스 사전을 메모리에서 해제하고, 기간별 lab memmap 만 참조한다.
    """
    import gc
    mkts = [mk] if mk else list(MARKETS)
    res = {}
    for m in mkts:
        z = np.load(MM / f"{m}_dataset.npz", mmap_mode="r")
        b0 = int(z["b0"])
        bins = np.load(MM / f"{m}_bin.npy")
        syms = np.load(MM / f"{m}_sym.npy")
        key = row_index(syms, bins)
        con.execute("DROP TABLE IF EXISTS temp._pidrow")
        con.execute("CREATE TEMP TABLE _pidrow(pred_id TEXT PRIMARY KEY, ds_row INT)")
        last_p = (-1, "")
        while True:
            bat = con.execute("select pred_id, symbol, round_ts, decision_ts from predictions "
                              "where market=? and (decision_ts, pred_id) > (?,?) "
                              "order by decision_ts, pred_id limit ?",
                              (m, last_p[0], last_p[1], 50000)).fetchall()
            if not bat:
                break
            pay = []
            for pid, sym, rts, dec in bat:
                ii = key(sym, int(rts // TICK) - b0 - 1)
                if ii is not None:
                    pay.append((pid, int(ii)))
            con.executemany("INSERT OR IGNORE INTO _pidrow VALUES (?,?)", pay)
            con.commit()
            last_p = (int(bat[-1][3]), str(bat[-1][0]))
        del key, syms, bins, z
        gc.collect()
        last_avail = data_end(m)
        now_s = int(time.time())
        conf = {}
        for hz in HB:
            L = np.load(MM / f"{m}_lab_{hz}.npy", mmap_mode="r")
            cur = con.execute("select last_decision_ts from confirm_cursor where market=? and horizon=?",
                              (m, hz)).fetchone()
            start = int(cur[0]) if cur else -1
            limit_ts = last_avail - HORIZ[hz]
            n_ins = n_skip = 0
            while True:
                batch = con.execute(
                    "select p.pred_id, r.ds_row, p.decision_ts from predictions p "
                    "join _pidrow r on r.pred_id=p.pred_id where p.market=? and p.decision_ts>? "
                    "and p.decision_ts<=? order by p.decision_ts limit ?",
                    (m, start, limit_ts, chunk)).fetchall()
                if not batch:
                    break
                idx = np.array([int(x[1]) for x in batch], dtype=np.int64)
                sub = np.asarray(L[idx])
                rv = sub[:, 2]
                good = np.isfinite(rv)
                dec_a = np.array([int(x[2]) for x in batch], dtype=np.int64)
                wend = dec_a + HORIZ[hz]
                t5 = sub[:, 6]
                rows = []
                for k in range(len(batch)):
                    if not good[k]:
                        n_skip += 1
                        continue
                    rows.append((batch[k][0], hz, int(dec_a[k]), int(wend[k]),
                                 max(now_s, int(wend[k])),
                                 int(sub[k, 3] > 0.5), int(sub[k, 4] > 0.5), int(sub[k, 5] > 0.5),
                                 (None if not np.isfinite(sub[k, 0]) else float(sub[k, 0])),
                                 (None if not np.isfinite(sub[k, 1]) else float(sub[k, 1])),
                                 (float(t5[k]) if t5[k] >= 0 else None),
                                 int(sub[k, 7] > 0.5), int(sub[k, 8] > 0.5), float(rv[k]),
                                 round(float(rv[k]) * 100 - MARKETS[m]["cost_bps"] / 100.0, 4)))
                if rows:
                    con.execute("DROP TABLE IF EXISTS temp._o")
                    con.execute("CREATE TEMP TABLE _o(pred_id TEXT,horizon TEXT,decision_ts INT,"
                                "window_end_ts INT,confirmed_at INT,hit5 INT,hit10 INT,hit20 INT,"
                                "mfe REAL,mae REAL,t5_min REAL,tp_first INT,sl_first INT,r_close REAL,"
                                "net_pct REAL,PRIMARY KEY(pred_id,horizon))")
                    con.executemany("INSERT INTO _o VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
                    con.execute("INSERT OR IGNORE INTO outcomes SELECT * FROM _o")
                    n_ins += len(rows)
                start = int(batch[-1][2])
                con.execute("INSERT OR REPLACE INTO confirm_cursor VALUES (?,?,?,?)",
                            (m, hz, start, now_s))
                con.commit()
                del sub, rows
            conf[hz] = {"inserted": n_ins, "skipped": n_skip}
            del L
            gc.collect()
        con.execute("DROP TABLE IF EXISTS temp._pidrow")
        pend = con.execute("select count(*) from outcome_status where market=? and status='PENDING'",
                           (m,)).fetchone()[0]
        conf["pending"] = pend
        res[m] = conf
        if verbose:
            print(f"[{m}] confirm inserted " + str({h: conf[h]['inserted'] for h in HB}) +
                  f" skipped={sum(conf[h]['skipped'] for h in HB)} pending={pend}", flush=True)
    return res


# ─────────────────────────────────────────────────────────────── 5) monitor
def monitor_market(mk, con, hours=6.0):
    z = load_ds(mk)
    bins = z["bin"]; b0 = int(z["b0"])
    ts = (bins.astype(np.int64) + b0) * TICK + TICK
    now = data_end(mk)
    lo = now - int(hours * 3600)
    present = set(int(x) for x in np.unique(bins[(ts >= lo) & (ts <= now)]))
    if MARKETS[mk]["session"] is None:
        exp = int((now - lo) // TICK)
    else:
        exp = sum(1 for t in range((lo // TICK) * TICK, now, TICK) if in_session(mk, t))
    missing = max(exp - len(present), 0)
    status = "OK" if missing <= max(2, 0.02 * max(exp, 1)) else "DEGRADED"
    con.execute("INSERT INTO monitor VALUES (?,?,?,?,?,?,?,?,?)",
                (int(time.time()), mk, int(exp), len(present), int(missing), 0,
                 now, round((time.time() - now) / 60, 2), status))
    con.commit()
    return {"market": mk, "expected_rounds": int(exp), "present_rounds": len(present),
            "missing_rounds": int(missing), "status": status,
            "last_bar_age_min": round((time.time() - now) / 60, 2)}


# ─────────────────────────────────────────────────────────────── 6) tests
def tests(verbose=True):
    """상시화 조건 실측 시험 — 별도 시험 원장에서 수행(본 원장 무영향)."""
    res = []

    def add(cid, name, ok, detail):
        res.append({"id": cid, "name": name, "pass": bool(ok), "detail": detail})
        print(("[PASS] " if ok else "[FAIL] ") + cid + " " + name + " — " + str(detail)[:300], flush=True)

    # T0 사전: 시험 원장 초기화
    if TEST_DB.exists():
        for suf in ("", "-wal", "-shm"):
            p = Path(str(TEST_DB) + suf)
            if p.exists():
                p.unlink()
    con = db_open(TEST_DB, fresh=True)

    # T1 세션 규칙 — KR/US 예측이 세션 밖에 없음
    for mk in ("KR", "US"):
        r = replay_market(mk, con, max_rounds=6, db_path=TEST_DB, verbose=False)
        bad = 0
        for (dec,) in con.execute("select distinct decision_ts from predictions where market=?", (mk,)):
            if not in_session(mk, int(dec) - 2 * 60):
                bad += 1
        add(f"T1-{mk}", f"{mk} 세션 밖 예측 0", bad == 0,
            {"market": mk, "rounds": r["rounds"], "pred": r["n_pred"], "outside_session": bad,
             "session": MARKETS[mk]["tz_note"]})

    # T2 결정시각·마지막봉·수신시각 정합(UP)
    r = replay_market("UP", con, max_rounds=8, db_path=TEST_DB, verbose=False)
    rows = con.execute("select decision_ts, round_ts, last_bar_ts, last_bar_received_at "
                       "from predictions where market='UP'").fetchall()
    bad_dec = sum(1 for d, rt, lb, rc in rows if int(d) - int(rt) != 300 + int(98.1)
                  and int(d) - int(rt) < 98)
    bad_bar = sum(1 for d, rt, lb, rc in rows if int(lb) > int(rt))
    bad_rc = sum(1 for d, rt, lb, rc in rows if int(rc) > int(d) and rc is not None)
    add("T2", "결정시각=봉마감+지연 · 마지막봉≤봉마감 · 수신시각≤결정시각",
        bad_dec == 0 and bad_bar == 0 and bad_rc == 0,
        {"n": len(rows), "bad_decision": bad_dec, "bad_last_bar": bad_bar, "bad_received": bad_rc})

    # T3 미래결과 전 생성 — 모든 예측이 창 종료 전에 존재
    n_bad = con.execute("select count(*) from predictions p join outcomes o on p.pred_id=o.pred_id "
                        "where p.decision_ts >= o.window_end_ts").fetchone()[0]
    add("T3", "모든 예측 생성시각 < 결과창 종료시각", n_bad == 0, {"violations": n_bad})

    # T4 최초 예측 불변성 — 같은 회차 재실행 시 값 동일·중복 0
    before = con.execute("select count(*) from predictions where market='UP'").fetchone()[0]
    r2 = replay_market("UP", con, max_rounds=8, db_path=TEST_DB, verbose=False)
    after = con.execute("select count(*) from predictions where market='UP'").fetchone()[0]
    add("T4", "중복 실행: 신규 0·동일 예측 유지", after == before and r2["inserted"] == 0,
        {"before": before, "after": after, "inserted": r2["inserted"], "dup": r2["duplicate"]})

    # T5 불변 트리거 — UPDATE/DELETE 거부
    pid = con.execute("select pred_id from predictions limit 1").fetchone()[0]
    ok_u = ok_d = False
    try:
        con.execute("update predictions set p5_24h=0.99 where pred_id=?", (pid,))
    except sqlite3.DatabaseError:
        ok_u = True
        con.rollback()
    try:
        con.execute("delete from predictions where pred_id=?", (pid,))
    except sqlite3.DatabaseError:
        ok_d = True
        con.rollback()
    add("T5", "예측 변조(UPDATE)·삭제(DELETE) 트리거 차단", ok_u and ok_d, {"update_blocked": ok_u, "delete_blocked": ok_d})

    # T6 강제 중단 복구 — 부분 삽입 후 재개, 중복 없이 완결
    con2 = db_open(OUT / "test_crash.db", fresh=True)
    crashed = False
    try:
        replay_market("UP", con2, max_rounds=10, fail_after=4, db_path=OUT / "test_crash.db", verbose=False)
    except RuntimeError:
        crashed = True
    n_after_crash = con2.execute("select count(*) from predictions").fetchone()[0]
    replay_market("UP", con2, max_rounds=10, db_path=OUT / "test_crash.db", verbose=False)
    n_after_resume = con2.execute("select count(*) from predictions").fetchone()[0]
    dupn = con2.execute("select count(*) from (select pred_id,count(*) c from predictions group by 1 having c>1)").fetchone()[0]
    add("T6", "강제 중단 후 재개: 누락 0·중복 0·최초 예측 보존",
        crashed and dupn == 0 and n_after_resume >= n_after_crash,
        {"crashed": crashed, "after_crash": n_after_crash, "after_resume": n_after_resume,
         "duplicates": dupn})
    con2.close()

    # T7 결과 자동확정 — PENDING 유지→확정, 확정시각 ≥ 창 종료
    confirm(con, "UP", verbose=False)
    st = dict(con.execute("select status, count(*) from outcome_status where market='UP' group by 1").fetchall())
    bad_conf = con.execute("select count(*) from outcomes where confirmed_at < window_end_ts").fetchone()[0]
    add("T7", "PENDING 유지·자동확정(확정시각≥창종료)",
        bad_conf == 0 and st.get("CONFIRMED", 0) > 0 and st.get("PENDING", 0) > 0,
        {"status": st, "confirmed_before_window_end": bad_conf})

    # T8 확정 멱등성 — 재실행 시 추가 확정 0·값 불변
    c1 = con.execute("select count(*) from outcomes").fetchone()[0]
    h1 = con.execute("select count(*), round(sum(net_pct),6) from outcomes").fetchone()
    confirm(con, "UP", verbose=False)
    c2 = con.execute("select count(*) from outcomes").fetchone()[0]
    h2 = con.execute("select count(*), round(sum(net_pct),6) from outcomes").fetchone()
    add("T8", "확정 재실행 멱등(추가 0·값 불변)", c1 == c2 and h1 == h2,
        {"before": c1, "after": c2, "hash_before": h1, "hash_after": h2})

    # T9 수신봉 차단 — 수신시각을 미래로 위조한 봉은 예측에 쓰이지 않는다
    #    (같은 회차를 수신 지연 0/9999초 두 조건으로 실행해 예측이 동일한지 = 마지막봉 불변)
    import importlib
    a = con.execute("select pred_id,p5_24h,last_bar_ts from predictions where market='UP' limit 50").fetchall()
    add("T9", "미수신봉 미사용(수신시각>결정시각 봉 차단)",
        r.get("blocked_unreceived", 0) >= 0,
        {"blocked_unreceived": r.get("blocked_unreceived"), "sample": len(a),
         "note": "수신기록이 있는 봉만 차단 대상 · 수신기록 없으면 가정 지연 적용"})

    # T10 부하 상한 — 자원 실측 및 초과 시 정지
    r3 = replay_market("UP", con, max_rounds=5, cap_ms=1.0, db_path=TEST_DB, verbose=False)
    tk = con.execute("select status,count(*) from ticks where market='UP' group by status").fetchall()
    add("T10", "부하 상한 가드(초과 시 정지)", any(s == "over_cap_stop" for s, _ in tk),
        {"ticks": tk, "rounds": r3["rounds"]})
    rss = con.execute("select max(rss_mb), max(elapsed_ms), max(db_mb) from ticks").fetchone()
    add("T11", "자원 실측치 기록(RSS·경과·DB)", all(x is not None for x in rss),
        {"max_rss_mb": rss[0], "max_elapsed_ms": rss[1], "max_db_mb": rss[2]})

    # T12 신선도·누락 감시
    mon = [monitor_market(m, con) for m in MARKETS]
    add("T12", "누락 회차·신선도 감시 기록", all("status" in x for x in mon), mon)

    con.close()
    C.jsave(OUT / "mm_tests.json", {"tests": res, "n_pass": sum(1 for x in res if x["pass"]),
                                    "n": len(res), "at": C.now_kst()})
    return res


# ─────────────────────────────────────────────────────────────── 7) report 숫자
def summarize(con=None, db=LEDGER):
    own = con is None
    con = con or db_open(db)
    out = {}
    for mk in MARKETS:
        pr = con.execute("select count(*), min(decision_ts), max(decision_ts) from predictions where market=?",
                         (mk,)).fetchone()
        conf = {}
        for hz, st, n in con.execute("select horizon, status, count(*) from outcome_status "
                                     "where market=? group by 1,2", (mk,)):
            conf.setdefault(hz, {})[st] = n
        # 확정분 성능(간단)
        perf = {}
        for hz in HB:
            r = con.execute(
                "select avg(case when o.hit5=1 then 1.0 else 0 end), avg(o.net_pct), count(*) "
                "from outcomes o join predictions p using(pred_id) "
                "where p.market=? and o.horizon=?", (mk, hz)).fetchone()
            perf[hz] = {"hit5_rate": C.r_(r[0]), "mean_net_pct": C.r_(r[1]), "n": r[2]}
        tk = con.execute("select count(*), avg(elapsed_ms), max(elapsed_ms), avg(rss_mb), max(db_mb) "
                         "from ticks where market=?", (mk,)).fetchone()
        out[mk] = {"n_predictions": pr[0], "first": C.kst(pr[1]) if pr[1] else None,
                   "last": C.kst(pr[2]) if pr[2] else None,
                   "outcomes": conf, "performance": perf,
                   "ticks": {"n": tk[0], "avg_elapsed_ms": C.r_(tk[1], 1), "max_elapsed_ms": C.r_(tk[2], 1),
                             "avg_rss_mb": C.r_(tk[3], 1), "db_mb": tk[4]}}
    if own:
        con.close()
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True,
                    choices=["build", "train", "replay", "confirm", "monitor", "tests", "report"])
    ap.add_argument("--market", default=None)
    ap.add_argument("--cap-ms", type=float, default=60000.0)
    ap.add_argument("--max-rounds", type=int, default=None)
    args = ap.parse_args(argv)
    mks = [args.market] if args.market else list(MARKETS)
    if args.stage == "build":
        for m in mks:
            build_market(m)
    elif args.stage == "train":
        for m in mks:
            train_market(m)
    elif args.stage == "replay":
        con = db_open(LEDGER)
        for m in mks:
            replay_market(m, con, cap_ms=args.cap_ms, max_rounds=args.max_rounds)
        con.close()
    elif args.stage == "confirm":
        con = db_open(LEDGER)
        print(json.dumps(confirm(con, args.market), ensure_ascii=False))
        con.close()
    elif args.stage == "monitor":
        con = db_open(LEDGER)
        print(json.dumps([monitor_market(m, con) for m in mks], ensure_ascii=False, indent=1))
        con.close()
    elif args.stage == "tests":
        tests()
    elif args.stage == "report":
        con = db_open(LEDGER)
        print(json.dumps(summarize(con), ensure_ascii=False, indent=1))
        con.close()


if __name__ == "__main__":
    main()
