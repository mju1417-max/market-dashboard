#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P85 트랙D — CUSUM 전조탐지기 A/B: 데이터·특징·사건 빌더.

사전 고정: research/.p85_track_d/prereg_v1.json (실행 전 고정)
입력: research/.p85_track_d/up_kst/kst_day=*/... (업비트 공식 90일 1분봉, KST 일자 파티션)

산출: artifacts/up_alerts.parquet, up_events.parquet, up_days.json
"""
from __future__ import annotations

import json
import os
import time
from collections import deque
from datetime import datetime, timedelta, timezone

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from numpy.lib.stride_tricks import sliding_window_view

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BASE = os.path.join(ROOT, ".p85_track_d")
UP_KST = os.path.join(BASE, "up_kst")
ART = os.path.join(BASE, "artifacts")
KST = timezone(timedelta(hours=9))

W1, W2, W3 = 0.4, 0.4, 0.2
CUSUM_K = 0.75
CUSUM_H = 4.0
COOLDOWN_MIN = 30
GATE_PRICE = 10.0
GATE_TV60 = 1.0e7
GATE_BARS60 = 30
FRESH_MAX = 3
CUTOFF_MIN = 5
BASELINE_DAYS = 5
BASELINE_MIN_DAYS = 3
GRID = 5
EVENT_TV60 = 1.0e7
EVENT_LOOKAHEAD = 60
EVENT_DEDUPE_MIN = 120
SEND_DELAY = 20


def day_dir(day: int) -> str:
    return os.path.join(UP_KST, f"kst_day={day}")


def load_range(day: int, ndays: int = 2):
    tabs = []
    for k in range(ndays):
        p = day_dir(day + k)
        if not os.path.isdir(p):
            return None
        tabs.append(pq.read_table(p))
    return pa.concat_tables(tabs)


class MarketIndex:
    def __init__(self, markets):
        self.markets = list(markets)
        self.idx = {m: i for i, m in enumerate(self.markets)}

    def __len__(self):
        return len(self.markets)


def build_matrices(tab, mi: MarketIndex, day0: int, nmin: int = 2880):
    market = tab.column("market").to_pylist()
    ts = np.asarray(tab.column("ts").to_numpy())
    o = np.asarray(tab.column("open").to_numpy(), dtype=np.float32)
    h = np.asarray(tab.column("high").to_numpy(), dtype=np.float32)
    l = np.asarray(tab.column("low").to_numpy(), dtype=np.float32)
    c = np.asarray(tab.column("close").to_numpy(), dtype=np.float32)
    tv = np.asarray(tab.column("tv").to_numpy(), dtype=np.float32)
    m = np.fromiter((mi.idx[x] for x in market), dtype=np.int32, count=len(market))
    off = ((ts - day0) // 60).astype(np.int32)
    M = len(mi)
    C = np.full((M, nmin), np.nan, dtype=np.float32)
    H = np.full((M, nmin), np.nan, dtype=np.float32)
    L = np.full((M, nmin), np.nan, dtype=np.float32)
    O = np.full((M, nmin), np.nan, dtype=np.float32)
    TV = np.zeros((M, nmin), dtype=np.float32)
    HAS = np.zeros((M, nmin), dtype=bool)
    ok = (off >= 0) & (off < nmin)
    m, off = m[ok], off[ok]
    C[m, off] = c[ok]
    H[m, off] = h[ok]
    L[m, off] = l[ok]
    O[m, off] = o[ok]
    TV[m, off] = tv[ok]
    HAS[m, off] = True
    return dict(C=C, H=H, L=L, O=O, TV=TV, HAS=HAS)


def ffill_close(C: np.ndarray, HAS: np.ndarray):
    M, N = C.shape
    ar = np.arange(N)[None, :]
    idx = np.where(HAS, ar, -1)
    last = np.maximum.accumulate(idx, axis=1)
    valid = last >= 0
    CF = np.where(valid, np.take_along_axis(np.nan_to_num(C, nan=0.0), np.maximum(last, 0), axis=1), np.nan)
    AGE = np.where(valid, ar - last, 30000).astype(np.int16)
    return CF.astype(np.float32), AGE


def rolling_sum(A: np.ndarray, w: int):
    cs = np.cumsum(A, axis=1, dtype=np.float64)
    out = cs.copy()
    out[:, w:] = cs[:, w:] - cs[:, :-w]
    out[:, :w] = cs[:, :w]
    return out


def cross_median(A: np.ndarray):
    with np.errstate(all="ignore"):
        return np.nanmedian(A, axis=0)


def compute_features(C, H, L, TV, HAS, CF, AGE, base5, mkt15):
    M, N = C.shape
    with np.errstate(all="ignore"):
        lc = np.log(np.where(CF > 0, CF, np.nan))
        d1 = np.diff(lc, axis=1, prepend=np.nan)
        good = np.isfinite(d1) & (AGE <= FRESH_MAX)
        ret1 = np.where(good, d1, 0.0)
        cnt1 = good.astype(np.float64)

        r15 = np.full((M, N), np.nan)
        r15[:, 15:] = lc[:, 15:] - lc[:, :-15]
        r15 = np.where(np.isfinite(r15) & (AGE <= FRESH_MAX), r15, np.nan)

        s1 = rolling_sum(ret1, 60)
        s2 = rolling_sum(ret1 * ret1, 60)
        n1 = rolling_sum(cnt1, 60)
        mm = np.where(n1 >= 20, s1 / np.maximum(n1, 1), np.nan)
        var = np.where(n1 >= 20, s2 / np.maximum(n1, 1) - mm ** 2, np.nan)
        vol60 = np.sqrt(np.maximum(var, 0.0))

        tv5 = rolling_sum(TV, 5)
        if base5 is not None:
            z2 = np.log((tv5 + 1e5) / (base5 + 1e5))
        else:
            z2 = np.full((M, N), np.nan)
        z2 = np.clip(np.where(np.isfinite(z2), z2, np.nan), -2, 6)

        Hp = np.where(np.isfinite(H), H, -np.inf)
        Lp = np.where(np.isfinite(L), L, np.inf)
        r5 = np.full((M, N), np.nan)
        for j in range(4, N):
            hh = Hp[:, j - 4:j + 1].max(axis=1)
            ll = Lp[:, j - 4:j + 1].min(axis=1)
            r5[:, j] = (hh - ll) / np.where(CF[:, j] > 0, CF[:, j], np.nan)
        r5 = np.where(np.isfinite(r5), r5, 0.0)
        mean5 = rolling_sum(r5, 5) / 5.0
        cs = np.cumsum(r5, axis=1, dtype=np.float64)
        base_rng = np.full((M, N), np.nan)
        base_rng[:, 60:] = (cs[:, 55:N - 5] - cs[:, 0:N - 60]) / 55.0
        vexp = mean5 / np.where(base_rng > 1e-7, base_rng, np.nan)
        z3 = np.clip(np.where(np.isfinite(vexp), vexp - 1.0, np.nan), -1, 5)

        z1 = (r15 - mkt15[None, :]) / (vol60 * np.sqrt(15.0) + 1e-4)
        z1 = np.clip(np.where(np.isfinite(z1), z1, np.nan), -6, 6)

        comp = W1 * z1 + W2 * z2 + W3 * z3
        comp = np.where(np.isfinite(comp), comp, 0.0)

        tv60 = rolling_sum(TV, 60)
        bars60 = rolling_sum(HAS.astype(np.float64), 60)

    return dict(z1=z1, z2=z2, z3=z3, comp=comp.astype(np.float32), vol60=vol60,
                tv5=tv5, tv60=tv60, bars60=bars60, ret15=r15)


try:
    from numba import njit

    @njit(cache=False, fastmath=True)
    def cusum_walk(comp, ok, check, k, h, cooldown):
        M, N = comp.shape
        S = np.zeros((M, N), dtype=np.float32)
        FIRE = np.zeros((M, N), dtype=np.int8)
        for i in range(M):
            s = 0.0
            cd = 0
            for j in range(N):
                if not ok[i, j]:
                    S[i, j] = s
                    continue
                if cd > 0:
                    cd -= 1
                s = s + comp[i, j] - k
                if s < 0.0:
                    s = 0.0
                if check[i, j] and s >= h and cd == 0:
                    FIRE[i, j] = 1
                    s = 0.0
                    cd = cooldown
                S[i, j] = s
        return S, FIRE

    NUMBA = True
except Exception:  # pragma: no cover
    NUMBA = False

    def cusum_walk(comp, ok, check, k, h, cooldown):
        M, N = comp.shape
        S = np.zeros((M, N), dtype=np.float32)
        FIRE = np.zeros((M, N), dtype=np.int8)
        for i in range(M):
            s = 0.0
            cd = 0
            for j in range(N):
                if not ok[i, j]:
                    S[i, j] = s
                    continue
                if cd > 0:
                    cd -= 1
                s = s + comp[i, j] - k
                if s < 0.0:
                    s = 0.0
                if check[i, j] and s >= h and cd == 0:
                    FIRE[i, j] = 1
                    s = 0.0
                    cd = cooldown
                S[i, j] = s
        return S, FIRE


def gen3_signals(cs, hs, ls, tvs, ts_s, day0, price_min=GATE_PRICE):
    """GEN3 동결 규칙 벡터화(한 KST 일자 안의 관측봉).

    ts_s의 모든 봉은 같은 KST 일자(day0 자정 이후)라는 전제 — 60분 기준봉도 같은 일자다.
    """
    n = len(ts_s)
    if n == 0:
        return np.array([], dtype=np.int64), None
    col = ((ts_s - day0) // 60).astype(np.int64)  # 자정 기준 분
    csum = np.cumsum(tvs)
    lo_idx = np.searchsorted(ts_s, ts_s - 59 * 60, side="left")
    tv60 = csum - np.where(lo_idx > 0, csum[np.maximum(lo_idx - 1, 0)], 0.0)
    ref_idx = np.searchsorted(ts_s, ts_s - 3600, side="right") - 1
    ok_ref = ref_idx >= 0
    ref_c = np.where(ok_ref, cs[np.maximum(ref_idx, 0)], np.nan)
    dh = np.maximum.accumulate(hs)
    dl = np.minimum.accumulate(np.where(ls > 0, ls, np.inf))
    pos = (cs - dl) / np.maximum(dh - dl, 1e-9)
    ret60 = (cs / ref_c - 1.0) * 100.0
    ok = (ok_ref & (col >= 60) & np.isfinite(ret60)
          & (pos <= 0.15 + 1e-12) & (ret60 <= -1.5) & (tv60 >= GATE_TV60) & (cs >= price_min))
    idx = np.nonzero(ok)[0]
    return idx, dict(pos=pos, ret60=ret60, tv60=tv60)


ALERT_SCHEMA = pa.schema([
    ("source", pa.string()), ("market", pa.string()), ("day", pa.int32()),
    ("signal_ts", pa.int64()), ("alert_ts", pa.int64()), ("dec_min", pa.int16()),
    ("price", pa.float64()), ("tv60", pa.float64()),
    ("z1", pa.float32()), ("z2", pa.float32()), ("z3", pa.float32()),
    ("cusum_s", pa.float32()), ("pos", pa.float32()), ("ret60", pa.float32()),
])
EVENT_SCHEMA = pa.schema([
    ("market", pa.string()), ("day", pa.int32()), ("e_ts", pa.int64()),
    ("close", pa.float64()), ("ret60", pa.float64()), ("tv60", pa.float64()),
    ("fwd_max", pa.float64()), ("rise", pa.float64()),
])


def _f32(x):
    v = float(x)
    return v if np.isfinite(v) else None


def main():
    import gc
    t_start = time.time()
    os.makedirs(ART, exist_ok=True)
    limit = int(os.environ.get("P85_DAYS_LIMIT", "0")) or None
    kv = float(os.environ.get("P85_K", CUSUM_K))
    hv = float(os.environ.get("P85_H", CUSUM_H))
    tag = os.environ.get("P85_TAG", "")
    days = sorted(int(p.split("=")[1]) for p in os.listdir(UP_KST) if p.startswith("kst_day="))
    markets = set()
    for d in days:
        markets.update(pq.read_table(day_dir(d), columns=["market"]).column("market").to_pylist())
    mi = MarketIndex(sorted(markets))
    print(f"markets={len(mi)} days={len(days)} numba={NUMBA}", flush=True)

    buf = deque(maxlen=BASELINE_DAYS)
    day_stats, proc_days = [], []
    n_alerts = n_events = 0
    last_alert, last_event = {}, {}
    aw = pq.ParquetWriter(os.path.join(ART, f"up_alerts{tag}.parquet"), ALERT_SCHEMA)
    ew = pq.ParquetWriter(os.path.join(ART, f"up_events{tag}.parquet"), EVENT_SCHEMA)

    for di, day in enumerate(days):
        tab = load_range(day, 2)
        if tab is None:
            continue
        day0 = int(datetime.strptime(str(day), "%Y%m%d").replace(tzinfo=KST).timestamp())
        mats = build_matrices(tab, mi, day0, 2880)
        del tab
        C0, H0, L0, TV0, HAS0 = mats["C"], mats["H"], mats["L"], mats["TV"], mats["HAS"]
        CF, AGE = ffill_close(C0, HAS0)
        M, N = C0.shape

        if len(buf) >= BASELINE_MIN_DAYS:
            base5 = np.concatenate([np.median(np.stack(list(buf), 0), axis=0)] * 2, axis=1).astype(np.float32)
        else:
            base5 = None
        with np.errstate(all="ignore"):
            lc = np.log(np.where(CF > 0, CF, np.nan))
            r15 = np.full((M, N), np.nan, dtype=np.float32)
            r15[:, 15:] = lc[:, 15:] - lc[:, :-15]
            r15 = np.where(np.isfinite(r15) & (AGE <= FRESH_MAX), r15, np.nan)
            mkt15 = cross_median(r15)
        del lc, r15
        F = compute_features(C0, H0, L0, TV0, HAS0, CF, AGE, base5, mkt15)
        del base5, mkt15

        ok = (np.isfinite(CF) & (AGE <= FRESH_MAX) & (CF >= GATE_PRICE)
              & (F["tv60"] >= GATE_TV60) & (F["bars60"] >= GATE_BARS60))
        check = np.zeros((M, N), dtype=bool)
        for D in range(65, 1440, GRID):
            check[:, D - CUTOFF_MIN] = True
        S, FIRE = cusum_walk(F["comp"], ok, check, kv, hv, COOLDOWN_MIN)

        arows, erows = [], []
        fi, fj = np.nonzero(FIRE)
        for i, j in zip(fi.tolist(), fj.tolist()):
            D = j + CUTOFF_MIN
            arows.append(dict(
                source="CUSUM", market=mi.markets[i], day=day,
                signal_ts=day0 + j * 60, alert_ts=day0 + D * 60 + SEND_DELAY, dec_min=D,
                price=float(CF[i, j]), tv60=float(F["tv60"][i, j]),
                z1=_f32(F["z1"][i, j]), z2=_f32(F["z2"][i, j]), z3=_f32(F["z3"][i, j]),
                cusum_s=float(S[i, j]), pos=None, ret60=None))

        for i in range(M):
            has = np.nonzero(HAS0[i, :1440])[0]
            if len(has) < 70:
                continue
            ts_s = day0 + has.astype(np.int64) * 60
            cs = C0[i, has].astype(np.float64)
            hs = H0[i, has].astype(np.float64)
            ls = L0[i, has].astype(np.float64)
            tvs = TV0[i, has].astype(np.float64)
            gidx, gf = gen3_signals(cs, hs, ls, tvs, ts_s, day0)
            for g in gidx.tolist():
                ts_bar = int(ts_s[g])
                D = int(np.ceil(((ts_bar - day0 + 300) / 60.0) / GRID) * GRID)
                if D > 1439 or D < 65:
                    continue
                arows.append(dict(
                    source="GEN3", market=mi.markets[i], day=day,
                    signal_ts=ts_bar, alert_ts=day0 + D * 60 + SEND_DELAY, dec_min=D,
                    price=float(cs[g]), tv60=float(gf["tv60"][g]),
                    z1=None, z2=None, z3=None, cusum_s=None,
                    pos=float(gf["pos"][g]), ret60=float(gf["ret60"][g])))

        # ── 고유 급등 사건 (벡터화) ─────────────────────────────────
        Hp = np.where(np.isfinite(H0), H0, -np.inf).astype(np.float64)
        fwd = sliding_window_view(Hp[:, 1:], EVENT_LOOKAHEAD, axis=1).max(axis=2)
        del Hp
        for i in range(M):
            has = np.nonzero(HAS0[i, :1440])[0]
            if len(has) < 70:
                continue
            ts_s = day0 + has * 60
            cs = C0[i, has].astype(np.float64)
            tvs = TV0[i, has].astype(np.float64)
            csum = np.cumsum(tvs)
            lo_idx = np.searchsorted(ts_s, ts_s - 59 * 60, side="left")
            tv60 = csum - np.where(lo_idx > 0, csum[np.maximum(lo_idx - 1, 0)], 0.0)
            ref_idx = np.searchsorted(ts_s, ts_s - 3600, side="right") - 1
            ok_ref = ref_idx >= 0
            ref_c = np.where(ok_ref, cs[np.maximum(ref_idx, 0)], np.nan)
            ret60 = (cs / ref_c - 1.0) * 100.0
            fmax = fwd[i, has]
            rise = fmax / cs - 1.0
            okv = ((has >= 60) & (cs >= GATE_PRICE) & (tv60 >= EVENT_TV60) & ok_ref
                   & np.isfinite(ret60) & (ret60 < 2.0)
                   & np.isfinite(fmax) & (rise >= 0.05))
            for q in np.nonzero(okv)[0].tolist():
                erows.append(dict(market=mi.markets[i], day=day, e_ts=int(ts_s[q]),
                                  close=float(cs[q]), ret60=float(ret60[q]),
                                  tv60=float(tv60[q]), fwd_max=float(fmax[q]),
                                  rise=float(rise[q])))
        del fwd

        # ── 일자 단위 중복제거 후 즉시 기록 ─────────────────────────
        arows.sort(key=lambda r: (r["market"], r["source"], r["signal_ts"]))
        kept = []
        for r in arows:
            key = (r["market"], r["source"])
            if key in last_alert and r["signal_ts"] - last_alert[key] < COOLDOWN_MIN * 60:
                continue
            last_alert[key] = r["signal_ts"]
            kept.append(r)
        if kept:
            aw.write_table(pa.Table.from_pylist(kept, schema=ALERT_SCHEMA))
            n_alerts += len(kept)

        erows.sort(key=lambda r: (r["market"], r["e_ts"]))
        ekept = []
        for r in erows:
            m = r["market"]
            if m in last_event and r["e_ts"] - last_event[m] < EVENT_DEDUPE_MIN * 60:
                continue
            last_event[m] = r["e_ts"]
            ekept.append(r)
        if ekept:
            ew.write_table(pa.Table.from_pylist(ekept, schema=EVENT_SCHEMA))
            n_events += len(ekept)

        buf.append(F["tv5"][:, :1440].astype(np.float32).copy())
        day_stats.append(dict(day=day, markets_evaluated=int(ok[:, :1440].sum()),
                              alerts=len(kept), events=len(ekept)))
        proc_days.append(day)
        print(f"[{di+1}/{len(days)}] {day} alerts={n_alerts} events={n_events} "
              f"{time.time()-t_start:.0f}s", flush=True)
        del mats, C0, H0, L0, TV0, HAS0, CF, AGE, F, S, FIRE, check, ok, arows, erows
        gc.collect()
        if limit and len(proc_days) >= limit:
            break

    aw.close()
    ew.close()
    with open(os.path.join(ART, f"up_days{tag}.json"), "w") as f:
        json.dump(dict(days=proc_days, stats=day_stats, markets=len(mi), numba=NUMBA,
                       alerts=n_alerts, events=n_events), f, ensure_ascii=False)
    print(f"done alerts={n_alerts} events={n_events} {time.time()-t_start:.0f}s", flush=True)


if __name__ == "__main__":
    main()
