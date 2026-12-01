#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P85 트랙D — Layer2: 실제 수신(first_received) 기준 A/B (업비트 라이브).

판단 시점 D에 실제로 도착한 봉(received_at <= D)만 입력으로 쓴다.
수집 중단/수신 지연을 분리 계상한다.
"""
from __future__ import annotations

import json
import os
import sqlite3
import urllib.parse
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from numpy.lib.stride_tricks import sliding_window_view

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p85d_core as P  # noqa: E402

ROOT = P.ROOT
ART = P.ART
KST = P.KST
DB = os.path.join(os.path.dirname(ROOT), "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
BUDGET = 15
SLOTS = 3
COOLDOWN = 1800
HOLD_MIN = 120
COST = 0.20
LEAD_WIN = 120 * 60

DAYS = [20261121, 20261122, 20261123, 20261124, 20261125]


def load_sql(day: int, ndays: int = 2):
    day0 = int(datetime.strptime(str(day), "%Y%m%d").replace(tzinfo=KST).timestamp())
    t0, t1 = day0, day0 + ndays * 86400
    d0 = datetime.strptime(str(day), "%Y%m%d")
    d1 = d0 + timedelta(days=ndays)
    con = sqlite3.connect("file:" + urllib.parse.quote(DB) + "?mode=ro", uri=True)
    rows = con.execute(
        "SELECT market, ts_kst, open, high, low, close, trade_price FROM candles_1m "
        "WHERE ts_kst>=? AND ts_kst<? ",
        (d0.strftime("%Y-%m-%dT%H:%M:%S"), d1.strftime("%Y-%m-%dT%H:%M:%S"))).fetchall()
    rows = [(r[0], int(datetime.fromisoformat(r[1]).replace(tzinfo=KST).timestamp()),
             r[2], r[3], r[4], r[5], r[6]) for r in rows]
    recv = con.execute(
        "SELECT market, bar_ts, received_at FROM bar_receipts WHERE bar_ts>=? AND bar_ts<?",
        (t0 - 3600, t1)).fetchall()
    con.close()
    return rows, recv, day0


def build_recv_array(markets, recv, day0, nmin, mi):
    """(M, nmin) 각 분의 최초 수신시각(초). 없으면 0."""
    R = np.zeros((len(mi), nmin), dtype=np.int64)
    for m, ts, ra in recv:
        i = mi.idx.get(m)
        if i is None:
            continue
        off = (ts - day0) // 60
        if 0 <= off < nmin:
            if R[i, off] == 0 or ra < R[i, off]:
                R[i, off] = ra
    return R


def known_minute(R, HAS, Dgrid):
    """Dgrid(epoch초 배열) 시점에 '마지막으로 알려진 분'. (M, len(Dgrid))"""
    M, N = R.shape
    K = np.full((M, len(Dgrid)), -1, dtype=np.int32)
    ar = np.arange(N)
    for i in range(M):
        valid = (R[i] > 0) & HAS[i]
        if not valid.any():
            continue
        idx = ar[valid]
        rec = R[i, valid]
        order = np.argsort(rec, kind="stable")
        rec_s, ts_s = rec[order], idx[order]
        ccmax = np.maximum.accumulate(ts_s)
        p = np.searchsorted(rec_s, Dgrid, side="right") - 1
        ok = p >= 0
        K[i, ok] = ccmax[p[ok]]
    return K


def main():
    t0 = time.time()
    con = sqlite3.connect("file:" + urllib.parse.quote(DB) + "?mode=ro", uri=True)
    markets = sorted(r[0] for r in con.execute("SELECT DISTINCT market FROM candles_1m"))
    con.close()
    mi = P.MarketIndex(markets)
    print("markets", len(mi), flush=True)

    alerts, events, days_info = [], [], []
    buf = __import__("collections").deque(maxlen=5)
    # 워밍업: 11-16~11-20 tv5 (baseline)
    for wd in [20261116, 20261117, 20261118, 20261119, 20261120]:
        rows, recv, day0 = load_sql(wd, 1)
        tab = pa.Table.from_pylist([dict(market=r[0], ts=r[1], open=r[2], high=r[3], low=r[4],
                                         close=r[5], tv=r[6], vol=0.0) for r in rows])
        if tab.num_rows == 0:
            continue
        mats = P.build_matrices(tab, mi, day0, 1440)
        CF, AGE = P.ffill_close(mats["C"], mats["HAS"])
        F = P.compute_features(mats["C"], mats["H"], mats["L"], mats["TV"], mats["HAS"],
                               CF, AGE, None, np.zeros(1440))
        buf.append(F["tv5"].astype(np.float32))
        print(" warm", wd, len(rows), flush=True)

    for day in DAYS:
        rows, recv, day0 = load_sql(day, 2)
        if not rows:
            continue
        tab = pa.Table.from_pylist([dict(market=r[0], ts=r[1], open=r[2], high=r[3], low=r[4],
                                         close=r[5], tv=r[6], vol=0.0) for r in rows])
        mats = P.build_matrices(tab, mi, day0, 2880)
        C0, H0, L0, TV0, HAS0 = mats["C"], mats["H"], mats["L"], mats["TV"], mats["HAS"]
        CF, AGE = P.ffill_close(C0, HAS0)
        M, N = C0.shape
        R = build_recv_array(markets, recv, day0, 2880, mi)

        base5 = np.concatenate([np.median(np.stack(list(buf), 0), axis=0)] * 2, axis=1).astype(np.float32)
        with np.errstate(all="ignore"):
            lc = np.log(np.where(CF > 0, CF, np.nan))
            r15 = np.full((M, N), np.nan, dtype=np.float32)
            r15[:, 15:] = lc[:, 15:] - lc[:, :-15]
            r15 = np.where(np.isfinite(r15) & (AGE <= P.FRESH_MAX), r15, np.nan)
            mkt15 = P.cross_median(r15)
        F = P.compute_features(C0, H0, L0, TV0, HAS0, CF, AGE, base5, mkt15)
        buf.append(F["tv5"][:, :1440].astype(np.float32).copy())

        Dgrid_min = np.arange(65, 1440, 5)
        Dgrid = day0 + Dgrid_min * 60
        K = known_minute(R, HAS0, Dgrid)          # (M, nD)
        nD = len(Dgrid_min)
        ok_flat = (np.isfinite(CF) & (AGE <= P.FRESH_MAX) & (CF >= P.GATE_PRICE))
        # 유효 판단: k(D) 위치만 검사
        check = np.zeros((M, N), dtype=bool)
        for i in range(M):
            for di in range(nD):
                k = K[i, di]
                if k >= 0:
                    check[i, k] = True
        # CUSUM 입력 유효성(분 단위): 실제 수신된 봉만 사용
        okm = (np.isfinite(CF) & (AGE <= P.FRESH_MAX) & (CF >= P.GATE_PRICE)
               & (F["tv60"] >= P.GATE_TV60) & (F["bars60"] >= P.GATE_BARS60))
        S, FIRE = P.cusum_walk(F["comp"], okm, check, P.CUSUM_K, P.CUSUM_H, P.COOLDOWN_MIN)

        # CUSUM 알림: D별 k(D) 위치에서 FIRE
        for di, D in enumerate(Dgrid_min):
            for i in range(M):
                k = K[i, di]
                if k >= 0 and FIRE[i, k]:
                    alerts.append(dict(source="CUSUM", market=markets[i], day=day,
                                       signal_ts=int(day0 + k * 60), alert_ts=int(day0 + D * 60 + 20),
                                       dec_min=int(D), price=float(CF[i, k]),
                                       tv60=float(F["tv60"][i, k]), cusum_s=float(S[i, k]),
                                       z1=None, z2=None, z3=None, pos=None, ret60=None))

        # GEN3: 신호봉이 '보이는' 첫 결정에 알림
        gen3_bars = defaultdict(list)   # market idx -> [(ts_bar, fields)]
        for i in range(M):
            has = np.nonzero(HAS0[i, :1440])[0]
            if len(has) < 70:
                continue
            ts_s = day0 + has.astype(np.int64) * 60
            gidx, gf = P.gen3_signals(C0[i, has].astype(np.float64), H0[i, has].astype(np.float64),
                                      L0[i, has].astype(np.float64), TV0[i, has].astype(np.float64),
                                      ts_s, day0)
            for g in gidx.tolist():
                gen3_bars[i].append((int(ts_s[g]), float(gf["pos"][g]), float(gf["ret60"][g]),
                                     float(gf["tv60"][g])))
        for i in range(M):
            if not gen3_bars[i]:
                continue
            gb = sorted(gen3_bars[i])
            used = set()
            for di, D in enumerate(Dgrid_min):
                k = K[i, di]
                if k < 0:
                    continue
                ts_k = day0 + k * 60
                new = [g for g in gb if g[0] <= ts_k and g[0] not in used]
                if not new:
                    continue
                g = new[0]
                used.add(g[0])
                alerts.append(dict(source="GEN3", market=markets[i], day=day,
                                   signal_ts=g[0], alert_ts=int(day0 + D * 60 + 20),
                                   dec_min=int(D), price=float(g[2] and C0[i, min(k, N - 1)]) if False else float(CF[i, k]),
                                   tv60=float(g[3]), cusum_s=None, z1=None, z2=None, z3=None,
                                   pos=float(g[1]), ret60=float(g[2])))

        # 사건
        Hp = np.where(np.isfinite(H0), H0, -np.inf).astype(np.float64)
        fwd = sliding_window_view(Hp[:, 1:], P.EVENT_LOOKAHEAD, axis=1).max(axis=2)
        arN = np.arange(N)
        timely = (R > 0) & (R <= (day0 + arN * 60 + 300)[None, :])
        for i in range(M):
            has = np.nonzero(HAS0[i, :1440])[0]
            if len(has) < 70:
                continue
            ts_s = day0 + has * 60
            cs = C0[i, has].astype(np.float64)
            tvs = TV0[i, has].astype(np.float64)
            csum = np.cumsum(tvs)
            lo = np.searchsorted(ts_s, ts_s - 3540, side="left")
            tv60 = csum - np.where(lo > 0, csum[np.maximum(lo - 1, 0)], 0.0)
            ri = np.searchsorted(ts_s, ts_s - 3600, side="right") - 1
            okr = ri >= 0
            rc = np.where(okr, cs[np.maximum(ri, 0)], np.nan)
            ret60 = (cs / rc - 1.0) * 100.0
            fmax = fwd[i, has]
            rise = fmax / cs - 1.0
            okv = ((has >= 60) & (cs >= P.GATE_PRICE) & (tv60 >= P.EVENT_TV60) & okr
                   & np.isfinite(ret60) & (ret60 < 2.0) & np.isfinite(fmax) & (rise >= 0.05))
            for q in np.nonzero(okv)[0].tolist():
                e_ts = int(ts_s[q])
                win = has[(ts_s >= e_ts - 3600) & (ts_s < e_ts)]
                # 수집 중단: 직전 60분에 '제때(300초 내)' 도착한 봉이 하나도 없음
                n_timely = int(timely[i, win].sum()) if len(win) else 0
                outage = (len(win) == 0) or (n_timely == 0)
                # 수신 지연: 봉은 있으나 사건 직전 결정 시점에 그 봉을 알 수 없었음
                delayed = False
                if not outage:
                    di = int(np.searchsorted(Dgrid_min, (e_ts - day0) // 60, side="right") - 1)
                    di = max(0, min(di, nD - 1))
                    k_at = K[i, di]
                    known_ts = day0 + k_at * 60 if k_at >= 0 else -1
                    delayed = known_ts < (e_ts - 3600)
                events.append(dict(market=markets[i], day=day, e_ts=e_ts, close=float(cs[q]),
                                   ret60=float(ret60[q]), tv60=float(tv60[q]),
                                   fwd_max=float(fmax[q]), rise=float(rise[q]),
                                   outage=int(outage), delayed=int(delayed and not outage)))

        days_info.append(dict(day=day, bars=len(rows), receipts=len(recv),
                              markets=int((HAS0[:, :1440].sum(1) > 0).sum())))
        print(day, "alerts", len(alerts), "events", len(events), f"{time.time()-t0:.0f}s", flush=True)

    # 30분 쿨다운(소스별)
    alerts.sort(key=lambda r: (r["market"], r["source"], r["signal_ts"]))
    ded, last = [], {}
    for r in alerts:
        key = (r["market"], r["source"])
        if key in last and r["signal_ts"] - last[key] < COOLDOWN * 60:
            continue
        last[key] = r["signal_ts"]
        ded.append(r)
    pq.write_table(pa.Table.from_pylist(ded, schema=P.ALERT_SCHEMA), os.path.join(ART, "l2_alerts.parquet"))

    events.sort(key=lambda r: (r["market"], r["e_ts"]))
    ev, last = [], {}
    for r in events:
        if r["market"] in last and r["e_ts"] - last[r["market"]] < P.EVENT_DEDUPE_MIN * 60:
            continue
        last[r["market"]] = r["e_ts"]
        ev.append(r)
    pq.write_table(pa.Table.from_pylist(ev), os.path.join(ART, "l2_events.parquet"))
    with open(os.path.join(ART, "l2_days.json"), "w") as f:
        json.dump(dict(days=days_info, alerts=len(ded), events=len(ev)), f, ensure_ascii=False)
    print("saved", len(ded), len(ev), f"{time.time()-t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
