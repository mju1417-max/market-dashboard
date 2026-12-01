#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P85 트랙D — KR·US 시장별 재검증: 거래시간·가격/유동성 문턱·수신 지연 분포 반영.

KR: 09:00~15:30 KST, 가격>=1000원, 60분 거래대금>=1억원, 수치 = 지수 대비 상대수익 사용
US: 09:30~16:00 ET, 가격>=$1, 60분 거래대금>=$10만, ET 일자 기준
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
import urllib.parse
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from numpy.lib.stride_tricks import sliding_window_view

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p85d_core as P  # noqa: E402
import p85d_ab as AB  # noqa: E402

ART = P.ART
KST = P.KST
ET = ZoneInfo("America/New_York")
WS = os.path.dirname(P.ROOT)

CFG = {
    "KR": dict(db=os.path.join(WS, "scheduled-actions", "🇰🇷-한국주식-패턴-분석", "state", "kr_1m.db"),
               tz=KST, s0=540, s1=930, price_min=1000.0, tv_min=1.0e8, topn=600),
    "US": dict(db=os.path.join(WS, "scheduled-actions", "🇺🇸-미국주식-패턴-분석", "state", "us_1m.db"),
               tz=ET, s0=570, s1=960, price_min=1.0, tv_min=1.0e5, topn=600),
}


def day0_of(tz, day):
    return int(datetime(day // 10000, (day // 100) % 100, day % 100, tzinfo=tz).timestamp())


def load(db, t0, t1, syms):
    con = sqlite3.connect("file:" + urllib.parse.quote(db) + "?mode=ro", uri=True)
    ph = ",".join("?" * len(syms))
    rows = con.execute("SELECT symbol, ts_utc, open, high, low, close, close*volume, volume "
                       "FROM candles_1m WHERE ts_utc>=? AND ts_utc<? AND symbol IN (" + ph + ")",
                       [int(t0), int(t1)] + list(syms)).fetchall()
    recv = con.execute("SELECT symbol, bar_ts, received_at FROM bar_receipts "
                       "WHERE bar_ts>=? AND bar_ts<?", (int(t0) - 3600, int(t1))).fetchall()
    con.close()
    return rows, recv


def run(market, kv=P.CUSUM_K, hv=P.CUSUM_H, tag="primary"):
    cfg = CFG[market]
    t0 = time.time()
    db = cfg["db"]
    con = sqlite3.connect("file:" + urllib.parse.quote(db) + "?mode=ro", uri=True)
    rr = con.execute("SELECT min(ts_utc), max(ts_utc) FROM candles_1m").fetchone()
    tv = con.execute("SELECT symbol, SUM(close*volume) tv FROM candles_1m GROUP BY symbol "
                     "ORDER BY tv DESC LIMIT ?", (cfg["topn"],)).fetchall()
    con.close()
    symbols = sorted(x[0] for x in tv)
    mi = P.MarketIndex(symbols)
    lo = int(rr[0]); hi = int(rr[1])
    d0 = datetime.fromtimestamp(lo, cfg["tz"]).date()
    d1 = datetime.fromtimestamp(hi, cfg["tz"]).date()
    days = []
    d = d0
    while d <= d1:
        days.append(int(d.strftime("%Y%m%d")))
        d += timedelta(days=1)
    print(market, "symbols", len(symbols), "days", days[0], days[-1], len(days), flush=True)

    alerts, events, recinfo = [], [], []
    buf = __import__("collections").deque(maxlen=5)
    for di, day in enumerate(days):
        day0 = day0_of(cfg["tz"], day)
        rows, recv = load(db, day0, day0 + 86400, symbols)
        if not rows:
            continue
        sets = {m: i for i, m in enumerate(mi.markets)}
        tab = pa.Table.from_pylist([dict(market=r[0], ts=r[1], open=r[2], high=r[3], low=r[4],
                                         close=r[5], tv=r[6], vol=0.0) for r in rows if r[0] in sets])
        if tab.num_rows == 0:
            continue
        mats = P.build_matrices(tab, mi, day0, 2880)
        C, H, L, TV, HAS = mats["C"], mats["H"], mats["L"], mats["TV"], mats["HAS"]
        CF, AGE = P.ffill_close(C, HAS)
        M, N = C.shape
        # 세션 안에서만 유효
        ar = np.arange(N) % 1440
        inseason = (ar >= cfg["s0"]) & (ar < cfg["s1"])
        HASs = HAS & inseason[None, :]
        base_kind = "history5d"
        if len(buf) >= 3:
            base5 = np.concatenate([np.median(np.stack(list(buf), 0), axis=0)] * 2, axis=1).astype(np.float32)
        else:
            base_kind = "local60m"
        with np.errstate(all="ignore"):
            lc = np.log(np.where(CF > 0, CF, np.nan))
            r15 = np.full((M, N), np.nan, dtype=np.float32)
            r15[:, 15:] = lc[:, 15:] - lc[:, :-15]
            r15 = np.where(np.isfinite(r15) & (AGE <= P.FRESH_MAX), r15, np.nan)
            mkt15 = P.cross_median(r15)
        if base_kind == "local60m":
            tv5c = P.rolling_sum(TV, 5)
            rm = P.rolling_sum(tv5c, 60) / 60.0
            base5 = np.full((M, N), np.nan, dtype=np.float32)
            base5[:, 65:] = rm[:, 60:N - 5]
        F = P.compute_features(C, H, L, TV, HAS, CF, AGE, base5, mkt15)
        buf.append(F["tv5"][:, :1440].astype(np.float32).copy())

        ok = (np.isfinite(CF) & (AGE <= P.FRESH_MAX) & (CF >= cfg["price_min"])
              & (F["tv60"] >= cfg["tv_min"]) & (F["bars60"] >= 30) & inseason[None, :])
        check = np.zeros((M, N), dtype=bool)
        dec = list(range(cfg["s0"] + 5, cfg["s1"], 5))
        for D in dec:
            check[:, D - P.CUTOFF_MIN] = True
        S, FIRE = P.cusum_walk(F["comp"], ok, check, kv, hv, P.COOLDOWN_MIN)
        fi, fj = np.nonzero(FIRE)
        for i, j in zip(fi.tolist(), fj.tolist()):
            alerts.append(dict(source="CUSUM", market=mi.markets[i], day=day, dec_min=j + P.CUTOFF_MIN,
                               signal_ts=int(day0 + j * 60), alert_ts=int(day0 + (j + P.CUTOFF_MIN) * 60 + 20),
                               price=float(CF[i, j]), tv60=float(F["tv60"][i, j])))
        # 사건
        Hp = np.where(np.isfinite(H), H, -np.inf).astype(np.float64)
        fwd = sliding_window_view(Hp[:, 1:], 60, axis=1).max(axis=2)
        for i in range(M):
            has = np.nonzero(HASs[i, :1440])[0]
            if len(has) < 60:
                continue
            ts_s = day0 + has * 60
            cs = C[i, has].astype(np.float64)
            tvs = TV[i, has].astype(np.float64)
            csum = np.cumsum(tvs)
            lo_i = np.searchsorted(ts_s, ts_s - 3540, side="left")
            tv60 = csum - np.where(lo_i > 0, csum[np.maximum(lo_i - 1, 0)], 0.0)
            ri = np.searchsorted(ts_s, ts_s - 3600, side="right") - 1
            okr = ri >= 0
            rc = np.where(okr, cs[np.maximum(ri, 0)], np.nan)
            ret60 = (cs / rc - 1.0) * 100.0
            fmax = fwd[i, has]
            rise = fmax / cs - 1.0
            okv = ((has >= 60) & (cs >= cfg["price_min"]) & (tv60 >= cfg["tv_min"]) & okr
                   & np.isfinite(ret60) & (ret60 < 2.0) & np.isfinite(fmax) & (rise >= 0.05))
            for q in np.nonzero(okv)[0].tolist():
                events.append(dict(market=mi.markets[i], day=day, e_ts=int(ts_s[q]), close=float(cs[q]),
                                   ret60=float(ret60[q]), rise=float(rise[q])))
        # 수신 지연 표본
        lat = np.array([r[2] - r[1] for r in recv if r[0] in sets])
        if lat.size:
            recinfo.append(dict(day=day, n=int(lat.size),
                                p50=float(np.median(lat)), p90=float(np.percentile(lat, 90)),
                                within300=float((lat <= 300).mean()), within60=float((lat <= 60).mean())))
        print(market, day, "alerts", len(alerts), "events", len(events), f"{time.time()-t0:.0f}s", flush=True)
        del mats, C, H, L, TV, HAS, CF, AGE, F, S, FIRE, tab, rows, recv
        __import__("gc").collect()

    # 중복 제거
    alerts.sort(key=lambda r: (r["market"], r["signal_ts"]))
    ded, last = [], {}
    for r in alerts:
        if r["market"] in last and r["signal_ts"] - last[r["market"]] < 1800:
            continue
        last[r["market"]] = r["signal_ts"]
        ded.append(r)
    events.sort(key=lambda r: (r["market"], r["e_ts"]))
    evs, last = [], {}
    for r in events:
        if r["market"] in last and r["e_ts"] - last[r["market"]] < 7200:
            continue
        last[r["market"]] = r["e_ts"]
        evs.append(r)
    print(market, "final alerts", len(ded), "events", len(evs), flush=True)
    return dict(market=market, alerts=ded, events=evs, recinfo=recinfo, symbols=len(symbols), tag=tag)


def main():
    out = {}
    for m in ("KR", "US"):
        out[m] = run(m)
        if not out[m]["alerts"]:
            print(m, "primary alerts=0 -> 이식 보정 민감도(k=0.30,h=3.0)", flush=True)
            out[m + "_scaled"] = run(m, 0.30, 3.0, tag="scaled_sensitivity")
    # 평가: 이벤트 대비 신호 가용률·선행시간 / 수신 실현가능성
    summ = {}
    for m, r in out.items():
        if m.endswith("_scaled"):
            pass
        by_sig = defaultdict(list)
        for a in r["alerts"]:
            by_sig[a["market"]].append(a)
        c = defaultdict(int)
        lead = []
        for e in r["events"]:
            hi = e["e_ts"]
            lo = hi - 7200
            s = [x for x in by_sig.get(e["market"], []) if lo <= x["signal_ts"] < hi]
            c["signal"] += bool(s)
            c["event"] += 1
            if s:
                x = max(s, key=lambda y: y["signal_ts"])
                lead.append((hi - x["signal_ts"]) / 60.0)
        ri = [x for x in r["recinfo"]]
        summ[m] = dict(symbols=r["symbols"], days=len(ri),
                       alerts=len(r["alerts"]), alerts_per_day=len(r["alerts"]) / max(len(ri), 1),
                       events=c["event"], signal_rate=c["signal"] / c["event"] if c["event"] else None,
                       lead_med=AB._med(lead), lead_p25=AB._pct(lead, 25), lead_p75=AB._pct(lead, 75),
                       receipt=dict(p50=AB._med([x["p50"] for x in ri]),
                                    p90=AB._med([x["p90"] for x in ri]),
                                    within300=AB._med([x["within300"] for x in ri]),
                                    within60=AB._med([x["within60"] for x in ri])),
                       recinfo=ri)
    with open(os.path.join(ART, "kr_us_result.json"), "w") as f:
        json.dump(summ, f, ensure_ascii=False, indent=1, default=float)
    print(json.dumps({k: {kk: vv for kk, vv in v.items() if kk not in ("recinfo",)} for k, v in summ.items()},
                     ensure_ascii=False, indent=1, default=float))


if __name__ == "__main__":
    main()
