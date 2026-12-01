#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 — 3시장(UP·KR·US) 누적 패턴 자동 발굴 1단계: 사건·특징 패널 구축 (읽기 전용, 메모리 안전 배치 로딩).

- 1분봉 DB는 mode=ro 로만 읽는다(운영 DB 잠금·변조 0).
  UP : 운영 복제본 upbit_1m.replica.db (candles_1m)
  KR : scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db
  US : research/us_history.connect_us() 의 candles_1m_all (라이브 3세션 + archive 부품 union, 88차 절체 체계)
- 특징은 전부 t까지의 트레일링(OE.compute_feats f0..f17 + 1/3/10분 수익률·거래대금·당일위치·시장 대비).
- 라벨은 t+1..t+60 전방 고가 기준 +2/+3/+5%. 진입=다음 1분봉 시가, 청산=TP/SL 선착 또는 60분 종가(동시접촉 SL 우선, 보수).
- 산출: research/.p91/panel_{MKT}.npz, build_meta.json, checkpoint.json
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

OUT = os.path.join(WS, "research", ".p91")
KST = dt.timezone(dt.timedelta(hours=9))
KS = [2, 3, 5]
SL_PCT = 3.0
HOLD = 60
HOLD2 = 120
BATCH = 150

MARKETS = {
    "UP": dict(src="live", db=os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.replica.db"),
               table="candles_1m", key="market", ts_text=True, price_min=10.0, tv60_min=1e7,
               fee=0.0005, slip=0.0005),
    "KR": dict(src="live", db=os.path.join(WS, "scheduled-actions", "🇰🇷-한국주식-패턴-분석", "state", "kr_1m.db"),
               table="candles_1m", key="symbol", ts_text=False, price_min=1000.0, tv60_min=5e7,
               fee=0.0010, slip=0.0005),
    "US": dict(src="us_history", db=None, table="candles_1m_all", key="symbol", ts_text=False,
               price_min=1.0, tv60_min=1e5, fee=0.0005, slip=0.0005),
}


def log(*a):
    print(*a, flush=True)


def open_conn(cfg):
    if cfg["src"] == "us_history":
        return UH.connect_us()
    c = sqlite3.connect(f"file:{cfg['db']}?mode=ro", uri=True, timeout=60)
    c.execute("pragma busy_timeout=60000")
    c.execute("pragma temp_store=MEMORY")
    return c


def iter_batches(mkt):
    """{sym: dict(ts,o,h,l,c,v,tv)} 를 배치 단위로 yielding — 메모리 상한 유지."""
    cfg = MARKETS[mkt]
    con = open_conn(cfg)
    try:
        key, table = cfg["key"], cfg["table"]
        syms = [r[0] for r in con.execute(f"select distinct {key} from {table}")]
        syms = sorted(str(s) for s in syms)
        tscol = ("CAST(strftime('%s', ts_utc) AS INTEGER)" if cfg["ts_text"] else "ts_utc")
        for i in range(0, len(syms), BATCH):
            chunk = syms[i:i + BATCH]
            ph = ",".join("?" * len(chunk))
            q = (f"select {key}, {tscol} as ts, open, high, low, close, volume from {table} "
                 f"where {key} in ({ph}) order by {key}, ts")
            df = pd.read_sql_query(q, con, params=chunk)
            if df.empty:
                continue
            df["tv"] = df["close"] * df["volume"]
            out = {}
            for m, g in df.groupby(key, sort=False):
                out[str(m)] = dict(ts=g["ts"].to_numpy(np.int64), o=g["open"].to_numpy(float),
                                   h=g["high"].to_numpy(float), l=g["low"].to_numpy(float),
                                   c=g["close"].to_numpy(float), v=g["volume"].to_numpy(float),
                                   tv=g["tv"].to_numpy(float))
            yield out
            del df
    finally:
        con.close()


def build_market(mkt):
    t0 = time.time()
    cfg = MARKETS[mkt]
    S, T, D, TODc, Fc, Xc, ENTc, LABc, NETc, LEADc = ([] for _ in range(10))
    n_sym = n_seg = 0
    sym_names = []
    for batch in iter_batches(mkt):
        for sym, a in batch.items():
            n_sym += 1
            sym_names.append(sym)
            ts, o, h, l, c, v, tv = a["ts"], a["o"], a["h"], a["l"], a["c"], a["v"], a["tv"]
            if len(ts) < 200:
                continue
            good = np.isfinite(o) & np.isfinite(h) & np.isfinite(l) & np.isfinite(c) & (c > 0)
            if not good.all():
                ts, o, h, l, c, v, tv = ts[good], o[good], h[good], l[good], c[good], v[good], tv[good]
            si = n_sym - 1     # 0-based 심볼 인덱스
            pv = np.concatenate([[0.0], np.cumsum(tv)])
            for (s0, e0) in OE.segments(ts):
                L = e0 - s0
                if L < 60 + HOLD + 2:
                    continue
                n_seg += 1
                lt, lo_, lh, ll, lc, lv, ltv = (x[s0:e0] for x in (ts, o, h, l, c, v, tv))
                pl = pv[s0:e0 + 1] - pv[s0]
                idx = np.arange(60, L - HOLD - 1, dtype=np.int64)
                if len(idx) == 0:
                    continue
                feats, _shape = OE.compute_feats(mkt, lt, lo_, lh, ll, lc, lv, ltv, idx)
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
                ent = np.where(ii + 1 < L, lo_[np.minimum(ii + 1, L - 1)], lc[ii]).astype(float)
                fwdmax = pd.Series(lh).rolling(HOLD, min_periods=1).max().shift(-HOLD).to_numpy()[ii]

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
                def touch(level, up, w=HOLD):
                    j_arr = np.full(len(ii), -1, dtype=np.int16)
                    for j in range(1, w + 1):
                        pos = ii + j
                        valid = pos < L
                        v = np.where(valid, (lh if up else ll)[np.minimum(pos, L - 1)], np.nan)
                        hit = (j_arr < 0) & valid & ((v >= level) if up else (v <= level))
                        j_arr[hit] = j
                    return j_arr

                close60 = np.where(ii + HOLD < L, lc[np.minimum(ii + HOLD, L - 1)], np.nan)
                close120 = np.where(ii + HOLD2 < L, lc[np.minimum(ii + HOLD2, L - 1)], np.nan)
                jt = {K: touch(ent * (1 + K / 100.0), True, HOLD) for K in KS}
                js3 = touch(ent * (1 - SL_PCT / 100.0), False, HOLD)
                js15 = touch(ent * (1 - 1.5 / 100.0), False, HOLD)
                jt5_120 = touch(ent * 1.05, True, HOLD2)
                js3_120 = touch(ent * (1 - SL_PCT / 100.0), False, HOLD2)

                def netcalc(tp_pct, sl_pct, ft, fs, close_j):
                    tp = ent * (1 + tp_pct / 100.0)
                    sl = ent * (1 - sl_pct / 100.0)
                    exit_px = np.where((ft > 0) & ((fs < 0) | (ft < fs)), tp,
                                       np.where(fs > 0, sl, close_j))
                    return (((exit_px * (1 - cfg["fee"]) * (1 - cfg["slip"])) /
                             (ent * (1 + cfg["fee"]) * (1 + cfg["slip"])) - 1.0) * 100.0).astype(np.float32)

                labs = [(fwdmax >= lc[ii] * (1 + K / 100.0)).astype(np.int8) for K in KS]
                # net 열: 0=TP2/SL3 h60, 1=TP3/SL3 h60, 2=TP5/SL3 h60, 3=TP5/SL3 h120,
                #          4=60분 종가(TP/SL 없음), 5=TP2/SL1.5 h60, 6=TP3/SL1.5 h60
                nets = [netcalc(2, SL_PCT, jt[2], js3, close60), netcalc(3, SL_PCT, jt[3], js3, close60),
                        netcalc(5, SL_PCT, jt[5], js3, close60), netcalc(5, SL_PCT, jt5_120, js3_120, close120),
                        ((((close60 * (1 - cfg["fee"]) * (1 - cfg["slip"])) /
                           (ent * (1 + cfg["fee"]) * (1 + cfg["slip"])) - 1.0) * 100.0).astype(np.float32)),
                        netcalc(2, 1.5, jt[2], js15, close60), netcalc(3, 1.5, jt[3], js15, close60)]
                leads = [np.where(jt[K] > 0, jt[K], 99).astype(np.int16) for K in KS]
                S.append(np.full(len(ii), si, np.int32))
                T.append(lt[ii].astype(np.int64))
                D.append(dint[k].astype(np.int64))
                TODc.append(tod[k].astype(np.int16))
                Fc.append(feats[k])
                Xc.append(extra)
                ENTc.append(ent.astype(np.float32))
                LABc.append(np.stack(labs, 1))
                NETc.append(np.stack(nets, 1))
                LEADc.append(np.stack(leads, 1))

    out = dict(sym=np.concatenate(S), ts=np.concatenate(T), day=np.concatenate(D), symbols=np.array(sym_names),
               tod=np.concatenate(TODc), F=np.concatenate(Fc), X=np.concatenate(Xc),
               ent=np.concatenate(ENTc), lab=np.concatenate(LABc),
               net=np.concatenate(NETc), lead=np.concatenate(LEADc), segments=n_seg)
    df = pd.DataFrame({"ts": out["ts"], "r60": out["F"][:, 3].astype(float),
                       "r15": out["F"][:, 1].astype(float), "r5": out["F"][:, 0].astype(float)})
    g = df.groupby("ts")[["r60", "r15", "r5"]].median()
    breadth = df.assign(up=(df["r5"] > 0).astype(float)).groupby("ts")["up"].mean()
    key = pd.Series(out["ts"])
    out["rs60"] = (df["r60"].to_numpy(float) - key.map(g["r60"]).to_numpy(float)).astype(np.float32)
    out["rs15"] = (df["r15"].to_numpy(float) - key.map(g["r15"]).to_numpy(float)).astype(np.float32)
    out["breadth"] = key.map(breadth).to_numpy(float).astype(np.float32)
    out["ts_med"] = g.index.to_numpy()
    out["r60_med"] = g["r60"].to_numpy(float)
    np.savez_compressed(os.path.join(OUT, f"panel_{mkt}.npz"), **out)
    days = pd.to_datetime(np.unique(out["day"]) * 86400, unit="s", utc=True).tz_convert(KST)
    meta = dict(market=mkt, rows=int(len(out["ts"])), symbols=int(n_sym), segments=int(n_seg),
                fee_rt=round((1 - (1 - cfg["fee"]) * (1 - cfg["slip"])) * 2 * 100, 4),
                price_min=cfg["price_min"], tv60_min=cfg["tv60_min"],
                source=("us_history.candles_1m_all" if cfg["src"] == "us_history" else cfg["db"]),
                first_day=str(days[0].date()), last_day=str(days[-1].date()),
                n_days=int(len(days)), seconds=round(time.time() - t0, 1))
    log(f"[{mkt}] 패널 {meta['rows']:,}행 · 종목 {n_sym} · 구간 {n_seg} · {meta['seconds']}s · {meta['first_day']}~{meta['last_day']}")
    return meta


def main(argv):
    targets = argv[1:] or list(MARKETS)
    meta = {}
    if os.path.exists(os.path.join(OUT, "build_meta.json")):
        meta = json.load(open(os.path.join(OUT, "build_meta.json")))
    ckpt_p = os.path.join(OUT, "checkpoint.json")
    ckpt = json.load(open(ckpt_p)) if os.path.exists(ckpt_p) else {}
    done = (ckpt.get("build") or {}).get("markets") or {}
    for m in targets:
        meta[m] = build_market(m)
        done[m] = meta[m]
        ckpt["build"] = dict(done=True, at=dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"), markets=done)
        ckpt["next"] = "discover"
        json.dump(meta, open(os.path.join(OUT, "build_meta.json"), "w"), ensure_ascii=False, indent=1)
        json.dump(ckpt, open(ckpt_p, "w"), ensure_ascii=False, indent=1)
    log(json.dumps(done, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main(sys.argv)
