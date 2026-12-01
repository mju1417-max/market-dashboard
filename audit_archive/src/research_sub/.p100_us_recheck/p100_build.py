#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""97차 — 지연 진입(+3분/+5분) 반영 3시장 패널 구축 (읽기 전용).

목적
  · 기존 P91 패널은 진입가 = 신호봉 다음 1분봉 시가(t+1) 로 계산돼, 라이브 수신·판단 지연
    (실측 중앙 138초 수신 + 판단 180초 + 체결 60초 ≈ 5.5분, P91 95차 20건 추적)을 반영하지 못했다.
  · 이 패널은 **같은 신호 특징(t까지 인과)** 에 대해 진입가를 t+1 / t+3 / t+5 시점의 첫 가용 봉
    시가로 각각 고정하고, 진입 이후 전방 경로(TP/SL/만기/최고·최저)를 모두 따로 계산한다.
  · 추가로 "지연 급등" 라벨(t+10~t+40분 사이에 +K% 발생 & t+1~t+9분 조용)을 넣어
    '선행시간 10~30분' 초입 징후 후보를 직접 탐색할 수 있게 한다.

경계
  · 모든 DB는 mode=ro (KR/US는 shim 커넥션도 ro). 운영 쓰기 0.
산출
  · research/.p97/panel_{MKT}.npz · build_meta.json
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

OUT = os.path.join(WS, "research/.p100_us_recheck")
CUTOFF_TS = 1795640400  # P97 컷오프
KST = dt.timezone(dt.timedelta(hours=9))
KS = [2, 3, 5]
HOLD = 60
HOLD2 = 120
BATCH = 150
WARM = 60
ENTRIES = [1, 3, 5]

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
            if (i // BATCH) % 5 == 0:
                log(f"[{mkt}] batch {i // BATCH + 1}/{(len(syms) - 1) // BATCH + 1} · {round(time.time() - t0)}s")
            yield out
    finally:
        con.close()


def win_stats(hs, ls, ix, a, b):
    """[ix+a, ix+b] 구간의 최고/최저 (a<=b). 끝이 배열 밖이면 NaN."""
    w = b - a + 1
    mx = pd.Series(hs).rolling(w, min_periods=w).max().to_numpy()[ix + b]
    mn = pd.Series(ls).rolling(w, min_periods=w).min().to_numpy()[ix + b]
    ok = (ix + b) < len(hs)
    mx = np.where(ok & np.isfinite(mx), mx, np.nan)
    mn = np.where(ok & np.isfinite(mn), mn, np.nan)
    return mx, mn


def touch_profile(hs, ls, ix, d, ent, levels_up, level_dn, w):
    """진입봉 ix+d 의 시가 ent 기준, ix+d+1 .. ix+d+w 구간 첫 접촉까지 걸린 봉수(0=미접촉)."""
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
    """TP/SL 선착 청산가. 동시 접촉(같은 봉)은 SL 우선(보수)."""
    tpl = ent * (1 + tp_pct / 100.0)
    sll = ent * (1 - 3.0 / 100.0)
    hit_tp = (jt[tp_pct] > 0) & ((jd == 0) | (jt[tp_pct] < jd))
    return np.where(hit_tp, tpl, np.where(jd > 0, sll, close_j))


def build_market(mkt):
    t0 = time.time()
    cfg = MARKETS[mkt]
    acc = {k: [] for k in
           ["sym", "ts", "day", "tod", "F", "X", "c", "ent1", "ent3", "ent5", "lab0", "labd", "diag", "net"]}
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
                if ts[e0 - 1] <= CUTOFF_TS:
                    continue  # 전 구간이 기존 P97 표본 → 스킵(계산만 절약, 결과 동일)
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
                k = k[lt[idx[k]] > CUTOFF_TS]
                if len(k) == 0:
                    continue
                ii = idx[k]
                ct = lc[ii]
                ent1 = lo_[ii + 1].astype(float)
                ent3 = lo_[ii + 3].astype(float)
                ent5 = lo_[ii + 5].astype(float)

                # ── X 12열 (t까지 인과)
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

                # ── 전방 경로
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
                    pct(ent3, ct), pct(ent5, ct),                      # 0,1 지연 슬리피지
                    pct(close_k[5], ct), pct(close_k[10], ct), pct(close_k[20], ct), pct(close_k[30], ct),
                    pct(mx_1_9, ct), pct(mx_1_10, ct), pct(mx_1_60, ct),
                    pct(mx_10_40, ct), pct(mx_10_60, ct),               # 5~10 전방 최고(선행 프로파일)
                    pct(rem10, ent5), pct(rem20, ent5), pct(rem30, ent5), pct(rem60, ent5),
                    pct(low60, ent5),                                   # 16: E5 후 60분 최저
                    pct(rem3_60, ent3),                                 # 17: E3 후 60분 최고
                ], 1).astype(np.float32)

                # ── 라벨
                lab0 = np.stack([(mx_1_60 >= ct * (1 + K / 100.0)).astype(np.int8) for K in KS], 1)
                # 지연 급등: t+1~t+9 조용(고가 < +1%), t+10~t+40 에 +K% 발생
                quiet = mx_1_9 < ct * 1.01
                labd = np.stack([((mx_10_40 >= ct * (1 + K / 100.0)) & quiet).astype(np.int8) for K in KS], 1)

                # ── 청산·순손익 (진입별)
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
                # E0 TP3/SL3 h60 (P91 호환)
                n0tp3 = exit_net(tp_sl_exit(ent1, jt1, jd1, None, close1, 3), ent1, cfg["fee"], cfg["slip"])
                n3tp3 = exit_net(tp_sl_exit(ent3, jt3, jd3, None, close3, 3), ent3, cfg["fee"], cfg["slip"])
                # E5: TP3/SL3 h60 은 120창 접촉 중 60봉 이내만 사용
                jt5_60 = {lv: np.minimum(jt5[lv], 99).astype(np.int16) for lv in jt5}
                jd5_60 = np.minimum(jd5, 99).astype(np.int16)
                jt5_60 = {lv: np.where(v <= HOLD, v, 0) for lv, v in jt5_60.items()}
                jd5_60 = np.where(jd5_60 <= HOLD, jd5_60, 0)
                n5tp3 = exit_net(tp_sl_exit(ent5, jt5_60, jd5_60, None, close5, 3), ent5, cfg["fee"], cfg["slip"])
                close5_120 = lc[np.minimum(ii + 5 + HOLD2, len(lc) - 1)]
                ok5b = (ii + 5 + HOLD2) < len(lc)
                close5_120 = np.where(ok5b, close5_120, np.nan)
                n5tp5_120 = exit_net(tp_sl_exit(ent5, jt5, jd5, None, close5_120, 5), ent5, cfg["fee"], cfg["slip"])
                # 지정가 리테스트: 신호봉 종가에 지정가, 이후 10분 내 체결(low<=ct), 미체결=NaN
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
                acc["c"].append(ct.astype(np.float32))
                acc["ent1"].append(ent1.astype(np.float32))
                acc["ent3"].append(ent3.astype(np.float32))
                acc["ent5"].append(ent5.astype(np.float32))
                acc["lab0"].append(lab0)
                acc["labd"].append(labd)
                acc["diag"].append(diag)
                acc["net"].append(nets)

    out = {k: np.concatenate(v) for k, v in acc.items()}
    out["symbols"] = np.array(sym_names)
    df = pd.DataFrame({"ts": out["ts"], "r60": out["F"][:, 3].astype(float),
                       "r15": out["F"][:, 1].astype(float), "r5": out["F"][:, 0].astype(float)})
    g = df.groupby("ts")[["r60", "r15", "r5"]].median()
    breadth = df.assign(up=(df["r5"] > 0).astype(float)).groupby("ts")["up"].mean()
    key = pd.Series(out["ts"])
    out["rs60"] = (df["r60"].to_numpy(float) - key.map(g["r60"]).to_numpy(float)).astype(np.float32)
    out["rs15"] = (df["r15"].to_numpy(float) - key.map(g["r15"]).to_numpy(float)).astype(np.float32)
    out["breadth"] = key.map(breadth).to_numpy(float).astype(np.float32)
    out["FN"] = np.array(FULL)
    out["NETN"] = np.array(["h60_E1", "h60_E3", "h60_E5", "tp3sl3_E1", "tp3sl3_E3", "tp3sl3_E5",
                            "tp5sl3h120_E5", "limit_h60"])
    out["DIAGN"] = np.array(["d3", "d5", "cls5", "cls10", "cls20", "cls30", "fmax1_9", "fmax1_10", "fmax1_60",
                             "fmax10_40", "fmax10_60", "remE5_10", "remE5_20", "remE5_30", "remE5_60",
                             "lowE5_60", "remE3_60"])
    np.savez_compressed(os.path.join(OUT, f"panel_{mkt}.npz"), **out)
    days = pd.to_datetime(np.unique(out["day"]) * 86400, unit="s", utc=True).tz_convert(KST)
    meta = dict(market=mkt, rows=int(len(out["ts"])), raw_rows=int(n_raw), symbols=int(n_sym), segments=int(n_seg),
                fee_rt_pct=round((1 - (1 - cfg["fee"]) * (1 - cfg["slip"])) * 2 * 100, 4),
                price_min=cfg["price_min"], tv60_min=cfg["tv60_min"],
                source=("us_history.candles_1m_all" if cfg["src"] == "us" else
                        "kr_history.candles_1m_all" if cfg["src"] == "kr" else cfg["db"]),
                first_day=str(days[0].date()), last_day=str(days[-1].date()), n_days=int(len(days)),
                seconds=round(time.time() - t0, 1))
    log(f"[{mkt}] 패널 {meta['rows']:,}행(원{meta['raw_rows']:,}) · 종목 {n_sym} · 구간 {n_seg} · "
        f"{meta['seconds']}s · {meta['first_day']}~{meta['last_day']} ({meta['n_days']}일)")
    return meta


def main(argv):
    os.makedirs(OUT, exist_ok=True)
    targets = argv[1:] or list(MARKETS)
    p = os.path.join(OUT, "build_meta.json")
    meta = json.load(open(p)) if os.path.exists(p) else {}
    for m in targets:
        meta[m] = build_market(m)
        json.dump(meta, open(p, "w"), ensure_ascii=False, indent=1)
    log(json.dumps(meta, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main(sys.argv)
