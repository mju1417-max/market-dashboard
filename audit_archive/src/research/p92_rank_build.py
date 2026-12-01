#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 일일개발 DDEV-20261127-01 — 1단계: UP '제때 관측한 후보' 원장 재구성 (읽기 전용).

무엇을 만드나
  인과 후보 표  research/.p92_rank/cand.pkl
    · 모집단 = EARLY_CAPTURE_R1 후보 풀(research/.p90_early/pool.pkl, 11-18~26 KST)
      (pos<=0.40 · ret60<=-0.5% · 60분 거래대금>=1,000만원 · 가격>=10원 · 당일 첫 60분 제외 · 종목 30분 쿨다운)
    · 각 후보에 **판단 시점에 실제로 알 수 있었는지**(bar_receipts) 상태를 붙인다:
        timely   창(61봉) 최대 도착지연 ≤ 300초  — 수집 5분 주기 안에 도착(실제 평가 가능)
        delayed  300초 < 지연 ≤ 900초
        stale    지연 > 900초
        no_receipt 영수증 0행 — 봉은 DB에 있으나 수신시각이 없음(사후/백필, 당시 평가 불가)
        receipt_partial 영수증이 창의 60% 미만
    · 진입·청산은 정보 도착 이후 첫 봉 시가 / 진입+120분 봉 종가(왕복 0.1999% 차감) — p90·p91 과 동일 정의.
    · 실현 최대 상승폭(MFE, 진입~120분 고가 최대)과 도달 시각을 남긴다 → 예상 상승폭 오차 계산용.
  통계  research/.p92_rank/build_meta.json

읽기 전용: upbit_1m.db(mode=ro). 쓰기는 research/.p92_rank/ 에만.
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p92_rank")
POOL = os.path.join(WS, "research", ".p90_early", "pool.pkl")
UP_DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
KST = timezone(timedelta(hours=9))
W0, W1 = "2026-11-17", "2026-11-28"
FEE, SLIP = 0.0005, 0.0005
HOLD_MIN = 120
T5, T15 = 300, 900          # 도착지연 분류 경계(초)

os.makedirs(OUT, exist_ok=True)


def log(*a):
    print(*a, flush=True)


def r(x, k=6):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:
        return None
    return None if (np.isnan(v) or np.isinf(v)) else round(v, k)


def load():
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=180)
    con.execute("pragma busy_timeout=180000")
    lo = int(datetime.fromisoformat(W0 + "T00:00:00").replace(tzinfo=KST).timestamp())
    hi = int(datetime.fromisoformat(W1 + "T00:00:00").replace(tzinfo=KST).timestamp())
    lo_s = datetime.fromtimestamp(lo, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    hi_s = datetime.fromtimestamp(hi, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    bars = pd.read_sql_query(
        "select market, ts_utc, open, high, low, close, volume from candles_1m "
        "where ts_utc>=? and ts_utc<?", con, params=[lo_s, hi_s])
    rc = pd.read_sql_query(
        "select market, bar_ts, received_at from bar_receipts where bar_ts>=? and bar_ts<?",
        con, params=[lo, hi])
    rng = con.execute("select min(bar_ts), max(bar_ts), count(*) from bar_receipts").fetchone()
    con.close()
    bars["ep"] = (pd.to_datetime(bars["ts_utc"], utc=True).dt.tz_localize(None)
                  .astype("datetime64[s]").astype("int64"))
    for c in ("open", "high", "low", "close", "volume"):
        bars[c] = bars[c].astype("float64")
    bars = bars.sort_values(["market", "ep"]).drop_duplicates(["market", "ep"]).reset_index(drop=True)
    log("bars", len(bars), "markets", bars.market.nunique(),
        "range", datetime.fromtimestamp(int(bars.ep.min()), KST), "~",
        datetime.fromtimestamp(int(bars.ep.max()), KST))
    rc = rc.sort_values(["market", "bar_ts"])
    arr = {m: (g["bar_ts"].to_numpy(dtype="int64"), g["received_at"].to_numpy(dtype="int64"))
           for m, g in rc.groupby("market", sort=False)}
    log("receipt markets", len(arr), "rows", len(rc), "range", rng)
    return bars, arr, rng


def main():
    pool = pd.read_pickle(POOL).reset_index(drop=True)
    log("pool", len(pool))
    bars, arr, rng = load()
    by = {m: (g["ep"].to_numpy(dtype="int64"), g["open"].to_numpy(dtype="float64"),
              g["high"].to_numpy(dtype="float64"), g["close"].to_numpy(dtype="float64"))
          for m, g in bars.groupby("market", sort=False)}
    del bars

    rows = []
    for x in pool.itertuples(index=False):
        t = int(x.ep)
        rec = {"symbol": x.symbol, "ep": t, "day": x.day,
               "ret15": r(x.ret15, 4), "ret60": r(x.ret60, 4), "ret5": r(x.ret5, 4),
               "pos": r(x.pos, 4), "tv60": r(x.tv60, 0), "turn_ratio": r(x.turn_ratio, 4),
               "turn_z": r(getattr(x, "turn_z", None), 4),
               "vol_accel": r(x.vol_accel, 4), "upshare": r(x.upshare, 4),
               "minute_of_day": int(x.minute_of_day),
               "rs15": r(x.rs15, 4), "rs60": r(x.rs60, 4),
               "mkt_n15": int(x.mkt_n15), "mkt_n60": int(x.mkt_n60),
               "arr_max60_pool": r(x.arr_max60, 1), "arr_cnt60_pool": int(x.arr_cnt60)}
        g = by.get(x.symbol)
        if g is None:
            rec["status"] = "no_bars"
            rows.append(rec)
            continue
        eps, op, hi_, cl = g
        a_ep, a_rc = arr.get(x.symbol, (np.array([], dtype="int64"), np.array([], dtype="int64")))
        # ── 창 [t-60, t] 의 실제 영수증 — 도착지연 재계산(현재 DB 기준, pool 스냅샷 아님)
        j0 = int(np.searchsorted(a_ep, t - 3600))
        j1 = int(np.searchsorted(a_ep, t + 60))
        w_ep, w_rc = a_ep[j0:j1], a_rc[j0:j1]
        n_win = int(len(w_ep))
        arrv = (w_rc - (w_ep + 60)).astype("float64") if n_win else np.array([], dtype="float64")
        amax = float(arrv.max()) if n_win else None
        rec["n_receipt_win"] = n_win
        rec["arr_max60"] = r(amax, 1)
        rec["arr_p90_60"] = (r(float(np.percentile(arrv, 90)), 1) if n_win else None)
        # 창에 실제 존재하는 봉 수(무거래로 봉이 없는 분은 결측이 아니라 '없는 봉'이다)
        nb = int(np.searchsorted(eps, t + 60, side="left") - np.searchsorted(eps, t - 3600, side="left"))
        rec["n_bars_win"] = nb
        rec["receipt_cov_pct"] = (round(100.0 * n_win / nb, 1) if nb else None)
        # 신호봉(t) 자체의 도착지연 — 판단 가능 시각을 직접 좌우한다
        js = int(np.searchsorted(a_ep, t))
        rec["sig_delay_sec"] = (int(a_rc[js] - (t + 60)) if js < len(a_ep) and a_ep[js] == t else None)
        if n_win == 0:
            state = "no_receipt"
        elif nb and n_win < 0.9 * nb:
            state = "receipt_partial"
        elif amax <= T5:
            state = "timely"
        elif amax <= T15:
            state = "delayed"
        else:
            state = "stale"
        rec["recv_state"] = state
        # ── 정보 도착 시각과 진입
        if state in ("timely", "delayed", "stale"):
            t_known = t + 60 + amax
        else:
            t_known = None
        rec["t_known"] = (int(t_known) if t_known else None)
        i = int(np.searchsorted(eps, t))
        if i >= len(eps) or eps[i] != t:
            rec["status"] = "signal_bar_missing"
            rows.append(rec)
            continue
        rec["close"] = r(float(cl[i]), 8)
        if t_known is None:
            # 영수증 없음 = 당시 평가 불가. 진입 시각은 '평가했더라면' 가정(t+60)으로만 남기고 표시한다.
            rec["status"] = "ok_unobservable"
            target = t + 60
        else:
            rec["status"] = "ok"
            target = max(int(np.ceil(t_known / 60.0) * 60), t + 60)
        je = int(np.searchsorted(eps, target, side="left"))
        if je >= len(eps):
            rec["fill"] = "no_entry_bar"
            rows.append(rec)
            continue
        e_ep, e_px = int(eps[je]), float(op[je])
        rec["entry_ep"] = e_ep
        rec["entry_px"] = r(e_px, 8)
        rec["entry_delay_min"] = r((e_ep - (t + 60)) / 60.0, 2)
        # 청산 = 진입+120분 이하 마지막 봉 종가 (진입+105분 이후 봉 필요 — p90 정의)
        xt = e_ep + HOLD_MIN * 60
        jx = int(np.searchsorted(eps, xt, side="right")) - 1
        if jx < 0 or eps[jx] < e_ep + 105 * 60:
            rec["fill"] = "no_exit_bar"
            rows.append(rec)
            continue
        x_px = float(cl[jx])
        rec["exit_ep"] = int(eps[jx])
        rec["exit_px"] = r(x_px, 8)
        pnl = ((x_px * (1 - FEE) * (1 - SLIP)) / (e_px * (1 + FEE) * (1 + SLIP)) * 100 - 100)
        rec["pnl"] = r(pnl, 4)
        # 보유 구간 고가 최대 = 실현 최대 상승폭(MFE)
        jh = int(np.searchsorted(eps, e_ep, side="left"))
        jend = int(np.searchsorted(eps, xt, side="right"))
        seg = hi_[jh:jend]
        if len(seg):
            mfe = float(seg.max()) / e_px - 1.0
            rec["mfe_pct"] = r(mfe * 100, 4)
            rec["mfe_min_from_entry"] = int(round((int(np.argmax(seg)) * 60) / 60.0))
        rec["fill"] = "filled"
        rec["status"] = "ok" if t_known is not None else "ok_unobservable"
        rows.append(rec)
        if len(rows) % 4000 == 0:
            log("  cand", len(rows))

    cand = pd.DataFrame(rows)
    cand["fill"] = cand.get("fill").fillna("not_attempted")
    cand["observable"] = cand["recv_state"].isin(["timely", "delayed", "stale"])
    cand.to_pickle(os.path.join(OUT, "cand.pkl"))
    meta = {
        "built_at_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "source": "research/.p90_early/pool.pkl + upbit_1m.db(ro)",
        "window": [W0, W1], "candidates": int(len(cand)),
        "receipts_range": {"min": int(rng[0]), "max": int(rng[1]), "rows": int(rng[2]),
                           "min_kst": datetime.fromtimestamp(int(rng[0]), KST).strftime("%Y-%m-%dT%H:%M:%S"),
                           "max_kst": datetime.fromtimestamp(int(rng[1]), KST).strftime("%Y-%m-%dT%H:%M:%S")},
        "recv_state": {k: int(v) for k, v in cand.recv_state.value_counts().items()},
        "fill": {k: int(v) for k, v in cand["fill"].value_counts().items()},
        "status": {k: int(v) for k, v in cand.status.value_counts().items()},
        "by_day_state": {d: {k: int(v) for k, v in g.recv_state.value_counts().items()}
                         for d, g in cand.groupby("day")},
        "definitions": {
            "timely": "창(61봉) 최대 도착지연 <= 300초", "delayed": "300~900초",
            "stale": ">900초", "no_receipt": "영수증 0행(사후/백필)", "receipt_partial": "영수증 <37봉",
            "entry": "정보 도착(t+60+지연) 이후 첫 봉 시가", "exit": "진입+120분 이하 마지막 봉 종가",
            "cost_roundtrip_pct": 0.1999, "mfe": "진입~120분 고가 최대 / 진입가 - 1",
        },
    }
    json.dump(meta, open(os.path.join(OUT, "build_meta.json"), "w"), ensure_ascii=False, indent=1)
    log(json.dumps({k: meta[k] for k in ("candidates", "recv_state", "fill", "status")},
                   ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
