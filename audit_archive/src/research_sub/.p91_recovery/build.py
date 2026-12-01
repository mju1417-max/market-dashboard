#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 #19552 1항 — 회복 지속 진입 필터 후보 계산 (읽기 전용).

만드는 것
  cand.pkl   — 창(2026-11-20~26 KST) 안 EARLY_CAPTURE_R1 자격 후보 전부에 대해
               ① 신호 시점 정보(창 전체 도착시각 arr_max60)
               ② 회복 지속 확인 규칙별 (확인 완료 시각, 진입 시각·가격, 120분 청산 손익)
               ③ 인과성 상태(영수증 확인/미확인) 를 붙인 표
  bars_val.json — R1 기준팔 재계산 손익 vs pool.pnl 대조(기계 검증)

인과성 규칙(고정, 룩어헤드 0)
  · 신호 후보는 t 봉 종가 + 61봉 창의 최대 도착지연(arr_max60) 이후에만 '알 수 있다'.
    t_signal_known = t + 60 + arr_max60   (p90_build 와 같은 정의)
  · 회복 확인봉 b 는 그 봉이 실제 도착한 시각(received_at) 이후에만 쓸 수 있다.
    영수증이 없는 봉은 '아직 모르는 봉'으로 두고, 확인 시퀀스를 끊는다(추정 금지).
  · 진입은 확인 완료 시각 t_eval 이후 처음 열린 봉의 시가.
    t_eval = max(t_signal_known, 확인 시퀀스 마지막 봉의 received_at)
  · 청산은 진입 +120분 봉 종가(진입+105분 이후 봉이 있어야 함 — p90 과 동일).

읽기 전용: upbit_1m.db(mode=ro). 쓰기는 research/.p91_recovery/ 에만.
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
OUT = os.path.join(WS, "research", ".p91_recovery")
P90 = os.path.join(WS, "research", ".p90_early")
UP_DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
KST = timezone(timedelta(hours=9))
W0, W1 = "2026-11-20", "2026-11-27"
FEE, SLIP = 0.0005, 0.0005
COOLDOWN_MIN = 30
MAX_WAIT_BARS = 15          # 확인을 기다리는 최대 봉 수(15분) — 넘으면 그 후보는 미진입

os.makedirs(OUT, exist_ok=True)


def log(*a):
    print(*a, flush=True)


def r(x, k=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:
        return None
    return None if (np.isnan(v) or np.isinf(v)) else round(v, k)


def ep_of(ts):
    return int(datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())


def load_bars():
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=120)
    con.execute("pragma busy_timeout=120000")
    lo = int(datetime.fromisoformat(W0 + "T00:00:00").replace(tzinfo=KST).timestamp()) - 7200
    hi = int(datetime.fromisoformat(W1 + "T00:00:00").replace(tzinfo=KST).timestamp()) + 7200
    lo_s = datetime.fromtimestamp(lo, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    hi_s = datetime.fromtimestamp(hi, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    bars = pd.read_sql_query(
        "select market, ts_utc, open, high, low, close, volume from candles_1m "
        "where ts_utc>=? and ts_utc<?", con, params=[lo_s, hi_s])
    rc = pd.read_sql_query(
        "select market, bar_ts, received_at from bar_receipts where bar_ts>=? and bar_ts<?",
        con, params=[lo, hi])
    con.close()
    bars["ep"] = (pd.to_datetime(bars["ts_utc"], utc=True).dt.tz_localize(None)
                  .astype("datetime64[s]").astype("int64"))
    for c in ("open", "high", "low", "close", "volume"):
        bars[c] = bars[c].astype("float64")
    bars = bars.sort_values(["market", "ep"]).drop_duplicates(["market", "ep"])
    log("bars", len(bars), "markets", bars.market.nunique())
    arr = {}
    rc = rc.sort_values(["market", "bar_ts"])
    for m, g in rc.groupby("market", sort=False):
        arr[m] = (g["bar_ts"].to_numpy(dtype="int64"), g["received_at"].to_numpy(dtype="int64"))
    log("receipt markets", len(arr))
    return bars, arr


def main():
    pool = pd.read_pickle(os.path.join(P90, "pool.pkl")).reset_index(drop=True)
    ev = pd.read_pickle(os.path.join(WS, "research", ".p89_p1", "events.pkl"))
    ev["day"] = pd.to_datetime(ev.onset_ep + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d")
    evw = ev[(ev.day >= W0) & (ev.day < W1)].reset_index(drop=True)
    log("events in window", len(evw))

    w = pool[(pool.day >= W0) & (pool.day < W1)].reset_index(drop=True)
    el = w[(w.rs15 <= -0.5) & (w.turn_ratio >= 0.8) & (w.tv60 >= 3e8)].copy().reset_index(drop=True)
    log("pool win", len(w), "R1-eligible", len(el), "symbols", el.symbol.nunique())
    el["cid"] = ["C%05d" % i for i in range(len(el))]

    bars, arr = load_bars()
    by_sym = {m: g for m, g in bars.groupby("market", sort=False)}

    # ── 후보별 회복 확인 계산 ─────────────────────────────────────────────
    #  조건 정의(모두 '신호봉 t' 대비, t 이후 연속 k봉)
    #   bull   : close > open                (양봉)
    #   above  : close > close[t]            (신호봉 종가 위 유지)
    #   highbr : close > high[t]             (신호봉 고점 돌파 유지)
    #   up2    : close > close[직전 봉]      (상승 지속, 봉 간 상승)
    # (base, k, 대기상한 분) — 대기상한을 줄인 변형은 '짧은 구간'의 시간 규율(5분/10분 안에 확인될 때만)
    RULES = {}
    for k in (1, 2, 3):
        for base in ("bull", "above", "highbr", "up2", "ret03", "ret10", "above_bull"):
            RULES["%s_k%d" % (base, k)] = (base, k, MAX_WAIT_BARS)
    RULES["up2_k2_w5"] = ("up2", 2, 5)
    RULES["up2_k3_w5"] = ("up2", 3, 5)
    RULES["up2_k3_w10"] = ("up2", 3, 10)
    RULES["ret03_k2_w5"] = ("ret03", 2, 5)
    RULES["ret03_k3_w10"] = ("ret03", 3, 10)
    RULES["above_bull_k2_w5"] = ("above_bull", 2, 5)
    log("rule variants", len(RULES))

    rows = []
    for c in el.itertuples(index=False):
        rec = {"cid": c.cid, "symbol": c.symbol, "ep": int(c.ep), "day": c.day,
               "rs15": r(c.rs15), "turn_ratio": r(c.turn_ratio, 3), "tv60": r(c.tv60, 0),
               "ret60": r(c.ret60), "ret15": r(c.ret15), "pos": r(c.pos, 3),
               "arr_max60": (None if pd.isna(c.arr_max60) else float(c.arr_max60)),
               "arr_known": bool(c.arr_known), "entry_ep_base": int(c.entry_ep),
               "entry_px_base": r(getattr(c, "entry_px", None), 8),
               "exit_px_base": r(getattr(c, "exit_px", None), 8),
               "pnl_base": r(c.pnl)}
        g = by_sym.get(c.symbol)
        if g is None or len(g) < 30:
            rec["status"] = "no_bars"
            rows.append(rec)
            continue
        eps = g["ep"].to_numpy(dtype="int64")
        op = g["open"].to_numpy(dtype="float64")
        hi = g["high"].to_numpy(dtype="float64")
        cl = g["close"].to_numpy(dtype="float64")
        i = int(np.searchsorted(eps, int(c.ep)))
        if i >= len(eps) or eps[i] != int(c.ep):
            rec["status"] = "signal_bar_missing"
            rows.append(rec)
            continue
        # 신호봉들이 실제로 도착한 시각(창 최대값) — 창은 [t-60, t]
        a_ep, a_rc = arr.get(c.symbol, (np.array([], dtype="int64"), np.array([], dtype="int64")))
        j0 = int(np.searchsorted(a_ep, int(c.ep) - 3600))
        j1 = int(np.searchsorted(a_ep, int(c.ep) + 60))
        win_rcv = a_rc[j0:j1]
        rec["win_receipts"] = int(len(win_rcv))
        if rec["arr_max60"] is not None:
            t_known = int(c.ep) + 60 + int(round(float(c.arr_max60)))
        elif len(win_rcv):
            t_known = int(c.ep) + 60 + int(max(0, win_rcv.max() - (int(c.ep) + 60)))
        else:
            t_known = int(c.ep) + 60          # 영수증 없음 → '제때 도착' 가정(민감도용, 상태 표시)
        rec["t_signal_known"] = t_known
        rec["signal_timely"] = bool(rec["arr_max60"] is not None and rec["arr_max60"] <= 60)

        # 확인 후보봉 b1.. (봉 하나 = 1분)
        # 각 봉의 '알 수 있는 시각' = received_at(있으면) 또는 없음
        def recv_of(ep_b):
            j = int(np.searchsorted(a_ep, ep_b))
            if j < len(a_ep) and a_ep[j] == ep_b:
                return int(a_rc[j]), True
            return None, False

        forb = {}
        for name, (base, k, wmax) in RULES.items():
            iso_ok = True
            seq = []
            done = None
            for step in range(1, wmax + 1):
                b = int(c.ep) + step * 60
                jb = int(np.searchsorted(eps, b))
                if jb >= len(eps) or eps[jb] != b:
                    iso_ok = False
                    break
                if base == "bull":
                    ok = cl[jb] > op[jb]
                elif base == "above":
                    ok = cl[jb] > cl[i]
                elif base == "highbr":
                    ok = cl[jb] > hi[i]
                elif base == "ret03":
                    ok = cl[jb] >= cl[i] * 1.003
                elif base == "ret10":
                    ok = cl[jb] >= cl[i] * 1.010
                elif base == "above_bull":
                    ok = (cl[jb] > cl[i]) and (cl[jb] > op[jb])
                else:
                    ok = cl[jb] > cl[jb - 1] if jb > 0 else False
                if not ok:
                    seq = []
                    continue
                rc_t, has = recv_of(b)
                seq.append((b, rc_t, has))
                if len(seq) >= k:
                    done = seq[-k:]
                    break
            if done is None:
                forb[name] = {"state": "not_confirmed", "entry_ep": None, "t_eval": None,
                              "entry_px": None, "exit_px": None, "pnl": None}
                continue
            has_all = all(x[2] for x in done)
            if not has_all:
                # 영수증이 없는 확인봉은 '아직 모르는 봉' — 이 후보는 확인 불가로 둔다
                forb[name] = {"state": "receipt_missing", "entry_ep": None, "t_eval": None,
                              "entry_px": None, "exit_px": None, "pnl": None,
                              "confirm_bars": [int(x[0]) for x in done]}
                continue
            t_ev = max([t_known] + [int(x[1]) for x in done])
            target = max(int(np.ceil(t_ev / 60.0) * 60), int(c.ep) + 60)
            je = int(np.searchsorted(eps, target, side="left"))
            if je >= len(eps):
                forb[name] = {"state": "no_entry_bar", "entry_ep": None, "t_eval": t_ev,
                              "entry_px": None, "exit_px": None, "pnl": None}
                continue
            e_ep = int(eps[je])
            e_px = float(op[je])
            # 청산 = 진입 +120분 봉 종가
            xt = e_ep + 120 * 60
            jx = int(np.searchsorted(eps, xt, side="right")) - 1
            if jx < 0 or eps[jx] < e_ep + 105 * 60:
                forb[name] = {"state": "no_exit_bar", "entry_ep": e_ep, "t_eval": t_ev,
                              "entry_px": e_px, "exit_px": None, "pnl": None,
                              "confirm_bars": [int(x[0]) for x in done]}
                continue
            x_px = float(cl[jx])
            pnl = ((x_px * (1 - FEE) * (1 - SLIP)) / (e_px * (1 + FEE) * (1 + SLIP)) * 100 - 100)
            forb[name] = {"state": "filled", "entry_ep": e_ep, "t_eval": t_ev,
                          "entry_px": e_px, "exit_px": x_px, "pnl": r(pnl),
                          "confirm_bars": [int(x[0]) for x in done],
                          "delay_min": r((e_ep - (int(c.ep) + 60)) / 60.0, 2)}
        rec["rules"] = forb
        rec["status"] = "ok"
        rows.append(rec)
        if len(rows) % 500 == 0:
            log("  cand", len(rows))

    cand = pd.DataFrame(rows)
    cand["pnl_base_pool"] = cand["pnl_base"]

    # ── 기준팔(R1) 재계산 — pool.pnl 과 기계 일치 확인, 그리고 기준팔 손익을 '현재 DB'로 통일
    vals = []
    for c in el.itertuples(index=False):
        g = by_sym.get(c.symbol)
        if g is None or c.entry_ep is None or int(c.entry_ep) < 0:
            continue
        eps = g["ep"].to_numpy(dtype="int64")
        j = int(np.searchsorted(eps, int(c.entry_ep)))
        if j >= len(eps) or eps[j] != int(c.entry_ep):
            continue
        op_ = float(g["open"].to_numpy(dtype="float64")[j])
        cl_ = g["close"].to_numpy(dtype="float64")
        xt = int(c.entry_ep) + 7200
        jx = int(np.searchsorted(eps, xt, side="right")) - 1
        if jx < 0 or eps[jx] < int(c.entry_ep) + 105 * 60:
            continue
        xp = float(cl_[jx])
        pnl = ((xp * (1 - FEE) * (1 - SLIP)) / (op_ * (1 + FEE) * (1 + SLIP)) * 100 - 100)
        vals.append({"cid": c.cid, "pool_pnl": r(c.pnl), "recalc_pnl": r(pnl),
                     "pool_entry_px": r(c.entry_px, 6), "recalc_entry_px": r(op_, 6),
                     "pool_exit_px": r(getattr(c, "exit_px", None), 6), "recalc_exit_px": r(xp, 6),
                     "entry_ep": int(c.entry_ep), "recalc_exit_ep": int(eps[jx])})
    v = pd.DataFrame(vals)
    d = (v.pool_pnl - v.recalc_pnl).abs()
    diff_rows = v[d > 0.01].copy()
    val = {"n": int(len(v)), "max_abs_diff_pct": r(d.max(), 6), "n_diff_gt_0.01": int((d > 0.01).sum()),
           "mean_pool": r(v.pool_pnl.mean()), "mean_recalc": r(v.recalc_pnl.mean()),
           "basis_used_for_arm_B": "recalc_pnl(현재 1분봉 DB, 120분 청산) — pool.pnl 은 빌드 시점 스냅샷",
           "diff_rows": diff_rows.to_dict("records")}
    log("validation", {k: val[k] for k in ("n", "max_abs_diff_pct", "n_diff_gt_0.01", "mean_pool", "mean_recalc")})
    cand = cand.merge(v[["cid", "recalc_pnl", "recalc_exit_px", "recalc_exit_ep"]], on="cid", how="left")
    cand["pnl_base"] = cand["recalc_pnl"].where(cand["recalc_pnl"].notna(), cand["pnl_base_pool"])
    cand["pnl_source"] = np.where(cand["recalc_pnl"].notna(), "recalc_db", "pool_snapshot")
    cand.to_pickle(os.path.join(OUT, "cand.pkl"))
    log("cand", len(cand), "status", cand.status.value_counts().to_dict(),
        "pnl_source", cand.pnl_source.value_counts().to_dict())
    json.dump(val, open(os.path.join(OUT, "bars_val.json"), "w"), ensure_ascii=False, indent=1)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
