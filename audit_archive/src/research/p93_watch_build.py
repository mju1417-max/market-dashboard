#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""DDEV-20261127-02 1단계 — UP 관찰목록(watch list) 재평가 표본 재구성 (읽기 전용).

무엇을 만드나
  research/.p93_watch/watch_alerts.pkl : 관찰목록 트리거(5분 회차 재평가) 3종
        tone=ttl480      관찰목록 TTL 8시간 (주 분석)
        tone=ttl180      TTL 3시간 (민감도)
        tone=ttl480_timely  timely 후보로만 만든 목록 (동일 코호트 대조)
  research/.p93_watch/a_alerts.pkl     : 기존 방식 후보(timely) — p92 진입/청산 재사용
  research/.p93_watch/watch_entries.pkl: 관찰목록에 올린 후보(시작·만료·기준가·수신 상태)
  research/.p93_watch/build_meta.json

규칙은 **결과를 보기 전에** 고정한 `research/.p93_watch/spec.json` 을 그대로 읽어서 쓴다.
  · C(t)=봉 도착 시각(bar_receipts.received_at) 이후에만 봉을 쓴다. 영수증 없는 봉은 영원히 미확인.
  · 회차 R(300초 경계)의 판단봉 = C(t)<=R 인 가장 늦은 봉. R-600 보다 오래되면 회차를 건너뛴다.
  · ret5·ret15·ret60 의 기준봉도 C<=R 이어야 한다(미래 정보 0).
  · 트리거 T1, TTL 480(주)·180(민감도), 종목 30분 쿨다운, 항목 1회 알림, 진입 = R 이후 첫 봉 시가.

읽기 전용: upbit_1m.db(mode=ro) · cand.pkl · events.pkl. 쓰기: research/.p93_watch/ 만.
사용: python3 research/p93_watch_build.py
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
R = os.path.join(WS, "research")
OUT = os.path.join(R, ".p93_watch")
P92 = os.path.join(R, ".p92_rank")
P89 = os.path.join(R, ".p89_p1")
UP_DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
KST = timezone(timedelta(hours=9))
FEE, SLIP = 0.0005, 0.0005
HOLD_MIN = 120
PAD = 4 * 3600

SPEC = json.load(open(os.path.join(OUT, "spec.json"), encoding="utf-8"))
W0, W1 = SPEC["data"]["window_kst"]
G0 = int(datetime.fromisoformat(W0 + "T00:00:00").replace(tzinfo=KST).timestamp())
G1 = int(datetime.fromisoformat(W1 + "T00:00:00").replace(tzinfo=KST).timestamp())
LO, HI = G0 - PAD, G1 + PAD
GRID = np.arange(LO, HI, 60, dtype="int64")
NF = len(GRID)
ROUND_SEC = SPEC["reeval_round"]["period_sec"]
TRIG = SPEC["trigger"]["T1_BREAK"]
COOLDOWN_S = 30 * 60
MAX_STALE = 600
TTL_P = SPEC["watch_entry"]["ttl_min_primary"] * 60
TTL_S = SPEC["watch_entry"]["ttl_min_sensitivity"] * 60
ROUNDS = np.arange(G0, G1, ROUND_SEC, dtype="int64")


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


def load_bars(markets):
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=180)
    con.execute("pragma busy_timeout=180000")
    lo_s = datetime.fromtimestamp(LO, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    hi_s = datetime.fromtimestamp(HI, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    bars = pd.read_sql_query(
        "select market, ts_utc, open, high, low, close, volume from candles_1m "
        "where ts_utc>=? and ts_utc<?", con, params=[lo_s, hi_s])
    rec = pd.read_sql_query(
        "select market, bar_ts, received_at from bar_receipts where bar_ts>=? and bar_ts<?",
        con, params=[LO, HI])
    con.close()
    bars["ep"] = (pd.to_datetime(bars["ts_utc"], utc=True).dt.tz_localize(None)
                  .astype("datetime64[s]").astype("int64"))
    for c in ("open", "high", "low", "close", "volume"):
        bars[c] = bars[c].astype("float64")
    bars = bars[bars.market.isin(markets)].sort_values(["market", "ep"]).drop_duplicates(["market", "ep"])
    rec = rec[rec.market.isin(markets)].sort_values(["market", "bar_ts"])
    log("bars", len(bars), "markets", bars.market.nunique(), "receipts", len(rec))
    return bars, rec


def symbol_arrays(bars_s, rec_s):
    idx = ((bars_s["ep"].to_numpy() - LO) // 60).astype("int64")
    close = np.full(NF, np.nan)
    open_ = np.full(NF, np.nan)
    vol = np.zeros(NF)
    ok = (idx >= 0) & (idx < NF)
    idx = idx[ok]
    close[idx] = bars_s["close"].to_numpy()[ok]
    open_[idx] = bars_s["open"].to_numpy()[ok]
    vol[idx] = bars_s["volume"].to_numpy()[ok]
    has_bar = ~np.isnan(close)
    close = pd.Series(close).ffill().to_numpy()
    open_ = pd.Series(open_).ffill().to_numpy()
    C = np.full(NF, np.inf)
    if len(rec_s):
        j = ((rec_s["bar_ts"].to_numpy() - LO) // 60).astype("int64")
        okr = (j >= 0) & (j < NF)
        C[j[okr]] = rec_s["received_at"].to_numpy()[okr].astype("float64")
    C[~has_bar] = np.inf
    return {"close": close, "open": open_, "vol": vol, "has_bar": has_bar, "C": C}


def simulate_symbol(m, ent, A, ttl, tag):
    """한 종목의 관찰목록 재평가 — 회차 벡터화로 트리거를 찾고, 상태기계(쿨다운·1회)만 순차 처리."""
    close, open_, vol, has_bar, C = A["close"], A["open"], A["vol"], A["has_bar"], A["C"]
    if np.isnan(close).all() or not len(ent):
        return []
    c = np.where(np.isnan(close), 0.0, close)
    ret5 = np.full(NF, np.nan)
    ret15 = np.full(NF, np.nan)
    ret60 = np.full(NF, np.nan)
    with np.errstate(divide="ignore", invalid="ignore"):
        ret5[5:] = c[5:] / c[:-5] - 1.0
        ret15[15:] = c[15:] / c[:-15] - 1.0
        ret60[60:] = c[60:] / c[:-60] - 1.0
    tv60 = pd.Series(vol * c).rolling(60, min_periods=20).sum().to_numpy()
    vol5 = pd.Series(vol).rolling(5, min_periods=3).mean().to_numpy()
    vol60p = pd.Series(vol).rolling(60, min_periods=20).mean().shift(5).to_numpy()
    with np.errstate(divide="ignore", invalid="ignore"):
        volx = vol5 / vol60p

    # 확인시각 정렬표
    bar_ts = GRID[C < np.inf]
    Cv = C[C < np.inf]
    if not len(Cv):
        return []
    order = np.argsort(Cv, kind="mergesort")
    Cs, ts = Cv[order], bar_ts[order]
    pref = np.maximum.accumulate(ts)
    k = np.searchsorted(Cs, ROUNDS, side="right") - 1
    t_last_all = np.full(len(ROUNDS), -1, dtype="int64")
    okk = k >= 0
    t_last_all[okk] = pref[k[okk]]

    starts = np.sort(ent["start"].to_numpy(dtype="int64"))
    ends = starts + ttl
    base_series = ent.sort_values("start")["close"].to_numpy(dtype="float64")
    hi_i = np.searchsorted(starts, ROUNDS, side="right") - 1
    live = np.zeros(len(ROUNDS), dtype=bool)
    valid_hi = hi_i >= 0
    live[valid_hi] = ends[hi_i[valid_hi]] >= ROUNDS[valid_hi]

    j = (t_last_all - LO) // 60
    good = live & (t_last_all > 0) & ((ROUNDS - t_last_all) <= MAX_STALE) & (j >= 61) & (j < NF)
    ji = np.where(good, j, 0)
    good &= has_bar[ji]
    good &= (C[np.maximum(ji - 5, 0)] <= ROUNDS) & (C[np.maximum(ji - 15, 0)] <= ROUNDS) \
        & (C[np.maximum(ji - 60, 0)] <= ROUNDS)
    px = c[ji]
    with np.errstate(invalid="ignore"):
        run = (px / np.where(valid_hi, base_series[np.maximum(hi_i, 0)], np.nan) - 1.0) * 100.0
    cond = (good & np.isfinite(ret5[ji]) & np.isfinite(ret15[ji])
            & (ret5[ji] * 100 >= TRIG["ret5_min_pct"]) & (ret15[ji] * 100 >= TRIG["ret15_min_pct"])
            & (px >= TRIG["price_min_krw"]) & (tv60[ji] >= TRIG["tv60_min_krw"])
            & np.isfinite(run) & (run <= TRIG["run_vs_base_max_pct"]))
    trig_idx = np.where(cond)[0]
    if not len(trig_idx):
        return []
    rows = []
    last_alert = -10 ** 12
    used = np.zeros(len(starts), dtype=bool)
    for ii in trig_idx:
        Rr = int(ROUNDS[ii])
        if Rr - last_alert < COOLDOWN_S:
            continue
        alive = np.where((starts <= Rr) & (ends >= Rr) & (~used))[0]
        if not len(alive):
            continue
        sel = int(alive[-1])
        used[sel] = True
        last_alert = Rr
        jj = int(np.searchsorted(GRID, Rr, side="left"))
        while jj < NF and not has_bar[jj]:
            jj += 1
        if jj >= NF:
            continue
        e_ep, e_px = int(GRID[jj]), float(open_[jj])
        xt = e_ep + HOLD_MIN * 60
        jx = int(np.searchsorted(GRID, xt, side="right")) - 1
        while jx > jj and (not has_bar[jx]) and jx > 0:
            jx -= 1
        pnl = x_ep = x_px = None
        if jx > jj and GRID[jx] >= e_ep + 105 * 60 and has_bar[jx]:
            x_ep, x_px = int(GRID[jx]), float(close[jx])
            pnl = ((x_px * (1 - FEE) * (1 - SLIP)) / (e_px * (1 + FEE) * (1 + SLIP)) * 100 - 100)
        tl = int(t_last_all[ii]) if t_last_all[ii] > 0 else None
        rows.append({
            "tone": tag, "symbol": m, "round_ep": Rr, "t_last": tl,
            "first_receipt_ep": r(C[ji[ii]], 0), "decision_delay_sec": r(Rr - C[ji[ii]], 1),
            "bar_delay_sec": r(C[ji[ii]] - (tl + 60), 1) if tl else None,
            "px": r(px[ii], 8), "base_close": r(float(base_series[sel]), 8), "run_pct": r(run[ii], 4),
            "ret5_pct": r(ret5[ji[ii]] * 100, 4), "ret15_pct": r(ret15[ji[ii]] * 100, 4),
            "ret60_pct": r(ret60[ji[ii]] * 100, 4) if np.isfinite(ret60[ji[ii]]) else None,
            "tv60": r(tv60[ji[ii]], 0),
            "vol_accel_5m": r(volx[ji[ii]], 3) if np.isfinite(volx[ji[ii]]) else None,
            "score": r(ret15[ji[ii]] * 100, 4),
            "entry_ep": e_ep, "entry_px": r(e_px, 8), "exit_ep": x_ep, "exit_px": r(x_px, 8),
            "pnl": r(pnl, 4), "entry_delay_min": r((e_ep - Rr) / 60.0, 2),
            "entry_gap_pct": r((e_px / px[ii] - 1.0) * 100.0, 4),
            "fillable": bool(pnl is not None and (e_px / px[ii] - 1.0) * 100.0 <= 0.5 and (e_ep - Rr) <= 900),
            "watch_entry_start": int(starts[sel]), "day": datetime.fromtimestamp(Rr, KST).strftime("%Y-%m-%d"),
        })
    return rows


def main():
    os.makedirs(OUT, exist_ok=True)
    cand = pd.read_pickle(os.path.join(P92, "cand.pkl"))
    cand = cand[(cand.day >= W0) & (cand.day < W1)].copy().reset_index(drop=True)
    cand["ep"] = cand["ep"].astype("int64")
    cand["pnl"] = pd.to_numeric(cand.get("pnl"), errors="coerce")
    cand["entry_ep"] = pd.to_numeric(cand.get("entry_ep"), errors="coerce").fillna(-1).astype("int64")
    ev = pd.read_pickle(os.path.join(P89, "events.pkl"))
    ev = ev.assign(day=pd.to_datetime(ev.onset_ep + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d"))
    ev = ev[(ev.day >= W0) & (ev.day < W1)].drop_duplicates(["symbol", "onset_ep"]).reset_index(drop=True)
    markets = sorted(set(cand.symbol) | set(ev.symbol))
    bars, rec = load_bars(markets)

    obs = cand[~cand.recv_state.isin(["no_receipt", "receipt_partial"])].copy()
    obs["t_known"] = pd.to_numeric(obs["t_known"], errors="coerce")
    obs = obs[obs.t_known.notna()].copy()
    obs["start"] = obs["t_known"].astype("int64")
    obs["close"] = pd.to_numeric(obs["close"], errors="coerce")

    # 기존 방식 후보(timely) — p92 진입/청산 값 재사용
    a = cand[cand.recv_state == "timely"].copy()
    a["score"] = (-(a.rs15 + a.rs60) * 0.5 + (a.pos - 0.15) * 4)   # p92 score_R1 과 같은 식(NaN 그대로)
    a["avail_round"] = (np.ceil(a["t_known"] / ROUND_SEC) * ROUND_SEC).astype("int64")
    a["alert_ep"] = a["t_known"].astype("int64")
    a["entry_gap_pct"] = np.where(a["fill"] == "filled", (a.entry_px / a.close - 1.0) * 100, np.nan)
    a["fillable"] = (a["fill"] == "filled") & (a["entry_gap_pct"] <= 0.5) & (a["entry_delay_min"] <= 15)
    a_alerts = a[["symbol", "ep", "day", "t_known", "avail_round", "alert_ep", "score", "ret5", "ret15",
                  "ret60", "pos", "rs15", "rs60", "entry_ep", "entry_px", "exit_ep", "exit_px", "pnl",
                  "entry_delay_min", "entry_gap_pct", "fillable", "fill", "mfe_pct", "recv_state"]].copy()
    a_alerts.to_pickle(os.path.join(OUT, "a_alerts.pkl"))
    log("A alerts(timely)", len(a_alerts), "days", a_alerts.day.nunique())

    ent_all = obs[["symbol", "ep", "start", "close", "recv_state", "arr_max60"]].copy()
    ent_tim = ent_all[ent_all.recv_state == "timely"].copy()
    ent_all.to_pickle(os.path.join(OUT, "watch_entries.pkl"))

    out = []
    n_sym = 0
    for m, g in bars.groupby("market", sort=False):
        ent = ent_all[ent_all.symbol == m]
        if not len(ent):
            continue
        n_sym += 1
        A = symbol_arrays(g, rec[rec.market == m])
        for ttl, tag, ents in ((TTL_P, "ttl480", ent), (TTL_S, "ttl180", ent),
                               (TTL_P, "ttl480_timely", ent_tim[ent_tim.symbol == m])):
            if not len(ents):
                continue
            out.extend(simulate_symbol(m, ents, A, ttl, tag))
        if n_sym % 40 == 0:
            log("  symbol", n_sym, "rows", len(out))

    wa = pd.DataFrame(out)
    if len(wa):
        wa = wa.sort_values(["tone", "round_ep", "symbol"]).reset_index(drop=True)
    wa.to_pickle(os.path.join(OUT, "watch_alerts.pkl"))
    by_tone = {t: int(v) for t, v in wa.tone.value_counts().items()} if len(wa) else {}
    meta = {
        "built_at_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "spec_id": SPEC["spec_id"], "window": [W0, W1],
        "round_sec": ROUND_SEC, "rounds": int(len(ROUNDS)),
        "symbols_with_entries": n_sym,
        "entries_observable": int(len(ent_all)), "entries_timely": int(len(ent_tim)),
        "entries_ttl480": int(len(ent_all)), "entries_ttl180": int(len(ent_all)),
        "a_alerts_timely": int(len(a_alerts)),
        "watch_alerts_by_tone": by_tone,
        "watch_alerts_by_tone_day": ({t: {d: int(v) for d, v in g.day.value_counts().sort_index().items()}
                                      for t, g in wa.groupby("tone")} if len(wa) else {}),
        "trigger": TRIG, "ttl_min_primary": TTL_P // 60, "ttl_min_sensitivity": TTL_S // 60,
        "cooldown_min": 30, "max_stale_sec": MAX_STALE,
        "no_future_rule": "C(t)=bar_receipts.received_at; 회차 R 은 C<=R 인 봉만 사용(기준봉 포함)",
    }
    json.dump(meta, open(os.path.join(OUT, "build_meta.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    log(json.dumps(meta, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
