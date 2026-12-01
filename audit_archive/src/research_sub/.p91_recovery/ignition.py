#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 #19552 2항 — '눌림 없이 상승한 유형(상승 지속형)' 별도 가설 검토.

질문: 눌림 후 반등(pullback) 계열이 원리적으로 못 잡는 상승 지속형 급등을,
      '점화(ignition) — 이미 오르고 있는데 거래가 붙는 순간' 규칙으로 잡을 수 있는가?

모집단(고정)
  · 사건: +5%/60분 급등(p89 events.pkl, 11-20~26 창 832건)
  · 상승 지속형: 그 사건 직전 60분에 완화 후보 판단점(p90 pool)이 하나도 없는 사건
    → 눌림 계열 후보가 원리적으로 없으므로 조기포착 R1 로는 못 잡는 집합.
규칙(사전 정의, 룩어헤드 0)
  · 후보: 일중 위치 pos ≥ P · 15분 수익률 ret15 ≥ R · 거래량 가속 vol_accel ≥ V ·
          60분 거래대금 tv60 ≥ 1천만원 · 가격 ≥ 10원 · 하루 첫 60분 제외 · 종목당 30분 쿨다운
  · '상승 지속' 정의: 60분 수익률 ret60 ≥ 0 (눌림 없음) — 별도 on/off 로 비교
진입·청산(인과)
  · 신호봉 t 는 t+60+arr_max60(창 61봉 최대 도착지연) 이후에만 알 수 있다.
    진입은 그 시각 이후 처음 열린 1분봉 시가, 청산은 진입+120분 봉 종가(진입+105분 봉 존재 필요).
  · 같은 예산 20건/일 FIFO · 종목 30분 쿨다운 · 왕복 0.1999% 차감. 미진입은 0·분모 유지.
읽기 전용: upbit_1m.db(mode=ro). 쓰기는 research/.p91_recovery/ 에만.
"""
from __future__ import annotations

import json
import os
import random
import sqlite3
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p91_recovery")
P89 = os.path.join(WS, "research", ".p89_p1")
P90 = os.path.join(WS, "research", ".p90_early")
UP_DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
KST = timezone(timedelta(hours=9))
W0, W1 = "2026-11-20", "2026-11-27"
FEE, SLIP = 0.0005, 0.0005
BUDGET, COOLDOWN, HOLD = 20, 30, 120
TURN_MIN = 1e7
LATE_SEC = 300
DEV_END = "2026-11-24"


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


def iso(ts):
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S")


def net(a, b):
    return (b * (1 - FEE) * (1 - SLIP)) / (a * (1 + FEE) * (1 + SLIP)) * 100 - 100


def stats(xs, seed=91):
    xs = [float(x) for x in xs if x is not None and not (isinstance(x, float) and np.isnan(x))]
    n = len(xs)
    if not n:
        return {"n": 0}
    w = sum(1 for x in xs if x > 0)
    g = sum(x for x in xs if x > 0)
    l = -sum(x for x in xs if x <= 0)
    rnd = random.Random(seed)
    ci = [None, None]
    if n >= 20:
        ms = []
        for _ in range(2000):
            idx = [rnd.randrange(0, n) for _ in range(n)]
            ms.append(np.mean([xs[i] for i in idx]))
        ms.sort()
        ci = [r(ms[int(0.025 * len(ms))]), r(ms[int(0.975 * len(ms)) - 1])]
    srt = sorted(xs, reverse=True)
    return {"n": n, "wins": w, "win_rate": r(100 * w / n, 2), "mean_pct": r(np.mean(xs)),
            "median_pct": r(np.median(xs)), "sum_pct": r(sum(xs), 3),
            "pf": r(g / l, 3) if l else None, "ci95": ci,
            "excl_top3": r(np.mean(srt[3:])) if n > 3 else None}


def day_stats(fills, key="day"):
    """독립 블록(KST 일) 부트스트랩 — 하루를 한 덩어리로 재표집."""
    grp = {}
    for f in fills:
        grp.setdefault(f[key], []).append(f["pnl"])
    if len(grp) < 2:
        return None
    keys = sorted(grp)
    rnd = random.Random(911)
    ms = []
    for _ in range(2000):
        pick = [grp[keys[rnd.randrange(len(keys))]] for _ in keys]
        ms.append(np.concatenate([np.array(v) for v in pick]).mean())
    ms.sort()
    return {"blocks": len(keys), "ci95": [r(ms[int(0.025 * len(ms))]), r(ms[int(0.975 * len(ms)) - 1])],
            "per_block_n": {k: len(v) for k, v in sorted(grp.items())}}


def take(rows, budget=BUDGET, cooldown=COOLDOWN):
    df = pd.DataFrame(rows)
    out, reason = [], {}
    if df.empty:
        return out, reason
    for day, g in df.groupby("day_entry"):
        last, filled = {}, 0
        for i, row in g.sort_values(["t_eval"], kind="mergesort").iterrows():
            if filled >= budget:
                reason[i] = "budget"
                continue
            sym, t = row["symbol"], int(row["entry_ep"])
            if sym in last and t - last[sym] < cooldown * 60:
                reason[i] = "cooldown"
                continue
            last[sym] = t
            filled += 1
            out.append(i)
            reason[i] = "filled"
    return out, reason


def capture(fills, events):
    by = {}
    for f in fills:
        by.setdefault(f["symbol"], []).append(int(f["entry_ep"]))
    cap, leads, det = 0, [], []
    for ev in events.itertuples(index=False):
        arr = by.get(ev.symbol, [])
        hits = [x for x in arr if ev.onset_ep - 3600 <= x <= ev.onset_ep + LATE_SEC]
        if hits:
            cap += 1
            pre = [ev.onset_ep - x for x in hits if x <= ev.onset_ep]
            if pre:
                leads.append(min(pre) / 60.0)
            det.append({"symbol": ev.symbol, "onset_ts": iso(ev.onset_ep), "entry_ts": iso(min(hits)),
                        "lead_min": r((ev.onset_ep - min(pre)) / 60.0 if pre else 0.0, 1)})
    return {"events": int(len(events)), "captured": cap,
            "capture_pct": r(100 * cap / max(len(events), 1), 2),
            "capture_per_100_entries": r(100 * cap / max(len(fills), 1), 2),
            "lead_median_min": r(np.median(leads), 1) if leads else None,
            "lead_mean_min": r(np.mean(leads), 1) if leads else None, "lead_n": len(leads)}, det


def main():
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=180)
    con.execute("pragma busy_timeout=180000")
    lo = int(datetime.fromisoformat(W0 + "T00:00:00").replace(tzinfo=KST).timestamp()) - 3 * 3600
    hi = int(datetime.fromisoformat(W1 + "T00:00:00").replace(tzinfo=KST).timestamp()) + 3 * 3600
    lo_s = datetime.fromtimestamp(lo, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    hi_s = datetime.fromtimestamp(hi, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    bars = pd.read_sql_query("select market, ts_utc, open, high, low, close, volume from candles_1m "
                             "where ts_utc>=? and ts_utc<?", con, params=[lo_s, hi_s])
    rcp = pd.read_sql_query("select market, bar_ts, received_at from bar_receipts where bar_ts>=? and bar_ts<?",
                            con, params=[lo, hi])
    con.close()
    bars["ep"] = (pd.to_datetime(bars["ts_utc"], utc=True).dt.tz_localize(None)
                  .astype("datetime64[s]").astype("int64"))
    bars = bars.sort_values(["market", "ep"]).drop_duplicates(["market", "ep"])
    log("bars", len(bars), "markets", bars.market.nunique())
    arr = {}
    for m, g in rcp.sort_values(["market", "bar_ts"]).groupby("market", sort=False):
        arr[m] = (g["bar_ts"].to_numpy(dtype="int64"), g["received_at"].to_numpy(dtype="int64"))

    RP = delay_at = None
    CAND = []
    for m, g in bars.groupby("market", sort=False):
        if len(g) < 200:
            continue
        g = g.set_index("ep")
        grid = pd.RangeIndex(int(g.index.min()), int(g.index.max()) + 1, 60)
        c = g["close"].reindex(grid).ffill()
        h = g["high"].reindex(grid).ffill()
        lo_ = g["low"].reindex(grid)
        v = g["volume"].reindex(grid).fillna(0.0)
        obs = g["close"].reindex(grid).notna().to_numpy()
        day = (grid.to_numpy() + 9 * 3600) // 86400
        dayser = pd.Series(day, index=grid)
        cum_h = h.groupby(dayser).cummax()
        cum_l = lo_.groupby(dayser).cummin()
        pos = (c - cum_l) / (cum_h - cum_l).replace(0, np.nan)
        ret60 = c / c.shift(60) - 1
        ret15 = c / c.shift(15) - 1
        ret5 = c / c.shift(5) - 1
        tv60 = (c * v).rolling(60, min_periods=20).sum()
        va = v.rolling(5).mean() / v.shift(5).rolling(30).mean().replace(0, np.nan)
        upshare = (c.diff() > 0).rolling(30).mean()
        prior60_hi = h.shift(1).rolling(60, min_periods=20).max()
        brk = c >= prior60_hi
        minute_of_day = (grid.to_numpy() + 9 * 3600) % 86400 // 60
        base_ok = (tv60 >= TURN_MIN) & (c >= 10) & (minute_of_day >= 60) & obs
        # 사전 정의 규칙 3종 + 돌파 1종
        rules = {
            "IGN_MID": base_ok & (pos >= 0.60) & (ret15 >= 0.010) & (va >= 1.5) & (ret5 > 0),
            "IGN_STRICT": base_ok & (pos >= 0.75) & (ret15 >= 0.015) & (va >= 2.0) & (ret5 > 0),
            "IGN_LOOSE": base_ok & (pos >= 0.50) & (ret15 >= 0.005) & (va >= 1.2) & (ret5 > 0),
            "IGN_BREAK": base_ok & brk & (pos >= 0.60) & (ret15 >= 0.005),
            # AUC 탐색(같은 창)에서 방향이 나온 특징을 규칙으로 옮긴 탐색 팔 — 인샘플임을 명시
            "IGN_POSH": base_ok & (pos >= 0.80) & (upshare >= 0.40),
            "IGN_POSH_TV": base_ok & (pos >= 0.80) & (upshare >= 0.40) & (tv60 >= 3e8),
        }
        # points where a rule fires and prior-60m return >= 0 (눌림 없음) or < 0 (눌림 뒤 상승)
        for name, mask in rules.items():
            for nopb in (True, False):
                cond = mask.fillna(False).to_numpy().copy()
                pb = (ret60.fillna(0) >= 0).to_numpy()
                cond &= pb if nopb else ~pb
                idx = np.where(cond)[0]
                last = -10**9
                a_ep, a_rc = arr.get(m, (np.array([], dtype="int64"), np.array([], dtype="int64")))
                for i in idx:
                    ep = int(grid[i])
                    if ep < int(datetime.fromisoformat(W0 + "T00:00:00").replace(tzinfo=KST).timestamp()):
                        continue
                    if ep - last < COOLDOWN * 60:
                        continue
                    last = ep
                    j0 = int(np.searchsorted(a_ep, ep - 3600))
                    j1 = int(np.searchsorted(a_ep, ep + 60))
                    wr = a_rc[j0:j1]
                    arr_max60 = float(max(0, wr.max() - (ep + 60))) if len(wr) else None
                    if arr_max60 is not None:
                        t_known = ep + 60 + int(round(arr_max60))
                    else:
                        t_known = ep + 60
                    target = max(int(np.ceil(t_known / 60.0) * 60), ep + 60)
                    je = int(np.searchsorted(grid.to_numpy(), target, side="left"))
                    if je >= len(grid):
                        continue
                    e_ep = int(grid[je])
                    e_px = g["open"].reindex(grid).ffill().iloc[je]
                    if pd.isna(e_px):
                        continue
                    xt = e_ep + HOLD * 60
                    jx = int(np.searchsorted(grid.to_numpy(), xt, side="right")) - 1
                    if jx < 0 or int(grid[jx]) < e_ep + (HOLD - 15) * 60:
                        continue
                    x_px = float(c.iloc[jx])
                    pnl = net(float(e_px), x_px)
                    CAND.append({"arm": name, "nopullback": nopb, "symbol": m, "ep": ep, "day": iso(ep)[:10],
                                 "pos": r(pos.iloc[i], 3), "ret15": r(ret15.iloc[i] * 100, 2),
                                 "ret60": r(ret60.iloc[i] * 100, 2), "ret5": r(ret5.iloc[i] * 100, 2),
                                 "vol_accel": r(min(va.iloc[i], 50) if pd.notna(va.iloc[i]) else None, 3),
                                 "tv60": r(tv60.iloc[i], 0), "breakout": bool(brk.iloc[i]),
                                 "arr_max60": arr_max60, "t_eval": t_known,
                                 "entry_ep": e_ep, "entry_px": r(float(e_px), 8),
                                 "exit_px": r(x_px, 8), "pnl": r(pnl), "delay_min": r((e_ep - ep - 60) / 60.0, 2),
                                 "day_entry": iso(e_ep)[:10]})
        RP = None

    cand = pd.DataFrame(CAND)
    log("candidate rows", len(cand), cand.groupby(["arm", "nopullback"]).size().head(20).to_dict())
    cand.to_pickle(os.path.join(OUT, "ignition_cand.pkl"))

    ev = pd.read_pickle(os.path.join(P89, "events.pkl"))
    ev["day"] = pd.to_datetime(ev.onset_ep + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d")
    evw = ev[(ev.day >= W0) & (ev.day < W1)].reset_index(drop=True)
    pool = pd.read_pickle(os.path.join(P90, "pool.pkl"))
    pw = pool[(pool.day >= W0) & (pool.day < W1)]
    bys = {}
    for s, e in zip(pw.symbol, pw.ep):
        bys.setdefault(s, []).append(int(e))
    evw["has_pool_prior60"] = [any(o - 3600 <= x <= o for x in bys.get(s, []))
                               for s, o in zip(evw.symbol, evw.onset_ep)]
    nopb_events = evw[~evw.has_pool_prior60].reset_index(drop=True)
    pb_events = evw[evw.has_pool_prior60].reset_index(drop=True)
    log("events", len(evw), "no-pullback", len(nopb_events), "pullback", len(pb_events))

    out = {"meta": {"window": [W0, W1], "budget_per_day": BUDGET, "cooldown_min": COOLDOWN,
                    "hold_min": HOLD, "cost_roundtrip_pct": 0.1999,
                    "events": int(len(evw)), "no_pullback_events": int(len(nopb_events)),
                    "pullback_events": int(len(pb_events)),
                    "no_pullback_def": "사건 직전 60분 안에 완화 후보 판단점(p90 pool)이 하나도 없는 사건",
                    "entry_basis": "신호봉 t+60+arr_max60 이후 첫 봉 시가 · 청산 진입+120분 종가",
                    "note": "규칙 4종 × 눌림없음 on/off = 8팔을 같은 조건에서 돌린 결과. 값 선택은 DEV(11-20~23)로만 보고 판단."},
           "arms": {}}
    for (arm, nopb), g in cand.groupby(["arm", "nopullback"]):
        rows = g.to_dict("records")
        sel, reason = take(rows)
        fills = [rows[i] for i in sel]
        st = stats([f["pnl"] for f in fills])
        st["sum_pct"] = r(sum(f["pnl"] for f in fills), 3) if fills else 0.0
        st["net_per_candidate_pct"] = r(sum(f["pnl"] for f in fills) / len(rows), 5)
        st["candidates"] = len(rows)
        st["tradable_before_budget"] = len(rows)
        st["block_ci95"] = day_stats(fills)
        st["reasons"] = {k: sum(1 for v in reason.values() if v == k) for k in set(reason.values())}
        cp_all, det_all = capture(fills, evw)
        cp_np, det_np = capture(fills, nopb_events)
        st["capture_all"] = cp_all
        st["capture_no_pullback"] = cp_np
        st["capture_pullback"] = capture(fills, pb_events)[0]
        dev = [f for f in fills if f["day_entry"] < DEV_END]
        te = [f for f in fills if f["day_entry"] >= DEV_END]
        st["dev"] = stats([f["pnl"] for f in dev])
        st["test"] = stats([f["pnl"] for f in te])
        st["entries_per_day"] = {d: int(sum(1 for f in fills if f["day_entry"] == d)) for d in sorted(set(f["day_entry"] for f in fills))}
        st["examples_no_pullback_hits"] = det_np[:8]
        st["delay_median_min"] = r(np.median([f["delay_min"] for f in rows]), 1) if rows else None
        out["arms"]["%s|nopullback=%s" % (arm, nopb)] = st
        log("%-10s nopb=%-5s cand%5d fills%4d mean%7s PF%6s net/c%8s cap_np%3d/%3d cap_all%3d lead%5s | dev%7s test%7s" % (
            arm, nopb, len(rows), st["n"], st.get("mean_pct"), st.get("pf"), st.get("net_per_candidate_pct"),
            cp_np["captured"], cp_np["events"], cp_all["captured"], cp_np["lead_median_min"],
            st["dev"].get("mean_pct"), st["test"].get("mean_pct")))

    # 기준선: 같은 조건에서 EARLY_CAPTURE_R1 의 포착(비교용 — p91 sim_all 참고)
    out["baselines"] = {}
    try:
        sim = json.load(open(os.path.join(OUT, "sim_all.json")))
        for k in ("GEN3", "EARLY_CAPTURE_R1"):
            a = sim["arms"][k]["all"]
            out["baselines"][k] = {"n": a["n"], "mean_pct": a["mean_pct"], "net_per_candidate_pct": a["net_per_candidate_pct"],
                                   "capture_all": a["capture"]}
        # R1 후보의 상승 지속형 포착은 별도 계산이 필요 → 아래에서 표기
    except Exception as e:
        out["baselines"]["error"] = str(e)
    json.dump(out, open(os.path.join(OUT, "ignition.json"), "w"), ensure_ascii=False, indent=1)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
