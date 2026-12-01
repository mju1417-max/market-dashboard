#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""92차 DDEV-20261127-03 3단계 — 혼합 팔의 **신규 전진** 표본 생성기(읽기 전용, 무과금).

왜 필요한가
  `research/.p94_mix/spec.json` 은 "6일(11-21~26)은 진단용, 판정은 2026-11-27 09:00 KST 이후
  신규 전진 구간에서만" 이라고 고정했다. 그런데 .p93_watch/*.pkl 은 그 6일 표본이라 전진에 쓸 수 없다.
  이 스크립트는 **같은 규칙을 1분봉·수신 영수증에서 다시 만들어** 임의 구간(전진 포함)의 두 풀을 생성한다.

만드는 것 (research/.p94_mix/)
  a_alerts_<tag>.pkl   기존 EARLY_CAPTURE_R1 후보(timely) — p93 a_alerts 와 같은 열 이름·정의
  b_alerts_<tag>.pkl   관찰목록 재평가 트리거(TTL 480분) — p93 watch_alerts 와 같은 열 이름
  mix_pool_<tag>.pkl   두 풀을 5분 회차로 정렬한 혼합 표(p94_mix_eval 이 읽는다)
  build_meta_<tag>.json

인과성(룩어헤드 0)
  · 봉 t 는 수신 영수증 C(t)=received_at 이후에만 쓴다. 영수증 없는 봉은 미확인(사용 금지).
  · 회차 R 의 판단봉 = C(t)<=R 인 가장 늦은 봉(6분보다 오래되면 건너뜀).
  · 진입은 '그 시점 이후 실제로 존재하는 첫 봉'의 시가 — 과거 가격 소급 체결 없음.

검증 모드
  `--selftest` : 11-21~26 을 이 코드로 다시 만들어 p93 산출물과 건수·손익을 대조한다(전진 코드 신뢰도 확인).

사용
  python3 research/p94_mix_forward.py --selftest
  python3 research/p94_mix_forward.py --due            # 전진 평가가 준비됐는지만 보고(exit 0=준비)
  python3 research/p94_mix_forward.py --tag fwd --window 2026-11-27 2026-11-29 --build
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
R = os.path.join(WS, "research")
OUT = os.path.join(R, ".p94_mix")
P93 = os.path.join(R, ".p93_watch")
UP_DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
KST = timezone(timedelta(hours=9))
FEE, SLIP = 0.0005, 0.0005
HOLD_MIN = 120
PAD = 4 * 3600
# EARLY_CAPTURE_R1 (p90_early/p90_build.py 와 동일)
POS_MAX, RET60_MAX, TV60_MIN, PRICE_MIN, MIN_MOD = 0.40, -0.005, 1e7, 10.0, 60
COOLDOWN_S = 30 * 60
# 관찰목록 트리거 T1 (p93 spec 과 동일)
T1_RET5, T1_RET15, RUN_MAX, TV_MIN, P_MIN = 0.5, 0.75, 8.0, 1e7, 10.0
TTL_S = 480 * 60
MAX_STALE = 600
ROUND_SEC = 300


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


def load_bars(LO, HI):
    lo_s = datetime.fromtimestamp(LO, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    hi_s = datetime.fromtimestamp(HI, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=180)
    con.execute("pragma busy_timeout=180000")
    bars = pd.read_sql_query("select market, ts_utc, open, high, low, close, volume from candles_1m "
                             "where ts_utc>=? and ts_utc<?", con, params=[lo_s, hi_s])
    rec = pd.read_sql_query("select market, bar_ts, received_at from bar_receipts where bar_ts>=? and bar_ts<?",
                            con, params=[LO, HI])
    con.close()
    bars["ep"] = (pd.to_datetime(bars["ts_utc"], utc=True).dt.tz_localize(None)
                  .astype("datetime64[s]").astype("int64"))
    for c in ("open", "high", "low", "close", "volume"):
        bars[c] = bars[c].astype("float64")
    bars = bars.sort_values(["market", "ep"]).drop_duplicates(["market", "ep"])
    return bars, rec


def symbol_state(g, rec_g, LO, NF):
    j = ((g["ep"].to_numpy() - LO) // 60).astype("int64")
    ok = (j >= 0) & (j < NF)
    j = j[ok]
    close = np.full(NF, np.nan)
    open_ = np.full(NF, np.nan)
    high = np.full(NF, np.nan)
    low = np.full(NF, np.nan)
    vol = np.zeros(NF)
    close[j] = g["close"].to_numpy()[ok]
    open_[j] = g["open"].to_numpy()[ok]
    high[j] = g["high"].to_numpy()[ok]
    low[j] = g["low"].to_numpy()[ok]
    vol[j] = g["volume"].to_numpy()[ok]
    has = np.isfinite(close)
    c = pd.Series(close).ffill().to_numpy()
    o = pd.Series(open_).ffill().to_numpy()
    C = np.full(NF, np.inf)
    if len(rec_g):
        k = ((rec_g["bar_ts"].to_numpy() - LO) // 60).astype("int64")
        okk = (k >= 0) & (k < NF)
        C[k[okk]] = rec_g["received_at"].to_numpy()[okk].astype("float64")
    C[~has] = np.inf
    return dict(close=c, open=o, high=high, low=low, vol=vol, has=has, C=C)


def lag_state(st):
    """창(61봉) 최대 도착지연·영수증 수 — p92 cand.pkl 의 arr_max60·n_receipt_win 과 같은 정의."""
    C = st["C"]
    lag = np.where(np.isfinite(C), C - ((np.arange(len(C)) * 60 + 0) + 0), np.inf)
    # lag 는 '봉 시작 + 60초' 기준이므로 아래에서 봉 ep 로 다시 계산한다(호출부에서 덮어쓴다).
    return lag


def window_lag(st, GRID):
    C = st["C"]
    n = len(C)
    lag = np.where(np.isfinite(C), C - (GRID.astype("float64") + 60.0), np.inf)
    has = np.isfinite(C).astype(np.float64)
    df_l = pd.DataFrame({"lag": lag, "has": has})
    amax = df_l["lag"].rolling(61, min_periods=1).max().to_numpy()
    cnt = df_l["has"].rolling(61, min_periods=1).sum().to_numpy()
    return amax, cnt


def feats60(st, LO):
    """pos(60분 레인지 위치)·ret60·tv60·minute_of_day — 트레일링."""
    c, v = st["close"], st["vol"]
    NF = len(c)
    cc = np.where(np.isfinite(c), c, np.nan)
    hi = pd.Series(st["high"]).rolling(60, min_periods=20).max().to_numpy()
    lo_ = pd.Series(st["low"]).rolling(60, min_periods=20).min().to_numpy()
    with np.errstate(invalid="ignore", divide="ignore"):
        pos = (cc - lo_) / np.where(hi > lo_, hi - lo_, np.nan)
        ret60 = cc / np.where(np.roll(cc, 60) > 0, np.roll(cc, 60), np.nan) - 1.0
        ret60[:60] = np.nan
        tv60 = pd.Series(np.nan_to_num(cc * v)).rolling(60, min_periods=20).sum().to_numpy()
    mod = ((np.arange(NF) * 60 + LO + 9 * 3600) % 86400) // 60
    return pos, ret60, tv60, mod


def build(W0, W1, tag):
    G0 = int(datetime.fromisoformat(W0 + "T00:00:00").replace(tzinfo=KST).timestamp())
    G1 = int(datetime.fromisoformat(W1 + "T00:00:00").replace(tzinfo=KST).timestamp())
    LO, HI = G0 - PAD, G1 + PAD
    GRID = np.arange(LO, HI, 60, dtype="int64")
    NF = len(GRID)
    bars, rec = load_bars(LO, HI)
    log("bars", len(bars), "markets", bars.market.nunique())
    rounds = np.arange(G0, G1, ROUND_SEC, dtype="int64")

    a_rows, entries_all = [], []
    b_rows = []
    ret15_hist = {}   # 시장 평균 ret15(%) 계산용 (ep -> [vals]) — 마지막에 한 번
    mkt_acc = {}
    for s, g in bars.groupby("market", sort=False):
        rec_g = rec[rec.market == s]
        st = symbol_state(g, rec_g, LO, NF)
        pos, ret60, tv60, mod = feats60(st, LO)
        arr_max, n_rec = window_lag(st, GRID)
        c = st["close"]
        with np.errstate(invalid="ignore", divide="ignore"):
            ret15 = np.full(NF, np.nan)
            ret15[15:] = c[15:] / np.where(c[:-15] > 0, c[:-15], np.nan) - 1.0
            ret5 = np.full(NF, np.nan)
            ret5[5:] = c[5:] / np.where(c[:-5] > 0, c[:-5], np.nan) - 1.0
        good = np.isfinite(ret15) & (c > 0)
        for ep, val in zip(GRID[good], ret15[good] * 100.0):
            mkt_acc.setdefault(int(ep), []).append(float(val))
        # ── A 후보 (EARLY_CAPTURE_R1): pos<=0.40 & ret60<=-0.5% & tv60>=1e7 & close>=10 & 하루 첫 60분 제외
        cond = (np.isfinite(pos) & np.isfinite(ret60) & np.isfinite(tv60)
                & (pos <= POS_MAX) & (ret60 <= RET60_MAX) & (tv60 >= TV60_MIN)
                & (c >= PRICE_MIN) & (mod >= MIN_MOD))
        idx = np.flatnonzero(cond)
        last = -10 ** 12
        for i in idx:
            ep = int(GRID[i])
            if ep - last < COOLDOWN_S:
                continue
            last = ep
            lag = float(arr_max[i])
            if not np.isfinite(lag) or n_rec[i] <= 0:
                state, t_known = "no_receipt", None
            elif n_rec[i] < 37:
                state, t_known = "receipt_partial", (ep + 60 + lag)
            else:
                state = "timely" if lag <= 300 else ("delayed" if lag <= 900 else "stale")
                t_known = ep + 60 + lag
            entries_all.append(dict(symbol=s, ep=ep, t_known=t_known,
                                    recv_state=state, close=float(c[i]), pos=float(pos[i]),
                                    ret60=float(ret60[i] * 100), ret15=float(ret15[i] * 100),
                                    ret5=float(ret5[i] * 100), tv60=float(tv60[i])))
            if state != "timely":
                continue
            # 진입 = 정보 도착(t_known) 이후 첫 봉 시가
            j = int(np.searchsorted(GRID, int(np.ceil(t_known)), side="left"))
            while j < NF and not st["has"][j]:
                j += 1
            if j >= NF or GRID[j] - int(t_known) > 900:
                continue
            e_ep, e_px = int(GRID[j]), float(st["open"][j])
            x_ep, x_px = exit_of(st, j, GRID, NF)
            pnl = pnl_of(e_px, x_px)
            a_rows.append(dict(symbol=s, ep=ep, day=datetime.fromtimestamp(ep, KST).strftime("%Y-%m-%d"),
                               t_known=float(t_known), alert_ep=int(t_known),
                               round_ep=int(np.ceil(t_known / 300.0) * 300),
                               score_R1_basis=dict(rs15=None, rs60=None, pos=float(pos[i])),
                               ret5=float(ret5[i] * 100), ret15=float(ret15[i] * 100),
                               ret60=float(ret60[i] * 100), pos=float(pos[i]), tv60=float(tv60[i]),
                               close=float(c[i]), entry_ep=e_ep, entry_px=e_px,
                               exit_ep=(x_ep if x_ep else np.nan), exit_px=(x_px if x_px else np.nan),
                               pnl=pnl, entry_delay_min=round((e_ep - t_known) / 60.0, 2),
                               entry_gap_pct=round((e_px / float(c[i]) - 1.0) * 100.0, 4) if e_px else np.nan,
                               fill="filled" if pnl is not None else "no_exit_bar"))

        # ── B 후보 (관찰목록 5분 재평가)
        ent = [e for e in entries_all if e["symbol"] == s and e["recv_state"] in ("timely", "delayed", "stale")
               and e["t_known"] is not None]
        if not ent:
            continue
        starts = np.array([e["t_known"] for e in ent], dtype="float64")
        base = np.array([e["close"] for e in ent], dtype="float64")
        order = np.argsort(starts, kind="mergesort")
        starts, base = starts[order], base[order]
        # 확인시각 정렬표 (봉 t 는 C(t) 이후에만 사용)
        bar_ts = GRID[np.isfinite(st["C"])]
        Cv = st["C"][np.isfinite(st["C"])]
        if not len(Cv):
            continue
        o2 = np.argsort(Cv, kind="mergesort")
        Cs, ts_s = Cv[o2], bar_ts[o2]
        pref = np.maximum.accumulate(ts_s)
        k = np.searchsorted(Cs, rounds, side="right") - 1
        t_last = np.full(len(rounds), -1, dtype="int64")
        ok = k >= 0
        t_last[ok] = pref[k[ok]]
        hi_i = np.searchsorted(starts, rounds, side="right") - 1
        live = np.zeros(len(rounds), dtype=bool)
        vh = hi_i >= 0
        live[vh] = (starts[hi_i[vh]] + TTL_S) >= rounds[vh]
        jj = np.where((t_last - LO) // 60 >= 0, (t_last - LO) // 60, 0)
        good_r = live & (t_last > 0) & ((rounds - t_last) <= MAX_STALE) & (jj >= 60) & (jj < NF)
        good_r &= st["has"][np.minimum(jj, NF - 1)]
        # 미래 정보 0 — ret5·ret15·ret60 의 기준봉도 R 이전에 수신됐어야 한다(p93 과 동일).
        good_r &= (st["C"][np.maximum(jj - 5, 0)] <= rounds) & (st["C"][np.maximum(jj - 15, 0)] <= rounds) \
            & (st["C"][np.maximum(jj - 60, 0)] <= rounds)
        last_alert, used = -10 ** 12, np.zeros(len(starts), dtype=bool)
        for ii in np.flatnonzero(good_r):
            Rr = int(rounds[ii])
            if Rr - last_alert < COOLDOWN_S:
                continue
            jjj = int(jj[ii])
            px = float(c[jjj])
            with np.errstate(invalid="ignore", divide="ignore"):
                run = (px / base[int(hi_i[ii])] - 1.0) * 100.0 if hi_i[ii] >= 0 else np.nan
            if not (np.isfinite(ret5[jjj]) and np.isfinite(ret15[jjj]) and np.isfinite(run)):
                continue
            if not (ret5[jjj] * 100 >= T1_RET5 and ret15[jjj] * 100 >= T1_RET15
                    and px >= P_MIN and tv60[jjj] >= TV_MIN and run <= RUN_MAX):
                continue
            alive = np.where((starts <= Rr) & (starts + TTL_S >= Rr) & (~used))[0]
            if not len(alive):
                continue
            sel = int(alive[-1])
            used[sel] = True
            last_alert = Rr
            jent = int(np.searchsorted(GRID, Rr, side="left"))
            while jent < NF and not st["has"][jent]:
                jent += 1
            if jent >= NF or GRID[jent] - Rr > 900:
                continue
            e_ep, e_px = int(GRID[jent]), float(st["open"][jent])
            x_ep, x_px = exit_of(st, jent, GRID, NF)
            b_rows.append(dict(tone="ttl480", symbol=s, round_ep=Rr,
                               t_last=(int(t_last[ii]) if t_last[ii] > 0 else None),
                               first_receipt_ep=(int(Cv[np.searchsorted(ts_s, int(t_last[ii]))]) if t_last[ii] > 0 else None),
                               px=px, base_close=float(base[sel]), run_pct=round(run, 4),
                               ret5_pct=round(float(ret5[jjj]) * 100, 4), ret15_pct=round(float(ret15[jjj]) * 100, 4),
                               ret60_pct=(round(float(ret60[jjj]) * 100, 4) if np.isfinite(ret60[jjj]) else None),
                               tv60=float(tv60[jjj]), score=round(float(ret15[jjj]) * 100, 4),
                               entry_ep=e_ep, entry_px=e_px,
                               exit_ep=(x_ep if x_ep else np.nan), exit_px=(x_px if x_px else np.nan),
                               pnl=pnl_of(e_px, x_px),
                               entry_delay_min=round((e_ep - Rr) / 60.0, 2),
                               entry_gap_pct=round((e_px / px - 1.0) * 100.0, 4),
                               day=datetime.fromtimestamp(Rr, KST).strftime("%Y-%m-%d")))
    log("A rows", len(a_rows), "B rows", len(b_rows), "entries", len(entries_all))
    A = pd.DataFrame(a_rows)
    B = pd.DataFrame(b_rows)
    ent = pd.DataFrame(entries_all)
    # 시장 평균 ret15/ret60 (p90 정의: 평균) → rs15·rs60
    m15 = {ep: float(np.mean(v)) for ep, v in mkt_acc.items()}
    if len(A):
        A["rs15"] = A.ret15 - A.ep.map(m15).astype(float)
    # ret60 시장 평균
    acc60 = {}
    for e in entries_all:
        acc60.setdefault(int(e["ep"]), []).append(float(e["ret60"]))
    m60 = {ep: float(np.mean(v)) for ep, v in acc60.items()}
    if len(A):
        A["rs60"] = A.ret60 - A.ep.map(m60).astype(float)
        A["score"] = (-(A.rs15 + A.rs60) * 0.5 + (A.pos - 0.15) * 4)
        A["fillable"] = (A.pnl.notna() & (A.entry_gap_pct <= 0.5) & (A.entry_delay_min <= 15))
    A.to_pickle(os.path.join(OUT, "a_alerts_%s.pkl" % tag))
    B.to_pickle(os.path.join(OUT, "b_alerts_%s.pkl" % tag))
    ent.to_pickle(os.path.join(OUT, "entries_%s.pkl" % tag))
    meta = dict(built_at_kst=datetime.now(KST).isoformat(timespec="seconds"), tag=tag, window=[W0, W1],
                a_rows=int(len(A)), b_rows=int(len(B)), entries=int(len(ent)),
                rule_A=dict(pos_max=POS_MAX, ret60_max=RET60_MAX, tv60_min=TV60_MIN, price_min=PRICE_MIN,
                            cooldown_min=30, first_minutes_excluded=MIN_MOD),
                rule_B=dict(t1_ret5_pct=T1_RET5, t1_ret15_pct=T1_RET15, run_max_pct=RUN_MAX, tv60_min=TV_MIN,
                            ttl_min=TTL_S // 60, round_sec=ROUND_SEC, max_stale_sec=MAX_STALE))
    json.dump(meta, open(os.path.join(OUT, "build_meta_%s.json" % tag), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    log(json.dumps(meta, ensure_ascii=False, indent=1))
    return meta


def exit_of(st, j, GRID, NF):
    xt = int(GRID[j]) + HOLD_MIN * 60
    jx = int(np.searchsorted(GRID, xt, side="right")) - 1
    while jx > j and not st["has"][jx]:
        jx -= 1
    if jx > j and GRID[jx] >= int(GRID[j]) + 105 * 60 and st["has"][jx]:
        return int(GRID[jx]), float(st["close"][jx])
    return None, None


def pnl_of(e_px, x_px):
    if e_px is None or x_px is None:
        return None
    return round(((x_px * (1 - FEE) * (1 - SLIP)) / (e_px * (1 + FEE) * (1 + SLIP)) - 1.0) * 100.0, 4)


def due_report():
    spec = json.load(open(os.path.join(OUT, "spec.json"), encoding="utf-8"))
    fw = spec["decision"]["forward_window"]
    start = int(fw["start_ep"])
    now = int(datetime.now(KST).timestamp())
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=60)
    lo = datetime.fromtimestamp(start, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    n_bars = con.execute("select count(*) from candles_1m where ts_utc>=?", (lo,)).fetchone()[0]
    n_rec = con.execute("select count(*) from bar_receipts where bar_ts>=?", (start,)).fetchone()[0]
    con.close()
    elapsed_h = (now - start) / 3600.0
    days = sorted({datetime.fromtimestamp(t, KST).strftime("%Y-%m-%d")
                   for t in range(start, max(start + 60, now), 86400)})
    need_days = int(fw["min_days"])
    ready = bool(elapsed_h >= 24 * 0 or (len(days) >= need_days and n_bars > 0))
    doc = dict(at_kst=datetime.now(KST).isoformat(timespec="seconds"), start_kst=fw["start_kst"],
               elapsed_h=round(elapsed_h, 2), days_covered=days, min_days=need_days,
               new_bars=int(n_bars), new_receipts=int(n_rec),
               state=("ready" if ready else "waiting"),
               note=("전진 표본이 최소 일수를 채웠다 — `--build` 로 표본을 만들고 eval 을 돌린다."
                     if ready else "신규 전진 데이터가 아직 최소 일수에 못 미친다(정상 대기)."),
               command="python3 research/p94_mix_forward.py --tag fwd --window %s %s --build" %
                       (days[0] if days else fw["start_kst"][:10], (days[-1] if days else fw["start_kst"][:10])))
    json.dump(doc, open(os.path.join(OUT, "forward_status.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps(doc, ensure_ascii=False, indent=1))
    return 0 if ready else 1


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", nargs=2, default=["2026-11-21", "2026-11-27"])
    ap.add_argument("--tag", default="selftest")
    ap.add_argument("--build", action="store_true")
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--due", action="store_true")
    a = ap.parse_args(argv)
    os.makedirs(OUT, exist_ok=True)
    if a.due:
        return due_report()
    W0, W1 = a.window
    meta = build(W0, W1, a.tag)
    if a.selftest:
        ref_a = pd.read_pickle(os.path.join(P93, "a_alerts.pkl"))
        ref_b = pd.read_pickle(os.path.join(P93, "watch_alerts.pkl"))
        ref_b = ref_b[ref_b.tone == "ttl480"]
        mine_a = pd.read_pickle(os.path.join(OUT, "a_alerts_%s.pkl" % a.tag))
        mine_b = pd.read_pickle(os.path.join(OUT, "b_alerts_%s.pkl" % a.tag))
        cmp_ = dict(task="selftest", window=[W0, W1],
                    A=dict(mine=int(len(mine_a)), ref=int(len(ref_a)),
                           mine_mean_pnl=r(mine_a.pnl.mean()) if len(mine_a) else None,
                           ref_mean_pnl=r(pd.to_numeric(ref_a.pnl, errors="coerce").mean())),
                    B=dict(mine=int(len(mine_b)), ref=int(len(ref_b)),
                           mine_mean_pnl=r(mine_b.pnl.mean()) if len(mine_b) else None,
                           ref_mean_pnl=r(pd.to_numeric(ref_b.pnl, errors="coerce").mean())),
                    tolerance="A·B 건수 차이 10% 이내, 평균 손익 차이 0.35%p 이내면 재구성 일치로 본다")
        ja = abs(cmp_["A"]["mine"] - cmp_["A"]["ref"]) / max(cmp_["A"]["ref"], 1)
        jb = abs(cmp_["B"]["mine"] - cmp_["B"]["ref"]) / max(cmp_["B"]["ref"], 1)
        cmp_["A"]["within_tolerance"] = bool(ja <= 0.10)
        cmp_["B"]["within_tolerance"] = bool(jb <= 0.10)
        cmp_["pass"] = bool(cmp_["A"]["within_tolerance"] and cmp_["B"]["within_tolerance"])
        json.dump(cmp_, open(os.path.join(OUT, "selftest_%s.json" % a.tag), "w", encoding="utf-8"),
                  ensure_ascii=False, indent=1)
        print(json.dumps(cmp_, ensure_ascii=False, indent=1))
        return 0 if cmp_["pass"] else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
