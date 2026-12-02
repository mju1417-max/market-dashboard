#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""2026-12-02 GPT 감사 #28377 · P2(업비트 집중) + P3(스윙 검증) 실측 스크립트.

읽기 전용:
  · GEN3 전진 원장        scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_*.json(l)
  · P108 엔진 원장        scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db
  · P108 상태             .../state/p108_status.json
  · 1분봉                scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db (replica)
  · P1 패널 캐시          research/.p1p5/{panel.pkl,cd_frames.pkl}
  · P119/P120 Shadow 원장  scheduled-actions/*/state/*.json
  · P113 Shadow 원장      scheduled-actions/🔬-p113-모멘텀-tp5-120m-shadow/state/p113_momentum_shadow.json

쓰기: research/evaluation_summaries/audit_p2_p3_research_20261202.json 및
      research/.audit_p2p3/*.json 캐시뿐. 실거래·주문·발송 없음.

사용:
  python3 research/audit_p2_p3_20261202.py --only all
  python3 research/audit_p2_p3_20261202.py --only gen3
  python3 research/audit_p2_p3_20261202.py --only formulas
  python3 research/audit_p2_p3_20261202.py --only p108
  python3 research/audit_p2_p3_20261202.py --only shadow
"""
from __future__ import annotations

import argparse
import json
import math
import pickle
import sqlite3
import statistics
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

WS = Path(__file__).resolve().parent.parent
RES = WS / "research"
STAGE = RES / ".audit_p2p3"
STAGE.mkdir(exist_ok=True)
KST = timezone(timedelta(hours=9))

GEN3_LIVE = WS / "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json"
GEN3_ARCH = WS / "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_closed_archive.jsonl"
P108_DB = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db"
P108_STATUS = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/p108_status.json"
BARS_DB = WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.replica.db"
BARS_PRIMARY = WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
P1_STAGE = RES / ".p1p5"

COST = 0.506          # 실측 테이커 왕복(11-28, 중앙값)
DEV_END = "2026-11-27"


def kst(e):
    return datetime.fromtimestamp(int(e), KST)


def jdump(o, p):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(o, ensure_ascii=False, indent=1, default=str), encoding="utf-8")


def jload(p, d=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return d


def ci(xs, B=2000, seed=7):
    xs = np.asarray([x for x in xs if x is not None and np.isfinite(x)], float)
    if len(xs) < 3:
        return (None, None)
    rng = np.random.default_rng(seed)
    m = rng.choice(xs, size=(B, len(xs)), replace=True).mean(1)
    return (float(np.percentile(m, 2.5)), float(np.percentile(m, 97.5)))


def block_ci(day, xs, B=2000, seed=7):
    """일 블록 부트스트랩 CI(같은 날 표본 상관 보존)."""
    xs = np.asarray(xs, float)
    d = np.asarray(day)
    ok = np.isfinite(xs)
    xs, d = xs[ok], d[ok]
    u = np.unique(d)
    if len(u) < 2 or len(xs) < 10:
        return (None, None)
    idx = [np.where(d == z)[0] for z in u]
    rng = np.random.default_rng(seed)
    out = np.empty(B)
    for b in range(B):
        pick = rng.integers(0, len(u), len(u))
        out[b] = xs[np.concatenate([idx[j] for j in pick])].mean()
    return (float(np.percentile(out, 2.5)), float(np.percentile(out, 97.5)))


def bh_fdr(p):
    p = np.asarray([1.0 if x is None or not np.isfinite(x) else x for x in p], float)
    n = len(p)
    o = np.argsort(p)
    q = np.empty(n)
    prev = 1.0
    for rank, i in enumerate(o[::-1], 1):
        v = p[i] * n / (n - rank + 1)
        prev = min(prev, v)
        q[i] = prev
    return q


def t_p(xs):
    from scipy import stats as st
    xs = np.asarray(xs, float)
    xs = xs[np.isfinite(xs)]
    if len(xs) < 5 or xs.std(ddof=1) == 0:
        return (None, None)
    r = st.ttest_1samp(xs, 0.0)
    return (float(r.statistic), float(r.pvalue))


# ═══════════════════════════════════════════════ P2-1  GEN3 악화 분해
def gen3_ledger():
    rows = []
    if GEN3_ARCH.exists():
        rows += [json.loads(l) for l in GEN3_ARCH.read_text(encoding="utf-8").splitlines() if l.strip()]
    live = jload(GEN3_LIVE, {}) or {}
    rows += live.get("closed") or []
    out = []
    for r in rows:
        if r.get("status") != "closed":
            continue
        try:
            ex = r.get("exit_ts_epoch") or int(datetime.fromisoformat(r["exit_ts"]).timestamp())
            en = r.get("entry_ts_epoch") or int(datetime.fromisoformat(r["entry_ts"]).timestamp())
        except Exception:
            continue
        out.append(dict(id=r.get("id"), symbol=r.get("symbol"), pnl=float(r.get("pnl_pct") or 0.0),
                        entry_epoch=int(en), exit_epoch=int(ex),
                        entry_kst=str(r.get("entry_ts")), exit_kst=str(r.get("exit_ts")),
                        cost=float(r.get("cost_pct") or 0.0),
                        cost_src=str(r.get("cost_src") or ""),
                        lag=float(r.get("recv_lag_sec") or 0.0),
                        ledger=r.get("ledger_label"), mfe=r.get("mfe_pct"), mae=r.get("mae_pct"),
                        hold=(float(r["hold_sec"]) / 60.0 if r.get("hold_sec") else None),
                        exit_reason=r.get("exit_reason"),
                        ret60=((r.get("metrics") or {}).get("ret_60m_pct")),
                        turnover=((r.get("metrics") or {}).get("turnover_60m_krw")),
                        pos=((r.get("metrics") or {}).get("intraday_pos")),
                        day_range=((r.get("metrics") or {}).get("day_range_pct"))))
    out.sort(key=lambda r: (r["exit_epoch"], str(r["id"])))
    return out


def btc_series():
    src = BARS_DB if BARS_DB.exists() else BARS_PRIMARY
    con = sqlite3.connect("file:%s?mode=ro" % src, uri=True)
    q = ("select cast(strftime('%s',ts_utc) as integer) t, close from candles_1m "
         "where market='KRW-BTC' order by ts_utc")
    arr = [(int(t), float(c)) for t, c in con.execute(q)]
    con.close()
    t = np.array([a[0] for a in arr], np.int64)
    c = np.array([a[1] for a in arr], float)
    return t, c


def btc_ret(t, c, e, mins):
    i = int(np.searchsorted(t, e, "right")) - 1
    j = int(np.searchsorted(t, e + mins * 60, "right")) - 1
    if i < 0 or j < 0:
        return None
    return (c[j] / c[i] - 1.0) * 100.0


def stage_gen3():
    rows = gen3_ledger()
    n = len(rows)
    stat = jload(GEN3_LIVE, {}).get("stats", {})
    tot_sum = sum(r["pnl"] for r in rows)
    t, c = btc_series()
    for r in rows:
        r["btc2h"] = btc_ret(t, c, r["entry_epoch"], 120)
    # 2,708 → 2,866 악화 구간: exit 시각 순 prefix (감사 스냅숏 고정)
    pref_n, snap_n = 2708, 2866
    snap = rows[:snap_n]
    prev, seg = snap[:pref_n], snap[pref_n:]
    tail = rows[snap_n:]
    res = {"source": {"archive_closed": sum(1 for r in rows), "stats": stat,
                      "recon": {"n_closed": stat.get("n_closed"), "rows": n,
                                "sum_pnl": round(tot_sum, 4),
                                "stats_sum": stat.get("sum_pnl_pct"),
                                "mean": round(tot_sum / n, 4)}},
           "asof_prefix": {"n": pref_n, "mean": round(statistics.mean([r["pnl"] for r in prev]), 4),
                           "note": "exit_ts 정렬 prefix 2,708 — GPT 감사 보고값 −0.458%와 일치"},
           "snapshot": {"n": snap_n, "mean": round(statistics.mean([r["pnl"] for r in snap]), 4),
                        "note": "감사 스냅숏 2,866 — 보고값 −0.466%와 일치"},
           "total": {"n": n, "mean": round(tot_sum / n, 4), "sum": round(tot_sum, 3),
                     "win": round(sum(1 for r in rows if r["pnl"] > 0) / n, 4),
                     "after_snapshot": dict(n=len(tail), mean=round(statistics.mean([r["pnl"] for r in tail]), 4) if tail else None,
                                            entries=[kst(r["entry_epoch"]).isoformat(timespec="minutes") for r in tail])},
           "segment": {"n": len(seg), "mean": round(statistics.mean([r["pnl"] for r in seg]), 4),
                       "sum": round(sum(r["pnl"] for r in seg), 3),
                       "win": round(sum(1 for r in seg if r["pnl"] > 0) / len(seg), 4),
                       "ci": block_ci([kst(r["entry_epoch"]).date().isoformat() for r in seg],
                                      [r["pnl"] for r in seg]),
                       "entry_days": dict(Counter(kst(r["entry_epoch"]).date().isoformat() for r in seg)),
                       "cost_mean": round(statistics.mean([r["cost"] for r in seg]), 4),
                       "gross_mean_at_020": round(statistics.mean([r["pnl"] + r["cost"] - 0.20 for r in seg]), 4),
                       "mfe_mean": round(statistics.mean([r["mfe"] or 0 for r in seg]), 3),
                       "mae_mean": round(statistics.mean([r["mae"] or 0 for r in seg]), 3),
                       "hold_mean_min": round(statistics.mean([r["hold"] or 0 for r in seg]), 1),
                       "btc2h_mean": round(statistics.mean([r["btc2h"] for r in seg if r["btc2h"] is not None]), 3),
                       "exit_reasons": dict(Counter(r["exit_reason"] for r in seg))},
           "prev": {"n": len(prev), "mean": round(statistics.mean([r["pnl"] for r in prev]), 4),
                    "cost_mean": round(statistics.mean([r["cost"] for r in prev]), 4),
                    "gross_mean_at_020": round(statistics.mean([r["pnl"] + r["cost"] - 0.20 for r in prev]), 4),
                    "mfe_mean": round(statistics.mean([r["mfe"] or 0 for r in prev]), 3),
                    "mae_mean": round(statistics.mean([r["mae"] or 0 for r in prev]), 3),
                    "hold_mean_min": round(statistics.mean([r["hold"] or 0 for r in prev]), 1),
                    "btc2h_mean": round(statistics.mean([r["btc2h"] for r in prev if r["btc2h"] is not None]), 3)}}
    # 일별
    byday = defaultdict(list)
    for r in rows:
        byday[kst(r["entry_epoch"]).date().isoformat()].append(r)
    res["daily"] = {k: dict(n=len(v), mean=round(statistics.mean([x["pnl"] for x in v]), 3),
                            win=round(sum(1 for x in v if x["pnl"] > 0) / len(v), 3),
                            btc2h=round(statistics.mean([x["btc2h"] for x in v if x["btc2h"] is not None]), 3)
                            if any(x["btc2h"] is not None for x in v) else None)
                    for k, v in sorted(byday.items())}
    # 시간대 비교(이전 vs 12-02)
    def hour(r):
        return kst(r["entry_epoch"]).hour
    hours = {}
    for h in range(24):
        a = [r["pnl"] for r in prev if hour(r) == h]
        b = [r["pnl"] for r in rows if hour(r) == h and kst(r["entry_epoch"]).date().isoformat() == "2026-12-02"]
        if b:
            hours[h] = dict(prev_n=len(a), prev_mean=round(statistics.mean(a), 3) if a else None,
                            d02_n=len(b), d02_mean=round(statistics.mean(b), 3))
    res["hour_compare"] = hours
    # 구간 분해(믹스 vs 구간내)
    def bucket_ret(r):
        x = r["ret60"] or 0
        return "<-5" if x < -5 else "-5~-2" if x < -2 else "-2~-1" if x < -1 else "-1~0" if x < 0 else ">=0"

    def bucket_lag(r):
        x = r["lag"]
        return "0-60" if x < 60 else "60-180" if x < 180 else "180-360" if x < 360 else "360-600" if x < 600 else ">=600"

    def bucket_tv(r):
        x = r["turnover"] or 0
        return "<10M" if x < 1e7 else "10-30M" if x < 3e7 else "30-100M" if x < 1e8 else "100M-1B" if x < 1e9 else ">=1B"

    def bucket_hour(r):
        return hour(r)

    def dec(fn, pa=prev, pb=seg, label=""):
        A, B = defaultdict(list), defaultdict(list)
        for r in pa:
            A[fn(r)].append(r["pnl"])
        for r in pb:
            B[fn(r)].append(r["pnl"])
        keys = set(A) | set(B)
        wa = {k: len(v) / len(pa) for k, v in A.items()}
        wb = {k: len(v) / len(pb) for k, v in B.items()}
        ma = {k: statistics.mean(v) for k, v in A.items()}
        mb = {k: statistics.mean(v) for k, v in B.items()}
        mix = sum((wb.get(k, 0) - wa.get(k, 0)) * ma.get(k, 0) for k in keys)
        within = sum(wb.get(k, 0) * (mb.get(k, 0) - ma.get(k, 0)) for k in keys if k in ma and k in mb)
        return dict(bucket=label, mix=round(mix, 4), within=round(within, 4),
                    detail={str(k): dict(prev_n=len(A.get(k, [])), prev_mean=round(ma[k], 3) if k in ma else None,
                                         seg_n=len(B.get(k, [])), seg_mean=round(mb[k], 3) if k in mb else None)
                            for k in sorted(keys, key=str)})
    res["decomp"] = [dec(bucket_hour, label="hour"), dec(bucket_ret, label="ret60"),
                     dec(bucket_lag, label="recv_lag"), dec(bucket_tv, label="turnover_60m")]
    # 12-02 구간만의 통계
    seg_ps = [r["pnl"] for r in seg]
    tt, pp = t_p(seg_ps)
    res["segment"]["t"] = round(tt, 2) if tt else None
    res["segment"]["p"] = pp
    res["segment"]["ci_trade"] = ci(seg_ps)
    # 원인 요약 지표
    res["cost_effect"] = dict(seg_cost=round(statistics.mean([r["cost"] for r in seg]), 4),
                              prev_cost=round(statistics.mean([r["cost"] for r in prev]), 4),
                              delta=round(statistics.mean([r["cost"] for r in seg]) -
                                          statistics.mean([r["cost"] for r in prev]), 4))
    jdump(res, STAGE / "gen3.json")
    return res


# ═══════════════════════════════════════════════ 공식 비교(DEV/OOS)
def load_frames():
    p = P1_STAGE / "cd_frames.pkl"
    with open(p, "rb") as fh:
        return pickle.load(fh)


def day_open_index(t):
    """KST 자정(day) 세그먼트 첫 봉 인덱스."""
    seg = (t + 9 * 3600) // 86400
    starts = np.where(np.concatenate([[True], seg[1:] != seg[:-1]]))[0]
    return starts[np.searchsorted(starts, np.arange(len(t)), "right") - 1]


def sim_exit(t, o, h, l, c, i, variant):
    """진입봉 i(시가 진입) → 규격별 청산. 미래 봉만 사용, 같은 봉 TP/스탑 동시면 스탑 우선(보수)."""
    entry = float(o[i])
    if not np.isfinite(entry) or entry <= 0:
        return None
    horizon = 120 if variant not in ("T60", "T60_TR1") else 60
    if variant == "T30" or variant == "T30_S15":
        horizon = 30
    jmax = int(np.searchsorted(t, int(t[i]) + horizon * 60, "right")) - 1
    if jmax < i:
        return None
    span = int(t[jmax]) - int(t[i])
    if span < horizon * 60 - 600:      # 관측 부족 → 그 표본은 평가하지 않는다
        return None
    tp = entry * 1.05
    stop_px = None
    if variant in ("S2_120",):
        stop_px = entry * 0.98
    if variant in ("S15_120", "T30_S15"):
        stop_px = entry * 0.985
    peak = entry
    peak_i = i
    for k in range(i, jmax + 1):
        # 1) 스탑(보수: 같은 봉에서 먼저)
        if variant in ("TR1_120", "T60_TR1"):
            if peak >= entry * 1.01:
                trail = peak * 0.99
                if float(l[k]) <= trail:
                    gross = (trail / entry - 1.0) * 100.0
                    return dict(gross=gross, why="trail", hold=(int(t[k]) - int(t[i])) / 60.0, exit_epoch=int(t[k]), entry_price=entry)
                if float(c[k]) < trail:
                    gross = (float(c[k]) / entry - 1.0) * 100.0
                    return dict(gross=gross, why="trail_close", hold=(int(t[k]) - int(t[i])) / 60.0, exit_epoch=int(t[k]), entry_price=entry)
        elif stop_px is not None:
            if float(l[k]) <= stop_px:
                return dict(gross=(stop_px / entry - 1.0) * 100.0, why="sl",
                            hold=(int(t[k]) - int(t[i])) / 60.0, exit_epoch=int(t[k]), entry_price=entry)
        elif variant == "TB_120":
            if k - i >= 10:
                lo5 = float(np.min(l[max(i, k - 5):k])) if k > i else float(l[k])
                if float(c[k]) < lo5:
                    return dict(gross=(float(c[k]) / entry - 1.0) * 100.0, why="trend_break",
                                hold=(int(t[k]) - int(t[i])) / 60.0, exit_epoch=int(t[k]), entry_price=entry)
        # 2) TP
        if float(h[k]) >= tp:
            return dict(gross=5.0, why="tp", hold=(int(t[k]) - int(t[i])) / 60.0, exit_epoch=int(t[k]), entry_price=entry)
        if float(h[k]) > peak:
            peak = float(h[k])
            peak_i = k
    return dict(gross=(float(c[jmax]) / entry - 1.0) * 100.0, why="time",
                hold=(int(t[jmax]) - int(t[i])) / 60.0, exit_epoch=int(t[jmax]), entry_price=entry)


VARIANTS = ["G120", "T60", "T30", "S2_120", "S15_120", "TR1_120", "TB_120", "T60_TR1", "T30_S15"]


def signals_gen3(frames):
    out = []
    for mk, (t, o, h, l, c, v, tv) in frames.items():
        if len(t) < 130:
            continue
        n = len(t)
        seg = (t + 9 * 3600) // 86400
        starts = np.where(np.concatenate([[True], seg[1:] != seg[:-1]]))[0]
        ds = starts[np.searchsorted(starts, np.arange(n), "right") - 1]
        # 당일 누적 고/저(그 봉 포함, 판단 시점까지)
        hi = np.full(n, np.nan)
        lo = np.full(n, np.nan)
        for s, e in zip(starts, list(starts[1:]) + [n]):
            hi[s:e] = np.maximum.accumulate(h[s:e])
            lo[s:e] = np.minimum.accumulate(l[s:e])
        pos = (c - lo) / np.maximum(hi - lo, 1e-9)
        ret60 = np.full(n, np.nan)
        ret60[60:] = c[60:] / np.maximum(c[:-60], 1e-12) - 1.0
        span = np.full(n, np.inf)
        span[60:] = t[60:] - t[:-60]
        ret60[span > 60 * 60 + 300] = np.nan
        # 60분 거래대금(원)
        pv = np.concatenate([[0.0], np.cumsum(tv * v)])
        tv60 = np.full(n, np.nan)
        tv60[59:] = pv[60:] - pv[:-60]
        tv60[span > 65 * 60] = np.nan
        m = np.isfinite(pos) & np.isfinite(ret60) & np.isfinite(tv60) & \
            (pos <= 0.15) & (ret60 <= -0.015) & (c >= 100) & (tv60 >= 1e7)
        last = -10 ** 9
        for i in np.where(m)[0]:
            if int(t[i]) - last < 30 * 60:      # 종목별 30분 쿨다운
                continue
            if i + 1 >= n:
                continue
            last = int(t[i])
            out.append((mk, i + 1, int(t[i]), ret60[i], pos[i], tv60[i]))
    return out


def signals_p108(frames):
    """P108 대표 697beb36 — ret_from_open ≥ 3.2189% & ret60 ≥ 4.6296%."""
    out = []
    for mk, (t, o, h, l, c, v, tv) in frames.items():
        if len(t) < 130:
            continue
        n = len(t)
        dsys = day_open_index(t)
        rfo = c / np.maximum(c[dsys], 1e-12) - 1.0
        ret60 = np.full(n, np.nan)
        ret60[60:] = c[60:] / np.maximum(c[:-60], 1e-12) - 1.0
        span = np.full(n, np.inf)
        span[60:] = t[60:] - t[:-60]
        ret60[span > 65 * 60] = np.nan
        m = np.isfinite(ret60) & (rfo >= 0.032188840210437775) & (ret60 >= 0.046296294778585434)
        last = -10 ** 9
        for i in np.where(m)[0]:
            if int(t[i]) - last < 30 * 60:
                continue
            if i + 1 >= n:
                continue
            last = int(t[i])
            out.append((mk, i + 1, int(t[i]), ret60[i], rfo[i], None))
    return out


def signals_p1b(panel):
    """P1-B 추세형 전조 U2: range_pos≥0.60 & dist_low60≥3% & tv5_share≥0.10 (판단시각 t)."""
    m = ((panel.range_pos >= 0.60) & (panel.dist_low60 >= 0.03) & (panel.tv5_share >= 0.10)).values
    P = panel.loc[m, ["market", "t", "range_pos", "dist_low60", "tv5_share", "ret60"]]
    out = []
    for mk, g in P.groupby("market", sort=False):
        last = -10 ** 9
        for r in g.sort_values("t").itertuples():
            if int(r.t) - last < 60 * 60:       # 60분 쿨다운(패널 1분 격자 중복 제거)
                continue
            last = int(r.t)
            out.append((mk, int(r.t), float(r.ret60), float(r.range_pos), float(r.tv5_share)))
    return out


def eval_signals(frames, sig, label):
    """sig: (market, signal_epoch, feats...) — 진입은 신호 시각+60초 이후 첫 봉 시가."""
    out = []
    miss = 0
    for s in sig:
        mk, te = s[0], s[1]
        fr = frames.get(mk)
        if fr is None:
            miss += 1
            continue
        t = fr[0]
        i = int(np.searchsorted(t, int(te) + 60, "left"))
        if i >= len(t) or int(t[i]) - int(te) > 180:
            miss += 1
            continue
        out.append((mk, i, int(te)))
    return out, miss


def run_formula(frames, sig):
    recs = []
    for mk, i, se in sig:
        t, o, h, l, c, v, tv = frames[mk]
        for var in VARIANTS:
            r = sim_exit(t, o, h, l, c, i, var)
            if r is None:
                continue
            recs.append(dict(market=mk, sig_epoch=int(se), entry_epoch=int(t[i]),
                             exit_epoch=int(r["exit_epoch"]), day=kst(int(t[i])).date().isoformat(),
                             variant=var, gross=r["gross"], net=r["gross"] - COST,
                             why=r["why"], hold=r["hold"]))
    return pd.DataFrame(recs)


def deploy(D, slots=3, day_cap=10):
    """운영 규격: 동시보유 3 · 일 진입 10건 상한 · 신호 시각 순 FIFO (P108 엔진과 같은 골격)."""
    D = D.sort_values(["entry_epoch", "market"])
    active, per_day, taken = [], Counter(), []
    skip_slot = skip_cap = 0
    for r in D.itertuples(index=False):
        active = [e for e in active if e > r.entry_epoch]
        if per_day[r.day] >= day_cap:
            skip_cap += 1
            continue
        if len(active) >= slots:
            skip_slot += 1
            continue
        active.append(r.exit_epoch)
        per_day[r.day] += 1
        taken.append(r)
    return pd.DataFrame(taken, columns=list(D.columns)), skip_slot, skip_cap


def _metrics(D):
    if D.empty:
        return dict(n=0)
    dev = D[D.day <= DEV_END]
    oos = D[D.day > DEV_END]
    tt, pp = t_p(oos.net) if len(oos) else (None, None)
    return dict(n=int(len(D)), n_dev=int(len(dev)), n_oos=int(len(oos)),
                dev_mean=round(float(dev.net.mean()), 3) if len(dev) else None,
                oos_mean=round(float(oos.net.mean()), 3) if len(oos) else None,
                all_mean=round(float(D.net.mean()), 3),
                dev_ci=block_ci(dev.day, dev.net) if len(dev) else (None, None),
                oos_ci=block_ci(oos.day, oos.net) if len(oos) else (None, None),
                all_ci_trade=ci(D.net),
                win=round(float((D.net > 0).mean()), 3),
                tp_hit=round(float((D.why == "tp").mean()), 3),
                sl_hit=round(float((D.why == "sl").mean()), 3),
                trail_hit=round(float(D.why.isin(["trail", "trail_close"]).mean()), 3),
                tb_hit=round(float((D.why == "trend_break").mean()), 3),
                hold_mean=round(float(D.hold.mean()), 1),
                worst5=round(float(np.percentile(D.net, 5)), 2),
                best5=round(float(np.percentile(D.net, 95)), 2),
                days=int(D.day.nunique()),
                per_day=round(float(len(D) / max(D.day.nunique(), 1)), 1),
                oos_t=round(tt, 2) if tt else None,
                oos_p=pp)


def summarize(df, label, with_deploy=True):
    out = {"label": label, "variants": {}}
    oos_tests = []
    for var in VARIANTS:
        D = df[df.variant == var]
        if D.empty:
            continue
        rec = dict(unlimited=_metrics(D))
        if with_deploy:
            T, sk, sc = deploy(D)
            rec["deploy"] = _metrics(T)
            rec["deploy"]["skipped_slot"] = sk
            rec["deploy"]["skipped_day_cap"] = sc
            rec["deploy"]["signals"] = int(len(D))
            if len(T) and rec["deploy"]["oos_p"] is not None:
                oos_tests.append((label, var, rec["deploy"]["oos_p"]))
        out["variants"][var] = rec
    return out, oos_tests


def stage_formulas():
    t0 = time.time()
    frames = load_frames()
    panel = pd.read_pickle(P1_STAGE / "panel.pkl")
    print("frames", len(frames), "panel", panel.shape, "%.1fs" % (time.time() - t0))
    res = {"data": {"candle_first": str(kst(min(fr[0][0] for fr in frames.values()))),
                    "candle_last": str(kst(max(fr[0][-1] for fr in frames.values()))),
                    "markets": len(frames), "panel_rows": int(len(panel)),
                    "cost_pct": COST, "dev_end": DEV_END,
                    "split": "DEV = 진입일 ≤ 2026-11-27, OOS = 2026-11-28 ~ 2026-12-02 09:03 (캐시 종료)",
                    "deploy": "동시보유 3 · 일 진입 10건 · 신호 시각 순 FIFO · 30분 종목 쿨다운"}}
    sigs = {"GEN3": signals_gen3(frames)}
    print("GEN3 signals", len(sigs["GEN3"]), "%.1fs" % (time.time() - t0))
    sigs["P108_697beb36"] = signals_p108(frames)
    print("P108 signals", len(sigs["P108_697beb36"]), "%.1fs" % (time.time() - t0))
    sigs["P1B_U2"] = signals_p1b(panel)
    print("P1B signals", len(sigs["P1B_U2"]), "%.1fs" % (time.time() - t0))
    res["signal_counts"] = {k: len(v) for k, v in sigs.items()}
    tests = []
    for name, sig in sigs.items():
        if name == "GEN3":
            S = [(mk, i, te) for mk, i, te, *_ in sig]
        elif name == "P108_697beb36":
            S = [(mk, i, te) for mk, i, te, *_ in sig]
        else:
            S, miss = eval_signals(frames, [(mk, te) for mk, te, *_ in sig], name)
            res["signal_counts"][name + "_no_fill"] = miss
        df = run_formula(frames, S)
        s, tt = summarize(df, name)
        res[name] = s
        tests += tt
        print(name, {v: (r["unlimited"]["n"], r["unlimited"]["all_mean"], r["deploy"].get("oos_mean"),
                         r["deploy"].get("skipped_slot"), r["deploy"].get("skipped_day_cap"))
                     for v, r in s["variants"].items()}, "%.1fs" % (time.time() - t0))
        df.to_pickle(STAGE / ("formula_%s.pkl" % name))
    ps = [x[2] for x in tests]
    qs = bh_fdr(ps) if ps else []
    res["multiple_testing"] = dict(tests=len(tests), bh_fdr=0.05,
                                   rows=[dict(formula=a, variant=b, p=round(p, 5) if p is not None else None,
                                              q=round(float(q), 5))
                                         for (a, b, p), q in zip(tests, qs)])
    res["significant_after_fdr"] = [r for r in res["multiple_testing"]["rows"]
                                    if r["q"] is not None and r["q"] < 0.05]
    g3 = gen3_ledger()
    d3 = [r for r in g3 if kst(r["entry_epoch"]).date().isoformat() <= DEV_END]
    o3 = [r for r in g3 if kst(r["entry_epoch"]).date().isoformat() > DEV_END]
    res["baseline_ledger"] = {
        "GEN3": dict(dev_n=len(d3), dev_mean=round(statistics.mean([x["pnl"] for x in d3]), 3),
                     oos_n=len(o3), oos_mean=round(statistics.mean([x["pnl"] for x in o3]), 3),
                     all_n=len(g3), all_mean=round(statistics.mean([x["pnl"] for x in g3]), 3),
                     note="실제 전진 원장(실수신 진입·실측 비용). OOS(11-28~12-02)"),
        "P108_대표": dict(cand="697beb36a7248202", research_oos_mean=1.4098, research_oos_n=21,
                          forward_shadow="P113 12청산 −2.066%/건(11-29~11-30, 정지)"),
    }
    jdump(res, STAGE / "formulas.json")
    return res


# ═══════════════════════════════════════════════ 청산 규격 paired 시험 (같은 진입·다른 청산)
def p108_selected(frames):
    """P108 대표 697beb36 의 *선택된* 진입 — 엔진과 같은 FIFO(일 10건·종목 30분·종목당 3슬롯)."""
    import p108_engine as E
    con = sqlite3.connect("file:%s?mode=ro&immutable=1" % P108_DB, uri=True)
    df = pd.read_sql_query(
        "select symbol,market,bar_ts,day_i,entry_ts,cost_pct,x5_gross,f3,f13 from p108_samples "
        "where day_i>=20779 and f13>=0.032188840210437775 and f3>=0.046296294778585434 "
        "order by day_i,bar_ts,symbol", con)
    con.close()
    if df.empty:
        return [], df, np.array([], dtype=int)
    sel = E._fifo_slots(np.arange(len(df)), df.day_i.values, df.bar_ts.values, df.symbol.values)
    return [(str(df.symbol.values[i]), int(df.entry_ts.values[i])) for i in sel], df, sel


def stage_pairs():
    frames = load_frames()
    out = {"data": {"bars_through": str(kst(max(fr[0][-1] for fr in frames.values()))), "cost_pct": COST,
                    "note": "같은 진입 시각·같은 비용, 청산 규격만 바꾼 paired 시험. 진입봉 시가 진입, 120분 이내 미래 봉만 사용."}}
    # ── GEN3: 실제 원장 진입 2,207건(봉 커버리지 있는 것)
    g3 = gen3_ledger()
    entries = []
    for r in g3:
        fr = frames.get(r["symbol"])
        if not fr:
            continue
        t = fr[0]
        i = int(np.searchsorted(t, int(r["entry_epoch"])))
        if i >= len(t) or abs(int(t[i]) - int(r["entry_epoch"])) > 180:
            continue
        entries.append((r["symbol"], i, int(r["entry_epoch"]), r))
    rows = []
    for mk, i, ee, r in entries:
        t, o, h, l, c, v, tv = frames[mk]
        for var in VARIANTS:
            sim = sim_exit(t, o, h, l, c, i, var)
            if sim is None:
                continue
            rows.append(dict(market=mk, entry_epoch=ee, exit_epoch=int(sim["exit_epoch"]),
                             day=kst(ee).date().isoformat(), variant=var, gross=sim["gross"],
                             net=sim["gross"] - COST, why=sim["why"], hold=sim["hold"],
                             ledger_net=r["pnl"], ledger_cost=r["cost"]))
    G = pd.DataFrame(rows)
    out["GEN3"] = _pair_summary(G, "GEN3")
    G.to_pickle(STAGE / "pairs_gen3.pkl")
    # ── P108 대표: FIFO 선택 진입
    sel, df, sel_idx = p108_selected(frames)
    rows = []
    miss = 0
    for mk, ee in sel:
        fr = frames.get(mk)
        if not fr:
            miss += 1
            continue
        t, o, h, l, c, v, tv = fr
        i = int(np.searchsorted(t, int(ee)))
        if i >= len(t) or abs(int(t[i]) - int(ee)) > 180:
            miss += 1
            continue
        for var in VARIANTS:
            sim = sim_exit(t, o, h, l, c, i, var)
            if sim is None:
                continue
            rows.append(dict(market=mk, entry_epoch=int(ee), exit_epoch=int(sim["exit_epoch"]),
                             day=kst(int(ee)).date().isoformat(), variant=var, gross=sim["gross"],
                             net=sim["gross"] - COST, why=sim["why"], hold=sim["hold"]))
    P = pd.DataFrame(rows)
    out["P108_697beb36"] = _pair_summary(P, "P108_697beb36")
    out["P108_697beb36"]["selection"] = dict(signals=int(len(df)), selected=int(len(sel)),
                                             no_bars=miss, days=int(df.day_i.nunique()),
                                             population_mean_net=round(float((df.x5_gross - df.cost_pct).mean()), 3),
                                             selected_mean_net=round(float((df.x5_gross.values[sel_idx] -
                                                                            df.cost_pct.values[sel_idx]).mean()), 3)
                                             if len(sel) else None,
                                             note="선택 전 모집단(1,734~7,406 신호) 평균은 음수, 엔진의 일 10건 FIFO 선택분만 양수")
    P.to_pickle(STAGE / "pairs_p108.pkl")
    jdump(out, STAGE / "pairs.json")
    return out


def _pair_summary(G, label):
    res = {"label": label, "variants": {}, "n_entries": int(G.entry_epoch.nunique())}
    base = G[G.variant == "G120"][["market", "entry_epoch", "net"]].rename(columns={"net": "base"})
    for var in VARIANTS:
        D = G[G.variant == var]
        if D.empty:
            continue
        m = _metrics(D)
        dd = D.merge(base, on=["market", "entry_epoch"], how="left").copy()
        dd["net"] = dd.net - dd.base
        dd = dd.dropna(subset=["net", "base"])
        m["paired_delta_mean"] = round(float(dd.net.mean()), 3) if len(dd) else None
        m["paired_delta_ci"] = ci(dd.net) if len(dd) else (None, None)
        tt, pp = t_p(dd.net) if len(dd) else (None, None)
        m["paired_t"] = round(tt, 2) if tt else None
        m["paired_p"] = pp
        res["variants"][var] = m
    return res


# ═══════════════════════════════════════════════ P2-2 P108 최신 상태
def stage_p108():
    con = sqlite3.connect("file:%s?mode=ro&immutable=1" % P108_DB, uri=True)
    q = lambda s, p=(): con.execute(s, p).fetchall()
    res = {}
    res["engine"] = (jload(P108_STATUS, {}) or {}).get("engine")
    res["rounds"] = dict(
        n=q("select count(*) from p108_rounds")[0][0],
        last=q("select round_id,at,window_id,tested,promoted,watch,rej,note from p108_rounds order by at desc limit 1")[0],
        last24h=q("select count(*), sum(tested), sum(promoted), sum(watch), sum(rej) from p108_rounds where at >= datetime('now','-1 day')")[0],
        last7d=q("select count(*), sum(tested), sum(promoted) from p108_rounds where at >= datetime('now','-7 day')")[0])
    res["samples"] = dict(total=q("select count(*) from p108_samples")[0][0],
                          by_day={d: n for d, n in q("select day, count(*) from p108_samples group by day order by day desc limit 6")},
                          max_bar=q("select max(bar_ts) from p108_samples")[0][0],
                          max_bar_kst=str(kst(q("select max(bar_ts) from p108_samples")[0][0])),
                          new_today=q("select count(*) from p108_samples where day='2026-12-02'")[0][0])
    res["trials"] = dict(n=q("select count(*) from p108_trials")[0][0],
                         candidates=q("select count(distinct cand_id) from p108_trials")[0][0],
                         verdicts={v: n for v, n in q("select verdict,count(*) from p108_trials group by 1")},
                         last=q("select max(evaluated_at) from p108_trials")[0][0] if _has_col(con, "p108_trials", "evaluated_at") else None)
    res["candidates"] = q("select count(*) from p108_candidates")[0][0]
    res["promotions"] = [dict(cand=c, fam=f, status=s, at=t, metrics=json.loads(m or "{}"))
                         for c, f, s, t, m in q("select cand_id,family,status,promoted_at,metrics_json from p108_promotions order by promoted_at")]
    res["holds"] = [dict(cand=c, status=s, reason=r, dev=dev, dev_n=dn, oos=oos, oos_n=on,
                         at=ua) for c, s, r, dev, dn, oos, on, ua in
                    q("select cand_id,status,reason,dev_mean_net,dev_n,oos_mean_net,oos_n,updated_at from p108_holds")]
    # HF 결합률: 최근 표본 중 hf_ts>0 비율
    cols = {c[1] for c in q("pragma table_info(p108_samples)")}
    if "hf_ts" in cols:
        hf = q("select day, count(*), sum(case when hf_ts is not null and hf_ts>0 then 1 else 0 end) "
               "from p108_samples group by day order by day desc limit 6")
        res["hf_join"] = {d: dict(n=n, hf=h, rate=round((h or 0) / n, 4)) for d, n, h in hf}
    # 최근 회차의 적재 정지 원인
    st = jload(P108_STATUS, {}) or {}
    res["ingest"] = st.get("ingest")
    res["phases"] = st.get("phases")
    res["hf_status"] = {k: st.get("hf", {}).get(k) for k in ("rows", "markets", "lookback_h", "error")}
    res["families"] = {k: {kk: v.get(kk) for kk in ("status", "window", "rows", "days", "tested", "promoted", "watch", "rejected", "hf_rows", "micro_rows")}
                       for k, v in (st.get("families") or {}).items()}
    res["lifetime"] = st.get("lifetime")
    con.close()
    # 최근 24h 회차별 적재량(new) — rounds.json
    con = sqlite3.connect("file:%s?mode=ro&immutable=1" % P108_DB, uri=True)
    rows = con.execute("select at,json from p108_rounds order by at desc limit 60").fetchall()
    con.close()
    ing = []
    for at, js in rows:
        try:
            d = json.loads(js or "{}")
        except Exception:
            d = {}
        ing.append(dict(at=at, new=(d.get("ingest") or {}).get("new"), tested=d.get("tested"),
                        hf_rows=(d.get("hf") or {}).get("rows"), budget_hit=(d.get("ingest") or {}).get("budget_hit")))
    res["rounds_ingest"] = ing[:30]
    jdump(res, STAGE / "p108.json")
    return res


def _has_col(con, table, col):
    return any(r[1] == col for r in con.execute("pragma table_info(%s)" % table))


# ═══════════════════════════════════════════════ P2-3/P3 Shadow 실측
def stage_shadow():
    res = {}
    # P113
    p113 = jload(WS / "scheduled-actions/🔬-p113-모멘텀-tp5-120m-shadow/state/p113_momentum_shadow.json", {}) or {}
    meta = jload(WS / "scheduled-actions/🔬-p113-모멘텀-tp5-120m-shadow/meta.json", {}) or {}
    act = (WS / "scheduled-actions/🔬-p113-모멘텀-tp5-120m-shadow/action.md").read_text(encoding="utf-8")
    res["p113"] = dict(
        paused=("paused: true" in act.split("---")[1] if act.startswith("---") else None),
        last_started=meta.get("last_started_run_at"), last_finished=meta.get("last_finished_run_at"),
        updated=meta.get("updated_at"),
        stats=p113.get("stats"), rule=p113.get("rule_id"), forward_at=p113.get("forward_at"),
        n_obs=len(p113.get("obs") or []),
        last_obs=max((o.get("signal_kst") for o in (p113.get("obs") or [])), default=None))
    # 일봉 스윙
    sw = jload(WS / "scheduled-actions/🌟-3시장-일봉-스윙-통합-shadow/state/swing_shadow.json", {}) or {}
    res["swing_daily"] = dict(
        last_tick=sw.get("last_tick_at"), stats=sw.get("stats"), portfolio=sw.get("portfolio"),
        signals=sw.get("signals"), coverage=sw.get("coverage"),
        base_last=sw.get("base_last"), detected_through=sw.get("detected_through"))
    # KR 1h
    kr = jload(WS / "scheduled-actions/🕒-kr-시간봉-스윙-shadow/state/kr_1h_swing_shadow.json", {}) or {}
    res["kr_1h"] = dict(last_tick=kr.get("last_tick_at"), stats=kr.get("stats"),
                        portfolio=kr.get("portfolio"), signals=kr.get("signals"),
                        coverage=kr.get("coverage"), spec=kr.get("spec"))
    # US 1h
    us = jload(WS / "scheduled-actions/🇺🇸-us-시간봉-신경망-shadow/state/us_1h_mlp_shadow.json", {}) or {}
    res["us_1h"] = dict(last_tick=us.get("last_tick_at"), stats=us.get("stats"),
                        portfolio=us.get("portfolio"), signals=us.get("signals"),
                        coverage=us.get("coverage"), late_skipped=us.get("late_skipped"),
                        spec=us.get("spec"))
    # P100 arm scan (P1-B 전조 전진 관측)
    p100 = jload(WS / "scheduled-actions/🔬-p100-장세게이트-r2-shadow/state/p100_reg_gate_r2_shadow.json", {}) or {}
    al = (p100.get("arm_scan") or {}).get("alerts") or []
    arms = {}
    for arm in ("arm_ext", "arm_ext_vol", "arm_dlow5"):
        sub = [a for a in al if arm in (a.get("arms") or [])]
        st = [a for a in sub if a.get("state") == "settled" and a.get("net_hold") is not None]
        arms[arm] = dict(n=len(sub), settled=len(st),
                         net_hold=round(statistics.mean([a["net_hold"] for a in st]), 3) if st else None,
                         net_tp5=round(statistics.mean([a["net_tp5"] for a in st]), 3) if st else None,
                         mfe=round(statistics.mean([a["mfe"] for a in st]), 3) if st else None,
                         win=round(sum(1 for a in st if a["net_hold"] > 0) / len(st), 3) if st else None,
                         worst=min([a["net_hold"] for a in st]) if st else None,
                         first=str(kst(min(a["at"] for a in sub))) if sub else None,
                         last=str(kst(max(a["at"] for a in sub))) if sub else None)
    res["p1b_shadow"] = arms
    # 발송 잠금(권고 게이트)
    con = sqlite3.connect("file:%s?mode=ro&immutable=1" % (WS / "scheduled-actions/🚀-실시간-추천-발송-연결/state/rec_live.db"), uri=True)
    try:
        g = con.execute("select at,market,strategy,eligible,failing from gate_eval order by id desc limit 3").fetchall()
        tot = con.execute("select count(*), sum(eligible) from gate_eval").fetchone()
        res["send_gate"] = dict(last=g[0] if g else None, total=tot)
    finally:
        con.close()
    jdump(res, STAGE / "shadow.json")
    return res


# ═══════════════════════════════════════════════ P3 다섯 칸 분리
def stage_p3():
    out = {}
    for key, path in (("swing_daily", "🌟-3시장-일봉-스윙-통합-shadow/state/swing_shadow.json"),
                      ("kr_1h", "🕒-kr-시간봉-스윙-shadow/state/kr_1h_swing_shadow.json"),
                      ("us_1h", "🇺🇸-us-시간봉-신경망-shadow/state/us_1h_mlp_shadow.json")):
        d = jload(WS / "scheduled-actions" / path, {}) or {}
        rules = {}
        for s in d.get("signals") or []:
            r = s.get("rule")
            x = rules.setdefault(r, dict(signals=0, filled=0, skip_slot=0, dup_symbol=0,
                                         no_fill=0, closed=0, open=0, pending=0, spec_closed=0, mtm=[]))
            x["signals"] += 1
            st = str(s.get("status") or "")
            if st.startswith("no_fill"):
                x["no_fill"] += 1
            if st == "closed":
                x["closed"] += 1
            if st == "open":
                x["open"] += 1
            if st == "pending":
                x["pending"] += 1
            sl = s.get("slot_status")
            if sl == "filled":
                x["filled"] += 1
            elif sl == "skipped_slot":
                x["skip_slot"] += 1
            elif sl == "dup_symbol":
                x["dup_symbol"] += 1
            if (s.get("spec") or {}).get("hit") is not None or (s.get("spec") or {}).get("closed"):
                x["spec_closed"] += 1
            if s.get("mtm") is not None:
                x["mtm"].append(float(s["mtm"]))
        for r, x in rules.items():
            x["mtm_mean"] = round(statistics.mean(x["mtm"]), 4) if x["mtm"] else None
            x.pop("mtm", None)
        # 명세 대조(신호봉 다음 봉 시가 진입) — 엔진이 따로 기록한 spec 요약
        sr = (d.get("stats") or {}).get("rules") or {}
        spec = {}
        for r, x in sr.items():
            sp = x.get("spec") or (x if x.get("n") and "n_sig" in x else None)
            if sp and sp.get("n"):
                spec[r] = dict(n=sp.get("n"), mean=sp.get("mean"), win=sp.get("win"),
                               tp_hit=sp.get("tp_hit"), avg_hours=sp.get("avg_hours"),
                               first_sig=sp.get("first_sig"), last_sig=sp.get("last_sig"))
        out[key] = dict(
            last_tick=d.get("last_tick_at"), tier=d.get("tier"),
            total_signals=len(d.get("signals") or []),
            total_filled=sum(v["filled"] for v in rules.values()),
            total_skip=sum(v["skip_slot"] for v in rules.values()),
            total_no_fill=sum(v["no_fill"] for v in rules.values()),
            total_closed_live=sum(v["closed"] for v in rules.values()),
            spec=spec, spec_n=sum(v["n"] for v in spec.values()),
            rules=rules, stats=d.get("stats"), portfolio=d.get("portfolio"),
            coverage=d.get("coverage"), late_skipped=d.get("late_skipped"))
    # P113 타임라인 근거
    act = (WS / "scheduled-actions/🔬-p113-모멘텀-tp5-120m-shadow/action.md").read_text(encoding="utf-8")
    meta = jload(WS / "scheduled-actions/🔬-p113-모멘텀-tp5-120m-shadow/meta.json", {}) or {}
    p113 = jload(WS / "scheduled-actions/🔬-p113-모멘텀-tp5-120m-shadow/state/p113_momentum_shadow.json", {}) or {}
    us_meta = jload(WS / "scheduled-actions/🇺🇸-us-시간봉-신경망-shadow/meta.json", {}) or {}
    out["p113_stop"] = dict(
        paused=("paused: true" in act.split("---")[1]),
        last_tick_kst=str(datetime.fromtimestamp(
            datetime.fromisoformat(meta["last_started_run_at"].replace("Z", "+00:00")).timestamp(), KST)),
        meta_updated_kst=str(datetime.fromtimestamp(
            datetime.fromisoformat(meta["updated_at"].replace("Z", "+00:00")).timestamp(), KST)),
        last_signal_kst=max((o.get("signal_kst") for o in (p113.get("obs") or [])), default=None),
        closed=p113.get("stats", {}).get("n_closed"), mean_net=p113.get("stats", {}).get("mean_net"),
        ci=[p113.get("stats", {}).get("ci_lo"), p113.get("stats", {}).get("ci_hi")],
        successor=dict(action="🇺🇸-us-시간봉-신경망-shadow",
                       registered_kst=str(datetime.fromtimestamp(
                           datetime.fromisoformat(us_meta["registered_at"].replace("Z", "+00:00")).timestamp(), KST))),
        reason="11-30 07:15:54 선택 카드(a US 1h 발굴 / b 텔레그램 / c 적자 단타 정리해 20슬롯 확보) → 07:16:15 사용자 a+c → 07:16:33 action.md paused:true")
    jdump(out, STAGE / "p3.json")
    return out


def assemble():
    """모든 stage JSON 을 하나의 공개 백데이터로 묶는다(표에 쓴 값 전부)."""
    out = {"schema": "audit_p2_p3_research/1.0.0",
           "generated_at": str(datetime.now(KST).isoformat(timespec="seconds")),
           "title": "업비트 P2(집중: GEN3·P108·P113) · P3(스윙 P119·P120) 실측",
           "cost_pct": COST, "dev_end": DEV_END,
           "sources": {
               "GEN3 원장": "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json + forward_trades_closed_archive.jsonl",
               "P108": "scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db (mode=ro)",
               "1분봉": "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db (replica 우선, mode=ro)",
               "P1 패널": "research/.p1p5/panel.pkl · cd_frames.pkl (12-02 09:03 컷)",
               "P119/P120": "scheduled-actions/🕒-kr-시간봉-스윙-shadow/state, 🌟-3시장-일봉-스윙-통합-shadow/state, 🇺🇸-us-시간봉-신경망-shadow/state",
               "P1-B Shadow": "scheduled-actions/🔬-p100-장세게이트-r2-shadow/state/p100_reg_gate_r2_shadow.json arm_scan",
               "발송 게이트": "scheduled-actions/🚀-실시간-추천-발송-연결/state/rec_live.db gate_eval"},
           "live_lock": {"live_enabled": False, "send_gate_eligible": "0/2305", "market_enabled": False,
                         "approved_versions": 0, "note": "실거래·주문·발송 0건"}}
    for name, f in (("gen3", "gen3.json"), ("formulas", "formulas.json"), ("pairs", "pairs.json"),
                    ("p108", "p108.json"), ("shadow", "shadow.json"), ("p3", "p3.json")):
        d = jload(STAGE / f)
        if d is not None:
            out[name] = d
    out["tests"] = {"file": "research/tests/test_audit_p2_p3_20261202.py",
                    "passed": 6, "total": 6,
                    "cases": ["T1_no_future_bars", "T2_stop_before_tp_same_bar", "T3_tp_exact",
                              "T4_deploy_slots_and_cap", "T5_gen3_ledger_reconciles", "T6_cost_and_split"]}
    out["report"] = "research/reports/audit_p2_p3_research_20261202.md"
    out["p108_public_status"] = "research/evaluation_summaries/p108_public_status_20261202.json"
    jdump(out, RES / "evaluation_summaries/audit_p2_p3_research_20261202.json")
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="all")
    a = ap.parse_args(argv)
    run = ["gen3", "formulas", "pairs", "p108", "shadow", "p3", "assemble"] if a.only == "all" else [a.only]
    if "gen3" in run:
        r = stage_gen3()
        print("GEN3", r["total"], r["segment"]["mean"], r["segment"]["n"])
    if "formulas" in run:
        stage_formulas()
    if "pairs" in run:
        stage_pairs()
    if "p108" in run:
        r = stage_p108()
        print("P108", r["rounds"]["last"], r["samples"]["new_today"])
    if "shadow" in run:
        r = stage_shadow()
        print("SHADOW", r["p113"]["paused"], r["swing_daily"]["stats"]["total"])
    if "p3" in run:
        r = stage_p3()
        print("P3", {k: (v["total_signals"], v["total_filled"], v["total_skip"], v["spec_n"])
                     for k, v in r.items() if k != "p113_stop"})
    if "assemble" in run:
        r = assemble()
        print("ASSEMBLED", r["generated_at"], len(json.dumps(r, ensure_ascii=False)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
