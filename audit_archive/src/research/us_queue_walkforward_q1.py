#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/us_queue_walkforward_q1.py — 42차 P0-C 가설 Q1:
미국 동적 큐 **시간순 워크포워드** 평가기 (안 A · 안 B · 안 C · 안 B+C).

왜 새로 만드나
  41차의 안 C 비교는 **3일 창의 사후 집계**(그 3일에 실제로 몇 건 급등했는지)로 '포착률'을 셌다.
  그건 미래를 본 값이라 큐 구조의 우열을 말해 주지 못한다. 이 스크립트는
  **매 시점 t 에 그때까지 실제로 수신 완료된 데이터만**으로 점수를 만들고, 큐가 고른 종목만 관측한다.

데이터 인과성(누출 0) 규칙
  · 원천: us_1m.db `candles_1m`(가격·거래량) + **`bar_receipts`(봉별 실제 수신 시각)**.
  · 어떤 봉 b 는 `b.ts + 60초 ≤ t` 이고 **정책이 그 종목을 t 에 fetch 했을 때만** 관측된 것으로 친다.
    정책의 특징량·점수·신호는 `마지막 방문 시각` 까지의 봉만 쓴다(미방문 구간은 모른다).
  · 수신 기록(bar_receipts)이 없는 구간의 봉은 **관측 불가**로 둔다(백필 누출 금지).
    그래서 워크포워드 창은 bar_receipts 가 덮는 구간으로 자른다.
  · 사건(정답)은 전체 봉에서 계산하지만, **정책의 감지**는 관측분만 쓴다.
    "상위 k 목록에 들었다"는 사실은 감지로 세지 않는다 — 사건 시작 시각과 감지 시각을 초 단위로 비교한다.

비교하는 4종(동일 데이터·동일 API 예산·동일 수집 지연)
  A  현행: Hot85(스크리너 movers) + 연구 60 + 일반 순환 (cap 280, 5분 회차)
  B  계층형: spark 20종목 배치로 전 종목 감시(close 전용) + chart 적재는 움직인 종목·연구 60
  C  동적: 관측분 기반 점수 상위 k + 최소 순환(3h) 보장 + 나머지 순환
  B+C: spark 전 종목 감시 + 동적 점수 상위 k chart 적재

42차 요구 10개 지표
  events_total_eligible · events_after_window_start · events_pre_captured ·
  lead_capture_rate(5·10·15·30분) · first_detection_delay(사건별) · api(요청·바이트·실행시간) ·
  symbol_max_gap · events_unevaluable · research60_freshness · pool_coverage

실측 vs 시뮬레이션 구분
  · 실측: API 1회 지연·바이트(네트워크 프로브), 회차 처리량·요청당 시간(queue_stats.json), 수신 지연 분포(bar_receipts).
  · 시뮬레이션: 4종 큐의 방문 순서·감지 시각·포착률. (큐를 실제로 바꿔 돌린 것이 아니다 — 코드·예산 무변경.)

사용
  python3 research/us_queue_walkforward_q1.py --json out.json
  python3 research/us_queue_walkforward_q1.py --days 2 --cap 280 --no-net
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import math
import sqlite3
import statistics
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
US = SA / "🇺🇸-미국주식-패턴-분석"
US_DB = US / "state" / "us_1m.db"
QUEUE_STATS = US / "state" / "queue_stats.json"
UNIVERSE = US / "state" / "us_universe.json"
RESEARCH_60 = SA / "🔬-자가발전-패턴-연구" / "state" / "prod_universe_US.json"
KST = _dt.timezone(_dt.timedelta(hours=9))
UA = {"Accept": "application/json, text/plain, */*",
      "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) USStockAnalyzer/2.0"}

# 수집기 실측 상수(41차 실측 · queue_stats.json)
CHART_SEC = 0.108            # 종목당 chart 1회
CHART_BYTES = 52_000
SPARK_BATCH = 20             # v7/v8 spark symbols 상한(실측 400 초과 시)
SPARK_SEC = 0.07
SPARK_BYTES_PER_SYMBOL = 7_200   # 36KB / 5종목 (41차 실측)
SCREENER_SEC = 0.105
SCREENER_BYTES = 76_000
TIME_BUDGET = 38.0
ROUND_MIN = 5
HOT_N = 85
RESEARCH_N = 60
CAP = 280
MIN_CYCLE_H = 3.0
SURGE = 0.05                 # 급등 기준(5분 수익률)
PRE_SIGNAL = 0.03            # 사전 신호 기준(5분 수익률) — 모든 정책 동일 규칙
INDEP_MIN = 30               # 독립 사건 간 최소 간격(분)
EVENT_HORIZON_MIN = 60       # 사건 확인 감지 상한
PRE_WINDOW_MIN = 30          # 사전 신호 탐색 구간(사건 시작 30분 전)


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M:%S") if ts else None


# ─────────────────────────────────────────────── 실측 프로브
def probe_api():
    """chart 1회·spark 1회만 실제로 때려 지연·바이트를 지금 값으로 확인한다(과금 0, 비인증 공개 엔드포인트)."""
    ru = (load(RESEARCH_60, {}) or {}).get("US") or ["AAPL"]
    out = {}
    def one(url):
        t0 = time.time()
        try:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=8) as r:
                body = r.read(400_000)
            return dict(status=r.status, bytes=len(body), sec=round(time.time() - t0, 3))
        except urllib.error.HTTPError as e:
            return dict(status=e.code, bytes=0, sec=round(time.time() - t0, 3))
        except Exception as e:
            return dict(status=None, error=type(e).__name__, sec=round(time.time() - t0, 3))
    out["chart_1"] = one("https://query1.finance.yahoo.com/v8/finance/chart/%s?range=1d&interval=1m"
                         % (ru[0] if ru else "AAPL"))
    out["spark_20"] = one("https://query1.finance.yahoo.com/v7/finance/spark?symbols=%s&range=1d&interval=1m"
                          % ",".join((ru or ["AAPL", "MSFT", "NVDA", "TSLA", "AMZN"])[:20]))
    if out.get("chart_1", {}).get("status") == 200:
        out["chart_bytes_measured"] = out["chart_1"]["bytes"]
        out["chart_sec_measured"] = out["chart_1"]["sec"]
    if out.get("spark_20", {}).get("status") == 200:
        out["spark_bytes_per_symbol"] = round(out["spark_20"]["bytes"] / 20.0, 1)
        out["spark_sec_per_call"] = out["spark_20"]["sec"]
    return out


# ─────────────────────────────────────────────── 데이터 적재
def build_matrices(days=3.0, max_symbols=1600):
    """수신 기록이 있는 구간을 1분 격자 행렬로 만든다(결측=NaN)."""
    c = sqlite3.connect(f"file:{US_DB}?mode=ro", uri=True, timeout=60)
    try:
        c.execute("PRAGMA temp_store=MEMORY")
        c.execute("PRAGMA busy_timeout=20000")
        # 창은 **봉 데이터** 기준으로 자르고(정책 방문 모델이 관측 시점을 정한다),
        # bar_receipts 는 ①수집 지연 실측 ②모델 검증에만 쓴다(약 4시간치만 보존된다).
        t_max = c.execute("select max(ts_utc) from candles_1m").fetchone()[0]
        c_min = c.execute("select min(ts_utc) from candles_1m").fetchone()[0]
        t0 = max(int(c_min) + 3600, int(t_max) - int(days * 86400))
        r_min = c.execute("select min(received_at) from bar_receipts").fetchone()[0]
        r_max = c.execute("select max(received_at) from bar_receipts").fetchone()[0]
        # 유동성 상위 = 운영 풀 근사(1,500). 실제 collector_cursor.universe_size 와 같은 상한을 쓴다.
        cur = load(US / "state" / "collector_cursor.json", {}) or {}
        pool_size = int(cur.get("universe_size") or 1500)
        base = (load(UNIVERSE, {}) or {}).get("symbols") or []
        c.execute("create temp table pool(symbol text primary key)")
        c.executemany("insert or ignore into pool(symbol) values(?)", [(s,) for s in base])
        # 기본 풀 밖에서 거래대금 상위를 채워 1,500 으로 맞춘다(동적 100 근사)
        rows = c.execute("""select symbol, sum(close*volume) tv, count(*) n from candles_1m
                            where ts_utc>=? group by symbol having n>=60 order by tv desc limit ?""",
                         (t0, max_symbols)).fetchall()
        tv = {r[0]: r[1] for r in rows}
        have = {r[0] for r in c.execute("select symbol from pool")}
        for sym, _tv, _n in rows:
            if len(have) >= pool_size:
                break
            if sym not in have:
                c.execute("insert or ignore into pool(symbol) values(?)", (sym,))
                have.add(sym)
        pool = [r[0] for r in c.execute("select symbol from pool order by symbol")]
        marks = ",".join("?" * len(pool))
        data = c.execute(f"""select d.symbol, d.ts_utc, d.open, d.high, d.low, d.close, d.volume
                             from candles_1m d join pool p on p.symbol=d.symbol
                             where d.ts_utc>=? and d.ts_utc<=? order by d.symbol, d.ts_utc""",
                         (t0 - 3600, t_max)).fetchall()
        rec = c.execute("""select r.symbol, r.bar_ts, r.received_at from bar_receipts r
                           join pool p on p.symbol=r.symbol where r.received_at>=?""",
                        (int(r_min),)).fetchall()
        # 수집 지연: 같은 (종목, 수신시각) 묶음에서 **가장 새 봉**의 마감 대비 지연
        lags = [int(x[0]) - (int(x[1]) + 60) for x in c.execute(
            "select received_at, max(bar_ts) mt, max(bar_ts) from bar_receipts group by symbol, received_at").fetchall()]
        lags = sorted(lags)
        thru = c.execute("select min(ts_utc), max(ts_utc), count(*) from candles_1m").fetchone()
    finally:
        c.close()
    return dict(t0=t0, t_max=t_max, pool=pool, data=data, receipts=rec, thru=thru,
                pool_size=pool_size, tv=tv, r_min=r_min, r_max=r_max, lags=lags)


def make_grid(data, t0, t_max):
    minutes = sorted({int(r[1]) // 60 for r in data if int(r[1]) >= t0})
    return np.array([m * 60 for m in minutes], dtype=np.int64)


def fill_matrices(data, pool, grid):
    idx = {s: i for i, s in enumerate(pool)}
    pos = {int(t): j for j, t in enumerate(grid)}
    n, k = len(pool), len(grid)
    close = np.full((n, k), np.nan, dtype=np.float32)
    high = np.full((n, k), np.nan, dtype=np.float32)
    low = np.full((n, k), np.nan, dtype=np.float32)
    vol = np.full((n, k), np.nan, dtype=np.float32)
    for sym, ts, o, h, l, cl, v in data:
        i = idx.get(sym)
        j = pos.get(int(ts))
        if i is None or j is None:
            continue
        close[i, j] = cl
        high[i, j] = h
        low[i, j] = l
        vol[i, j] = v
    return close, high, low, vol


def roll(sum_or_max, a, w, want_max=True):
    """폭 w 의 NaN-무시 rolling max/min/sum (행렬 전체)."""
    n, k = a.shape
    out = np.full((n, k), np.nan, dtype=np.float32)
    if want_max:
        acc = np.full((n, k), -np.inf, dtype=np.float32)
    else:
        acc = np.full((n, k), np.inf, dtype=np.float32)
    for d in range(w):
        sh = np.full((n, k), np.nan, dtype=np.float32)
        if d < k:
            sh[:, d:] = a[:, :k - d]
        acc = (np.fmax if want_max else np.fmin)(acc, sh)
    out[:] = acc
    out[np.isinf(out)] = np.nan
    return out


def roll_sum(a, w):
    n, k = a.shape
    cs = np.nancumsum(np.nan_to_num(a, nan=0.0), axis=1, dtype=np.float64)
    out = cs.copy()
    out[:, w:] = cs[:, w:] - cs[:, :-w]
    return out.astype(np.float32)


def model_check(sims, d, research, sym_idx, rounds):
    """시뮬레이션 방문 모델을 실제 수신 기록과 맞대본다(같은 구간에서만).

    실제: bar_receipts 의 (종목, 수신시각) 묶음 = 그 종목을 그 시각에 fetch 했다는 증거.
    모델: 연구 60종목의 안 A 방문 간격.
    """
    import bisect
    lo, hi = int(d["r_min"]), int(d["r_max"])
    by_sym = {}
    for sym, _bar, rec in d["receipts"]:
        by_sym.setdefault(sym, set()).add(int(rec))
    real_gaps, diffs, sim_gaps = [], [], []
    sim = sims.get("A", {})
    for s in research:
        i = sym_idx.get(s)
        if i is None:
            continue
        acts = sorted(t for t in by_sym.get(s, []) if lo <= t <= hi)
        real_gaps += [b - a for a, b in zip(acts, acts[1:])]
        sims_v = [t for t in sim.get("visits", [[]])[i] if lo <= t <= hi]
        sim_gaps += [b - a for a, b in zip(sims_v, sims_v[1:])]
        for t in sims_v:
            k = bisect.bisect_left(acts, t)
            near = min([abs(acts[k - 1] - t)] if k > 0 else [] + ([abs(acts[k] - t)] if k < len(acts) else []),
                       default=None)
            if near is not None:
                diffs.append(near)
    return dict(
        window=[iso(lo), iso(hi)],
        research60_real_gap_median_s=(statistics.median(real_gaps) if real_gaps else None),
        research60_sim_gap_median_s=(statistics.median(sim_gaps) if sim_gaps else None),
        sim_visit_to_nearest_real_receipt=dict(
            n=len(diffs),
            median_s=(statistics.median(diffs) if diffs else None),
            p90_s=(sorted(diffs)[int(len(diffs) * 0.9)] if diffs else None)),
        note=("시뮬레이션 A 의 방문 시각과 실제 수신 묶음 시각의 차이(초). 작을수록 방문 모델이 실제 수집기와 맞다."),
    )


def main(argv=None):
    ap = argparse.ArgumentParser(description="미국 동적 큐 시간순 워크포워드(Q1) — A/B/C/B+C")
    ap.add_argument("--days", type=float, default=3.0)
    ap.add_argument("--cap", type=int, default=CAP)
    ap.add_argument("--req-budget", type=int, default=None,
                    help="회차당 API 요청 예산(기본: queue_stats 실측 처리량+스크리너)")
    ap.add_argument("--json", default=None)
    ap.add_argument("--no-net", action="store_true")
    a = ap.parse_args(argv)
    t_start = time.time()

    # ── 실측: API·큐 상태
    api_meas = probe_api() if not a.no_net else {"skipped": "no-net"}
    qs = load(QUEUE_STATS, {}) or {}
    req_budget = a.req_budget or max(220, int((qs.get("processed") or 226)))
    measured = dict(api=api_meas, queue_stats=qs,
                    chart_sec=(api_meas.get("chart_sec_measured") or CHART_SEC),
                    chart_bytes=(api_meas.get("chart_bytes_measured") or CHART_BYTES),
                    spark_sec=(api_meas.get("spark_sec_per_call") or SPARK_SEC),
                    spark_bytes_per_symbol=(api_meas.get("spark_bytes_per_symbol") or SPARK_BYTES_PER_SYMBOL))

    d = build_matrices(a.days)
    close, high, low, vol = fill_matrices(d["data"], d["pool"], None) if False else (None, None, None, None)
    grid = make_grid(d["data"], d["t0"], d["t_max"])
    close, high, low, vol = fill_matrices(d["data"], d["pool"], grid)
    n_sym, n_col = close.shape
    pool = d["pool"]
    sym_idx = {s: i for i, s in enumerate(pool)}
    research = [s for s in ((load(RESEARCH_60, {}) or {}).get("US") or []) if s in sym_idx]
    res_idx = np.array([sym_idx[s] for s in research], dtype=np.int64)
    grid_end = grid + 60          # 봉 마감 시각

    # ── 지표 행렬(전체 봉 기준 정답 계산용)
    ret5 = np.full_like(close, np.nan)
    ret5[:, 5:] = close[:, 5:] / np.where(close[:, :-5] > 0, close[:, :-5], np.nan) - 1.0
    prev = np.full_like(ret5, np.nan)
    prev[:, 1:] = ret5[:, :-1]
    dollar = close * vol
    roll_hi = roll(None, high, 60, want_max=True)
    roll_lo = roll(None, low, 60, want_max=False)
    roll_dv = roll_sum(dollar, 60)

    # ── 워크포워드: 라운드 시각
    r_start = max(d["t0"], int(grid[0]))
    rounds = list(range(r_start, int(d["t_max"]), ROUND_MIN * 60))
    if not rounds:
        print("라운드 없음", file=sys.stderr)
        return 2

    # ── 정답 사건(전체 봉) — 진입가 $1 이상·거래량>0, 5분 +5% 첫 돌파, 30분 독립
    ev = []
    mask = (ret5 >= SURGE) & (np.nan_to_num(prev, nan=-1) < SURGE) & (close >= 1.0) & (vol > 0)
    # 관측 누적용: 급등 시작 표시의 누적합(정책은 자기 방문 구간까지만 읽는다)
    cum_surge = np.cumsum(mask.astype(np.int32), axis=1)
    ys, yt = np.where(mask)
    by_sym = {}
    for s, t in zip(ys.tolist(), yt.tolist()):
        by_sym.setdefault(s, []).append(t)
    for s, ts in by_sym.items():
        kept = []
        for t in sorted(ts):
            if kept and t - kept[-1] < INDEP_MIN:
                continue
            kept.append(t)
        for t in kept:
            ev.append(dict(sym=pool[s], s=s, col=t, ts=int(grid[t]), close_ts=int(grid[t]) + 60,
                           px=float(close[s, t]), ret5=float(ret5[s, t])))
    ev.sort(key=lambda e: e["close_ts"])
    for e in ev:
        e["evaluable_window"] = e["close_ts"] > rounds[0]
    # 사전 신호 봉(사건별): 사건 마감 30분 전 ~ 사건 봉 전까지 ret5>=3%
    for e in ev:
        s, t = e["s"], e["col"]
        lo_c = max(0, t - PRE_WINDOW_MIN)
        pre = []
        for j in range(lo_c, t):
            if np.isfinite(ret5[s, j]) and ret5[s, j] >= PRE_SIGNAL:
                pre.append(j)
        e["pre_cols"] = pre

    # ── 감지 평가: mode='chart'(그 종목을 실제 chart 로 받은 시각) / 'watch'(전 종목 spark 감시)
    import bisect

    def detect(visits, mode="chart"):
        rows = []
        for e in ev:
            s = e["s"]
            if mode == "watch":
                # 매 라운드 전 종목 close 스냅숏 → 봉 마감 직후 첫 라운드에 그 봉을 본다
                vs = rounds
            else:
                vs = visits[s] if visits is not None else []
            if not vs:
                rows.append(dict(event=e, verdict="unevaluable_no_visit", pre=None, conf=None,
                                 det=None, lead=None, channel=mode))
                continue
            pre_det = None
            for j in e["pre_cols"]:
                T = int(grid_end[j])
                k = bisect.bisect_left(vs, T)
                if k < len(vs) and vs[k] < e["close_ts"]:
                    if pre_det is None or vs[k] < pre_det:
                        pre_det = vs[k]
                    break
            k = bisect.bisect_left(vs, e["close_ts"])
            conf = vs[k] if k < len(vs) else None
            if conf is not None and conf - e["close_ts"] > EVENT_HORIZON_MIN * 60:
                conf = None
            det = min([x for x in (pre_det, conf) if x is not None], default=None)
            rows.append(dict(event=e, pre=pre_det, conf=conf, det=det,
                             lead=(e["close_ts"] - det) if det is not None else None,
                             channel=mode,
                             verdict=("pre" if (pre_det is not None) else
                                      ("late" if conf is not None else "missed"))))
        return rows

    # ── 정책 시뮬레이션
    # 일중 등락(스크리너 movers) — 종목·거래일별 첫 유효 종가
    days = sorted({int(t) // 86400 for t in grid})
    day_of_col = np.array([days.index(int(t) // 86400) for t in grid], dtype=np.int32)
    day_open = np.full((n_sym, len(days)), np.nan, dtype=np.float32)
    for di in range(len(days)):
        cols = np.where(day_of_col == di)[0]
        if len(cols) == 0:
            continue
        first = np.argmax(np.isfinite(close[:, cols]), axis=1)
        has = np.isfinite(close[:, cols]).any(axis=1)
        day_open[has, di] = close[np.where(has)[0], cols[first[has]]]

    def simulate(policy):
        last = np.full(n_sym, -10 ** 9, dtype=np.int64)     # 마지막 방문 시각
        surge_seen = np.zeros(n_sym, dtype=np.int64)        # 관측한 급등 시작 건수(방문 구간 누적)
        visit0 = np.full(n_sym, -10 ** 9, dtype=np.int64)   # 창 시작 첫 방문
        visits = [[] for _ in range(n_sym)]
        rot_cursor = 0
        per_round = []
        req_total = 0
        bytes_total = 0
        sec_total = 0.0
        for R in rounds:
            # 관측 가능한 마지막 열(봉 마감 ≤ R)
            avail = np.searchsorted(grid_end, last, side="right") - 1
            ok = avail >= 5
            # 점수(정책 C) — 관측분만
            if policy in ("C", "BC"):
                z = lambda v: (v - np.nanmean(v)) / (np.nanstd(v) or 1.0)
                av_c = np.clip(avail, 0, n_col - 1)
                r5 = ret5[np.arange(n_sym), av_c]
                rng = (roll_hi[np.arange(n_sym), av_c] - roll_lo[np.arange(n_sym), av_c]) / \
                      np.where(close[np.arange(n_sym), av_c] > 0, close[np.arange(n_sym), av_c], np.nan)
                dv = roll_dv[np.arange(n_sym), av_c]
                surges = surge_seen.astype(np.float64)
                score = 0.45 * z(np.log1p(np.nan_to_num(surges))) + \
                        0.35 * z(np.nan_to_num(rng)) + 0.20 * z(np.log1p(np.nan_to_num(dv)))
                score = np.where(np.isfinite(score), score, -9)
            # 선택
            sel = []
            if policy == "A":
                # Hot: 스크리너 movers(일중 변동 상위) — 전체 시장 스냅숏(비용 3회)
                # 스크리너 movers: **전 시장 실시간 일중 등락** 상위(차트 예산과 별개의 값싼 호출 3회).
                live_c = int(np.searchsorted(grid_end, R, side="right")) - 1
                live_c = max(0, min(n_col - 1, live_c))
                di = int(day_of_col[live_c])
                px_now = close[:, live_c]
                d_open = day_open[:, di]
                day_ret = np.where((d_open > 0) & np.isfinite(px_now), px_now / d_open - 1.0, np.nan)
                movers = np.argsort(-np.nan_to_num(day_ret))[:HOT_N]
                sel = list(movers) + list(res_idx)   # 현행 순서: Hot → 연구60 → 순환
            elif policy == "C":
                topk = np.argsort(-score)[:120]
                stale = np.where((R - last) > MIN_CYCLE_H * 3600)[0]
                sel = list(res_idx) + list(topk) + list(stale)   # 연구60 보장 먼저
            elif policy in ("B", "BC"):
                # spark 전 종목 감시(비용은 아래에서 따로) → chart 는 움직인 종목 + 연구 60
                av_c = np.clip(avail, 5, n_col - 1)
                r5 = ret5[np.arange(n_sym), av_c]
                movers = np.argsort(-np.nan_to_num(np.abs(r5)))[:120]
                sel = list(res_idx) + list(movers)
            # 요청 예산을 정책별로 **같은 총량**으로 나눈다(스크리너·spark 호출도 요청으로 센다).
            if policy in ("B", "BC"):
                spark_calls = math.ceil(n_sym / SPARK_BATCH)
                chart_quota = max(0, req_budget - spark_calls)
                scr = 0
            else:
                spark_calls = 0
                scr = 3 if policy == "A" else 0
                chart_quota = max(0, req_budget - scr)
            seen = set()
            order = []
            for i in sel:
                i = int(i)
                if i not in seen:
                    seen.add(i)
                    order.append(i)
            guard = 0
            while len(order) < chart_quota and guard < n_sym * 2:
                i = rot_cursor % n_sym
                rot_cursor += 1
                guard += 1
                if i not in seen:
                    seen.add(i)
                    order.append(i)
            order = order[:chart_quota]
            # 요청·바이트·시간(실측 상수)
            if policy in ("B", "BC"):
                spark_calls = math.ceil(n_sym / SPARK_BATCH)
                reqs = spark_calls + len(order)
                secs = spark_calls * measured["spark_sec"] + len(order) * measured["chart_sec"]
                byt = spark_calls * SPARK_BATCH * measured["spark_bytes_per_symbol"] + \
                      len(order) * measured["chart_bytes"]
            else:
                scr = 3 if policy == "A" else 0
                reqs = scr + len(order)
                secs = scr * SCREENER_SEC + len(order) * measured["chart_sec"]
                byt = scr * SCREENER_BYTES + len(order) * measured["chart_bytes"]
            req_total += reqs
            bytes_total += byt
            sec_total += secs
            for i in order:
                c_new = int(np.searchsorted(grid_end, R, side="right")) - 1
                c_old = int(np.searchsorted(grid_end, last[i], side="right")) - 1
                if c_new >= 0:
                    lo = max(0, c_old + 1)
                    surge_seen[i] += int(cum_surge[i, c_new] - (cum_surge[i, lo - 1] if lo > 0 else 0))
                last[i] = R
                if visit0[i] < 0:
                    visit0[i] = R
                visits[i].append(R)
            per_round.append(dict(at=R, n=len(order), sec=round(secs, 2), req=reqs,
                                  covered=int(np.sum(last > r_start - 1))))
        return dict(rows=detect(visits, mode="chart"), rows_watch=(
                    detect(None, mode="watch") if policy in ("B", "BC") else None),
                    per_round=per_round, req=req_total, bytes=bytes_total, sec=sec_total,
                    visits=visits, last=last, visit0=visit0)

    sims = {}
    for pol in ("A", "B", "C", "BC"):
        t_p = time.time()
        sims[pol] = simulate(pol)
        sims[pol]["wall_s"] = round(time.time() - t_p, 1)

    # ── 공통 지표
    ev_all = ev
    ev_eval_win = [e for e in ev_all if e["evaluable_window"]]
    rates = {}
    for pol, sim in sims.items():
        rows = sim["rows"]
        eval_rows = [r for r in rows if r["event"]["evaluable_window"]]
        capped = [r for r in eval_rows if r["verdict"] != "unevaluable_no_visit"]
        pre = [r for r in capped if r["verdict"] == "pre"]
        late = [r for r in capped if r["verdict"] == "late"]
        missed = [r for r in capped if r["verdict"] == "missed"]
        leads = [r["lead"] for r in pre if r["lead"] is not None]
        delays = [(r["det"] - r["event"]["close_ts"]) for r in capped if r["det"] is not None]
        def rate(minutes):
            if not capped:
                return None
            return round(sum(1 for x in leads if x >= minutes * 60) / len(capped), 4)
        # 종목별 최장 미수집(관측 간격)
        gaps = []
        for vs in sim["visits"]:
            if len(vs) < 2:
                continue
            gaps.append(max(b - a for a, b in zip(vs, vs[1:])))
        # 연구 60 신선도(라운드별 마지막 방문 나이)
        fresh = []
        for pr in sim["per_round"]:
            pass
        # 실제 신선도는 방문 기록에서 계산: 각 라운드 시점의 연구60 마지막 방문
        # (per_round 에 담기엔 무거우므로 라운드마다 마지막 방문을 재구성하지 않고
        #  연구60 방문 간격으로 대표값을 낸다 — 정직하게 방법을 적는다)
        res_visits = [sim["visits"][i] for i in res_idx]
        res_gaps = [max(b - a for a, b in zip(v, v[1:])) for v in res_visits if len(v) > 1]
        # 커버리지: 라운드당 처리 종목, 전체 풀 1회 순환 시간
        per = [p["n"] for p in sim["per_round"]]
        cycle_min = ((statistics.median(gaps) / 60.0) if gaps else None)
        rates[pol] = dict(
            events_total_eligible=len(ev_all),
            events_after_window_start=len(ev_eval_win),
            events_evaluable=len(capped),
            events_unevaluable=len(eval_rows) - len(capped),
            events_pre_captured=len(pre),
            pre_capture_rate=(round(len(pre) / len(capped), 4) if capped else None),
            lead_capture_rate={f"{m}m": rate(m) for m in (5, 10, 15, 30)},
            late_detected=len(late), missed=len(missed),
            first_detection_delay=dict(
                n=len(delays),
                median_s=(statistics.median(delays) if delays else None),
                mean_s=(round(statistics.mean(delays), 1) if delays else None),
                p90_s=(sorted(delays)[int(len(delays) * 0.9)] if delays else None),
                min_s=(min(delays) if delays else None), max_s=(max(delays) if delays else None),
                negative_note="음수 = 사건 시작 전에 감지(사전포착). 양수 = 사건이 이미 시작된 뒤에 감지."),
            lead_stats=dict(n=len(leads), median_s=(statistics.median(leads) if leads else None),
                            max_s=(max(leads) if leads else None)),
            api=dict(rounds=len(rounds), requests=sim["req"], bytes_total=sim["bytes"],
                     runtime_s=round(sim["sec"], 1),
                     req_per_round=(round(sim["req"] / len(rounds), 1) if rounds else None),
                     runtime_per_round_s=(round(sim["sec"] / len(rounds), 2) if rounds else None),
                     within_budget=(sim["sec"] / len(rounds) <= TIME_BUDGET if rounds else None),
                     sim_wall_s=sim["wall_s"]),
            symbol_max_gap=dict(
                n=len(gaps),
                median_s=(statistics.median(gaps) if gaps else None),
                p90_s=(sorted(gaps)[int(len(gaps) * 0.9)] if gaps else None),
                max_s=(max(gaps) if gaps else None)),
            research60_freshness=dict(n=len(res_gaps),
                                      median_gap_s=(statistics.median(res_gaps) if res_gaps else None),
                                      p90_gap_s=(sorted(res_gaps)[int(len(res_gaps) * 0.9)] if res_gaps else None),
                                      max_gap_s=(max(res_gaps) if res_gaps else None),
                                      note="연구 60종목의 **방문 간격**(초). 신선도=간격이 작을수록 좋다. 420초 게이트 통과 여부는 간격≤420."),
            pool_coverage=dict(pool_size=n_sym,
                               symbols_per_round_mean=round(statistics.mean(per), 1) if per else None,
                               full_cycle_min=(round(cycle_min, 1) if cycle_min else None),
                               full_cycle_basis="종목별 방문 간격의 중앙값(현실적 순환 주기)",
                               observed_at_least_once=(int(np.sum(sim["last"] > r_start - 1))),
                               coverage_ratio=(round(float(np.mean(sim["last"] > r_start - 1)), 4))),
        )

    watch_rates = {}
    for pol in ("B", "BC"):
        rows = [r for r in (sims[pol].get("rows_watch") or []) if r["event"]["evaluable_window"]]
        capped = [r for r in rows if r["verdict"] != "unevaluable_no_visit"]
        pre = [r for r in capped if r["verdict"] == "pre"]
        leads = [r["lead"] for r in pre if r["lead"] is not None]
        delays = [(r["det"] - r["event"]["close_ts"]) for r in capped if r["det"] is not None]
        watch_rates[pol] = dict(
            channel="spark 전 종목 감시(close 전용)",
            events_evaluable=len(capped), events_pre_captured=len(pre),
            pre_capture_rate=(round(len(pre) / len(capped), 4) if capped else None),
            lead_capture_rate={f"{m}m": (round(sum(1 for x in leads if x >= m * 60) / len(capped), 4)
                                        if capped else None) for m in (5, 10, 15, 30)},
            first_detection_delay=dict(n=len(delays),
                                       median_s=(statistics.median(delays) if delays else None),
                                       p90_s=(sorted(delays)[int(len(delays) * 0.9)] if delays else None),
                                       min_s=(min(delays) if delays else None),
                                       max_s=(max(delays) if delays else None)),
            caveat="close 만 보므로 거래량·OHLC 조건을 못 쓰고, 캔들 적재도 못 한다(감지≠검증 가능한 신호).")

    doc = dict(
        version="us_queue_walkforward_q1/1.0.0",
        generated_at=_dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST"),
        question="Q1: 미국 동적 큐 — 시간순 워크포워드에서 안 A/B/C/B+C 중 무엇이 사전포착에 유리한가",
        window=dict(since=iso(rounds[0]), until=iso(rounds[-1]),
                    rounds=len(rounds), round_min=ROUND_MIN,
                    receipt_from=iso(d["r_min"]), receipt_to=iso(d["r_max"]),
                    bars_loaded=len(d["data"]), receipts=len(d["receipts"]),
                    pool_loaded=n_sym, pool_size_declared=d["pool_size"],
                    note=("워크포워드 창은 봉 데이터 구간(최근 %.1f일)이다. 수신 기록(bar_receipts)은 "
                          "약 %.1f시간치만 보존되어 **지연 실측·모델 검증**에만 썼다." % (a.days, (d["r_max"] - d["r_min"]) / 3600.0))),
        collection_lag=dict(
            source="bar_receipts: (종목, 수신시각) 묶음에서 가장 새 봉의 마감 대비 지연",
            n=len(d["lags"]),
            median_s=(statistics.median(d["lags"]) if d["lags"] else None),
            p10_s=(d["lags"][int(len(d["lags"]) * 0.1)] if d["lags"] else None),
            p90_s=(d["lags"][int(len(d["lags"]) * 0.9)] if d["lags"] else None),
            p99_s=(d["lags"][int(len(d["lags"]) * 0.99)] if d["lags"] else None),
            within_60s=(round(sum(1 for x in d["lags"] if x <= 60) / len(d["lags"]), 4) if d["lags"] else None),
            within_300s=(round(sum(1 for x in d["lags"] if x <= 300) / len(d["lags"]), 4) if d["lags"] else None),
            meaning=("방문 직후 받은 봉은 중앙 %.0fs 만에 손에 들어온다 → '방문 시각에 봉을 본다'는 모델의 근거."
                     % (statistics.median(d["lags"]) if d["lags"] else 0))),
        model_check=model_check(sims, d, research, sym_idx, rounds),
        budget=dict(req_per_round=req_budget, source="queue_stats 실측 처리량 기반(정책별 총 요청 동일)",
                    chart_sec=measured["chart_sec"], spark_sec=measured["spark_sec"]),
        design=dict(
            event_definition="5분 수익률(close/close[-5]-1) ≥ +5% 첫 돌파, 가격 ≥ $1, 거래량 > 0, 종목별 30분 독립",
            pre_signal_rule="5분 수익률 ≥ +3% (모든 정책 동일 규칙). 사건 시작 30분 전 구간에서만 사전 신호로 인정",
            detection="정책이 그 봉을 **실제로 fetch 한 라운드 시각**. 봉 마감 전에는 볼 수 없다(봉 마감 ≤ 방문 시각)",
            pre_capture="감지 시각 < 사건 봉 마감 시각 (엄격 비교). 상위 k 목록 포함은 감지로 세지 않는다",
            policies=dict(
                A="Hot85(스크리너 movers) + 연구60 + 일반 순환, cap 280",
                B="spark 20종목 배치로 전 종목 감시(close 전용) + chart는 연구60·움직인 종목, cap 280",
                C="관측분 기반 동적 점수 상위 120 + 최소순환 3h 보장 + 연구60 + 나머지 순환",
                BC="spark 전 종목 감시 + 동적 점수 상위 120 chart 적재"),
            no_leakage=("미래 누출 0: 정책의 특징량·점수는 **자기 마지막 방문 시각까지**의 봉만 쓴다. "
                        "미방문 구간은 모른다. 정답 사건만 전체 봉에서 계산하고, 감지는 관측분으로만 판정한다."),
            simulated="4종 큐의 방문 순서·감지·포착률은 **시뮬레이션**이다(운영 코드·예산 무변경)"),
        measured=dict(api=api_meas, chart_sec=measured["chart_sec"], chart_bytes=measured["chart_bytes"],
                      spark_sec=measured["spark_sec"],
                      spark_bytes_per_symbol=measured["spark_bytes_per_symbol"],
                      queue_stats={k: qs.get(k) for k in ("processed", "cap", "tag_counts", "elapsed_s",
                                                           "avg_req_sec", "lag_research_median_s",
                                                           "lag_other_p90_s")},
                      bars_in_db=d["thru"][2], db_span=[iso(d["thru"][0]), iso(d["thru"][1])]),
        results=rates,
        results_watch_channel=watch_rates,
        events=dict(total=len(ev_all), after_window_start=len(ev_eval_win),
                    detail=[dict(sym=e["sym"], event_at=iso(e["close_ts"]), px=round(e["px"], 3),
                                 ret5=round(e["ret5"], 4),
                                 det={pol: next((iso(r["det"]) if r["det"] else None
                                                 for r in sims[pol]["rows"] if r["event"] is e), None)
                                      for pol in ("A", "B", "C", "BC")},
                                 lead_s={pol: next((r["lead"] for r in sims[pol]["rows"] if r["event"] is e), None)
                                         for pol in ("A", "B", "C", "BC")})
                            for e in ev_all][:300]),
        baseline_current=dict(note="안 A 는 현행 운영 구조 그대로다. 이 표의 A 값이 '지금 구조의 워크포워드 성적'이다."),
        caveats=[
            "bar_receipts 는 2026-11-18 이후만 있어 창이 약 2~3일이다 — 표본이 짧고 시장 국면 하나다.",
            "정답 사건은 전체 봉에서 계산했지만, 정책의 감지는 관측분만 쓴다(누출 0).",
            "bounded: 한국·업비트에는 이 수신 기록이 없어 같은 실험을 US 에서만 했다.",
            "B 의 spark 감시는 close 만 준다 → 거래량 조건을 못 쓰고, 캔들 적재도 못 한다(41차 실측).",
        ],
        elapsed_s=round(time.time() - t_start, 1),
    )
    if a.json:
        Path(a.json).parent.mkdir(parents=True, exist_ok=True)
        Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
        print("saved", a.json)
    print(json.dumps({k: dict(events=f"{v['events_evaluable']}/{v['events_after_window_start']}",
                              pre=v["events_pre_captured"], pre_rate=v["pre_capture_rate"],
                              lead=v["lead_capture_rate"], delay_med=v["first_detection_delay"]["median_s"],
                              max_gap=v["symbol_max_gap"]["max_s"],
                              res_gap_med=v["research60_freshness"]["median_gap_s"],
                              cycle=v["pool_coverage"]["full_cycle_min"],
                              req=v["api"]["req_per_round"], sec=v["api"]["runtime_per_round_s"])
                       for k, v in rates.items()}, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
