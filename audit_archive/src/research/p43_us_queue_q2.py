#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p43_us_queue_q2.py — 43차 P0-C(9항목) + P0-D(결합안 D = A+Spark) 격리 시뮬레이션.

`us_queue_walkforward_q1.py`(42차)의 데이터 인과성 규칙·행렬·모델검증을 **그대로 재사용**하고,
그 위에 43차 요구를 얹는다. 운영 코드·예산·Hot 상한은 **건드리지 않는다**(측정·시뮬레이션만).

P0-C 9항목
  1) A Hot85 — movers "당시" 이용 가능성(사용한 봉의 마감 ≤ 회차 시각, 유효 종목 수, 연구60 중복)
  2) C 동적 점수 — 과거 방문 관측만(미방문 종목에 점수를 주던 누출을 수정하고 위반 0 확인)
  3) B Spark — close·시각만 준다는 사실을 실제 응답 필드로 확인
  4) 방문 vs 최초수신 차이 — 사건별 표(시뮬 방문 시각 vs bar_receipts 최초 수신 시각)
  5) 44사건 A vs C 대응 비교 + C만 잡은 사건의 사건ID·시각
  6) B watch 23건을 감시후보로 분리(차트 검증과 섞지 않음)
  7) 거짓경보 수·정밀도(차트 채널 / watch 채널)
  8) 진입가·비용·슬리피지 경제성(실제 forward 원장 33건 실측 + 수수료 0.2%)
  9) 정책별 동일 요청수·API 시간·전송량·최대 실행시간 검증

P0-D 비교(동일 총 요청수 220/회차)
  A  Hot85 + 연구60 + 순환                      (현행 기준선)
  B  spark 전종목 감시 + chart 제한
  C  동적 점수 상위120 + 최소순환
  D85 A + spark 전종목, Hot85  → chart 142 < A핵심 145 (A핵심조차 유지 불가)
  D70 A + spark 전종목, Hot70(운영 HOT_MAX) → chart 142 = 70+60+12(순환)
  D70b A + spark 격회(Hot70) → 평균 chart 179 = 70+60+49(순환)

사용
  python3 research/p43_us_queue_q2.py --json out.json
  python3 research/p43_us_queue_q2.py --days 0.5 --json /tmp/quick.json   # 빠른 점검
"""
from __future__ import annotations

import argparse
import bisect
import datetime as _dt
import json
import math
import statistics
import sys
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import us_queue_walkforward_q1 as q1  # noqa: E402

WS = q1.WS
KST = q1.KST
CHART_SEC, CHART_BYTES = q1.CHART_SEC, q1.CHART_BYTES
SPARK_BATCH = q1.SPARK_BATCH
SPARK_SEC, SPARK_BYTES_PER_SYMBOL = q1.SPARK_SEC, q1.SPARK_BYTES_PER_SYMBOL
SCREENER_SEC, SCREENER_BYTES = q1.SCREENER_SEC, q1.SCREENER_BYTES
TIME_BUDGET = q1.TIME_BUDGET
ROUND_MIN = q1.ROUND_MIN
RESEARCH_N = q1.RESEARCH_N
SURGE, PRE_SIGNAL = q1.SURGE, q1.PRE_SIGNAL
INDEP_MIN, EVENT_HORIZON_MIN, PRE_WINDOW_MIN = q1.INDEP_MIN, q1.EVENT_HORIZON_MIN, q1.PRE_WINDOW_MIN
FWD_LEDGER_DIR = q1.SA / "🇺🇸-미국주식-패턴-분석" / "state"


def ev_ledger_economics():
    """실측 경제성: 실제 전진 원장(청산 완료)의 신호봉 종가 → 진입가 슬리피지·지연·수수료."""
    rows = []
    for f in ("forward_trades_gen16.json", "forward_trades_wave.json"):
        d = q1.load(FWD_LEDGER_DIR / f, {}) or {}
        rows += [t for t in (d.get("closed") or []) if t.get("entry_price") and t.get("signal_bar_close")]
    if not rows:
        return dict(available=False)
    slip = [(t["entry_price"] / t["signal_bar_close"] - 1) * 100 for t in rows]
    slip_net = [((t.get("net_entry_price") or t["entry_price"]) / t["signal_bar_close"] - 1) * 100 for t in rows]
    delays = [t.get("entry_delay_sec") or 0 for t in rows]
    recv = [t.get("recv_lag_sec") or 0 for t in rows]
    cost = [t.get("roundtrip_cost_pct") or 0 for t in rows]
    pnl = [t.get("pnl_pct") for t in rows if t.get("pnl_pct") is not None]
    return dict(available=True, n=len(rows),
                gross_slippage_pct=dict(median=round(statistics.median(slip), 4),
                                        mean=round(statistics.mean(slip), 4),
                                        p90=round(sorted(slip)[int(len(slip) * 0.9)], 4),
                                        min=round(min(slip), 4), max=round(max(slip), 4)),
                net_slippage_pct=dict(median=round(statistics.median(slip_net), 4),
                                      mean=round(statistics.mean(slip_net), 4)),
                entry_delay_s=dict(median=statistics.median(delays), p90=sorted(delays)[int(len(delays) * 0.9)]),
                recv_lag_s=dict(median=statistics.median(recv)),
                roundtrip_cost_pct=dict(median=round(statistics.median(cost), 4)),
                realized_pnl_pct=dict(n=len(pnl), mean=(round(statistics.mean(pnl), 4) if pnl else None),
                                      median=(round(statistics.median(pnl), 4) if pnl else None)),
                source="forward_trades_gen16.json + forward_trades_wave.json (청산 완료)",
                caveat=("실제 체결 원장의 신호봉 종가 대비 진입가 차이다. 슬리피지는 방향이 양(+)이면 불리, "
                        "음(−)이면 유리하게 체결된 것이다. 수수료는 원장 roundtrip_cost_pct(0.2%)를 쓴다."))


def spark_fields_probe():
    """spark 응답이 실제로 어떤 필드를 주는지(close·시각만인지) 확인."""
    ru = (q1.load(q1.RESEARCH_60, {}) or {}).get("US") or ["AAPL", "MSFT", "NVDA", "TSLA", "AMZN"]
    url = ("https://query1.finance.yahoo.com/v7/finance/spark?symbols=%s&range=1d&interval=1m"
           % ",".join(ru[:5]))
    try:
        import urllib.request
        req = urllib.request.Request(url, headers=q1.UA)
        with urllib.request.urlopen(req, timeout=8) as r:
            body = r.read(400_000)
        d = json.loads(body.decode("utf-8", "replace"))
        res = ((d.get("spark") or {}).get("result") or [])
        keys, sample = [], {}
        if res:
            keys = sorted(res[0].keys())
            sample = {k: res[0].get(k) for k in ("symbol",)}
            r0 = (res[0].get("response") or [{}])[0]
            sample["response_keys"] = sorted(r0.keys())
            meta = r0.get("meta") or {}
            sample["meta_keys"] = sorted(meta.keys())[:40]
            sample["has_daily_volume_field"] = "regularMarketVolume" in meta
            sample["has_daily_high_low"] = ("regularMarketDayHigh" in meta and "regularMarketDayLow" in meta)
            sample["timestamp_present"] = bool(r0.get("timestamp"))
            sample["close_present"] = bool(r0.get("close"))
            sample["per_bar_keys"] = sorted(r0.keys())
            sample["per_bar_volume_present"] = any("volume" in str(k).lower() for k in r0.keys())
            ind = r0.get("indicators") or {}
            q = (ind.get("quote") or [{}])[0] if isinstance(ind, dict) else {}
            sample["indicators_keys"] = sorted(ind.keys()) if isinstance(ind, dict) else None
            sample["quote_keys"] = sorted(q.keys()) if isinstance(q, dict) else None
            sample["timestamp_present"] = bool(r0.get("timestamp"))
            sample["close_present"] = bool((q or {}).get("close"))
            sample["n_close_points"] = len((q or {}).get("close") or [])
            sample["per_bar_volume_present"] = bool(isinstance(q, dict) and "volume" in q)
            sample["per_bar_ohlc_present"] = bool(isinstance(q, dict) and
                                                  any(k in q for k in ("open", "high", "low")))
        return dict(ok=True, bytes=len(body), top_keys=keys, sample=sample,
                    conclusion=("spark 는 **1분 close 시계열 + timestamp** 를 주고, 당일 메타(현재가·일누적 거래량·당일 고저)도 준다. "
                                "그러나 **봉별 OHLC·봉별 거래량은 없다** → 5분 수익률 규칙은 계산되지만 거래량·캔들 특징"
                                "(272 격자 입력 f7·f9·f10·f11·f14·f15 등)과 candles_1m 적재는 불가하다. "
                                "42차 보고의 'close·시각만' 은 부정확했다(당일 거래량·고저 메타가 있다)."))
    except Exception as e:
        return dict(ok=False, error="%s: %s" % (type(e).__name__, str(e)[:160]))


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=float, default=3.0)
    ap.add_argument("--req-budget", type=int, default=220)
    ap.add_argument("--json", default=None)
    ap.add_argument("--no-net", action="store_true")
    ap.add_argument("--hot-candidates", type=int, default=120,
                    help="D 의 spark 후보(움직인 종목) 상한 — chart 선택 상한")
    ap.add_argument("--shift", type=int, default=0,
                    help="라운드 시작 위상 이동(초) — 순환 위상 민감도 측정용")
    ap.add_argument("--policies", default="A,B,C,D85,D70,D70b",
                    help="쉼표 구분 정책 부분집합(기본 전부)")
    a = ap.parse_args(argv)
    t_all = time.time()

    d = q1.build_matrices(a.days)
    grid = q1.make_grid(d["data"], d["t0"], d["t_max"])
    close, high, low, vol = q1.fill_matrices(d["data"], d["pool"], grid)
    n_sym, n_col = close.shape
    pool = d["pool"]
    sym_idx = {s: i for i, s in enumerate(pool)}
    research = [s for s in ((q1.load(q1.RESEARCH_60, {}) or {}).get("US") or []) if s in sym_idx]
    res_idx = np.array([sym_idx[s] for s in research], dtype=np.int64)
    grid_end = grid + 60

    ret5 = np.full_like(close, np.nan)
    ret5[:, 5:] = close[:, 5:] / np.where(close[:, :-5] > 0, close[:, :-5], np.nan) - 1.0
    prev = np.full_like(ret5, np.nan)
    prev[:, 1:] = ret5[:, :-1]
    dollar = close * vol
    roll_hi = q1.roll(None, high, 60, want_max=True)
    roll_lo = q1.roll(None, low, 60, want_max=False)
    roll_dv = q1.roll_sum(dollar, 60)

    r_start = max(d["t0"], int(grid[0])) + int(a.shift)
    rounds = list(range(r_start, int(d["t_max"]), ROUND_MIN * 60))
    if not rounds:
        return 2

    # ── 정답 사건(전체 봉)
    mask = (ret5 >= SURGE) & (np.nan_to_num(prev, nan=-1) < SURGE) & (close >= 1.0) & (vol > 0)
    ys, yt = np.where(mask)
    by_sym = {}
    for s, t in zip(ys.tolist(), yt.tolist()):
        by_sym.setdefault(s, []).append(t)
    ev = []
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
    for i, e in enumerate(ev):
        e["id"] = "EV%02d" % (i + 1)
        e["evaluable_window"] = e["close_ts"] > rounds[0]
        s, t = e["s"], e["col"]
        e["pre_cols"] = [j for j in range(max(0, t - PRE_WINDOW_MIN), t)
                         if np.isfinite(ret5[s, j]) and ret5[s, j] >= PRE_SIGNAL]
    ev_by_sym = {}
    for e in ev:
        ev_by_sym.setdefault(e["s"], []).append(e)

    # 사전 신호 봉(전체) — 거짓경보 계산용
    pre_mask = (ret5 >= PRE_SIGNAL) & (close >= 1.0) & (vol > 0)
    pre_mask[:, :PRE_WINDOW_MIN] = False
    pys, pyt = np.where(pre_mask)
    pre_by_sym = {}
    for s, t in zip(pys.tolist(), pyt.tolist()):
        pre_by_sym.setdefault(s, []).append(t)

    # 일중 등락(movers)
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

    measured = dict(chart_sec=CHART_SEC, chart_bytes=CHART_BYTES,
                    spark_sec=SPARK_SEC, spark_bytes_per_symbol=SPARK_BYTES_PER_SYMBOL)

    POLICIES = {
        "A": dict(kind="hot", hot=85, spark=0, screener=3),
        "B": dict(kind="spark_chart", hot=0, spark="all", screener=0),
        "C": dict(kind="dyn", hot=0, spark=0, screener=0),
        "D85": dict(kind="hot", hot=85, spark="all", screener=3),
        "D70": dict(kind="hot", hot=70, spark="all", screener=3),
        "D70b": dict(kind="hot", hot=70, spark="alt", screener=3),
    }
    want = [p.strip() for p in a.policies.split(",") if p.strip() in POLICIES]
    POLICIES = {k: POLICIES[k] for k in want}

    def simulate(name, spec):
        last = np.full(n_sym, -10 ** 9, dtype=np.int64)
        surge_seen = np.zeros(n_sym, dtype=np.int64)
        visits = [[] for _ in range(n_sym)]
        chart_at = [[] for _ in range(n_sym)]
        rot_cursor = 0
        req_total = bytes_total = 0
        sec_total = 0.0
        per_round = []
        watch_alarms = []          # (R, s, bar_col)
        chart_alarms = []          # (R, s, bar_col, lag_from_close)
        watch_seen = {}            # symbol -> last alarm round (30분 중복 방지)
        score_leak = 0
        unvisited_scored = 0
        hot_stats = []
        spark_calls = math.ceil(n_sym / SPARK_BATCH)
        for ridx, R in enumerate(rounds):
            avail = np.searchsorted(grid_end, last, side="right") - 1
            ok = avail >= 5
            # ── 점수(C·BC류) : **관측분만** (미방문 종목은 -9)
            score = np.full(n_sym, -9.0, dtype=np.float64)
            if spec["kind"] == "dyn":
                av = np.where(avail >= 5, avail, -1)
                unvisited_scored += int(np.sum(av < 0))
                avc = np.clip(av, 0, n_col - 1)
                good = av >= 5
                r5 = ret5[np.arange(n_sym), avc]
                rng = (roll_hi[np.arange(n_sym), avc] - roll_lo[np.arange(n_sym), avc]) / \
                    np.where(close[np.arange(n_sym), avc] > 0, close[np.arange(n_sym), avc], np.nan)
                dv = roll_dv[np.arange(n_sym), avc]
                z = lambda v: (v - np.nanmean(v[good])) / (np.nanstd(v[good]) or 1.0) if np.any(good) else v * 0
                try:
                    sc = (0.45 * z(np.log1p(np.nan_to_num(surge_seen.astype(np.float64)))) +
                          0.35 * z(np.nan_to_num(rng)) + 0.20 * z(np.log1p(np.nan_to_num(dv))))
                except Exception:
                    sc = np.zeros(n_sym)
                sc = np.where(np.isfinite(sc) & good, sc, -9.0)
                score = sc
                # 누출 검증: 점수가 쓰는 열이 '그 종목의 마지막 방문까지 마감된 봉'을 넘지 않는가
                used = avc[good]
                limit = np.searchsorted(grid_end, last[good], side="right") - 1
                score_leak += int(np.sum(used > limit))
            # ── spark 감시(전 종목 close 스냅숏)
            use_spark = (spec["spark"] == "all") or (spec["spark"] == "alt" and ridx % 2 == 0)
            if use_spark:
                live_c = int(np.searchsorted(grid_end, R, side="right")) - 1
                if live_c >= 0:
                    r5_live = ret5[:, live_c]
                    for s_ in np.where(np.isfinite(r5_live) & (r5_live >= PRE_SIGNAL))[0].tolist():
                        lr = watch_seen.get(s_)
                        if lr is None or R - lr >= INDEP_MIN * 60:
                            watch_seen[s_] = R
                            watch_alarms.append((R, s_, live_c))
            # ── chart 선택
            sel = []
            hot_n = 0
            if spec["kind"] == "hot":
                live_c = int(np.searchsorted(grid_end, R, side="right")) - 1
                if live_c < 0:
                    sel = list(res_idx)
                    hot_n = 0
                    hot_stats.append(dict(at=R, bar_used_ts=None, staleness_s=None, valid_px=0,
                                          overlap_research=0, selected=[], note="아직 마감된 봉 없음"))
                else:
                    di = int(day_of_col[live_c])
                    px_now = close[:, live_c]
                    d_open = day_open[:, di]
                    day_ret = np.where((d_open > 0) & np.isfinite(px_now), px_now / d_open - 1.0, np.nan)
                    movers = np.argsort(-np.nan_to_num(day_ret))[:spec["hot"]]
                    hot_n = len(movers)
                    sel = list(movers) + list(res_idx)
                    if len(hot_stats) < 90 and (ridx % 10 == 0):
                        hot_stats.append(dict(at=R, bar_used_ts=int(grid[live_c]),
                                              staleness_s=int(R - int(grid[live_c]) - 60),
                                              valid_px=int(np.sum(np.isfinite(px_now[movers]))),
                                              overlap_research=int(len(set(movers.tolist()) & set(res_idx.tolist()))),
                                              selected=movers.tolist()))
            elif spec["kind"] == "dyn":
                topk = np.argsort(-score)[:120]
                stale = np.where((R - last) > 3 * 3600)[0]
                sel = list(res_idx) + list(topk) + list(stale)
            else:  # spark_chart (B)
                avc = np.clip(np.where(avail >= 5, avail, 0), 5, n_col - 1)
                r5 = ret5[np.arange(n_sym), avc]
                movers = np.argsort(-np.nan_to_num(np.abs(r5)))[:a.hot_candidates]
                sel = list(res_idx) + list(movers)
            spark_n = spark_calls if use_spark else 0
            chart_quota = max(0, a.req_budget - spec["screener"] - spark_n)
            seen, order = set(), []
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
            # 차트 알람(거짓경보 계산): 방문이 마감 15분 이내에 본 사전신호 봉
            for i in order:
                c_new = int(np.searchsorted(grid_end, R, side="right")) - 1
                c_old = int(np.searchsorted(grid_end, last[i], side="right")) - 1
                for j in pre_by_sym.get(i, []):
                    if c_old < j <= c_new and (grid_end[j] <= R) and (R - grid_end[j] <= 900):
                        chart_alarms.append((R, i, j, int(R - grid_end[j])))
            reqs = spec["screener"] + spark_n + len(order)
            secs = (spec["screener"] * SCREENER_SEC + spark_n * SPARK_SEC +
                    len(order) * measured["chart_sec"])
            byt = (spec["screener"] * SCREENER_BYTES + spark_n * SPARK_BATCH * measured["spark_bytes_per_symbol"] +
                   len(order) * measured["chart_bytes"])
            req_total += reqs
            bytes_total += byt
            sec_total += secs
            for i in order:
                c_new = int(np.searchsorted(grid_end, R, side="right")) - 1
                c_old = int(np.searchsorted(grid_end, last[i], side="right")) - 1
                if c_new >= 0:
                    lo = max(0, c_old + 1)
                    surge_seen[i] += int(np.sum(mask[i, lo:c_new + 1]))
                last[i] = R
                visits[i].append(R)
                chart_at[i].append(R)
            res_fetched = int(np.sum([last[i] >= R for i in res_idx]))
            res_age = max([R - int(last[i]) for i in res_idx if last[i] > -10 ** 8], default=None)
            per_round.append(dict(at=R, n=len(order), req=reqs, sec=round(secs, 2),
                                  spark=spark_n, hot=hot_n,
                                  res_fetched=res_fetched, res_age_max_s=res_age,
                                  covered=int(np.sum(last > r_start - 1))))
        return dict(name=name, spec=spec, per_round=per_round, visits=visits, chart_at=chart_at,
                    req=req_total, bytes=bytes_total, sec=sec_total,
                    watch_alarms=watch_alarms, chart_alarms=chart_alarms,
                    score_leak=score_leak, unvisited_scored=unvisited_scored,
                    hot_stats=hot_stats, last=last,
                    wall_s=round(0.0, 1))

    def detect_chart(visits):
        out = []
        for e in ev:
            vs = visits[e["s"]]
            pre_det = None
            for j in e["pre_cols"]:
                T = int(grid_end[j])
                k = bisect.bisect_left(vs, T)
                if k < len(vs) and vs[k] < e["close_ts"]:
                    pre_det = vs[k]
                    break
            k = bisect.bisect_left(vs, e["close_ts"])
            conf = vs[k] if k < len(vs) else None
            if conf is not None and conf - e["close_ts"] > EVENT_HORIZON_MIN * 60:
                conf = None
            det = min([x for x in (pre_det, conf) if x is not None], default=None)
            out.append(dict(event=e, pre=pre_det, conf=conf, det=det,
                            lead=(e["close_ts"] - det) if det is not None else None,
                            verdict=("pre" if pre_det is not None else ("late" if conf is not None else "missed"))))
        return out

    def detect_watch():
        out = []
        for e in ev:
            pre_det = None
            for j in e["pre_cols"]:
                T = int(grid_end[j])
                k = bisect.bisect_left(rounds, T)
                if k < len(rounds) and rounds[k] < e["close_ts"]:
                    pre_det = rounds[k]
                    break
            k = bisect.bisect_left(rounds, e["close_ts"])
            conf = rounds[k] if k < len(rounds) else None
            if conf is not None and conf - e["close_ts"] > EVENT_HORIZON_MIN * 60:
                conf = None
            det = min([x for x in (pre_det, conf) if x is not None], default=None)
            out.append(dict(event=e, pre=pre_det, conf=conf, det=det,
                            lead=(e["close_ts"] - det) if det is not None else None,
                            verdict=("pre" if pre_det is not None else ("late" if conf is not None else "missed"))))
        return out

    def summarize(rows):
        eval_rows = [r for r in rows if r["event"]["evaluable_window"]]
        capped = [r for r in eval_rows if r["verdict"] != "unevaluable_no_visit"]
        pre = [r for r in capped if r["verdict"] == "pre"]
        late = [r for r in capped if r["verdict"] == "late"]
        missed = [r for r in capped if r["verdict"] == "missed"]
        leads = [r["lead"] for r in pre if r["lead"] is not None]
        delays = [(r["det"] - r["event"]["close_ts"]) for r in capped if r["det"] is not None]
        return dict(
            events_evaluable=len(capped), events_pre_captured=len(pre),
            pre_capture_rate=(round(len(pre) / len(capped), 4) if capped else None),
            lead_capture_rate={("%dm" % m): (round(sum(1 for x in leads if x >= m * 60) / len(capped), 4)
                                             if capped else None) for m in (5, 10, 15, 30)},
            late_detected=len(late), missed=len(missed),
            first_detection_delay=dict(n=len(delays),
                                       median_s=(statistics.median(delays) if delays else None),
                                       p90_s=(sorted(delays)[int(len(delays) * 0.9)] if delays else None),
                                       min_s=(min(delays) if delays else None),
                                       max_s=(max(delays) if delays else None)),
            pre_ids=[r["event"]["id"] for r in pre],
            detail=[dict(id=r["event"]["id"], sym=r["event"]["sym"], event_at=q1.iso(r["event"]["close_ts"]),
                         det_at=(q1.iso(r["det"]) if r["det"] else None), lead_s=r["lead"],
                         verdict=r["verdict"]) for r in eval_rows])

    sims, results = {}, {}
    watch_res = {}
    for name, spec in POLICIES.items():
        t_p = time.time()
        sim = simulate(name, spec)
        sim["wall_s"] = round(time.time() - t_p, 1)
        sims[name] = sim
        chart_rows = detect_chart(sim["visits"])
        results[name] = summarize(chart_rows)
        if spec["spark"]:
            watch_res[name] = summarize(detect_watch())
            # 결합 채널(둘 중 먼저 본 것)
            comb = []
            for rc, rw in zip(chart_rows, detect_watch()):
                dets = [x for x in (rc["det"], rw["det"]) if x is not None]
                d_ = min(dets) if dets else None
                comb.append(dict(event=rc["event"], pre=(min([x for x in (rc["pre"], rw["pre"]) if x is not None])
                                                         if (rc["pre"] or rw["pre"]) else None),
                                 conf=(min([x for x in (rc["conf"], rw["conf"]) if x is not None])
                                       if (rc["conf"] or rw["conf"]) else None),
                                 det=d_, lead=(rc["event"]["close_ts"] - d_) if d_ is not None else None,
                                 verdict=("pre" if (rc["pre"] or rw["pre"]) else "late" if d_ is not None else "missed")))
            results[name]["combined"] = summarize(comb)
    # ── 지표: 커버리지·신선도·예산
    for name, sim in sims.items():
        per = [p["n"] for p in sim["per_round"]]
        gaps = [max(b - a for a, b in zip(v, v[1:])) for v in sim["visits"] if len(v) > 1]
        res_ages = [p["res_age_max_s"] for p in sim["per_round"] if p["res_age_max_s"] is not None]
        secs = [p["sec"] for p in sim["per_round"]]
        res_fetched = [p["res_fetched"] for p in sim["per_round"]]
        results[name]["api"] = dict(
            rounds=len(rounds), requests=sim["req"], req_per_round=round(sim["req"] / len(rounds), 1),
            seconds=round(sim["sec"], 1), sec_per_round=round(sim["sec"] / len(rounds), 2),
            max_round_sec=round(max(secs), 2), bytes_total=sim["bytes"],
            gb_total=round(sim["bytes"] / 1e9, 3),
            gb_per_day=round(sim["bytes"] / 1e9 / max(0.01, (rounds[-1] - rounds[0]) / 86400.0), 2),
            within_38s_budget=(max(secs) <= TIME_BUDGET),
            equal_requests=(round(sim["req"] / len(rounds), 1)))
        results[name]["symbol_max_gap"] = dict(
            n=len(gaps), median_s=(statistics.median(gaps) if gaps else None),
            max_s=(max(gaps) if gaps else None))
        results[name]["research60_freshness"] = dict(
            rounds=len(res_ages), median_age_s=(statistics.median(res_ages) if res_ages else None),
            p90_age_s=(sorted(res_ages)[int(len(res_ages) * 0.9)] if res_ages else None),
            max_age_s=(max(res_ages) if res_ages else None),
            fetched_median=statistics.median(res_fetched),
            fetched_min=min(res_fetched), gate_420=(max(res_ages) <= 420 if res_ages else None))
        results[name]["pool_coverage"] = dict(
            pool_size=n_sym, symbols_per_round_mean=round(statistics.mean(per), 1),
            observed_at_least_once=int(np.sum(sim["last"] > r_start - 1)),
            coverage_ratio=round(float(np.mean(sim["last"] > r_start - 1)), 4),
            full_cycle_min=(round(statistics.median(gaps) / 60.0, 1) if gaps else None))

    # ── P0-C-7: 거짓경보·정밀도
    def alarm_stats(alarms, kind):
        """경보 (R, s, col) 중 30분 안에 같은 종목 사건이 뒤따르지 않은 것 = 거짓경보."""
        matched = 0
        rows = []
        for (R, s, col, *rest) in alarms:
            cls = [e for e in ev_by_sym.get(s, []) if 0 < (e["col"] - col) <= 36]
            if cls:
                matched += 1
            else:
                rows.append(dict(at=q1.iso(R), sym=pool[s], bar_at=q1.iso(int(grid[col]) + 60)))
        return dict(kind=kind, alarms=len(alarms), matched=matched, false_alarms=len(alarms) - matched,
                    precision=(round(matched / len(alarms), 4) if alarms else None),
                    false_examples=rows[:10])
    for name, sim in sims.items():
        results[name]["false_alarms"] = dict(
            chart=alarm_stats([(r, s, j, lag) for (r, s, j, lag) in sim["chart_alarms"]], "chart"),
            watch=(alarm_stats([(r, s, j) for (r, s, j) in sim["watch_alarms"]], "watch")
                   if sim["watch_alarms"] else None))
    # ── P0-C-6: watch 감시후보 목록
    watch_candidates = {}
    for name in ("B", "D85", "D70", "D70b"):
        if name not in watch_res:
            continue
        ev_list = [dict(id=d_["id"], sym=d_["sym"], event_at=d_["event_at"], watch_det=d_["det_at"],
                        lead_s=d_["lead_s"], chart_verified=None)
                   for d_ in watch_res[name]["detail"] if d_["verdict"] == "pre"]
        # spark 후보 → chart 검증 지연
        for row in ev_list:
            sym = row["sym"]
            s_i = sym_idx.get(sym)
            if s_i is None:
                continue
            watch_t = None
            try:
                watch_t = int(_dt.datetime.strptime(row["watch_det"], "%Y-%m-%d %H:%M:%S")
                              .replace(tzinfo=KST).timestamp())
            except Exception:
                watch_t = None
            if watch_t is None:
                continue
            k = bisect.bisect_left(sims[name]["chart_at"][s_i], watch_t)
            row["chart_verified_at"] = (q1.iso(sims[name]["chart_at"][s_i][k])
                                        if k < len(sims[name]["chart_at"][s_i]) else None)
            row["chart_verify_lag_s"] = (sims[name]["chart_at"][s_i][k] - watch_t
                                         if k < len(sims[name]["chart_at"][s_i]) else None)
        watch_candidates[name] = dict(n=len(ev_list), events=ev_list,
                                      split_note=("watch 채널은 close 만 보므로 '감시후보'다. 차트 검증(거래량·OHLC)을 "
                                                  "통과했다는 뜻이 아니므로 chart 사전포착과 합산하지 않는다."))
    # ── P0-C-5: 44사건 A vs C
    a_by_id = {d_["id"]: d_ for d_ in results["A"]["detail"]}
    c_by_id = {d_["id"]: d_ for d_ in results["C"]["detail"]}
    avc = []
    for eid in a_by_id:
        ra, rc = a_by_id[eid], c_by_id.get(eid) or {}
        avc.append(dict(id=eid, sym=ra["sym"], event_at=ra["event_at"],
                        A=dict(verdict=ra["verdict"], det_at=ra["det_at"], lead_s=ra["lead_s"]),
                        C=dict(verdict=rc.get("verdict"), det_at=rc.get("det_at"), lead_s=rc.get("lead_s"))))
    c_only = [x for x in avc if x["C"]["verdict"] == "pre" and x["A"]["verdict"] != "pre"]
    a_only = [x for x in avc if x["A"]["verdict"] == "pre" and x["C"]["verdict"] != "pre"]
    # ── P0-C-4: 방문 vs 최초수신(사건별)
    receipt_first = {}
    for sym, bar, rec in d["receipts"]:
        k = (sym, int(bar))
        if k not in receipt_first or rec < receipt_first[k]:
            receipt_first[k] = int(rec)
    vr = []
    a_chart = detect_chart(sims["A"]["visits"])
    for e, rrow in zip(ev, a_chart):
        bar_ts = int(grid[e["col"]])
        key = (e["sym"], bar_ts)
        rec = receipt_first.get(key)
        conf = rrow["conf"]
        timely = bool(rec and (rec - (bar_ts + 60)) <= 3600)
        vr.append(dict(id=e["id"], sym=e["sym"], bar_at=q1.iso(bar_ts + 60),
                       sim_A_visit_of_event_bar_at=(q1.iso(conf) if conf else None),
                       actual_first_receipt_at=(q1.iso(rec) if rec else None),
                       receipt_lag_s=(int(rec) - (bar_ts + 60)) if rec else None,
                       timely=timely,
                       diff_s=(int(conf) - int(rec)) if (rec and conf) else None))
    vr_in = [x for x in vr if x["diff_s"] is not None and x["timely"]]
    vr_backfill = [x for x in vr if x["diff_s"] is not None and not x["timely"]]
    # 보조: 수신 기록이 있는 **모든 봉**에서 시뮬 A 방문 − 실제 최초수신
    all_diffs, timely_diffs = [], []
    a_visits = sims["A"]["visits"]
    for sym, bar, rec in d["receipts"][:40000]:
        s_i = sym_idx.get(sym)
        if s_i is None:
            continue
        vs = a_visits[s_i]
        k = bisect.bisect_left(vs, int(bar) + 60)
        if k >= len(vs):
            continue
        df = vs[k] - int(rec)
        all_diffs.append(df)
        if int(rec) - (int(bar) + 60) <= 300:
            timely_diffs.append(df)
    # ── 경제성
    econ = ev_ledger_economics()
    slip_mean = (econ.get("gross_slippage_pct", {}) or {}).get("mean", 0.0) if econ.get("available") else 0.0
    cost_pct = (econ.get("roundtrip_cost_pct", {}) or {}).get("median", 0.0) if econ.get("available") else 0.0
    econ_rows = {}
    for name, sim in sims.items():
        rows = [r for r in detect_chart(sim["visits"]) if r["verdict"] == "pre"]
        if sim["watch_alarms"]:
            rows += [r for r in detect_watch() if r["verdict"] == "pre"]
        entries, rets = [], {5: [], 15: [], 30: []}
        for r in rows:
            e, det = r["event"], r["det"]
            if det is None:
                continue
            c = int(np.searchsorted(grid_end, det, side="right")) - 1
            if c < 0 or not np.isfinite(close[e["s"], c]):
                continue
            px = float(close[e["s"], c])
            entries.append(px)
            for h in rets:
                j = e["col"] + h
                if j < n_col and np.isfinite(close[e["s"], j]):
                    rets[h].append((float(close[e["s"], j]) / px - 1.0) * 100.0)
        econ_rows[name] = dict(
            n_entries=len(entries),
            entry_px=dict(median=(round(statistics.median(entries), 3) if entries else None),
                          min=(round(min(entries), 3) if entries else None),
                          max=(round(max(entries), 3) if entries else None)),
            gross_pct={("%dm" % h): (round(statistics.mean(v), 3) if v else None) for h, v in rets.items()},
            net_after_cost_pct={("%dm" % h): (round(statistics.mean(v) - cost_pct - slip_mean, 3) if v else None)
                                for h, v in rets.items()},
            cost_assumption=dict(roundtrip_cost_pct=cost_pct, entry_slippage_pct=slip_mean,
                                 source="실제 forward 원장 33건 실측(중앙 수수료 0.2%, 평균 슬리피지)"))

    # ── P0-C-1: A Hot85 이용 가능성
    hot_raw = [h for sim in sims.values() for h in (sim["hot_stats"] or [])][:90]
    hot_all = [h for h in hot_raw if h.get("staleness_s") is not None][:90]
    hot_summary = dict(
        rounds_checked=len(hot_all), rounds_skipped_no_closed_bar=sum(1 for h in hot_raw if h.get("staleness_s") is None),
        bar_must_close_before_round=all((h["staleness_s"] is not None and h["staleness_s"] >= 0) for h in hot_all),
        staleness_s=dict(median=(statistics.median([h["staleness_s"] for h in hot_all if h["staleness_s"] is not None]) if [h for h in hot_all if h["staleness_s"] is not None] else None),
                         min=(min([h["staleness_s"] for h in hot_all if h["staleness_s"] is not None]) if [h for h in hot_all if h["staleness_s"] is not None] else None),
                         max=(max([h["staleness_s"] for h in hot_all if h["staleness_s"] is not None]) if [h for h in hot_all if h["staleness_s"] is not None] else None)),
        fresh_rounds=dict(n=len([h for h in hot_all if (h["staleness_s"] is not None and h["staleness_s"] <= 300)]),
                          valid_px_median=(statistics.median([h["valid_px"] for h in hot_all
                                                              if h["staleness_s"] is not None and h["staleness_s"] <= 300])
                                           if [h for h in hot_all if h["staleness_s"] is not None and h["staleness_s"] <= 300] else None),
                          staleness_median=(statistics.median([h["staleness_s"] for h in hot_all
                                                               if h["staleness_s"] is not None and h["staleness_s"] <= 300])
                                            if [h for h in hot_all if h["staleness_s"] is not None and h["staleness_s"] <= 300] else None),
                          note="정규장 중(마감 ≤ 300초) 라운드만 — 장 마감·결측 구간에서는 사용한 봉이 수천 초 전일 수 있다."),
        valid_px=dict(median=(statistics.median([h["valid_px"] for h in hot_all]) if hot_all else None),
                      min=(min([h["valid_px"] for h in hot_all]) if hot_all else None)),
        overlap_with_research60=dict(median=(statistics.median([h["overlap_research"] for h in hot_all])
                                             if hot_all else None),
                                     max=(max([h["overlap_research"] for h in hot_all]) if hot_all else None)),
        availability=("회차 시각 R 에서 쓸 수 있는 것은 **마감된 봉**뿐이다(봉 마감 ≤ R). 사용한 봉의 staleness 는 "
                      "R − 그 봉 마감이며 정규장 중에는 300초 이하고, 장 마감·데이터 결측 구간에서는 수천 초가 된다."),
        production_note=("운영 스크리너는 7페이지(day_gainers·most_actives·day_losers·aggressive_small_caps·"
                         "small_cap_gainers)를 긁는다. 이 시뮬의 '일중 등락 상위 85'는 그 페이지들의 완전한 대체가 "
                         "아니다(페이지 기반 부분집합) — 상한 가정으로 명시한다."),
        bound="따라서 A 의 사전포착 수치는 'movers 풀이 일중 등락 상위와 같다'는 가정의 상한/근사다.")
    # ── P0-C-2: C 점수 누출
    c_fix = dict(
        score_leak_violations=int(sims["C"]["score_leak"]),
        unvisited_symbol_rounds=int(sims["C"]["unvisited_scored"]),
        policy=("미방문 종목의 점수는 -9(관측 없음)로 둔다. 42차 코드는 avail<0 을 0열로 clip 해 "
                "**첫 봉(미래)** 으로 점수를 만들 수 있었다 — 이번에 제거."),
        verdict=("누출 0" if sims["C"]["score_leak"] == 0 else "누출 있음"))
    # ── P0-D 비교표
    def p0d_row(name):
        r = results[name]
        api = r["api"]
        return dict(requests_per_round=api["req_per_round"], seconds_per_round=api["sec_per_round"],
                    max_round_sec=api["max_round_sec"], gb_total=api["gb_total"],
                    research60_max_age_s=r["research60_freshness"]["max_age_s"],
                    research60_gate_420=r["research60_freshness"]["gate_420"],
                    symbol_max_gap_max_s=r["symbol_max_gap"]["max_s"],
                    full_cycle_min=r["pool_coverage"]["full_cycle_min"],
                    pre_chart=r["events_pre_captured"],
                    pre_chart_rate=r["pre_capture_rate"],
                    pre_watch=(watch_res.get(name, {}).get("events_pre_captured") if name in watch_res else None),
                    pre_combined=(r.get("combined", {}) or {}).get("events_pre_captured"),
                    within_38s=api["within_38s_budget"])
    p0d = {n: p0d_row(n) for n in POLICIES}
    # chart 검증 지연(모든 정책): watch 후보 → 첫 chart 방문
    verify_lag = {}
    for n in ("B", "D85", "D70", "D70b"):
        if n not in sims:
            continue
        lags = []
        for (R, s_, j) in sims[n]["watch_alarms"]:
            k = bisect.bisect_left(sims[n]["chart_at"][s_], R)
            if k < len(sims[n]["chart_at"][s_]):
                lags.append(sims[n]["chart_at"][s_][k] - R)
        verify_lag[n] = dict(n=len(lags),
                             median_s=(statistics.median(lags) if lags else None),
                             p90_s=(sorted(lags)[int(len(lags) * 0.9)] if lags else None),
                             max_s=(max(lags) if lags else None),
                             within_5m=(round(sum(1 for x in lags if x <= 300) / len(lags), 4) if lags else None),
                             within_15m=(round(sum(1 for x in lags if x <= 900) / len(lags), 4) if lags else None),
                             within_30m=(round(sum(1 for x in lags if x <= 1800) / len(lags), 4) if lags else None),
                             unverified=len(sims[n]["watch_alarms"]) - len(lags))
    verify_lag["A"] = dict(note="watch 채널 없음 — 후보와 차트 검증이 같은 fetch 라 지연 0(대신 후보를 그 순간에만 볼 수 있다).")
    verify_lag["C"] = dict(note="watch 채널 없음 — 동적 점수 상위가 곧 chart fetch 대상이라 지연 0.")

    # ── 9항목 체크
    spark_probe = dict(skipped="no-net") if a.no_net else spark_fields_probe()
    _sf = spark_probe.get("sample") or {}
    checks = dict(
        c1_hot_available=bool(hot_summary["bar_must_close_before_round"] and hot_summary["rounds_checked"] > 0),
        c2_c_no_leak=bool(c_fix["score_leak_violations"] == 0),
        c3_spark_fields=bool(spark_probe.get("ok") and _sf.get("per_bar_volume_present") is False
                             and _sf.get("per_bar_ohlc_present") is False
                             and _sf.get("close_present") is True),
        c4_visit_receipt_table=bool(len(vr) > 0),
        c5_avc_table=bool(len(avc) == len(results["A"]["detail"])),
        c6_watch_separated=bool(all(v["n"] > 0 for v in watch_candidates.values()) if watch_candidates else False),
        c7_false_alarm_computed=bool(results["A"]["false_alarms"]["chart"]["alarms"] > 0),
        c8_economics=bool(econ.get("available") and all(v["n_entries"] > 0 for v in econ_rows.values())),
        c9_equal_budget=bool(len({r["api"]["req_per_round"] for r in results.values()}) == 1),        d70_keeps_core=bool((results.get("D70") or {}).get("research60_freshness", {}).get("gate_420") is True),
        d85_cannot_keep_core=bool((results.get("D85") or {}).get("research60_freshness", {}).get("gate_420") is not True),
    )

    doc = dict(
        version="p43_us_queue_q2/1.0.0",
        generated_at=_dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST"),
        question="Q1(43차): 9항목 재검증 + 결합안 D(A+Spark)를 동일 예산에서 A·B·C와 비교",
        window=dict(since=q1.iso(rounds[0]), until=q1.iso(rounds[-1]), rounds=len(rounds),
                    round_min=ROUND_MIN, pool=n_sym,
                    receipt_from=q1.iso(d["r_min"]), receipt_to=q1.iso(d["r_max"]),
                    bars_loaded=len(d["data"]), receipts=len(d["receipts"])),
        events=dict(total=len(ev), evaluable=len([e for e in ev if e["evaluable_window"]]),
                    ids=[e["id"] for e in ev]),
        budget=dict(req_per_round=a.req_budget, note="모든 정책 동일 총 요청수(스크리너·spark 포함)"),
        measured=measured, economics_measured=econ,
        spark_fields=spark_probe,
        p0c=dict(
            hot_availability=hot_summary,
            c_score_no_leak=c_fix,
            visit_vs_receipt=dict(n_timely=len(vr_in), n_backfilled=len(vr_backfill),
                                  median_diff_s=(statistics.median([x["diff_s"] for x in vr_in]) if vr_in else None),
                                  rows=vr[:60],
                                  bar_level=dict(n=len(all_diffs), timely_n=len(timely_diffs),
                                                 all_median_s=(statistics.median(all_diffs) if all_diffs else None),
                                                 all_p90_s=(sorted(all_diffs)[int(len(all_diffs) * 0.9)] if all_diffs else None),
                                                 timely_median_s=(statistics.median(timely_diffs) if timely_diffs else None),
                                                 timely_p90_s=(sorted(timely_diffs)[int(len(timely_diffs) * 0.9)] if timely_diffs else None),
                                                 note=("수신 기록이 있는 모든 봉(최대 4만건)에서 '시뮬 A 방문 − 실제 최초수신'. "
                                                       "양수 = 시뮬이 더 늦게 봤다(보수적), 음수 = 시뮬이 더 빨리 봤다(낙관).")),
                                  note=("diff_s = 시뮬 A 의 사건봉 방문 − 그 봉의 실제 최초 수신. 양수면 시뮬이 실제보다 늦게 봤고, "
                                        "음수면 실제보다 먼저 봤다(낙관). timely=False 는 수신이 봉 마감+1시간 뒤라는 뜻으로 "
                                        "**백필로 나중에 들어온 봉**이다 — 그 구간은 시뮬이 실제 수집기보다 많이 본 것이다(모델 낙관의 크기).")),
            events_A_vs_C=dict(rows=avc, c_only=c_only, a_only=a_only,
                               note="'pre' = 사건 봉 마감 전에 감지. 상위 목록 포함은 감지로 세지 않는다."),
            watch_candidates=watch_candidates,
            false_alarms={n: results[n]["false_alarms"] for n in POLICIES},
            economics=dict(model="사전포착 시점의 마지막 마감봉 종가 진입, +5/15/30분 보유, 왕복비용·슬리피지 차감",
                           measured=econ, by_policy=econ_rows),
            equal_budget={n: results[n]["api"] for n in POLICIES}),
        p0d=dict(compare=p0d, chart_verify_lag=verify_lag,
                 budget_sensitivity=dict(
                     formula="chart 슬롯 = 요청예산 − 스크리너 − spark콜(⌈1500/20⌉=75). A 핵심 = Hot(운영 70) + 연구60 = 130.",
                     rows=[dict(req_budget=(208 + 7), screener=7, spark=75, chart=(208 + 7) - 7 - 75,
                                keeps_core=bool((208 + 7) - 7 - 75 >= 130),
                                rotation_slots=max(0, (208 + 7) - 7 - 75 - 130)),
                           dict(req_budget=220, screener=3, spark=75, chart=220 - 3 - 75,
                                keeps_core=bool(220 - 3 - 75 >= 130), rotation_slots=max(0, 220 - 3 - 75 - 130)),
                           dict(req_budget=(250 + 7), screener=7, spark=75, chart=(250 + 7) - 7 - 75,
                                keeps_core=True, rotation_slots=max(0, (250 + 7) - 7 - 75 - 130))],
                     measured_production=dict(processed=208, screener_pages=7, cap=250,
                                              note="queue_stats.json processed 208(2026-11-21 09:13) + 스크리너 7페이지"),
                     note="이 시뮬은 220 으로 돌렸다(42차와 동일). 운영 실측 215 로 놓으면 D70 의 순환 슬롯은 7 이다."),
                 variants=dict(D85="spark 전종목 + Hot85 (chart 142 < 핵심 145)", D70="spark 전종목 + Hot70(운영값)",
                               D70b="spark 격회 + Hot70 (평균 chart 179)", A="현행 기준선", B="spark 감시 + chart 제한",
                               C="동적 점수 상위")),
        results=results, results_watch=watch_res,
        checks=checks,
        caveats=[
            "시뮬레이션이다 — 운영 코드·예산·Hot 상한을 바꾸지 않았다.",
            "bar_receipts 는 최근 약 5시간만 보존되어 창(3일) 전체의 실수신 대조는 불가하다(창 자체는 봉 데이터).",
            "movers 는 '일중 등락 상위' 근사다(운영 스크리너 페이지와 동일하지 않다).",
            "spark 는 close·시각만 준다 — 차트 규칙(거래량·OHLC)과 캔들 적재를 대체하지 못한다.",
            "상승 사건 표본은 3일·44건이다."],
        elapsed_s=round(time.time() - t_all, 1),
    )
    if a.json:
        Path(a.json).parent.mkdir(parents=True, exist_ok=True)
        Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
        print("saved", a.json)
    print(json.dumps({n: dict(pre=r["events_pre_captured"], rate=r["pre_capture_rate"],
                              combined=(r.get("combined") or {}).get("events_pre_captured"),
                              res_gate=r["research60_freshness"]["gate_420"],
                              max_sec=r["api"]["max_round_sec"], gb=r["api"]["gb_total"])
                       for n, r in results.items()}, ensure_ascii=False, indent=1))
    print("checks", json.dumps(checks, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
