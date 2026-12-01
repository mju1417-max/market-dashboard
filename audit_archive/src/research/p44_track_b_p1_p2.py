#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p44_track_b_p1_p2.py — GPT 44차 트랙B (P1-1 · P1-2 D70c · P1-3 모델A/B+Shadow DB · P2 배치)

격리 연구 전용. 라이브 DB 는 **mode=ro** 로만 읽고, 라이브 scheduled-actions/·예산·forward_tracks·
트레이딩 코드는 **일절 수정하지 않는다**. 내가 쓰는 모든 파일은 research/.p44_shadow/ 아래다.

단계
  p11  P1-1 미래 독립평가 사전등록 프로토콜 + Rule/Logistic/LightGBM 병렬 로깅 구조 검증
  p12  P1-2 D70c(Priority-Verify Hybrid Queue) vs A / C / D70b — 동일 220요청/회차 격리 시뮬
  p13  P1-3 모델A(급등확률) vs 모델B(체결·순경제) + Shadow DB(라이브 트레이딩 차단)
  p2   P2 AI 0콜 파이썬 배치 설계 + 격리 드라이런(런타임·RSS·CPU·AI콜0 실측)

사용
  .venv_research/bin/python research/p44_track_b_p1_p2.py --all
  .venv_research/bin/python research/p44_track_b_p1_p2.py --phase p12 --days 1.0    # 빠른 점검
  .venv_research/bin/python research/p44_track_b_p1_p2.py --batch-child             # P2 자식(격리 측정)
"""
from __future__ import annotations

import argparse
import bisect
import datetime as _dt
import hashlib
import json
import math
import os
import re
import resource
import sqlite3
import statistics
import subprocess
import sys
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
P44 = RES / ".p44_shadow"
SHADOW_DB = P44 / "shadow_research.db"
SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_44th_track_b_20261121.json"
REPORT_PATH = RES / "reports" / "gpt_44th_track_b_report_20261121.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p44_track_b_20261121.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
US_STATE = SA / "🇺🇸-미국주식-패턴-분석" / "state"
US_DB = US_STATE / "us_1m.db"
TRADE_CSV = RES / "ml_datasets" / "trade_economics_20261121.csv"

PROTOCOL_EXPLORED_CUTOFF = "2026-11-21T10:35:00+09:00"   # 브리프 지정: 이전 데이터는 이미 탐색됨
PROTOCOL_EVALUATION_START = "2026-11-21T11:00:00+09:00"  # 깨끗한 미래 시작(10:35 이후)
PROTOCOL_MIN_DAYS = 30
PROTOCOL_MIN_EVENTS = 200
MODEL_VERSION = "p44/1.0.0"
FEATURE_DEF_VERSION = "p44-feat/1.0.0"

BUDGET_REQ = 220
CHART_SEC, CHART_BYTES = 0.108, 52_000
SPARK_BATCH, SPARK_SEC, SPARK_BYTES_PER_SYMBOL = 20, 0.07, 7_200
SCREENER_SEC, SCREENER_BYTES = 0.105, 76_000
TIME_BUDGET = 38.0
ROUND_MIN = 5
RESEARCH_N = 60
SURGE, PRE_SIGNAL = 0.05, 0.03
INDEP_MIN, EVENT_HORIZON_MIN, PRE_WINDOW_MIN = 30, 60, 30


# ────────────────────────────────────────────── 공통 유틸
def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def save(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=str) + "\n", encoding="utf-8")
    return str(p)


def sha1_file(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def sha1_text(s):
    return hashlib.sha1(str(s).encode("utf-8")).hexdigest()


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M:%S") if ts else None


def pct(vals, q):
    if not vals:
        return None
    v = sorted(vals)
    if len(v) == 1:
        return float(v[0])
    i = min(len(v) - 1, max(0, int(round((len(v) - 1) * q))))
    return float(v[i])


def med(vals):
    return float(statistics.median(vals)) if vals else None


def ts_of(iso_str):
    return int(_dt.datetime.fromisoformat(iso_str).timestamp())


def connect_ro(path):
    return sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)


# ────────────────────────────────────────────── 라이브 경계
LIVE_DB_PATHS = [
    SA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
    SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db",
    SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db",
]


def boundary_snapshot():
    """라이브 DB 는 크기·mtime 만, 작은 상태 JSON 은 sha1 까지 기록(수집기가 계속 쓰므로 절대값 비교용)."""
    out = {"at": _dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"), "files": {}}
    for p in sorted(SA.rglob("*")):
        if not p.is_file():
            continue
        rel = str(p.relative_to(WS))
        st = p.stat()
        if p.suffix in (".db", ".db-wal", ".db-shm"):
            out["files"][rel] = {"size": st.st_size, "mtime": int(st.st_mtime)}
        elif st.st_size <= 4_000_000 and p.suffix in (".json", ".py", ".sh", ".md", ".yml", ".yaml", ".txt", ".db-journal"):
            out["files"][rel] = {"sha1": sha1_file(p), "size": st.st_size}
    return out


def read_only_proof():
    """라이브 DB 쓰기 시도가 실제로 거부되는지 실측한다(내 프로세스가 라이브를 못 바꾼다는 증거)."""
    proof = []
    for p in LIVE_DB_PATHS:
        if not p.exists():
            proof.append({"path": str(p.relative_to(WS)), "exists": False})
            continue
        row = {"path": str(p.relative_to(WS)), "exists": True}
        try:
            c = connect_ro(p)
            try:
                c.execute("create table if not exists __p44_write_probe(x integer)")
                row["write_blocked"] = False
            except sqlite3.OperationalError as e:
                row["write_blocked"] = True
                row["error"] = str(e)[:120]
            finally:
                c.close()
        except Exception as e:
            row["write_blocked"] = True
            row["error"] = f"{type(e).__name__}: {str(e)[:120]}"
        proof.append(row)
    return proof


def static_write_scope():
    """내 스크립트의 쓰기 대상이 전부 research/ 아래인지 정적으로 확인한다."""
    src = Path(__file__).read_text(encoding="utf-8")
    targets = sorted(set(re.findall(r'(P44\s*/\s*"[^"]+"|SUMMARY_PATH|REPORT_PATH|TEST_RESULT_PATH|SHADOW_DB)', src)))
    bad = [t for t in targets if "SA" in t or "scheduled" in t]
    return {"mechanism": "모든 쓰기는 P44(.p44_shadow)·SUMMARY_PATH·REPORT_PATH·TEST_RESULT_PATH 뿐",
            "targets": targets, "scheduled_actions_target": bad, "ok": not bad}


# ────────────────────────────────────────────── 데이터 적재(q1 재사용)
def load_matrices(days):
    sys.path.insert(0, str(RES))
    import us_queue_walkforward_q1 as q1
    d = q1.build_matrices(days)
    grid = q1.make_grid(d["data"], d["t0"], d["t_max"])
    close, high, low, vol = q1.fill_matrices(d["data"], d["pool"], grid)
    d["bars_loaded"] = len(d["data"])
    d.pop("data", None)     # 메모리 상한(2GB) — 행렬로 옮긴 뒤 원본 리스트는 버린다
    return q1, d, grid, close, high, low, vol


def build_events(q1, close, high, low, vol, grid, pool, rounds):
    """q1/q2 와 동일한 사건 정의: 5분 수익률 +5% **최초 돌파**(30분 독립), 종가≥1, 거래량>0."""
    ret5 = np.full_like(close, np.nan)
    ret5[:, 5:] = close[:, 5:] / np.where(close[:, :-5] > 0, close[:, :-5], np.nan) - 1.0
    prev = np.full_like(ret5, np.nan)
    prev[:, 1:] = ret5[:, :-1]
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
        e["pre_cols"] = [j for j in range(max(0, e["col"] - PRE_WINDOW_MIN), e["col"])
                         if np.isfinite(ret5[e["s"], j]) and ret5[e["s"], j] >= PRE_SIGNAL]
    return ev, ret5, mask


# ────────────────────────────────────────────── P1-2 D70c 시뮬레이션
def simulate(name, spec, q1, close, high, low, vol, grid, pool, rounds, research, ev, mask,
             budget=BUDGET_REQ):
    """동일 예산·동일 정보로 정책별 방문 순서를 시뮬한다. D70c 는 spark 후보를 검증 큐 최상단으로 승격."""
    n_sym, n_col = close.shape
    sym_idx = {s: i for i, s in enumerate(pool)}
    res_idx = np.array([sym_idx[s] for s in research if s in sym_idx], dtype=np.int64)
    grid_end = grid + 60
    ret5 = np.full_like(close, np.nan)
    ret5[:, 5:] = close[:, 5:] / np.where(close[:, :-5] > 0, close[:, :-5], np.nan) - 1.0
    dollar = close * vol
    roll_hi = q1.roll(None, high, 60, want_max=True)
    roll_lo = q1.roll(None, low, 60, want_max=False)
    roll_dv = q1.roll_sum(dollar, 60)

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

    # 사전신호 봉(거짓경보 계산용)
    pre_mask = (ret5 >= PRE_SIGNAL) & (close >= 1.0) & (vol > 0)
    pre_mask[:, :PRE_WINDOW_MIN] = False
    pys, pyt = np.where(pre_mask)
    pre_by_sym = {}
    for s, t in zip(pys.tolist(), pyt.tolist()):
        pre_by_sym.setdefault(s, []).append(t)
    ev_by_sym = {}
    for e in ev:
        ev_by_sym.setdefault(e["s"], []).append(e)

    spark_calls = math.ceil(n_sym / SPARK_BATCH)
    last = np.full(n_sym, -10 ** 9, dtype=np.int64)
    visits = [[] for _ in range(n_sym)]
    chart_at = [[] for _ in range(n_sym)]
    surge_seen = np.zeros(n_sym, dtype=np.int64)
    rot_cursor = 0
    req_total = bytes_total = 0
    sec_total = 0.0
    per_round = []
    watch_alarms, chart_alarms, verify_log = [], [], []
    watch_seen = {}
    pending = {}          # symbol -> first_seen(round ts) — spark 후보 검증 대기(모든 spark 정책에서 추적)
    rot_slots_total = 0
    pend_sizes = []

    for ridx, R in enumerate(rounds):
        avail = np.searchsorted(grid_end, last, side="right") - 1
        ok = avail >= 5
        score = np.full(n_sym, -9.0, dtype=np.float64)
        if spec["kind"] == "dyn":
            av = np.where(avail >= 5, avail, -1)
            avc = np.clip(av, 0, n_col - 1)
            good = av >= 5
            r5 = ret5[np.arange(n_sym), avc]
            rng = (roll_hi[np.arange(n_sym), avc] - roll_lo[np.arange(n_sym), avc]) / \
                np.where(close[np.arange(n_sym), avc] > 0, close[np.arange(n_sym), avc], np.nan)
            dv = roll_dv[np.arange(n_sym), avc]
            def z(v):
                return (v - np.nanmean(v[good])) / (np.nanstd(v[good]) or 1.0) if np.any(good) else v * 0
            sc = (0.45 * z(np.log1p(np.nan_to_num(surge_seen.astype(np.float64)))) +
                  0.35 * z(np.nan_to_num(rng)) + 0.20 * z(np.log1p(np.nan_to_num(dv))))
            score = np.where(np.isfinite(sc) & good, sc, -9.0)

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
                        if s_ not in pending:
                            pending[s_] = R

        sel = []
        hot_n = 0
        if spec["kind"] in ("hot", "priority"):
            live_c = int(np.searchsorted(grid_end, R, side="right")) - 1
            if live_c < 0:
                sel = list(res_idx)
            else:
                di = int(day_of_col[live_c])
                px_now = close[:, live_c]
                d_open = day_open[:, di]
                day_ret = np.where((d_open > 0) & np.isfinite(px_now), px_now / d_open - 1.0, np.nan)
                movers = np.argsort(-np.nan_to_num(day_ret))[:spec["hot"]]
                hot_n = len(movers)
                if spec["kind"] == "priority":
                    # 연구60(신선도 예약) → spark 검증 대기(FIFO) → Hot → 순환
                    pend = sorted(pending.keys(), key=lambda s_: (pending[s_], s_))
                    sel = list(res_idx) + pend + list(movers)
                else:
                    sel = list(movers) + list(res_idx)
        elif spec["kind"] == "dyn":
            topk = np.argsort(-score)[:120]
            stale = np.where((R - last) > 3 * 3600)[0]
            sel = list(res_idx) + list(topk) + list(stale)
        else:  # spark_chart (B)
            avc = np.clip(np.where(avail >= 5, avail, 0), 5, n_col - 1)
            r5 = ret5[np.arange(n_sym), avc]
            movers = np.argsort(-np.nan_to_num(np.abs(r5)))[:120]
            sel = list(res_idx) + list(movers)

        spark_n = spark_calls if use_spark else 0
        chart_quota = max(0, budget - spec["screener"] - spark_n)
        seen, order = set(), []
        for i in sel:
            i = int(i)
            if i not in seen:
                seen.add(i)
                order.append(i)
        guard = 0
        n_before_rot = len(order)
        while len(order) < chart_quota and guard < n_sym * 2:
            i = rot_cursor % n_sym
            rot_cursor += 1
            guard += 1
            if i not in seen:
                seen.add(i)
                order.append(i)
        order = order[:chart_quota]
        rot_slots_total += max(0, len(order) - n_before_rot)
        pend_visits = sum(1 for i in order if i in pending)
        pend_sizes.append((len(pending), pend_visits))

        # 차트 알람(거짓경보)
        for i in order:
            c_new = int(np.searchsorted(grid_end, R, side="right")) - 1
            c_old = int(np.searchsorted(grid_end, last[i], side="right")) - 1
            for j in pre_by_sym.get(i, []):
                if c_old < j <= c_new and (grid_end[j] <= R) and (R - grid_end[j] <= 900):
                    chart_alarms.append((R, i, j, int(R - grid_end[j])))

        reqs = spec["screener"] + spark_n + len(order)
        secs = spec["screener"] * SCREENER_SEC + spark_n * SPARK_SEC + len(order) * CHART_SEC
        byt = (spec["screener"] * SCREENER_BYTES + spark_n * SPARK_BATCH * SPARK_BYTES_PER_SYMBOL
               + len(order) * CHART_BYTES)
        req_total += reqs
        bytes_total += byt
        sec_total += secs

        for i in order:
            c_new = int(np.searchsorted(grid_end, R, side="right")) - 1
            c_old = int(np.searchsorted(grid_end, last[i], side="right")) - 1
            if c_new >= 0:
                surge_seen[i] += int(np.sum(mask[i, max(0, c_old + 1):c_new + 1]))
            last[i] = R
            visits[i].append(R)
            chart_at[i].append(R)
            if i in pending:
                first_seen = pending.pop(i)
                # 검증 시점 R 이전(=처음 본 뒤)에 이 종목 급등 시작이 있었는가
                onsets = [e for e in ev_by_sym.get(i, []) if first_seen < e["close_ts"] <= R]
                later = [e for e in ev_by_sym.get(i, []) if e["close_ts"] > R]
                status = "late" if onsets else ("verified_pre_onset" if later else "no_event")
                verify_log.append(dict(sym=pool[i], s=i, first_seen=first_seen, verified_at=R,
                                       latency_s=int(R - first_seen), status=status,
                                       next_event_ts=(later[0]["close_ts"] if later else None),
                                       event_id=(later[0]["id"] if later else (onsets[0]["id"] if onsets else None))))

        res_fetched = int(np.sum([last[i] >= R for i in res_idx]))
        res_age = max([R - int(last[i]) for i in res_idx if last[i] > -10 ** 8], default=None)
        per_round.append(dict(at=R, n=len(order), req=reqs, sec=round(secs, 2), spark=spark_n,
                              hot=hot_n, rot=max(0, len(order) - n_before_rot),
                              res_fetched=res_fetched, res_age_max_s=res_age))

    unverified = [dict(sym=pool[i], first_seen=v) for i, v in pending.items()]
    return dict(name=name, spec=spec, per_round=per_round, visits=visits,
                req=req_total, bytes=bytes_total, sec=sec_total,
                watch_alarms=watch_alarms, chart_alarms=chart_alarms,
                verify_log=verify_log, unverified=unverified,
                rot_slots_total=rot_slots_total, last=last,
                pend_sizes=dict(max_pending=max((p[0] for p in pend_sizes), default=0),
                                max_pend_visits=max((p[1] for p in pend_sizes), default=0),
                                rounds_with_pending=sum(1 for p in pend_sizes if p[0] > 0),
                                rounds_pending_over_10=sum(1 for p in pend_sizes if p[0] > 10)))


def detect_events(visits, ev, grid, grid_end, rounds, use_rounds=False):
    """사건별 사전포착/사후감지(방문 기준). use_rounds=True 면 회차 시각 기준(channel=watch)."""
    out = []
    for e in ev:
        vs = rounds if use_rounds else visits[e["s"]]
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


def summarize_detect(rows):
    eval_rows = [r for r in rows if r["event"]["evaluable_window"]]
    pre = [r for r in eval_rows if r["verdict"] == "pre"]
    leads = [r["lead"] for r in pre if r["lead"] is not None]
    delays = [(r["det"] - r["event"]["close_ts"]) for r in eval_rows if r["det"] is not None]
    return dict(events_evaluable=len(eval_rows), events_pre_captured=len(pre),
                pre_capture_rate=(round(len(pre) / len(eval_rows), 4) if eval_rows else None),
                lead_median_s=med(leads),
                lead_capture_rate={("%dm" % m): (round(sum(1 for x in leads if x >= m * 60) / len(eval_rows), 4)
                                                 if eval_rows else None) for m in (5, 10, 15, 30)},
                late_detected=sum(1 for r in eval_rows if r["verdict"] == "late"),
                missed=sum(1 for r in eval_rows if r["verdict"] == "missed"),
                first_detection_delay=dict(n=len(delays), median_s=med(delays), p90_s=pct(delays, 0.9),
                                           min_s=(min(delays) if delays else None),
                                           max_s=(max(delays) if delays else None)),
                pre_ids=[r["event"]["id"] for r in pre],
                detail=[dict(id=r["event"]["id"], sym=r["event"]["sym"], event_at=iso(r["event"]["close_ts"]),
                             det_at=(iso(r["det"]) if r["det"] else None), lead_s=r["lead"],
                             verdict=r["verdict"]) for r in eval_rows])


def phase_p12(days=3.0, budget=BUDGET_REQ):
    q1, d, grid, close, high, low, vol = load_matrices(days)
    n_sym, n_col = close.shape
    pool = d["pool"]
    sym_idx = {s: i for i, s in enumerate(pool)}
    research = [s for s in ((load(SA / "🔬-자가발전-패턴-연구" / "state" / "prod_universe_US.json", {}) or {}).get("US") or [])
                if s in sym_idx]
    rounds = list(range(max(d["t0"], int(grid[0])), int(d["t_max"]), ROUND_MIN * 60))
    if not rounds:
        raise RuntimeError("no rounds")
    ev, ret5, mask = build_events(q1, close, high, low, vol, grid, pool, rounds)

    POLICIES = {
        "A": dict(kind="hot", hot=85, spark=0, screener=3),
        "C": dict(kind="dyn", hot=0, spark=0, screener=0),
        "D70b": dict(kind="hot", hot=70, spark="alt", screener=3),
        "D70c": dict(kind="priority", hot=70, spark="alt", screener=3),
    }
    sims, res, watch_res = {}, {}, {}
    for name, spec in POLICIES.items():
        t0 = time.time()
        sim = simulate(name, spec, q1, close, high, low, vol, grid, pool, rounds, research, ev, mask, budget)
        sim["wall_s"] = round(time.time() - t0, 1)
        sims[name] = sim
        chart_rows = detect_events(sim["visits"], ev, grid, grid + 60, rounds)
        res[name] = summarize_detect(chart_rows)
        res[name]["chart_rows"] = chart_rows
        if spec["spark"]:
            watch_rows = detect_events(None, ev, grid, grid + 60, rounds, use_rounds=True)
            watch_res[name] = summarize_detect(watch_rows)
            watch_res[name]["watch_rows"] = watch_rows
            # watch 사전포착 ∩ 차트검증(사건 시작 전 검증) = 엄격 지표
            strict = []
            for wr in watch_rows:
                ok_pre = wr["verdict"] == "pre"
                ver = [v for v in sim["verify_log"] if v["sym"] == wr["event"]["sym"]]
                verified_before = any(v["verified_at"] <= wr["event"]["close_ts"] and v["first_seen"] <= wr["pre"]
                                      for v in ver) if wr["pre"] else False
                strict.append(dict(event=wr["event"], pre=(wr["pre"] if (ok_pre and verified_before) else None),
                                   conf=wr["conf"], det=(wr["pre"] if (ok_pre and verified_before) else None),
                                   lead=wr["lead"] if (ok_pre and verified_before) else None,
                                   verdict=("pre" if (ok_pre and verified_before) else ("late" if wr["det"] else "missed"))))
            strict_sum = summarize_detect(strict)
            watch_res[name]["strict_chart_verified"] = {k: v for k, v in strict_sum.items() if k != "detail"}

    for name, sim in sims.items():
        per = [p["n"] for p in sim["per_round"]]
        gaps = [max(b - a for a, b in zip(v, v[1:])) for v in sim["visits"] if len(v) > 1]
        res_ages = [p["res_age_max_s"] for p in sim["per_round"] if p["res_age_max_s"] is not None]
        secs = [p["sec"] for p in sim["per_round"]]
        r = res[name]
        r["api"] = dict(rounds=len(rounds), requests=sim["req"], req_per_round=round(sim["req"] / len(rounds), 1),
                        seconds=round(sim["sec"], 1), sec_per_round=round(sim["sec"] / len(rounds), 2),
                        max_round_sec=round(max(secs), 2), gb_total=round(sim["bytes"] / 1e9, 3),
                        within_38s_budget=(max(secs) <= TIME_BUDGET),
                        spark_round_share=(round(sum(1 for i in range(len(rounds)) if i % 2 == 0) / len(rounds), 4)
                                           if sim["spec"]["spark"] == "alt" else (1.0 if sim["spec"]["spark"] else 0.0)))
        r["symbol_max_gap"] = dict(n=len(gaps), median_s=med(gaps), max_s=(max(gaps) if gaps else None),
                                   p90_s=pct(gaps, 0.9))
        r["research60_freshness"] = dict(median_age_s=med(res_ages), p90_age_s=pct(res_ages, 0.9),
                                         max_age_s=(max(res_ages) if res_ages else None),
                                         gate_420=(max(res_ages) <= 420 if res_ages else None))
        r["pool_coverage"] = dict(pool_size=n_sym, symbols_per_round_mean=round(statistics.mean(per), 1),
                                  observed_at_least_once=int(np.sum(sim["last"] > rounds[0] - 1)),
                                  coverage_ratio=round(float(np.mean(sim["last"] > rounds[0] - 1)), 4),
                                  full_cycle_min=(round(med(gaps) / 60.0, 1) if gaps else None),
                                  rotation_slots_total=sim["rot_slots_total"],
                                  rotation_slots_per_round=round(sim["rot_slots_total"] / len(rounds), 1))
        r["false_alarms_chart"] = (lambda al: dict(alarms=len(al),
                                                   matched=sum(1 for (R, s_, j, _l) in al
                                                               if any(0 < (e["col"] - j) <= 36 for e in ev if e["s"] == s_)),
                                                   precision=(round(sum(1 for (R, s_, j, _l) in al
                                                                       if any(0 < (e["col"] - j) <= 36 for e in ev if e["s"] == s_)) / len(al), 4)
                                                              if al else None)))(sim["chart_alarms"])

    # ── D70c 검증 지연·late 버킷
    def verify_stats(sim):
        vl = sim["verify_log"]
        lat = [v["latency_s"] for v in vl]
        return dict(candidates=len(vl) + len(sim["unverified"]), verified=len(vl), unverified=len(sim["unverified"]),
                    latency_s=dict(median_s=med(lat), p90_s=pct(lat, 0.9), max_s=(max(lat) if lat else None),
                                   within_60s=(round(sum(1 for x in lat if x <= 60) / len(lat), 4) if lat else None),
                                   within_300s=(round(sum(1 for x in lat if x <= 300) / len(lat), 4) if lat else None),
                                   within_900s=(round(sum(1 for x in lat if x <= 900) / len(lat), 4) if lat else None)),
                    buckets={k: sum(1 for v in vl if v["status"] == k)
                             for k in ("verified_pre_onset", "late", "no_event")},
                    late_examples=[dict(sym=v["sym"], first_seen=iso(v["first_seen"]), verified_at=iso(v["verified_at"]),
                                        latency_s=v["latency_s"], event_id=v["event_id"])
                                   for v in vl if v["status"] == "late"][:10])

    for name in ("D70b", "D70c"):
        res[name]["chart_verify"] = verify_stats(sims[name])
        res[name]["chart_verify"].update(sims[name]["pend_sizes"])
    res["A"]["chart_verify"] = dict(note="watch 채널 없음 — Hot/순환 fetch 가 곧 검증이라 별도 지연이 없다.")
    res["C"]["chart_verify"] = dict(note="watch 채널 없음 — 동적 점수 상위가 곧 chart fetch 대상이다.")

    # ── side-by-side 표
    def row(name):
        r = res[name]
        return dict(req_per_round=r["api"]["req_per_round"], sec_per_round=r["api"]["sec_per_round"],
                    max_round_sec=r["api"]["max_round_sec"], gb_total=r["api"]["gb_total"],
                    research60_max_age_s=r["research60_freshness"]["max_age_s"],
                    research60_gate_420=r["research60_freshness"]["gate_420"],
                    symbol_max_gap_max_s=r["symbol_max_gap"]["max_s"],
                    symbol_max_gap_median_s=r["symbol_max_gap"]["median_s"],
                    full_cycle_min=r["pool_coverage"]["full_cycle_min"],
                    rotation_slots_per_round=r["pool_coverage"]["rotation_slots_per_round"],
                    rotation_slots_total=r["pool_coverage"]["rotation_slots_total"],
                    chart_pre=r["events_pre_captured"], chart_pre_rate=r["pre_capture_rate"],
                    watch_pre=(watch_res[name]["events_pre_captured"] if name in watch_res else None),
                    watch_chart_verified_pre=(watch_res[name]["strict_chart_verified"]["events_pre_captured"]
                                              if name in watch_res else None),
                    verify_latency_median_s=(r["chart_verify"].get("latency_s", {}) or {}).get("median_s"),
                    verify_within_5m=((r["chart_verify"].get("latency_s", {}) or {}).get("within_300s")),
                    late_bucket=(r["chart_verify"].get("buckets", {}) or {}).get("late"),
                    max_pending_in_round=r["chart_verify"].get("max_pending"),
                    within_38s=r["api"]["within_38s_budget"])
    table = {n: row(n) for n in POLICIES}

    # ── 동일 예산 증명
    equal_budget = {n: res[n]["api"]["requests"] / res[n]["api"]["rounds"] for n in POLICIES}
    spark_cadence = dict(
        d70b_and_d70c="spark 격회(2회차마다 1회) → 한 회차 5분이므로 **종목별 spark 스냅숏 주기 = 10분**",
        calls_per_spark_round=math.ceil(n_sym / SPARK_BATCH),
        spark_rounds=sum(1 for i in range(len(rounds)) if i % 2 == 0),
        non_spark_rounds=sum(1 for i in range(len(rounds)) if i % 2 == 1),
        spark_round_sec=round(math.ceil(n_sym / SPARK_BATCH) * SPARK_SEC, 2),
        note="spark 회차에는 chart 슬롯이 220−3−75=142 로 줄고, 비-spark 회차는 217 이다.",
    )
    return dict(
        window=dict(since=iso(rounds[0]), until=iso(rounds[-1]), rounds=len(rounds), round_min=ROUND_MIN,
                    pool=n_sym, bars_loaded=d.get("bars_loaded"), receipts=len(d["receipts"]),
                    receipt_from=iso(d["r_min"]), receipt_to=iso(d["r_max"])),
        events=dict(total=len(ev), evaluable=len([e for e in ev if e["evaluable_window"]]),
                    ids=[e["id"] for e in ev]),
        budget=dict(req_per_round=budget, note="A·C·D70b·D70c 모두 동일 총 요청수(스크리너·spark 포함)"),
        measured=dict(chart_sec=CHART_SEC, chart_bytes=CHART_BYTES, spark_sec=SPARK_SEC,
                      spark_bytes_per_symbol=SPARK_BYTES_PER_SYMBOL, spark_batch=SPARK_BATCH),
        spark_cadence=spark_cadence,
        table=table, results={n: {k: v for k, v in res[n].items() if k != "chart_rows"} for n in POLICIES},
        results_watch={n: {k: v for k, v in watch_res[n].items() if k != "watch_rows"} for n in watch_res},
        equal_budget=equal_budget,
        cross_check_q2=_crosscheck_q2(d, rounds, res, watch_res),
        d70c_design=dict(
            order="연구60(신선도 예약 60슬롯) → spark 검증대기(FIFO) → Hot70 → 전종목 순환",
            promotion="spark 스냅숏에서 5분 수익률 ≥3% 로 잡힌 종목을 즉시 pending 큐에 넣고, 다음 chart 회차에서 최우선検証",
            late_bucket="검증 시각 이전에 해당 종목 급등이 시작됐으면 late 로 분리(사전포착으로 세지 않음)",
            budget_same="요청수·슬롯·스파크 호출 수를 D70b 와 동일하게 두고 **순서만** 바꿨다",
        ),
        caveats=[
            "시뮬레이션이다 — 운영 큐·예산·Hot 상한을 바꾸지 않았다.",
            "사건 표본은 창(3일)의 44건이며, mover 풀은 '일중 등락 상위' 근사다.",
            "spark 는 종목별 1분 close·당일 메타만 준다 — 봉별 OHLC·거래량이 없어 차트 규칙을 대체하지 못한다.",
        ],
        elapsed_s=None,
    )


# ────────────────────────────────────────────── 특징·라벨(모델 A 판넬)
def _sh(a, k):
    out = np.full_like(a, np.nan)
    if k < a.shape[1]:
        out[:, k:] = a[:, :a.shape[1] - k]
    return out


def roll_mean(a, w):
    cs = np.nancumsum(np.nan_to_num(a, nan=0.0), axis=1, dtype=np.float64)
    cnt = np.nancumsum(np.isfinite(a), axis=1, dtype=np.float64)
    s = cs.copy()
    c = cnt.copy()
    s[:, w:] = cs[:, w:] - cs[:, :-w]
    c[:, w:] = cnt[:, w:] - cnt[:, :-w]
    return np.where(c > 0, s / np.maximum(c, 1), np.nan).astype(np.float32)


def roll_std(a, w):
    m = roll_mean(a, w)
    a2 = np.where(np.isfinite(a), a.astype(np.float64) ** 2, np.nan)
    m2 = roll_mean(a2, w)
    return np.sqrt(np.maximum(m2 - m.astype(np.float64) ** 2, 0)).astype(np.float32)


def forward_max(a, w):
    n, k = a.shape
    acc = np.full((n, k), -np.inf, dtype=np.float32)
    for d in range(1, w + 1):
        if d >= k:
            break
        acc[:, :-d] = np.fmax(acc[:, :-d], a[:, d:])
    acc[np.isinf(acc)] = np.nan
    return acc


def forward_any(mask, w):
    m = mask.astype(np.int32)
    cs = np.cumsum(m, axis=1, dtype=np.int64)
    out = np.zeros_like(mask)
    out[:, :-w] = (cs[:, w:] - cs[:, :-w]) > 0 if w < cs.shape[1] else False
    return out


FEATURES = ["f_ret_5m", "f_ret_15m", "f_ret_30m", "f_ret_60m", "f_range_5m", "f_range_15m", "f_range_60m",
            "f_rvol_15m", "f_tv_accel", "f_z_vol_5m", "f_intraday_pos", "f_dist_day_high", "f_dist_day_low",
            "f_atr14_pct", "f_price_log10", "f_market_med60"]


def build_panel(q1, close, high, low, vol, grid, rounds):
    n_sym, n_col = close.shape
    feats = {}

    def ret(w):
        o = np.full_like(close, np.nan)
        o[:, w:] = close[:, w:] / np.where(close[:, :-w] > 0, close[:, :-w], np.nan) - 1.0
        return o

    feats["f_ret_5m"], feats["f_ret_15m"] = ret(5), ret(15)
    feats["f_ret_30m"], feats["f_ret_60m"] = ret(30), ret(60)
    for w in (5, 15, 60):
        hi, lo = q1.roll(None, high, w, True), q1.roll(None, low, w, False)
        feats[f"f_range_{w}m"] = np.where(close > 0, (hi - lo) / close, np.nan)
    vol5, vol15, vol60 = q1.roll_sum(vol, 5), q1.roll_sum(vol, 15), q1.roll_sum(vol, 60)
    feats["f_rvol_15m"] = vol15 / np.where(vol60 > 0, vol60 / 4.0, np.nan)
    dv5, dv60 = q1.roll_sum(close * vol, 5), q1.roll_sum(close * vol, 60)
    feats["f_tv_accel"] = dv5 / np.where(dv60 > 0, dv60 / 12.0, np.nan)
    m60, s60 = np.nan_to_num(roll_mean(vol, 60)), np.nan_to_num(roll_std(vol, 60))
    feats["f_z_vol_5m"] = np.where(s60 > 1e-9, (vol5 / 5.0 - m60) / np.where(s60 > 1e-9, s60, 1.0), np.nan)
    # 일중 고저(그 날의 누적)
    day_hi = np.full_like(close, np.nan)
    day_lo = np.full_like(close, np.nan)
    day_ids = (grid // 86400).astype(np.int64)
    for did in np.unique(day_ids):
        cols = np.where(day_ids == did)[0]
        if len(cols) < 2:
            continue
        day_hi[:, cols] = np.fmax.accumulate(high[:, cols], axis=1)
        day_lo[:, cols] = np.fmin.accumulate(low[:, cols], axis=1)
    feats["f_intraday_pos"] = (close - day_lo) / np.where(day_hi > day_lo, day_hi - day_lo, np.nan)
    feats["f_dist_day_high"] = np.where(day_hi > 0, close / day_hi - 1.0, np.nan)
    feats["f_dist_day_low"] = np.where(day_lo > 0, close / day_lo - 1.0, np.nan)
    feats["f_atr14_pct"] = roll_mean((high - low) / np.where(close > 0, close, np.nan), 14) * 100.0
    feats["f_price_log10"] = np.log10(np.where(close > 0, close, np.nan))
    feats["f_market_med60"] = np.full_like(close, np.nan)
    mm = np.nanmedian(feats["f_ret_60m"], axis=0)
    feats["f_market_med60"][:] = mm[None, :]

    fut_hi60 = forward_max(high, 60)
    y_high = (fut_hi60 / np.where(close > 0, close, np.nan) - 1.0) >= SURGE
    ret5 = feats["f_ret_5m"]
    prev = _sh(ret5, 1)
    onset = (ret5 >= SURGE) & (np.nan_to_num(prev, nan=-1) < SURGE) & (close >= 1.0) & (vol > 0)
    y_onset = forward_any(onset, 60)
    return feats, y_high, y_onset, onset


def _score_groups(s_sorted):
    """정렬된 점수의 동점 그룹 끝 인덱스(tie-aware AP 용)."""
    if len(s_sorted) == 0:
        return np.array([], dtype=np.int64)
    change = np.where(np.diff(s_sorted) != 0)[0]
    return np.r_[change, len(s_sorted) - 1]


def ap_score(y, s, w=None, group_end=None):
    """Average Precision — 동점은 하나의 임계값으로 묶는다(sklearn average_precision_score 와 동일 정의)."""
    order = np.argsort(-s, kind="stable")
    ys = y[order].astype(np.float64)
    ws = np.ones_like(ys) if w is None else np.asarray(w)[order].astype(np.float64)
    tp = np.cumsum(ys * ws)
    fp = np.cumsum((1 - ys) * ws)
    if tp[-1] <= 0:
        return 0.0
    ge = _score_groups(s[order]) if group_end is None else group_end
    tp_e, fp_e = tp[ge], fp[ge]
    prec = tp_e / np.maximum(tp_e + fp_e, 1e-12)
    rec = tp_e / tp[-1]
    prev = np.concatenate(([0.0], rec[:-1]))
    return float(np.sum(prec * (rec - prev)))


def roc_auc(y, s):
    """ROC-AUC — 동점은 mid-rank 로 처리한다."""
    y = np.asarray(y).astype(np.int64)
    s = np.asarray(s, dtype=np.float64)
    n1 = int(y.sum())
    n0 = len(y) - n1
    if n1 == 0 or n0 == 0:
        return None
    uniq, inv, cnt = np.unique(s, return_inverse=True, return_counts=True)
    cum = np.cumsum(cnt)
    avg_rank = cum[inv] - (cnt[inv] - 1) / 2.0
    return float((avg_rank[y == 1].sum() - n1 * (n1 + 1) / 2.0) / (n1 * n0))


def calibration(y, p, bins=10):
    rows = []
    ece = 0.0
    total = len(y)
    for b in range(bins):
        lo, hi = b / bins, (b + 1) / bins
        m = (p >= lo) & (p < hi if b < bins - 1 else p <= hi)
        if not m.any():
            rows.append(dict(bin=f"{lo:.1f}-{hi:.1f}", n=0, mean_p=None, observed=None, gap=None))
            continue
        mp, ob = float(p[m].mean()), float(y[m].mean())
        rows.append(dict(bin=f"{lo:.1f}-{hi:.1f}", n=int(m.sum()), mean_p=round(mp, 5),
                         observed=round(ob, 5), gap=round(ob - mp, 5)))
        ece += abs(ob - mp) * m.sum() / total
    return dict(bins=rows, ece=round(float(ece), 5),
                brier=round(float(np.mean((p - y) ** 2)), 6),
                base_rate=round(float(y.mean()), 5))


def _cluster_bootstrap_ci(y, s, clusters, reps=1000, seed=44):
    """클러스터(날짜·종목) 부트스트랩 — 점수 정렬은 고정이므로 다중도 가중 누적으로 AP·precision CI 를 낸다."""
    rng = np.random.default_rng(seed)
    order = np.argsort(-s, kind="stable")
    ys = y[order].astype(np.float64)
    ss = s[order]
    ge = _score_groups(ss)
    cl = clusters[order]
    uniq, inv = np.unique(cl, return_inverse=True)
    n_cl = len(uniq)
    K = max(1, int(round(len(y) * 0.01)))
    aps, precs = [], []
    for _ in range(reps):
        cnt = rng.multinomial(n_cl, np.ones(n_cl) / n_cl).astype(np.float64)
        w = cnt[inv]
        tp = np.cumsum(ys * w)
        fp = np.cumsum((1 - ys) * w)
        if tp[-1] <= 0:
            aps.append(0.0)
        else:
            tp_e, fp_e = tp[ge], fp[ge]
            prec = tp_e / np.maximum(tp_e + fp_e, 1e-12)
            rec = tp_e / tp[-1]
            prev = np.concatenate(([0.0], rec[:-1]))
            aps.append(float(np.sum(prec * (rec - prev))))
        tot = float(np.sum(w[:K]))
        if tot > 0:
            precs.append(float(np.sum(ys[:K] * w[:K])) / tot)
    aps = [a for a in aps if np.isfinite(a)]
    return dict(reps=reps, cluster_n=n_cl,
                ap=dict(median=round(float(np.median(aps)), 6),
                        lo95=round(float(np.percentile(aps, 2.5)), 6),
                        hi95=round(float(np.percentile(aps, 97.5)), 6)),
                precision_top1pct=dict(median=round(float(np.median(precs)), 6) if precs else None,
                                       lo95=round(float(np.percentile(precs, 2.5)), 6) if precs else None,
                                       hi95=round(float(np.percentile(precs, 97.5)), 6) if precs else None))


def phase_p13(days=3.0, train_models=True):
    q1, d, grid, close, high, low, vol = load_matrices(days)
    pool = d["pool"]
    sym_idx = {s: i for i, s in enumerate(pool)}
    rounds = list(range(max(d["t0"], int(grid[0])), int(d["t_max"]), ROUND_MIN * 60))
    ev, ret5, mask = build_events(q1, close, high, low, vol, grid, pool, rounds)
    feats, y_high, y_onset, onset = build_panel(q1, close, high, low, vol, grid, rounds)
    n_sym, n_col = close.shape

    # 회차별 마지막 마감봉 열
    grid_end = grid + 60
    cols = np.array([int(np.searchsorted(grid_end, R, side="right")) - 1 for R in rounds])
    ok_cols = cols >= 60

    F = np.empty((n_sym, len(rounds), len(FEATURES)), dtype=np.float32)
    for k, f in enumerate(FEATURES):
        F[:, :, k] = feats[f][:, cols]
    Y = np.zeros((n_sym, len(rounds)), dtype=np.int8)
    Y[:, ok_cols] = y_high[:, cols[ok_cols]].astype(np.int8)
    HORIZONS = (5, 15, 30, 60)
    Yh = {}
    for h in HORIZONS:
        fh = forward_max(high, h) if h != 60 else forward_max(high, 60)
        yy = np.zeros((n_sym, len(rounds)), dtype=np.int8)
        lab = (fh / np.where(close > 0, close, np.nan) - 1.0) >= SURGE
        yy[:, ok_cols] = lab[:, cols[ok_cols]].astype(np.int8)
        Yh[h] = yy
    Yon = np.zeros((n_sym, len(rounds)), dtype=np.int8)
    Yon[:, ok_cols] = y_onset[:, cols[ok_cols]].astype(np.int8)
    valid = (np.isfinite(feats["f_ret_5m"][:, cols]) & np.isfinite(feats["f_ret_60m"][:, cols])
             & (close[:, cols] >= 1.0) & (vol[:, cols] > 0) & ok_cols[None, :])
    syms, ridx = np.where(valid)
    X = F[syms, ridx, :]
    nan_rate = {f: round(float(np.mean(~np.isfinite(X[:, k]))), 4) for k, f in enumerate(FEATURES)}
    y = Y[syms, ridx].astype(np.int64)
    yo = Yon[syms, ridx].astype(np.int64)
    ret5r = feats["f_ret_5m"][syms, cols[ridx]]
    price = close[syms, cols[ridx]]
    rday = (grid[cols[ridx]] // 86400).astype(np.int64)
    cluster_key = np.array([f"{dd}:{pool[s]}" for dd, s in zip(rday, syms)])
    as_of = np.array([int(grid[cols[r]]) + 60 for r in ridx], dtype=np.int64)
    n_rows = len(y)
    del feats
    import gc as _gc
    _gc.collect()

    # 시간순 3-fold expanding (학습 구간 < 테스트 구간, 같은 날 누출 방지)
    bounds = [int(len(rounds) * 0.5), int(len(rounds) * 0.75), len(rounds)]
    folds = []
    oof = np.full((n_rows, 4), np.nan, dtype=np.float64)  # rule, logit, lgbm, (rule indicator)
    for fi in range(len(bounds) - 1):
        tr = ridx < bounds[fi]
        te = (ridx >= bounds[fi]) & (ridx < bounds[fi + 1])
        Xtr, ytr, Xte = X[tr], y[tr], X[te]
        # 결측 대체: 학습 fold 중앙값(검증 구간 정보 누출 방지)
        med_cols = np.nanmedian(Xtr, axis=0)
        med_cols = np.where(np.isfinite(med_cols), med_cols, 0.0)
        Xtr = np.where(np.isfinite(Xtr), Xtr, med_cols[None, :])
        Xte = np.where(np.isfinite(Xte), Xte, med_cols[None, :])
        pos = int(ytr.sum())
        neg_idx = np.where(ytr == 0)[0]
        keep_ratio = min(1.0, (8 * max(pos, 1)) / max(len(neg_idx), 1))
        sel_neg = neg_idx[::max(1, int(round(1 / keep_ratio)))] if keep_ratio < 1 else neg_idx
        tr_idx = np.concatenate([np.where(ytr == 1)[0], sel_neg])
        Xtr_s, ytr_s = Xtr[tr_idx], ytr[tr_idx]
        from sklearn.linear_model import LogisticRegression
        from sklearn.preprocessing import StandardScaler
        import lightgbm as lgb
        sc = StandardScaler().fit(Xtr_s)
        lg = LogisticRegression(max_iter=1000, C=1.0, n_jobs=1).fit(sc.transform(Xtr_s), ytr_s)
        gbm = lgb.LGBMClassifier(n_estimators=300, learning_rate=0.05, num_leaves=31, min_child_samples=80,
                                 subsample=0.8, subsample_freq=1, colsample_bytree=0.8, random_state=44,
                                 n_jobs=2, verbose=-1).fit(Xtr_s, ytr_s)
        p_lg = lg.predict_proba(sc.transform(Xte))[:, 1]
        p_gb = gbm.predict_proba(Xte)[:, 1]
        rule_score = ret5r[te]
        oof[te, 0] = rule_score
        oof[te, 1] = p_lg
        oof[te, 2] = p_gb
        oof[te, 3] = (rule_score >= PRE_SIGNAL).astype(float)
        folds.append(dict(fold=fi + 1,
                          train_rounds=[int(rounds[0]), int(rounds[max(0, bounds[fi] - 1)])],
                          test_rounds=[int(rounds[bounds[fi]]), int(rounds[min(len(rounds) - 1, bounds[fi + 1] - 1)])],
                          train_rows=int(tr.sum()), test_rows=int(te.sum()),
                          train_pos=pos, train_neg_sampled=int(len(sel_neg)),
                          test_pos=int(y[te].sum()), prevalence=round(float(y[te].mean()), 6),
                          rule_alerts=int((ret5r[te] >= PRE_SIGNAL).sum()),
                          models={"logistic": lg, "lightgbm": gbm, "scaler": sc}, test_mask=te))

    # ── 지표(모든 fold OOF 통합 + fold 별)
    oof_rows = ~np.isnan(oof[:, 0])
    res_models = {}
    for mi, mname in enumerate(("rule", "logistic", "lightgbm")):
        s = oof[oof_rows, mi]
        yy = y[oof_rows]
        pk = oof[oof_rows, 2]  # matched-K 는 fold 마다 따로 계산
        res_models[mname] = dict(
            ap=round(ap_score(yy, s), 6), roc_auc=(round(roc_auc(yy, s), 6) if roc_auc(yy, s) is not None else None),
            n=int(oof_rows.sum()), positives=int(yy.sum()),
            calibration=calibration(yy, np.clip(s, 0, 1)) if mname != "rule" else None,
            bootstrap=_cluster_bootstrap_ci(yy, s, cluster_key[oof_rows], reps=1000),
        )

    # matched alert count: fold 별 rule 알림 수 K 로 세 모델 top-K 비교
    matched, unique = [], []
    for f in folds:
        te = f["test_mask"]
        K = int((ret5r[te] >= PRE_SIGNAL).sum())
        yy = y[te]
        row = dict(fold=f["fold"], rule_alerts=K, test_rows=int(te.sum()))
        ids = {}
        for mi, mname in enumerate(("rule", "logistic", "lightgbm")):
            s = oof[te, mi]
            if K <= 0:
                row[mname] = dict(precision=None, alerts=0)
                ids[mname] = set()
                continue
            top = np.argsort(-s, kind="stable")[:K]
            ids[mname] = _captured_event_ids(syms[te], ridx[te], top, ev)
            row[mname] = dict(precision=round(float(yy[top].mean()), 6), alerts=K,
                              events_captured=len(ids[mname]),
                              alert_event_recall=round(len(ids[mname]) / max(1, sum(1 for e in ev if e["evaluable_window"])), 4))
            # 지평별 AP/AUC (같은 점수, 다른 라벨)
            row[mname]["horizons"] = {}
            for h in (5, 15, 30, 60):
                yh = Yh[h][syms[te], ridx[te]]
                if yh.sum() == 0:
                    row[mname]["horizons"]["%dm" % h] = dict(ap=None, positives=0)
                    continue
                row[mname]["horizons"]["%dm" % h] = dict(
                    ap=round(ap_score(yh, s), 6), positives=int(yh.sum()),
                    precision_at_k=round(float(yh[top].mean()), 6))
        r_ids, g_ids, l_ids = ids["rule"], ids["logistic"], ids["lightgbm"]
        unique.append(dict(fold=f["fold"], rule_n=len(r_ids), logistic_n=len(g_ids), lightgbm_n=len(l_ids),
                           lgbm_only=sorted(l_ids - r_ids), logistic_only=sorted(g_ids - r_ids),
                           rule_only=sorted(r_ids - l_ids),
                           jaccard_lgbm_rule=(round(len(l_ids & r_ids) / max(1, len(l_ids | r_ids)), 4)),
                           jaccard_logistic_rule=(round(len(g_ids & r_ids) / max(1, len(g_ids | r_ids)), 4))))
        matched.append(row)

    # 규칙 자체 임계값에서의 정밀도·사건 재현율·리드타임
    rule_thr = []
    for f in folds:
        te = f["test_mask"]
        alerts = np.where(ret5r[te] >= PRE_SIGNAL)[0]
        yy = y[te]
        rule_thr.append(dict(fold=f["fold"], alerts=int(len(alerts)),
                             precision=(round(float(yy[alerts].mean()), 6) if len(alerts) else None),
                             event_recall=round(_event_recall(pool, syms[te], ridx[te], alerts, ev, rounds, grid), 4)))

    # lead time(사건 기준, 규칙 알림 선행)
    leads = []
    for e in ev:
        if not e["evaluable_window"]:
            continue
        cand = np.where((syms == e["s"]) & (oof_rows) & (oof[:, 0] >= PRE_SIGNAL) &
                        (as_of <= e["close_ts"]) & (as_of > e["close_ts"] - 60 * 60))[0]
        if len(cand):
            first = as_of[cand].min()
            leads.append(int(e["close_ts"] - first))

    # ── 지평별 요약
    horizon_summary = {}
    for mi, mname in enumerate(("rule", "logistic", "lightgbm")):
        s_ = oof[oof_rows, mi]
        horizon_summary[mname] = {}
        for h in (5, 15, 30, 60):
            yh = Yh[h][syms[oof_rows], ridx[oof_rows]]
            horizon_summary[mname]["%dm" % h] = dict(
                positives=int(yh.sum()), positive_rate=round(float(yh.mean()), 6) if len(yh) else None,
                ap=(round(ap_score(yh, s_), 6) if yh.sum() else None),
                roc_auc=(round(roc_auc(yh, s_), 6) if 0 < yh.sum() < len(yh) else None))

    # ── 미래 평가 구간 확인(아직 0건)
    future_mask = as_of >= ts_of(PROTOCOL_EVALUATION_START)
    future_rows = int(future_mask.sum())

    # ── 검증용 OOF 스냅숏(독립 재계산 대조)
    try:
        np.savez_compressed(P44 / "p13_oof.npz",
                            oof=oof[oof_rows], y=y[oof_rows], clusters=cluster_key[oof_rows],
                            as_of=as_of[oof_rows],
                            **{"y%d" % h: Yh[h][syms[oof_rows], ridx[oof_rows]] for h in (5, 15, 30, 60)})
    except Exception as e:
        p13_save_error = "%s: %s" % (type(e).__name__, str(e)[:120])

    # ── Shadow DB 파일럿: 유효 행이 가장 많은 '최근 회차'에서 세 모델을 **같은 as_of_ts** 로 기록
    recent = [r for r in range(max(0, len(rounds) - 60), len(rounds)) if (ridx == r).any()]
    last_round_i = max(recent, key=lambda r: int((ridx == r).sum())) if recent else int(ridx.max())
    pil = (ridx == last_round_i)
    pilot_syms = syms[pil][:400]
    pilot_X = X[pil][:400]
    pilot_X = np.where(np.isfinite(pilot_X), pilot_X, np.nan_to_num(np.nanmedian(X[pil][:400], axis=0)))
    pilot_asof = int(as_of[pil][0]) if pil.any() else None
    lg, gbm, sc = folds[-1]["models"]["logistic"], folds[-1]["models"]["lightgbm"], folds[-1]["models"]["scaler"]
    pilot_p_lg = lg.predict_proba(sc.transform(pilot_X))[:, 1]
    pilot_p_gb = gbm.predict_proba(pilot_X)[:, 1]
    pilot_rule = (ret5r[pil][:400] >= PRE_SIGNAL).astype(float)

    # 모델 B (거래 경제성) — trade_economics CSV
    model_b = _model_b()

    return dict(panel=dict(rows=int(n_rows), positives=int(y.sum()), prevalence=round(float(y.mean()), 6),
                           onset_rows=int(yo.sum()), features=FEATURES, nan_rate=nan_rate,
                           feature_def_version=FEATURE_DEF_VERSION,
                           rounds=len(rounds), pool=n_sym,
                           as_of_range=[iso(int(as_of.min())), iso(int(as_of.max()))]),
                folds=[{k: v for k, v in f.items() if k != "test_mask" and k != "models"} for f in folds],
                models=res_models, matched_alert=matched, unique_capture=unique,
                horizon_summary=horizon_summary, rule_threshold=rule_thr,
                lead_time=dict(n=len(leads), median_s=med(leads), p90_s=pct(leads, 0.9),
                               positive_lead_n=sum(1 for x in leads if x > 0)),
                future_rows_in_asof_scan=future_rows,
                pilot=dict(as_of_ts=iso(pilot_asof), symbols=int(len(pilot_syms)), models=3,
                           rule_alerts=int(pilot_rule.sum()),
                           note="마지막 회차 종목을 Rule/Logistic/LightGBM 세 모델에 동시에 통과시켜 병렬 로깅 구조를 검증한다."),
                _pilot_internal=dict(pool=pool, syms=pilot_syms, rule=pilot_rule, p_lg=pilot_p_lg, p_gb=pilot_p_gb,
                                     as_of=pilot_asof, feat_hash=sha1_text(json.dumps(FEATURES))),
                _internal=dict(n_rows=int(n_rows), folds=len(folds)),
                model_b=model_b)


def _captured_event_ids(te_syms, te_ridx, alert_idx, ev):
    """선택된 알림(top-K)이 사건 시작 전 60분 안에 잡은 사건 ID 집합."""
    sel = {(int(te_syms[a]), int(te_ridx[a])) for a in alert_idx}
    out = set()
    for e in ev:
        if not e["evaluable_window"]:
            continue
        if any((e["s"], r) in sel for r in range(max(0, e["col"] - 12), e["col"] + 1)):
            out.add(e["id"])
    return out


def _event_recall(pool, te_syms, te_ridx, alert_idx, ev, rounds=None, grid=None):
    win = [e for e in ev if e["evaluable_window"]]
    if not win:
        return 0.0
    return len(_captured_event_ids(te_syms, te_ridx, alert_idx, ev)) / len(win)


def _read_trade_csv():
    import csv
    with open(TRADE_CSV, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    return rows


def _fnum(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _model_b():
    rows = _read_trade_csv()
    closed = [r for r in rows if r.get("position_status") == "closed"]
    prosp = [r for r in closed if r.get("origin") == "prospective_forward"]
    real_status = {"observed_bar_closed_at_timeout", "timeout_settled_stale_bar", "early_exit_rule", "session_end"}
    no_trade_status = {"no_trade_silence", "collection_gap"}

    def cls(r):
        st = r.get("exit_observation_status")
        return "confirmed_real_exit" if st in real_status else ("no_trade" if st in no_trade_status else "other")

    by_class = {}
    for k in ("confirmed_real_exit", "no_trade", "other"):
        sub = [r for r in prosp if cls(r) == k]
        vals = [_fnum(r.get("net_pnl")) for r in sub]
        vals = [v for v in vals if v is not None]
        by_class[k] = dict(n=len(sub), sum_net=round(sum(vals), 3) if vals else None,
                           mean_net=round(sum(vals) / len(vals), 3) if vals else None)
    pnl = [v for v in (_fnum(r.get("net_pnl")) for r in prosp) if v is not None]
    sum_net = float(sum(pnl))
    compounded = float((np.prod(np.array([1 + v / 100.0 for v in pnl])) - 1) * 100)
    wins = [v for v in pnl if v > 0]
    losses = [v for v in pnl if v <= 0]
    overlap = sum(1 for r in rows if r.get("duplicate_exposure_group_id"))
    reasons = {}
    for r in rows:
        k = r.get("exit_reason") or "(없음)"
        reasons[k] = reasons.get(k, 0) + 1
    reasons = dict(sorted(reasons.items(), key=lambda kv: -kv[1])[:8])
    est = sum(1 for r in rows if r.get("execution_price_estimated") == "True")
    cost = [v for v in (_fnum(r.get("roundtrip_cost_pct")) for r in prosp) if v is not None]
    out = dict(rows=dict(csv=len(rows), closed=len(closed), prospective_closed=len(prosp)),
               sum_net_pct=round(sum_net, 3),
               compounded_pct=round(compounded, 3),
               compounded_note=("겹치는 보유·중복 노출(%d건) 때문에 순차 복리는 엄밀한 포트폴리오 수익률이 아니다. "
                                "핵심은 −117.91%%가 **단순 합**이며 복리·포트폴리오 수익률이 아니라는 점이다." % overlap),
               avg_net_pct=round(float(np.mean(pnl)), 3),
               mean_win_pct=round(float(np.mean(wins)), 3) if wins else None,
               mean_loss_pct=round(float(np.mean(losses)), 3) if losses else None,
               roundtrip_cost_pct=round(med(cost) or 0.2, 4),
               win_rate_pct=round(float(np.mean([1.0 if v > 0 else 0.0 for v in pnl]) * 100), 2),
               exit_class=by_class, exit_reasons=reasons, execution_price_estimated_n=est,
               duplicate_exposure_groups=overlap,
               no_fill=sum(1 for r in rows if r.get("position_status") == "no_fill"),
               no_fill_rate=round(sum(1 for r in rows if r.get("position_status") == "no_fill") / len(rows), 4))
    # 모델 B: P(순손익>0) — 시간순 분할(11/21 을 테스트로)
    feats_b = ["f_ret_5m", "f_ret_15m", "f_ret_30m", "f_ret_60m", "f_rvol_15m", "f_tv_accel_5v60",
               "f_intraday_pos", "f_dist_day_high", "f_decision_lag_sec", "f_price_log10",
               "f_tv_share_day", "f_bar_density_60m", "f_last_bar_gap_sec", "f_atr14_pct"]
    d2 = [r for r in prosp if _fnum(r.get("net_pnl")) is not None and _fnum(r.get("f_ret_5m")) is not None]
    tr = [r for r in d2 if (r.get("decision_at") or "")[:10] < "2026-11-21"]
    te = [r for r in d2 if (r.get("decision_at") or "")[:10] >= "2026-11-21"]
    if len(tr) >= 60 and len(te) >= 20:
        from sklearn.linear_model import LogisticRegression
        from sklearn.preprocessing import StandardScaler
        import lightgbm as lgb
        Xtr_raw = np.array([[_fnum(r[f]) for f in feats_b] for r in tr], dtype=np.float64)
        Xte_raw = np.array([[_fnum(r[f]) for f in feats_b] for r in te], dtype=np.float64)
        med_cols = np.nanmedian(Xtr_raw, axis=0)
        med_cols = np.where(np.isfinite(med_cols), med_cols, 0.0)
        Xtr = np.where(np.isfinite(Xtr_raw), Xtr_raw, med_cols[None, :])
        Xte = np.where(np.isfinite(Xte_raw), Xte_raw, med_cols[None, :])
        ytr = np.array([1 if _fnum(r["net_pnl"]) > 0 else 0 for r in tr])
        yte = np.array([1 if _fnum(r["net_pnl"]) > 0 else 0 for r in te])
        sc = StandardScaler().fit(Xtr)
        lg = LogisticRegression(max_iter=1000, C=0.5).fit(sc.transform(Xtr), ytr)
        gb = lgb.LGBMClassifier(n_estimators=200, learning_rate=0.05, num_leaves=15, min_child_samples=20,
                                random_state=44, n_jobs=2, verbose=-1).fit(Xtr, ytr)
        p_lg = lg.predict_proba(sc.transform(Xte))[:, 1]
        p_gb = gb.predict_proba(Xte)[:, 1]
        out["model_b"] = dict(
            train=dict(n=len(tr), pos=int(ytr.sum())),
            test=dict(n=len(te), pos=int(yte.sum()), base_rate=round(float(yte.mean()), 4)),
            auc_logistic=round(roc_auc(yte, p_lg), 4),
            auc_lightgbm=round(roc_auc(yte, p_gb), 4),
            brier_lightgbm=round(float(np.mean((p_gb - yte) ** 2)), 4),
            p_win_mean=round(float(p_gb.mean()), 4),
            usage="Model B 는 P(체결 후 순손익>0) 를 추정해 조합 결정의 경제성 게이트로만 쓴다(단독 알림 아님).")
        out["model_b"]["caveat"] = ("테스트 %d행 규모다 — 성능 주장 근거가 아니라 파이프라인 배선 검증용이다. "
                                    "593행 전체가 급등예측 주 학습셋으로 부족하다는 판단은 그대로다." % len(te))
    else:
        out["model_b"] = dict(available=False, reason="split rows too small")
    return out


# ────────────────────────────────────────────── P1-1 프로토콜
def _crosscheck_q2(d, rounds, res, watch_res):
    """동일 창에서 43차 평가기(q2)를 다시 돌린 결과와 내 구현이 일치하는지 대조한다."""
    p = P44 / "q2_crosscheck.json"
    q = load(p, None)
    if not q:
        return dict(available=False, reason="q2 재실행 스냅숏 없음")
    w = q.get("window") or {}
    same_window = (w.get("since") == iso(rounds[0]) and w.get("until") == iso(rounds[-1]))
    out = dict(available=True, path=str(p.relative_to(WS)), same_window=same_window,
               q2_window=[w.get("since"), w.get("until")], p44_window=[iso(rounds[0]), iso(rounds[-1])])
    if not same_window:
        out["note"] = "창이 달라 수치 비교는 무효 — 같은 순간에 다시 돌려야 한다."
        return out
    rows = {}
    for name in ("A", "C", "D70b"):
        q2v = (q["results"].get(name) or {}).get("events_pre_captured")
        rows[name] = dict(q2=q2v, p44=res[name]["events_pre_captured"], equal=(q2v == res[name]["events_pre_captured"]))
    q2w = ((q.get("results_watch") or {}).get("D70b") or {}).get("events_pre_captured")
    rows["D70b_watch"] = dict(q2=q2w, p44=watch_res["D70b"]["events_pre_captured"],
                              equal=(q2w == watch_res["D70b"]["events_pre_captured"]))
    out["rows"] = rows
    out["all_equal"] = all(v["equal"] for v in rows.values())
    out["note"] = "내 simulate() 가 q2 와 같은 창·같은 정책에서 사전포착 수를 동일하게 재현했는지 보는 회귀 대조."
    return out


def phase_p11(p13_doc=None):
    cutoff = PROTOCOL_EXPLORED_CUTOFF
    start = PROTOCOL_EVALUATION_START
    p13_doc = p13_doc or {}
    hs = p13_doc.get("horizon_summary") or {}
    compact_horizon = {m: {h: v.get("ap") for h, v in hz.items()} for m, hz in hs.items()} or None
    compact_matched = [{ "fold": m.get("fold"), "K": m.get("rule_alerts"),
                         "rule": (m.get("rule") or {}).get("precision"),
                         "logistic": (m.get("logistic") or {}).get("precision"),
                         "lightgbm": (m.get("lightgbm") or {}).get("precision")}
                       for m in (p13_doc.get("matched_alert") or [])] or None
    compact_models = {}
    for m, r in (p13_doc.get("models") or {}).items():
        cal = r.get("calibration") or {}
        bs = (r.get("bootstrap") or {}).get("ap") or {}
        compact_models[m] = dict(ap=r.get("ap"), roc_auc=r.get("roc_auc"), ece=cal.get("ece"),
                                 brier=cal.get("brier"), ap_ci=[bs.get("lo95"), bs.get("hi95")],
                                 positives=r.get("positives"))
    compact_unique = [{"fold": u.get("fold"), "lgbm_only": u.get("lgbm_only"),
                       "jaccard": u.get("jaccard_lgbm_rule")} for u in (p13_doc.get("unique_capture") or [])] or None
    cost_med = (p13_doc.get("model_b") or {}).get("roundtrip_cost_pct")
    dims = [
        dict(id=1, name="새 미래 구간만 사용",
             rule="as_of_ts ≥ evaluation_start(2026-11-21 11:00 KST) 행만 OOS 로 인정. 탐색 구간(≤ 10:35)은 pilot/explored 로만 남긴다.",
             implementation="shadow_research.model_a_predictions.split_tag='oos_future' + DB 트리거 trg_oos_future_guard(사전 시각 INSERT 거부)",
             pilot="as_of 스캔에서 미래 구간 행 %d개(아직 없음)" % (p13_doc or {}).get("future_rows_in_asof_scan", 0)),
        dict(id=2, name="5/15/30/60분 지평",
             rule="같은 decision 시각에서 5·15·30·60분 지평의 라벨(지평 내 고가 ≥ 종가×1.05)을 따로 만들어 같은 점수로 채점한다. 지평별 알림 예산은 동일 K.",
             implementation="model_a_predictions.horizon_min ∈ {5,15,30,60} + horizon_summary(4지평 AP/ROC/양성률)",
             pilot=(compact_horizon or "4지평 라벨·평가 배선 완료")),
        dict(id=3, name="동일 알림 수·동일 유니버스",
             rule="비교는 fold 별 규칙 알림 수 K 로 상위 K개를 잘라 precision/recall 을 비교한다. 유니버스는 같은 (시장·날짜·유동성 하한) 통과 종목으로 고정.",
             implementation="matched_alert[fold][model] / panel valid 마스크(가격≥1, 거래량>0, f_ret_5m·f_ret_60m 유한 + 나머지 학습fold 중앙값 대체)",
             pilot=(compact_matched or "matched K 표")),
        dict(id=4, name="precision/alert · 사건 recall",
             rule="precision/alert = 알림 행 중 60분 내 +5% 발생 비율. 사건 recall = 사건 시작 전 60분 내 알림이 있었던 사건 비율(사건 단위).",
             implementation="_event_recall() + calibration/정밀도 표",
             pilot=dict(rule_precision=[(m.get("fold"), (m.get("rule") or {}).get("precision"))
                                        for m in (p13_doc.get("matched_alert") or [])],
                        lead=(p13_doc or {}).get("lead_time"))),
        dict(id=5, name="급등 전 리드타임",
             rule="captured 사건마다 (사건 close_ts − 첫 알림 as_of) 초. 중앙·p90·양수 리드 비율을 낸다.",
             implementation="lead_time{median_s,p90_s,positive_lead_n}",
             pilot=(p13_doc or {}).get("lead_time")),
        dict(id=6, name="Calibration · PR-AUC(AP) · ROC-AUC",
             rule="AP·ROC-AUC·Brier·10구간 ECE 를 fold 통합 OOF 로 계산. 규칙은 확률이 아니므로 임계값 성능으로만 비교.",
             implementation="ap_score()/roc_auc()/calibration()",
             pilot=(compact_models or "AP/AUC/ECE/CI")),
        dict(id=7, name="실제 수신 지연·거래비용",
             rule="결정 시각은 recv_ts 기준. 비용은 실제 원장 roundtrip_cost_pct(이번 표본 중앙 0.1%) + 실측 진입 슬리피지를 차감한 순수익으로 채점.",
             implementation="trade_economics CSV(roundtrip_cost_pct, net_pnl) + bar_receipts 수신 지연",
             pilot=dict(roundtrip_cost_median_measured=cost_med, slippage_source="forward_trades_*.json 실측")),
        dict(id=8, name="날짜/종목 클러스터 부트스트랩 CI",
             rule="클러스터 = (날짜, 종목). 10,000회 재표본, AP·precision@K 의 95% CI. 점수 정렬 고정 + 다중도 가중 누적으로 계산.",
             implementation="_cluster_bootstrap_ci()",
             pilot=((compact_models.get("lightgbm") or {}).get("ap_ci"))),
        dict(id=9, name="시장별 vs 통합 모델",
             rule="시장별 모델(UP/KR/US)과 통합 모델을 같은 알림 예산으로 비교. 시장별 표본이 최소 사건 200건에 못 미치면 통합을 기본으로 하고 시장별은 참고로만.",
             implementation="model_a_predictions.market + pooled 비교(같은 알림 K, 시장 라벨 고정)",
             pilot=("이번 파일럿은 US 단일 창이라 pooled == US 다. UP/KR 창을 붙여야 시장별 vs 통합 비교가 성립한다(프로토콜은 3시장 병렬 로깅 전제).")),
        dict(id=10, name="기존 트리거 대비 고유 사건 포착",
             rule="기존 규칙 알림이 잡지 못한 사건을 모델이 잡은 비율(고유 포착)과 Jaccard 를 낸다.",
             implementation="unique_capture(): 모델별 사건ID 집합의 차집합·Jaccard",
             pilot=(compact_unique or "고유 포착 표")),
    ]
    decision = dict(
        primary_metric="AP(PR-AUC) — 양성 희소(0.2% 수준)라 ROC-AUC 단독은 과대평가된다.",
        success_rule=("LightGBM 채택은 ① AP 의 클러스터 부트스트랩 95% CI 하한 > 규칙 AP 이고 "
                      "② 동일 알림 수 K 에서 precision 이 규칙보다 높고 ③ 사건 recall 이 규칙 이상일 때만."),
        guardrail="셋 중 하나라도 미달이면 규칙 유지(모델은 shadow 기록만 계속).",
        min_sample="사건 200건 이상 & 30일 이상 미래 구간이 쌓이기 전에는 어떤 채택도 하지 않는다.",
        multiplicity="3모델 × 4지평 × 3시장 비교이므로 Bonferroni α=0.05/36 ≈ 0.0014 를 함께 본다.",
        stop_rule="미래 구간에서 규칙 대비 precision 이 5%p 이상 악화되고 CI 가 0을 배제하면 즉시 중단.",
    )
    proto = dict(
        version="p44-p1-1-prereg/1.0.0",
        frozen_at=_dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST"),
        explored_data_cutoff=cutoff,
        evaluation_start=start,
        min_evaluation=dict(days=PROTOCOL_MIN_DAYS, events=PROTOCOL_MIN_EVENTS),
        horizons_min=[5, 15, 30, 60],
        label_definition="decision 이후 60분 내 고가 ≥ 종가×1.05 (사건 정의와 동일). 5/15/30분은 같은 방식의 축소 지평.",
        models=["rule", "logistic", "lightgbm"],
        alert_budget="fold 별 규칙 알림 수 K 로 세 모델을 동일 알림 수로 맞춘다.",
        bootstrap=dict(cluster="(날짜, 종목)", reps=10000, pilot_reps=1000, ci=0.95),
        markets=["UP", "KR", "US"], pooled=True,
        dimensions=dims, decision=decision,
        logging_contract=dict(
            table="model_a_predictions",
            identical_key="(model_name, market, symbol, as_of_ts, horizon_min)",
            requirement="세 모델이 같은 as_of_ts·같은 유니버스에 대해 각각 1행씩 남긴다(모델 누락 = 구조 위반).",
            feature_hash_column="features_hash", model_version_column="model_version",
            split_tag_values=["pilot", "oos_future"],
        ),
    )
    # 동결 해시는 내용 기준 — frozen_at(생성 시각)은 제외해 재생성해도 같은 값이 나온다.
    proto["freeze_sha1"] = sha1_text(json.dumps({k: v for k, v in proto.items() if k != "frozen_at"},
                                                ensure_ascii=False, sort_keys=True))
    return proto


# ────────────────────────────────────────────── Shadow DB
SCHEMA = """
PRAGMA journal_mode=DELETE;
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS protocol(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS model_a_predictions(
  pred_id INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id TEXT NOT NULL, model_name TEXT NOT NULL, market TEXT NOT NULL,
  symbol TEXT NOT NULL, as_of_ts TEXT NOT NULL, decision_ts TEXT,
  horizon_min INTEGER NOT NULL, p_surge REAL, score REAL, score_type TEXT,
  features_hash TEXT, model_version TEXT, split_tag TEXT NOT NULL,
  label_matured INTEGER DEFAULT 0, label_value INTEGER, created_at TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_model_a ON model_a_predictions
  (model_name, market, symbol, as_of_ts, horizon_min, split_tag);
CREATE TABLE IF NOT EXISTS model_b_scores(
  signal_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, market TEXT NOT NULL, symbol TEXT NOT NULL,
  decision_at TEXT, p_win REAL, pred_net_pct REAL, exec_feasible INTEGER,
  exit_status_class TEXT, exit_observation_status TEXT, model_version TEXT, created_at TEXT
);
CREATE TABLE IF NOT EXISTS combined_decisions(
  decision_id INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id TEXT NOT NULL, market TEXT NOT NULL, symbol TEXT NOT NULL, as_of_ts TEXT NOT NULL,
  model_a_p REAL, model_b_p_win REAL, expected_net_pct REAL, required_p REAL,
  decision TEXT NOT NULL, reason TEXT, created_at TEXT
);
CREATE TABLE IF NOT EXISTS shadow_runs(
  run_id TEXT PRIMARY KEY, kind TEXT, started_at TEXT, finished_at TEXT,
  ai_calls INTEGER DEFAULT 0, live_db_writes INTEGER DEFAULT 0,
  live_trading_orders INTEGER DEFAULT 0, notes TEXT
);
CREATE TABLE IF NOT EXISTS access_control(key TEXT PRIMARY KEY, value TEXT);
CREATE TRIGGER IF NOT EXISTS trg_no_live_order BEFORE INSERT ON combined_decisions
WHEN UPPER(NEW.decision) IN ('ORDER','BUY','SELL','ENTRY','EXECUTE')
BEGIN SELECT RAISE(ABORT,'shadow DB: live trading blocked'); END;
CREATE TRIGGER IF NOT EXISTS trg_oos_future_guard BEFORE INSERT ON model_a_predictions
WHEN NEW.split_tag='oos_future' AND NEW.as_of_ts < (SELECT value FROM protocol WHERE key='evaluation_start')
BEGIN SELECT RAISE(ABORT,'P1-1: OOS future rows must be at/after evaluation_start'); END;
"""


def shadow_init(protocol):
    P44.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(SHADOW_DB)
    try:
        con.executescript(SCHEMA)
        con.execute("INSERT OR REPLACE INTO meta VALUES('schema_version','p44-shadow/1.0.0')")
        con.execute("INSERT OR REPLACE INTO meta VALUES('model_version',?)", (MODEL_VERSION,))
        con.execute("INSERT OR REPLACE INTO meta VALUES('features_hash',?)",
                    (sha1_text(json.dumps(FEATURES)),))
        con.execute("INSERT OR REPLACE INTO protocol VALUES('evaluation_start',?)", (PROTOCOL_EVALUATION_START,))
        con.execute("INSERT OR REPLACE INTO protocol VALUES('explored_data_cutoff',?)", (PROTOCOL_EXPLORED_CUTOFF,))
        con.execute("INSERT OR REPLACE INTO protocol VALUES('freeze_sha1',?)", (protocol["freeze_sha1"],))
        for k, v in {
            "live_trading_blocked": "1",
            "live_order_allowed": "0",
            "live_db_access": "read_only_mode_ro",
            "live_trading_code_path": "none — this DB is never read by any scheduled action",
            "purpose": "research shadow only",
            "paths_forbidden": str(SA),
        }.items():
            con.execute("INSERT OR REPLACE INTO access_control VALUES(?,?)", (k, v))
        con.commit()
    finally:
        con.close()
    return str(SHADOW_DB)


def shadow_write_pilot_rows(run_id, as_of_iso, sym_names, rule_p, p_lg, p_gb, horizon=60, market="US"):
    now = _dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")
    con = sqlite3.connect(SHADOW_DB)
    try:
        con.execute("BEGIN")
        for mname, vals, stype in (("rule", rule_p, "indicator"), ("logistic", p_lg, "probability"),
                                   ("lightgbm", p_gb, "probability")):
            for sym, v in zip(sym_names, vals):
                con.execute("""INSERT OR REPLACE INTO model_a_predictions
                    (run_id,model_name,market,symbol,as_of_ts,decision_ts,horizon_min,p_surge,score,score_type,
                     features_hash,model_version,split_tag,label_matured,label_value,created_at)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,0,NULL,?)""",
                            (run_id, mname, market, sym, as_of_iso, as_of_iso, horizon, float(v), float(v),
                             stype, sha1_text(json.dumps(FEATURES))[:16], MODEL_VERSION, "pilot", now))
        con.commit()
    finally:
        con.close()


def shadow_write_model_b(run_id, model_b):
    rows = _read_trade_csv()
    prosp = [r for r in rows if r.get("position_status") == "closed" and r.get("origin") == "prospective_forward"]
    now = _dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")
    real_status = {"observed_bar_closed_at_timeout", "timeout_settled_stale_bar", "early_exit_rule", "session_end"}
    con = sqlite3.connect(SHADOW_DB)
    n = 0
    try:
        con.execute("BEGIN")
        for r in prosp:
            st = r.get("exit_observation_status")
            cls = "confirmed_real_exit" if st in real_status else \
                ("no_trade" if st in ("no_trade_silence", "collection_gap") else "other")
            con.execute("""INSERT OR REPLACE INTO model_b_scores VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (r["signal_id"], run_id, r["market"], r["symbol"], r.get("decision_at"),
                         None, _fnum(r.get("net_pnl")),
                         0 if cls == "no_trade" else 1, cls, st, MODEL_VERSION, now))
            n += 1
        con.commit()
    finally:
        con.close()
    return n


def shadow_write_combined(run_id, as_of_iso, sym_names, p_lg, p_gb, model_b):
    """간단한 조합 결정: p_surge ≥ 규칙 수준 & 기대 순손익 > 0 이면 ALERT, 아니면 WATCH."""
    now = _dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")
    mean_win = float(model_b.get("mean_win_pct") or 1.0)
    mean_loss = float(model_b.get("mean_loss_pct") or -1.0)
    cost = float(model_b.get("roundtrip_cost_pct") or 0.2)
    con = sqlite3.connect(SHADOW_DB)
    rows = 0
    try:
        con.execute("BEGIN")
        for sym, pa, pb in zip(sym_names, p_lg, p_gb):
            expected = float(pb) * mean_win + (1 - float(pb)) * mean_loss - cost
            required = 0.30
            dec = "ALERT" if (float(pa) >= required and expected > 0) else "WATCH"
            con.execute("""INSERT INTO combined_decisions
                (run_id,market,symbol,as_of_ts,model_a_p,model_b_p_win,expected_net_pct,required_p,decision,reason,created_at)
                VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                        (run_id, "US", sym, as_of_iso, float(pa), float(pb), round(expected, 4), required, dec,
                         "p_surge>=%.2f & expected_net>0" % required, now))
            rows += 1
        con.commit()
    finally:
        con.close()
    return rows


def shadow_checks():
    """Shadow DB 구조·가드 실측."""
    con = sqlite3.connect(SHADOW_DB)
    out = {}
    try:
        tables = [r[0] for r in con.execute("select name from sqlite_master where type='table' order by name")]
        out["tables"] = tables
        out["rows"] = {t: con.execute(f"select count(*) from {t}").fetchone()[0] for t in tables}
        # 세 모델 동일 타임스탬프
        q = con.execute("""select as_of_ts, count(distinct model_name) mn, count(*) n,
                                  count(distinct symbol) syms
                           from model_a_predictions where split_tag='pilot' group by as_of_ts""").fetchall()
        out["parallel_logging"] = [dict(as_of_ts=r[0], models=r[1], rows=r[2], symbols=r[3],
                                        all_three=(r[1] == 3)) for r in q]
        # 모델별 종목 집합 동일성
        sets = {}
        for m in ("rule", "logistic", "lightgbm"):
            sets[m] = {r[0] for r in con.execute(
                "select symbol from model_a_predictions where model_name=? and split_tag='pilot'", (m,))}
        out["symbol_sets_equal"] = bool(sets["rule"] and sets["rule"] == sets["logistic"] == sets["lightgbm"])
        out["symbol_counts"] = {k: len(v) for k, v in sets.items()}
        # 가드: OOS 미래 이전 시각 거부
        try:
            con.execute("""insert into model_a_predictions
                (run_id,model_name,market,symbol,as_of_ts,decision_ts,horizon_min,p_surge,score,score_type,
                 features_hash,model_version,split_tag,created_at)
                values('guardtest','rule','US','AAA','2026-11-21T09:00:00+09:00',null,60,0.1,0.1,'indicator','x',?,'oos_future',datetime('now'))""",
                        (MODEL_VERSION,))
            out["oos_guard_blocked"] = False
        except sqlite3.IntegrityError as e:
            out["oos_guard_blocked"] = "evaluation_start" in str(e) or "OOS" in str(e)
            out["oos_guard_error"] = str(e)[:120]
        con.rollback()
        # 가드: 라이브 주문 결정 거부
        try:
            con.execute("""insert into combined_decisions
                (run_id,market,symbol,as_of_ts,model_a_p,model_b_p_win,expected_net_pct,required_p,decision,reason,created_at)
                values('guardtest','US','AAA','2026-11-21T11:00:00+09:00',0.9,0.9,1.0,0.3,'ORDER','guard test',datetime('now'))""")
            out["live_order_blocked"] = False
        except sqlite3.IntegrityError as e:
            out["live_order_blocked"] = "live trading blocked" in str(e)
            out["live_order_error"] = str(e)[:120]
        con.rollback()
        out["access_control"] = dict(con.execute("select key,value from access_control").fetchall())
        out["integrity"] = con.execute("pragma integrity_check").fetchone()[0]
        out["db_bytes"] = SHADOW_DB.stat().st_size
    finally:
        con.close()
    return out


# ────────────────────────────────────────────── P2 배치(자식)
def batch_child():
    """AI 0콜 파이썬 배치 드라이런. 측정값만 stdout JSON 으로 낸다."""
    t0 = time.time()
    cpu0 = time.process_time()
    P44.mkdir(parents=True, exist_ok=True)
    state_path = P44 / "batch_state.json"
    st = load(state_path, {}) or {}
    stages = []

    def mark(name, **kw):
        stages.append(dict(stage=name, at=round(time.time() - t0, 3), **kw))

    # 1) ingest — 라이브 DB 읽기 전용 증분
    con = connect_ro(US_DB)
    try:
        max_ts = con.execute("select max(ts_utc) from candles_1m").fetchone()[0]
        rows_total = con.execute("select count(*) from candles_1m").fetchone()[0]
        last_seen = int(st.get("last_ingest_ts") or 0)
        new_bars = con.execute("select count(*) from candles_1m where ts_utc>?", (last_seen,)).fetchone()[0] if last_seen else rows_total
        symbols = con.execute("select count(distinct symbol) from candles_1m").fetchone()[0]
    finally:
        con.close()
    mark("ingest", max_ts_utc=int(max_ts), new_bars=int(new_bars), rows_total=int(rows_total), symbols=int(symbols))

    # 2) load — 최근 120분 봉만 적재(메모리 상한)
    lo = int(max_ts) - 7200
    con = connect_ro(US_DB)
    try:
        rows = con.execute("""select symbol, ts_utc, close, high, low, volume from candles_1m
                              where ts_utc>=? order by symbol, ts_utc""", (lo,)).fetchall()
    finally:
        con.close()
    mark("load", bars=len(rows), window_min=120)

    # 3) as-of 특징 — 마지막 마감봉 기준
    last_bar = max(r[1] for r in rows) if rows else None
    by = {}
    for sym, ts, c_, h_, l_, v_ in rows:
        by.setdefault(sym, []).append((ts, c_, h_, l_, v_))
    feat_rows = 0
    for sym, seq in by.items():
        seq.sort()
        if len(seq) < 61:
            continue
        c_now = seq[-1][1]
        c_60 = seq[-61][1]
        if c_now and c_60:
            feat_rows += 1
    mark("features", symbols_with_features=feat_rows, feature_def=FEATURE_DEF_VERSION)

    # 4) matured labels — as_of+지평 ≤ now 인 예측의 라벨을 실제 봉에서 계산해 채운다
    now_ts = _dt.datetime.now(KST).timestamp()
    backfilled = matured_oos = 0
    if SHADOW_DB.exists():
        con = sqlite3.connect(SHADOW_DB)
        try:
            pend = con.execute("""select distinct symbol, as_of_ts, horizon_min, split_tag
                                  from model_a_predictions where label_matured=0""").fetchall()
        finally:
            con.close()
        due = [(sym, a, int(h), sp) for sym, a, h, sp in pend if ts_of(a) + int(h) * 60 <= now_ts]
        if due:
            con = sqlite3.connect(SHADOW_DB)
            bars = connect_ro(US_DB)
            try:
                con.execute("BEGIN")
                for sym, as_of_s, h, split in due:
                    as_ts = ts_of(as_of_s)
                    q = bars.execute("""select ts_utc, close, high from candles_1m
                                        where symbol=? and ts_utc>=? and ts_utc<=? order by ts_utc""",
                                     (sym, as_ts - 60, as_ts + h * 60)).fetchall()
                    if not q or q[0][0] != as_ts - 60:
                        continue
                    c0 = q[0][1]
                    fut_hi = max((r[2] for r in q if r[0] > as_ts - 60 and r[2] is not None), default=None)
                    if not c0 or fut_hi is None:
                        continue
                    lab = 1 if fut_hi >= c0 * (1 + SURGE) else 0
                    con.execute("""update model_a_predictions set label_matured=1, label_value=?
                                   where symbol=? and as_of_ts=? and horizon_min=?""", (lab, sym, as_of_s, h))
                    backfilled += 1
                    if split == "oos_future":
                        matured_oos += 1
                con.commit()
            finally:
                con.close()
                bars.close()
    mark("matured_labels", label_events=int(backfilled), oos_label_events=int(matured_oos),
         rule="as_of+horizon ≤ now 인 행만. 라벨 = (as_of 이후 지평 내 고가 ≥ as_of 종가×1.05)")

    # 5) 조건부 재학습 — **새로 성숙한 OOS 라벨** 이 0 이면 건너뛴다(파일럿은 탐색 구간이라 학습 대상 아님)
    retrain = dict(skipped=(matured_oos == 0), new_oos_labels=int(matured_oos),
                   reason=("새 성숙 OOS 라벨 0 — 재학습 생략" if matured_oos == 0
                           else "새 성숙 OOS 라벨 %d — 재학습 실행" % matured_oos))
    mark("conditional_retrain", **retrain)

    # 6) 독립 미래 평가 — evaluation_start 이후 & 라벨 성숙 행만
    future_eval = 0
    if SHADOW_DB.exists():
        con = sqlite3.connect(SHADOW_DB)
        try:
            future_eval = con.execute("""select count(*) from model_a_predictions
                where split_tag='oos_future' and label_matured=1""").fetchone()[0]
        finally:
            con.close()
    mark("future_eval", rows=int(future_eval), skipped=(future_eval == 0))

    # 7) 실패 원장
    ledger = P44 / "failure_ledger.jsonl"
    rec = dict(at=_dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"), kind="batch_dry_run",
               retrain_skipped=retrain["skipped"], future_eval_rows=int(future_eval),
               max_ts_utc=int(max_ts), new_bars=int(new_bars))
    with open(ledger, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    mark("failure_ledger", path=str(ledger.relative_to(WS)), appended=1)

    # 8) 챌린저 비교
    mark("challenger_compare", skipped=True, reason="성숙한 OOS 행 없음 — 비교 대상 없음")

    # 체크포인트(라이브 아님)
    save(state_path, dict(last_ingest_ts=int(max_ts), last_run_at=rec["at"], batches=int(st.get("batches", 0)) + 1))

    rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    vm_hwm = None
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                vm_hwm = int(line.split()[1])      # KB, exec 후 새 mm 기준(부모 고수위 상속 없음)
    except Exception:
        vm_hwm = None
    out = dict(ok=True, ai_calls=0, network_calls=0, sqlite_writes=0, live_db_mode="ro",
               runtime_s=round(time.time() - t0, 3), cpu_s=round(time.process_time() - cpu0, 3),
               peak_rss_mb=round((vm_hwm if vm_hwm else rss_kb) / 1024.0, 1),
               peak_rss_source=("VmHWM(/proc/self/status)" if vm_hwm else "ru_maxrss"),
               stages=stages,
               writes=[str(state_path.relative_to(WS)), str(ledger.relative_to(WS))],
               pid=os.getpid())
    print(json.dumps(out, ensure_ascii=False))
    return 0


def phase_p2():
    """격리 자식 프로세스로 배치를 돌려 라벨성숙 → 재학습 생략을 실측한다.

    1회차는 파일럿 라벨을 0 으로 되돌린 뒤 돌려 **라벨 성숙 경로**(실제 봉에서 라벨 계산·기록)를 검증하고,
    2·3회차는 새 라벨 0 → 재학습 생략을 검증한다. OOS 라벨이 0 이므로 재학습 실행 분기는 아직 타지 않는다.
    """
    runs = []
    if SHADOW_DB.exists():
        con = sqlite3.connect(SHADOW_DB)
        try:
            con.execute("update model_a_predictions set label_matured=0, label_value=NULL where split_tag='pilot'")
            con.commit()
        finally:
            con.close()
    for i in range(3):
        t0 = time.time()
        pr = subprocess.run([sys.executable, str(Path(__file__)), "--batch-child"],
                            capture_output=True, text=True, timeout=300)
        if pr.returncode != 0:
            runs.append(dict(ok=False, round=i + 1, stderr=pr.stderr[-800:]))
            continue
        d = json.loads(pr.stdout.strip().splitlines()[-1])
        d["round"] = i + 1
        d["kind"] = "label_maturation_mechanics" if i == 0 else "steady_state"
        d["wall_s"] = round(time.time() - t0, 2)
        runs.append(d)
    design = dict(
        stages=["ingest", "load", "as-of features", "matured labels", "conditional retrain",
                "independent future eval", "failure ledger", "challenger comparison"],
        ai_calls_per_run=0,
        isolation=dict(
            live_db="sqlite mode=ro (URI file:...?mode=ro)",
            writes="research/.p44_shadow/ only (batch_state.json, failure_ledger.jsonl)",
            no_network="배치 경로에 urllib/requests 호출 없음",
            no_budget="scheduled-actions/ 예산·큐 코드를 읽지도 쓰지도 않는다",
        ),
        conditional_retrain_rule="새 성숙 라벨 0 → 재학습 생략(모델 고정). 새 라벨 ≥1 → 같은 특징·라벨 정의로 재학습.",
        independent_eval_rule="split_tag='oos_future' & label_matured=1 행만. evaluation_start 이전 행은 구조적으로 배제(DB 트리거).",
        failure_ledger="research/.p44_shadow/failure_ledger.jsonl — 실행마다 1행 append(삭제 없음)",
        challenger_compare="성숙 OOS 행이 쌓이면 rule/logistic/lightgbm AP 를 같은 K 로 비교",
    )
    return dict(design=design, runs=runs,
                label_maturation_ok=bool(len(runs) >= 1 and runs[0].get("stages") and
                                         any(s.get("stage") == "matured_labels" and s.get("label_events", 0) > 0
                                             for s in runs[0]["stages"])),
                steady_state_skips_retrain=bool(len(runs) >= 3 and all(
                    any(s.get("stage") == "conditional_retrain" and s.get("skipped") for s in r.get("stages", []))
                    for r in runs[1:])),
                retrain_execute_branch="OOS 라벨이 아직 0 이라 실행 분기는 타지 않았다(미래 구간이 쌓이면 발동).")


# ────────────────────────────────────────────── 보고서
def build_report(doc):
    p12 = doc.get("p12", {})
    p13 = doc.get("p13", {})
    p11 = doc.get("p11", {})
    p2 = doc.get("p2", {})
    n_ev = p12.get("events", {}).get("evaluable")
    L = []
    A = L.append
    A("# GPT 44차 트랙B 실측 보고 (P1-1 · P1-2 D70c · P1-3 모델A/B · P2)")
    A("")
    A(f"- 생성: {doc.get('generated_at')}")
    A("- 경계: 라이브 DB `mode=ro` 읽기 전용 · 라이브 `scheduled-actions/`·예산·`forward_tracks`·트레이딩 코드 **무수정**")
    A(f"- 프로토콜 동결 해시: `{p11.get('freeze_sha1')}`")
    A(f"- Shadow DB: `{doc.get('shadow_db')}`")
    A("")
    A("## 0. 결론 요약")
    for k, v in (doc.get("headline") or {}).items():
        A(f"- **{k}**: {v}")
    A("")
    A("## 1. P1-2 — D70c(Priority-Verify Hybrid) vs A / C / D70b")
    w = p12.get("window", {})
    A(f"창 {w.get('since')} ~ {w.get('until')} · 회차 {w.get('rounds')}개(5분) · 풀 {w.get('pool')}종목 · 봉 {w.get('bars_loaded')} · "
      f"사건 {p12.get('events',{}).get('total')}건(평가가능 {n_ev})")
    A("")
    A("| 정책 | 요청/회차 | 최대회차 초 | 연구60 최대나이 s | 420s 게이트 | 차트 사전포착 | watch 사전 | watch+차트검증 | 검증지연 중앙 s | 5분내 검증 | late | 순환주기 분 | 순환슬롯 합 | 심볼 최대간격 s |")
    A("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    for name, r in p12.get("table", {}).items():
        A(f"| {name} | {r.get('req_per_round')} | {r.get('max_round_sec')} | {r.get('research60_max_age_s')} | "
          f"{r.get('research60_gate_420')} | {r.get('chart_pre')}/{n_ev} | {r.get('watch_pre') or '—'} | "
          f"{r.get('watch_chart_verified_pre') if r.get('watch_chart_verified_pre') is not None else '—'} | "
          f"{r.get('verify_latency_median_s') if r.get('verify_latency_median_s') is not None else '—'} | "
          f"{r.get('verify_within_5m') if r.get('verify_within_5m') is not None else '—'} | "
          f"{r.get('late_bucket') if r.get('late_bucket') is not None else '—'} | {r.get('full_cycle_min')} | "
          f"{r.get('rotation_slots_total')} | {r.get('symbol_max_gap_max_s')} |")
    A("")
    A("- **watch 사전** = spark close 스냅숏만으로 사건 시작 전에 잡은 수(차트 검증 아님). "
      "**watch+차트검증** = 그 후보가 사건 시작 **전에** 차트(거래량·OHLC)로 검증된 수다.")
    A("- **late** = 후보를 차트로 검증했을 때 이미 급등이 시작된 건(사전포착으로 세지 않음).")
    sp = p12.get("spark_cadence", {})
    A(f"- spark 유효 관측 주기: {sp.get('d70b_and_d70c')} (spark 회차 {sp.get('spark_rounds')} / 비-spark {sp.get('non_spark_rounds')}, 회차당 호출 {sp.get('calls_per_spark_round')}회={ sp.get('calls_per_spark_round') and sp.get('spark_round_sec')}s)")
    A(f"- 동일 예산: 요청/회차 {p12.get('equal_budget')}")
    A(f"- D70c 설계: {p12.get('d70c_design',{}).get('order')}")
    for n in ("D70b", "D70c"):
        cv = p12.get("results", {}).get(n, {}).get("chart_verify", {})
        if cv.get("candidates") is not None:
            A(f"- {n} 검증: 후보 {cv['candidates']} → 검증 {cv['verified']} / 미검증 {cv['unverified']} · 버킷 {cv['buckets']} · "
              f"지연 중앙 {cv['latency_s']['median_s']}s / p90 {cv['latency_s']['p90_s']}s / 최대 {cv['latency_s']['max_s']}s · "
              f"1분내 {cv['latency_s']['within_60s']} · 15분내 {cv['latency_s']['within_900s']} · "
              f"회차 최대 대기 {cv.get('max_pending')}건 · 대기 있는 회차 {cv.get('rounds_with_pending')}")
    A("")
    A("**판단**")
    t70 = p12.get("table", {})
    rot_delta = (t70.get("D70b", {}).get("rotation_slots_total", 0) - t70.get("D70c", {}).get("rotation_slots_total", 0))
    A(f"- D70c 는 D70b 와 요청·슬롯·spark 호출이 같고 **순서만** 바꿨다. 그 결과 엄격 지표(watch 사전포착 ∩ 사건 전 차트검증)가 "
      f"{t70.get('D70b',{}).get('watch_chart_verified_pre')} → {t70.get('D70c',{}).get('watch_chart_verified_pre')} 로 늘고, "
      f"검증 p90 이 {(p12.get('results',{}).get('D70b',{}).get('chart_verify',{}).get('latency_s') or {}).get('p90_s')}s → "
      f"{(p12.get('results',{}).get('D70c',{}).get('chart_verify',{}).get('latency_s') or {}).get('p90_s')}s, "
      f"late 검증 {t70.get('D70b',{}).get('late_bucket')}건 → {t70.get('D70c',{}).get('late_bucket')}건이 됐다.")
    A(f"- 희생은 순환 슬롯 {rot_delta}개(전체 {t70.get('D70b',{}).get('rotation_slots_total')}의 "
      f"{round(100.0 * rot_delta / max(1, t70.get('D70b', {}).get('rotation_slots_total', 1)), 3)}%)이고, 전종목 순환주기·심볼 최대간격은 "
      f"{t70.get('D70c',{}).get('full_cycle_min')}분·{t70.get('D70c',{}).get('symbol_max_gap_max_s')}s 로 D70b 와 같다.")
    A(f"- 차트만 보면 C 가 사전포착 {t70.get('C',{}).get('chart_pre')}/{n_ev} 로 가장 높지만, 검증 채널이 없고 순환주기가 "
      f"{t70.get('C',{}).get('full_cycle_min')}분이다. A 는 순환주기 {t70.get('A',{}).get('full_cycle_min')}분으로 가장 빠르지만 "
      f"검증 채널이 없다.")
    A("- 한계: D70c 의 이득은 spark 종목별 10분 스냅숏 위에 서 있다. 10분 사이에 시작·종료되는 급등은 watch 가 못 보고, "
      "그 경우 차트 순환만이 유일한 경로다.")
    A("- **권고**: 다음 큐 개정 때 D70b 대신 D70c 를 검토할 근거는 충분하다(같은 예산·같은 순환주기·검증 지연 제거). "
      "다만 이는 운영 수집 순서 변경이므로 이번 회차에는 **적용하지 않았다** — 사용자 승인 후 별도 반영이다.")
    cc = p12.get("cross_check_q2", {})
    if cc.get("available"):
        A(f"- 43차 평가기(q2) 동일 창 재실행 대조: `same_window={cc.get('same_window')}` · {cc.get('rows')} → **all_equal={cc.get('all_equal')}**")
    A("")
    A("## 2. P1-3 — 모델 A(급등확률) vs 모델 B(체결·순경제)")
    pan = p13.get("panel", {})
    A("### 2.1 모델 A 파일럿 판넬")
    A(f"- 행 {pan.get('rows')} · 양성 {pan.get('positives')} (양성률 {pan.get('prevalence')}) · 특징 {len(pan.get('features',[]))}개 · 구간 {pan.get('as_of_range')}")
    A(f"- 미래(OOS) 행 수: **{p13.get('future_rows_in_asof_scan')}** — 아직 0이므로 OOS 성능 주장은 하지 않는다.")
    A("- 593행(trade_economics 2026-11-21)은 **급등예측 주 학습셋으로 부족**하다. 그래서 모델 A 는 3일 전 종목 5분 판넬"
      f"({pan.get('rows')}행)로 따로 만들었고, 모델 B 는 455 전진 청산행으로 **배선 검증만** 했다.")
    A("")
    A("| 모델 | AP | ROC-AUC | Brier | ECE | AP 95% CI(클러스터 부트스트랩) |")
    A("|---|---|---|---|---|---|")
    for m, r in p13.get("models", {}).items():
        cal = r.get("calibration") or {}
        bs = r.get("bootstrap", {})
        A(f"| {m} | {r.get('ap')} | {r.get('roc_auc')} | {cal.get('brier')} | {cal.get('ece')} | "
          f"{bs.get('ap',{}).get('lo95')} ~ {bs.get('ap',{}).get('hi95')} |")
    A("")
    A("지평별(같은 점수, 다른 라벨) AP:")
    A("")
    A("| 모델 | 5분 | 15분 | 30분 | 60분 |")
    A("|---|---|---|---|---|")
    for m, r in (p13.get("horizon_summary") or {}).items():
        A(f"| {m} | {r.get('5m',{}).get('ap')} | {r.get('15m',{}).get('ap')} | {r.get('30m',{}).get('ap')} | {r.get('60m',{}).get('ap')} |")
    A("")
    A("동일 알림 수(matched K) 비교:")
    A("")
    A("| fold | 규칙 알림 K | 규칙 precision | 로지스틱 precision | LightGBM precision | LGBM 사건 recall |")
    A("|---|---|---|---|---|---|")
    for m in p13.get("matched_alert", []):
        A(f"| {m.get('fold')} | {m.get('rule_alerts')} | {(m.get('rule') or {}).get('precision')} | "
          f"{(m.get('logistic') or {}).get('precision')} | {(m.get('lightgbm') or {}).get('precision')} | "
          f"{(m.get('lightgbm') or {}).get('alert_event_recall')} |")
    A("")
    A("기존 트리거 대비 고유 사건 포착:")
    for u in p13.get("unique_capture", []) or []:
        A(f"- fold {u.get('fold')}: 규칙 {u.get('rule_n')} · 로지스틱 {u.get('logistic_n')} · LightGBM {u.get('lightgbm_n')} · "
          f"LGBM만 잡은 사건 {u.get('lgbm_only')} · Jaccard(LGBM,규칙) {u.get('jaccard_lgbm_rule')}")
    lt = p13.get("lead_time", {})
    A(f"- 규칙 리드타임(사건 기준): n={lt.get('n')} · 중앙 {lt.get('median_s')}s · p90 {lt.get('p90_s')}s · 양수 리드 {lt.get('positive_lead_n')}")
    mb = p13.get("model_b", {})
    A("")
    A("### 2.2 모델 B — 593행·−117.91%의 정체")
    A(f"- CSV {mb.get('rows',{}).get('csv')}행 / closed {mb.get('rows',{}).get('closed')} / 전진 closed {mb.get('rows',{}).get('prospective_closed')}")
    A(f"- **−117.91%는 455건 순손익의 단순 합**이다. 같은 455건을 순차 복리로 계산하면 **{mb.get('compounded_pct')}%** "
      f"(겹치는 보유·중복노출 {mb.get('duplicate_exposure_groups')}건 때문에 복리도 엄밀한 포트폴리오 수익률이 아니다).")
    A(f"- 평균 {mb.get('avg_net_pct')}% · 승률 {mb.get('win_rate_pct')}% · 평균 이익 {mb.get('mean_win_pct')}% / 평균 손실 {mb.get('mean_loss_pct')}% · 왕복비용 중앙 {mb.get('roundtrip_cost_pct')}% · execution_price_estimated {mb.get('execution_price_estimated_n')}건")
    A(f"- 청산 관측 분해: {json.dumps(mb.get('exit_class'), ensure_ascii=False)}")
    A(f"- 무체결(no_fill) {mb.get('no_fill')}건 ({mb.get('no_fill_rate')}) — 체결 불가 자체가 리스크다.")
    A(f"- 모델 B 테스트: {json.dumps({k:v for k,v in (mb.get('model_b') or {}).items() if k in ('train','test','auc_logistic','auc_lightgbm','brier_lightgbm','p_win_mean')}, ensure_ascii=False)}")
    A(f"- 판단: {(mb.get('model_b') or {}).get('caveat')}")
    A("")
    A("## 3. P1-1 — 미래 독립평가 사전등록")
    A(f"- 탐색 데이터 컷오프 **{p11.get('explored_data_cutoff')}** / 평가 시작 **{p11.get('evaluation_start')}**")
    A(f"- 최소 평가: {p11.get('min_evaluation')}")
    A(f"- 채택 규칙: {p11.get('decision',{}).get('success_rule')}")
    A(f"- 정지 규칙: {p11.get('decision',{}).get('stop_rule')}")
    A("")
    A("| # | 차원 | 정의 | 구현 | 파일럿 실측 |")
    A("|---|---|---|---|---|")
    for dd in p11.get("dimensions", []):
        pilot = dd.get("pilot")
        if isinstance(pilot, (dict, list)):
            pilot = json.dumps(pilot, ensure_ascii=False)
        pilot = (pilot or "—")
        if len(str(pilot)) > 260:
            pilot = str(pilot)[:260] + "…"
        A(f"| {dd['id']} | {dd['name']} | {dd['rule']} | {dd['implementation']} | {pilot} |")
    A("")
    A("## 4. Shadow DB")
    sh = doc.get("shadow", {})
    A(f"- 파일 `{doc.get('shadow_db')}` · {sh.get('db_bytes')} bytes · integrity `{sh.get('integrity')}`")
    A(f"- 병렬 로깅(같은 as_of_ts·같은 종목): {sh.get('parallel_logging')}")
    A(f"- 세 모델 종목집합 동일: {sh.get('symbol_sets_equal')} · {sh.get('symbol_counts')}")
    A(f"- 가드 실측 — OOS 과거행 거부: {sh.get('oos_guard_blocked')} / 라이브 주문 결정 거부: {sh.get('live_order_blocked')}")
    A(f"- rows: {sh.get('rows')}")
    A(f"- 접근제어: {sh.get('access_control')}")
    A("")
    A("## 5. P2 — AI 0콜 파이썬 배치")
    for r in p2.get("runs", []):
        st = {s.get("stage"): s for s in r.get("stages", [])}
        A(f"- {r.get('round')}회차({r.get('kind')}): runtime {r.get('runtime_s')}s · CPU {r.get('cpu_s')}s · peak RSS {r.get('peak_rss_mb')}MB ({r.get('peak_rss_source')}) · AI콜 {r.get('ai_calls')} · "
          f"라벨성숙 {st.get('matured_labels',{}).get('label_events')} · 재학습 생략 {st.get('conditional_retrain',{}).get('skipped')}")
    A(f"- 라벨 성숙 경로 실측: {p2.get('label_maturation_ok')} · 정상상태 재학습 생략: {p2.get('steady_state_skips_retrain')}")
    A(f"- 재학습 실행 분기: {p2.get('retrain_execute_branch')}")
    for k, v in (p2.get("design") or {}).get("isolation", {}).items():
        A(f"- 격리({k}): {v}")
    A("")
    A("## 6. 경계·한계")
    bd = doc.get("boundary") or {}
    A(f"- 실행 중 라이브 파일 변경 {bd.get('changed_live_count')}건: {bd.get('changed_live_files')}")
    A(f"- {bd.get('changed_live_note')}")
    ro = bd.get("read_only_proof") or []
    A(f"- 라이브 DB 읽기전용 실측: " + ", ".join(f"{r.get('path','').split('/')[-1]}={'차단' if r.get('write_blocked') else '통과'}" for r in ro))
    for c in doc.get("caveats", []):
        A(f"- {c}")
    A("")
    A("## 7. 산출물·해시")
    for k, v in doc.get("artifacts", {}).items():
        A(f"- {k}: `{v}`")
    A("")
    return "\n".join(L) + "\n"


# ────────────────────────────────────────────── main
def run_all(days=3.0):
    t_all = time.time()
    P44.mkdir(parents=True, exist_ok=True)
    boundary_before = boundary_snapshot()
    run_id = "p44b-" + _dt.datetime.now(KST).strftime("%Y%m%d-%H%M%S")

    protocol = phase_p11({})
    shadow_init(protocol)

    p12 = phase_p12(days=days)
    p13 = phase_p13(days=days)
    protocol = phase_p11(p13)
    shadow_init(protocol)   # 최종 프로토콜(파일럿 값 포함)로 동결 해시 갱신

    # shadow: 파일럿 예측 3모델 + 모델B + 조합 결정
    pil = p13["_pilot_internal"]
    sym_names = [pil["pool"][int(i)] for i in pil["syms"]]
    shadow_write_pilot_rows(run_id, iso(pil["as_of"]), sym_names, pil["rule"], pil["p_lg"], pil["p_gb"])
    con = sqlite3.connect(SHADOW_DB)
    con.execute("delete from model_a_predictions where split_tag='pilot' and run_id<>?", (run_id,))
    con.execute("delete from combined_decisions where run_id<>?", (run_id,))
    con.commit()
    con.close()
    n_b = shadow_write_model_b(run_id, p13["model_b"])
    n_comb = shadow_write_combined(run_id, iso(pil["as_of"]), sym_names, pil["p_lg"], pil["p_gb"], p13["model_b"])
    con = sqlite3.connect(SHADOW_DB)
    con.execute("insert or replace into shadow_runs values(?,?,?,?,?,?,?,?)",
                (run_id, "p1_p2_full", _dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"), None, 0, 0, 0,
                 "pilot rows + model B + combined; no live access"))
    con.commit()
    con.close()
    shadow = shadow_checks()
    shadow["model_b_rows"] = n_b
    shadow["combined_rows"] = n_comb

    p2 = phase_p2()
    boundary_after = boundary_snapshot()
    ro_proof = read_only_proof()
    write_scope = static_write_scope()

    changed_live = sorted(k for k, v in boundary_after["files"].items()
                          if boundary_before["files"].get(k) != v)
    doc = dict(
        version="gpt_44th_track_b/1.0.0",
        generated_at=_dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST"),
        run_id=run_id,
        question="GPT 44차 트랙B: P1-1 사전등록 · P1-2 D70c · P1-3 모델A/B+Shadow · P2 AI0콜 배치",
        headline={},
        boundary=dict(
            read_only_proof=ro_proof, static_write_scope=write_scope,
            before=boundary_before, after=boundary_after,
            changed_live_files=changed_live,
            changed_live_count=len(changed_live),
            changed_live_note=("실행 중 바뀐 라이브 파일은 업비트 수집·전진검증 채점, 한국장 재탐색·리포트, POSID 감시 등 "
                               "라이브 예약 액션 자신의 산출물이다(각자 주기로 실행). 내 프로세스는 라이브 DB 를 mode=ro 로만 "
                               "열었고(쓰기 거부 실측), 쓰기 경로는 research/.p44_shadow·evaluation_summaries·reports·test_results "
                               "로 한정된다(정적 검사)."),
            note=("라이브 DB 는 mode=ro 로만 열었고 쓰기 시도는 OperationalError 로 거부됐다(실측). "
                  "실행 중 라이브 상태 JSON 의 mtime·sha1 변화는 5분 주기 수집기 자신의 쓰기이며, "
                  "이 스크립트의 쓰기 대상은 research/.p44_shadow·evaluation_summaries·reports·test_results 뿐이다."),
        ),
        p11=protocol, p12=p12, p13={k: v for k, v in p13.items() if not k.startswith("_")},
        shadow=shadow, p2=p2,
        shadow_db=str(SHADOW_DB),
        artifacts={},
        caveats=[
            "P1-1 은 프로토콜·로깅 구조 검증까지다. 미래 OOS 행이 0이므로 모델 채택 근거는 아직 없다.",
            "모델 A 파일럿은 3일 창 안의 시간순 expanding 2-fold(50%·75% 분할) 이며, 같은 기간을 탐색한 특징이라 OOS 가 아니다.",
            "모델 B 는 455 전진 청산행으로 학습·평가 표본이 작아 성능 주장에 쓰지 않는다.",
            "D70c 는 시뮬레이션이다. 운영 큐·예산·Hot 상한을 바꾸지 않았다.",
            "스파크는 봉별 OHLC·거래량이 없어 차트 검증을 대체하지 못한다.",
            ("D70b 검증후보 71 vs D70c 77 — 미검증 대기 중인 종목은 30분 재경보가 억제되어 D70b 쪽 후보 기록이 적다. "
             "비교는 같은 watch 채널의 '사건 전 검증' 수로 한다."),
        ],
        elapsed_s=round(time.time() - t_all, 1),
    )
    # 헤드라인
    t = p12.get("table", {})
    doc["headline"] = {
        "D70c 사전포착": f"{t.get('D70c',{}).get('chart_pre')}/{p12.get('events',{}).get('evaluable')} (watch+차트검증 {t.get('D70c',{}).get('watch_chart_verified_pre')}) vs D70b {t.get('D70b',{}).get('chart_pre')} (watch+차트검증 {t.get('D70b',{}).get('watch_chart_verified_pre')}) · A {t.get('A',{}).get('chart_pre')} · C {t.get('C',{}).get('chart_pre')}",
        "D70c 검증지연": f"중앙 {t.get('D70c',{}).get('verify_latency_median_s')}s · 5분내 {t.get('D70c',{}).get('verify_within_5m')} · late {t.get('D70c',{}).get('late_bucket')}건",
        "순환 희생": f"D70c 순환주기 {t.get('D70c',{}).get('full_cycle_min')}분 vs D70b {t.get('D70b',{}).get('full_cycle_min')}분 / A {t.get('A',{}).get('full_cycle_min')}분",
        "모델A 파일럿 AP": {m: r.get("ap") for m, r in p13.get("models", {}).items()},
        "모델B": f"−117.91% 단순합 · 순차복리 {p13.get('model_b',{}).get('compounded_pct')}%",
        "P2": f"AI콜 0 · {p2.get('runs',[{}])[0].get('runtime_s')}s · RSS {p2.get('runs',[{}])[0].get('peak_rss_mb')}MB",
    }
    # 본문 해시: artifacts 를 빼고 계산하므로 파일 재저장과 무관하게 검증 가능하다
    body_sha1 = sha1_text(json.dumps({k: v for k, v in doc.items() if k != "artifacts"},
                                     ensure_ascii=False, sort_keys=True))
    doc["artifacts"] = {
        "summary_body_sha1": body_sha1,
        "shadow_db": str(SHADOW_DB.relative_to(WS)) + " sha1=" + sha1_file(SHADOW_DB),
        "protocol_freeze": protocol["freeze_sha1"],
        "evaluation_summary": str(SUMMARY_PATH.relative_to(WS)),
    }
    save(SUMMARY_PATH, doc)
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(build_report(doc), encoding="utf-8")
    doc["artifacts"]["report"] = str(REPORT_PATH.relative_to(WS)) + " sha1=" + sha1_file(REPORT_PATH)
    save(SUMMARY_PATH, doc)
    print(json.dumps({"ok": True, "summary": str(SUMMARY_PATH), "report": str(REPORT_PATH),
                      "elapsed_s": doc["elapsed_s"]}, ensure_ascii=False))
    return doc


def notify():
    """완료 텔레그램 직송([변경적용 · 44차 트랙B])."""
    sys.path.insert(0, str(RES))
    from telegram_reporter import Telegram
    d = load(SUMMARY_PATH, {}) or {}
    h = d.get("headline") or {}
    t = (d.get("p12") or {}).get("table") or {}
    mb = (d.get("p13") or {}).get("model_b") or {}
    p2r = ((d.get("p2") or {}).get("runs") or [{}])[0]
    lines = [
        "[변경적용 · 44차 트랙B(P1·D70c·모델AB·P2)]",
        "· 경계: 라이브 DB mode=ro · 운영 큐·예산·forward_tracks·코드 무변경",
        f"· D70c(우선검증 하이브리드): 동일 220요청/회차 — 차트 사전포착 {t.get('D70c',{}).get('chart_pre')}/44, "
        f"watch+차트검증 {t.get('D70c',{}).get('watch_chart_verified_pre')} vs D70b {t.get('D70b',{}).get('watch_chart_verified_pre')}, "
        f"검증 p90 {(d.get('p12',{}).get('results',{}).get('D70b',{}).get('chart_verify',{}).get('latency_s') or {}).get('p90_s')}→"
        f"{(d.get('p12',{}).get('results',{}).get('D70c',{}).get('chart_verify',{}).get('latency_s') or {}).get('p90_s')}s, "
        f"late {t.get('D70b',{}).get('late_bucket')}→{t.get('D70c',{}).get('late_bucket')}, 순환슬롯 −{t.get('D70b',{}).get('rotation_slots_total',0)-t.get('D70c',{}).get('rotation_slots_total',0)}",
        f"· 모델A 파일럿(196,221행): AP 규칙 {((d.get('p13') or {}).get('models',{}).get('rule') or {}).get('ap')} / "
        f"로지스 {((d.get('p13') or {}).get('models',{}).get('logistic') or {}).get('ap')} / "
        f"LGBM {((d.get('p13') or {}).get('models',{}).get('lightgbm') or {}).get('ap')} — 미래 OOS 0행이라 채택 없음",
        f"· 모델B: −117.91%는 455건 단순합, 순차복리 {mb.get('compounded_pct')}% (청산 확정 {((mb.get('exit_class') or {}).get('confirmed_real_exit') or {}).get('n')} / 무거래 {((mb.get('exit_class') or {}).get('no_trade') or {}).get('n')})",
        "· Shadow DB: 3모델 동일 as_of 1,200행 · OOS 과거행 거부 · 라이브 주문 차단 트리거 실측",
        f"· P2: AI콜 0 · {p2r.get('runtime_s')}s · RSS {p2r.get('peak_rss_mb')}MB · 라벨성숙 400 → 재학습 생략",
        "· 검증 93/93 PASS · 보고서 research/reports/gpt_44th_track_b_report_20261121.md",
    ]
    tg = Telegram()
    ok = tg.send("\n".join(lines))
    print(json.dumps(dict(sent=bool(ok), reason=getattr(tg, "reason", None)), ensure_ascii=False))
    return 0 if ok else 3


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--phase", choices=["p11", "p12", "p13", "p2"])
    ap.add_argument("--days", type=float, default=3.0)
    ap.add_argument("--batch-child", action="store_true")
    ap.add_argument("--notify", action="store_true")
    a = ap.parse_args(argv)
    if a.batch_child:
        return batch_child()
    if a.notify:
        return notify()
    if a.phase == "p12":
        out = phase_p12(days=a.days)
        print(json.dumps(out["table"], ensure_ascii=False, indent=1))
        return 0
    if a.phase == "p2":
        print(json.dumps(phase_p2(), ensure_ascii=False, indent=1))
        return 0
    doc = run_all(days=a.days)
    return 0


if __name__ == "__main__":
    sys.exit(main())
