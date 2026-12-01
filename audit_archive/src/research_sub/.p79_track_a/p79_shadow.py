#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 Track A — P78 Shadow 결함 수정판 러너 (비거래·연구용, AI 호출 0원).

제78차 초안(`research/.p78_work/p78_shadow.py`)의 결함 3종(2항 A·B·C)을 수정한 판.

2-A 만기·미확정
  · 매 tick 마다 OPEN 포지션을 다시 평가한다(PENDING_ENTRY 만 조회하던 버그 제거).
  · TP/SL 도달, 유효한 세션 종료, 120분 만기에서만 SETTLED 로 확정한다.
    NOT_MATURED(자료 말단·미도달)에 유한 손익을 만들어 SETTLED 로 닫던 버그 제거.
  · exits.exit_px 에 **실제 모의 청산가**(TP가격/SL가격/관측 종가)를 기록하고
    손익은 그 값에서 다시 계산한다(net == (exit_px/entry_px-1)*100).
  · 동일 봉 TP·SL 동시 접촉은 AMBIGUOUS_ORDER + 보수 SL(대안 TP는 net_alt).

2-B 신호 시계·진입 인과성
  · bar_start_ts / bar_confirm_ts / first_received_ts / calc_done_ts / sim_entry_ts 5개 시각 기록.
  · 진입은 **계산 완료 이후 처음 관측 가능한 봉의 시가**만 쓴다(이미 지나간 시가 금지).
    entry_ts = ceil(calc_done/60)*60 이후 첫 봉, 유효시간 300초를 넘으면 EXPIRED_NO_FILL.
  · 시장별 세션 필터를 통과한 봉만 평가하고, 마지막 적격 봉의 신선도를 확인한다.
    미국 정규장 밖(프리/애프터)에 전일 정규장 봉으로 신규 신호가 생기지 않는다
    (커서가 이미 처리한 봉은 다시 평가하지 않고, 세션 밖 봉은 store 단계에서 제거).

2-C 5분 연속 반복 실행
  · 원장 경로를 인자로 **명시적으로** 받아 쓰는 원장과 검사하는 원장을 일치시킨다
    (구버전: --state 가 기본 인자에 묶여 실제로는 다른 DB에 썼다).
  · 시장별 커서(cursors) 이후의 신규 확정 봉을 **순차** 처리한다(중간 신호 누락 없음).
    계산 시각이 봉 확정보다 300초 넘게 늦으면 delayed_recovery 로 표기한다.
  · 시장·전략별 3슬롯 + 종목 60분 쿨다운을 적용하고, 중복 실행·재시작 시
    sig_id 결정키 + 커서 트랜잭션으로 신호·정산 부풀림 0 을 보장한다.

경계
  · 실주문·실거래·예산 없음. 시장 1분봉 DB는 mode=ro + PRAGMA query_only=ON 읽기만.
  · 쓰기는 --state 폴더 안에서만. 운영 수집기·동결 전략·knowledge.db 무수정.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sqlite3
import sys
import time
from datetime import datetime, timezone, timedelta

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)                                    # 동봉 p78_common·p79_feat
if not os.path.exists(os.path.join(HERE, "p78_common.py")):
    sys.path.insert(0, "<WORKSPACE>/research/.p78_work")     # 연구 폴더 실행 시 폴백
import p78_common as C          # 접속·시장·세션 정의 재사용(읽기 전용)
import p79_feat as FE

KST = timezone(timedelta(hours=9))
BASE = "<WORKSPACE>/research/.p79_track_a"
# 동결 버전은 러너 옆 versions/ 를 우선(자기완결), 없으면 연구 폴더
VER_DIR = (f"{HERE}/versions" if os.path.isdir(f"{HERE}/versions") else f"{BASE}/shadow/versions")
MARKET_MODE = {"UP": "full", "KR": "full", "US": "regular"}
LOOKBACK = {"UP": 1700, "KR": 520, "US": 520}     # UP은 하루(1,440봉)+여유, KR/US는 하루(390)+여유
ENTRY_VALID_SEC = 300          # 계산 완료 후 진입 유효시간
MAX_HOLD_SEC = 7200            # TP2/SL1.5/120분 (사전 고정)
TP_PCT, SL_PCT = 2.0, 1.5
MAX_SCAN_DELAY = 7200          # 마지막 봉이 2시간보다 낡으면 새 봉 스캔을 하지 않는다(복구 한계)
DELAYED_RECOVERY_SEC = 300     # 봉 확정 후 이 시간 넘게 늦게 계산되면 delayed_recovery
SLOTS = 3
COOLDOWN_SEC = 3600


# ───────────────────────────────────────────────────────────── 상태 원장
def open_state(path):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    con = sqlite3.connect(path, timeout=15.0)
    con.execute("PRAGMA busy_timeout=15000")
    con.execute("PRAGMA journal_mode=WAL")
    con.executescript("""
    CREATE TABLE IF NOT EXISTS ticks(
      tick_id TEXT PRIMARY KEY, run_at TEXT, market TEXT, round_no INTEGER, mode TEXT,
      session_state TEXT, n_symbols INTEGER, n_symbols_loaded INTEGER, n_symbols_scanned INTEGER, n_bars INTEGER,
      n_pattern_candidates INTEGER, n_scored INTEGER, n_signals INTEGER,
      n_blocked_receipt INTEGER, n_blocked_cooldown INTEGER, n_blocked_slot INTEGER,
      n_stale_skipped INTEGER, n_open_evaluated INTEGER, n_settled INTEGER,
      n_open_remaining INTEGER, n_expired INTEGER, n_pending INTEGER,
      cursor_before INTEGER, cursor_after INTEGER, baseline_init INTEGER,
      truncated INTEGER, delayed_recovery INTEGER, elapsed_ms REAL, mock_ts INTEGER,
      errors TEXT, note TEXT);
    CREATE TABLE IF NOT EXISTS signals(
      sig_id TEXT PRIMARY KEY, version TEXT, market TEXT, symbol TEXT, pattern TEXT,
      score REAL, threshold REAL, bar_start_ts INTEGER, bar_confirm_ts INTEGER,
      first_received_ts INTEGER, calc_done_ts INTEGER, decision_ts INTEGER,
      entry_plan_ts INTEGER, sim_entry_ts INTEGER, entry_receipt_ts INTEGER, entry_px REAL,
      signal_close REAL, entry_vs_signal_pct REAL, entry_delay_sec INTEGER,
      tp_px REAL, sl_px REAL, expire_ts INTEGER, delayed_recovery INTEGER,
      gate TEXT, status TEXT, status_note TEXT, created_at TEXT);
    CREATE TABLE IF NOT EXISTS exits(
      sig_id TEXT PRIMARY KEY, exit_ts INTEGER, exit_px REAL, entry_px REAL,
      reason TEXT, hold_min REAL, obs_bars INTEGER, net_pct REAL, net_after_cost REAL,
      recomputed_pct REAL, net_alt_pct REAL, ambiguous INTEGER, settle_seq INTEGER,
      settled_at TEXT);
    CREATE TABLE IF NOT EXISTS cursors(
      market TEXT, symbol TEXT, last_bar_ts INTEGER, updated_at TEXT,
      PRIMARY KEY(market, symbol));
    CREATE TABLE IF NOT EXISTS scan_state(
      market TEXT PRIMARY KEY, next_index INTEGER, updated_at TEXT);
    CREATE TABLE IF NOT EXISTS notified(
      id TEXT PRIMARY KEY, kind TEXT, market TEXT, sent_at TEXT, attempts INTEGER DEFAULT 0);
    CREATE INDEX IF NOT EXISTS ix_sig_ms ON signals(market, status);
    CREATE INDEX IF NOT EXISTS ix_sig_sym ON signals(market, symbol, sim_entry_ts);
    """)
    con.commit()
    return con


def now_kst_str():
    return datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")


# ───────────────────────────────────────────────────────────── 시장 접속/로드
def ro(db):
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=15.0)
    c.execute("PRAGMA query_only=ON")
    return c


_DAYCACHE = {}


def fast_ts(v, kind):
    """'YYYY-MM-DD HH:MM:SS'(UTC) → epoch. strptime(6µs) 대신 날짜부 캐시(0.4µs)."""
    if kind == "int":
        return int(v)
    s = str(v)
    d = s[:10]
    b = _DAYCACHE.get(d)
    if b is None:
        b = int(datetime(int(d[0:4]), int(d[5:7]), int(d[8:10]), tzinfo=timezone.utc).timestamp())
        _DAYCACHE[d] = b
    return b + int(s[11:13]) * 3600 + int(s[14:16]) * 60 + int(s[17:19])


def day_bounds(market, ts):
    off = C.MARKETS[market]["offset"]
    day = (int(ts) + off) // 86400
    start = day * 86400 - off
    if market == "KR":
        return start + 540 * 60, start + 930 * 60
    if market == "US":
        return start + 570 * 60, start + 960 * 60
    return start, start + 86400


def session_state(market, ts):
    if market == "UP":
        return "OPEN_24H"
    ds, de = day_bounds(market, ts)
    if ds <= ts < de:
        return "IN_SESSION"
    if ts < ds:
        return "PRE_SESSION"
    return "CLOSED"


def _arrays(rows, kind):
    ts = np.fromiter((fast_ts(r[0], kind) for r in rows), dtype=np.int64, count=len(rows))
    o = np.array([r[1] for r in rows], dtype=np.float64)
    h = np.array([r[2] for r in rows], dtype=np.float64)
    l = np.array([r[3] for r in rows], dtype=np.float64)
    c = np.array([r[4] for r in rows], dtype=np.float64)
    v = np.array([r[5] for r in rows], dtype=np.float64)
    order = np.argsort(ts, kind="stable")
    return ts[order], o[order], h[order], l[order], c[order], v[order]


def _session_filtered(ts, o, h, l, c, v, market, mode):
    sm, mins = C.session_mask(ts, market, mode)
    ts, o, h, l, c, v = ts[sm], o[sm], h[sm], l[sm], c[sm], v[sm]
    return ts, o, h, l, c, v, mins[sm]


def symbol_bars(con, market, sym, since=None, cap=None, upto=None):
    """한 종목 봉(시각 범위 조회). ORDER BY ts DESC LIMIT 은 인덱스 역방향+랜덤조회로
    100배 느리므로(UP 실측 76ms 대 범위조회 0.6ms) **범위 조회**만 쓴다.

    UP의 ts_utc TEXT는 '2026-11-23 10:00:00'과 '2026-11-23T10:00:00' **두 형식이 섞여**
    있으므로 문자열 대소비교로 상·하한을 잡으면 하루가 통째로 잘린다(실측 사고).
    그래서 TEXT는 **날짜 경계로만** SQL 필터하고 경계는 파싱 후 수치로 정확히 자른다.
    """
    cfg = C.MARKETS[market]
    key = cfg["key"]
    if since is None:
        since = int(time.time()) - 72 * 3600
    since = int(since)
    if cfg["ts_kind"] == "text":
        d0 = datetime.fromtimestamp(since, timezone.utc).strftime("%Y-%m-%d 00:00:00")
        d1 = datetime.fromtimestamp((since if upto is None else int(upto)) + 86400,
                                   timezone.utc).strftime("%Y-%m-%d 00:00:00")
        rows = con.execute(
            f"SELECT ts_utc,open,high,low,close,volume FROM candles_1m "
            f"WHERE {key}=? AND ts_utc>=? AND ts_utc<? ORDER BY ts_utc", (sym, d0, d1)).fetchall()
    else:
        rows = con.execute(f"SELECT ts_utc,open,high,low,close,volume FROM candles_1m "
                           f"WHERE {key}=? AND ts_utc>=?" + (" AND ts_utc<=?" if upto is not None else "")
                           + " ORDER BY ts_utc",
                           (sym, since) if upto is None else (sym, since, int(upto))).fetchall()
    if len(rows) < 2:
        return None
    out = _arrays(rows, cfg["ts_kind"])
    ts = out[0]
    m = ts >= since
    if upto is not None:
        m &= ts <= int(upto)
    if not m.all():
        out = tuple(a[m] for a in out)
        if out[0].size < 2:
            return None
    if cap is not None and out[0].size > cap:
        out = tuple(a[-cap:] for a in out)
    return out


def symbol_receipts(con, market, sym, since, until=None):
    cfg = C.MARKETS[market]
    key = "market" if market == "UP" else "symbol"
    q = f"SELECT bar_ts,received_at FROM bar_receipts WHERE {key}=? AND bar_ts>=?"
    args = [sym, int(since)]
    if until is not None:
        q += " AND bar_ts<=?"
        args.append(int(until))
    return {int(r[0]): int(r[1]) for r in con.execute(q, tuple(args))}


def list_symbols(con, market):
    cfg = C.MARKETS[market]
    try:
        rows = [r[0] for r in con.execute(
            f"SELECT {cfg['key']} FROM fetch_log WHERE {cfg['key']} IS NOT NULL")]
        if len(rows) >= 20:
            return sorted(rows)
    except sqlite3.Error:
        pass
    return sorted(r[0] for r in con.execute(f"SELECT DISTINCT {cfg['key']} FROM candles_1m"))


def market_last_bar_by_day(store, market):
    """거래일별 시장 전체 마지막 봉 시각(조기폐장 관측용)."""
    out = {}
    for d in store.values():
        for t, dy in zip(d["ts"], d["days"]):
            k = int(dy)
            if t > out.get(k, 0):
                out[k] = int(t)
    return out


def last_bar_map(con, market):
    """종목별 마지막 봉 시각(1회 GROUP BY 스캔, 0.3~0.5초). 활성 종목 사전 필터용."""
    cfg = C.MARKETS[market]
    out = {}
    for r in con.execute(f"SELECT {cfg['key']}, MAX(ts_utc) FROM candles_1m GROUP BY {cfg['key']}"):
        out[r[0]] = fast_ts(r[1], cfg["ts_kind"]) if r[1] is not None else 0
    return out


def market_scan_possible(market, now_ts):
    """지금 새 봉 스캔이 의미 있는가(시장 수준 게이트). 휴장 중에는 종목 조회를 아예 하지 않는다."""
    if market == "UP":
        return True, "OPEN_24H"
    ds, de = day_bounds(market, now_ts)
    if ds <= now_ts < de:
        return True, "IN_SESSION"
    if now_ts < ds:
        last_end = de - 86400
        state = "PRE_SESSION"
    else:
        last_end = de
        state = "CLOSED"
    return (now_ts - last_end <= MAX_SCAN_DELAY), state


def load_bundle(market, mode, now_ts, symbols=None, fresh=True, deadline=None, active_sec=600,
                start_index=0):
    """시장 봉 묶음 로드(읽기 전용).

    fresh=True: ①시장 수준 세션 게이트(휴장이면 종목 조회 0) ②**봉 수신 영수증(bar_receipts,
    received_at 인덱스)**으로 최근 active_sec 안에 봉을 받은 종목만 후보로 삼는다. 영수증이
    없는 봉은 신호로 확정하지 않으므로(2-C) 이 필터는 신호를 잃지 않는다.
    deadline 까지 못 끝내면 start_index 기준 순환 순서로 끊고 next_index 를 남겨 다음 tick 이
    이어서 처리한다(중간 신호 누락 없음).
    """
    cfg = C.MARKETS[market]
    key = "market" if market == "UP" else "symbol"
    t0 = time.time()
    con = ro(cfg["db"])
    try:
        if fresh and symbols is None:
            ok, state = market_scan_possible(market, now_ts)
            if not ok:
                return {}, {}, dict(n_symbols=0, n_loaded=0, n_stale=0, truncated=0,
                                    listing_ms=0.0, session_state=state, gate="session_closed",
                                    next_index=0)
        if symbols is not None:
            syms = list(symbols)
        elif fresh:
            try:
                cand = {r[0] for r in con.execute(
                    f"SELECT {key} FROM bar_receipts WHERE received_at>=? GROUP BY {key}",
                    (int(now_ts) - int(active_sec),))}
            except sqlite3.Error:
                cand = set()
            syms = sorted(cand) if cand else list_symbols(con, market)
        else:
            syms = list_symbols(con, market)
        listing_ms = (time.time() - t0) * 1000.0
        day_start = day_bounds(market, now_ts)[0]
        if market == "UP":
            since = day_start - 300 * 60          # 당일 시작 + 5시간 히스토리(최대 1,740봉)
        else:
            since = now_ts - 26 * 3600            # 당일 세션 + 이전 세션 히스토리(최대 780봉)
        store, rc, stale = {}, {}, 0
        n = len(syms)
        next_index = start_index
        order = (syms[start_index:] + syms[:start_index]) if (start_index and symbols is None) else syms
        for i, s in enumerate(order):
            if deadline is not None and time.time() > deadline:
                next_index = (start_index + i) % max(n, 1)
                break
            got = symbol_bars(con, market, s, since=since, cap=LOOKBACK[market], upto=now_ts)
            if got is None:
                continue
            ts, o, h, l, c, v = got
            ts, o, h, l, c, v, mins = _session_filtered(ts, o, h, l, c, v, market, mode)
            if ts.size < C.MIN_HIST + 2:
                continue
            days = C.day_index(ts, market)
            if fresh:
                if now_ts - (int(ts[-1]) + 60) > MAX_SCAN_DELAY:
                    stale += 1
                    continue
            store[s] = dict(ts=ts, o=o, h=h, l=l, c=c, v=v, mins=mins, days=days)
            since_rc = int(ts[max(0, ts.size - 120)])
            rc[s] = symbol_receipts(con, market, s, since_rc)
        else:
            next_index = start_index if n == 0 else (start_index + len(order)) % n
        return store, rc, dict(n_symbols=n, n_loaded=len(store), n_stale=stale, truncated=0,
                               listing_ms=round(listing_ms, 1), gate="ok", next_index=next_index,
                               load_ms=round((time.time() - t0) * 1000.0, 1))
    finally:
        con.close()


# ───────────────────────────────────────────────────────────── 동결 버전
def load_version(market, version_dir=VER_DIR):
    fs = sorted(f for f in os.listdir(version_dir) if f.startswith(f"P78_{market}_") and f.endswith(".json"))
    if not fs:
        raise SystemExit(f"동결 버전 없음: {market} in {version_dir}")
    return json.load(open(f"{version_dir}/{fs[-1]}", encoding="utf-8"))


def score_one(ver, feats):
    w = np.asarray(ver["coef"], float)
    mu = np.asarray(ver["mean"], float)
    sd = np.asarray(ver["scale"], float)
    imp = np.asarray(ver["impute"], float)
    x = np.array([np.nan if feats.get(c) is None else float(feats[c]) for c in ver["features"]], float)
    z = np.where(np.isfinite(x), x, imp)
    return float(1.0 / (1.0 + math.exp(-(float(np.dot(w, (z - mu) / sd)) + float(ver.get("intercept", 0.0))))))


# ───────────────────────────────────────────────────────────── 2-A 정산
def settle_one(d, e_ts, e_px, tp_px, sl_px, now_ts, sess_end):
    """포지션 1건 정산. OPEN 이면 아직 확정하지 않는다(미성숙·자료 말단).
    반환: status('SETTLED'|'OPEN'), reason, exit_ts, exit_px, hold_min, obs_bars, net_pct, net_alt, ambiguous, note
    """
    ts, h, l, c = d["ts"], d["h"], d["l"], d["c"]
    # 진입 시각 e_ts 가 봉 시작과 정확히 일치하지 않을 수 있다(수신시각 종가 진입 = 중간 진입).
    # e_ts 를 포함하는 봉을 찾고, 봉 중간 진입이면 그 봉의 고저는 진입 전 움직임도 담고 있으므로
    # 그 봉은 청산 판정에서 제외한다(정직한 보수).
    j0 = int(np.searchsorted(ts, int(e_ts), side="right")) - 1
    if j0 < 0 or int(ts[j0]) > int(e_ts) or int(e_ts) >= int(ts[j0]) + 60:
        return dict(status="OPEN", reason=None, note="entry_bar_missing", obs_bars=0)
    start = j0 if int(e_ts) == int(ts[j0]) else j0 + 1
    deadline = int(e_ts) + MAX_HOLD_SEC
    hard_end = deadline if sess_end is None else min(deadline, int(sess_end))
    cutoff = int(now_ts) if sess_end is None else min(int(now_ts), int(sess_end))
    k_last = -1
    obs = 0
    for i in range(start, ts.size):
        t = int(ts[i])
        if t >= hard_end:
            break
        if t + 60 > cutoff:
            break
        k_last = i
        obs += 1
        s_hit = float(l[i]) <= sl_px
        t_hit = float(h[i]) >= tp_px
        if s_hit and t_hit:
            return dict(status="SETTLED", reason="AMBIGUOUS_ORDER", exit_ts=t + 60, exit_px=float(sl_px),
                        hold_min=(t + 60 - e_ts) / 60.0, obs_bars=obs,
                        net_pct=(float(sl_px) / e_px - 1.0) * 100.0,
                        net_alt=(float(tp_px) / e_px - 1.0) * 100.0, ambiguous=1, note="same_bar_tp_sl_sl_conservative")
        if s_hit:
            return dict(status="SETTLED", reason="SL", exit_ts=t + 60, exit_px=float(sl_px),
                        hold_min=(t + 60 - e_ts) / 60.0, obs_bars=obs,
                        net_pct=(float(sl_px) / e_px - 1.0) * 100.0, net_alt=None, ambiguous=0, note="")
        if t_hit:
            return dict(status="SETTLED", reason="TP", exit_ts=t + 60, exit_px=float(tp_px),
                        hold_min=(t + 60 - e_ts) / 60.0, obs_bars=obs,
                        net_pct=(float(tp_px) / e_px - 1.0) * 100.0, net_alt=None, ambiguous=0, note="")
    session_over = (sess_end is not None and int(sess_end) < deadline and int(now_ts) >= int(sess_end))
    if session_over:
        if k_last < 0:
            return dict(status="OPEN", reason=None, note="no_bar_before_session_end", obs_bars=0)
        return dict(status="SETTLED", reason="SESSION_END", exit_ts=int(ts[k_last]) + 60,
                    exit_px=float(c[k_last]), hold_min=(int(ts[k_last]) + 60 - e_ts) / 60.0,
                    obs_bars=obs, net_pct=(float(c[k_last]) / e_px - 1.0) * 100.0,
                    net_alt=None, ambiguous=0, note="session_closed")
    if int(now_ts) >= deadline:
        if k_last < 0:
            return dict(status="OPEN", reason=None, note="no_complete_bar_in_window", obs_bars=0)
        note = "" if int(ts[k_last]) + 60 >= deadline - 60 else "gap_before_deadline"
        return dict(status="SETTLED", reason="TIME", exit_ts=int(ts[k_last]) + 60,
                    exit_px=float(c[k_last]), hold_min=(int(ts[k_last]) + 60 - e_ts) / 60.0,
                    obs_bars=obs, net_pct=(float(c[k_last]) / e_px - 1.0) * 100.0,
                    net_alt=None, ambiguous=0, note=note)
    return dict(status="OPEN", reason=None, note="not_matured", obs_bars=obs)


def effective_session_end(market, entry_ts, now_ts, last_by_day):
    if market == "UP":
        return None
    ds, de = day_bounds(market, entry_ts)
    dy = C.day_index(np.array([int(entry_ts)], np.int64), market)[0]
    if int(now_ts) >= de:
        last = int(last_by_day.get(int(dy), 0))
        if last and last + 60 < de - 60:        # 조기폐장 관측(반일장)
            return last + 60
        return de
    return de


def record_exit(con, sig_id, e_px, res, cost_pct, seq):
    recomputed = (float(res["exit_px"]) / float(e_px) - 1.0) * 100.0
    con.execute(
        "INSERT OR REPLACE INTO exits(sig_id,exit_ts,exit_px,entry_px,reason,hold_min,obs_bars,"
        "net_pct,net_after_cost,recomputed_pct,net_alt_pct,ambiguous,settle_seq,settled_at) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (sig_id, int(res["exit_ts"]), float(res["exit_px"]), float(e_px), res["reason"],
         float(res["hold_min"]), int(res.get("obs_bars", 0)), float(res["net_pct"]),
         float(res["net_pct"]) - float(cost_pct), round(recomputed, 12),
         (None if res.get("net_alt") is None else float(res["net_alt"])),
         int(res.get("ambiguous", 0)), int(seq), now_kst_str()))
    con.execute("UPDATE signals SET status='SETTLED', status_note=? WHERE sig_id=? AND status='OPEN'",
                (res.get("note") or "", sig_id))


# ───────────────────────────────────────────────────────────── tick
def ceil_minute(ts):
    ts = int(ts)
    return ts if ts % 60 == 0 else (ts // 60 + 1) * 60


def run_market(market, con, now_ts, ver, deadline, dry_run=False, loader=load_bundle,
               verbose=True, settle_only=False):
    t0 = time.time()
    mode = MARKET_MODE[market]
    cfg = C.MARKETS[market]
    cost_pct = float(ver.get("cost_pct", cfg["cost"] * 100.0))
    round_no = (con.execute("SELECT COALESCE(MAX(round_no),0) FROM ticks WHERE market=?", (market,)).fetchone()[0] or 0) + 1
    tick_id = f"tk-{market}-{int(now_ts)}-{round_no}"
    stat = dict(tick_id=tick_id, market=market, round_no=round_no, mode=mode,
                session_state=session_state(market, now_ts),
                n_symbols=0, n_symbols_scanned=0, n_bars=0, n_pattern_candidates=0, n_scored=0,
                n_signals=0, n_blocked_receipt=0, n_blocked_cooldown=0, n_blocked_slot=0,
                n_stale_skipped=0, n_open_evaluated=0, n_settled=0, n_open_remaining=0,
                n_expired=0, n_pending=0, cursor_before=None, cursor_after=None,
                baseline_init=0, truncated=0, delayed_recovery=0, elapsed_ms=0.0,
                mock_ts=int(now_ts), errors="", note="", signals=[])
    # ── 열린/대기 포지션 정산에 쓸 종목 봉 로드(신선도 무관)
    pos = con.execute("SELECT sig_id,symbol,sim_entry_ts,entry_px,tp_px,sl_px,calc_done_ts,"
                      "status,delayed_recovery,version FROM signals WHERE market=? AND status IN ('OPEN','PENDING_ENTRY')",
                      (market,)).fetchall()
    need = sorted({r[1] for r in pos})
    settle_store = {}
    if need:
        settle_store, settle_rc, _ = loader(market, mode, now_ts, symbols=need, fresh=False, deadline=deadline)
    last_by_day = market_last_bar_by_day(settle_store, market) if settle_store else {}
    # (a) 정산 — OPEN 은 매 tick 재평가
    seq = (con.execute("SELECT COALESCE(MAX(settle_seq),0) FROM exits").fetchone()[0] or 0)
    for (sig_id, sym, e_ts, e_px, tp_px, sl_px, cdone, st, drec, _v) in pos:
        if st != "OPEN":
            continue
        stat["n_open_evaluated"] += 1
        d = settle_store.get(sym)
        if d is None:
            stat["n_open_remaining"] += 1
            continue
        sess_end = effective_session_end(market, e_ts, now_ts, last_by_day)
        res = settle_one(d, int(e_ts), float(e_px), float(tp_px), float(sl_px), now_ts, sess_end)
        if res["status"] == "SETTLED" and not dry_run:
            seq += 1
            record_exit(con, sig_id, float(e_px), res, cost_pct, seq)
            stat["n_settled"] += 1
            stat.setdefault("_settled_ids", []).append(sig_id)
        elif res["status"] == "SETTLED":
            stat["n_settled"] += 1
        else:
            stat["n_open_remaining"] += 1
            if not dry_run:
                con.execute("UPDATE signals SET status_note=? WHERE sig_id=? AND status='OPEN'",
                            (f"open:{res.get('note')}", sig_id))
    # (b) 진입 — PENDING_ENTRY 를 관측 가능한 첫 봉 시가로 체결/만료
    pend = con.execute("SELECT sig_id,symbol,calc_done_ts,bar_confirm_ts,signal_close FROM signals "
                       "WHERE market=? AND status='PENDING_ENTRY'", (market,)).fetchall()
    for (sig_id, sym, cdone, bconf, sclose) in pend:
        d = settle_store.get(sym)
        if d is None:
            d = loader(market, mode, now_ts, symbols=[sym], fresh=False, deadline=deadline)[0].get(sym)
        if d is None:
            stat["n_pending"] += 1
            continue
        rcs = settle_rc.get(sym) or {}
        # 판단·수신 전에 이미 지나간 가격은 쓰지 않는다.
        # 규칙: receipt 가 (calc_done, calc_done+300] 안인 **첫 봉**을 쓴다.
        #   ① 그 봉이 calc_done 이후에 시작됐으면 → 봉 시가(진입시각 = 봉 시작)
        #   ② 이미 시작돼 있던 봉이면 → 봉 종가(진입시각 = 수신시각: 그때 관측 가능한 가격)
        cands = sorted((int(r), int(t)) for t, r in rcs.items()
                       if int(r) > int(cdone) and int(r) <= int(cdone) + ENTRY_VALID_SEC)
        j = -1
        e_ts = e_px = rcp_used = None
        if cands:
            rcp, t = cands[0]
            j = int(np.searchsorted(d["ts"], t, side="left"))
            if j >= d["ts"].size or int(d["ts"][j]) != t:
                j = -1
            else:
                rcp_used = rcp
                if t > int(cdone):
                    e_ts, e_px = t, float(d["o"][j])
                else:
                    e_ts, e_px = rcp, float(d["c"][j])
        if j < 0:
            if int(now_ts) > int(cdone) + ENTRY_VALID_SEC:
                if not dry_run:
                    con.execute("UPDATE signals SET status='EXPIRED_NO_FILL', status_note=? WHERE sig_id=?",
                                ("no_observable_price_in_validity", sig_id))
                stat["n_expired"] += 1
            else:
                stat["n_pending"] += 1
            continue
        delay = e_ts - int(cdone)
        tp_px = round(e_px * (1.0 + TP_PCT / 100.0), 10)
        sl_px = round(e_px * (1.0 - SL_PCT / 100.0), 10)
        drec = 1 if int(bconf) and (int(now_ts) - int(bconf)) > DELAYED_RECOVERY_SEC else 0
        if not dry_run:
            con.execute("UPDATE signals SET sim_entry_ts=?, entry_receipt_ts=?, entry_px=?, tp_px=?, sl_px=?, "
                        "expire_ts=?, entry_delay_sec=?, entry_vs_signal_pct=?, delayed_recovery=?, "
                        "status='OPEN', status_note='entered' WHERE sig_id=? AND status='PENDING_ENTRY'",
                        (e_ts, rcp_used, e_px, tp_px, sl_px, int(e_ts) + MAX_HOLD_SEC, delay,
                         round((e_px / float(sclose) - 1.0) * 100.0, 6) if sclose else None,
                         drec, sig_id))
        stat["n_open_remaining"] += 1
    if not dry_run:
        con.commit()
    # (c) 신규 봉 스캔
    if not settle_only:
        cur = {r[0]: int(r[1]) for r in con.execute(
            "SELECT symbol,last_bar_ts FROM cursors WHERE market=?", (market,))}
        ss0 = con.execute("SELECT next_index FROM scan_state WHERE market=?", (market,)).fetchone()
        start_index = int(ss0[0]) if ss0 and ss0[0] is not None else 0
        min_cur = min(cur.values()) if cur else None
        # 종목 사전 필터 임계: 커서보다 새 봉이 있을 수 없는 종목은 조회하지 않는다(정확성 유지)
        active_sec = 600 if min_cur is None else max(600, int(now_ts) - (int(min_cur) + 60))
        scan_store, rc, linfo = loader(market, mode, now_ts, fresh=True, deadline=deadline,
                                       active_sec=active_sec, start_index=start_index)
        stat["n_symbols"] = linfo.get("n_symbols", len(scan_store))
        stat["n_stale_skipped"] = linfo.get("n_stale", 0)
        stat["n_symbols_loaded"] = linfo.get("n_loaded", len(scan_store))
        new_idx = int(linfo.get("next_index", start_index) or 0)
        if not scan_store:
            stat["note"] = f"no_fresh_symbol:{stat['session_state']}"
        else:
            idx = C.market_index(scan_store)
            look = C.MktLookup(idx)
            floor = C.MARKETS[market]["turnover_floor"]
            sy = list(scan_store.items())
            stat["cursor_before"] = (min(cur.values()) if cur else None)
            nscanned = 0
            new_sigs = []
            for sym, d in sy:
                if time.time() > deadline:
                    stat["truncated"] = 1
                    break
                nscanned += 1
                last = int(d["ts"][-1])
                c0 = cur.get(sym)
                if c0 is None:
                    # 첫 회차: **마지막 확정봉 1개만** 평가한다(과거 재생 금지).
                    conf = d["ts"][d["ts"] + 60 <= now_ts]
                    c0 = int(conf[-1]) - 60 if conf.size else last
                    stat["baseline_init"] += 1
                m30a, m60a = look.at(d["ts"])
                idxs = np.flatnonzero((d["ts"] > c0) & (d["ts"] + 60 <= now_ts))
                if idxs.size == 0:
                    continue
                for i in idxs:
                    i = int(i)
                    bar_ts = int(d["ts"][i])
                    bconf = bar_ts + 60
                    if int(now_ts) - bconf > MAX_SCAN_DELAY:
                        stat["n_stale_skipped"] += 1
                        continue
                    stat["n_bars"] += 1
                    # 조기 탈락: turnover_60 게이트(패턴 공통 조건)를 먼저 확인
                    if i >= 59:
                        tv60 = float(np.sum(d["c"][i - 59:i + 1] * d["v"][i - 59:i + 1]))
                        if np.isfinite(tv60) and tv60 < floor:
                            continue
                    fv = FE.features_at(d, i, float(m30a[i]), float(m60a[i]))
                    if not np.isfinite(fv["turnover_60"]):
                        continue
                    flags = FE.pattern_flags_at(fv, float(d["c"][i]), floor)
                    hit = [p for p in FE.PATTERNS if flags[p]]
                    if not hit:
                        continue
                    stat["n_pattern_candidates"] += 1
                    p = score_one(ver, fv)
                    stat["n_scored"] += 1
                    if p < float(ver["threshold"]):
                        continue
                    ra = (rc.get(sym) or {}).get(bar_ts)
                    if ra is None:
                        stat["n_blocked_receipt"] += 1
                        continue
                    # 게이트: 슬롯·쿨다운
                    n_open = con.execute("SELECT COUNT(*) FROM signals WHERE market=? AND version=? "
                                         "AND status IN ('OPEN','PENDING_ENTRY')", (market, ver["version"])).fetchone()[0]
                    last_sig = con.execute("SELECT COALESCE(MAX(COALESCE(sim_entry_ts,calc_done_ts)),0) "
                                           "FROM signals WHERE market=? AND symbol=?", (market, sym)).fetchone()[0]
                    gate = "OK"
                    if last_sig and int(bar_ts) - int(last_sig) < COOLDOWN_SEC:
                        gate = "COOLDOWN"
                        stat["n_blocked_cooldown"] += 1
                    elif n_open >= SLOTS:
                        gate = "SLOT_FULL"
                        stat["n_blocked_slot"] += 1
                    drec = 1 if (int(now_ts) - bconf) > DELAYED_RECOVERY_SEC else 0
                    if drec:
                        stat["delayed_recovery"] += 1
                    sig_id = f"{ver['version']}|{market}|{sym}|{bar_ts}"
                    status = "PENDING_ENTRY" if gate == "OK" else "SKIPPED_GATE"
                    if not dry_run:
                        con.execute(
                            "INSERT OR IGNORE INTO signals(sig_id,version,market,symbol,pattern,score,threshold,"
                            "bar_start_ts,bar_confirm_ts,first_received_ts,calc_done_ts,decision_ts,entry_plan_ts,"
                            "sim_entry_ts,entry_px,signal_close,entry_vs_signal_pct,entry_delay_sec,tp_px,sl_px,"
                            "expire_ts,delayed_recovery,gate,status,status_note,created_at) VALUES("
                            "?,?,?,?,?,?,?,?,?,?,?,?,?,"          # 1-13
                            "NULL,NULL,?,NULL,NULL,NULL,NULL,NULL,"  # 14-21 (sim_entry..expire)
                            "?,?,?,?,'created')",                    # 22-26
                            (sig_id, ver["version"], market, sym, hit[0], round(p, 6), float(ver["threshold"]),
                             bar_ts, bconf, int(ra), int(now_ts), int(now_ts), ceil_minute(now_ts),
                             float(d["c"][i]), drec, gate, status, ""))
                    stat["n_signals"] += 1
                    if gate == "OK":
                        stat.setdefault("_new_ids", []).append(sig_id)
                    new_sigs.append(dict(sym=sym, bar_start_ts=bar_ts, score=round(p, 6), pattern=hit[0],
                                         gate=gate, delayed_recovery=drec, first_received_ts=int(ra)))
                if not dry_run and idxs.size:
                    con.execute("INSERT OR REPLACE INTO cursors(market,symbol,last_bar_ts,updated_at) "
                                "VALUES(?,?,?,?)",
                                (market, sym, int(d["ts"][idxs[-1]]), now_kst_str()))
            stat["n_symbols_scanned"] = nscanned
            stat["signals"] = new_sigs[:10]
            if not dry_run:
                stat["cursor_after"] = (con.execute("SELECT MIN(last_bar_ts) FROM cursors WHERE market=?",
                                                    (market,)).fetchone()[0])
                con.execute("INSERT OR REPLACE INTO scan_state(market,next_index,updated_at) VALUES(?,?,?)",
                            (market, new_idx, now_kst_str()))
                con.commit()
    stat["elapsed_ms"] = round((time.time() - t0) * 1000, 1)
    if not dry_run:
        stat["n_open_remaining"] = con.execute(
            "SELECT COUNT(*) FROM signals WHERE market=? AND status='OPEN'", (market,)).fetchone()[0]
        stat["n_pending"] = con.execute(
            "SELECT COUNT(*) FROM signals WHERE market=? AND status='PENDING_ENTRY'", (market,)).fetchone()[0]
        con.execute(
            "INSERT OR REPLACE INTO ticks(tick_id,run_at,market,round_no,mode,session_state,n_symbols,"
            "n_symbols_loaded,n_symbols_scanned,n_bars,n_pattern_candidates,n_scored,n_signals,n_blocked_receipt,"
            "n_blocked_cooldown,n_blocked_slot,n_stale_skipped,n_open_evaluated,n_settled,n_open_remaining,"
            "n_expired,n_pending,cursor_before,cursor_after,baseline_init,truncated,delayed_recovery,"
            "elapsed_ms,mock_ts,errors,note) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (stat["tick_id"], now_kst_str(), market, round_no, mode, stat["session_state"],
             stat["n_symbols"], stat.get("n_symbols_loaded", 0), stat["n_symbols_scanned"],
             stat["n_bars"], stat["n_pattern_candidates"],
             stat["n_scored"], stat["n_signals"], stat["n_blocked_receipt"], stat["n_blocked_cooldown"],
             stat["n_blocked_slot"], stat["n_stale_skipped"], stat["n_open_evaluated"], stat["n_settled"],
             stat["n_open_remaining"], stat["n_expired"], stat["n_pending"], stat["cursor_before"],
             stat["cursor_after"], stat["baseline_init"], stat["truncated"], stat["delayed_recovery"],
             stat["elapsed_ms"], stat["mock_ts"], stat["errors"], stat["note"]))
        con.commit()
    if verbose:
        print(json.dumps({k: v for k, v in stat.items() if k != "signals" and not k.startswith("_")},
                         ensure_ascii=False), flush=True)
    return stat


def _fmt_kst(ts, with_date=False):
    try:
        d = datetime.fromtimestamp(int(ts), KST)
        return d.strftime("%m-%d %H:%M") if with_date else d.strftime("%H:%M:%S")
    except Exception:
        return "-"


NOTIFY_HEADER = "[전진검증 중 · 실험 후보 (비거래)]"


def notify_pending(con, stats, now_ts, dry_run=False, max_lines=(8, 5)):
    """이번 회차 신규 예측·신규 확정 청산만 텔레그램 직송(AI 0원).
    중복 방지: notified(id) 영구 가드 — 같은 sig_id 는 두 번 보내지 않는다.
    발송 실패해도 check.sh 는 정상(exit 1) 유지 → 다음 tick 에 재시도한다.
    """
    sig_ids, exit_ids = [], []
    for s in stats:
        sig_ids += s.get("_new_ids", [])
        exit_ids += s.get("_settled_ids", [])
    if not sig_ids and not exit_ids:
        return dict(sent=False, reason="nothing_new", n_new_signals=0, n_new_exits=0)
    done = {r[0] for r in con.execute("SELECT id FROM notified WHERE sent_at IS NOT NULL")}
    fresh_sig = [x for x in sig_ids if x not in done]
    fresh_exit = [x for x in exit_ids if ("exit:" + x) not in done]
    if not fresh_sig and not fresh_exit:
        return dict(sent=False, reason="already_notified", n_new_signals=0, n_new_exits=0)
    rows_s = []
    for x in fresh_sig:
        r = con.execute("SELECT market,symbol,pattern,score,threshold,bar_confirm_ts,first_received_ts,"
                        "calc_done_ts,delayed_recovery FROM signals WHERE sig_id=?", (x,)).fetchone()
        if r:
            rows_s.append(r)
    rows_x = []
    for x in fresh_exit:
        r = con.execute("SELECT s.market,s.symbol,e.reason,e.net_pct,e.net_after_cost,e.hold_min,e.ambiguous "
                        "FROM exits e JOIN signals s ON s.sig_id=e.sig_id WHERE e.sig_id=?", (x,)).fetchone()
        if r:
            rows_x.append(r)
    lines = [f"<b>{NOTIFY_HEADER}</b>",
             f"P78 Shadow(동결 3버전) 자동 tick · {datetime.fromtimestamp(int(now_ts), KST).strftime('%Y-%m-%d %H:%M')} KST",
             ""]
    if rows_s:
        lines.append(f"<b>신규 예측 {len(rows_s)}건</b>(모의 진입 대기)")
        for (mk, sym, pat, sc, th, bconf, rcv, cdone, drec) in rows_s[:max_lines[0]]:
            lines.append(f"· {mk} {sym} {pat} p={sc:.3f}≥{th:.3f} · 확정 {_fmt_kst(bconf)} · "
                         f"수신 {_fmt_kst(rcv)} · 지연 {int(cdone) - int(bconf)}초"
                         + (" (지연복구)" if drec else ""))
        if len(rows_s) > max_lines[0]:
            lines.append(f"· 외 {len(rows_s) - max_lines[0]}건")
    if rows_x:
        if rows_s:
            lines.append("")
        lines.append(f"<b>확정 청산 {len(rows_x)}건</b>(모의)")
        for (mk, sym, reason, net, netc, hold, amb) in rows_x[:max_lines[1]]:
            lines.append(f"· {mk} {sym} {reason}{'·동일봉TP/SL' if amb else ''} "
                         f"원 {net:+.2f}% → 순 {netc:+.2f}% · 보유 {hold:.0f}분")
        if len(rows_x) > max_lines[1]:
            lines.append(f"· 외 {len(rows_x) - max_lines[1]}건")
    lines += ["", "⚠ 실전 매수 추천 아님 · 실주문·실거래 0 · 동결 후 전진 관측 중",
              "과거 검증 평균 순손익 음수 · 이 알림은 AI 호출 없는 자동 직송입니다."]
    body = "\n".join(lines)
    if dry_run:
        return dict(sent=False, reason="dry_run", body=body, n_new_signals=len(rows_s), n_new_exits=len(rows_x))
    ok, reason = False, None
    try:
        sys.path.insert(0, "<WORKSPACE>/research")
        import telegram_reporter as T     # noqa: E402 — 설정·토큰은 이 모듈만 읽는다
        tg = T.Telegram()
        ok = tg.send(body)
        reason = None if ok else (tg.reason or "send_failed")
    except Exception as e:                 # 텔레그램 실패가 tick 을 죽이지 않는다
        reason = f"{type(e).__name__}:{e}"
    if ok:
        for x in fresh_sig:
            con.execute("INSERT OR REPLACE INTO notified(id,kind,market,sent_at,attempts) VALUES(?,?,?,?,1)",
                        (x, "signal", x.split("|")[1] if x.count("|") > 1 else "", now_kst_str()))
        for x in fresh_exit:
            con.execute("INSERT OR REPLACE INTO notified(id,kind,market,sent_at,attempts) VALUES(?,?,?,?,1)",
                        ("exit:" + x, "exit", x.split("|")[1] if x.count("|") > 1 else "", now_kst_str()))
        con.commit()
    else:
        for x in fresh_sig + fresh_exit:
            con.execute("INSERT INTO notified(id,kind,market,sent_at,attempts) VALUES(?,?,?,NULL,1) "
                        "ON CONFLICT(id) DO UPDATE SET attempts=attempts+1",
                        (x if x in fresh_sig else "exit:" + x, "signal" if x in fresh_sig else "exit", ""))
        con.commit()
    return dict(sent=bool(ok), reason=reason, n_new_signals=len(rows_s), n_new_exits=len(rows_x))


def tick(markets, state_path, now_ts=None, max_sec=45.0, dry_run=False, loader=load_bundle,
         version_dir=VER_DIR, version_override=None, settle_only=False, verbose=True):
    now_ts = int(time.time()) if now_ts is None else int(now_ts)
    global_deadline = time.time() + float(max_sec)
    con = open_state(state_path)
    out = []
    weights = {"UP": 0.18, "KR": 0.37, "US": 0.45}
    try:
        for j, m in enumerate(markets):
            ver = (version_override or {}).get(m) or load_version(m, version_dir)
            rem_t = max(2.0, global_deadline - time.time())
            rem_w = sum(weights.get(x, 0.25) for x in markets[j:]) or 1.0
            mdeadline = min(global_deadline, time.time() + rem_t * weights.get(m, 0.25) / rem_w)
            try:
                out.append(run_market(m, con, now_ts, ver, mdeadline, dry_run=dry_run, loader=loader,
                                      verbose=verbose, settle_only=settle_only))
            except Exception as e:      # 시장 단위 격리 — 한 시장 실패가 다른 시장 tick 을 막지 않는다
                err = f"{m}:{type(e).__name__}:{e}"
                if not dry_run:
                    con.execute("INSERT OR REPLACE INTO ticks(tick_id,run_at,market,round_no,mode,errors) "
                                "VALUES(?,?,?,?,?,?)",
                                (f"tk-{m}-{now_ts}-ERR", now_kst_str(), m, -1, MARKET_MODE[m], err[:500]))
                    con.commit()
                out.append(dict(market=m, error=err))
                if verbose:
                    print(json.dumps(dict(market=m, error=err), ensure_ascii=False), flush=True)
        note = None
        if not dry_run:
            note = notify_pending(con, out, now_ts)
            if verbose:
                print(json.dumps(dict(notify=note), ensure_ascii=False), flush=True)
    finally:
        con.close()
    return out


def status(state_path, verbose=True):
    con = open_state(state_path)
    q = lambda s, a=(): con.execute(s, a).fetchall()
    d = dict(
        ticks_by_market=[dict(market=r[0], rounds=r[1], last_run=r[2]) for r in
                         q("SELECT market,COUNT(*),MAX(run_at) FROM ticks GROUP BY market")],
        signals_by_status=[dict(market=r[0], status=r[1], n=r[2]) for r in
                           q("SELECT market,status,COUNT(*) FROM signals GROUP BY market,status")],
        exits=[dict(market=r[1], reason=r[2], n=r[0], mean_net=round(r[3], 4) if r[3] is not None else None)
               for r in q("SELECT COUNT(*),s.market,e.reason,AVG(e.net_pct) FROM exits e "
                          "JOIN signals s ON s.sig_id=e.sig_id GROUP BY s.market,e.reason")],
        exit_arith_max_abs_diff=None,
        cursors=[dict(market=r[0], n=r[1], min_ts=r[2], max_ts=r[3]) for r in
                 q("SELECT market,COUNT(*),MIN(last_bar_ts),MAX(last_bar_ts) FROM cursors GROUP BY market")],
    )
    r = q("SELECT MAX(ABS(net_pct-recomputed_pct)) FROM exits")
    d["exit_arith_max_abs_diff"] = r[0][0] if r and r[0][0] is not None else None
    con.close()
    if verbose:
        print(json.dumps(d, ensure_ascii=False, indent=1))
    return d


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["tick", "status"])
    ap.add_argument("--markets", default="UP,KR,US")
    ap.add_argument("--state", required=True, help="원장 폴더(쓰기·검사 동일 경로)")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--max-sec", type=float, default=45.0)
    ap.add_argument("--now", type=int, default=None, help="모의 기준시각(epoch, 테스트용)")
    ap.add_argument("--version-dir", default=VER_DIR)
    a = ap.parse_args()
    state = a.state
    db = os.path.join(os.path.abspath(state), "p78_shadow.db")
    if a.cmd == "tick":
        mk = [x.strip() for x in a.markets.split(",") if x.strip()]
        tick(mk, db, now_ts=a.now, max_sec=a.max_sec, dry_run=a.dry_run, version_dir=a.version_dir)
    else:
        status(db)
