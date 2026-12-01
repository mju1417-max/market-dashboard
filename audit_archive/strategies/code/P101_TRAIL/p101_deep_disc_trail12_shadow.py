#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P101_DEEP_DISC_TRAIL12 Shadow — 깊은 할인 + 트레일 12% 독립 전진 관측.

비거래·관측 전용. upbit 1분봉 DB 는 mode=ro 로만 읽고, 쓰기는 이 액션의 state/ 안에서만.
주문·추천·발송·원장 수정 없음. GEN3/ZVOL 원장·모의투자·채점 액션은 건드리지 않는다.

규칙(고정 — 바꾸지 않는다)
  대상      : 업비트 KRW 전 종목(fetch_log)
  신호      : 판단 시점 t 에 '실제로 수신되어 있던' 마지막 완료봉 기준
              close / max(high, 직전 1440분) - 1 <= -10.0%
              직전 60분 거래대금 >= 1억원(수집 커버리지 보정 추정치, raw 함께 기록)
              종목당 KST 1일 1회
  진입      : 판단 시각(실제 수신 + 판단 완료) 이후 집행 가능한 첫 봉 시가
              (= max(t+5분, 수신시각, 관측 다음 분) 이후 첫 봉). t+60분 내 미체결은 no_fill.
  청산 2갈래(같은 진입·같은 비용에서 나란히 기록)
              기준군 base24 : 24시간(1440분) 고정 청산
              비교군 trail12: 진입 후 최고가 대비 -12.0% 트레일링, 24시간 상한
  비용      : 왕복 0.20%p 차감(모든 손익은 순손익)
  동시 보유 : 슬롯 5 / 10 / 무제한 각각의 자금 점유율·자본 수익률·MDD 집계

tick 은 5분 주기. 신호가 없고 미성숙이면 rc=1(quiet). 전진 표본이 성숙한 회차에만 rc=0.
replay 는 과거 구간 재계산(retro)으로 구현 재현성·대조용 — 판정 표본이 아니다.
"""
from __future__ import annotations

import argparse
import bisect
import calendar
import collections
import heapq
import json
import os
import sqlite3
import sys
import time

import numpy as np

WS = "<WORKSPACE>"
UP_STATE = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state")
UP_DB = os.path.join(UP_STATE, "upbit_1m.db")
UP_DB_RO = os.path.join(UP_STATE, "upbit_1m.replica.db")
ARCH_PART = os.path.join(UP_STATE, "archive", "upbit_1m_hist_pre20261121_20261127T160659.db")
SUMMARY_OUT = os.path.join(WS, "research", "evaluation_summaries",
                           "p101_deep_disc_trail12_shadow_latest.json")

KST_OFF = 9 * 3600
RULE_ID = "P101_DEEP_DISC_TRAIL12"
VERSION = "p101/1.0.0"
DISC_THR = -0.10            # close/high24 - 1 <= -10%
TV60_MIN = 100_000_000.0    # 직전 60분 거래대금 >= 1억원
TRAIL_PCT = 12.0            # 트레일 폭(%)
MAX_HOLD_MIN = 1440         # 24시간 상한
COST_PCT = 0.20             # 왕복 비용(%p)
ENTRY_DELAY_MIN = 5         # t+5분
ENTRY_MAX_WAIT_MIN = 60     # 미체결 확정까지 대기 상한
WIN24_MIN = 1440
MIN_BARS_24H = 120          # 24h 고점 신뢰 최소 봉수(수집 커버리지 가드)
FIRST_SIGHT_GRACE_SEC = 900   # 콜드스타트 평가 구간(15분). 그 이전 봉은 소급 진입 금지로 건너뛴다.
MIN_BARS_60M = 6            # 60분 거래대금 추정 최소 봉수
ORDER_KRW = 1_000_000.0     # 미체결 위험 산정용 가정 주문금액
SLOT_CAPS = (5, 10, None)   # 동시 보유 슬롯 한도(무제한=None)
VERIFY_PLAN = dict(min_closed_base=50, min_days=14,
                   criteria=["① 기준군(24h 고정) 비용차감 평균 > 0",
                             "② 비교군(트레일12) 비용차감 평균 > 기준군 평균",
                             "③ 일 블록 부트스트랩 95% CI 하한 > 0",
                             "④ 슬롯 10 자본 수익률 > 0 이고 MDD 가 관측 상한 내"],
                   note="P101 리포트 8장 '전진 검증은 아직 없다' → Shadow 전진. 충족 전 표기는 "
                        "'전진검증 중 · 비거래'이고 이 액션은 승격하지 않는다.")
TIER = "전진검증 중 · 비거래"


# ------------------------------------------------------------------ 공통
def now_s() -> int:
    return int(time.time())


def iso(ep=None) -> str:
    t = now_s() if ep is None else int(ep)
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(t + KST_OFF))


def utc_str(ep: int) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(int(ep)))


def kst_day(ep: int) -> str:
    return time.strftime("%Y-%m-%d", time.gmtime(int(ep) + KST_OFF))


def _parse_utc(s: str) -> int:
    """'YYYY-MM-DDTHH:MM:SS'(UTC) → epoch. strptime 보다 훨씬 빠른 정수 파싱."""
    return calendar.timegm((int(s[0:4]), int(s[5:7]), int(s[8:10]),
                            int(s[11:13]), int(s[14:16]), int(s[17:19]), 0, 0, 0))


def save_json(path: str, d) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(d, fh, ensure_ascii=False, indent=None, separators=(",", ":"))
    os.replace(tmp, path)


def load_json(path: str):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def log_line(state_dir: str, line: str) -> None:
    p = os.path.join(state_dir, "tick.log")
    try:
        with open(p, "a", encoding="utf-8") as fh:
            fh.write(line + "\n")
        if os.path.getsize(p) > 300_000:
            keep = open(p, encoding="utf-8").read().splitlines()[-1200:]
            open(p, "w", encoding="utf-8").write("\n".join(keep) + "\n")
    except OSError:
        pass


# ------------------------------------------------------------------ DB
def _connect(path: str):
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=8)
    con.execute("pragma busy_timeout=8000")
    con.execute("pragma cache_size=-65536")
    return con


def open_cons(paths):
    cons = []
    for p in paths:
        if p and os.path.exists(p):
            try:
                cons.append((_connect(p), p))
            except sqlite3.Error:
                continue
    if not cons:
        raise RuntimeError("upbit 1분봉 DB 없음")
    return cons


def pick_live_cons():
    """평시 tick 용 연결. 원본(upbit_1m.db)이 신선하면 원본 — bar_receipts 는 replica 에 복제되지
    않으므로(2026-11-28 실측) 수신 기반 판단에는 원본이 필요하다. 원본이 낡았으면 replica."""
    cons = open_cons([UP_DB, UP_DB_RO])
    for con, path in cons:
        try:
            row = con.execute("select max(ts_utc) from candles_1m where market='KRW-BTC'").fetchone()
            latest = _parse_utc(row[0]) if row and row[0] else 0
            if now_s() - latest <= 1800:
                return con, path
        except sqlite3.Error:
            continue
    return cons[0]


def markets_of(con) -> list:
    try:
        rows = [r[0] for r in con.execute("select market from fetch_log")]
    except sqlite3.Error:
        rows = []
    if not rows:
        rows = [r[0] for r in con.execute("select distinct market from candles_1m")]
    return sorted(m for m in rows if m.startswith("KRW-"))


def load_market(cons, market: str, lo_ep: int, hi_ep: int):
    """[lo,hi] 구간 봉을 종목 PK 인덱스로만 조회(풀 스캔 없음). 여러 DB 는 ts 병합(뒤가 최신)."""
    if not isinstance(cons, (list, tuple)):
        cons = [(cons, "")]
    lo, hi = utc_str(lo_ep), utc_str(hi_ep)
    tss, op, hi_, lo_, cl, tv = [], [], [], [], [], []
    for con, _ in cons:
        rows = con.execute(
            "select ts_utc,open,high,low,close,trade_price from candles_1m "
            "where market=? and ts_utc>=? and ts_utc<=? order by ts_utc", (market, lo, hi)).fetchall()
        if not rows:
            continue
        tss.append(np.array([_parse_utc(r[0]) for r in rows], np.int64))
        op.append(np.array([float(r[1]) for r in rows]))
        hi_.append(np.array([float(r[2]) for r in rows]))
        lo_.append(np.array([float(r[3]) for r in rows]))
        cl.append(np.array([float(r[4]) for r in rows]))
        tv.append(np.array([float(r[5] or 0.0) for r in rows]))
    if not tss:
        return None
    if len(tss) == 1:
        return dict(ts=tss[0], open=op[0], high=hi_[0], low=lo_[0], close=cl[0], tv=tv[0])
    ts = np.concatenate(tss)
    order = np.argsort(ts, kind="stable")
    ts = ts[order]
    # 같은 ts 중복은 뒤(최신 소스) 값만
    _, keep_rev = np.unique(ts[::-1], return_index=True)
    keep = np.sort(len(ts) - 1 - keep_rev)
    return dict(ts=ts[keep],
                open=np.concatenate(op)[order][keep], high=np.concatenate(hi_)[order][keep],
                low=np.concatenate(lo_)[order][keep], close=np.concatenate(cl)[order][keep],
                tv=np.concatenate(tv)[order][keep])


def latest_bar(con, market: str):
    row = con.execute("select ts_utc,close from candles_1m where market=? "
                      "order by ts_utc desc limit 1", (market,)).fetchone()
    if not row:
        return None
    return _parse_utc(row[0]), float(row[1])


def bar_receipt(con, market: str, bar_ep: int):
    """그 봉이 실제로 수신된 시각(epoch). 영수증이 없으면 None(추정하지 않는다)."""
    try:
        row = con.execute("select received_at from bar_receipts where market=? and bar_ts=?",
                          (market, int(bar_ep))).fetchone()
    except sqlite3.Error:
        return None
    return int(row[0]) if row else None


def price_at_epoch(con, market: str, ep: int):
    """ep 시점 집행 가능 가격. 반환 (price, bar_ts, kind).
    kind: covering_close(그 분 봉 종가) / next_open(직후 봉 시가) / last_close(직전 봉 종가·지연)."""
    row = con.execute("select ts_utc,close from candles_1m where market=? and ts_utc<=? "
                      "order by ts_utc desc limit 1", (market, utc_str(ep))).fetchone()
    if row:
        ts = _parse_utc(row[0])
        if ts <= ep < ts + 60:
            return float(row[1]), ts, "covering_close"
    nxt = con.execute("select ts_utc,open from candles_1m where market=? and ts_utc>? "
                      "order by ts_utc asc limit 1", (market, utc_str(ep))).fetchone()
    if nxt:
        return float(nxt[1]), _parse_utc(nxt[0]), "next_open"
    if row:
        return float(row[1]), _parse_utc(row[0]), "last_close"
    return None, None, "none"


# ------------------------------------------------------------------ 특징
def rolling_feats(ts: np.ndarray, high: np.ndarray, close: np.ndarray, tv: np.ndarray):
    """각 봉 i 의 직전 24h(1440분, i 제외) 최고가·봉수, 직전 60분(i 포함) 거래대금·봉수."""
    n = len(ts)
    hi24 = np.full(n, np.nan)
    n24 = np.zeros(n, np.int32)
    dq = collections.deque()
    lo_bound = ts - WIN24_MIN * 60
    for i in range(n):
        cur = ts[i]
        while dq and ts[dq[0]] < lo_bound[i]:
            dq.popleft()
        if dq:
            hi24[i] = high[dq[0]]
            n24[i] = i - bisect.bisect_left(ts, lo_bound[i], 0, i)
        while dq and high[dq[-1]] <= high[i]:
            dq.pop()
        dq.append(i)
    prefix = np.concatenate([[0.0], np.cumsum(tv)])
    idx = np.arange(n)
    i0 = np.searchsorted(ts, ts - 59 * 60, side="left")
    tv60 = prefix[idx + 1] - prefix[i0]
    n60 = idx + 1 - i0
    with np.errstate(invalid="ignore", divide="ignore"):
        disc = np.where(hi24 > 0, close / hi24 - 1.0, np.nan)
    return dict(hi24=hi24, n24=n24, tv60=tv60, n60=n60, disc=disc)


def tv60_est(tv60_raw: float, n60: int):
    """수집 커버리지 보정 추정 거래대금(관측된 1분 평균 × 60). raw 와 함께 기록한다."""
    if not n60:
        return 0.0
    return float(tv60_raw) * 60.0 / float(min(n60, 60))


def fill_risk(part_pct):
    if part_pct is None:
        return None
    if part_pct < 1.0:
        return "low"
    if part_pct < 3.0:
        return "medium"
    return "high"


# ------------------------------------------------------------------ 관측 행
def state_path(state_dir: str) -> str:
    return os.path.join(state_dir, "p101_deep_disc_trail12_shadow.json")


def new_state(reg_ep: int) -> dict:
    return dict(
        version=VERSION, rule_id=RULE_ID,
        config=dict(universe="업비트 KRW 전 종목(fetch_log)",
                    signal="close/max(high,직전1440분)-1 <= -10.0% AND 직전60분 거래대금 >= 1억",
                    max_entries_per_symbol_per_kst_day=1,
                    entry="max(t+5분, 실제수신시각, 관측 다음 분) 이후 첫 봉 시가",
                    entry_max_wait_min=ENTRY_MAX_WAIT_MIN,
                    exit_base="24h(1440분) 고정 청산(기준군)",
                    exit_trail=f"진입 후 최고가 대비 -{TRAIL_PCT}% 트레일(24h 상한, 비교군)",
                    cost_pct=COST_PCT, win24_min=WIN24_MIN, min_bars_24h=MIN_BARS_24H,
                    min_bars_60m=MIN_BARS_60M, order_krw_assumed=ORDER_KRW,
                    slot_caps=[c if c else "inf" for c in SLOT_CAPS],
                    note="1분봉 DB·bar_receipts mode=ro. 전 종목 PK 인덱스 범위 조회만(풀 스캔 없음). "
                         "거래대금은 수집 커버리지 보정 추정치(raw·커버리지 함께 기록)."),
        verify_plan=VERIFY_PLAN, tier=TIER,
        registered_at=iso(reg_ep), registered_epoch=int(reg_ep),
        tick_count=0, last_tick_at=None, last_status=None,
        cursor={}, day_sym={}, obs=[], stats={}, retro_summary=None, archive_counts=None)


def load_state(state_dir: str, reg_ep: int) -> dict:
    p = state_path(state_dir)
    if os.path.exists(p):
        try:
            return load_json(p)
        except Exception:
            os.replace(p, p + ".corrupt")
    return new_state(reg_ep)


def next_id(L: dict) -> str:
    n = int(L.get("seq") or 0) + 1
    L["seq"] = n
    return f"P101F-{n:05d}"


def make_obs(market: str, i: int, ts: np.ndarray, bars: dict, feats: dict,
             recv_ep, detect_ep: int, oid: str) -> dict:
    bar_ep = int(ts[i])
    t_sig = bar_ep + 60
    hi24 = float(feats["hi24"][i])
    px = float(bars["close"][i])
    raw = float(feats["tv60"][i])
    n60 = int(feats["n60"][i])
    est = tv60_est(raw, n60)
    part = (ORDER_KRW / est * 100.0) if est > 0 else None
    avail = t_sig if recv_ep is None else max(t_sig, int(recv_ep))
    return dict(
        id=oid, cohort="forward", symbol=market,
        signal_bar_ts=utc_str(bar_ep), signal_epoch=t_sig,
        bar_receipt_epoch=(int(recv_ep) if recv_ep is not None else None),
        feat_basis=("received_bar" if recv_ep is not None else "completed_bar"),
        detect_lag_sec=(int(recv_ep) - t_sig) if recv_ep is not None else None,
        detected_epoch=int(detect_ep), detected_at=iso(detect_ep),
        hi24=round(hi24, 8), signal_close=px,
        disc_pct=round((px / hi24 - 1.0) * 100.0, 4) if hi24 > 0 else None,
        tv60_raw=round(raw, 1), tv60_est=round(est, 1), n_bars_60m=n60, n_bars_24h=int(feats["n24"][i]),
        order_krw_assumed=ORDER_KRW,
        participation_pct=(round(part, 4) if part is not None else None),
        fill_risk=fill_risk(part),
        status="awaiting_fill", entry_target_epoch=int(max(t_sig + ENTRY_DELAY_MIN * 60, avail)),
        entry_min_epoch=(int((detect_ep // 60 + 1) * 60)),   # 관측 다음 분 이후 봉만 체결(소급 체결 금지)
        entry_ts=None, entry_epoch=None, entry_price=None, entry_wait_min=None,
        entry_fill_kind=None, created_at=iso(detect_ep),
        peak=None, trail_last_bar_ts=None, trail_bar_ts=None,
        trail_status="open", trail_exit_epoch=None, trail_exit_ts=None,
        trail_exit_price=None, trail_exit_kind=None, trail_reason=None, trail_pnl_pct=None,
        base_status="open", base_exit_epoch=None, base_exit_ts=None,
        base_exit_price=None, base_exit_kind=None, base_pnl_pct=None,
    )


# ------------------------------------------------------------------ tick
def _close_variant(o: dict, kind: str, price: float, ep: int, fill_kind: str, reason: str):
    o[f"{kind}_status"] = "closed"
    o[f"{kind}_exit_epoch"] = int(ep)
    o[f"{kind}_exit_ts"] = utc_str(ep)
    o[f"{kind}_exit_price"] = round(float(price), 10)
    o[f"{kind}_exit_kind"] = fill_kind
    gross = (price / o["entry_price"] - 1.0) * 100.0
    o[f"{kind}_pnl_pct"] = round(gross - COST_PCT, 6)
    o[f"{kind}_pnl_gross_pct"] = round(gross, 6)
    o[f"{kind}_reason"] = reason
    o[f"{kind}_hold_min"] = round((int(ep) - o["entry_epoch"]) / 60.0, 1)


def _resolve_fill(o: dict, con, now: int) -> str:
    """미체결 → 체결/미체결 확정. 반환 'filled'|'wait'|'no_fill'.
    진입 기준 = max(t+5분, 실제 수신, '그 신호를 처음 관측한 다음 분') — 관측 시점은 고정값이라
    회차가 지나도 과거 봉으로 소급 체결되지 않는다."""
    target = max(int(o["entry_target_epoch"]), int(o.get("entry_min_epoch") or 0))
    row = con.execute("select ts_utc,open,high from candles_1m where market=? and ts_utc>=? "
                      "order by ts_utc asc limit 1", (o["symbol"], utc_str(target))).fetchone()
    if row:
        ts = _parse_utc(row[0])
        if ts <= int(o["signal_epoch"]) + ENTRY_MAX_WAIT_MIN * 60:
            o["entry_epoch"] = ts
            o["entry_ts"] = utc_str(ts)
            o["entry_price"] = float(row[1])
            o["entry_fill_kind"] = "next_bar_open"
            o["entry_wait_min"] = round((ts - int(o["signal_epoch"])) / 60.0, 1)
            o["status"] = "open"
            o["peak"] = max(float(row[1]), float(row[2] if row[2] is not None else row[1]))
            o["trail_last_bar_ts"] = utc_str(ts)
            return "filled"
        o["status"] = "no_fill"
        o["no_fill_reason"] = "entry_window_expired(첫 봉이 t+60분 초과)"
        return "no_fill"
    if now > int(o["signal_epoch"]) + ENTRY_MAX_WAIT_MIN * 60:
        o["status"] = "no_fill"
        o["no_fill_reason"] = "no_bar_within_window(수집 공백)"
        return "no_fill"
    return "wait"


def _update_trail(o: dict, con, now: int) -> bool:
    changed = False
    if o.get("trail_status") != "open" or o.get("entry_epoch") is None:
        return False
    expiry = int(o["entry_epoch"]) + MAX_HOLD_MIN * 60
    rows = con.execute("select ts_utc,open,high,low,close from candles_1m where market=? "
                       "and ts_utc>? and ts_utc<=? order by ts_utc limit 4000",
                       (o["symbol"], o["trail_last_bar_ts"], utc_str(now))).fetchall()
    prev_ts = o["trail_last_bar_ts"]
    peak = float(o["peak"])
    for r in rows:
        ts = _parse_utc(r[0])
        o["trail_last_bar_ts"] = r[0]
        prev_ts = r[0]
        changed = True
        if ts >= expiry:
            _close_variant(o, "trail", float(r[1]), ts, "bar_open", "time_24h_maxhold")
            return True
        if peak < float(r[2]):
            peak = float(r[2])
        if float(r[3]) <= peak * (1.0 - TRAIL_PCT / 100.0):
            o["peak"] = round(peak, 10)
            _close_variant(o, "trail", float(r[4]), ts + 60, "bar_close", "trail12")
            return True
    o["peak"] = round(peak, 10)
    if rows:
        o["trail_bar_ts"] = prev_ts
    return changed


def _update_base(o: dict, con, now: int) -> bool:
    if o.get("base_status") != "open" or o.get("entry_epoch") is None:
        return False
    target = int(o["entry_epoch"]) + MAX_HOLD_MIN * 60
    if now < target + 60:
        return False
    price, bar_ts, kind = price_at_epoch(con, o["symbol"], target)
    if price is None:
        return False
    if kind == "last_close" and now - target > 6 * 3600:
        kind = "last_close_stale"
    elif kind == "last_close" and now - target <= 60:
        return False   # 만기 직후 봉이 아직 없다 — 다음 회차에
    _close_variant(o, "base", price, bar_ts + 60 if kind == "covering_close" else bar_ts,
                   kind, "time_24h")
    return True


def tick(state_dir: str, asof=None, max_markets=None) -> dict:
    t0 = time.monotonic()
    os.makedirs(state_dir, exist_ok=True)
    now = int(asof) if asof else now_s()
    L = load_state(state_dir, now)
    L["tick_count"] = int(L.get("tick_count") or 0) + 1
    res = dict(status="ok", new=0, skip_thin=0, stale_skipped=0, filled=0,
               no_fill=0, base_closed=0, trail_closed=0, sec=0.0, markets=0,
               rows_loaded=0, scan_sec=0.0, pos_sec=0.0)
    con, con_path = pick_live_cons()
    try:
        markets = markets_of(con)
        if max_markets:
            markets = markets[:int(max_markets)]
        res["markets"] = len(markets)
        cursor = L.get("cursor") or {}
        day_sym = L.get("day_sym") or {}
        # ---- 1) 신호 스캔 (종목별 PK 인덱스 범위 조회)
        t_scan = time.monotonic()
        for m in markets:
            lb = latest_bar(con, m)
            if not lb:
                continue
            last_ep, _ = lb
            prev = cursor.get(m)
            prev_ep = _parse_utc(prev) if prev else 0
            if last_ep <= prev_ep:
                continue
            # 첫 관측(콜드스타트)에는 최근 90분만 평가한다 — 과거 봉 소급 진입 금지.
            eval_from = prev_ep if prev_ep else now - FIRST_SIGHT_GRACE_SEC
            bars = load_market([(con, con_path)], m, eval_from - WIN24_MIN * 60, last_ep)
            cursor[m] = utc_str(last_ep)
            if not bars or len(bars["ts"]) < 2:
                continue
            res["rows_loaded"] = res.get("rows_loaded", 0) + len(bars["ts"])
            ts = bars["ts"]
            feats = rolling_feats(ts, bars["high"], bars["close"], bars["tv"])
            idxs = np.where(ts > eval_from)[0]
            if len(idxs) == 0:
                continue
            for i in idxs:
                i = int(i)
                bar_ep = int(ts[i])
                if bar_ep < now - 26 * 3600:
                    res["stale_skipped"] += 1
                    continue
                n24 = int(feats["n24"][i])
                if n24 < MIN_BARS_24H:
                    res["skip_thin"] += 1
                    continue
                n60 = int(feats["n60"][i])
                if n60 < MIN_BARS_60M:
                    res["skip_thin"] += 1
                    continue
                disc = float(feats["disc"][i])
                if not np.isfinite(disc) or disc > DISC_THR:
                    continue
                if tv60_est(float(feats["tv60"][i]), n60) < TV60_MIN:
                    continue
                day = kst_day(bar_ep + 60)
                if m in (day_sym.get(day) or []):
                    continue
                recv = bar_receipt(con, m, bar_ep)
                o = make_obs(m, i, ts, bars, feats, recv, now, next_id(L))
                o["capture"] = ("prospective" if bar_ep >= int(L["registered_epoch"]) - FIRST_SIGHT_GRACE_SEC
                                else "at_registration")
                L["obs"].append(o)
                day_sym.setdefault(day, []).append(m)
                res["new"] += 1
        L["cursor"] = cursor
        res["scan_sec"] = round(time.monotonic() - t_scan, 2)
        # 오래된 day_sym 정리(3일 초과)
        cutoff = kst_day(now - 3 * 86400)
        L["day_sym"] = {d: v for d, v in day_sym.items() if d >= cutoff}

        # ---- 2) 체결 대기 → 체결/미체결
        t_pos = time.monotonic()
        for o in L["obs"]:
            if o.get("status") == "awaiting_fill":
                r = _resolve_fill(o, con, now)
                if r == "filled":
                    res["filled"] += 1
                elif r == "no_fill":
                    res["no_fill"] += 1
            elif o.get("status") == "open":
                if _update_trail(o, con, now):
                    if o["trail_status"] == "closed":
                        res["trail_closed"] += 1
                if _update_base(o, con, now):
                    res["base_closed"] += 1
        # ---- 3) 통계
        res["pos_sec"] = round(time.monotonic() - t_pos, 2)
        L["stats"] = compute_stats(L["obs"], now)
        L["lock_streak"] = 0
        mat = L["stats"]["maturity"]
        res["sec"] = round(time.monotonic() - t0, 2)
        L["last_tick_at"] = iso(now)
        res["forward"] = dict(sig=L["stats"]["counts"]["signals"],
                              no_fill=L["stats"]["counts"]["no_fill"],
                              base=L["stats"]["base24"]["n"], trail=L["stats"]["trail12"]["n"],
                              base_mean=L["stats"]["base24"]["mean_pct"],
                              trail_mean=L["stats"]["trail12"]["mean_pct"])
        L["last_status"] = res
        pend = os.path.join(state_dir, "verdict_pending.json")
        if mat["matured"] and not os.path.exists(pend):
            save_json(pend, dict(at=iso(now), rule_id=RULE_ID, maturity=mat,
                                 base24=L["stats"]["base24"], trail12=L["stats"]["trail12"],
                                 portfolio=L["stats"]["portfolio"], paired=L["stats"]["paired"],
                                 note="전진 표본 성숙 — 판정 검토 필요. 검토 후 이 파일을 지우면 다시 quiet."))
            res["verdict_due"] = True
        _compact(state_dir, L)
        save_json(state_path(state_dir), L)
        log_line(state_dir, f"{iso(now)} status=ok mkt={res['markets']} new={res['new']} "
                            f"thin={res['skip_thin']} fill={res['filled']} nofill={res['no_fill']} "
                            f"base={res['forward']['base']} trail={res['forward']['trail']} "
                            f"bmean={res['forward']['base_mean']} tmean={res['forward']['trail_mean']} "
                            f"sec={res['sec']}")
    except sqlite3.OperationalError as exc:
        res["status"] = "skipped_lock"
        res["note"] = str(exc)[:160]
        res["sec"] = round(time.monotonic() - t0, 2)
        res["lock_streak"] = int(L.get("lock_streak") or 0) + 1
        L["lock_streak"] = res["lock_streak"]
        L["last_status"] = res
        log_line(state_dir, f"{iso(now)} status=skipped_lock streak={res['lock_streak']} {res['note']}")
        try:
            save_json(state_path(state_dir), L)
        except OSError:
            pass
    finally:
        try:
            con.close()
        except Exception:
            pass
    return res


def _compact(state_dir: str, L: dict) -> None:
    """45일 지난 종료 관측은 state/closed_archive.jsonl 로 옮겨 상태 파일을 가볍게 유지."""
    cutoff = now_s() - 45 * 86400
    keep, move = [], []
    for o in L["obs"]:
        done = (o.get("base_status") == "closed" and o.get("trail_status") == "closed")
        if done and (o.get("base_exit_epoch") or 0) < cutoff:
            move.append(o)
        else:
            keep.append(o)
    if not move:
        return
    with open(os.path.join(state_dir, "closed_archive.jsonl"), "a", encoding="utf-8") as fh:
        for o in move:
            fh.write(json.dumps(o, ensure_ascii=False) + "\n")
    ac = L.get("archive_counts") or dict(n=0, base_sum=0.0, trail_sum=0.0, base_n=0, trail_n=0)
    for o in move:
        ac["n"] += 1
        if o.get("base_pnl_pct") is not None:
            ac["base_sum"] += o["base_pnl_pct"]
            ac["base_n"] += 1
        if o.get("trail_pnl_pct") is not None:
            ac["trail_sum"] += o["trail_pnl_pct"]
            ac["trail_n"] += 1
    L["archive_counts"] = ac
    L["obs"] = keep


# ------------------------------------------------------------------ 통계
def _pf(x: np.ndarray):
    pos = float(x[x > 0].sum())
    neg = float(-x[x < 0].sum())
    if neg <= 0:
        return (None if pos == 0 else "inf")
    return round(pos / neg, 4)


def _ci_day_block(rows: list, key: str, n_boot: int = 3000, seed: int = 20261128):
    """일(KST) 블록 부트스트랩 95% CI — 거래 단위 평균의 신뢰구간."""
    days = {}
    for r in rows:
        if r.get(key) is None:
            continue
        d = kst_day(int(r.get(f"{key.split('_pnl')[0]}_exit_epoch") or r.get("entry_epoch") or 0))
        days.setdefault(d, []).append(float(r[key]))
    if len(days) < 2:
        return None
    keys = list(days)
    rng = np.random.default_rng(seed)
    means = []
    for _ in range(n_boot):
        pick = rng.choice(len(keys), size=len(keys), replace=True)
        vals = np.concatenate([np.array(days[keys[j]], float) for j in pick])
        means.append(vals.mean())
    return [round(float(np.percentile(means, 2.5)), 4), round(float(np.percentile(means, 97.5)), 4)]


def variant_stats(rows: list, kind: str) -> dict:
    key = f"{kind}_pnl_pct"
    ok = [r for r in rows if r.get(key) is not None and r.get("entry_epoch")]
    n = len(ok)
    empty = dict(n=0, mean_pct=None, median_pct=None, win_rate=None, pf=None, sum_pct=None,
                 mdd_pct=None, ci95=None, top5_removed_mean=None, by_reason={}, by_day=[],
                 days=0, max_win=None, max_loss=None, avg_hold_min=None)
    if n == 0:
        return empty
    ok.sort(key=lambda r: r[f"{kind}_exit_epoch"] or 0)
    x = np.array([r[key] for r in ok], float)
    c = np.cumsum(x)
    reasons = {}
    for r in ok:
        rsn = r.get(f"{kind}_reason") or "?"
        reasons.setdefault(rsn, dict(n=0, mean=0.0))
        reasons[rsn]["n"] += 1
        reasons[rsn]["mean"] += float(r[key])
    for v in reasons.values():
        v["mean"] = round(v["mean"] / v["n"], 4)
    by_day = {}
    for r in ok:
        d = kst_day(r[f"{kind}_exit_epoch"])
        by_day.setdefault(d, []).append(float(r[key]))
    day_rows = [dict(day=d, n=len(v), mean_pct=round(float(np.mean(v)), 4),
                     sum_pct=round(float(np.sum(v)), 3)) for d, v in sorted(by_day.items())]
    top5 = float(np.sort(x)[-5:].sum()) if n >= 5 else float(x.sum())
    return dict(n=n, mean_pct=round(float(x.mean()), 4), median_pct=round(float(np.median(x)), 4),
                win_rate=round(float((x > 0).mean()) * 100, 2), pf=_pf(x),
                sum_pct=round(float(x.sum()), 3),
                mdd_pct=round(float(c.max() - c.min()), 3) if n else None,
                ci95=_ci_day_block(ok, key), top5_removed_mean=round((float(x.sum()) - top5) / max(n - 5, 1), 4),
                by_reason=reasons, by_day=day_rows, days=len(by_day),
                max_win=round(float(x.max()), 3), max_loss=round(float(x.min()), 3),
                avg_hold_min=round(float(np.mean([r.get(f"{kind}_hold_min") or 0 for r in ok])), 1))


def concurrency_stats(rows: list, now: int) -> dict:
    """동시 보유 관측. intervals = [entry, exit_or_now]."""
    iv = [(int(r["entry_epoch"]), int((r.get("base_exit_epoch") or now))) for r in rows
          if r.get("entry_epoch")]
    if not iv:
        return dict(max_concurrent=0, mean_concurrent=0.0, entry_share_top_day=None)
    events = []
    for s, e in iv:
        events.append((s, 1))
        events.append((max(e, s + 1), -1))
    events.sort()
    cur = mx = 0
    area = 0.0
    prev = events[0][0]
    for t, d in events:
        area += cur * (t - prev)
        cur += d
        mx = max(mx, cur)
        prev = t
    span = max(events[-1][0] - events[0][0], 1)
    days = {}
    for r in rows:
        if not r.get("entry_epoch"):
            continue
        d = kst_day(int(r["entry_epoch"]))
        days[d] = days.get(d, 0) + 1
    total_entries = sum(days.values()) or 1
    top_day = max(days.values()) if days else 0
    return dict(max_concurrent=mx, mean_concurrent=round(area / span, 2),
                entries_per_day={d: v for d, v in sorted(days.items())},
                entries_per_day_mean=round(total_entries / max(len(days), 1), 2),
                top_day_entries=top_day,
                entry_share_top_day=round(top_day / total_entries, 3))


def portfolio_sim(rows: list, kind: str, cap, now: int) -> dict:
    """슬롯 한도 cap 으로 순차 배정(진입 시각 순). 자금 점유율·자본 수익률·MDD.
    각 포지션 자본 비중 = 1/cap (무제한은 관측된 최대 동시 보유 수로 균등 분할)."""
    cand = [r for r in rows if r.get("entry_epoch") and r.get(f"{kind}_pnl_pct") is not None
            and r.get(f"{kind}_exit_epoch")]
    cand.sort(key=lambda r: r["entry_epoch"])
    if not cand:
        return dict(cap=(cap or "inf"), taken=0, skipped=0, capital_per_trade=None,
                    util_mean=None, util_max=None, return_on_capital_pct=None,
                    compound_pct=None, mdd_pct=None, peak_slots=0)
    eff = cap if cap else 10 ** 9
    open_until = []     # min-heap
    taken, skipped = [], 0
    import heapq
    for r in cand:
        s = int(r["entry_epoch"])
        e = int(r[f"{kind}_exit_epoch"])
        while open_until and open_until[0] <= s:
            heapq.heappop(open_until)
        if len(open_until) >= eff:
            skipped += 1
            continue
        heapq.heappush(open_until, max(e, s + 1))
        taken.append((s, max(e, s + 1), float(r[f"{kind}_pnl_pct"])))
    if not taken:
        return dict(cap=(cap if cap else "inf"), taken=0, skipped=skipped,
                    capital_per_trade=None, util_mean=None, util_max=None,
                    return_on_capital_pct=None, compound_pct=None, mdd_pct=None, peak_slots=0)
    peak_slots = 0
    ev = []
    for s, e, _ in taken:
        ev.append((s, 1))
        ev.append((e, -1))
    ev.sort()
    cur = 0
    for _, d in ev:
        cur += d
        peak_slots = max(peak_slots, cur)
    denom = float(cap) if cap else float(max(peak_slots, 1))
    w = 1.0 / denom
    span_s = max(max(e for _, e, _ in taken) - min(s for s, _, _ in taken), 1)
    # 시간가중 점유율
    area = 0.0
    cur = 0
    prev = ev[0][0]
    for t, d in ev:
        area += cur * (t - prev)
        cur += d
        prev = t
    util_mean = area / span_s / denom
    util_max = peak_slots / denom
    pnl = np.array([p for _, _, p in taken], float) / 100.0 * w      # 자본 대비 수익(단리)
    eq = np.cumsum(pnl)
    mdd = float(eq.max() - eq.min()) * 100 if len(eq) else None
    comp = float(np.prod(1.0 + pnl) - 1.0) * 100
    return dict(cap=(cap if cap else "inf"), taken=len(taken), skipped=skipped,
                capital_per_trade=round(w, 4), util_mean=round(util_mean, 4),
                util_max=round(util_max, 4), return_on_capital_pct=round(float(pnl.sum()) * 100, 3),
                compound_pct=round(comp, 3), mdd_pct=round(mdd, 3) if mdd is not None else None,
                peak_slots=peak_slots)


def compute_stats(obs: list, now: int) -> dict:
    fwd = [o for o in obs if o.get("cohort") == "forward"]
    filled = [o for o in fwd if o.get("entry_epoch")]
    counts = dict(signals=len(fwd), awaiting=sum(1 for o in fwd if o.get("status") == "awaiting_fill"),
                  no_fill=sum(1 for o in fwd if o.get("status") == "no_fill"),
                  open=sum(1 for o in fwd if o.get("status") == "open"), filled=len(filled))
    base = variant_stats(fwd, "base")
    trail = variant_stats(fwd, "trail")
    paired_rows = [o for o in fwd if o.get("base_pnl_pct") is not None
                   and o.get("trail_pnl_pct") is not None]
    if paired_rows:
        d = np.array([o["trail_pnl_pct"] - o["base_pnl_pct"] for o in paired_rows], float)
        paired = dict(n=len(paired_rows), mean_delta=round(float(d.mean()), 4),
                      median_delta=round(float(np.median(d)), 4),
                      trail_better_rate=round(float((d > 0).mean()) * 100, 2))
    else:
        paired = dict(n=0, mean_delta=None, median_delta=None, trail_better_rate=None)
    port = {}
    for cap in SLOT_CAPS:
        lab = f"cap{cap}" if cap else "cap_inf"
        port[lab] = dict(cap=(cap if cap else "inf"),
                         base24=portfolio_sim(fwd, "base", cap, now),
                         trail12=portfolio_sim(fwd, "trail", cap, now))
    waits = [o["entry_wait_min"] for o in filled if o.get("entry_wait_min") is not None]
    lags = [o["detect_lag_sec"] for o in fwd if o.get("detect_lag_sec") is not None]
    fills = dict(no_fill_rate=(round(counts["no_fill"] / counts["signals"], 4) if counts["signals"] else None),
                 entry_wait_min_median=(round(float(np.median(waits)), 1) if waits else None),
                 entry_wait_min_p90=(round(float(np.percentile(waits, 90)), 1) if waits else None),
                 receipt_lag_sec_median=(round(float(np.median(lags)), 0) if lags else None),
                 receipt_basis_share=(round(sum(1 for o in fwd if o.get("feat_basis") == "received_bar")
                                           / max(len(fwd), 1), 3)),
                 fill_risk_mix={k: sum(1 for o in fwd if o.get("fill_risk") == k)
                                for k in ("low", "medium", "high", None)})
    return dict(counts=counts, base24=base, trail12=trail, paired=paired, portfolio=port,
                depth=depth_brackets(fwd),
                concurrency=concurrency_stats(filled, now), fill=fills,
                symbols=dict(n_unique=len({o["symbol"] for o in filled}),
                             top5_share=_top5_share(fwd)),
                maturity=_maturity(base, trail, filled))


DEPTH_EDGES = ((-1e9, -20.0, "<=-20%"), (-20.0, -15.0, "-20~-15%"),
               (-15.0, -13.0, "-15~-13%"), (-13.0, -10.0, "-13~-10%"))


def depth_brackets(fwd: list) -> list:
    """신호 할인 깊이 구간별 기준군/비교군 성과 — 문턱 재정의 판단용(사전 고정 규칙은 바꾸지 않는다)."""
    out = []
    for lo, hi, lab in DEPTH_EDGES:
        sub = [o for o in fwd if o.get("disc_pct") is not None and lo < float(o["disc_pct"]) <= hi]
        b = [o["base_pnl_pct"] for o in sub if o.get("base_pnl_pct") is not None]
        t = [o["trail_pnl_pct"] for o in sub if o.get("trail_pnl_pct") is not None]
        out.append(dict(bucket=lab, n_signals=len(sub), n_closed=len(b),
                        base_mean=(round(float(np.mean(b)), 4) if b else None),
                        trail_mean=(round(float(np.mean(t)), 4) if t else None),
                        base_win=(round(float((np.array(b) > 0).mean()) * 100, 2) if b else None)))
    return out


def _top5_share(fwd: list):
    s = {}
    for o in fwd:
        if o.get("base_pnl_pct") is None:
            continue
        s[o["symbol"]] = s.get(o["symbol"], 0.0) + o["base_pnl_pct"]
    tot = sum(abs(v) for v in s.values())
    if not tot:
        return None
    return round(sum(sorted((abs(v) for v in s.values()), reverse=True)[:5]) / tot, 3)


def _maturity(base: dict, trail: dict, filled: list) -> dict:
    days = len({kst_day(int(o["entry_epoch"])) for o in filled if o.get("entry_epoch")})
    n = base.get("n") or 0
    return dict(n_closed_base=n, n_closed_trail=trail.get("n") or 0, days=days,
                min_closed_base=VERIFY_PLAN["min_closed_base"], min_days=VERIFY_PLAN["min_days"],
                matured=bool(n >= VERIFY_PLAN["min_closed_base"] and days >= VERIFY_PLAN["min_days"]))


# ------------------------------------------------------------------ replay(retro)
def replay(state_dir: str, asof=None) -> dict:
    """과거 전 구간 재계산 — 구현 재현성·리포트 대조용(retro). 판정 표본 아니다."""
    t0 = time.monotonic()
    os.makedirs(state_dir, exist_ok=True)
    now = int(asof) if asof else now_s()
    L = load_state(state_dir, now)
    cons = open_cons([ARCH_PART, UP_DB_RO, UP_DB])
    try:
        con = cons[-1][0]
        markets = markets_of(con)
        obs = []
        seq = 0
        for m in markets:
            bars = load_market(cons, m, now - 30 * 86400, now)
            if not bars or len(bars["ts"]) < MIN_BARS_24H:
                continue
            ts = bars["ts"]
            feats = rolling_feats(ts, bars["high"], bars["close"], bars["tv"])
            day_used = set()
            for i in range(len(ts)):
                if not np.isfinite(feats["hi24"][i]) or int(feats["n24"][i]) < MIN_BARS_24H:
                    continue
                if int(feats["n60"][i]) < MIN_BARS_60M:
                    continue
                disc = float(feats["disc"][i])
                if disc > DISC_THR:
                    continue
                if tv60_est(float(feats["tv60"][i]), int(feats["n60"][i])) < TV60_MIN:
                    continue
                t_sig = int(ts[i]) + 60
                day = kst_day(t_sig)
                if day in day_used:
                    continue
                day_used.add(day)
                seq += 1
                o = make_obs(m, i, ts, bars, feats, None, t_sig, f"P101R-{seq:05d}")
                o["cohort"] = "retro"
                # p101 규칙: t+5분 이후 첫 봉 시가, t+10분 내 미체결은 제외
                j = int(np.searchsorted(ts, t_sig + 300, side="left"))
                if j >= len(ts) or int(ts[j]) > t_sig + 600:
                    o["status"] = "no_fill"
                    o["no_fill_reason"] = "p101_10min_window"
                    obs.append(o)
                    continue
                o["status"] = "open"
                o["entry_epoch"] = int(ts[j])
                o["entry_ts"] = utc_str(int(ts[j]))
                o["entry_price"] = float(bars["open"][j])
                o["entry_fill_kind"] = "next_bar_open"
                o["entry_wait_min"] = round((int(ts[j]) - t_sig) / 60.0, 1)
                _sim_exits(o, ts, bars, j)
                obs.append(o)
    finally:
        for c, _ in cons:
            c.close()
    base = variant_stats(obs, "base")
    trail = variant_stats(obs, "trail")
    filled = [o for o in obs if o.get("entry_epoch")]
    d = dict(built_at=iso(now), built_epoch=int(now), n_obs=len(obs), counts=dict(
        signals=len(obs), filled=len(filled),
        no_fill=sum(1 for o in obs if o.get("status") == "no_fill")),
        base24=base, trail12=trail, paired=_paired(obs),
        portfolio={f"cap{c or 'inf'}": dict(cap=c or "inf",
                                            base24=portfolio_sim(obs, "base", c, now),
                                            trail12=portfolio_sim(obs, "trail", c, now))
                   for c in SLOT_CAPS},
        concurrency=concurrency_stats(filled, now),
        p101_reference=dict(
            source="research/reports/p101_holding_asymmetric_20261128.md 5장 (업비트 90일, OOS 36일)",
            rule="24h 고점 대비 -10% 이하 + 종목당 1일 1회, t+5분 진입, 왕복 0.1999%p",
            oos_n=543, base24_mean=3.14, base24_ci=[1.97, 4.26], base24_win=67, base24_pf=3.00,
            trail12_mean=3.22, trail12_ci=[2.21, 4.21], trail12_win=66, trail12_pf=3.16,
            full_n=1583, random_entry_mean=-1.07),
        window=dict(lo=iso(min([o["signal_epoch"] for o in obs] or [now])),
                    hi=iso(max([o["signal_epoch"] for o in obs] or [now])),
                    db=[os.path.basename(p) for _, p in cons]),
        note=("retro = 과거 구간 재계산. 판정 표본이 아니고 구현 재현성·리포트 대조용. "
              "표본 기간이 리포트(90일·98종목)와 달라 수준 비교만 한다."),
        obs=obs)
    save_json(os.path.join(state_dir, "retro_seed.json"), d)
    L["retro_summary"] = dict(built_at=d["built_at"], n_obs=len(obs), counts=d["counts"],
                              base24={k: base[k] for k in ("n", "mean_pct", "win_rate", "pf", "ci95")},
                              trail12={k: trail[k] for k in ("n", "mean_pct", "win_rate", "pf", "ci95")},
                              paired=d["paired"], window=d["window"],
                              file=os.path.relpath(os.path.join(state_dir, "retro_seed.json"), WS))
    save_json(state_path(state_dir), L)
    return dict(status="ok", n=len(obs), filled=len(filled), base=base.get("mean_pct"),
                trail=trail.get("mean_pct"), sec=round(time.monotonic() - t0, 2))


def _sim_exits(o: dict, ts: np.ndarray, bars: dict, j: int) -> None:
    """replay 용 청산 시뮬(p101 방식): 봉 high/low 사용, 관통 봉은 그 봉 종가 체결."""
    entry_ep = o["entry_epoch"]
    expiry = entry_ep + MAX_HOLD_MIN * 60
    peak = max(float(o["entry_price"]), float(bars["high"][j]))
    trail_done = False
    for k in range(j + 1, len(ts)):
        t = int(ts[k])
        if t >= expiry:
            _close_variant(o, "trail", float(bars["open"][k]), t, "bar_open", "time_24h_maxhold")
            trail_done = True
            break
        if float(bars["high"][k]) > peak:
            peak = float(bars["high"][k])
        if float(bars["low"][k]) <= peak * (1.0 - TRAIL_PCT / 100.0):
            _close_variant(o, "trail", float(bars["close"][k]), t + 60, "bar_close", "trail12")
            trail_done = True
            break
    if not trail_done:
        o["peak"] = round(peak, 10)
        o["trail_status"] = "open"
        o["trail_eod"] = True
    # 기준군: 24h 고정
    k = int(np.searchsorted(ts, expiry, side="left"))
    if k < len(ts):
        _close_variant(o, "base", float(bars["open"][k]), int(ts[k]), "bar_open", "time_24h")
    else:
        o["base_status"] = "open"
        o["base_eod"] = True


def _paired(obs: list) -> dict:
    rows = [o for o in obs if o.get("base_pnl_pct") is not None and o.get("trail_pnl_pct") is not None]
    if not rows:
        return dict(n=0)
    d = np.array([o["trail_pnl_pct"] - o["base_pnl_pct"] for o in rows], float)
    return dict(n=len(rows), mean_delta=round(float(d.mean()), 4),
                median_delta=round(float(np.median(d)), 4),
                trail_better_rate=round(float((d > 0).mean()) * 100, 2))


# ------------------------------------------------------------------ summary
def summary(state_dir: str, out_path: str = SUMMARY_OUT) -> dict:
    L = load_json(state_path(state_dir))
    st = L.get("stats") or {}
    retro = L.get("retro_summary")
    d = dict(rule_id=RULE_ID, version=VERSION, generated_at=iso(),
             tier=("판정 검토 가능" if (st.get("maturity") or {}).get("matured") else TIER),
             config=L.get("config"), verify_plan=L.get("verify_plan"),
             registered_at=L.get("registered_at"), last_tick_at=L.get("last_tick_at"),
             counts=st.get("counts"), base24=st.get("base24"), trail12=st.get("trail12"),
             paired=st.get("paired"), portfolio=st.get("portfolio"), fill=st.get("fill"),
             depth=st.get("depth"), concurrency=st.get("concurrency"), symbols=st.get("symbols"),
             maturity=st.get("maturity"), retro=retro,
             state_file=os.path.relpath(state_path(state_dir), WS),
             note=("기준군 base24 = 24시간 고정 청산, 비교군 trail12 = 고점 대비 -12% 트레일(24h 상한). "
                   "같은 진입·같은 왕복 0.20%p 비용에서 나란히 기록. 판정은 forward 표본만."))
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    save_json(out_path, d)
    return dict(status="ok", out=out_path, base_n=(st.get("base24") or {}).get("n"),
                base_mean=(st.get("base24") or {}).get("mean_pct"),
                trail_n=(st.get("trail12") or {}).get("n"),
                trail_mean=(st.get("trail12") or {}).get("mean_pct"),
                matured=(st.get("maturity") or {}).get("matured"))


# ------------------------------------------------------------------ main
def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["tick", "replay", "summary"])
    ap.add_argument("--state", default="state")
    ap.add_argument("--asof", type=int, default=None)
    ap.add_argument("--out", default=SUMMARY_OUT)
    ap.add_argument("--max-markets", type=int, default=None)
    a = ap.parse_args(argv)
    try:
        if a.cmd == "tick":
            out = tick(a.state, asof=a.asof, max_markets=a.max_markets)
            print(json.dumps(out, ensure_ascii=False))
            if out.get("verdict_due"):
                return 0
            if int(out.get("lock_streak") or 0) >= 3:
                return 2
            return 1
        if a.cmd == "replay":
            print(json.dumps(replay(a.state, asof=a.asof), ensure_ascii=False))
            return 0
        print(json.dumps(summary(a.state, a.out), ensure_ascii=False))
        return 0
    except sqlite3.OperationalError as exc:
        msg = f"lock_skip: {exc}"[:200]
        try:
            log_line(a.state, f"{iso()} status=skipped_lock {msg}")
        except OSError:
            pass
        if a.cmd == "tick":
            print(json.dumps(dict(status="skipped_lock", note=msg), ensure_ascii=False))
            return 1
        print(json.dumps(dict(status="error", error=msg), ensure_ascii=False), file=sys.stderr)
        return 2
    except Exception as exc:
        err = f"{type(exc).__name__}: {exc}"[:400]
        try:
            log_line(a.state, f"{iso()} status=error {err}")
        except OSError:
            pass
        print(json.dumps(dict(status="error", error=err), ensure_ascii=False), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
