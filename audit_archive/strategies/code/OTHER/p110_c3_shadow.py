#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P110 C3 (TP3/60m) Shadow — 비거래·관측 전용 5분 주기 전진 검증.

배경
  `research/reports/p110_p108_watch_exits_and_micro_fix_20261129.md` §5. P108 watch 후보 5건을
  같은 표본에서 청산 규격만 바꿔 비교한 결과, 기준선 `TP5/SL3/60m` 은 전 후보 마이너스였고
  **`TP3/60m`(익절 +3% 지정가·손절 없음·60분 시간청산)** 만 C1·C3 에서 비용차감 CI 하한 > 0 이었다.
  그중 C3(`85cf60c56503ed51`)가 일평균 t-CI 하한까지 +(+0.173), LOO +0.32~+0.42, TP 문턱 스윕이
  상대적으로 매끄러워 **Shadow 1순위**로 지목됐다. 다만 OOS 3일·24건, 청산 규격 사후 선택(105회),
  dev 6일 gross≈0 이므로 **정식 승격은 HOLD** — 이 액션은 그 판정을 미래 데이터로 이어 받기 위한
  전진 관측기다.

고정 규격 (바꾸지 않는다)
  · 조건 C3 : dist_high60 ≤ −1.2048192322254181%  그리고  ret60 ≥ +1.0204081423580647%
              그리고 ret15 ≥ +1.2121211737394333%   (p110 `conds_raw` 그대로)
  · 판단 시각 : 신호봉의 **실수신 시각**(bar_receipts.received_at; 없으면 봉마감+150초 fallback).
  · 진입 : 판단 시각 이후 시작하는 첫 1분봉 시가(시장가). 5분 안에 봉이 없으면 EXPIRED_NO_FILL.
           과거 가격 소급 체결 없음(진입봉 ts ≥ 판단 시각).
  · 청산 : +3.00% 지정 매도(고가가 터치하면 체결로 가정 — p110 규약), 미체결이면 60분 시점 종가.
           손절 없음. 보수 대안(TP 미체결 = 60분 종가)도 건별로 함께 기록한다.
  · 비용 : 판단 시각에 수신 가능했던 마이크로 스냅숏의 실측 스프레드 + 왕복 수수료 0.10%.
           스냅숏이 없으면 **직전 24시간 실측 스프레드 중앙값**(명시 기록) + 0.10%.
           엔진 규약(없으면 0.50%+0.10%)도 `cost_pct_engine` 으로 병기해 p110 과 대조 가능하게 둔다.
  · 예산 : KST 일 10건 FIFO · 종목 30분 쿨다운(p108_engine._fifo 와 동일, 쿨다운은 자정을 넘어 유지).

경계
  · 실주문·추천 발송·예산 집행 없음. 운영 DB(`upbit_1m.db`, `upbit_micro.db`)는 **mode=ro** 만.
  · 쓰기는 이 액션의 `state/` 뿐. 다른 예약 액션의 원장·상태는 읽지도 쓰지도 않는다(selftest 제외·읽기 전용).

종료 코드: 정상 quiet=1, 판정 표본 성숙(1회)=0, 예외=2.

사용
  python3 runner/p110_c3_shadow.py tick --state state [--asof EPOCH] [--max-markets N]
  python3 runner/p110_c3_shadow.py replay --state /tmp/x --from "2026-11-27T00:00" --to "2026-11-29T08:00"
  python3 runner/p110_c3_shadow.py selftest
  python3 runner/p110_c3_shadow.py summary --state state [--out PATH]
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

import numpy as np

WS = "<WORKSPACE>"
UP_STATE = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state")
BAR_DBS = (os.path.join(UP_STATE, "upbit_1m.db"), os.path.join(UP_STATE, "upbit_1m.replica.db"))
MICRO_DB = os.path.join(UP_STATE, "upbit_micro.db")
P108_DB = os.path.join(WS, "scheduled-actions", "🔬-자가발전-패턴-연구", "state", "p108_engine.db")
P110_JSON = os.path.join(WS, "research", "evaluation_summaries",
                         "p110_p108_watch_exits_and_micro_fix_20261129.json")
P110_DETAIL = os.path.join(WS, "research", ".p108_exits", "p110_detail.json")
SUMMARY_OUT = os.path.join(WS, "research", "evaluation_summaries", "p110_c3_shadow_latest.json")

VERSION = "p110_c3/1.0.0"
RULE_ID = "P108_WATCH_TP3_60M"
CAND_ID = "85cf60c56503ed51"
TIER = "전진검증 중 · 비거래"

# ── 고정 규격
CONDS = (("dist_high60", "<=", -0.012048192322254181),
         ("ret60", ">=", 0.010204081423580647),
         ("ret15", ">=", 0.012121211737394333))
HOLD_MIN = 60
TP_PCT = 3.0
TP = 0.03
FEE_ROUND_TRIP_PCT = 0.10          # 업비트 0.05% × 2
ENGINE_FALLBACK_SPREAD_PCT = 0.50  # p108_engine: 마이크로 없으면 0.50%
FALLBACK_WINDOW_SEC = 24 * 3600
BUDGET_PER_DAY = 10
COOLDOWN_SEC = 1800
ENTRY_MAX_WAIT_MIN = 5
STALE_MAX_SEC = 600                # 영수증 지연 상한(p108_engine STALE_MAX_SEC)
SIGNAL_MAX_AGE_SEC = 1800          # 이보다 오래된 신호봉은 소급 관측하지 않는다
FEAT_MAX_AGE_S = 900               # 마이크로 스냅숏 최대 나이(p108_engine)
EXIT_HORIZON_SEC = HOLD_MIN * 60
EXIT_STALE_SEC = 6 * 3600
WARM_BARS = 61
TICK_GAP_ALERT_SEC = 30 * 60       # tick 공백 경보(수리 턴 아님, 로그 표기)
STABLE = {"KRW-USDT", "KRW-USDC", "KRW-USDS", "KRW-USDE", "KRW-USDG", "KRW-PYUSD",
          "KRW-EURC", "KRW-JPYC", "KRW-BUSD", "KRW-DAI"}

KST = timezone(timedelta(hours=9))
UTC = timezone.utc


# ---------------------------------------------------------------- 공통
def now_s() -> int:
    return int(time.time())


def iso_kst(ep) -> str:
    return datetime.fromtimestamp(int(ep), KST).strftime("%Y-%m-%d %H:%M:%S")


def iso_kst_short(ep) -> str:
    return datetime.fromtimestamp(int(ep), KST).strftime("%m-%d %H:%M")


def utc_str(ep) -> str:
    return datetime.fromtimestamp(int(ep), UTC).strftime("%Y-%m-%dT%H:%M:%S")


def parse_utc(s) -> int:
    return int(datetime.fromisoformat(str(s)).replace(tzinfo=UTC).timestamp())


def kst_day(ep) -> int:
    return (int(ep) + 9 * 3600) // 86400


def day_label(day_i) -> str:
    """KST 일자 라벨. day_i = (epoch+9h)//86400 이므로 day_i*86400 의 UTC 날짜가 곧 KST 날짜다."""
    return datetime.fromtimestamp(int(day_i) * 86400, UTC).strftime("%Y-%m-%d")


def save_json(path: str, d) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(d, fh, ensure_ascii=False, separators=(",", ":"))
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


# ---------------------------------------------------------------- DB
def ro(path: str, timeout=8.0) -> sqlite3.Connection:
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=timeout)
    con.execute("pragma busy_timeout=8000")
    con.execute("pragma cache_size=-65536")
    return con


PROBE = ("KRW-BTC", "KRW-ETH", "KRW-XRP", "KRW-SOL", "KRW-DOGE")
FRESH_WINDOW_SEC = 1800


def _probe(con) -> tuple[int, int]:
    latest = recv = 0
    for m in PROBE:
        try:
            r = con.execute("select max(ts_utc) from candles_1m where market=?", (m,)).fetchone()
            if r and r[0]:
                latest = max(latest, parse_utc(r[0]))
        except sqlite3.Error:
            pass
        try:
            r = con.execute("select max(bar_ts) from bar_receipts where market=?", (m,)).fetchone()
            if r and r[0]:
                recv = max(recv, int(r[0]))
        except sqlite3.Error:
            pass
    return latest, recv


def pick_conn():
    """봉과 수신영수증이 **둘 다 신선한** DB 를 고른다(영수증 없는 복제본으로 넘어가면 판단
    시각이 봉마감으로 되돌아가 소급 체결이 생긴다 — 2026-11-28 gen3 실측)."""
    cands = []
    for p in BAR_DBS:
        if not os.path.exists(p):
            continue
        try:
            con = ro(p)
        except sqlite3.Error:
            continue
        latest, recv = _probe(con)
        t = now_s()
        cands.append(dict(path=p, con=con,
                          bars_fresh=(t - latest) <= FRESH_WINDOW_SEC,
                          recv_fresh=(t - recv) <= FRESH_WINDOW_SEC,
                          latest=latest, recv=recv))
    if not cands:
        raise RuntimeError("upbit 1분봉 DB 없음")
    order = ((True, True), (True, False), (False, True), (False, False))
    for want in order:
        for c in cands:
            if (c["bars_fresh"], c["recv_fresh"]) == want:
                for o in cands:
                    if o is not c:
                        try:
                            o["con"].close()
                        except Exception:
                            pass
                return c["con"], c["path"], c["latest"], c["recv"]
    raise RuntimeError("upbit 1분봉 DB 선택 실패")


def markets_of(con) -> list[str]:
    try:
        rows = [r[0] for r in con.execute("select market from fetch_log")]
    except sqlite3.Error:
        rows = []
    if not rows:
        rows = [r[0] for r in con.execute("select distinct market from candles_1m")]
    return sorted(m for m in rows if m.startswith("KRW-") and m not in STABLE)


def load_bars(con, market: str, lo_ep: int, hi_ep: int):
    rows = con.execute(
        "select ts_utc,open,high,low,close,volume,trade_price from candles_1m "
        "where market=? and ts_utc>=? and ts_utc<=? order by ts_utc",
        (market, utc_str(lo_ep), utc_str(hi_ep))).fetchall()
    if not rows:
        return None
    ts = np.fromiter((parse_utc(r[0]) for r in rows), dtype=np.int64, count=len(rows))
    o = np.fromiter((float(r[1]) for r in rows), dtype=np.float64, count=len(rows))
    h = np.fromiter((float(r[2]) for r in rows), dtype=np.float64, count=len(rows))
    lo = np.fromiter((float(r[3]) for r in rows), dtype=np.float64, count=len(rows))
    c = np.fromiter((float(r[4]) for r in rows), dtype=np.float64, count=len(rows))
    v = np.fromiter((float(r[5] or 0.0) for r in rows), dtype=np.float64, count=len(rows))
    tv = np.fromiter((float(r[6] or 0.0) for r in rows), dtype=np.float64, count=len(rows))
    return dict(ts=ts, open=o, high=h, low=lo, close=c, vol=v, tv=tv)


def receipts_of(con, market: str, lo_ep: int, hi_ep: int) -> dict:
    try:
        rows = con.execute("select bar_ts,received_at from bar_receipts "
                           "where market=? and bar_ts>=? and bar_ts<=?",
                           (market, int(lo_ep), int(hi_ep))).fetchall()
    except sqlite3.Error:
        rows = []
    return {int(a): int(b) for a, b in rows}


# ---------------------------------------------------------------- 특징 (p108_engine._feats_1m 과 동일 정의)
def feats_at(ts: np.ndarray, h: np.ndarray, c: np.ndarray, idx: np.ndarray) -> dict:
    """판단봉 i 까지의 트레일링 특징 중 C3 가 쓰는 3개(+부수 2개).

    p108_engine._feats_1m 와 같은 식:
      ret15 = c[i]/c[i-15]-1, ret60 = c[i]/c[i-60]-1,
      dist_high60 = c[i]/max(h[i-59..i])-1
    60봉 창이 세그먼트(90초 초과 공백)를 가로지르면 결측(NaN)으로 둔다(엔진과 같은 분리 규칙).
    """
    i = np.asarray(idx, dtype=np.int64)
    out = {k: np.full(len(i), np.nan) for k in ("ret5", "ret15", "ret60", "dist_high60")}
    if len(i) == 0:
        return out
    ok = i >= 60
    if not ok.any():
        return out
    ii = i[ok]
    seg = np.concatenate([[0], np.cumsum(np.diff(ts) > 90)])
    cont = seg[ii] == seg[ii - 60]
    r15 = c[ii] / np.maximum(c[ii - 15], 1e-12) - 1.0
    r60 = c[ii] / np.maximum(c[ii - 60], 1e-12) - 1.0
    r5 = c[ii] / np.maximum(c[ii - 5], 1e-12) - 1.0
    wh = np.lib.stride_tricks.sliding_window_view(h, 60)[ii - 59].max(1)
    dist = c[ii] / np.maximum(wh, 1e-12) - 1.0
    sel = np.flatnonzero(ok)
    for name, vals in (("ret5", r5), ("ret15", r15), ("ret60", r60), ("dist_high60", dist)):
        v = np.where(cont, vals, np.nan)
        out[name][sel] = v
    return out


def match_mask(f: dict) -> np.ndarray:
    """C3 조건 마스크. p108_engine._mask 와 같다(유한값 + 방향별 비교)."""
    m = np.ones(len(f["ret60"]), dtype=bool)
    for name, op, thr in CONDS:
        x = np.asarray(f[name], dtype=np.float64)
        m &= np.isfinite(x)
        m &= (x >= thr) if op == ">=" else (x <= thr)
    return m


def feat_desc(f: dict, k: int) -> dict:
    return {n: (round(float(f[n][k]) * 100.0, 4) if np.isfinite(f[n][k]) else None)
            for n in ("ret5", "ret15", "ret60", "dist_high60")}


# ---------------------------------------------------------------- 상태
def state_path(state_dir: str) -> str:
    return os.path.join(state_dir, "p110_c3_tp3_60m_shadow.json")


def new_state(fwd_ep: int) -> dict:
    return dict(
        version=VERSION, rule_id=RULE_ID, cand_id=CAND_ID, tier=TIER,
        config=dict(
            conditions=[dict(feature=n, op=o, thr=t) for n, o, t in CONDS],
            condition_text="dist_high60 ≤ −1.2048% & ret60 ≥ +1.0204% & ret15 ≥ +1.2121%",
            entry="판단 시각(실수신) 이후 첫 1분봉 시가 · %d분 내 봉 없으면 EXPIRED_NO_FILL" % ENTRY_MAX_WAIT_MIN,
            exit="+3.00% 지정 매도(터치=체결 가정) · 미체결 시 60분 시점 종가 · 손절 없음",
            cost="실측 스프레드(수신 가능 스냅숏) + 왕복 0.10%; 없으면 직전 24시간 스프레드 중앙값 + 0.10%",
            budget_per_day=BUDGET_PER_DAY, cooldown_min=COOLDOWN_SEC // 60,
            universe="업비트 KRW 전 종목(fetch_log, 스테이블 제외)",
            note="비거래·관측 전용. 실주문·추천발송·예산집행 없음.",
        ),
        verdict_plan=dict(
            maturity="청산 표본 ≥100건 또는 경과 14일 중 먼저 오는 쪽, 그리고 관측일 ≥5일",
            pass_="일 블록 95% CI 하한 > 0 AND 일평균 t-CI 하한 > 0 AND 상위 3건 제외 평균 > 0",
            reject="누적 평균 < 0 또는 CI 상한 < 0 또는 연속 10일 일평균 < 0",
            record="건당 손실 꼬리(최악 5건)·동시 보유 최대·일별 체결 수·실측 스프레드 비중",
        ),
        forward_epoch=int(fwd_ep), forward_at=iso_kst(fwd_ep),
        cursor={}, last_sig={}, fallback=None,
        obs=[], stats={}, tick_count=0, last_tick_at=None, last_status={},
    )


def load_state(state_dir: str, asof: int) -> dict:
    p = state_path(state_dir)
    if os.path.exists(p):
        try:
            L = load_json(p)
        except (OSError, ValueError):
            bak = p + ".corrupt.%d" % asof
            try:
                os.replace(p, bak)
            except OSError:
                pass
            L = new_state(asof)
            L["recovered_from_corrupt"] = bak
        if not isinstance(L, dict) or "config" not in L:
            L = new_state(asof)
    else:
        L = new_state(asof)
    L.setdefault("obs", [])
    L.setdefault("cursor", {})
    L.setdefault("last_sig", {})
    L.setdefault("forward_epoch", asof)
    return L


# ---------------------------------------------------------------- 마이크로(스프레드)
def micro_avail_map(con_micro, now: int) -> dict:
    """버킷 ts → 실제 수신 가능 시각(run_ts + elapsed + 5초, 기록 없으면 ts+60). p108_engine 과 동일."""
    if con_micro is None:
        return {}
    try:
        rows = con_micro.execute(
            "select bucket_ts, max(run_ts) as r, max(coalesce(elapsed_ms,0)) as e "
            "from micro_runs where bucket_ts >= ? group by bucket_ts",
            (int(now) - FALLBACK_WINDOW_SEC - 3600,)).fetchall()
    except sqlite3.Error:
        return {}
    out = {}
    for bts, run, el in rows:
        if bts is None or run is None:
            continue
        out[int(bts)] = int(run) + int(math.ceil(int(el or 0) / 1000.0)) + 5
    return out


def micro_asof(con_micro, avail: dict, market: str, judge: int):
    """judge 시각에 **수신 가능했던**(avail ≤ judge, 나이 ≤ 15분) 마지막 스냅숏."""
    if con_micro is None:
        return None
    lo = int(judge) - FEAT_MAX_AGE_S - 600
    try:
        rows = con_micro.execute(
            "select ts,spread_bp10,ask_depth5_krw,bid_depth5_krw from micro_5m "
            "where market=? and ts between ? and ? order by ts",
            (market, lo, int(judge))).fetchall()
    except sqlite3.Error:
        return None
    best = None
    for ts, s10, ask, bid in rows:
        ts = int(ts)
        av = avail.get(ts, ts + 60)
        if av > judge or (judge - av) > FEAT_MAX_AGE_S:
            continue
        if s10 is None:
            continue
        if best is None or av > best["avail"]:
            best = dict(avail=av, ts=ts, spread_bp=float(s10) / 10.0,
                        ask_depth5_krw=(float(ask) if ask is not None else None),
                        bid_depth5_krw=(float(bid) if bid is not None else None),
                        age_s=int(judge - av))
    return best


def fallback_spread_bp(con_micro, now: int, cache: dict):
    """직전 24시간 전체 종목 실측 스프레드 **중앙값**(bp). 없으면 None."""
    if "fb" in cache:
        return cache["fb"]
    val = None
    if con_micro is not None:
        lo = int(now) - FALLBACK_WINDOW_SEC
        try:
            n = con_micro.execute("select count(*) from micro_5m where ts>=? and spread_bp10 is not null",
                                  (lo,)).fetchone()[0]
            if n and n >= 50:
                row = con_micro.execute(
                    "select spread_bp10 from micro_5m where ts>=? and spread_bp10 is not null "
                    "order by spread_bp10 limit 1 offset ?", (lo, int(n) // 2)).fetchone()
                if row and row[0] is not None:
                    val = round(float(row[0]) / 10.0, 4)
        except sqlite3.Error:
            val = None
    cache["fb"] = val
    cache["fb_n_checked"] = True
    return val


def cost_from_spread(spread_bp: float) -> float:
    """p108_engine 과 같은 식: 스프레드(bp)/100 + 왕복 수수료 0.10%."""
    return round(float(spread_bp) / 100.0 + FEE_ROUND_TRIP_PCT, 4)


# ---------------------------------------------------------------- 신호 스캔
def scan_market(con, market: str, eval_from: int, last_ep: int, now: int,
                fwd_ep: int, cursor_now: int | None) -> tuple[list, int, str | None]:
    """한 종목의 신규 신호봉을 찾는다. 반환 (candidates, next_cursor, note)."""
    lo = min(eval_from, last_ep) - (WARM_BARS + 5) * 60
    bars = load_bars(con, market, lo, last_ep)
    if bars is None or len(bars["ts"]) < WARM_BARS:
        return [], last_ep, "short"
    ts = bars["ts"]
    recv_map = receipts_of(con, market, int(ts[0]), int(ts[-1]))
    idx = np.flatnonzero(ts > eval_from)
    if len(idx) == 0:
        return [], last_ep, None
    f = feats_at(ts, bars["high"], bars["close"], idx)
    m = match_mask(f)
    cands = []
    next_cursor = last_ep
    for k in np.flatnonzero(m):
        i = int(idx[k])
        bar_ep = int(ts[i])
        bar_close = bar_ep + 60
        if bar_close > now:
            next_cursor = min(next_cursor, bar_ep - 60)     # 아직 마감 전 — 다음 회차에 다시
            continue
        if bar_close < fwd_ep:
            continue                                         # 등록 전 마감봉(전진 아님)
        if now - bar_close > SIGNAL_MAX_AGE_SEC:
            continue                                         # 오래된 신호 소급 금지
        recv = recv_map.get(bar_ep)
        basis = "receipt"
        if recv is None:
            recv = bar_close + 150
            basis = "bar_close_plus_150s"
        J = max(bar_close, int(recv))
        if J > now:                                          # 영수증이 아직 미래 — 다음 회차
            next_cursor = min(next_cursor, bar_ep - 60)
            continue
        if J - bar_close > STALE_MAX_SEC:
            continue                                         # 수신 지연 10분 초과 = 판단 불가
        cands.append(dict(market=market, bar_ep=bar_ep, bar_close=bar_close, decision=J,
                          receipt=int(recv), receipt_basis=basis,
                          receipt_delay_s=int(recv) - bar_close,
                          close=float(bars["close"][i]),
                          feats=feat_desc(f, k), conds_ok=True))
    return cands, next_cursor, None


def apply_selection(L: dict, cands: list):
    """p108_engine._fifo 와 같은 규칙: KST 일 10건 예산, 종목 30분 쿨다운(자정 넘어 유지).
    수용되지 않은 후보는 행으로 남기지 않고 건수만 센다(상태 비대 방지)."""
    day_counts: dict[int, int] = {}
    for r in L["obs"]:
        d = int(r["day_i"])
        day_counts[d] = day_counts.get(d, 0) + 1
    hist: dict[str, int] = {}
    for r in L["obs"]:
        m = r["market"]
        hist[m] = max(hist.get(m, 0), int(r["signal_epoch"]))
    for m, ep in (L.get("last_sig") or {}).items():
        hist[m] = max(hist.get(m, 0), int(ep))
    acc, skip_b, skip_c = [], 0, 0
    for c in sorted(cands, key=lambda x: (x["bar_ep"], x["market"])):
        d = kst_day(c["bar_ep"])
        if day_counts.get(d, 0) >= BUDGET_PER_DAY:
            skip_b += 1
            continue
        h = hist.get(c["market"])
        if h is not None and c["bar_ep"] - h < COOLDOWN_SEC:
            skip_c += 1
            continue
        hist[c["market"]] = c["bar_ep"]
        day_counts[d] = day_counts.get(d, 0) + 1
        acc.append(c)
        L["last_sig"][c["market"]] = c["bar_ep"]
    return acc, skip_b, skip_c


def make_row(c: dict, now: int, micro_ctx: dict) -> dict:
    con_micro, avail, fb_cache = micro_ctx["con"], micro_ctx["avail"], micro_ctx["fb"]
    found = micro_asof(con_micro, avail, c["market"], c["decision"])
    if found is not None:
        spread_bp, src = found["spread_bp"], "measured"
        micro_ts, micro_age = found["ts"], found["age_s"]
        ask_d = found["ask_depth5_krw"]
        cost = cost_from_spread(spread_bp)
        cost_engine = cost
    else:
        fb = fallback_spread_bp(con_micro, now, fb_cache)
        src = "fallback_median_24h" if fb is not None else "engine_fallback_0.50"
        spread_bp = fb if fb is not None else None
        micro_ts, micro_age, ask_d = None, None, None
        cost = (cost_from_spread(spread_bp) if fb is not None
                else round(ENGINE_FALLBACK_SPREAD_PCT + FEE_ROUND_TRIP_PCT, 4))
        cost_engine = round(ENGINE_FALLBACK_SPREAD_PCT + FEE_ROUND_TRIP_PCT, 4)
    return dict(
        id="C3-%s-%d" % (c["market"], c["bar_ep"]),
        market=c["market"], cohort="forward",
        signal_epoch=int(c["bar_ep"]), signal_ts=utc_str(c["bar_ep"]),
        signal_kst=iso_kst(c["bar_ep"]), day_i=kst_day(c["bar_ep"]), day=day_label(kst_day(c["bar_ep"])),
        signal_close=round(c["close"], 10),
        feats=c["feats"],
        receipt_epoch=int(c["receipt"]), receipt_basis=c["receipt_basis"],
        receipt_delay_s=int(c["receipt_delay_s"]),
        decision_epoch=int(c["decision"]), decision_ts=iso_kst(c["decision"]),
        detected_epoch=int(now), observe_lag_s=int(now - c["decision"]),
        spread_bp=(round(spread_bp, 4) if spread_bp is not None else None),
        spread_src=src, micro_ts=micro_ts, micro_age_s=micro_age,
        ask_depth5_krw=ask_d,
        cost_pct=cost, cost_pct_engine=cost_engine, fee_roundtrip_pct=FEE_ROUND_TRIP_PCT,
        status="awaiting_fill",
        entry_target_epoch=None, entry_epoch=None, entry_ts=None, entry_price=None,
        entry_wait_min=None, entry_observe_basis=None, no_fill_reason=None,
        tp_target=None, tp_hit=None, tp_epoch=None, tp_bar_idx=None, tp_gap_through=None,
        ex_epoch=None, ex_ts=None, ex_px=None, ex_kind=None, ex_bar_idx=None,
        path_bars=None, path_gap_min=None, gross_pct=None, net_pct=None,
        gross_pct_tp_missed=None, net_pct_tp_missed=None, hold_min=None,
        exit_spread_bp=None, exit_ask_depth5_krw=None,
        conservative_note="tp_missed = +3% 미체결 가정(60분 종가 청산) 보수 대안",
    )


def resolve_fill(o: dict, con, micro_ctx: dict, now: int) -> str:
    """판단 시각 이후 **시작하는** 첫 1분봉 시가 체결. 5분 내 봉 없으면 EXPIRED_NO_FILL."""
    J = int(o["decision_epoch"])
    target = J
    row = con.execute("select ts_utc,open from candles_1m where market=? and ts_utc>=? "
                      "order by ts_utc asc limit 1", (o["market"], utc_str(target))).fetchone()
    o["entry_target_epoch"] = target
    if row:
        ts = parse_utc(row[0])
        px = float(row[1])
        if ts - J <= ENTRY_MAX_WAIT_MIN * 60 and px > 0:
            o["entry_epoch"] = ts
            o["entry_ts"] = utc_str(ts)
            o["entry_price"] = px
            o["entry_wait_min"] = round((ts - J) / 60.0, 2)
            o["tp_target"] = round(px * (1.0 + TP), 10)
            o["entry_observe_basis"] = ("live" if int(o["detected_epoch"]) <= ts else "backfilled")
            o["status"] = "open"
            return "filled"
        o["status"] = "no_fill"
        o["no_fill_reason"] = "EXPIRED_NO_FILL(first_bar_after_judge_gt_%dmin)" % ENTRY_MAX_WAIT_MIN
        return "no_fill"
    if now >= J + ENTRY_MAX_WAIT_MIN * 60:
        o["status"] = "no_fill"
        o["no_fill_reason"] = "EXPIRED_NO_FILL(no_bar_within_%dmin)" % ENTRY_MAX_WAIT_MIN
        return "no_fill"
    return "wait"


def _exit_book(o: dict, micro_ctx: dict, ep: int) -> None:
    found = micro_asof(micro_ctx["con"], micro_ctx["avail"], o["market"], ep)
    if found is not None:
        o["exit_spread_bp"] = round(found["spread_bp"], 4)
        o["exit_ask_depth5_krw"] = found["ask_depth5_krw"]


def resolve_exit(o: dict, con, micro_ctx: dict, now: int) -> str:
    """+3% 지정 매도(터치 시 체결 가정) · 미체결 시 60분 시점 종가 · 손절 없음.

    경로는 진입봉부터 **60분 벽시계 창**(entry_ts ≤ ts < entry_ts+3600)의 봉들이다. 봉이 연속이면
    p110 재생기(진입봉부터 60봉)와 정확히 같고, 수집 공백이 있으면 창 안에 있는 봉만 쓴다.
    """
    entry = int(o["entry_epoch"])
    tp = float(o["tp_target"])
    end = entry + EXIT_HORIZON_SEC
    rows = con.execute("select ts_utc,open,high,low,close from candles_1m "
                       "where market=? and ts_utc>=? and ts_utc<? order by ts_utc",
                       (o["market"], utc_str(entry), utc_str(end))).fetchall()
    if rows:
        path = [(parse_utc(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4])) for r in rows]
    else:
        path = []
    # 진입봉 자체는 반드시 창 안에 있다(entry_ts 로 조회). 방어적 처리
    if not path:
        if now - entry > EXIT_STALE_SEC:
            o["status"] = "closed"
            o["ex_kind"] = "stale_no_path"
            o["ex_px"] = o["entry_price"]
            o["ex_epoch"] = entry
            o["ex_ts"] = utc_str(entry)
            o["gross_pct"] = 0.0
            o["net_pct"] = round(-float(o["cost_pct"]), 4)
            o["gross_pct_tp_missed"] = 0.0
            o["net_pct_tp_missed"] = round(-float(o["cost_pct"]), 4)
            o["hold_min"] = 0.0
            return "closed"
        return "wait"
    for k, (ts, op_, hi, lo_, cl) in enumerate(path):
        if hi >= tp:
            gap_through = op_ >= tp
            o["status"] = "closed"
            o["tp_hit"] = True
            o["tp_epoch"] = ts
            o["tp_bar_idx"] = k
            o["tp_gap_through"] = bool(gap_through)
            o["ex_epoch"] = ts + 60
            o["ex_ts"] = utc_str(ts)
            o["ex_px"] = round(tp, 10)
            o["ex_kind"] = "tp_touch"
            o["ex_bar_idx"] = k
            o["path_bars"] = len(path)
            o["path_gap_min"] = None          # 익절 청산 — 60분 창의 끝까지 갈 필요가 없다
            o["gross_pct"] = round(TP_PCT, 4)
            o["net_pct"] = round(TP_PCT - float(o["cost_pct"]), 4)
            o["gross_pct_tp_missed"] = round((path[-1][4] / float(o["entry_price"]) - 1.0) * 100.0, 4)
            o["net_pct_tp_missed"] = round(o["gross_pct_tp_missed"] - float(o["cost_pct"]), 4)
            o["hold_min"] = round((ts + 60 - entry) / 60.0, 1)
            _exit_book(o, micro_ctx, ts)
            return "closed"
    # TP 미터치 — 60분이 지나야 시간청산
    if now < end:
        return "wait"
    last_ts, _, _, _, last_close = path[-1]
    gap_min = round((end - 60 - last_ts) / 60.0, 1)
    o["status"] = "closed"
    o["tp_hit"] = False
    o["ex_epoch"] = last_ts + 60
    o["ex_ts"] = utc_str(last_ts)
    o["ex_px"] = round(last_close, 10)
    o["ex_kind"] = "time_close" if gap_min <= 1 else "time_close_gap"
    o["ex_bar_idx"] = len(path) - 1
    o["path_bars"] = len(path)
    o["path_gap_min"] = max(gap_min, 0.0)
    g = round((last_close / float(o["entry_price"]) - 1.0) * 100.0, 4)
    o["gross_pct"] = g
    o["net_pct"] = round(g - float(o["cost_pct"]), 4)
    o["gross_pct_tp_missed"] = g
    o["net_pct_tp_missed"] = o["net_pct"]
    o["hold_min"] = round((last_ts + 60 - entry) / 60.0, 1)
    _exit_book(o, micro_ctx, last_ts)
    return "closed"


# ---------------------------------------------------------------- 통계
def _pf(x: np.ndarray):
    pos = float(x[x > 0].sum())
    neg = float(-x[x < 0].sum())
    if neg <= 0:
        return None if pos == 0 else None
    return round(pos / neg, 4)


def block_ci(days: np.ndarray, net: np.ndarray, B=2000, seed=110):
    """일(day) 블록 부트스트랩 95% CI — p110 과 같은 정의."""
    ud, inv = np.unique(days, return_inverse=True)
    if len(ud) < 2 or len(net) < 5:
        return None, None
    sums = np.bincount(inv, weights=net)
    cnts = np.bincount(inv)
    rng = np.random.default_rng(seed)
    k = len(ud)
    means = np.empty(B)
    for b in range(B):
        p = rng.integers(0, k, k)
        cc = cnts[p].sum()
        means[b] = (sums[p].sum() / cc) if cc else np.nan
    means = means[np.isfinite(means)]
    if len(means) < 100:
        return None, None
    return float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))


def daily_t_ci(days: np.ndarray, net: np.ndarray):
    ud, inv = np.unique(days, return_inverse=True)
    if len(ud) < 2:
        return None, None
    dm = np.array([net[inv == k].mean() for k in range(len(ud))])
    m, s = float(dm.mean()), float(dm.std(ddof=1))
    df = len(dm) - 1
    try:
        from scipy import stats as st
        tcrit = float(st.t.ppf(0.975, df))
    except Exception:                      # scipy 없으면 근사(정규 + 보정)
        tcrit = 1.96 + 2.4 / max(df, 1) + 0.6 / max(df, 1) ** 2
    se = s / math.sqrt(len(dm))
    return round(m - tcrit * se, 4), round(m + tcrit * se, 4)


def compute_stats(L: dict) -> dict:
    rows = [r for r in L["obs"] if r.get("status") == "closed" and r.get("net_pct") is not None]
    n_sel = len(L["obs"])
    n_fill = sum(1 for r in L["obs"] if r.get("entry_epoch"))
    n_nofill = sum(1 for r in L["obs"] if r.get("status") == "no_fill")
    n_open = sum(1 for r in L["obs"] if r.get("status") == "open")
    st = dict(n_selected=n_sel, n_filled=n_fill, n_no_fill=n_nofill, n_open=n_open,
              n_closed=len(rows), no_fill_rate=(round(n_nofill / n_sel, 3) if n_sel else None))
    if not rows:
        st.update(mean_net=None, median_net=None, win=None, pf=None, top3_excl_mean=None,
                  ci_lo=None, ci_hi=None, daily_t_ci_lo=None, daily_t_ci_hi=None,
                  n_days=0, days=[], daily={}, worst5=[], best=None, mean_cost=None,
                  measured_share=None, mean_net_engine=None, mean_net_tp_missed=None,
                  conc_max=None, mean_hold=None, maturity=None)
        return st
    net = np.array([r["net_pct"] for r in rows], dtype=np.float64)
    days = np.array([int(r["day_i"]) for r in rows], dtype=np.int64)
    net_eng = np.array([r["net_pct"] - (r["cost_pct"] - r["cost_pct_engine"]) for r in rows],
                       dtype=np.float64)
    net_cons = np.array([r["net_pct_tp_missed"] for r in rows], dtype=np.float64)
    ud = np.unique(days)
    daily = {}
    for d in ud:
        s = net[days == d]
        daily[str(int(d))] = dict(label=day_label(d), n=int(len(s)), mean=round(float(s.mean()), 4),
                                  win=round(float((s > 0).mean()), 3),
                                  conserv=round(float(net_cons[days == d].mean()), 4))
    order = np.argsort(net)[::-1]
    top3_excl = float(net[order[3:]].mean()) if len(net) > 3 else None
    lo, hi = block_ci(days, net)
    tlo, thi = daily_t_ci(days, net)
    dm = np.array([net[days == d].mean() for d in ud])
    neg_run = 0
    for v in dm[::-1]:
        if v < 0:
            neg_run += 1
        else:
            break
    conc, conc_mean = _concurrency(rows)
    measured = sum(1 for r in rows if r.get("spread_src") == "measured")
    st.update(
        mean_net=round(float(net.mean()), 4), median_net=round(float(np.median(net)), 4),
        win=round(float((net > 0).mean()), 4), pf=_pf(net),
        top3_excl_mean=(round(top3_excl, 4) if top3_excl is not None else None),
        ci_lo=(round(lo, 4) if lo is not None else None),
        ci_hi=(round(hi, 4) if hi is not None else None),
        daily_t_ci_lo=tlo, daily_t_ci_hi=thi,
        n_days=int(len(ud)), days=[int(d) for d in ud], daily=daily,
        worst5=[round(float(x), 3) for x in np.sort(net)[:5]],
        best=round(float(net.max()), 3),
        mean_cost=round(float(np.mean([r["cost_pct"] for r in rows])), 4),
        measured_share=round(measured / len(rows), 3),
        mean_net_engine=round(float(net_eng.mean()), 4),
        mean_net_tp_missed=round(float(net_cons.mean()), 4),
        tp_hit_rate=round(float(np.mean([1.0 if r.get("tp_hit") else 0.0 for r in rows])), 3),
        conc_max=conc, conc_mean=conc_mean,
        mean_hold=round(float(np.mean([r.get("hold_min") or 0.0 for r in rows])), 1),
        negative_day_run=neg_run,
        maturity=_maturity(L, len(rows), len(ud), lo, hi, tlo, top3_excl, float(net.mean()), neg_run),
    )
    return st


def _concurrency(rows):
    evs = []
    for r in rows:
        if r.get("entry_epoch") and r.get("ex_epoch"):
            evs.append((int(r["entry_epoch"]), 1))
            evs.append((int(r["ex_epoch"]), -1))
    if not evs:
        return None, None
    evs.sort(key=lambda x: (x[0], x[1]))
    cur = mx = 0
    for _, s in evs:
        cur += s
        mx = max(mx, cur)
    tot = 0
    for r in rows:
        if not (r.get("entry_epoch") and r.get("ex_epoch")):
            continue
        a, b = int(r["entry_epoch"]), int(r["ex_epoch"])
        tot += sum(1 for q in rows
                   if q.get("entry_epoch") and q.get("ex_epoch")
                   and int(q["entry_epoch"]) <= a and int(q["ex_epoch"]) > a)
    return mx, round(tot / max(len(rows), 1), 2)


def _maturity(L, n_closed, n_days, ci_lo, ci_hi, t_lo, top3_excl, mean_net, neg_run) -> dict:
    elapsed_days = (now_s() - int(L.get("forward_epoch") or now_s())) / 86400.0
    sample_ready = (n_closed >= 100 or elapsed_days >= 14) and n_days >= 5
    checks = dict(
        sample=bool(sample_ready),
        ci_lo_pos=bool(ci_lo is not None and ci_lo > 0),
        t_lo_pos=bool(t_lo is not None and t_lo > 0),
        top3_pos=bool(top3_excl is not None and top3_excl > 0),
    )
    reject = dict(mean_neg=bool(mean_net < 0),
                  ci_hi_neg=bool(ci_hi is not None and ci_hi < 0),
                  ten_neg_days=bool(neg_run >= 10))
    if not sample_ready:
        state = "미성숙"
    elif any(reject.values()):
        state = "폐기 기준 도달"
    elif all(checks.values()):
        state = "판정 통과"
    else:
        state = "판정 미달"
    return dict(state=state, sample_ready=bool(sample_ready), checks=checks, reject=reject,
                n_closed=n_closed, n_days=n_days, elapsed_days=round(elapsed_days, 2),
                need="청산 100건 또는 14일, 관측일 5일 이상",
                verdict_ready=bool(sample_ready))


# ---------------------------------------------------------------- tick
def tick(state_dir: str, asof=None, max_markets=None) -> dict:
    t0 = time.monotonic()
    os.makedirs(state_dir, exist_ok=True)
    now = int(asof) if asof else now_s()
    L = load_state(state_dir, now)
    L["tick_count"] = int(L.get("tick_count") or 0) + 1
    fwd_ep = int(L.get("forward_epoch") or now)
    L["forward_epoch"] = fwd_ep
    res = dict(status="ok", markets=0, cand=0, sel=0, skip_budget=0, skip_cooldown=0,
               fill=0, no_fill=0, closed=0, open=0, stale_bars=0, sec=0.0, scan_sec=0.0)
    con = con_micro = None
    try:
        con, con_path, latest, recv = pick_conn()
        try:
            con_micro = ro(MICRO_DB) if os.path.exists(MICRO_DB) else None
        except sqlite3.Error:
            con_micro = None
        res["db"] = os.path.basename(con_path)
        res["db_latest_bar_age_min"] = round((now - latest) / 60.0, 1) if latest else None
        if latest and now - latest > TICK_GAP_ALERT_SEC:
            res["stale_bars"] = 1
            res["gap_min"] = round((now - latest) / 60.0, 1)
        markets = markets_of(con)
        if max_markets:
            markets = markets[:int(max_markets)]
        res["markets"] = len(markets)
        avail = micro_avail_map(con_micro, now)
        micro_ctx = dict(con=con_micro, avail=avail, fb={})

        # ---- 1) 신규 신호 스캔
        t_scan = time.monotonic()
        cands = []
        cursor = L.get("cursor") or {}
        for m in markets:
            try:
                row = con.execute("select max(ts_utc) from candles_1m where market=?", (m,)).fetchone()
            except sqlite3.Error:
                continue
            if not row or not row[0]:
                continue
            last_ep = parse_utc(row[0])
            prev = cursor.get(m)
            if prev and last_ep <= int(prev):
                continue
            eval_from = int(prev) if prev else now - SIGNAL_MAX_AGE_SEC - 120
            eval_from = max(eval_from, now - SIGNAL_MAX_AGE_SEC - 120)
            cs, next_cur, note = scan_market(con, m, eval_from, last_ep, now, fwd_ep, prev)
            cursor[m] = int(next_cur)
            if note == "short":
                res["short_bars"] = res.get("short_bars", 0) + 1
            cands.extend(cs)
        L["cursor"] = cursor
        res["scan_sec"] = round(time.monotonic() - t_scan, 2)
        res["cand"] = len(cands)

        # ---- 2) 선택(FIFO·쿨다운)과 행 생성
        acc, sb, sc = apply_selection(L, cands)
        res["sel"], res["skip_budget"], res["skip_cooldown"] = len(acc), sb, sc
        for c in acc:
            L["obs"].append(make_row(c, now, micro_ctx))
        if res["sel"]:
            res["fallback_spread_bp"] = micro_ctx["fb"].get("fb")
            L["fallback"] = dict(spread_bp=micro_ctx["fb"].get("fb"),
                                 window_h=24, at=iso_kst(now),
                                 source="직전 24시간 실측 스프레드 중앙값")

        # ---- 3) 체결·청산
        for o in L["obs"]:
            if o.get("status") == "awaiting_fill":
                r = resolve_fill(o, con, micro_ctx, now)
                if r == "filled":
                    res["fill"] += 1
                elif r == "no_fill":
                    res["no_fill"] += 1
            if o.get("status") == "open" and resolve_exit(o, con, micro_ctx, now) == "closed":
                res["closed"] += 1

        # ---- 4) 통계·성숙도
        L["stats"] = compute_stats(L)
        st = L["stats"]
        res["open"] = st.get("n_open") or 0
        res["total"] = st.get("n_closed") or 0
        res["mean"] = st.get("mean_net")
        res["ci"] = [st.get("ci_lo"), st.get("ci_hi")]
        res["days"] = st.get("n_days")
        L["last_tick_at"] = iso_kst(now)
        L["last_status"] = res

        pend = os.path.join(state_dir, "verdict_pending.json")
        if (st.get("maturity") or {}).get("verdict_ready") and not os.path.exists(pend):
            save_json(pend, dict(at=iso_kst(now), rule_id=RULE_ID, cand_id=CAND_ID,
                                 stats=st, tier=TIER,
                                 note="전진 표본 성숙 — 판정 검토 필요. 검토 후 이 파일을 지우면 다시 quiet."))
            res["verdict_due"] = True
            log_line(state_dir, "%s status=ok mkt=%d cand=%d sel=%d VERDICT_DUE n=%s days=%s"
                     % (iso_kst(now), res["markets"], res["cand"], res["sel"],
                        st.get("n_closed"), st.get("n_days")))
            save_json(state_path(state_dir), L)
            res["sec"] = round(time.monotonic() - t0, 2)
            return res

        _archive(state_dir, L)
        save_json(state_path(state_dir), L)
        log_line(state_dir, "%s status=ok mkt=%d cand=%d sel=%d(b%d/c%d) fill=%d nofill=%d "
                            "closed=%d open=%d tot=%s mean=%s ci=%s days=%s scan=%ss sec=%s%s"
                 % (iso_kst(now), res["markets"], res["cand"], res["sel"],
                    res["skip_budget"], res["skip_cooldown"], res["fill"], res["no_fill"],
                    res["closed"], res["open"], st.get("n_closed"), st.get("mean_net"),
                    st.get("ci_lo"), st.get("n_days"), res["scan_sec"],
                    round(time.monotonic() - t0, 2),
                    (" stale=%smin" % res.get("gap_min")) if res.get("stale_bars") else ""))
        res["sec"] = round(time.monotonic() - t0, 2)
        L["last_status"] = res
    except sqlite3.OperationalError as exc:
        res["status"] = "skipped_lock"
        res["note"] = str(exc)[:200]
        res["sec"] = round(time.monotonic() - t0, 2)
        L["last_status"] = res
        log_line(state_dir, "%s status=skipped_lock %s" % (iso_kst(now), res["note"]))
        try:
            save_json(state_path(state_dir), L)
        except OSError:
            pass
    except Exception as exc:
        res["status"] = "error"
        res["error"] = "%s: %s" % (type(exc).__name__, exc)
        res["sec"] = round(time.monotonic() - t0, 2)
        L["last_status"] = res
        log_line(state_dir, "%s status=error %s" % (iso_kst(now), res["error"][:300]))
        try:
            save_json(state_path(state_dir), L)
        except OSError:
            pass
    finally:
        for c in (con, con_micro):
            try:
                if c is not None:
                    c.close()
            except Exception:
                pass
    return res


def _archive(state_dir: str, L: dict) -> None:
    """180일 지난 종료 행은 state/closed_archive.jsonl 로 옮긴다(상태 파일 경량 유지)."""
    cutoff = now_s() - 180 * 86400
    keep, move = [], []
    for r in L["obs"]:
        if r.get("status") in ("closed", "no_fill") and int(r.get("signal_epoch") or 0) < cutoff:
            move.append(r)
        else:
            keep.append(r)
    if not move:
        return
    with open(os.path.join(state_dir, "closed_archive.jsonl"), "a", encoding="utf-8") as fh:
        for r in move:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")
    L["obs"] = keep
    ac = L.get("archive_counts") or dict(n=0)
    ac["n"] = int(ac.get("n") or 0) + len(move)
    L["archive_counts"] = ac


# ---------------------------------------------------------------- replay (검증용)
def replay(from_ep: int, to_ep: int, out_dir: str, max_markets=None) -> dict:
    """과거 구간을 **일괄** 재생해 신호·체결·청산을 만든다(검증·p110 대조용, 운영 상태와 분리).

    tick 과 같은 함수(특징·조건·FIFO·체결·청산)를 쓴다. tick 별 시간 순서 차이는 없다:
    신호봉 시각·영수증으로 판단 시각이 정해지고, 진입/청산은 봉 경로로 확정되기 때문.
    """
    con, con_path, _, _ = pick_conn()
    con_micro = ro(MICRO_DB) if os.path.exists(MICRO_DB) else None
    try:
        markets = markets_of(con)
        if max_markets:
            markets = markets[:int(max_markets)]
        L = new_state(from_ep)
        avail = micro_avail_map(con_micro, to_ep)
        micro_ctx = dict(con=con_micro, avail=avail, fb={})
        cands = []
        for m in markets:
            lo = from_ep - (WARM_BARS + 5) * 60
            bars = load_bars(con, m, lo, to_ep)
            if bars is None or len(bars["ts"]) < WARM_BARS:
                continue
            ts = bars["ts"]
            recv_map = receipts_of(con, m, int(ts[0]), int(ts[-1]))
            idx = np.flatnonzero(ts >= from_ep)
            if len(idx) == 0:
                continue
            f = feats_at(ts, bars["high"], bars["close"], idx)
            mk = match_mask(f)
            for k in np.flatnonzero(mk):
                i = int(idx[k])
                bar_ep = int(ts[i])
                bar_close = bar_ep + 60
                recv = recv_map.get(bar_ep)
                basis = "receipt"
                if recv is None:
                    recv = bar_close + 150
                    basis = "bar_close_plus_150s"
                J = max(bar_close, int(recv))
                if J - bar_close > STALE_MAX_SEC:
                    continue
                cands.append(dict(market=m, bar_ep=bar_ep, bar_close=bar_close, decision=J,
                                  receipt=int(recv), receipt_basis=basis,
                                  receipt_delay_s=int(recv) - bar_close,
                                  close=float(bars["close"][i]), feats=feat_desc(f, k)))
        acc, sb, sc = apply_selection(L, cands)
        for c in acc:
            L["obs"].append(make_row(c, to_ep, micro_ctx))
        for o in L["obs"]:
            if resolve_fill(o, con, micro_ctx, to_ep) == "filled":
                resolve_exit(o, con, micro_ctx, to_ep)
        L["stats"] = compute_stats(L)
        os.makedirs(out_dir, exist_ok=True)
        save_json(os.path.join(out_dir, "replay.json"), dict(
            **{k: v for k, v in L.items() if k != "obs"},
            obs=L["obs"], cands_seen=len(cands), skip_budget=sb, skip_cooldown=sc))
        return dict(n_cand=len(cands), n_sel=len(acc), skip_budget=sb, skip_cooldown=sc,
                    stats=L["stats"], obs=L["obs"])
    finally:
        for c in (con, con_micro):
            try:
                if c is not None:
                    c.close()
            except Exception:
                pass


# ---------------------------------------------------------------- selftest (p110 대조)
def _load_ohlc(con, syms, lo_ep, hi_ep) -> dict:
    """{market: dict(ts,o,h,l,c)} — selftest 전용."""
    ph = ",".join("?" * len(syms))
    rows = con.execute("select market,ts_utc,open,high,low,close from candles_1m "
                       "where ts_utc>=? and ts_utc<=? and market in (%s)" % ph,
                       (utc_str(lo_ep), utc_str(hi_ep), *syms)).fetchall()
    acc = {}
    for mk, tsu, o, h, l, c in rows:
        acc.setdefault(mk, []).append((parse_utc(tsu), float(o), float(h), float(l), float(c)))
    out = {}
    for mk, v in acc.items():
        v.sort()
        out[mk] = dict(ts=np.array([x[0] for x in v], np.int64),
                       o=np.array([x[1] for x in v]), h=np.array([x[2] for x in v]),
                       l=np.array([x[3] for x in v]), c=np.array([x[4] for x in v]))
    return out


def sim_path(ts, o, h, l, c, entry_ts, tp_pct=TP_PCT, sl_pct=None, horizon=EXIT_HORIZON_SEC):
    """진입봉부터 60분 벽시계 창의 1분봉 경로 재생 — resolve_exit / p110 재생기와 같은 규칙.

    TP: 고가 ≥ 진입가×(1+tp) 첫 봉에서 익절(체결가 = 진입가×(1+tp)).
    SL(옵션): 저가 ≤ 진입가×(1−sl) 첫 봉. 둘 다 있으면 먼저 닿은 쪽, 같은 봉이면 시간청산(보수적).
    미체결: 창의 마지막 봉 종가.
    """
    j = int(np.searchsorted(ts, entry_ts))
    if j >= len(ts) or int(ts[j]) != int(entry_ts):
        return None
    end = int(entry_ts) + horizon
    k_end = j
    while k_end < len(ts) and int(ts[k_end]) < end:
        k_end += 1
    if k_end <= j:
        return None
    entry = float(o[j])
    tp = entry * (1.0 + tp_pct / 100.0)
    sl = entry * (1.0 - sl_pct / 100.0) if sl_pct else None
    kt = next((q for q in range(j, k_end) if h[q] >= tp), None)
    ks = next((q for q in range(j, k_end) if sl is not None and l[q] <= sl), None)
    if kt is not None and (ks is None or kt < ks):
        return dict(k=kt - j, gross=tp_pct, kind="TP_HIT", exit_ts=int(ts[kt]))
    if ks is not None and (kt is None or ks < kt):
        return dict(k=ks - j, gross=-sl_pct, kind="SL_HIT", exit_ts=int(ts[ks]))
    last = k_end - 1
    return dict(k=last - j, gross=(float(c[last]) / entry - 1.0) * 100.0,
                kind="TIME_EXIT", exit_ts=int(ts[last]))


def selftest() -> dict:
    """p110 산출물과의 수식 오차 0 검증(6항).

    A) 청산 재생기: p110_detail 의 C3 TP3/60m 거래 22건을 봉 경로로 재생 — kind 일치·gross 오차(반올림 한계 1e-3).
    B) 특징 재현: p108_samples f1(ret15)·f3(ret60)·f11(dist_high60) 을 원봉에서 재계산.
    C) 선택 재현: 같은 창에서 C3 마스크 + FIFO(일 10건·30분) → p110 OOS 선택 24건과 건수 일치.
    D) 불변성: 청산봉 **이후** 봉을 0.5~1.5배 교란해도 청산봉·수익률 불변.
    E) TP3/60m 재현: 재생한 TP3 순손익의 평균·일 블록 CI 가 p110 값과 일치.
    F) 기준선 재현: TP5/SL3/60m 재생 net 이 엔진 라벨 `net_pct` 와 오차 ≤1e-4.
    """
    import pandas as pd
    out = dict(version=VERSION, checks=[], pass_=True)

    def add(name, ok, detail):
        out["checks"].append(dict(name=name, ok=bool(ok), detail=detail))
        if not ok:
            out["pass_"] = False

    det = load_json(P110_DETAIL)[CAND_ID]
    p110 = load_json(P110_JSON)
    c3 = [c for c in p110["candidates"] if c.get("id") == "C3"][0]
    spec = c3["specs"]["TP3_60m"]
    base = c3["specs"]["TP5_SL3_60m"]

    s = ro(P108_DB)
    df = pd.read_sql_query("select symbol,bar_ts,day_i,f1,f3,f11,cost_pct,net_pct,entry_ts "
                           "from p108_samples where day_i>=20784", s)
    s.close()
    syms = sorted(df.symbol.unique().tolist())
    con = ro(BAR_DBS[0])
    bmap = _load_ohlc(con, syms, int(df.bar_ts.min()) - 4 * 3600, int(df.entry_ts.max()) + 3 * 3600)
    con.close()

    # ---- A) 청산 재생기 건별 대조
    rows = det["tp3_trades"]
    mism, max_g, n_chk = 0, 0.0, 0
    for r in rows:
        arr = bmap.get(r["symbol"])
        if arr is None:
            mism += 1
            continue
        got = sim_path(arr["ts"], arr["o"], arr["h"], arr["l"], arr["c"], int(r["entry_ts"]))
        if got is None:
            mism += 1
            continue
        n_chk += 1
        max_g = max(max_g, abs(got["gross"] - r["tp3_gross"]))
        if got["kind"] != r["tp3_kind"]:
            mism += 1
    add("A.청산재생_건별", mism == 0 and max_g <= 1e-3,
        dict(n=n_chk, kind_mismatch=mism, max_abs_gross_diff=round(max_g, 9),
             target="p110_detail tp3_trades(%d건)" % len(rows)))

    # ---- B) 특징 재현
    maxd, ncmp = 0.0, 0
    for mk, g in df.groupby("symbol", sort=False):
        arr = bmap.get(mk)
        if arr is None:
            continue
        pos = np.searchsorted(arr["ts"], g.bar_ts.values.astype(np.int64))
        ok = (pos < len(arr["ts"])) & (arr["ts"][np.clip(pos, 0, len(arr["ts"]) - 1)]
                                      == g.bar_ts.values)
        if not ok.any():
            continue
        pos, sub = pos[ok], g[ok]
        f = feats_at(arr["ts"], arr["h"], arr["c"], pos)
        for name, col in (("ret15", "f1"), ("ret60", "f3"), ("dist_high60", "f11")):
            a = np.asarray(sub[col].values, dtype=np.float64)
            bv = f[name]
            m = np.isfinite(a) & np.isfinite(bv)
            if m.any():
                maxd = max(maxd, float(np.max(np.abs(a[m] - bv[m]))))
                ncmp += int(m.sum())
    add("B.특징재현", maxd <= 2e-6, dict(compared=ncmp, max_abs_diff=round(maxd, 12),
                                        target="p108_samples f1/f3/f11"))

    # ---- C) 선택 재현
    sym_ids = np.unique(df.symbol.values, return_inverse=True)[1].astype(np.int64)
    day = df.day_i.values.astype(np.int64)
    tsb = df.bar_ts.values.astype(np.int64)
    order = np.lexsort((tsb, day))
    f = dict(ret15=df.f1.values.astype(np.float64), ret60=df.f3.values.astype(np.float64),
             dist_high60=df.f11.values.astype(np.float64))
    m = match_mask(f)
    idx = order[m[order]]
    sel, hist, cur, used = [], {}, None, 0
    for i in idx:
        d = day[i]
        if d != cur:
            cur, used = d, 0
        if used >= BUDGET_PER_DAY:
            continue
        sk = sym_ids[i]
        h = hist.get(sk)
        if h is not None and tsb[i] - h < COOLDOWN_SEC:
            continue
        hist[sk] = tsb[i]
        sel.append(i)
        used += 1
    sel = np.array(sel, np.int64)
    add("C.선택재현", len(sel) == spec["n"], dict(n_mine=len(sel), n_p110=spec["n"],
                                                  target="p110 OOS 선택 24건"))

    # ---- C2) 스캐너 재현: 내 스캔 후보를 p108 표본 커버리지로 제한하면 p110 선택과 같아야 한다
    con = ro(BAR_DBS[0])
    covered = set((df.symbol.values[i], int(df.bar_ts.values[i])) for i in range(len(df)))
    mine_c, mine_all = [], []
    for m in sorted(df.symbol.unique().tolist()):
        bars = load_bars(con, m, int(df.bar_ts.min()) - 66 * 60, int(df.bar_ts.max()) + 120)
        if bars is None or len(bars["ts"]) < WARM_BARS:
            continue
        ts = bars["ts"]
        rcv = receipts_of(con, m, int(ts[0]), int(ts[-1]))
        idx = np.flatnonzero(ts >= int(df.bar_ts.min()))
        if len(idx) == 0:
            continue
        f = feats_at(ts, bars["high"], bars["close"], idx)
        mk = match_mask(f)
        for k in np.flatnonzero(mk):
            i = int(idx[k])
            b = int(ts[i])
            rc = rcv.get(b, b + 60 + 150)
            J = max(b + 60, int(rc))
            if J - (b + 60) > STALE_MAX_SEC:
                continue
            c = dict(market=m, bar_ep=b, decision=J)
            mine_all.append(c)
            if (m, b) in covered:
                mine_c.append(c)
    con.close()
    Lc = new_state(int(df.bar_ts.min()))
    acc_c, _, _ = apply_selection(Lc, mine_c)
    add("C2.스캐너재현", len(acc_c) == len(sel) and
        [(a["market"], a["bar_ep"]) for a in acc_c] ==
        [(df.symbol.values[i], int(df.bar_ts.values[i])) for i in sel],
        dict(n_scanner_on_covered=len(acc_c), n_p110=len(sel),
             candidates_scanner=len(mine_all), candidates_in_p108=len(mine_c),
             note="전체 봉 스캔 후보를 p108 표본 커버리지로 제한하면 p110 OOS 선택과 순서까지 일치"))

    # ---- D) 불변성(청산봉 이후 교란)
    rng = np.random.default_rng(7788)
    fails = n_inv = 0
    for i in sel:
        arr = bmap.get(df.symbol.values[i])
        if arr is None:
            continue
        j = int(np.searchsorted(arr["ts"], int(df.entry_ts.values[i])))
        if j + 60 > len(arr["ts"]):
            continue
        got = sim_path(arr["ts"], arr["o"], arr["h"], arr["l"], arr["c"], int(df.entry_ts.values[i]))
        if got is None:
            continue
        n_inv += 1
        e = j + got["k"]
        h2, c2 = arr["h"].copy(), arr["c"].copy()
        later = np.arange(e + 1, min(len(arr["ts"]), j + 120))
        if len(later):
            fac = 1.0 + rng.uniform(0.5, 1.5, len(later))
            h2[later] = h2[later] * fac
            c2[later] = c2[later] * fac
        got2 = sim_path(arr["ts"], arr["o"], h2, arr["l"], c2, int(df.entry_ts.values[i]))
        if got2 is None or got2["k"] != got["k"] or abs(got2["gross"] - got["gross"]) > 1e-9:
            fails += 1
    add("D.불변성", fails == 0, dict(fails=fails, n=n_inv))

    # ---- E) TP3/60m 재현 (평균·일 블록 CI)
    nets, days, miss = [], [], 0
    for i in sel:
        arr = bmap.get(df.symbol.values[i])
        if arr is None:
            miss += 1
            continue
        got = sim_path(arr["ts"], arr["o"], arr["h"], arr["l"], arr["c"], int(df.entry_ts.values[i]))
        if got is None:
            miss += 1
            continue
        nets.append(got["gross"] - float(df.cost_pct.values[i]))
        days.append(int(day[i]))
    nets, days = np.array(nets), np.array(days)
    lo_ci, hi_ci = block_ci(days, nets, B=4000, seed=110)
    add("E.TP3_60m_재현",
        abs(float(nets.mean()) - spec["mean_net"]) <= 1e-3
        and abs(lo_ci - spec["ci_lo"]) <= 1e-3 and abs(hi_ci - spec["ci_hi"]) <= 1e-3,
        dict(n=len(nets), missed_no_path=miss,
             mean_mine=round(float(nets.mean()), 4), mean_p110=spec["mean_net"],
             ci_lo_mine=round(lo_ci, 4), ci_lo_p110=spec["ci_lo"],
             ci_hi_mine=round(hi_ci, 4), ci_hi_p110=spec["ci_hi"]))

    # ---- F) 기준선(TP5/SL3/60m) 재현 = 엔진 net_pct
    pairs = []
    for i in sel:
        arr = bmap.get(df.symbol.values[i])
        if arr is None:
            continue
        got = sim_path(arr["ts"], arr["o"], arr["h"], arr["l"], arr["c"],
                       int(df.entry_ts.values[i]), tp_pct=5.0, sl_pct=3.0)
        if got is None:
            continue
        # 같은 봉에서 TP·SL 동시 → 시간청산(보수적) 은 sim_path 가 처리(둘 다면 last)
        pairs.append((got["gross"] - float(df.cost_pct.values[i]), float(df.net_pct.values[i])))
    a = np.array([x[0] for x in pairs]) if pairs else np.array([])
    diff = float(np.max(np.abs(a - np.array([x[1] for x in pairs])))) if pairs else None
    add("F.기준선재현", diff is not None and diff <= 1e-4,
        dict(n=len(a), max_abs_diff=(round(diff, 9) if diff is not None else None),
             mean_mine=round(float(a.mean()), 4) if len(a) else None,
             mean_p110=base["mean_net"]))
    out["checked_at"] = iso_kst(now_s())
    return out


# ---------------------------------------------------------------- reset
def reset_state(state_dir: str, at: str | None = None) -> dict:
    """전진 기준선을 지금으로 다시 잡는다(등록 전 시험 tick 의 흔적을 지우고 근거만 남긴다).

    현재 상태 파일을 `state/prereg_evidence_{at}.json` 으로 옮기고 live 상태를 지운다.
    다음 tick 이 `forward_epoch=그 시각` 으로 새로 시작하므로 **등록 전 데이터가 전진 표본에
    섞이지 않는다**. tick.log 도 함께 비운다(회차 기록은 옮긴 근거 파일에 남는다).
    """
    os.makedirs(state_dir, exist_ok=True)
    p = state_path(state_dir)
    out = dict(reset_at=iso_kst(at or now_s()))
    if os.path.exists(p):
        try:
            L = load_json(p)
            out["obs_before"] = len(L.get("obs") or [])
            out["forward_at_before"] = L.get("forward_at")
            out["tick_count_before"] = L.get("tick_count")
        except (OSError, ValueError):
            out["forward_at_before"] = None
        dst = os.path.join(state_dir, "prereg_evidence_%s.json" % out["reset_at"].replace(":", "").replace(" ", "_"))
        os.replace(p, dst)
        out["evidence_path"] = dst
    else:
        out["obs_before"] = 0
    for side in ("verdict_pending.json",):
        q = os.path.join(state_dir, side)
        if os.path.exists(q):
            try:
                os.remove(q)
                out["removed"] = side
            except OSError:
                pass
    lg = os.path.join(state_dir, "tick.log")
    if os.path.exists(lg):
        try:
            open(lg, "w", encoding="utf-8").close()
        except OSError:
            pass
    return out


# ---------------------------------------------------------------- summary
def summary(state_dir: str, out_path: str | None = SUMMARY_OUT) -> dict:
    L = load_state(state_dir, now_s())
    st = compute_stats(L)
    d = dict(version=VERSION, rule_id=RULE_ID, cand_id=CAND_ID, tier=TIER,
             generated_at=iso_kst(now_s()), forward_at=L.get("forward_at"),
             config=L.get("config"), verdict_plan=L.get("verdict_plan"),
             stats=st, fallback=L.get("fallback"), tick_count=L.get("tick_count"),
             last_tick_at=L.get("last_tick_at"), last_status=L.get("last_status"),
             trades=[r for r in L["obs"] if r.get("status") == "closed"])
    if out_path:
        try:
            save_json(out_path, d)
        except OSError as exc:
            d["write_error"] = str(exc)
    return d


# ---------------------------------------------------------------- main
def main(argv=None):
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    t = sub.add_parser("tick")
    t.add_argument("--state", required=True)
    t.add_argument("--asof", type=int, default=None)
    t.add_argument("--max-markets", type=int, default=None)
    r = sub.add_parser("replay")
    r.add_argument("--state", required=True)
    r.add_argument("--from", dest="from_ts", required=True)
    r.add_argument("--to", dest="to_ts", required=True)
    r.add_argument("--max-markets", type=int, default=None)
    rr = sub.add_parser("reset")
    rr.add_argument("--state", required=True)
    rr.add_argument("--at", default=None)
    s = sub.add_parser("selftest")
    s.add_argument("--out", default=None)
    m = sub.add_parser("summary")
    m.add_argument("--state", required=True)
    m.add_argument("--out", default=SUMMARY_OUT)
    m.add_argument("--no-out", action="store_true")
    a = ap.parse_args(argv)

    if a.cmd == "tick":
        res = tick(a.state, asof=a.asof, max_markets=a.max_markets)
        print(json.dumps(res, ensure_ascii=False))
        if res.get("status") == "ok":
            return 0 if res.get("verdict_due") else 1
        return 2
    if a.cmd == "replay":
        f = parse_utc(a.from_ts) if "T" in a.from_ts else int(a.from_ts)
        tt = parse_utc(a.to_ts) if "T" in a.to_ts else int(a.to_ts)
        res = replay(f, tt, a.state, max_markets=a.max_markets)
        print(json.dumps({k: v for k, v in res.items() if k != "obs"}, ensure_ascii=False, indent=1))
        return 0
    if a.cmd == "reset":
        res = reset_state(a.state, a.at)
        print(json.dumps(res, ensure_ascii=False, indent=1))
        return 0
    if a.cmd == "selftest":
        res = selftest()
        if a.out:
            save_json(a.out, res)
        print(json.dumps(res, ensure_ascii=False, indent=1))
        return 0 if res["pass_"] else 3
    if a.cmd == "summary":
        res = summary(a.state, None if a.no_out else a.out)
        print(json.dumps({k: v for k, v in res.items() if k != "trades"}, ensure_ascii=False, indent=1))
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
