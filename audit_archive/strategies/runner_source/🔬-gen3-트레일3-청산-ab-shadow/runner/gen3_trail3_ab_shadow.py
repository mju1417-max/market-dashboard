#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GEN3 청산 A/B — 현행 만기 vs 고점 대비 −3% 트레일 Shadow (비거래·관측 전용).

사용자님 2026-11-28 17:47 KST 지시(#22192 · 궁극 목표 1~4항)의 실행기.

  A안 : 현행 GEN3 만기 청산 — 진입 후 최대 120분, 만기 봉 종가 청산.
  B안 : 진입 후 **분봉 종가 고점 대비 −3% 하락 시 청산**, 최대 120분.
  두 안은 **완전히 같은 신규 GEN3 진입**(같은 신호·같은 판단시각·같은 진입봉·같은 수량)을 쓴다.
  이번 비교에는 R2·pos 차단을 넣지 않는다(사용자 지시 1항).

인과 규칙 (지시 2항)
  · 트레일 발동은 **판단 시각 이전에 마감(bar_ts+60 ≤ now)되고 최초 수신(`bar_receipts.received_at ≤ now`)된
    봉의 종가**로만 판정한다. 미래 봉·미수신 봉은 쓰지 않는다.
  · 발동 뒤 매도 가격은 **판단 이후 처음 확보된 유효 매수호가(`upbit_micro.db` bid)와 잔량**으로 모의한다.
    호가 미관측 / 부분체결 / 지연을 건별로 구분해 남긴다.
  · 현행 만기 봉 선택(마지막 가용 봉, 실측 105~120분)과 **정확히 +120분 봉**을 각각 기록해 만기 처리
    차이를 비교한다.

수집·기록 (AI 호출 0원)
  · 5분마다 `check.sh` → `tick --state state` 1회. Python 단독, 실주문·추천·텔레그램 없음.
  · 쓰기: 이 액션의 `state/` 뿐.  (`summary` 명령만 `research/evaluation_summaries/
    gen3_trail3_ab_shadow_latest.json` 를 쓴다 — check 샌드박스 밖에서 사람/보고가 부를 때.)
  · 읽기: `upbit_1m.db`·`upbit_micro.db`·GEN3 원장은 **mode=ro** 로만 읽는다.
  · 종료 코드: 정상 quiet=1, 판정 최소선 첫 도달=0, 예외·연속 잠금=2.

경계: 실거래·자동주문·원장 수정·동결 전략·live_enabled·다른 Shadow 의 state 는 건드리지 않는다.
"""
from __future__ import annotations

import argparse
import heapq
import json
import os
import sqlite3
import sys
import time

import numpy as np

WS = "/workspace"
sys.path.insert(0, os.path.join(WS, "research"))
import gen3_causal_common as G  # noqa: E402  (동결된 상수·시간·비용·인과 규약)

UP_STATE = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state")
UP_DB = os.path.join(UP_STATE, "upbit_1m.db")
UP_DB_RO = os.path.join(UP_STATE, "upbit_1m.replica.db")
MICRO_DB = os.path.join(UP_STATE, "upbit_micro.db")
GEN3_LEDGER = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점",
                           "state", "forward_trades_gen3.json")
SUMMARY_OUT = os.path.join(WS, "research", "evaluation_summaries",
                           "gen3_trail3_ab_shadow_latest.json")

VERSION = "gen3_trail3_ab/1.0.0"
RULE_ID = "GEN3_EXIT_AB_TRAIL3"
TIER = "전진검증 중 · 비거래 · Shadow(비발송)"

# ---------------------------------------------------------------- 고정 규칙(동결)
TRAIL_PCT = 3.0              # B: 고점(종가) 대비 −3% 청산
MAX_HOLD_MIN = 120           # A·B 공통 최대 보유
ENTRY_MAX_WAIT_MIN = 15      # 운영 GEN3 PENDING_MAX_SEC(900초)
GEN3_COOLDOWN_SEC = G.GEN3_COOLDOWN_SEC      # 종목별 30분
ORDER_KRW = 1_000_000.0      # 건당 주문금액(동일 자본 비교의 1단위)
FEE_PER_SIDE = G.FEE_PER_SIDE                # 0.05%
SLIP_FLAT = G.SLIP_PER_SIDE                  # 0.05% (원장과 같은 고정 가정)
BOOK_WAIT_SEC = 600          # 판단 후 유효 호가를 기다리는 상한(10분)
BOOK_STALE_SEC = 300         # 스냅숏 나이 상한(유효 호가 판정)
GAP_GRACE_SEC = 3 * 3600     # 데이터 결손 확정 유예
PARTIAL_MIN_RATIO = 0.999    # 이 비율 이상 채워지면 '전량'으로 본다
SLOTS = 3                    # 동일 자본·3슬롯
INITIAL_CAPITAL = 100.0      # % 기준 자본(비복리)
KEEP_DAYS = 8                # state 에 원시 행으로 남기는 일수(이후 일별 집계로 압축)
FRESH_WINDOW_SEC = 1800
PROBE_MARKETS = ("KRW-BTC", "KRW-ETH", "KRW-XRP", "KRW-SOL", "KRW-DOGE")

VERIFY_PLAN = dict(
    progress_check_days=5,
    min_matured_entries=200,
    min_time_blocks=5,
    criteria=[
        "① A·B 모두 청산(쌍대) 성숙 진입 200건 이상",
        "② 독립 시간 블록(KST 일) 5개 이상",
        "③ 동일 진입별 손익 차이(B−A)의 일블록 95% CI 하한 > 0",
        "④ 피한 손실 > 놓친 회복 수익 (손실 회피가 이익 포기를 넘음)",
        "⑤ 상위 1·3·5건을 제외해도 B−A > 0 (소수 거래 의존 아님)",
        "⑥ B 트레일 발동 건의 호가 미관측·부분체결·지연 비율 < 50%",
    ],
    hold_rule=("규칙은 동결한다. 판정은 등록 이후 **신규 전진** 데이터로만 하고, 11-25~27 406건·11-28 85건은 "
               "과거 참고(다른 정의·다른 비용 기준)다. 5일은 진행 점검이며, 발동 표본과 독립 시간 블록이 "
               "충분해질 때까지 승격을 유보한다(사용자 지시 4항)."),
    data_rule="수정 규칙은 04시 컷오프 **이후 신규 데이터**에서만 검증한다(같은 표본 재사용 금지).")


# ---------------------------------------------------------------- 공통 유틸
def now_s() -> int:
    return int(time.time())


def save_json(path: str, d) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(d, fh, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, path)


def load_json(path: str, default=None):
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return default


def log_line(state_dir: str, line: str) -> None:
    p = os.path.join(state_dir, "tick.log")
    try:
        with open(p, "a", encoding="utf-8") as fh:
            fh.write(line + "\n")
        if os.path.getsize(p) > 400_000:
            keep = open(p, encoding="utf-8").read().splitlines()[-1500:]
            open(p, "w", encoding="utf-8").write("\n".join(keep) + "\n")
    except OSError:
        pass


def state_path(state_dir: str) -> str:
    return os.path.join(state_dir, "gen3_trail3_ab_shadow.json")


# ---------------------------------------------------------------- DB(읽기 전용)
def _connect(path: str):
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=8)
    con.execute("pragma busy_timeout=8000")
    con.execute("pragma cache_size=-65536")
    return con


def _probe(con):
    latest = recv = 0
    for m in PROBE_MARKETS:
        try:
            row = con.execute("select max(ts_utc) from candles_1m where market=?", (m,)).fetchone()
            if row and row[0]:
                latest = max(latest, G.parse_utc(row[0]))
            row = con.execute("select max(bar_ts) from bar_receipts where market=?", (m,)).fetchone()
            if row and row[0]:
                recv = max(recv, int(row[0]))
        except sqlite3.Error:
            return 0, 0, False
    return latest, recv, True


def pick_conn():
    """봉과 `bar_receipts` 가 모두 신선한 DB 를 고른다(복제본 동기화 중이면 원본)."""
    cands = []
    for p in (UP_DB, UP_DB_RO):
        if not os.path.exists(p):
            continue
        try:
            con = _connect(p)
        except sqlite3.Error:
            continue
        latest, recv, ok = _probe(con)
        if not ok:
            try:
                con.close()
            except Exception:
                pass
            continue
        now = now_s()
        cands.append(dict(con=con, latest=latest, recv=recv,
                          bars_fresh=(now - latest) <= FRESH_WINDOW_SEC,
                          recv_fresh=(now - recv) <= FRESH_WINDOW_SEC))
    for want in ((True, True), (True, False), (False, True), (False, False)):
        for c in cands:
            if (c["bars_fresh"], c["recv_fresh"]) == want:
                for o in cands:
                    if o is not c:
                        try:
                            o["con"].close()
                        except Exception:
                            pass
                return c["con"]
    raise RuntimeError("upbit 1분봉 DB 없음(또는 복제본 동기화 중)")


def markets_of(con) -> list:
    try:
        rows = [r[0] for r in con.execute("select market from fetch_log")]
    except sqlite3.Error:
        rows = []
    if not rows:
        rows = [r[0] for r in con.execute("select distinct market from candles_1m")]
    return sorted(m for m in rows if m.startswith("KRW-")
                  and not m.startswith(("KRW-USDT", "KRW-USDC")))


def load_market(con, market: str, lo_ep: int, hi_ep: int):
    rows = con.execute(
        "select ts_utc,open,high,low,close,volume from candles_1m "
        "where market=? and ts_utc>=? and ts_utc<=? order by ts_utc",
        (market, G.utc_str(lo_ep), G.utc_str(hi_ep))).fetchall()
    if not rows:
        return None
    ts = np.array([G.parse_utc(r[0]) for r in rows], np.int64)
    return dict(ts=ts,
                open=np.array([float(r[1]) for r in rows]),
                high=np.array([float(r[2]) for r in rows]),
                low=np.array([float(r[3]) for r in rows]),
                close=np.array([float(r[4]) for r in rows]),
                vol=np.array([float(r[5] or 0.0) for r in rows]))


def latest_bar(con, market: str):
    row = con.execute("select ts_utc,close from candles_1m where market=? "
                      "order by ts_utc desc limit 1", (market,)).fetchone()
    if not row:
        return None
    return G.parse_utc(row[0]), float(row[1])


def bar_receipt(con, market: str, bar_ep: int):
    try:
        row = con.execute("select received_at from bar_receipts where market=? and bar_ts=?",
                          (market, int(bar_ep))).fetchone()
    except sqlite3.Error:
        return None
    return int(row[0]) if row else None


def receipts_for(con, market: str, lo_ep: int, hi_ep: int) -> dict:
    try:
        rows = con.execute("select bar_ts,received_at from bar_receipts "
                           "where market=? and bar_ts>=? and bar_ts<=?",
                           (market, int(lo_ep), int(hi_ep))).fetchall()
    except sqlite3.Error:
        rows = []
    return {int(a): int(b) for a, b in rows}


def day_agg_before(con, market: str, day0: int, upto_ts: int):
    """[day0, upto_ts) 의 관측 고/저. 봉이 없으면 (None, None)."""
    if upto_ts <= day0:
        return None, None
    row = con.execute("select max(high),min(low),count(*) from candles_1m "
                      "where market=? and ts_utc>=? and ts_utc<?",
                      (market, G.utc_str(day0), G.utc_str(upto_ts))).fetchone()
    if not row or not row[2]:
        return None, None
    return (float(row[0]) if row[0] is not None else None,
            float(row[1]) if row[1] is not None else None)


def px_near(con, market: str, ep: int):
    """ep 시점의 시장가 대용 — 같은 분 봉의 시가 → 직전 종가 순. 반환 (px, bar_ts, basis)."""
    row = con.execute("select ts_utc,open from candles_1m where market=? and ts_utc<=? "
                      "order by ts_utc desc limit 1", (market, G.utc_str(int(ep)))).fetchone()
    if row:
        return float(row[1]), G.parse_utc(row[0]), "bar_open"
    row = con.execute("select ts_utc,close from candles_1m where market=? and ts_utc<=? "
                      "order by ts_utc desc limit 1", (market, G.utc_str(int(ep)))).fetchone()
    if row:
        return float(row[1]), G.parse_utc(row[0]), "prev_close"
    return None, None, None


# ---------------------------------------------------------------- 호가(micro)
def micro_rows(con_micro, market: str, lo_ep: int, hi_ep: int) -> list:
    if con_micro is None:
        return []
    try:
        rows = con_micro.execute(
            "select ts,spread_bp10,bid_size1,bid_size5,ask_size1,ask_size5,bid_depth5_krw "
            "from micro_5m where market=? and ts>=? and ts<=? order by ts",
            (market, int(lo_ep), int(hi_ep))).fetchall()
    except sqlite3.Error:
        return []
    out = []
    for r in rows:
        sp = None
        if r[1] is not None:
            bp = float(r[1]) / 10.0
            if bp >= 0:
                sp = min((bp / 2.0) / 1e4, 0.02)   # 0 스프레드도 유효(비용 0)
        out.append(dict(ts=int(r[0]), half_spread=sp, spread_bp=(float(r[1]) / 10.0 if r[1] is not None else None),
                        bid_size1=(float(r[2]) if r[2] is not None else None),
                        bid_size5=(float(r[3]) if r[3] is not None else None),
                        ask_size1=(float(r[4]) if r[4] is not None else None),
                        ask_size5=(float(r[5]) if r[5] is not None else None),
                        bid_depth5_krw=(float(r[6]) if r[6] is not None else None)))
    return out


def book_at(con_micro, market: str, ep: int, horizon: int = BOOK_WAIT_SEC):
    """ep 이후 처음 확보된 유효 호가 스냅숏(ts ≥ ep, ep+horizon 이내)."""
    for s in micro_rows(con_micro, market, int(ep), int(ep) + int(horizon)):
        if s["half_spread"] is None:
            continue
        return s
    return None


def sell_sim(con, con_micro, market: str, units: float, decision_ep: int, now: int,
             horizon: int = BOOK_WAIT_SEC) -> dict:
    """판단 이후 유효 매수호가·잔량으로 매도 체결을 모의한다.

    · ref_px = 스냅숏 시점의 시장가 대용(같은 분 봉 시가 → 직전 종가)
    · bid = ref_px × (1 − 스프레드 절반), ask 없음(매도이므로 매수호가)
    · 잔량: 1단 ≥ 필요수량 → 전량 최우선(best). 5단 ≥ 필요수량 → 1단 초과분은 5단 평균
      (보수적으로 한 스프레드 아래) 로 걷는 것으로 본다(walk5). 5단 < 필요수량 → 부분체결,
      다음 스냅숏에서 잔량을 이어 판다(부분체결·지연). 끝내 못 채우면 대체가(봉 종가)로 남긴다.
    반환: legs·avg_px·filled_ratio·fill_kind·delay_sec·book.
    """
    out = dict(fill_kind="unobserved", book=None, legs=[], filled_units=0.0, filled_ratio=0.0,
               avg_px=None, delay_sec=None, snap_ts=None, spread_bp=None,
               partial=False, delayed=False, fallback=False, note=None)
    snaps = micro_rows(con_micro, market, int(decision_ep), min(int(decision_ep) + int(horizon), int(now)))
    snaps = [s for s in snaps if s["half_spread"] is not None]
    if not snaps:
        out["fill_kind"] = "unobserved"
        out["note"] = "판단 후 %d초 내 유효 매수호가 미관측" % horizon
        return out
    out["book"] = dict(first_ts=snaps[0]["ts"], spread_bp=snaps[0]["spread_bp"],
                       half_spread=snaps[0]["half_spread"],
                       bid_size1=snaps[0]["bid_size1"], bid_size5=snaps[0]["bid_size5"],
                       n_snapshots=len(snaps))
    need = float(units)
    got = 0.0
    cost = 0.0
    kinds = []
    for s in snaps:
        if got >= need * PARTIAL_MIN_RATIO:
            break
        px, bar_ts, basis = px_near(con, market, s["ts"])
        if px is None or px <= 0:
            continue
        bid = px * (1.0 - s["half_spread"])
        b1 = s["bid_size1"]
        b5 = s["bid_size5"]
        if b1 is not None and b1 >= (need - got):
            take = need - got
            cost += take * bid
            got += take
            kinds.append("best")
            out["snap_ts"] = out["snap_ts"] or s["ts"]
            out["spread_bp"] = out["spread_bp"] if out["spread_bp"] is not None else s["spread_bp"]
            out["delay_sec"] = (s["ts"] - int(decision_ep)) if out["delay_sec"] is None else out["delay_sec"]
            break
        # 1단으로는 부족
        if b5 is None and b1 is None:
            # 잔량 열 미관측(11-28 16:00 이전 스키마) — 가격만으로 전량 체결 가정
            take = need - got
            cost += take * bid
            got += take
            kinds.append("size_unobserved")
            out["snap_ts"] = out["snap_ts"] or s["ts"]
            out["spread_bp"] = out["spread_bp"] if out["spread_bp"] is not None else s["spread_bp"]
            out["delay_sec"] = (s["ts"] - int(decision_ep)) if out["delay_sec"] is None else out["delay_sec"]
            break
        if b5 is not None and b5 > 0:
            take1 = b1 if (b1 is not None and b1 > 0) else 0.0
            depth_px = bid * (1.0 - (s["half_spread"] or 0.0) * 2.0)   # 5단 평균(보수적)
            rest = min(need - got - take1, max(0.0, b5 - take1))
            take = take1 + rest
            if take > 0:
                cost += take1 * bid + rest * depth_px
                got += take
                kinds.append("walk5" if rest > 0 else "best")
            if got >= need * PARTIAL_MIN_RATIO:
                out["snap_ts"] = out["snap_ts"] or s["ts"]
                out["spread_bp"] = out["spread_bp"] if out["spread_bp"] is not None else s["spread_bp"]
                out["delay_sec"] = (s["ts"] - int(decision_ep)) if out["delay_sec"] is None else out["delay_sec"]
                break
        else:
            # 잔량 크기 미관측 → 1단만 유효로 본다
            if b1 and b1 > 0:
                take = min(need - got, b1)
                cost += take * bid
                got += take
                kinds.append("best")
                out["snap_ts"] = out["snap_ts"] or s["ts"]
                out["spread_bp"] = out["spread_bp"] if out["spread_bp"] is not None else s["spread_bp"]
                out["delay_sec"] = (s["ts"] - int(decision_ep)) if out["delay_sec"] is None else out["delay_sec"]
        if out["delay_sec"] is None:
            out["delay_sec"] = s["ts"] - int(decision_ep)
    out["filled_units"] = round(got, 10)
    out["filled_ratio"] = round(got / need, 6) if need > 0 else 0.0
    out["avg_px"] = round(cost / got, 12) if gotten(got) else None
    out["legs"] = kinds
    if got >= need * PARTIAL_MIN_RATIO:
        if kinds and kinds[0] == "size_unobserved":
            out["fill_kind"] = "size_unobserved"
        else:
            out["fill_kind"] = "best" if all(k == "best" for k in kinds) and len(kinds) == 1 else "walk5"
        out["partial"] = False
    elif got > 0:
        out["fill_kind"] = "partial"
        out["partial"] = True
    else:
        out["fill_kind"] = "unobserved"
    out["delayed"] = bool(out["delay_sec"] is not None and out["delay_sec"] > 300)
    return out


def gotten(x) -> bool:
    return bool(x and x > 0)


def fill_pnl(units_full: float, entry_cost: float, legs_cost: float, filled_units: float,
             fallback_px: float | None, fee: float = FEE_PER_SIDE) -> tuple:
    """체결 손익(%). 부분체결 잔량은 fallback_px(봉 종가)로 판다(수수료만)."""
    proceeds = legs_cost * (1.0 - fee)
    rest = max(0.0, units_full - filled_units)
    if units_full > 0 and rest / units_full < 0.001:
        rest = 0.0                      # 잔량 먼지(0.1% 미만)는 전량으로 본다
    if rest > 0 and fallback_px:
        proceeds += rest * float(fallback_px) * (1.0 - fee)
    elif rest > 0:
        return None, rest
    return (proceeds / entry_cost - 1.0) * 100.0, rest


# ---------------------------------------------------------------- GEN3 신호
def gen3_features_win(ts, high, low, close, vol, i: int, day_hi0, day_lo0):
    """창(window) 배열에서 신호봉 i 의 GEN3 특징 — `G.gen3_features` 와 같은 정의.

    `day_hi0/day_lo0` 는 창 시작 이전(당일 00:00 ~ 창 시작)의 관측 고/저다.
    창 시작이 당일 00:00 이면 None 을 넘긴다(전 구간을 창이 덮으므로).
    """
    n = len(ts)
    i = int(i)
    if i < 0 or i >= n:
        return None
    t = int(ts[i])
    c = float(close[i])
    if c <= 0 or t <= 0:
        return None
    day0 = G.kst_midnight(t)
    col = (t - day0) // 60
    if col < 60:
        return None
    ref_cap = t - 3600
    k = i
    while k >= 0 and int(ts[k]) > ref_cap:
        k -= 1
    if k < 0:
        return None
    if G.kst_midnight(int(ts[k])) != day0:
        return None
    c60 = float(close[k])
    ref_ts = int(ts[k])
    if c60 <= 0:
        return None
    ret60 = (c / c60 - 1.0) * 100.0
    if ret60 > G.GEN3_RET60_MAX:
        return None
    t_from = t - 59 * 60
    if t_from < day0:
        return None
    to60 = 0.0
    k = i
    while k >= 0 and int(ts[k]) >= t_from:
        to60 += float(close[k]) * float(vol[k])
        k -= 1
    if to60 < G.GEN3_TURNOVER_MIN:
        return None
    hi = day_hi0 if day_hi0 is not None else -np.inf
    lo = day_lo0 if day_lo0 is not None else np.inf
    j = i
    while j > 0 and int(ts[j - 1]) >= day0:
        j -= 1
    for k in range(j, i + 1):
        hk = float(high[k])
        lk = float(low[k])
        if hk > hi:
            hi = hk
        if 0 < lk < lo:
            lo = lk
    if not (hi > 0 and lo > 0 and hi >= lo):
        return None
    pos = (c - lo) / max(hi - lo, 1e-9)
    if pos > G.GEN3_POS_MAX + 1e-12:
        return None
    return dict(intraday_pos=pos, day_high=hi, day_low=lo,
                day_range_pct=((hi / lo - 1.0) * 100.0) if lo > 0 else None,
                ret_60m_pct=ret60, ret60_ref_gap_min=int(round((t - ref_ts) / 60.0)),
                turnover_60m_krw=to60, kst_minute_of_day=int(col))


# ---------------------------------------------------------------- 상태
def new_state(now: int) -> dict:
    return dict(
        version=VERSION, rule_id=RULE_ID, created_at=G.iso_kst(now),
        forward_epoch=int(now),          # 이 시각 이후 판단된 신호만 전진 표본이다
        tick_count=0, cursor={}, last_cand={}, rows=[], equity={}, archive_agg={},
        stats={}, last_tick_at=None, last_status={}, lock_streak=0,
        definition=dict(
            A="현행 GEN3 만기 청산 — 진입 후 최대 120분, 만기 봉 종가(현행 마지막 가용 봉)",
            B="진입 후 분봉 종가 고점 대비 −3% 하락 시 청산, 최대 120분",
            entry="동일 신규 GEN3(UP_MR120) — pos≤0.15 & ret60≤−1.5% & 거래대금60분≥1,000만원, "
                  "종목별 30분 쿨다운, 판단 후 첫 봉 시가 진입, 15분 내 미체결은 no_fill",
            cost_bid="매수 ask·매도 bid(호가 관측) — 미관측이면 0.05% 슬리피지",
            cost_flat="원장과 같은 왕복 0.20%(수수료 0.05%×2 + 슬리피지 0.05%×2)",
            slots=f"동일 초기자본 {INITIAL_CAPITAL}% · {SLOTS}슬롯 · 비복리 · 건당 자본/{SLOTS}",
            excluded="R2·pos 차단 없음(이번 비교 범위 밖)"))
def load_state(state_dir: str, now: int) -> dict:
    p = state_path(state_dir)
    L = load_json(p)
    if not isinstance(L, dict) or not L.get("version"):
        return new_state(now)
    for k, v in new_state(now).items():
        L.setdefault(k, v)
    return L


# ---------------------------------------------------------------- 진입
def resolve_entry(r: dict, con, con_micro, now: int) -> str:
    if r.get("entry_epoch") is not None:
        return "done"
    if r.get("status") == "no_fill":
        return "no_fill"
    target = int(r["entry_target_epoch"])
    end = int(r["decision_epoch"]) + ENTRY_MAX_WAIT_MIN * 60
    row = con.execute("select ts_utc,open from candles_1m where market=? and ts_utc>=? "
                      "order by ts_utc asc limit 1", (r["market"], G.utc_str(target))).fetchone()
    if row:
        ts = G.parse_utc(row[0])
        px = float(row[1])
        if ts <= end and px > 0:
            b = book_at(con_micro, r["market"], ts)
            hs = b["half_spread"] if b else None
            r["entry_epoch"] = ts
            r["entry_ts"] = G.utc_str(ts)
            r["entry_price"] = px
            r["entry_wait_min"] = round((ts - int(r["decision_epoch"])) / 60.0, 1)
            r["entry_half_spread"] = hs
            r["slip_entry_flat"] = SLIP_FLAT
            r["entry_book"] = (dict(ts=b["ts"], spread_bp=b["spread_bp"], half_spread=hs,
                                    bid_size1=b["bid_size1"], bid_size5=b["bid_size5"]) if b else None)
            r["entry_cost_krw"] = ORDER_KRW
            r["units"] = ORDER_KRW / (px * (1.0 + FEE_PER_SIDE) * (1.0 + (hs if hs else SLIP_FLAT)))
            r["status"] = "open"
            r["a"] = dict(st="pending")
            r["b"] = dict(st="open")
            r["scan"] = dict(peak=round(px, 12), peak_ts=None, peak_epoch=None, n_bars=0)
            return "filled"
        r["status"] = "no_fill"
        r["no_fill_reason"] = "entry_window(첫 봉이 판단 후 %d분 초과)" % ENTRY_MAX_WAIT_MIN
        return "no_fill"
    if now > end:
        r["status"] = "no_fill"
        r["no_fill_reason"] = "no_bar_within_window(수집 공백)"
        return "no_fill"
    return "wait"


# ---------------------------------------------------------------- A: 만기 청산
def settle_expiry(r: dict, con, con_micro, now: int) -> list:
    """A(현행 만기) + B(만기 도달 시 시간 청산) 청산. 반환: 새로 확정한 variant 목록."""
    e = int(r["entry_epoch"])
    end = e + MAX_HOLD_MIN * 60
    if now < end + 60:
        return []
    rows = con.execute("select ts_utc,close from candles_1m where market=? and ts_utc>? and ts_utc<=? "
                       "order by ts_utc", (r["market"], G.utc_str(e), G.utc_str(end))).fetchall()
    bars = [(G.parse_utc(x[0]), float(x[1])) for x in rows]
    done = []
    if not bars:
        if now > end + GAP_GRACE_SEC:
            for k in ("a", "b"):
                if (r.get(k) or {}).get("st") in ("pending", "open", "awaiting_fill"):
                    r[k] = dict(st="gap", reason="no_bars", at=G.iso_kst(now))
            r["status"] = "closed"
            return ["gap"]
        return []
    last_ts, last_px = bars[-1]
    exact = next((b for b in bars if b[0] == end), None)
    prod = dict(exit_epoch=last_ts, exit_ts=G.utc_str(last_ts), px=round(last_px, 12),
                offset_min=int((last_ts - e) / 60), basis="prod_last_available")
    ex = dict(st="ok", exit_epoch=exact[0], exit_ts=G.utc_str(exact[0]), px=round(exact[1], 12),
              offset_min=int((exact[0] - e) / 60), gap_min=0) if exact else \
         dict(st="gap", exit_epoch=None, exit_ts=None, px=None, offset_min=None,
              gap_min=int((end - last_ts) / 60.0), note="정확히 +120분 봉 미관측")
    r.setdefault("a", {})
    r["a"].update(prod=prod, exact120=ex, prod_offset_min=prod["offset_min"],
                  early_close=bool(prod["offset_min"] < MAX_HOLD_MIN),
                  exit_epoch=prod["exit_epoch"])          # 슬롯 점유 종료 시각(자본 시뮬)
    # A: 현행 만기 손익(고정 비용)
    r["a"]["pnl_flat"] = round(_pnl_flat(r, prod["px"]), 4)
    # A: 호가 기반은 청산 시점 이후 첫 유효 매수호가로 따로 확정한다
    if r["a"].get("fill") is None:
        r["a"]["st"] = "awaiting_fill"
        r["a"]["decision_epoch"] = last_ts + 60
        r["a"]["fallback_px"] = prod["px"]
        done.append("a_fill")
    # B: 트레일 미발동이면 같은 120분 시계로 시간 청산
    b = r.setdefault("b", {})
    if b.get("st") == "open" and b.get("trigger") is None:
        if ex["st"] == "ok":
            b["time_exit"] = dict(exit_epoch=ex["exit_epoch"], exit_ts=ex["exit_ts"], px=ex["px"],
                                  clock="exact120", gap_min=0)
        else:
            b["time_exit"] = dict(exit_epoch=prod["exit_epoch"], exit_ts=prod["exit_ts"], px=prod["px"],
                                  clock="prod_fallback", gap_min=ex["gap_min"])
        b["pnl_flat"] = round(_pnl_flat(r, b["time_exit"]["px"]), 4)
        b["exit_epoch"] = b["time_exit"]["exit_epoch"]
        b["st"] = "awaiting_fill"
        b["decision_epoch"] = b["time_exit"]["exit_epoch"] + 60
        b["fallback_px"] = b["time_exit"]["px"]
        b["reason"] = "time_120"
        done.append("b_fill")
    return done


def _pnl_flat(r: dict, exit_px: float) -> float:
    """원장과 같은 왕복 0.20% 고정 손익(%)."""
    ep = float(r["entry_price"])
    return (exit_px * (1 - FEE_PER_SIDE) * (1 - SLIP_FLAT)) / \
           (ep * (1 + FEE_PER_SIDE) * (1 + SLIP_FLAT)) * 100.0 - 100.0


def resolve_variant_fill(r: dict, arm: str, con, con_micro, now: int) -> str:
    """A/B 의 호가 기반 청산가·잔량을 판단 이후 첫 유효 호가로 확정한다."""
    d = r.get(arm) or {}
    if d.get("st") != "awaiting_fill":
        return "done"
    dec = int(d.get("decision_epoch") or 0)
    if not dec:
        return "wait"
    sim = sell_sim(con, con_micro, r["market"], float(r["units"]), dec, now)
    if sim["fill_kind"] == "unobserved" and now <= dec + BOOK_WAIT_SEC:
        return "wait"                     # 아직 호가를 기다린다
    fallback = d.get("fallback_px")
    if sim["fill_kind"] == "unobserved":
        # 호가 미관측 → 봉 종가 + 0.05% 슬리피지(원장과 같은 대체)
        px = fallback if fallback and float(fallback) > 0 else None
        if px is None:
            px, _, _ = px_near(con, r["market"], dec)
        if px is None:
            d["st"] = "gap"
            d["fill"] = dict(kind="unobserved_no_price")
            d["pnl_bid"] = None
            r["status"] = _row_status(r)
            return "gap"
        d["fill"] = dict(kind="unobserved_fallback", note=sim.get("note"),
                         fallback_px=round(float(px), 12), basis="bar_close+0.05%")
        d["pnl_bid"] = round((float(px) * (1 - FEE_PER_SIDE) * (1 - SLIP_FLAT)) /
                             (float(r["entry_price"]) * (1 + FEE_PER_SIDE) *
                              (1 + (r.get("entry_half_spread") or SLIP_FLAT))) * 100.0 - 100.0, 4)
        d["st"] = "closed"
        r["status"] = _row_status(r)
        return "closed"
    pnl, rest = fill_pnl(float(r["units"]), ORDER_KRW,
                         (sim.get("avg_px") or 0.0) * sim["filled_units"], sim["filled_units"],
                         fallback)
    d["fill"] = dict(kind=sim["fill_kind"], snap_ts=sim["snap_ts"], delay_sec=sim["delay_sec"],
                     spread_bp=sim["spread_bp"], bid_size1=(sim["book"] or {}).get("bid_size1"),
                     bid_size5=(sim["book"] or {}).get("bid_size5"),
                     avg_px=sim["avg_px"], filled_ratio=sim["filled_ratio"],
                     legs=sim["legs"], partial=sim["partial"], delayed=sim["delayed"],
                     leftover_units=round(rest, 10))
    d["pnl_bid"] = round(pnl, 4) if pnl is not None else None
    d["st"] = "closed"
    r["status"] = _row_status(r)
    return "closed"


def _row_status(r: dict) -> str:
    a, b = (r.get("a") or {}), (r.get("b") or {})
    if a.get("st") in ("closed", "gap") and b.get("st") in ("closed", "gap"):
        return "closed"
    if a.get("st") == "closed":
        return "b_open" if b.get("st") in ("open", "awaiting_fill") else "closed"
    return "open"


# ---------------------------------------------------------------- B: 트레일
def eval_trail(r: dict, con, now: int) -> dict | None:
    """판단 시각까지 **마감·최초 수신**된 봉의 종가로 트레일 발동을 판정한다(미래참조 금지)."""
    e = int(r["entry_epoch"])
    px = float(r["entry_price"])
    up_to = max(e, min(e + MAX_HOLD_MIN * 60, now - 60))
    rows = con.execute("select ts_utc,low,close from candles_1m where market=? and ts_utc>? and ts_utc<=? "
                       "order by ts_utc", (r["market"], G.utc_str(e), G.utc_str(up_to))).fetchall()
    if not rows:
        return None
    ts = np.array([G.parse_utc(x[0]) for x in rows], np.int64)
    lo = np.array([float(x[1]) for x in rows])
    cl = np.array([float(x[2]) for x in rows])
    recv = receipts_for(con, r["market"], int(ts[0]), int(ts[-1]))
    peak, peak_ts, peak_ep = px, None, e
    n_known = 0
    trig = None
    first_low_trig = None
    for k in range(len(ts)):
        t = int(ts[k])
        rv = recv.get(t, -1)
        bar_close = t + 60
        if bar_close > now:
            break                                  # 아직 마감 전
        if rv >= 0 and rv > now:
            continue                               # 가장 최근 수신 전 → 판단 불가
        dec = max(bar_close, rv if rv >= 0 else bar_close)
        if dec > now:
            continue
        n_known += 1
        if cl[k] > peak:
            peak, peak_ts, peak_ep = float(cl[k]), G.utc_str(t), t
        stop = peak * (1.0 - TRAIL_PCT / 100.0)
        # 참고용(p106 과 같은 정의): 장중 저가가 고점 대비 −3%
        if first_low_trig is None and lo[k] <= stop + 1e-12:
            first_low_trig = dict(bar_ts=G.utc_str(t), bar_epoch=t, bar_close=float(cl[k]),
                                  bar_low=float(lo[k]), peak=round(peak, 12), dec=dec)
        if cl[k] <= stop + 1e-12:
            trig = dict(trigger_bar_ts=G.utc_str(t), trigger_bar_epoch=t,
                        trigger_close=round(float(cl[k]), 12),
                        peak=round(peak, 12), peak_ts=peak_ts, peak_epoch=peak_ep,
                        drop_pct=round((float(cl[k]) / peak - 1.0) * 100.0, 4),
                        decision_epoch=int(dec), decision_ts=G.utc_str(int(dec)),
                        receipt_epoch=(rv if rv >= 0 else None),
                        bar_close_epoch=bar_close,
                        observe_lag_sec=int(dec - bar_close))
            break
    r["scan"] = dict(peak=round(peak, 12), peak_ts=peak_ts, peak_epoch=peak_ep, n_bars=n_known,
                     at=G.iso_kst(now))
    if trig is None and first_low_trig is not None:
        r["b_low"] = first_low_trig       # 참고 변형(p106 비교용, 판정 아님)
    return trig


def apply_trail(r: dict, trig: dict, now: int) -> None:
    b = r.setdefault("b", {})
    if b.get("st") != "open" or b.get("trigger"):
        return
    b["trigger"] = trig
    b["reason"] = "trail3"
    b["exit_epoch"] = int(trig["trigger_bar_epoch"])
    b["st"] = "awaiting_fill"
    b["decision_epoch"] = int(trig["decision_epoch"])
    b["fallback_px"] = trig["trigger_close"]
    b["pnl_flat"] = round(_pnl_flat(r, trig["trigger_close"]), 4)


# ---------------------------------------------------------------- 3슬롯 자본
def assign_slots(L: dict, con, now: int) -> None:
    """진입 시각 순서로 3슬롯 배정(미청산 포지션도 슬롯을 점유한다)."""
    pending = [x for x in L["rows"] if x.get("entry_epoch") is not None
               and x.get("cohort") == "forward"
               and not (x.get("slot") or {}).get("done")]
    pending.sort(key=lambda x: (int(x["entry_epoch"]), x["market"]))
    for x in pending:
        t = int(x["entry_epoch"])
        for arm in ("A", "B"):
            busy = 0
            for y in L["rows"]:
                if y.get("cohort") != "forward":
                    continue
                sl = y.get("slot") or {}
                if not sl.get(arm):
                    continue
                ye = int(y["entry_epoch"])
                if ye > t:
                    continue
                yd = (y.get("a") if arm == "A" else y.get("b")) or {}
                end = yd.get("exit_epoch") or (yd.get("time_exit") or {}).get("exit_epoch")
                if end is None or int(end) > t:
                    busy += 1
            x.setdefault("slot", {})
            if busy < SLOTS:
                x["slot"][arm] = busy + 1
            else:
                x["slot"][arm] = None
                x.setdefault("slot_blocked", {})
                x["slot_blocked"][arm] = True
        x["slot"]["done"] = True


def update_equity(L: dict, con, now: int) -> None:
    """3슬롯 자본곡선(평가손익 포함) — A·B 를 각각 별도 자본으로 5분 표본."""
    eq = L.setdefault("equity", {})
    for arm in ("A", "B"):
        curve = eq.setdefault(arm, [])
        if not curve:
            curve.append([int(now), INITIAL_CAPITAL, 0])   # 기준선(초기자본)에서 시작
        cap = INITIAL_CAPITAL / SLOTS
        tot = 0.0
        open_n = 0
        for r in L["rows"]:
            if r.get("cohort") != "forward":
                continue
            sl = r.get("slot") or {}
            if not sl.get(arm):
                continue
            d = (r.get("a") if arm == "A" else r.get("b")) or {}
            pnl = d.get("pnl_flat")
            end = d.get("exit_epoch")
            if end is not None and int(end) <= int(now):
                # 점유 종료 — 확정 손익(없으면 결손으로 0)
                if pnl is not None:
                    tot += float(pnl)
                continue
            open_n += 1
            last = latest_bar(con, r["market"])
            if last and r.get("entry_price"):
                unreal = (last[1] * (1 - FEE_PER_SIDE) * (1 - SLIP_FLAT)) / \
                         (float(r["entry_price"]) * (1 + FEE_PER_SIDE) * (1 + SLIP_FLAT)) * 100.0 - 100.0
                tot += unreal
        equity = INITIAL_CAPITAL + cap * tot / 100.0
        if not curve or int(curve[-1][0]) < int(now):
            curve.append([int(now), round(equity, 5), open_n])
        else:
            curve[-1] = [int(now), round(equity, 5), open_n]
        if len(curve) > 6000:                       # 5분×6000 ≈ 20일
            eq[arm] = curve[-5000:]


def mdd_of(curve: list) -> dict:
    if not curve:
        return dict(mtm_equity_mdd_pct=None, final_equity=None, return_pct=None,
                    max_open=0, samples=0)
    peak = -1e18
    mdd = 0.0
    for t, e, _n in curve:
        if e > peak:
            peak = e
        if peak > 0:
            dd = (peak - e) / peak * 100.0
            if dd > mdd:
                mdd = dd
    return dict(mtm_equity_mdd_pct=round(mdd, 3), final_equity=round(curve[-1][1], 3),
                return_pct=round(curve[-1][1] / INITIAL_CAPITAL * 100.0 - 100.0, 3),
                max_open=int(max((c[2] for c in curve), default=0)), samples=len(curve))


# ---------------------------------------------------------------- 원장 대조
LEDGER_TOL_SEC = 60
LEDGER_MATCH_SEC = 300      # 원장 진입은 봉 수신 뒤 확정 → 우리보다 1~3분 늦다(실측 120초)


def ledger_index() -> dict:
    """GEN3 원장(청산 완료)을 (종목, 진입 epoch) 로 색인한다 — 읽기 전용 대조용."""
    led = load_json(GEN3_LEDGER) or {}
    idx = {}
    for x in (led.get("closed") or []):
        if not x.get("entry_ts_epoch") or x.get("pnl_pct") is None:
            continue
        idx[(x.get("symbol"), int(x["entry_ts_epoch"]))] = dict(
            ledger_id=x.get("id"), pnl_pct=round(float(x["pnl_pct"]), 4),
            exit_ts=x.get("exit_ts"), exit_price=x.get("exit_price"),
            hold_sec=x.get("hold_sec"), exit_reason=x.get("exit_reason"))
    return idx


def annotate_ledger(L: dict, idx: dict, con=None) -> int:
    """우리 진입과 같은 원장 거래를 붙인다(±300초, 같은 종목).

    원장 진입은 봉을 **받은 뒤** 확정되므로 우리(첫 봉 시가)보다 1~3분 늦다. 손익 계산은 바꾸지 않고,
    만기 청산가가 그 시각 1분봉 종가와 같은지(`exit_price_ok`)를 확인해 만기 규칙 재현성을 잰다.
    """
    n = 0
    by = {}
    for (sym, ep), hit in idx.items():
        by.setdefault(sym, []).append((int(ep), hit))
    for r in L.get("rows") or []:
        if r.get("entry_epoch") is None:
            continue
        a = r.get("a")
        if not isinstance(a, dict) or a.get("ledger"):
            continue
        best = None
        for ep, hit in by.get(r["market"], []):
            gap = int(r["entry_epoch"]) - int(ep)
            if abs(gap) > LEDGER_MATCH_SEC:
                continue
            if best is None or abs(gap) < abs(best[1]):
                best = (hit, gap)
        if not best:
            continue
        hit, gap = best
        h = dict(hit)
        h["entry_gap_sec"] = gap
        if con is not None and h.get("exit_ts"):
            try:
                # 원장 exit_ts 는 KST 문자열, 1분봉은 UTC 문자열 — 9시간 돌려 같은 봉을 본다
                bar_utc = G.utc_str(G.parse_utc(h["exit_ts"]) - G.KST_OFF)
                row = con.execute("select close from candles_1m where market=? and ts_utc=?",
                                  (r["market"], bar_utc)).fetchone()
                h["exit_price_ok"] = bool(row and h.get("exit_price") and
                                          abs(float(row[0]) - float(h["exit_price"])) <= 1e-9)
            except sqlite3.Error:
                h["exit_price_ok"] = None
        a["ledger"] = h
        n += 1
    return n


# ---------------------------------------------------------------- 집계
def _day_block_ci(vals: list, days: list, n_boot: int = 3000, seed: int = 20261128):
    if not vals or len(set(days)) < 2:
        return None
    rng = np.random.default_rng(seed)
    keys = sorted(set(days))
    by = {k: [] for k in keys}
    for v, d in zip(vals, days):
        by[d].append(v)
    out = []
    for _ in range(n_boot):
        pick = rng.choice(len(keys), size=len(keys), replace=True)
        s = [x for j in pick for x in by[keys[j]]]
        if s:
            out.append(float(np.mean(s)))
    if not out:
        return None
    return [round(float(np.percentile(out, 2.5)), 4), round(float(np.percentile(out, 97.5)), 4)]


def _agg(vals: list, days: list | None = None) -> dict:
    if not vals:
        return dict(n=0, mean=None, median=None, win_rate=None, sum=None, pf=None,
                    best=None, worst=None, ci95=None, days=0)
    a = np.array(vals, float)
    pos = float(a[a > 0].sum())
    neg = float(a[a < 0].sum())
    return dict(n=len(a), mean=round(float(a.mean()), 4), median=round(float(np.median(a)), 4),
                win_rate=round(float((a > 0).mean()) * 100.0, 2), sum=round(float(a.sum()), 4),
                pf=(round(pos / abs(neg), 3) if neg < 0 else None),
                best=round(float(a.max()), 4), worst=round(float(a.min()), 4),
                ci95=(_day_block_ci(vals, days) if days else None),
                days=(len(set(days)) if days else 0))


def _ex_top(vals: list, k: int) -> float | None:
    if len(vals) <= k:
        return None
    a = sorted(vals)
    return round(float(np.mean(a[:-k])), 4)


def compute_stats(L: dict) -> dict:
    rows = L.get("rows") or []
    fwd = [r for r in rows if r.get("cohort") == "forward"]
    pre = [r for r in rows if r.get("cohort") == "pre_registration"]
    closed = [r for r in fwd if (r.get("a") or {}).get("st") in ("closed", "gap")
              or (r.get("b") or {}).get("st") in ("closed", "gap")]
    paired = [r for r in fwd
              if (r.get("a") or {}).get("pnl_bid") is not None
              and (r.get("b") or {}).get("pnl_bid") is not None]
    days_p = [G.kst_day(int(r["entry_epoch"])) for r in paired]
    dvals = [r["b"]["pnl_bid"] - r["a"]["pnl_bid"] for r in paired]
    dflat = [r["b"]["pnl_flat"] - r["a"]["pnl_flat"] for r in paired
             if r["b"].get("pnl_flat") is not None and r["a"].get("pnl_flat") is not None]
    avals = [r["a"]["pnl_bid"] for r in paired]
    bvals = [r["b"]["pnl_bid"] for r in paired]

    saved = deepened = kept = cut = 0.0
    n_saved = n_cut = n_deep = n_kept = 0
    for r in paired:
        A, B = r["a"]["pnl_bid"], r["b"]["pnl_bid"]
        if A < 0:
            if B > A:
                saved += B - A
                n_saved += 1
            elif B < A:
                deepened += B - A
                n_deep += 1
        else:
            if B > A:
                kept += B - A
                n_kept += 1
            elif B < A:
                cut += A - B
                n_cut += 1

    big = [r for r in paired if r["a"]["pnl_bid"] <= -3.0]
    arms = dict(
        A=dict(_agg(avals, days_p), flat=_agg([r["a"]["pnl_flat"] for r in paired
                                               if r["a"].get("pnl_flat") is not None], days_p)),
        B=dict(_agg(bvals, days_p), flat=_agg([r["b"]["pnl_flat"] for r in paired
                                               if r["b"].get("pnl_flat") is not None], days_p)))
    trail_rows = [r for r in fwd if (r.get("b") or {}).get("trigger")]
    book = dict(
        n_trail=len(trail_rows),
        best=sum(1 for r in trail_rows if (r["b"].get("fill") or {}).get("kind") == "best"),
        walk5=sum(1 for r in trail_rows if (r["b"].get("fill") or {}).get("kind") == "walk5"),
        partial=sum(1 for r in trail_rows if (r["b"].get("fill") or {}).get("partial")),
        size_unobserved=sum(1 for r in trail_rows
                            if (r["b"].get("fill") or {}).get("kind") == "size_unobserved"),
        unobserved=sum(1 for r in trail_rows if (r["b"].get("fill") or {}).get("kind") == "unobserved_fallback"),
        delayed=sum(1 for r in trail_rows if (r["b"].get("fill") or {}).get("delayed")),
        delay_median=(float(np.median([(r["b"].get("fill") or {}).get("delay_sec") or 0
                                       for r in trail_rows])) if trail_rows else None))
    exp_rows = [r for r in fwd if (r.get("a") or {}).get("prod")]
    early = [r for r in exp_rows if r["a"]["prod"]["offset_min"] < MAX_HOLD_MIN]
    exact_ok = [r for r in exp_rows if (r["a"].get("exact120") or {}).get("st") == "ok"]
    exact_gap = [r for r in exp_rows if (r["a"].get("exact120") or {}).get("st") == "gap"]
    d_prod_exact = []
    for r in exact_ok:
        if r["a"].get("pnl_flat") is not None and r["a"]["exact120"].get("px"):
            d_prod_exact.append(round(_pnl_flat(r, r["a"]["exact120"]["px"]) - r["a"]["pnl_flat"], 4))
    expiry = dict(n=len(exp_rows), early_105_119=len(early),
                  early_share=(round(len(early) / len(exp_rows) * 100.0, 2) if exp_rows else None),
                  offset_median=(float(np.median([r["a"]["prod"]["offset_min"] for r in exp_rows]))
                                 if exp_rows else None),
                  exact120_ok=len(exact_ok), exact120_gap=len(exact_gap),
                  exact_gap_median_min=(float(np.median([r["a"]["exact120"]["gap_min"] for r in exact_gap]))
                                        if exact_gap else None),
                  prod_vs_exact120_flat_mean=(round(float(np.mean(d_prod_exact)), 4) if d_prod_exact else None),
                  b_time_clock=dict(
                      exact120=sum(1 for r in fwd if ((r.get("b") or {}).get("time_exit") or {}).get("clock") == "exact120"),
                      prod_fallback=sum(1 for r in fwd
                                        if ((r.get("b") or {}).get("time_exit") or {}).get("clock") == "prod_fallback")),
                  note=("현행 만기는 정산 회차의 **마지막 가용 봉**을 쓴다 — 수집 공백 때 105~119분에서 끊긴다. "
                        "정확히 +120분 봉이 없으면 exact120 은 gap 으로 남기고 대체하지 않는다."))
    mtm = {arm: mdd_of((L.get("equity") or {}).get(arm) or []) for arm in ("A", "B")}
    st = dict(
        counts=dict(rows=len(rows), forward=len(fwd), pre_reg=len(pre),
                    closed=len(closed), paired=len(paired),
                    no_fill=sum(1 for r in fwd if r.get("status") == "no_fill"),
                    open=sum(1 for r in fwd if r.get("status") in ("open", "b_open")),
                    trail=len(trail_rows),
                    a_gap=sum(1 for r in fwd if (r.get("a") or {}).get("st") == "gap"),
                    b_gap=sum(1 for r in fwd if (r.get("b") or {}).get("st") == "gap")),
        arms=arms,
        paired=dict(_agg(dvals, days_p), mean_A=round(float(np.mean(avals)), 4) if avals else None,
                    mean_B=round(float(np.mean(bvals)), 4) if bvals else None,
                    better_share=round(float(np.mean([1.0 if d > 0 else 0.0 for d in dvals])) * 100.0, 2)
                    if dvals else None,
                    flat=dict(_agg(dflat, days_p))),
        avoided_missed=dict(saved_loss_pct=round(saved, 4), n_saved=n_saved,
                            cut_gain_pct=round(cut, 4), n_cut_gain=n_cut,
                            deepened_loss_pct=round(deepened, 4), n_deepened=n_deep,
                            kept_gain_pct=round(kept, 4), n_kept_gain=n_kept,
                            net_pct=round(saved - cut + deepened + kept, 4)),
        big_loss=dict(thr_pct=-3.0, n_A=len(big), sum_A_pct=round(sum(r["a"]["pnl_bid"] for r in big), 4),
                      n_B_saved=sum(1 for r in big if r["b"]["pnl_bid"] > r["a"]["pnl_bid"]),
                      sum_B_pct=round(sum(r["b"]["pnl_bid"] for r in big), 4)),
        top_excluded={str(k): dict(mean_delta=_ex_top(dvals, k),
                                   mean_A=_ex_top(avals, k), mean_B=_ex_top(bvals, k))
                      for k in (1, 3, 5)},
        book=book, expiry=expiry, mtm=mtm,
        ledger_check=_ledger_check(fwd),
        days=sorted(set(days_p)),
        by_day=[dict(day=d,
                     n=sum(1 for r, dd in zip(paired, days_p) if dd == d),
                     mean_A=round(float(np.mean([r["a"]["pnl_bid"] for r, dd in zip(paired, days_p) if dd == d])), 4),
                     mean_B=round(float(np.mean([r["b"]["pnl_bid"] for r, dd in zip(paired, days_p) if dd == d])), 4),
                     delta=round(float(np.mean([r["b"]["pnl_bid"] - r["a"]["pnl_bid"]
                                                for r, dd in zip(paired, days_p) if dd == d])), 4))
                for d in sorted(set(days_p))],
    )
    st["maturity"] = maturity(st)
    st["tier"] = ("판정 검토 가능" if st["maturity"]["verdict_ready"] else TIER)
    return st


def _ledger_check(fwd: list) -> dict:
    """우리 A(현행 만기 재현)와 원장 실측의 일치도 + 원장 만기 offset 분포."""
    m = [r for r in fwd if (r.get("a") or {}).get("ledger") and (r["a"].get("pnl_flat") is not None)]
    if not m:
        return dict(n=0, note="대조 가능한 원장 거래 없음(신규 진입이 원장에 아직 없거나 회전으로 소실)")
    diffs = [r["a"]["pnl_flat"] - r["a"]["ledger"]["pnl_pct"] for r in m]
    holds = [r["a"]["ledger"].get("hold_sec") or 0 for r in m]
    early = [h for h in holds if 0 < h < MAX_HOLD_MIN * 60]
    gaps = [abs(r["a"]["ledger"].get("entry_gap_sec") or 0) for r in m]
    pxok = [1 for r in m if r["a"]["ledger"].get("exit_price_ok")]
    return dict(n=len(m), n_within_0_05=sum(1 for d in diffs if abs(d) <= 0.05),
                mean_diff=round(float(np.mean(diffs)), 4),
                mean_abs_diff=round(float(np.mean([abs(d) for d in diffs])), 4),
                entry_gap_median_sec=(float(np.median(gaps)) if gaps else None),
                n_exit_price_ok=len(pxok),
                exit_price_ok_share=(round(len(pxok) / len(m) * 100.0, 2) if m else None),
                ledger_hold_median_min=(float(np.median(holds)) / 60.0 if holds else None),
                ledger_early_close=len(early),
                ledger_early_close_share=(round(len(early) / len(holds) * 100.0, 2) if holds else None),
                note=("원장 보유 초가 7,200초 미만이면 현행 만기가 +120분 봉을 못 잡고 더 이른 봉에서 끊긴 것이다"
                      "(p106 이 105~120분으로 지적한 결함). exit_price_ok 는 원장 청산가가 그 시각 1분봉 종가와"
                      " 같은지(만기 규칙 재현)다."))


def maturity(st: dict) -> dict:
    n = (st.get("counts") or {}).get("paired") or 0
    days = len(st.get("days") or [])
    p = st.get("paired") or {}
    ci = (p.get("ci95") or [None])[0]
    am = st.get("avoided_missed") or {}
    top = st.get("top_excluded") or {}
    book = st.get("book") or {}
    c1 = n >= VERIFY_PLAN["min_matured_entries"]
    c2 = days >= VERIFY_PLAN["min_time_blocks"]
    c3 = bool(ci is not None and ci > 0)
    c4 = bool((am.get("saved_loss_pct") or 0) > (am.get("cut_gain_pct") or 0))
    c5 = all(((top.get(k) or {}).get("mean_delta") or -1) > 0 for k in ("1", "3", "5"))
    bad = (book.get("unobserved") or 0) + (book.get("partial") or 0) + (book.get("delayed") or 0)
    c6 = bool((book.get("n_trail") or 0) > 0 and bad / max(1, book["n_trail"]) < 0.5)
    crit = [dict(k=VERIFY_PLAN["criteria"][0], ok=c1, value=n, need=VERIFY_PLAN["min_matured_entries"]),
            dict(k=VERIFY_PLAN["criteria"][1], ok=c2, value=days, need=VERIFY_PLAN["min_time_blocks"]),
            dict(k=VERIFY_PLAN["criteria"][2], ok=c3, value=ci),
            dict(k=VERIFY_PLAN["criteria"][3], ok=c4,
                 value=dict(saved=am.get("saved_loss_pct"), cut=am.get("cut_gain_pct"))),
            dict(k=VERIFY_PLAN["criteria"][4], ok=c5,
                 value={k: (top.get(k) or {}).get("mean_delta") for k in ("1", "3", "5")}),
            dict(k=VERIFY_PLAN["criteria"][5], ok=c6,
                 value=dict(bad=bad, n_trail=book.get("n_trail")))]
    return dict(criteria=crit, verdict_ready=all(c["ok"] for c in crit),
                progress_check_days=VERIFY_PLAN["progress_check_days"],
                hold_rule=VERIFY_PLAN["hold_rule"], data_rule=VERIFY_PLAN["data_rule"])


# ---------------------------------------------------------------- tick
def tick(state_dir: str, asof=None, max_markets=None) -> dict:
    t0 = time.monotonic()
    os.makedirs(state_dir, exist_ok=True)
    now = int(asof) if asof else now_s()
    L = load_state(state_dir, now)
    L["tick_count"] = int(L.get("tick_count") or 0) + 1
    res = dict(status="ok", markets=0, new=0, filled=0, no_fill=0, trail=0,
               a_closed=0, b_closed=0, sec=0.0)
    con = con_micro = None
    try:
        con = pick_conn()
        try:
            con_micro = _connect(MICRO_DB) if os.path.exists(MICRO_DB) else None
        except sqlite3.Error:
            con_micro = None
        markets = markets_of(con)
        if max_markets:
            markets = markets[:int(max_markets)]
        res["markets"] = len(markets)
        forward_ep = int(L.get("forward_epoch") or now)
        cursor = L.get("cursor") or {}
        last_cand = L.get("last_cand") or {}
        new_rows = []
        for m in markets:
            lb = latest_bar(con, m)
            if not lb:
                continue
            last_ep = min(lb[0], now - 60)
            prev = cursor.get(m)
            prev_ep = G.parse_utc(prev) if prev else 0
            if last_ep <= prev_ep:
                continue
            eval_from = prev_ep if prev_ep else now - 900
            win_lo = max(G.kst_midnight(last_ep), min(eval_from, last_ep) - 62 * 60)
            bars = load_market(con, m, win_lo, last_ep)
            cursor[m] = G.utc_str(last_ep)
            if not bars or len(bars["ts"]) < 62:
                continue
            ts = bars["ts"]
            day0 = G.kst_midnight(int(ts[-1]))
            dhi, dlo = day_agg_before(con, m, day0, int(ts[0])) if int(ts[0]) > day0 else (None, None)
            recv = receipts_for(con, m, int(ts[0]), int(ts[-1]))
            for i in np.flatnonzero(ts > eval_from):
                i = int(i)
                bar_ep = int(ts[i])
                if bar_ep < now - 26 * 3600:
                    continue
                f = gen3_features_win(ts, bars["high"], bars["low"], bars["close"], bars["vol"],
                                      i, dhi, dlo)
                if f is None:
                    continue
                last = int(last_cand.get(m) or -10 ** 12)
                if bar_ep - last < GEN3_COOLDOWN_SEC:
                    continue
                last_cand[m] = bar_ep
                rv = recv.get(bar_ep, -1)
                bar_close = bar_ep + 60
                recv_ep = rv if rv >= 0 else None
                dec = max(bar_close, recv_ep if recv_ep is not None else bar_close)
                if dec > now:
                    continue
                new_rows.append(dict(
                    id="G3T3-%s-%d" % (m, bar_ep), market=m,
                    cohort=("forward" if dec >= forward_ep else "pre_registration"),
                    signal_epoch=bar_ep, signal_ts=G.utc_str(bar_ep), bar_close_epoch=bar_close,
                    receipt_epoch=recv_ep, receipt_ts=(G.utc_str(recv_ep) if recv_ep else None),
                    decision_epoch=int(dec), decision_ts=G.utc_str(int(dec)),
                    decision_basis=("received_bar" if recv_ep is not None else "bar_close"),
                    observe_lag_sec=int(dec - bar_close),
                    signal_close=round(float(bars["close"][i]), 12),
                    pos=round(f["intraday_pos"], 4), ret60=round(f["ret_60m_pct"], 3),
                    to60=round(f["turnover_60m_krw"], 0),
                    day_high=round(f["day_high"], 12), day_low=round(f["day_low"], 12),
                    day_range_pct=(round(f["day_range_pct"], 3) if f["day_range_pct"] is not None else None),
                    status="awaiting_fill",
                    entry_target_epoch=max(G.ceil_minute(int(dec)), int(dec)),
                    entry_epoch=None, entry_ts=None, entry_price=None, units=None,
                    slot={}, slot_blocked={}, a=None, b=None, scan=None,
                ))
        L["rows"].extend(new_rows)
        L["cursor"] = cursor
        L["last_cand"] = last_cand
        res["new"] = len(new_rows)

        # 1) 진입 체결
        for r in sorted([x for x in L["rows"] if x.get("status") == "awaiting_fill"],
                        key=lambda x: (int(x.get("entry_target_epoch") or 0), x["market"])):
            s = resolve_entry(r, con, con_micro, now)
            if s == "filled":
                res["filled"] += 1
            elif s == "no_fill":
                res["no_fill"] += 1
        assign_slots(L, con, now)

        # 2) 트레일 판정(B) — 열린 행만
        for r in L["rows"]:
            if r.get("entry_epoch") is None:
                continue
            b = r.get("b") or {}
            if b.get("st") == "open" and not b.get("trigger"):
                trig = eval_trail(r, con, now)
                if trig:
                    apply_trail(r, trig, now)
                    res["trail"] += 1

        # 3) 만기 청산(A) + 시간 청산(B)
        for r in L["rows"]:
            if r.get("entry_epoch") is None:
                continue
            if (r.get("a") or {}).get("st") == "pending" or \
               ((r.get("b") or {}).get("st") == "open" and not (r.get("b") or {}).get("trigger")):
                done = settle_expiry(r, con, con_micro, now)
                if done:
                    res["a_closed"] += 1

        # 4) 호가 기반 청산가 확정(대기 중인 variant)
        for r in L["rows"]:
            if r.get("entry_epoch") is None:
                continue
            for arm in ("a", "b"):
                if (r.get(arm) or {}).get("st") == "awaiting_fill":
                    resolve_variant_fill(r, arm, con, con_micro, now)

        # 5) 3슬롯 자본곡선(평가손익 포함) + 원장 대조
        annotate_ledger(L, ledger_index(), con)
        update_equity(L, con, now)

        L["stats"] = compute_stats(L)
        st = L["stats"]
        L["lock_streak"] = 0
        res.update(forward=st["counts"]["forward"], paired=st["counts"]["paired"],
                   trail_total=st["counts"]["trail"],
                   delta=(st.get("paired") or {}).get("mean"),
                   sec=round(time.monotonic() - t0, 2))
        L["last_tick_at"] = G.iso_kst(now)
        L["last_status"] = res
        pend = os.path.join(state_dir, "verdict_pending.json")
        if st["maturity"]["verdict_ready"] and not L.get("verdict_notified") and not os.path.exists(pend):
            save_json(pend, dict(at=G.iso_kst(now), rule_id=RULE_ID,
                                 maturity=st["maturity"], paired=st["paired"],
                                 note="전진 표본이 판정 최소선에 도달 — 검토 1회. 검토 뒤 이 파일을 지우면 다시 quiet."))
            L["verdict_notified"] = True
            res["verdict_due"] = True
        _compact(state_dir, L, now)
        save_json(state_path(state_dir), L)
        log_line(state_dir,
                 "%s status=ok mkt=%d new=%d fill=%d nofill=%d trail=%d pair=%d "
                 "dA=%.3f dB=%.3f d=%.3f sec=%.2f"
                 % (G.iso_kst(now), res["markets"], res["new"], res["filled"], res["no_fill"],
                    res["trail"], res["paired"],
                    ((st.get("arms") or {}).get("A") or {}).get("mean") or 0.0,
                    ((st.get("arms") or {}).get("B") or {}).get("mean") or 0.0,
                    res["delta"] or 0.0, res["sec"]))
    except sqlite3.OperationalError as exc:
        res["status"] = "skipped_lock"
        res["note"] = str(exc)[:160]
        res["sec"] = round(time.monotonic() - t0, 2)
        L["lock_streak"] = int(L.get("lock_streak") or 0) + 1
        res["lock_streak"] = L["lock_streak"]
        L["last_status"] = res
        log_line(state_dir, "%s status=skipped_lock streak=%d %s"
                 % (G.iso_kst(now), L["lock_streak"], res["note"]))
        try:
            save_json(state_path(state_dir), L)
        except OSError:
            pass
    except Exception as exc:
        res["status"] = "error"
        res["error"] = "%s: %s" % (type(exc).__name__, exc)[:400]
        res["sec"] = round(time.monotonic() - t0, 2)
        L["last_status"] = res
        log_line(state_dir, "%s status=error %s" % (G.iso_kst(now), res["error"]))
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


def _compact(state_dir: str, L: dict, now: int) -> None:
    """오래된 행을 일별 집계로 접는다(원시 행은 jsonl)."""
    cut = G.kst_midnight(now) - (KEEP_DAYS - 1) * 86400
    keep, old = [], []
    for r in L.get("rows") or []:
        e = r.get("entry_epoch")
        if e is not None and int(e) < cut:
            old.append(r)
        else:
            keep.append(r)
    if not old:
        return
    agg = L.setdefault("archive_agg", {})
    for r in old:
        d = G.kst_day(int(r["entry_epoch"]))
        a = agg.setdefault(d, dict(n=0, a_sum=0.0, b_sum=0.0, d_sum=0.0, a_n=0, b_n=0))
        a["n"] += 1
        if (r.get("a") or {}).get("pnl_bid") is not None and (r.get("b") or {}).get("pnl_bid") is not None:
            a["a_sum"] += r["a"]["pnl_bid"]
            a["b_sum"] += r["b"]["pnl_bid"]
            a["d_sum"] += r["b"]["pnl_bid"] - r["a"]["pnl_bid"]
            a["a_n"] += 1
            a["b_n"] += 1
    try:
        p = os.path.join(state_dir, "rows_archive.jsonl")
        with open(p, "a", encoding="utf-8") as fh:
            for r in old:
                fh.write(json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n")
    except OSError:
        pass
    L["rows"] = keep
    eq = L.get("equity") or {}
    for arm in ("A", "B"):
        c = eq.get(arm) or []
        eq[arm] = [x for x in c if int(x[0]) >= cut] or c[-1:]
    L["equity"] = eq


# ---------------------------------------------------------------- 과거 참고(replay)
def replay(state_dir: str, day_from: str, day_to: str, source: str = "ledger") -> dict:
    """GEN3 원장의 **이미 청산된** 진입으로 A/B 를 다시 계산하는 참고 실행(판정 아님).

    B_low_flat = p106 과 같은 정의(장중 저가 −3% 트리거·정지가 체결·왕복 0.20% 고정)
      → p106 의 `X3_TR3` 수치와 대조해 이 실행기의 재현성을 확인한다.
    B_close_flat = 이 Shadow 의 규칙(종가 고점 대비 −3%·종가 체결·0.20% 고정)
    B_close_bid  = 이 Shadow 의 규칙 + 호가 기반(11-27 20:47 이후 진입만)
    """
    con = pick_conn()
    con_micro = _connect(MICRO_DB) if os.path.exists(MICRO_DB) else None
    try:
        led = load_json(GEN3_LEDGER) or {}
        rows = [x for x in (led.get("closed") or [])
                if x.get("entry_ts") and x.get("entry_price") and x.get("pnl_pct") is not None]
        sel = [x for x in rows if day_from <= (x["entry_ts"][:10]) <= day_to]
        out_rows = []
        for x in sel:
            m = x.get("symbol") or ""
            e = int(x["entry_ts_epoch"])
            ep = float(x["entry_price"])
            end = e + MAX_HOLD_MIN * 60
            bars = con.execute("select ts_utc,open,low,close from candles_1m where market=? "
                               "and ts_utc>? and ts_utc<=? order by ts_utc",
                               (m, G.utc_str(e), G.utc_str(end))).fetchall()
            if not bars:
                continue
            ts = np.array([G.parse_utc(b[0]) for b in bars], np.int64)
            op = np.array([float(b[1]) for b in bars])
            lo = np.array([float(b[2]) for b in bars])
            cl = np.array([float(b[3]) for b in bars])
            last = dict(ts=int(ts[-1]), px=float(cl[-1]))
            # B(low): p106 정의
            peak = ep
            b_low = None
            for k in range(len(ts)):
                stop = peak * (1 - TRAIL_PCT / 100.0)
                if lo[k] <= stop:
                    fill = float(op[k]) if op[k] < stop else stop
                    b_low = dict(k=k, ts=int(ts[k]), px=fill)
                    break
                if cl[k] > peak:
                    peak = float(cl[k])
            # B(close): 이 Shadow 정의
            peak = ep
            b_close = None
            peak_ts = None
            for k in range(len(ts)):
                if cl[k] > peak:
                    peak, peak_ts = float(cl[k]), int(ts[k])
                if cl[k] <= peak * (1 - TRAIL_PCT / 100.0) + 1e-12:
                    b_close = dict(k=k, ts=int(ts[k]), px=float(cl[k]), peak=peak, peak_ts=peak_ts)
                    break
            def flat(px):
                return round(_pnl_flat(dict(entry_price=ep), px), 4)
            a_px = last["px"]
            out_rows.append(dict(
                id=x.get("id"), market=m, entry_ts=x["entry_ts"], entry_epoch=e, entry_price=ep,
                a_actual=round(float(x["pnl_pct"]), 4), a_last=flat(a_px),
                a_offset_min=int((last["ts"] - e) / 60),
                b_low_flat=(flat(b_low["px"]) if b_low else None),
                b_low_k=(b_low["k"] if b_low else None),
                b_close_flat=(flat(b_close["px"]) if b_close else None),
                b_close_k=(b_close["k"] if b_close else None),
                b_close_px=(b_close["px"] if b_close else None),
            ))
        # 호가 기반은 최근(마이크로 개시 이후) 진입만
        for o in out_rows:
            if o["entry_epoch"] < 1795780020:       # 11-27 20:47 KST
                continue
            if o["b_close_k"] is None:
                continue
            x = next((y for y in sel if y.get("id") == o["id"]), None)
            if not x:
                continue
            dec = int(o["entry_epoch"] + (o["b_close_k"] + 1) * 60)
            units = ORDER_KRW / (float(o["entry_price"]) * (1 + FEE_PER_SIDE) * (1 + SLIP_FLAT))
            sim = sell_sim(con, con_micro, o["market"], units, dec, now_s())
            if sim["fill_kind"] == "unobserved":
                o["b_close_bid"] = None
                o["b_fill_kind"] = "unobserved"
            else:
                pnl, rest = fill_pnl(units, ORDER_KRW, (sim["avg_px"] or 0) * sim["filled_units"],
                                     sim["filled_units"], o["b_close_px"])
                o["b_close_bid"] = round(pnl, 4) if pnl is not None else None
                o["b_fill_kind"] = sim["fill_kind"]
        def agg(key):
            vals = [o[key] for o in out_rows if o.get(key) is not None]
            days = [o["entry_ts"][:10] for o in out_rows if o.get(key) is not None]
            return _agg(vals, days)
        trig_low = [o for o in out_rows if o["b_low_flat"] is not None]
        trig_close = [o for o in out_rows if o["b_close_flat"] is not None]
        res = dict(
            as_of=G.iso_kst(now_s()), source=source, window=[day_from, day_to],
            n=len(out_rows), base=agg("a_actual"),
            b_low_flat=dict(agg("b_low_flat"), n_triggered=len(trig_low),
                            delta_mean=(round(float(np.mean([o["b_low_flat"] - o["a_actual"]
                                                             for o in trig_low])), 4) if trig_low else None),
                            delta_sum=(round(float(np.sum([o["b_low_flat"] - o["a_actual"]
                                                           for o in trig_low])), 4) if trig_low else None)),
            b_close_flat=dict(agg("b_close_flat"), n_triggered=len(trig_close),
                              delta_mean=(round(float(np.mean([o["b_close_flat"] - o["a_actual"]
                                                               for o in trig_close])), 4) if trig_close else None),
                              delta_sum=(round(float(np.sum([o["b_close_flat"] - o["a_actual"]
                                                             for o in trig_close])), 4) if trig_close else None)),
            b_close_bid=agg("b_close_bid"),
            rows=out_rows,
            note=("판정 표본 아님 — GEN3 원장의 기존 청산 진입을 같은 A/B 규칙으로 다시 계산한 참고값. "
                  "원장 진입가·진입시각을 그대로 썼고, 판단시각은 봉 마감으로 두었다(수신 시각 미사용)."),
            p106_ref=dict(X3_TR3_today=dict(n=85, n_triggered=26, net_delta_pct=78.277,
                                            saved_pct=83.531, give_up_pct=5.254, ex_top1=40.66, ex_top3=24.46),
                          X3_TR3_hist=dict(n=406, n_triggered=122, net_delta_pct=52.988,
                                           saved_pct=171.099, give_up_pct=118.111, ex_top1=38.614, ex_top3=12.99)))
        os.makedirs(state_dir, exist_ok=True)
        p = os.path.join(state_dir, "retro_probe.json")
        doc = load_json(p) or {}
        win = doc.setdefault("windows", {})
        win["%s..%s" % (day_from, day_to)] = res
        doc["as_of"] = G.iso_kst(now_s())
        doc["note"] = ("판정 표본 아님 — GEN3 원장의 기존 청산 진입을 같은 A/B 규칙으로 다시 계산한 참고값.")
        save_json(p, doc)
        return res
    finally:
        for c in (con, con_micro):
            try:
                if c is not None:
                    c.close()
            except Exception:
                pass


# ---------------------------------------------------------------- summary
def build_summary(L: dict) -> dict:
    return dict(
        as_of=L.get("last_tick_at") or G.iso_kst(),
        rule_id=RULE_ID, version=VERSION, tier=(L.get("stats") or {}).get("tier") or TIER,
        definition=L.get("definition"),
        forward_epoch=L.get("forward_epoch"),
        forward_epoch_kst=(G.iso_kst(int(L["forward_epoch"])) if L.get("forward_epoch") else None),
        counts=(L.get("stats") or {}).get("counts"),
        population=dict(paired=(L.get("stats") or {}).get("counts", {}).get("paired"),
                        days=(L.get("stats") or {}).get("days")),
        arms=(L.get("stats") or {}).get("arms"),
        paired=(L.get("stats") or {}).get("paired"),
        avoided_missed=(L.get("stats") or {}).get("avoided_missed"),
        big_loss=(L.get("stats") or {}).get("big_loss"),
        top_excluded=(L.get("stats") or {}).get("top_excluded"),
        book=(L.get("stats") or {}).get("book"),
        expiry=(L.get("stats") or {}).get("expiry"),
        mtm=(L.get("stats") or {}).get("mtm"),
        ledger_check=(L.get("stats") or {}).get("ledger_check"),
        by_day=(L.get("stats") or {}).get("by_day"),
        maturity=(L.get("stats") or {}).get("maturity"),
        verify_plan=VERIFY_PLAN,
        last_status=L.get("last_status"),
    )


def summary(state_dir: str) -> dict:
    now = now_s()
    L = load_state(state_dir, now)
    d = build_summary(L)
    retro = load_json(os.path.join(state_dir, "retro_probe.json"))
    if retro:
        d["retro_probe"] = {k: v for k, v in retro.items() if k != "rows"}
    save_json(SUMMARY_OUT, d)
    return d


# ---------------------------------------------------------------- selftest
def selftest(state_dir: str | None = None) -> dict:
    """규칙 회귀시험 — 실제 DB·실데이터로 확인한다(쓰기 없음)."""
    fails = []
    con = pick_conn()
    try:
        # ① 창 특징 == 전 구간 특징 (실데이터)
        m = "KRW-BTC"
        lb = latest_bar(con, m)
        day0 = G.kst_midnight(lb[0])
        bars = load_market(con, m, day0, lb[0])
        if bars and len(bars["ts"]) > 80:
            for i in range(len(bars["ts"]) - 40, len(bars["ts"]), 7):
                full = G.gen3_features(bars["ts"], bars["high"], bars["low"], bars["close"],
                                       bars["vol"], i)
                j0 = max(0, i - 70)
                dhi, dlo = day_agg_before(con, m, day0, int(bars["ts"][j0])) if j0 > 0 else (None, None)
                win = gen3_features_win(bars["ts"][j0:], bars["high"][j0:], bars["low"][j0:],
                                        bars["close"][j0:], bars["vol"][j0:], i - j0, dhi, dlo)
                if (full is None) != (win is None):
                    fails.append("features presence mismatch i=%d" % i)
                    continue
                if full and win:
                    for k in ("ret_60m_pct", "turnover_60m_krw"):
                        if abs(full[k] - win[k]) > 1e-6 * max(1.0, abs(full[k])):
                            fails.append("features %s mismatch i=%d" % (k, i))
                    if abs(full["intraday_pos"] - win["intraday_pos"]) > 1e-9:
                        fails.append("features pos mismatch i=%d" % i)
        # ② 트레일 규칙 손계산
        fake = dict(entry_epoch=1000, entry_price=100.0, market="KRW-BTC", a={"st": "pending"},
                    b={"st": "open"}, scan=None)
        trail_fn = eval_trail
        class _C:
            def __init__(self, rows): self.rows = rows
            def execute(self, q, args):
                class R:
                    def __init__(self, rows): self.rows = rows
                    def fetchall(self): return self.rows
                return R(self.rows)
        # 100 → 110 → 106.7(고점 대비 -3.0%) 트리거
        rows = [("1970-01-01T00:16:40", 100, 100.0), ("1970-01-01T00:17:40", 105, 105.0),
                ("1970-01-01T00:18:40", 110, 110.0), ("1970-01-01T00:19:40", 106.7, 106.7)]
        old_receipts = globals().get("receipts_for")
        globals()["receipts_for"] = lambda *a, **k: {}
        try:
            trig = trail_fn(fake, _C(rows), now=1000 + 4 * 60 + 60)
        finally:
            globals()["receipts_for"] = old_receipts
        if not trig or abs(trig["trigger_close"] - 106.7) > 1e-9:
            fails.append("trail trigger not detected/incorrect: %s" % (trig,))
        elif abs(trig["peak"] - 110.0) > 1e-9:
            fails.append("trail peak wrong: %s" % (trig.get("peak"),))
        # ③ −3% 경계(정확히 97%는 발동, 97.01%는 미발동)
        for px, want in ((97.0, True), (97.01, False)):
            rows = [("1970-01-01T00:16:40", 100, 100.0), ("1970-01-01T00:17:40", px, px)]
            globals()["receipts_for"] = lambda *a, **k: {}
            try:
                tr = trail_fn(dict(fake, scan=None), _C(rows), now=1000 + 3 * 60)
            finally:
                globals()["receipts_for"] = old_receipts
            if bool(tr) != want:
                fails.append("trail boundary px=%s want=%s got=%s" % (px, want, bool(tr)))
        # ④ 미래참조 금지: 마감 전 봉은 트리거하지 않는다
        rows = [("1970-01-01T00:16:40", 100, 100.0), ("1970-01-01T00:17:40", 90, 90.0)]
        globals()["receipts_for"] = lambda *a, **k: {}
        try:
            tr = trail_fn(dict(fake, scan=None), _C(rows), now=1000 + 2 * 60 - 30)
        finally:
            globals()["receipts_for"] = old_receipts
        if tr:
            fails.append("future bar used before close")
        # ⑤ 고정 비용 손익: 100 → 100 은 −0.20%
        p = _pnl_flat(dict(entry_price=100.0), 100.0)
        if abs(p + 0.1998) > 0.002:
            fails.append("flat pnl at par should be about -0.20%%: %.4f" % p)
        # ⑥ 3슬롯 MDD 손계산
        curve = [[0, 100.0, 0], [300, 110.0, 0], [600, 99.0, 0]]
        md = mdd_of(curve)
        if abs(md["mtm_equity_mdd_pct"] - 10.0) > 1e-9:
            fails.append("mdd calc wrong: %s" % md)
        # ⑦ 일블록 CI 는 일수가 2 이상일 때만
        if _day_block_ci([1, 2], ["2026-11-28", "2026-11-28"]) is not None:
            fails.append("day-block CI computed with one day")
    finally:
        try:
            con.close()
        except Exception:
            pass
    return dict(status=("PASS" if not fails else "FAIL"), fails=fails,
                tests=7, at=G.iso_kst())


# ---------------------------------------------------------------- CLI
def main(argv=None):
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("tick")
    p.add_argument("--state", default=os.path.join(os.path.dirname(os.path.dirname(
        os.path.abspath(__file__))), "state"))
    p.add_argument("--asof", type=int, default=None)
    p.add_argument("--max-markets", type=int, default=None)
    s = sub.add_parser("summary")
    s.add_argument("--state", default=os.path.join(os.path.dirname(os.path.dirname(
        os.path.abspath(__file__))), "state"))
    r = sub.add_parser("replay")
    r.add_argument("--state", default=os.path.join(os.path.dirname(os.path.dirname(
        os.path.abspath(__file__))), "state"))
    r.add_argument("--from", dest="day_from", default="2026-11-28")
    r.add_argument("--to", dest="day_to", default="2026-11-28")
    sub.add_parser("selftest")
    args = ap.parse_args(argv)
    if args.cmd == "tick":
        res = tick(args.state, asof=args.asof, max_markets=args.max_markets)
        print(json.dumps(res, ensure_ascii=False))
        if res.get("status") == "error":
            return 2                       # 관측 실패 → 수리 턴
        if res.get("status") == "skipped_lock" and int(res.get("lock_streak") or 0) >= 3:
            return 2                       # 잠금 3회 연속 → 수리 턴
        return 0 if res.get("verdict_due") else 1
    if args.cmd == "summary":
        d = summary(args.state)
        print(json.dumps({k: d[k] for k in ("as_of", "tier", "counts", "paired")}, ensure_ascii=False))
        return 0
    if args.cmd == "replay":
        d = replay(args.state, args.day_from, args.day_to)
        print(json.dumps({k: v for k, v in d.items() if k != "rows"}, ensure_ascii=False))
        return 0
    if args.cmd == "selftest":
        d = selftest()
        print(json.dumps(d, ensure_ascii=False))
        return 0 if d["status"] == "PASS" else 1
    return 2


if __name__ == "__main__":
    try:
        _code = main()
    except Exception as _exc:                    # 어떤 예외도 조용한 quiet(1)로 새지 않게 한다
        print("fatal: %s: %s" % (type(_exc).__name__, _exc), file=sys.stderr)
        _code = 2
    sys.exit(_code)
