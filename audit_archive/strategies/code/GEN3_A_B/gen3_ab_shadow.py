#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GEN3 A/B(60분 눌림 조건 제거) Shadow — 비거래·관측 전용.

사용자님 2026-11-28 16:37 KST 지시(#22002) 1·2항의 실행기.
5분마다 한 회차씩 Python 단독으로 돌린다(AI 호출 0원). 실주문·추천발송·원장수정 없음.

두 후보 생성기를 **같은 실시간 입력**에서 동시에 평가한다.
  A : GEN3 현행 = pos<=0.15 (당일 레인지 하단 15%) & ret60<=-1.5% & 거래대금60분>=1,000만원
  B : A 에서 **60분 눌림 조건(ret60<=-1.5%)만 제거** = pos<=0.15 & 거래대금60분>=1,000만원
순위·쿨다운·비용은 두 팔이 같다.
  · 순위 = 회차 안에서 60분 거래대금 내림차순(동률은 종목명) — 두 팔이 같은 척도.
  · 쿨다운 = 종목별 30분(운영 GEN3와 동일).
  · 비용 = 수수료 0.05%/편도 + 슬리피지 0.05%/편도(호가 관측 시 스프레드 절반과 max).

예산은 **온라인 순차 배정**이다(사후 선택 금지).
  회차가 도착한 순서대로, 회차 안에서는 순위 순서대로, 그 KST 일자에 아직 K건을 채우지
  않았으면 **즉시** 그 팔의 알림으로 배정한다. 하루가 끝난 뒤 상위 K건을 골라내는 경로는
  코드에 없다. K=5·K=10 두 예산을 동시에 굴린다(5는 10의 접두 집합).

후보는 발생 즉시 저장하고 15·30·60분 경로를 추적한다.
  · 저장: 종목 · 판단시각 · 최초수신시각(bar_receipts) · 관측가 · 예측근거 · 유효시간 ·
    판단전 특징(pos/ret60/거래대금/직전60분 저점 대비 상승/레인지/순위/수신지연).
  · 15·30·60분: +5% 도달 여부·첫 도달 시각(선행시간) · MFE · MAE ·
    진입 가능 호가(upbit_micro.db 양방향 호가) 기준 비용 차감 손익.
  · 버킷 분리: 성숙 / 미성숙 / 데이터 결손 / 미체결(no_fill).

포착 구분(사전 고정, 결과를 보고 바꾸지 않는다)
  · 추격(chase) = 신호봉 종가가 **직전 60분 저점 대비 +2.0% 이상** 이미 올라온 상태(목표 +5%의 40%).
  · 사전포착(prospective) = 그 미만. (ret60>=+1.5% 기준 교차 집계도 함께 남긴다.)
놓친 급등(사전 고정)
  · 급등 사건 = 어느 봉의 고가가 **직전 60봉 최저가 ×1.05** 이상에 처음 닿은 순간(종목별 30분 중복 제거).
  · 사건 포착 = 같은 종목의 알림이 [기저−30분, 발생+3분] 안에 있고 그 진입가가 기저×1.05 이하.

경계: 이 파일은 읽기 전용 DB(mode=ro)만 읽고, 쓰기는 자기 state/ 뿐이다.
텔레그램·원장·예약·동결 전략·live_enabled 는 읽지도 쓰지도 않는다.
종료 코드: 정상 quiet=1, 판정 표본 성숙 회차=0, 예외·연속 잠금=2.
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

WS = "<WORKSPACE>"
sys.path.insert(0, os.path.join(WS, "research"))
import gen3_causal_common as G  # noqa: E402   (동결된 상수·시간·비용·인과 규약)

UP_STATE = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state")
UP_DB = os.path.join(UP_STATE, "upbit_1m.db")
UP_DB_RO = os.path.join(UP_STATE, "upbit_1m.replica.db")
MICRO_DB = os.path.join(UP_STATE, "upbit_micro.db")
SUMMARY_OUT = os.path.join(WS, "research", "evaluation_summaries", "gen3_ab_shadow_latest.json")
ACTION_DIR = os.path.join(WS, "scheduled-actions", "🔬-gen3-a-b-눌림제거-shadow")

VERSION = "gen3_ab/1.0.0"
RULE_ID = "GEN3_AB_NO_RET60"
TIER = "전진검증 중 · 비거래 · Shadow(비발송)"

# ---------------------------------------------------------------- 고정 규칙
GEN3_POS_MAX = G.GEN3_POS_MAX                 # 0.15
GEN3_RET60_MAX = G.GEN3_RET60_MAX             # -1.5 %
GEN3_TURNOVER_MIN = G.GEN3_TURNOVER_MIN       # 1,000만원
COOLDOWN_SEC = G.GEN3_COOLDOWN_SEC            # 1,800초(30분)
BUDGETS = (5, 10)                             # 하루 알림 예산(두 팔 동일)
STREAMS = (("A5", "A", 5), ("A10", "A", 10), ("B5", "B", 5), ("B10", "B", 10))
CHECKPOINTS = (15, 30, 60)                    # 분
TARGET_UP_PCT = 5.0                           # +5% 도달 기준
CHASE_UP_FROM_LOW_PCT = 2.0                   # 이미 +2% 올라왔으면 추격(사전 고정)
CHASE_RET60_PCT = 1.5                         # 교차 확인용(보고에 병기)
ENTRY_MAX_WAIT_MIN = 15                       # 운영 GEN3 PENDING_MAX_SEC(900초)
GAP_GRACE_SEC = 3 * 3600                      # 경로 데이터 결손 확정 유예
PARTIAL_WINDOW = 0.8                          # 창 안 봉 수가 80% 미만이면 데이터 결손
KEEP_DAYS = 4                                 # state 에 원시 행으로 남기는 일수(이후 일별 집계로 압축)
EVENT_KEEP_DAYS = 3
ORDER_KRW = G.ORDER_KRW                       # 호가 참여율 산정 가정(100만원)

VERIFY_PLAN = dict(
    min_matured_candidates=500, min_time_blocks=5, progress_check_days=3,
    max_pnl_gap_pct=0.05,
    criteria=[
        "① A·B 각각 성숙 후보 500건 이상(60분 경로 확정)",
        "② 독립 시간 블록(KST 일) 5개 이상",
        "③ 후보당 비용 차감 손익 B−A 의 일블록 95% CI 하한 > 0",
        "④ B 사전포착 후보의 +5% 적중률 ≥ A (추격만 늘어난 것이 아님) · B 추격 비중 ≤ 50%",
        "⑤ B 후보당 손익 ≥ A − 0.05%p (악화 허용 폭)",
        "⑥ B 미체결·데이터결손 비율 < 50%",
    ],
    hold_rule=("B 가 추격만 늘렸다면(④ 불충족) 채택을 보류한다. 예산 스트림(5·10건/일)은 하루 상한 때문에 "
               "누적이 느리므로 후보당(예산 무관)과 알림당을 나란히 읽는다. 승격은 사용자 결정이다."),
    data_rule="수정 규칙은 04시 컷오프 **이후 신규 데이터**에서만 검증한다(같은 표본 재사용 금지).")


def now_s() -> int:
    return int(time.time())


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
def _connect(path: str):
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=8)
    con.execute("pragma busy_timeout=8000")
    con.execute("pragma cache_size=-65536")
    return con


PROBE_MARKETS = ("KRW-BTC", "KRW-ETH", "KRW-XRP", "KRW-SOL", "KRW-DOGE")
FRESH_WINDOW_SEC = 1800


def _probe(con):
    """(봉 최신 epoch, 영수증 최신 epoch, 테이블 정상 여부). 복제본 동기화 중이면 실패로 본다."""
    latest = recv = 0
    try:
        con.execute("select count(*) from fetch_log").fetchone()
    except sqlite3.Error:
        return 0, 0, False
    for m in PROBE_MARKETS:
        try:
            row = con.execute("select max(ts_utc) from candles_1m where market=?", (m,)).fetchone()
            if row and row[0]:
                latest = max(latest, G.parse_utc(row[0]))
        except sqlite3.Error:
            return 0, 0, False
        try:
            row = con.execute("select max(bar_ts) from bar_receipts where market=?", (m,)).fetchone()
            if row and row[0]:
                recv = max(recv, int(row[0]))
        except sqlite3.Error:
            return 0, 0, False
    return latest, recv, True


def pick_conn():
    """봉과 bar_receipts 가 모두 신선한 DB 를 고른다(한 종목이 아니라 몇 종목 + 영수증 기준).

    복제본은 1분마다 다시 쓰이므로 동기화 중에는 테이블이 잠깐 비어 보일 수 있다 —
    그때는 _probe 가 실패해 자동으로 원본으로 넘어간다(2026-11-28 16:4x 실측).
    """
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
        cands.append(dict(path=p, con=con, latest=latest, recv=recv,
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
                return c["con"], c["path"]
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


def receipts_for(con, market: str, lo_ep: int, hi_ep: int) -> dict:
    try:
        rows = con.execute("select bar_ts,received_at from bar_receipts "
                           "where market=? and bar_ts>=? and bar_ts<=?",
                           (market, int(lo_ep), int(hi_ep))).fetchall()
    except sqlite3.Error:
        rows = []
    return {int(a): int(b) for a, b in rows}


def bar_receipt(con, market: str, bar_ep: int):
    try:
        row = con.execute("select received_at from bar_receipts where market=? and bar_ts=?",
                          (market, int(bar_ep))).fetchone()
    except sqlite3.Error:
        return None
    return int(row[0]) if row else None


# ---------------------------------------------------------------- 호가(micro, 양방향)
def micro_at(con_micro, market: str, ep: int):
    """ep 에 가장 가까운 5분 호가 스냅숏(양방향). 반환 (row_dict, age_sec) 또는 (None, None)."""
    if con_micro is None:
        return None, None
    try:
        row = con_micro.execute(
            "select ts,spread_bp10,bid_depth5_krw,ask_depth5_krw,buy_ratio_bp,bid_size5,ask_size5 "
            "from micro_5m where market=? and ts between ? and ? order by abs(ts-?) limit 1",
            (market, int(ep) - G.BOOK_STALE_SEC, int(ep) + 120, int(ep))).fetchone()
    except sqlite3.Error:
        return None, None
    if not row:
        return None, None
    ts = int(row[0])
    return dict(ts=ts,
                spread_bp=((float(row[1]) / 10.0) if row[1] is not None else None),
                bid_depth5_krw=row[2], ask_depth5_krw=row[3],
                buy_ratio_bp=row[4], bid_size5=row[5], ask_size5=row[6]), abs(int(ep) - ts)


def book_view(row, age):
    """진입 가능 호가 판정 — 양방향(매수·매도) 5단 잔량이 모두 있으면 참여율을 낸다."""
    if row is None:
        return dict(book_state="missing", book_age_sec=None, spread_bp=None,
                    bid_depth5_krw=None, ask_depth5_krw=None, participation_pct=None,
                    fill_risk=None, both_sides=False)
    state = "observed" if (age is not None and age <= G.BOOK_MAX_AGE_SEC) else "stale"
    ask = row.get("ask_depth5_krw")
    bid = row.get("bid_depth5_krw")
    both = bool(ask and bid)
    depth = ask if ask else bid                    # 매수 진입이므로 매도(ask) 잔량이 기준
    part = (ORDER_KRW / float(depth) * 100.0) if depth else None
    if part is None:
        risk = None
    elif part < 30:
        risk = "low"
    elif part < 100:
        risk = "medium"
    else:
        risk = "high"
    return dict(book_state=state, book_age_sec=(int(age) if age is not None else None),
                spread_bp=(round(row["spread_bp"], 4) if row.get("spread_bp") is not None else None),
                bid_depth5_krw=bid, ask_depth5_krw=ask,
                participation_pct=(round(part, 2) if part is not None else None),
                fill_risk=risk, both_sides=both)


# ---------------------------------------------------------------- 후보 생성(A/B)
def gen3_features_ab(ts, high, low, close, volume, i: int, arm: str):
    """신호봉 i 의 GEN3 특징. `arm`='A' 면 ret60<=-1.5% 조건을 적용하고 'B' 면 적용하지 않는다.

    `research/gen3_causal_common.py: gen3_features` 와 **같은 순서·같은 부등호**를 쓴다.
    A 팔의 출력은 그 함수와 완전히 같아야 하며, 회귀시험(`selftest`)이 실데이터로 대조한다.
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
        return None                     # 당일 60분 전 종가가 존재할 수 없는 구간

    # 60분 수익률(같은 KST 일자)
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
    if arm == "A" and ret60 > GEN3_RET60_MAX:
        return None

    # 60분 거래대금
    t_from = t - 59 * 60
    if t_from < day0:
        return None
    to60 = 0.0
    k = i
    while k >= 0 and int(ts[k]) >= t_from:
        to60 += float(close[k]) * float(volume[k])
        k -= 1
    if to60 < GEN3_TURNOVER_MIN:
        return None

    # 당일 레인지 하단 15%
    j = i
    while j > 0 and int(ts[j - 1]) >= day0:
        j -= 1
    hi = -np.inf
    lo = np.inf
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
    if pos > GEN3_POS_MAX + 1e-12:
        return None

    # 직전 60봉(신호봉 제외) 최저가 — 포착 구분(사전포착/추격)과 급등 사건 기준
    k0 = max(0, i - 60)
    seg = low[k0:i]
    seg = seg[seg > 0]
    low60 = float(np.min(seg)) if len(seg) else None

    return dict(intraday_pos=pos, day_high=hi, day_low=lo,
                day_range_pct=((hi / lo - 1.0) * 100.0) if lo > 0 else None,
                ret_60m_pct=ret60, ret60_ref_gap_min=int(round((t - ref_ts) / 60.0)),
                turnover_60m_krw=to60, kst_minute_of_day=int(col),
                low60=low60,
                up_from_low_pct=(((c / low60) - 1.0) * 100.0 if low60 else None),
                n_low60_bars=int(len(seg)))


def surge_triggers(ts, high, low, upto_from: int, last_event_ep: int, now: int) -> list:
    """신규 봉 구간에서 '급등 사건'(직전 60봉 최저가 ×1.05 첫 터치)을 찾는다.

    사전 고정 정의: 어느 봉의 고가 ≥ (직전 60봉 최저가 × 1.05), 종목별 30분 중복 제거.
    기저 = 그 60봉 최저가와 그 봉 시각. 데이터가 60봉에 못 미치면 판정하지 않는다.
    """
    out = []
    n = len(ts)
    for i in range(n):
        t = int(ts[i])
        if t < upto_from or i < 60:
            continue
        if t - last_event_ep < COOLDOWN_SEC:
            continue
        seg = low[i - 60:i]
        seg = seg[seg > 0]
        if len(seg) < 60:
            continue
        base = float(np.min(seg))
        if base <= 0:
            continue
        if float(high[i]) >= base * (1.0 + TARGET_UP_PCT / 100.0):
            out.append(dict(trigger_epoch=t, base_px=round(base, 10),
                            base_epoch=int(ts[i - 60 + int(np.argmin(seg))]),
                            trigger_px=round(float(high[i]), 10)))
            last_event_ep = t
    return out


# ---------------------------------------------------------------- 상태
def state_path(state_dir: str) -> str:
    return os.path.join(state_dir, "gen3_ab_shadow.json")


def new_state() -> dict:
    return dict(
        version=VERSION, rule_id=RULE_ID, tier=TIER,
        config=dict(
            universe="업비트 KRW 전 종목(fetch_log, KRW-USDT/USDC 제외)",
            arm_a="pos<=0.15 (KST 00:00 누적 레인지) & ret60<=-1.5% & 60분거래대금>=1,000만원",
            arm_b="pos<=0.15 & 60분거래대금>=1,000만원  (A 에서 ret60 조건만 제거)",
            rank="회차 안 60분 거래대금 내림차순(동률 종목명) — 두 팔 동일 척도",
            cooldown_sec=COOLDOWN_SEC, budgets=list(BUDGETS),
            allocation="온라인 순차 — 회차 도착 순서, 회차 안 순위 순서, 그 KST 일자 K건 도달 시까지",
            entry=f"판단 시각(봉 마감·최초 수신 중 늦은 시각) 이후 시작하는 첫 1분봉 시가, "
                  f"{ENTRY_MAX_WAIT_MIN}분 내 미체결은 no_fill",
            checkpoints_min=list(CHECKPOINTS),
            cost="수수료 0.05%/편도 + 슬리피지 0.05%/편도(호가 관측 시 스프레드 절반과 max, 중복차감 없음)",
            book_source="upbit_micro.db:micro_5m 양방향(매수·매도 5단 잔량·스프레드)",
            capture_rule=f"추격 = 신호봉 종가가 직전 60봉 최저가 대비 +{CHASE_UP_FROM_LOW_PCT}% 이상 "
                         f"**또는** 60분 수익률 +{CHASE_RET60_PCT}% 이상(이미 오르는 중). 그 외 = 사전포착. "
                         "단계(phase): pullback=ret60≤−1.5% · neutral=−1.5%<ret60<+1.5% · rising=추격",
            surge_rule="급등 사건 = 고가 ≥ 직전 60봉 최저가×1.05 첫 터치(종목별 30분 중복 제거). "
                       "포착 = 같은 종목 알림이 [기저−30분, 발생+3분] 안 + 진입가 ≤ 기저×1.05.",
            order_krw_assumed=ORDER_KRW),
        verify_plan=VERIFY_PLAN,
        tick_count=0, last_tick_at=None, last_status=None,
        forward_epoch=None, forward_epoch_kst=None, forward_epoch_basis=None,
        cohort_migration=None, registered_epoch=None,
        cursor={}, day_alloc={}, last_alert={}, rows=[], events=[], daily_agg={},
        archive_counts=None, stats={})


def _registered_epoch() -> int | None:
    """이 액션의 플랫폼 등록 기록(meta.json). 등록 전이면 None."""
    p = os.path.join(ACTION_DIR, "meta.json")
    try:
        m = load_json(p)
    except Exception:
        return None
    ra = m.get("registered_at")
    if not ra:
        return None
    try:
        return G.parse_utc(ra.replace("Z", "")[:19])
    except Exception:
        return None


def _rebuild_budget(L: dict) -> dict:
    """전진 기준이 바뀔 때(등록) 그날 예산 카운터를 **살아남은 전진 알림**에서 다시 만든다.

    준비 단계 tick 이 소모한 예산이 등록 뒤 백필로 빠지는 행에 묶여 남아 있으면, 등록 당일의
    5·10건 예산이 실제 알림 없이 잡혀 버린다. 그래서 전진 행만으로 다시 센다.
    """
    da, la = {}, {"A": {}, "B": {}}
    for r in sorted(L.get("rows") or [], key=lambda x: int(x.get("signal_epoch") or 0)):
        if r.get("cohort") != "forward" or not alloc_any(r):
            continue
        d = G.kst_day(int(r["signal_epoch"]))
        for sk, arm, k in STREAMS:
            if not r["alloc"].get(sk):
                continue
            cell = da.setdefault(d, {}).setdefault(arm, {str(x): 0 for x in BUDGETS})
            cell[str(k)] += 1
            la[arm][r["market"]] = max(int(la[arm].get(r["market"]) or 0), int(r["signal_epoch"]))
    L["day_alloc"] = da
    L["last_alert"] = la
    out = dict(days=len(da))
    for sk, arm, k in STREAMS:
        out[sk] = sum(v[arm][str(k)] for v in da.values())
    return out


def load_state(state_dir: str, now: int) -> dict:
    p = state_path(state_dir)
    L = None
    if os.path.exists(p):
        try:
            L = load_json(p)
        except Exception:
            os.replace(p, p + ".corrupt")
    if L is None:
        L = new_state()
    for k, v in new_state().items():           # 스키마 추가 시 기본값 보강
        L.setdefault(k, v)
    # 전진 기준 = 플랫폼 등록 시각. 등록 전 준비 tick 은 첫 tick 시각을 임시 기준으로 쓰고,
    #   등록 뒤 첫 tick 에서 플랫폼 기록(meta.json registered_at)으로 다시 고정한다.
    reg = _registered_epoch()
    L["registered_epoch"] = int(reg) if reg else None
    fwd = L.get("forward_epoch")
    if reg:
        if int(fwd or 0) != int(reg):
            if fwd:
                L["forward_epoch_before_fix"] = L.get("forward_epoch_kst")
            L["forward_epoch"] = int(reg)
            L["forward_epoch_kst"] = G.iso_kst(reg)
            L["forward_epoch_basis"] = ("플랫폼 등록 기록 meta.json registered_at(epoch=%d). 등록 이전에 "
                                        "마감된 신호봉은 pre_reg_backfill(판정 제외)." % int(reg))
            L["cohort_migration"] = dict(at=G.iso_kst(now), rows_moved=_migrate_cohorts(L, int(reg)),
                                         rule="bar_close_epoch < forward_epoch → pre_reg_backfill")
            L["budget_rebuild"] = dict(at=G.iso_kst(now), **_rebuild_budget(L))
    elif not fwd:
        L["forward_epoch"] = int(now)
        L["forward_epoch_kst"] = G.iso_kst(now)
        L["forward_epoch_basis"] = ("아직 플랫폼 등록 전 — 준비 단계 첫 tick 시각을 임시 기준으로 둔다. "
                                    "등록 뒤 첫 tick 에 meta.json registered_at 으로 다시 고정한다.")
    if not reg:
        # 등록 전에는 **어떤 행도 전진이 아니다**. 준비 tick 이 만든 행을 전진으로 세면
        #   그 행들이 그날의 5·10건 예산을 잡아 버린다(등록 뒤 백필로 빠지면 예산만 사라진다).
        moved = _migrate_cohorts(L, 10 ** 12)
        if moved or L.get("day_alloc"):
            L["budget_rebuild"] = dict(at=G.iso_kst(now), reason="등록 전 — 전진 0",
                                       **_rebuild_budget(L))
    return L


def _migrate_cohorts(L: dict, fwd_ep: int) -> int:
    moved = 0
    for r in L.get("rows") or []:
        if r.get("cohort") == "retro":
            continue
        bc = int(r.get("bar_close_epoch") or 0)
        want = "forward" if bc >= int(fwd_ep) else "pre_reg_backfill"
        if r.get("cohort") != want:
            r["cohort"] = want
            moved += 1
        if want == "pre_reg_backfill" and r.get("capture") not in (None, "pre_reg_backfill"):
            r["capture_before_migration"] = r.get("capture")
            r["capture"] = "pre_reg_backfill"
    return moved


def next_seq(L: dict) -> int:
    n = int(L.get("seq") or 0) + 1
    L["seq"] = n
    return n


# ---------------------------------------------------------------- 후보 행
def make_row(L: dict, market: str, bar_ep: int, feats: dict, arms: list, recv_ep, detect_ep: int,
             fwd_ep: int, rank_key: float, a_block=None, b_block=None) -> dict:
    seq = next_seq(L)
    bar_close = bar_ep + 60
    is_fwd = bar_close >= int(fwd_ep)
    f = feats
    dec = max(bar_close, int(recv_ep) if recv_ep is not None else bar_close)
    low60 = f.get("low60")
    upl = f.get("up_from_low_pct")
    rising_low = (upl is not None and upl >= CHASE_UP_FROM_LOW_PCT)
    rising_ret = (f["ret_60m_pct"] >= CHASE_RET60_PCT)
    if low60 is None or upl is None:
        capture = "unknown"
    else:
        capture = "chase" if (rising_low or rising_ret) else "prospective"
    phase = ("rising" if capture == "chase" else
             ("pullback" if f["ret_60m_pct"] <= GEN3_RET60_MAX else "neutral"))
    row = dict(
        id=f"G3AB-{market}-{int(bar_ep)}", market=market, seq=seq,
        cohort=("forward" if is_fwd else "pre_reg_backfill"),
        capture=capture, phase=phase,
        signal_epoch=int(bar_ep), signal_ts=G.utc_str(bar_ep), bar_close_epoch=bar_close,
        receipt_epoch=(int(recv_ep) if recv_ep is not None else None),
        receipt_ts=(G.iso_kst(int(recv_ep)) if recv_ep is not None else None),
        decision_epoch=int(dec), decision_ts=G.utc_str(dec),
        decision_basis=("received_bar" if recv_ep is not None else "bar_close"),
        detect_epoch=int(detect_ep), detect_ts=G.utc_str(int(detect_ep)),
        detect_lag_sec=(int(recv_ep) - bar_close) if recv_ep is not None else None,
        observe_lag_sec=int(detect_ep - dec),
        signal_close=round(float(f["signal_close"]), 10),
        pos=round(f["intraday_pos"], 4), ret60=round(f["ret_60m_pct"], 3),
        to60=round(f["turnover_60m_krw"], 0),
        day_high=round(f["day_high"], 10), day_low=round(f["day_low"], 10),
        day_range_pct=(round(f["day_range_pct"], 3) if f["day_range_pct"] is not None else None),
        low60=(round(low60, 10) if low60 else None),
        up_from_low_pct=(round(upl, 3) if upl is not None else None),
        rank_key=round(float(rank_key), 0),
        arms=dict(A=bool("A" in arms), B=bool("B" in arms)),
        a_block=a_block, b_block=b_block,
        capture_ret60=("chase" if f["ret_60m_pct"] >= CHASE_RET60_PCT else "prospective"),
        valid_until_epoch=int(dec) + ENTRY_MAX_WAIT_MIN * 60,
        basis=dict(rule=("A:pos<=0.15&ret60<=-1.5&to60>=1e7" if "A" in arms else "B:pos<=0.15&to60>=1e7"),
                   pos_le=GEN3_POS_MAX, ret60_le=(GEN3_RET60_MAX if "A" in arms else None),
                   to60_ge=GEN3_TURNOVER_MIN, low60_basis="직전 60봉(신호봉 제외) 최저가"),
        alloc={k: None for k, _, _ in STREAMS},
        blk={k: None for k, _, _ in STREAMS},
        status="awaiting_fill", entry_target_epoch=max(G.ceil_minute(dec), dec),
        entry_epoch=None, entry_ts=None, entry_price=None, entry_wait_min=None,
        slip_entry=None, book=None, no_fill_reason=None,
        path={},  # "15"/"30"/"60": dict(st, pnl, mfe, mae, hit5, t5_ep, n_bars, close)
    )
    return row


def allocate(L: dict, rows_new: list, now: int) -> None:
    """회차 안 순서 = **시간순**(먼저 발생한 봉이 먼저), 같은 시각이면 순위(60분 거래대금) 순.

    팔별·예산별로 그 KST 일자에 K건을 채우기 전이면 즉시 배정한다. 하루 전체를 보고
    상위 K건을 고르는 경로는 코드에 없다. 등록 전(백필) 행은 알림이 아니므로 예산을 쓰지 않는다.
    """
    day = G.kst_day(now)
    da = L.setdefault("day_alloc", {}).setdefault(day, {})
    for arm in ("A", "B"):
        da.setdefault(arm, {str(k): 0 for k in BUDGETS})
    la = L.setdefault("last_alert", {})
    la.setdefault("A", {})
    la.setdefault("B", {})
    ordered = sorted([r for r in rows_new if r.get("arms")],
                     key=lambda r: (int(r["signal_epoch"]), -float(r.get("rank_key") or 0),
                                    r["market"]))
    for r in ordered:
        if r.get("cohort") == "pre_reg_backfill":
            for sk, _, _ in STREAMS:
                r["blk"][sk] = "pre_registration"
            continue
        for arm in ("A", "B"):
            if not r["arms"].get(arm):
                continue
            last = int(la[arm].get(r["market"]) or 0)
            cool = (r["signal_epoch"] - last) < COOLDOWN_SEC
            for k in BUDGETS:
                sk = f"{arm}{k}"
                if da[arm][str(k)] >= k:
                    r["blk"][sk] = "budget_full"
                    continue
                if cool:
                    r["blk"][sk] = "cooldown"
                    continue
                r["alloc"][sk] = True
                da[arm][str(k)] += 1
                la[arm][r["market"]] = int(r["signal_epoch"])
                cool = False          # 같은 회차에서 한 번 배정되면 그 팔의 쿨다운이 갱신된다


def alloc_any(r: dict) -> bool:
    return any(v is True for v in (r.get("alloc") or {}).values())


# ---------------------------------------------------------------- 체결·경로
def resolve_fill(r: dict, con, con_micro, now: int) -> str:
    if r.get("entry_epoch") is not None:
        return "done"
    target = int(r["entry_target_epoch"])
    window_end = int(r["decision_epoch"]) + ENTRY_MAX_WAIT_MIN * 60
    row = con.execute("select ts_utc,open from candles_1m where market=? and ts_utc>=? "
                      "order by ts_utc asc limit 1", (r["market"], G.utc_str(target))).fetchone()
    if row:
        ts = G.parse_utc(row[0])
        px = float(row[1])
        if ts <= window_end and px > 0:
            bv = book_view(*micro_at(con_micro, r["market"], ts))
            r["entry_epoch"] = ts
            r["entry_ts"] = G.utc_str(ts)
            r["entry_price"] = px
            r["entry_wait_min"] = round((ts - int(r["signal_epoch"])) / 60.0, 1)
            r["slip_entry"] = G.slip_used(bv.get("spread_bp"))
            r["book"] = bv
            r["status"] = "open"
            return "filled"
        r["status"] = "no_fill"
        r["no_fill_reason"] = f"entry_window(첫 봉이 판단 후 {ENTRY_MAX_WAIT_MIN}분 초과)"
        return "no_fill"
    if now > window_end:
        r["status"] = "no_fill"
        r["no_fill_reason"] = "no_bar_within_window(수집 공백)"
        return "no_fill"
    return "wait"


def resolve_path(r: dict, con, now: int, max_min: int = 60) -> int:
    """15·30·60분 경로를 성숙한 만큼 한 번에 계산한다. 반환: 이번에 새로 확정한 체크포인트 수."""
    if r.get("entry_epoch") is None or r.get("entry_price") is None:
        return 0
    done = r.setdefault("path", {})
    e = int(r["entry_epoch"])
    px = float(r["entry_price"])
    pend = [m for m in CHECKPOINTS if m <= max_min and (done.get(str(m)) or {}).get("st") is None
            and now >= e + m * 60 + 60]
    if not pend:
        return 0
    last_end = e + max(pend) * 60
    fetch_end = min(last_end, now)
    rows = con.execute("select ts_utc,high,low,close from candles_1m where market=? and ts_utc>? "
                       "and ts_utc<=? order by ts_utc",
                       (r["market"], G.utc_str(e), G.utc_str(fetch_end))).fetchall()
    ts = np.array([G.parse_utc(x[0]) for x in rows], np.int64) if rows else np.array([], np.int64)
    hi = np.array([float(x[1]) for x in rows]) if rows else np.array([])
    lo = np.array([float(x[2]) for x in rows]) if rows else np.array([])
    cl = np.array([float(x[3]) for x in rows]) if rows else np.array([])
    slip_in = float(r.get("slip_entry") or G.SLIP_PER_SIDE)
    n_new = 0
    for m in pend:
        end = e + m * 60
        if now < end + 60:
            continue                                  # 아직 만기 전 — 미성숙
        mask = ts <= end
        k = int(mask.sum()) - 1
        if k < 0:
            if now - end > GAP_GRACE_SEC:
                done[str(m)] = dict(st="gap", reason="no_bars", at=G.iso_kst(now), n_bars=0)
                n_new += 1
            continue
        n_bars = int(k + 1)
        if n_bars < max(1, int(PARTIAL_WINDOW * m)):
            if now - end > GAP_GRACE_SEC:
                done[str(m)] = dict(st="gap", reason="partial_bars", at=G.iso_kst(now),
                                    n_bars=n_bars, expect=m)
                n_new += 1
            continue
        seg_hi = hi[:k + 1]
        seg_lo = lo[:k + 1]
        exit_px = float(cl[k])
        gap_min = round((end - int(ts[k])) / 60.0, 1)
        d = dict(st="ok", at=G.iso_kst(now), n_bars=n_bars, gap_min=gap_min,
                 exit_epoch=int(ts[k]), exit_ts=G.utc_str(int(ts[k])),
                 exit_px=round(exit_px, 10),
                 pnl=round(G.pnl_pct(px, exit_px, slip_entry=slip_in, slip_exit=G.SLIP_PER_SIDE), 4),
                 mfe=round((float(seg_hi.max()) / px - 1.0) * 100.0, 4),
                 mae=round((float(seg_lo.min()) / px - 1.0) * 100.0, 4))
        tgt = px * (1.0 + TARGET_UP_PCT / 100.0)
        hit = np.flatnonzero(seg_hi >= tgt)
        if len(hit):
            t5 = int(ts[int(hit[0])])
            d["hit5"] = True
            d["t5_ep"] = t5
            d["t5_ts"] = G.utc_str(t5)
            d["lead_from_decision_min"] = round((t5 - int(r["decision_epoch"])) / 60.0, 1)
            d["lead_from_entry_min"] = round((t5 - e) / 60.0, 1)
        else:
            d["hit5"] = False
            d["t5_ep"] = None
            d["lead_from_decision_min"] = None
            d["lead_from_entry_min"] = None
        done[str(m)] = d
        n_new += 1
    return n_new


def event_capture(r: dict, ev: dict) -> bool:
    """이 알림이 사건을 포착했는가(사전 고정 규칙)."""
    if r["market"] != ev["market"]:
        return False
    dec = int(r["decision_epoch"])
    if dec < int(ev["base_epoch"]) - 1800 or dec > int(ev["trigger_epoch"]) + 180:
        return False
    px = r.get("entry_price")
    if px is None:
        return False
    return float(px) <= float(ev["base_px"]) * (1.0 + TARGET_UP_PCT / 100.0)


def update_events(L: dict, new_events: list, now: int) -> None:
    """사건의 포착 여부를 알림(행)과 대조해 표시한다. 예산 탈락·규칙 탈락도 구분해 남긴다."""
    rows = L.get("rows") or []
    for ev in L.get("events") or []:
        if int(ev["trigger_epoch"]) < now - 6 * 3600:
            continue          # 6시간 지난 사건은 더 바뀌지 않는다(수신 지연 최대치 고려)
        cands = [r for r in rows if r["market"] == ev["market"]
                 and int(ev["base_epoch"]) - 1800 <= int(r["decision_epoch"]) <= int(ev["trigger_epoch"]) + 180]
        ev["n_cand_A"] = sum(1 for r in cands if r["arms"].get("A"))
        ev["n_cand_B"] = sum(1 for r in cands if r["arms"].get("B"))
        cap = {}
        for sk, arm, _ in STREAMS:
            hit = [r for r in cands if r["alloc"].get(sk) and event_capture(r, ev)]
            cap[sk] = bool(hit)
            if hit:
                lead = (int(ev["trigger_epoch"]) - int(hit[0]["entry_epoch"])) / 60.0
                ev.setdefault("lead_min", {})[sk] = round(lead, 1)
        ev["cap"] = cap
        # 분류: 팔별로 포착 / 후보는 있었으나 예산 탈락 / ret60 규칙 탈락 / 후보 없음
        cls = {}
        for arm in ("A", "B"):
            if any(cap[f"{arm}{k}"] for k in BUDGETS):
                cls[arm] = "captured"
            elif any(r["arms"].get(arm) for r in cands):
                cls[arm] = "budget_or_cooldown"
            elif arm == "A" and any(r.get("a_block") == "ret60" for r in cands):
                cls[arm] = "rule_ret60"
            elif arm == "A" and any(r["arms"].get("B") for r in cands):
                cls[arm] = "cooldown"
            elif arm == "B" and any(r.get("b_block") == "cooldown" for r in cands):
                cls[arm] = "cooldown"
            else:
                cls[arm] = "no_candidate"
        ev["cls"] = cls
    L["events"] = new_events


# ---------------------------------------------------------------- 집계
def _median(vals):
    v = [float(x) for x in vals if x is not None]
    return round(float(np.median(v)), 3) if v else None


def _mean(vals):
    v = [float(x) for x in vals if x is not None]
    return round(float(np.mean(v)), 4) if v else None


def _pf(x):
    x = np.asarray(x, float)
    pos = float(x[x > 0].sum())
    neg = float(-x[x < 0].sum())
    if neg <= 0:
        return None if pos == 0 else "inf"
    return round(pos / neg, 4)


def _boot_ci(day_means: list, n_boot: int = 4000, seed: int = 20261128):
    """일(KST) 단위 블록 부트스트랩 95% CI — 하루 평균들의 평균."""
    m = [float(x) for x in day_means if x is not None]
    if len(m) < 2:
        return None
    rng = np.random.default_rng(seed)
    a = np.array(m, float)
    pick = rng.integers(0, len(a), size=(n_boot, len(a)))
    means = a[pick].mean(axis=1)
    return [round(float(np.percentile(means, 2.5)), 4), round(float(np.percentile(means, 97.5)), 4)]


def _row_day(r: dict) -> str:
    return G.kst_day(int(r["signal_epoch"]))


def empty_day_agg() -> dict:
    return dict(days={k: dict(n_cand=0, n_alerts=0, n_mature=0, n_gap=0, n_nofill=0,
                              n_immature=0, n_chase=0, n_prosp=0, n_false=0, n_win=0,
                              n_mature_prosp=0, n_win_prosp=0, n_mature_chase=0, n_win_chase=0,
                              pnl_sum=0.0, mfe_sum=0.0, mae_sum=0.0, lead=[],
                              pnl15_sum=0.0, pnl30_sum=0.0, n_m15=0, n_m30=0)
                  for k, _, _ in STREAMS},
                cand=dict(A=dict(n=0, n_mature=0, pnl_sum=0.0, hit5=0, chase=0, prosp=0, neutral=0,
                                 n_mature_prosp=0, n_win_prosp=0, n_mature_chase=0, n_win_chase=0,
                                 n_mature_neutral=0, n_win_neutral=0,
                                 n_nofill=0, n_gap=0, n_push=0),
                          B=dict(n=0, n_mature=0, pnl_sum=0.0, hit5=0, chase=0, prosp=0, neutral=0,
                                 n_mature_prosp=0, n_win_prosp=0, n_mature_chase=0, n_win_chase=0,
                                 n_mature_neutral=0, n_win_neutral=0,
                                 n_nofill=0, n_gap=0, n_push=0)),
                ev=dict(n=0, capA=0, capB=0, cls={}))


def day_agg_from_rows(rows: list) -> dict:
    """행 목록 → {day: {stream|'cand'|'ev': 집계}}. 04시 보고·누적 통계의 기본 단위."""
    out = {}
    for r in rows:
        if r.get("cohort") != "forward":
            continue                       # 등록 전 백필은 판정·누적 집계에서 제외
        d = _row_day(r)
        a = out.setdefault(d, empty_day_agg())
        for sk, arm, _ in STREAMS:
            if not r["arms"].get(arm):
                continue
            a["days"][sk]["n_cand"] += 1
            if not r["alloc"].get(sk):
                continue
            s = a["days"][sk]
            s["n_alerts"] += 1
            if r["capture"] == "chase":
                s["n_chase"] += 1
            elif r["capture"] == "prospective":
                s["n_prosp"] += 1
            if r["status"] == "no_fill":
                s["n_nofill"] += 1
                continue
            if r.get("entry_epoch") is None:
                s["n_immature"] += 1
                continue
            p60 = (r["path"].get("60") or {})
            p30 = (r["path"].get("30") or {})
            p15 = (r["path"].get("15") or {})
            if p60.get("st") == "gap":
                s["n_gap"] += 1
                continue
            if p60.get("st") != "ok":
                s["n_immature"] += 1
                continue
            s["n_mature"] += 1
            s["pnl_sum"] += float(p60["pnl"])
            s["mfe_sum"] += float(p60.get("mfe") or 0.0)
            s["mae_sum"] += float(p60.get("mae") or 0.0)
            if p30.get("st") == "ok":
                s["pnl30_sum"] += float(p30["pnl"])
                s["n_m30"] += 1
            if p15.get("st") == "ok":
                s["pnl15_sum"] += float(p15["pnl"])
                s["n_m15"] += 1
            cls = r["capture"]
            if cls == "prospective":
                s["n_mature_prosp"] += 1
            elif cls == "chase":
                s["n_mature_chase"] += 1
            if p60.get("hit5"):
                s["n_win"] += 1
                if cls == "prospective":
                    s["n_win_prosp"] += 1
                elif cls == "chase":
                    s["n_win_chase"] += 1
                if p60.get("lead_from_decision_min") is not None:
                    s["lead"].append(float(p60["lead_from_decision_min"]))
            elif float(p60["pnl"]) <= 0:
                s["n_false"] += 1
        for arm in ("A", "B"):
            if not r["arms"].get(arm):
                continue
            c = a["cand"][arm]
            c["n"] += 1
            if r["capture"] == "chase":
                c["chase"] += 1
            elif r["capture"] == "prospective":
                c["prosp"] += 1
            if r.get("phase") == "neutral":
                c["neutral"] += 1
            if r["status"] == "no_fill":
                c["n_nofill"] += 1
                continue
            p60 = (r["path"].get("60") or {})
            if p60.get("st") == "gap":
                c["n_gap"] += 1
                continue
            if p60.get("st") != "ok":
                c["n_push"] += 1
                continue
            c["n_mature"] += 1
            c["pnl_sum"] += float(p60["pnl"])
            if r["capture"] == "prospective":
                c["n_mature_prosp"] += 1
            elif r["capture"] == "chase":
                c["n_mature_chase"] += 1
            if r.get("phase") == "neutral":
                c["n_mature_neutral"] += 1
            if p60.get("hit5"):
                c["hit5"] += 1
                if r["capture"] == "prospective":
                    c["n_win_prosp"] += 1
                elif r["capture"] == "chase":
                    c["n_win_chase"] += 1
                if r.get("phase") == "neutral":
                    c["n_win_neutral"] += 1
    return out


def merge_days(L: dict) -> dict:
    """state 에 남은 행의 일별 집계 + 오래되어 압축된 일별 집계를 합친다(행 쪽이 우선)."""
    live = day_agg_from_rows(L.get("rows") or [])
    stored = L.get("daily_agg") or {}
    out = {}
    for d, v in stored.items():
        out[d] = v
    for d, v in live.items():
        out[d] = v
    return out


def stream_stats(days: dict, sk: str, arm: str) -> dict:
    agg = [v["days"][sk] for v in days.values()]
    n_alerts = sum(a["n_alerts"] for a in agg)
    n_cand = sum(a["n_cand"] for a in agg)
    n_mature = sum(a["n_mature"] for a in agg)
    pnl_sum = sum(a["pnl_sum"] for a in agg)
    day_means = [(a["pnl_sum"] / a["n_mature"]) if a["n_mature"] else None for a in agg]
    day_means = [x for x in day_means if x is not None]
    leads = [x for a in agg for x in a["lead"]]
    n_chase = sum(a["n_chase"] for a in agg)
    n_prosp = sum(a["n_prosp"] for a in agg)
    n_win = sum(a["n_win"] for a in agg)
    # 사전포착/추격별 성과(일 단위로 따로 모은다: 별도 필드가 없으므로 행에서 다시 계산하지 않고 근사)
    return dict(
        n_cand=n_cand, n_alerts=n_alerts, n_mature=n_mature,
        n_gap=sum(a["n_gap"] for a in agg), n_nofill=sum(a["n_nofill"] for a in agg),
        n_immature=sum(a["n_immature"] for a in agg),
        mean_pnl60=(round(pnl_sum / n_mature, 4) if n_mature else None),
        sum_pnl60=round(pnl_sum, 3),
        per_candidate_pnl60=(round(pnl_sum / n_cand, 4) if (n_cand and n_mature) else None),
        mean_pnl30=(round(sum(a["pnl30_sum"] for a in agg) / max(sum(a["n_m30"] for a in agg), 1), 4)
                    if sum(a["n_m30"] for a in agg) else None),
        mean_pnl15=(round(sum(a["pnl15_sum"] for a in agg) / max(sum(a["n_m15"] for a in agg), 1), 4)
                    if sum(a["n_m15"] for a in agg) else None),
        hit5=n_win, hit5_rate=(round(n_win / n_mature * 100, 2) if n_mature else None),
        n_mature_prosp=sum(a["n_mature_prosp"] for a in agg),
        n_win_prosp=sum(a["n_win_prosp"] for a in agg),
        hit5_rate_prosp=(round(sum(a["n_win_prosp"] for a in agg)
                               / max(sum(a["n_mature_prosp"] for a in agg), 1) * 100, 2)
                         if sum(a["n_mature_prosp"] for a in agg) else None),
        n_mature_chase=sum(a["n_mature_chase"] for a in agg),
        n_win_chase=sum(a["n_win_chase"] for a in agg),
        hit5_rate_chase=(round(sum(a["n_win_chase"] for a in agg)
                               / max(sum(a["n_mature_chase"] for a in agg), 1) * 100, 2)
                         if sum(a["n_mature_chase"] for a in agg) else None),
        chase_n=n_chase, prospective_n=n_prosp,
        chase_share=(round(n_chase / n_alerts * 100, 2) if n_alerts else None),
        false_alarm_n=sum(a["n_false"] for a in agg),
        false_alarm_rate=(round(sum(a["n_false"] for a in agg) / n_mature * 100, 2) if n_mature else None),
        lead_median_min=_median(leads), lead_n=len(leads),
        mfe_mean=(round(sum(a["mfe_sum"] for a in agg) / n_mature, 3) if n_mature else None),
        mae_mean=(round(sum(a["mae_sum"] for a in agg) / n_mature, 3) if n_mature else None),
        days=len([1 for a in agg if a["n_alerts"]]),
        day_block_ci95=_boot_ci(day_means),
        day_means=[round(x, 4) for x in day_means],
        nofill_rate=(round(sum(a["n_nofill"] for a in agg) / n_alerts, 4) if n_alerts else None),
    )


def candidate_stats(days: dict, arm: str) -> dict:
    """예산과 무관한 **후보 전체**의 60분 성적(순수 예측력 비교)."""
    agg = [v["cand"][arm] for v in days.values() if v.get("cand")]
    n = sum(a["n"] for a in agg)
    nm = sum(a["n_mature"] for a in agg)
    ps = sum(a["pnl_sum"] for a in agg)
    day_means = [(a["pnl_sum"] / a["n_mature"]) if a["n_mature"] else None for a in agg]
    dm = [x for x in day_means if x is not None]
    nprosp = sum(a["n_mature_prosp"] for a in agg)
    nchase = sum(a["n_mature_chase"] for a in agg)
    return dict(
        n=n, n_mature=nm, n_nofill=sum(a["n_nofill"] for a in agg),
        n_gap=sum(a["n_gap"] for a in agg), n_immature=sum(a["n_push"] for a in agg),
        mean_pnl60=(round(ps / nm, 4) if nm else None), sum_pnl60=round(ps, 3),
        day_block_ci95=_boot_ci(dm), day_means=[round(x, 4) for x in dm], days=len(dm),
        hit5=sum(a["hit5"] for a in agg),
        hit5_rate=(round(sum(a["hit5"] for a in agg) / nm * 100, 2) if nm else None),
        prospective_n=sum(a["prosp"] for a in agg), chase_n=sum(a["chase"] for a in agg),
        neutral_n=sum(a.get("neutral", 0) for a in agg),
        n_mature_neutral=sum(a.get("n_mature_neutral", 0) for a in agg),
        hit5_rate_neutral=(round(sum(a.get("n_win_neutral", 0) for a in agg)
                                / max(sum(a.get("n_mature_neutral", 0) for a in agg), 1) * 100, 2)
                          if sum(a.get("n_mature_neutral", 0) for a in agg) else None),
        chase_share=(round(sum(a["chase"] for a in agg) / n * 100, 2) if n else None),
        n_mature_prosp=nprosp, n_mature_chase=nchase,
        hit5_rate_prosp=(round(sum(a["n_win_prosp"] for a in agg) / nprosp * 100, 2) if nprosp else None),
        hit5_rate_chase=(round(sum(a["n_win_chase"] for a in agg) / nchase * 100, 2) if nchase else None),
        nofill_rate=(round(sum(a["n_nofill"] for a in agg) / n, 4) if n else None),
        gap_rate=(round(sum(a["n_gap"] for a in agg) / n, 4) if n else None))


def pair_diff_cand(days: dict) -> dict:
    """후보 전체의 **후보당 비용 차감 손익 B−A** — 일블록 95% CI(주 비교)."""
    diffs = []
    for d, v in sorted(days.items()):
        a, b = v["cand"]["A"], v["cand"]["B"]
        if not a["n_mature"] or not b["n_mature"]:
            continue
        diffs.append(b["pnl_sum"] / b["n_mature"] - a["pnl_sum"] / a["n_mature"])
    if not diffs:
        return dict(n_days=0, diff=None, ci95=None, day_diffs=[])
    return dict(n_days=len(diffs), diff=round(float(np.mean(diffs)), 4),
                day_diffs=[round(x, 4) for x in diffs], ci95=_boot_ci(diffs),
                basis="각 날의 후보당 평균 손익 차이(B−A)의 평균. 팔별 후보 집합이 다르다(전통 비교).")


def pair_diff(days: dict, sk_hi: str, sk_lo: str) -> dict:
    """같은 날의 두 스트림 '후보당 손익' 차이(hi−lo)의 일블록 95% CI.

    분모는 각 팔의 후보 수이므로, 예산 밖 후보는 0%(거래 없음)로 들어간다.
    """
    diffs = []
    for d, v in sorted(days.items()):
        a = v["days"][sk_hi]
        b = v["days"][sk_lo]
        if not a["n_cand"] or not b["n_cand"]:
            continue
        diffs.append(a["pnl_sum"] / a["n_cand"] - b["pnl_sum"] / b["n_cand"])
    if not diffs:
        return dict(n_days=0, diff=None, ci95=None)
    return dict(n_days=len(diffs), diff=round(float(np.mean(diffs)), 4),
                day_diffs=[round(x, 4) for x in diffs], ci95=_boot_ci(diffs))


def feature_compare(rows: list) -> dict:
    """오탐(잘못 고른 후보) vs 적중(사전포착 성공)의 판단 전 특징 비교 — 다음 개선 한 가지용."""
    def pick(win: bool):
        out = []
        for r in rows:
            if not alloc_any(r) or r.get("entry_epoch") is None:
                continue
            p60 = (r.get("path") or {}).get("60") or {}
            if p60.get("st") != "ok":
                continue
            if win and p60.get("hit5"):
                out.append(r)
            elif (not win) and (not p60.get("hit5")) and float(p60["pnl"]) <= 0:
                out.append(r)
        return out

    w, l = pick(True), pick(False)
    feats = ("ret60", "pos", "to60", "up_from_low_pct", "day_range_pct", "rank_key",
             "entry_wait_min", "observe_lag_sec")
    tab = {}
    for f in feats:
        wv = [r.get(f) for r in w if r.get(f) is not None]
        lv = [r.get(f) for r in l if r.get(f) is not None]
        if not wv or not lv:
            continue
        mw, ml = float(np.mean(wv)), float(np.mean(lv))
        sd = float(np.std(list(wv) + list(lv))) or 1.0
        tab[f] = dict(win_mean=round(mw, 4), loss_mean=round(ml, 4),
                      win_median=round(float(np.median(wv)), 4),
                      loss_median=round(float(np.median(lv)), 4),
                      sep_sd=round(abs(mw - ml) / sd, 4))
    best = None
    rule_feats = ("ret60", "pos", "to60", "up_from_low_pct", "day_range_pct")
    for f in rule_feats:
        if f in tab:
            if best is None or tab[f]["sep_sd"] > best[1]["sep_sd"]:
                best = (f, tab[f])
    return dict(n_win=len(w), n_false=len(l), features=tab,
                top_separator=(best[0] if best else None),
                top_sep_sd=(best[1]["sep_sd"] if best else None),
                note=("표본은 알림(예산 배정) 중 60분 경로가 성숙한 건. 오탐 = +5% 미달 & 60분 손익≤0. "
                      "next_fix 의 특징은 **규칙에 쓸 수 있는 판단 전 값**(ret60·pos·거래대금·저점대비·레인지)"
                      "중에서만 고른다(수신·관측 지연은 진단용으로 표에만 남긴다). "
                      "여기서 고른 특징은 가설이고, 규칙 수정은 다음 컷오프 이후 신규 데이터에서만 검증한다."))


def event_stats(L: dict, days: dict) -> dict:
    evs = L.get("events") or []
    out = dict(n=len(evs), by_day={}, funnel={},
               lead_median={}, captured={k: 0 for k, _, _ in STREAMS})
    for ev in evs:
        cls = ev.get("cls") or {}
        for arm in ("A", "B"):
            c = cls.get(arm)
            if c:
                out["funnel"][f"{arm}_{c}"] = out["funnel"].get(f"{arm}_{c}", 0) + 1
        for sk, _, _ in STREAMS:
            if (ev.get("cap") or {}).get(sk):
                out["captured"][sk] += 1
        d = G.kst_day(int(ev["trigger_epoch"]))
        b = out["by_day"].setdefault(d, dict(n=0, A=0, B=0))
        b["n"] += 1
        b["A"] += 1 if any((ev.get("cap") or {}).get(f"A{k}") for k in BUDGETS) else 0
        b["B"] += 1 if any((ev.get("cap") or {}).get(f"B{k}") for k in BUDGETS) else 0
        for sk in ("A5", "A10", "B5", "B10"):
            v = (ev.get("lead_min") or {}).get(sk)
            if v is not None:
                out["lead_median"].setdefault(sk, []).append(float(v))
    out["lead_median"] = {k: _median(v) for k, v in out["lead_median"].items()}
    out["missed"] = {sk: out["n"] - out["captured"][sk] for sk, _, _ in STREAMS}
    return out


def compute_stats(L: dict) -> dict:
    days = merge_days(L)
    rows = L.get("rows") or []
    fwd = [r for r in rows if r.get("cohort") == "forward"]
    pre = [r for r in rows if r.get("cohort") == "pre_reg_backfill"]
    streams = {sk: stream_stats(days, sk, arm) for sk, arm, _ in STREAMS}
    candA = candidate_stats(days, "A")
    candB = candidate_stats(days, "B")
    ev = event_stats(L, days)
    compare = dict(
        B_minus_A_candidate=pair_diff_cand(days),
        B_minus_A_5=pair_diff(days, "B5", "A5"),
        B_minus_A_10=pair_diff(days, "B10", "A10"),
        note=("주 비교 = **후보당(B−A)** — 예산과 무관한 후보 전체의 60분 비용 차감 손익을 날마다 차이낸 뒤 "
              "일블록 95% CI 를 본다. 예산 스트림(B5−A5·B10−A10)은 알림 후보당(예산 밖 후보 0%)이다."))
    mat = maturity(candA, candB, ev)
    return dict(counts=dict(
        rows=len(rows), forward=len(fwd), pre_reg=len(pre),
        candidates_A=candA["n"], candidates_B=candB["n"], alerts_any=sum(1 for r in fwd if alloc_any(r)),
        no_fill=sum(1 for r in fwd if r["status"] == "no_fill"),
        receipt_unknown=sum(1 for r in fwd if r.get("receipt_epoch") is None),
        late_observe_5min=sum(1 for r in fwd if (r.get("observe_lag_sec") or 0) > 300),
        events=ev["n"]),
        streams=streams, candidates=dict(A=candA, B=candB), compare=compare,
        events=ev, feature_compare=feature_compare(fwd), maturity=mat,
        days=sorted(days.keys()))


def maturity(candA: dict, candB: dict, ev: dict) -> dict:
    c1 = bool((candA.get("n_mature") or 0) >= VERIFY_PLAN["min_matured_candidates"]
              and (candB.get("n_mature") or 0) >= VERIFY_PLAN["min_matured_candidates"])
    c2 = bool(min(candA.get("days") or 0, candB.get("days") or 0) >= VERIFY_PLAN["min_time_blocks"])
    crit = [dict(k="① 각 팔 성숙 후보 500건", ok=c1,
                 value=dict(A=candA.get("n_mature"), B=candB.get("n_mature")),
                 need=VERIFY_PLAN["min_matured_candidates"]),
            dict(k="② 독립 일블록 5개", ok=c2,
                 value=dict(A=candA.get("days"), B=candB.get("days")),
                 need=VERIFY_PLAN["min_time_blocks"])]
    return dict(criteria=crit, verdict_ready=all(c["ok"] for c in crit),
                note="③~⑥(비교 CI·포착 구성·오탐·결손)은 summary 판정부에서 계산한다. "
                     "전부 충족해야 '판정 검토 가능'이고 그 전에는 전진검증 중 · 비거래.")


def verdict_block(st: dict) -> dict:
    s = st["streams"]
    ca, cb = st["candidates"]["A"], st["candidates"]["B"]
    cmpc = st["compare"]["B_minus_A_candidate"]
    cmp5 = st["compare"]["B_minus_A_5"]
    cmp10 = st["compare"]["B_minus_A_10"]
    c1 = bool((ca.get("n_mature") or 0) >= VERIFY_PLAN["min_matured_candidates"]
              and (cb.get("n_mature") or 0) >= VERIFY_PLAN["min_matured_candidates"])
    c2 = bool(min(ca.get("days") or 0, cb.get("days") or 0) >= VERIFY_PLAN["min_time_blocks"])
    c3 = bool((cmpc.get("ci95") or [None])[0] is not None and cmpc["ci95"][0] > 0)
    c4 = bool((cb.get("hit5_rate_prosp") or -1) >= (ca.get("hit5_rate_prosp") or 0)
              and (cb.get("chase_share") or 0) <= 50.0)
    c5 = bool((cb.get("n_mature") or 0) > 0 and
              (cb.get("mean_pnl60") is not None) and (ca.get("mean_pnl60") is not None) and
              float(cb["mean_pnl60"]) >= float(ca["mean_pnl60"]) - VERIFY_PLAN["max_pnl_gap_pct"])
    c6 = bool((cb.get("n") or 0) > 0 and (cb.get("nofill_rate") or 0) < 0.5
              and (cb.get("gap_rate") or 0) < 0.5
              and (ca.get("n") or 0) > 0 and (ca.get("nofill_rate") or 0) < 0.5)
    crit = [
        dict(k="① 각 팔 성숙 후보 500건", ok=c1,
             value=dict(A=ca.get("n_mature"), B=cb.get("n_mature"))),
        dict(k="② 독립 일블록 5개", ok=c2, value=dict(A=ca.get("days"), B=cb.get("days"))),
        dict(k="③ 후보당 B−A 일블록 CI 하한>0", ok=c3,
             value=dict(diff=cmpc.get("diff"), ci95=cmpc.get("ci95"), n_days=cmpc.get("n_days"))),
        dict(k="④ B 사전포착 적중 ≥ A · 추격 ≤ 50%", ok=c4,
             value=dict(A_prosp_hit5=ca.get("hit5_rate_prosp"), B_prosp_hit5=cb.get("hit5_rate_prosp"),
                        A_all_hit5=ca.get("hit5_rate"), B_all_hit5=cb.get("hit5_rate"),
                        B_chase_share=cb.get("chase_share"))),
        dict(k="⑤ B 후보당 손익 ≥ A − 0.05%p", ok=c5,
             value=dict(A=ca.get("mean_pnl60"), B=cb.get("mean_pnl60"))),
        dict(k="⑥ B 미체결·결손 < 50%", ok=c6,
             value=dict(nofill_rate=cb.get("nofill_rate"), gap_rate=cb.get("gap_rate"))),
    ]
    return dict(criteria=crit, verdict_ready=all(c["ok"] for c in crit),
                tier=("판정 검토 가능" if all(c["ok"] for c in crit) else TIER),
                hold_rule=VERIFY_PLAN["hold_rule"],
                budget_note=("예산 스트림(5·10건/일)은 하루 10건 상한 때문에 성숙 알림이 10일당 100건 "
                             "남짓이다 — 후보당·알림당을 나란히 읽고, 알림 스트림 판정은 누적을 기다린다."))


# ---------------------------------------------------------------- tick
def tick(state_dir: str, asof=None, max_markets=None) -> dict:
    t0 = time.monotonic()
    os.makedirs(state_dir, exist_ok=True)
    now = int(asof) if asof else now_s()
    L = load_state(state_dir, now)
    L["tick_count"] = int(L.get("tick_count") or 0) + 1
    res = dict(status="ok", markets=0, new=0, common_reject=0, cooldown_skip=0, filled=0,
               no_fill=0, path_done=0, events=0, sec=0.0, scan_sec=0.0, pos_sec=0.0)
    con = con_micro = None
    try:
        con, con_path = pick_conn()
        try:
            con_micro = _connect(MICRO_DB) if os.path.exists(MICRO_DB) else None
        except sqlite3.Error:
            con_micro = None
        markets = markets_of(con)
        if max_markets:
            markets = markets[:int(max_markets)]
        res["markets"] = len(markets)
        cursor = L.get("cursor") or {}
        last_cand = L.setdefault("last_cand", {"A": {}, "B": {}})
        fwd_ep = int(L.get("forward_epoch") or now)
        new_rows = []
        new_events = []

        # ---- 1) 신규 봉 스캔: A·B 두 팔을 같은 입력으로 평가 --------------------
        t_scan = time.monotonic()
        for m in markets:
            lb = latest_bar(con, m)
            if not lb:
                continue
            last_ep = min(lb[0], now - 60)      # asof 기준 상한(마감된 봉만)
            prev = cursor.get(m)
            prev_ep = G.parse_utc(prev) if prev else 0
            if last_ep <= prev_ep:
                continue
            eval_from = prev_ep if prev_ep else now - 900
            lo = min(eval_from, last_ep) - 62 * 60
            bars = load_market(con, m, lo, last_ep)
            cursor[m] = G.utc_str(last_ep)
            if not bars or len(bars["ts"]) < 62:
                continue
            ts = bars["ts"]
            rv = receipts_for(con, m, int(ts[0]), int(ts[-1]))
            recv = np.array([rv.get(int(t), -1) for t in ts], np.int64)
            idxs = np.flatnonzero(ts > eval_from)
            for i in idxs:
                i = int(i)
                bar_ep = int(ts[i])
                if bar_ep < now - 26 * 3600:
                    continue
                fB = gen3_features_ab(ts, bars["high"], bars["low"], bars["close"], bars["vol"], i, "B")
                if fB is None:
                    res["common_reject"] += 1
                    continue
                fA = gen3_features_ab(ts, bars["high"], bars["low"], bars["close"], bars["vol"], i, "A")
                # 30분 쿨다운은 **팔별 후보 생성 단계**에 적용한다(운영 GEN3와 같은 위치).
                arms, a_block, b_block = [], None, None
                if fA is None:
                    a_block = "ret60"
                elif bar_ep - int(last_cand["A"].get(m) or -10 ** 12) < COOLDOWN_SEC:
                    a_block = "cooldown"
                else:
                    arms.append("A")
                if bar_ep - int(last_cand["B"].get(m) or -10 ** 12) >= COOLDOWN_SEC:
                    arms.append("B")
                elif "B" not in arms:
                    res["cooldown_skip"] = int(res.get("cooldown_skip") or 0) + 1
                    b_block = "cooldown"
                    continue
                else:
                    b_block = "cooldown"
                for arm in arms:
                    last_cand[arm][m] = bar_ep
                rvi = int(recv[i])
                recv_ep = rvi if rvi >= 0 else None
                feats = dict(fB)
                if fA is not None:
                    feats.update(fA)
                feats["signal_close"] = float(bars["close"][i])
                new_rows.append(make_row(L, m, bar_ep, feats, arms, recv_ep, now, fwd_ep,
                                         feats["turnover_60m_krw"], a_block=a_block, b_block=b_block))
            # 급등 사건(놓친 급등 산출용)
            last_ev = 0
            for e in (L.get("events") or []):
                if e.get("market") == m:
                    last_ev = max(last_ev, int(e["trigger_epoch"]))
            for trig in surge_triggers(ts, bars["high"], bars["low"], int(eval_from) + 1, last_ev, now):
                trig["market"] = m
                new_events.append(trig)
                res["events"] += 1
        # 회차 안 순위 순서로 온라인 예산 배정
        allocate(L, new_rows, now)
        L["rows"].extend(new_rows)
        L["events"].extend(new_events)
        L["cursor"] = cursor
        L["last_cand"] = last_cand
        res["new"] = len(new_rows)
        res["alloc"] = {sk: sum(1 for r in new_rows if r["alloc"].get(sk)) for sk, _, _ in STREAMS}
        res["scan_sec"] = round(time.monotonic() - t_scan, 2)

        # ---- 2) 체결·15·30·60분 경로 ---------------------------------------------
        t_pos = time.monotonic()
        for r in L["rows"]:
            if r.get("cohort") == "retro":
                continue
            if r.get("entry_epoch") is None:
                if r.get("status") == "awaiting_fill":
                    s = resolve_fill(r, con, con_micro, now)
                    if s == "filled":
                        res["filled"] += 1
                    elif s == "no_fill":
                        res["no_fill"] += 1
                continue
            res["path_done"] += resolve_path(r, con, now)
        update_events(L, L["events"], now)
        res["pos_sec"] = round(time.monotonic() - t_pos, 2)

        # ---- 3) 집계 ------------------------------------------------------------
        L["stats"] = compute_stats(L)
        st = L["stats"]
        L["lock_streak"] = 0
        res["forward"] = st["counts"]["forward"]
        res["pre_reg"] = st["counts"]["pre_reg"]
        res["mature"] = {sk: st["streams"][sk]["n_mature"] for sk, _, _ in STREAMS}
        res["sec"] = round(time.monotonic() - t0, 2)
        L["last_tick_at"] = G.iso_kst(now)
        L["last_status"] = res
        pend = os.path.join(state_dir, "verdict_pending.json")
        if st["maturity"]["verdict_ready"] and not os.path.exists(pend):
            save_json(pend, dict(at=G.iso_kst(now), rule_id=RULE_ID,
                                 maturity=st["maturity"], compare=st["compare"],
                                 candidates=st["candidates"], streams=st["streams"],
                                 note="전진 표본이 판정 최소선에 도달 — 판정 검토 1회. 검토 뒤 이 파일을 지우면 다시 quiet."))
            res["verdict_due"] = True
        _compact(state_dir, L, now)
        save_json(state_path(state_dir), L)
        log_line(state_dir,
                 f"{G.iso_kst(now)} status=ok mkt={res['markets']} new={res['new']} "
                 f"fill={res['filled']} nofill={res['no_fill']} path={res['path_done']} "
                 f"ev={res['events']} fwd={res['forward']} pre={res['pre_reg']} "
                 f"mA={res['mature']['A10']} mB={res['mature']['B10']} "
                 f"scan={res['scan_sec']}s pos={res['pos_sec']}s sec={res['sec']}s")
    except sqlite3.OperationalError as exc:
        res["status"] = "skipped_lock"
        res["note"] = str(exc)[:160]
        res["sec"] = round(time.monotonic() - t0, 2)
        res["lock_streak"] = int(L.get("lock_streak") or 0) + 1
        L["lock_streak"] = res["lock_streak"]
        L["last_status"] = res
        log_line(state_dir, f"{G.iso_kst(now)} status=skipped_lock streak={res['lock_streak']} {res['note']}")
        try:
            save_json(state_path(state_dir), L)
        except OSError:
            pass
    except Exception as exc:
        res["status"] = "error"
        res["error"] = f"{type(exc).__name__}: {exc}"[:400]
        res["sec"] = round(time.monotonic() - t0, 2)
        L["last_status"] = res
        log_line(state_dir, f"{G.iso_kst(now)} status=error {res['error']}")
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
    """오래된 행·사건을 일별 집계로 접어 state 를 가볍게 유지한다(원시 행은 jsonl 로).

    컷은 KST 자정 경계라 한 일자가 통째로 이동한다(반만 이동해 집계가 겹치는 일이 없다).
    """
    cut = G.kst_midnight(now) - (KEEP_DAYS - 1) * 86400
    keep, move = [], []
    for r in L.get("rows") or []:
        if int(r["signal_epoch"]) < cut:
            move.append(r)
        else:
            keep.append(r)
    if move:
        with open(os.path.join(state_dir, "rows_archive.jsonl"), "a", encoding="utf-8") as fh:
            for r in move:
                fh.write(json.dumps(r, ensure_ascii=False) + "\n")
        # 옮기기 전에 일별 집계를 확정한다.
        agg = day_agg_from_rows(move)
        da = L.setdefault("daily_agg", {})
        for d, v in agg.items():
            da[d] = v
        ac = L.get("archive_counts") or dict(n=0)
        ac["n"] = int(ac.get("n") or 0) + len(move)
        ac["at"] = G.iso_kst(now)
        L["archive_counts"] = ac
        L["rows"] = keep
    ecut = G.kst_midnight(now) - (EVENT_KEEP_DAYS - 1) * 86400
    evs = L.get("events") or []
    ke, me = [], []
    for e in evs:
        (me if int(e["trigger_epoch"]) < ecut else ke).append(e)
    if me:
        with open(os.path.join(state_dir, "events_archive.jsonl"), "a", encoding="utf-8") as fh:
            for e in me:
                fh.write(json.dumps(e, ensure_ascii=False) + "\n")
        # 사건 누적은 일별 집계에 숫자로 남긴다.
        da = L.setdefault("daily_agg", {})
        for e in me:
            d = G.kst_day(int(e["trigger_epoch"]))
            if d not in da or not da[d].get("days"):
                da.setdefault(d, empty_day_agg())
            ev = da[d].setdefault("ev", dict(n=0, capA=0, capB=0, cls={}))
            ev["n"] += 1
            if any((e.get("cap") or {}).get(f"A{k}") for k in BUDGETS):
                ev["capA"] += 1
            if any((e.get("cap") or {}).get(f"B{k}") for k in BUDGETS):
                ev["capB"] += 1
        L["events"] = ke
    # 오래된 예산 카운터 정리
    for d in list((L.get("day_alloc") or {}).keys()):
        if d < G.kst_day(now - 3 * 86400):
            L["day_alloc"].pop(d, None)


# ---------------------------------------------------------------- summary
def _retro_ref(state_dir: str):
    """`state/retro_probe.json`(과거 24h 재계산) 에서 요약만 뽑는다 — 판정 표본 아님."""
    p = os.path.join(state_dir, "retro_probe.json")
    if not os.path.exists(p):
        return None
    try:
        R = load_json(p)
    except Exception:
        return None
    keep = ("n", "n_mature", "mean_pnl60", "day_block_ci95", "hit5_rate",
            "hit5_rate_prosp", "prospective_n", "n_mature_prosp", "chase_n", "chase_share",
            "neutral_n", "n_mature_neutral", "hit5_rate_neutral", "nofill_rate", "gap_rate")
    return dict(
        built_at=R.get("generated_at"), window=R.get("window"), counts=R.get("counts"),
        candidates={k: {kk: (R.get("candidates") or {}).get(k, {}).get(kk) for kk in keep}
                    for k in ("A", "B")},
        streams={sk: {kk: (R.get("streams") or {}).get(sk, {}).get(kk) for kk in
                      ("n_alerts", "n_mature", "mean_pnl60", "per_candidate_pnl60",
                       "hit5_rate", "false_alarm_rate", "lead_median_min", "nofill_rate")}
                 for sk in ("A5", "A10", "B5", "B10")},
        compare=R.get("compare"), events=R.get("events"), feature_compare=R.get("feature_compare"),
        note=("과거 24h 재계산(같은 실행기·5분 회차). **판정 표본이 아니고 전진 집계에 들어가지 않는다.**"))


def summary(state_dir: str, out_path: str = SUMMARY_OUT, write: bool = True) -> dict:
    L = load_state(state_dir, now_s())
    st = compute_stats(L)
    vb = verdict_block(st)
    fc = st["feature_compare"]
    d = dict(
        rule_id=RULE_ID, version=VERSION, generated_at=G.iso_kst(), as_of=L.get("last_tick_at"),
        tier=vb["tier"], verdict_ready=vb["verdict_ready"], criteria=vb["criteria"],
        definition=("A = GEN3 현행 후보(pos≤0.15 & ret60≤−1.5% & 60분 거래대금≥1,000만원). "
                    "B = A 에서 ret60 조건만 제거(pos≤0.15 & 60분 거래대금≥1,000만원). "
                    "순위(60분 거래대금)·30분 쿨다운·비용은 동일. 예산은 온라인 순차 5건/일·10건/일."),
        config=L.get("config"), verify_plan=L.get("verify_plan"),
        forward_epoch=L.get("forward_epoch"), forward_epoch_kst=L.get("forward_epoch_kst"),
        forward_epoch_basis=L.get("forward_epoch_basis"), registered_epoch=L.get("registered_epoch"),
        cohort_migration=L.get("cohort_migration"),
        last_tick_at=L.get("last_tick_at"), tick_count=L.get("tick_count"),
        counts=st["counts"], streams=st["streams"], candidates=st["candidates"],
        compare=st["compare"], events=st["events"], feature_compare=fc,
        days=st["days"], archive_counts=L.get("archive_counts"),
        next_fix=dict(
            top_separator=fc.get("top_separator"), sep_sd=fc.get("top_sep_sd"),
            text=("오탐 %s건 vs 적중 %s건에서 판단 전 특징 중 가장 크게 갈린 것은 `%s`(표준화 간격 %s). "
                  "다음 개선 후보는 이 특징에 문턱을 두는 규칙 하나이며, 검증은 04시 컷오프 **이후 "
                  "신규 데이터**에서만 한다(현 표본 재사용 금지)."
                  % (fc.get("n_false"), fc.get("n_win"), fc.get("top_separator"), fc.get("top_sep_sd")))
            if fc.get("top_separator") else "표본이 더 필요해 다음 개선 후보를 아직 정하지 않았다.",
            missed_funnel=st["events"].get("funnel"),
            missed_by_stream=st["events"].get("missed")),
        group_view={sk: dict(            n_matured=v["n_mature"], n_pending=v["n_immature"], n_nofill=v["n_nofill"],
            n_gap=v["n_gap"], mean_pct=v["mean_pnl60"], ci95=v["day_block_ci95"],
            per_candidate_pct=v["per_candidate_pnl60"], hit5_rate=v["hit5_rate"],
            hit5_rate_prosp=v["hit5_rate_prosp"], hit5_rate_chase=v["hit5_rate_chase"],
            n_mature_prosp=v["n_mature_prosp"], n_mature_chase=v["n_mature_chase"],
            chase_share=v["chase_share"], false_alarm_rate=v["false_alarm_rate"],
            lead_median_min=v["lead_median_min"], days=v["days"],
            mfe_mean=v["mfe_mean"], mae_mean=v["mae_mean"])
            for sk, v in st["streams"].items()},
        state_file=os.path.relpath(state_path(state_dir), WS),
        retro_probe=_retro_ref(state_dir),
        note=("Shadow 전용 — 텔레그램 발송 없음, 원장·예약·동결 전략 무수정. "
              "판정은 등록 이후 전진(forward) 표본만. 예산 밖 후보는 '후보당 손익'에서 0%(거래 없음)로 계산."))
    if write:
        os.makedirs(os.path.dirname(out_path), exist_ok=True)
        save_json(out_path, d)
    return d


# ---------------------------------------------------------------- selftest
def selftest(days: int = 1, asof=None) -> dict:
    """A 팔 특징이 동결 함수(G.gen3_features)와 **완전히 같은지** 실데이터로 대조한다."""
    now = int(asof) if asof else now_s()
    con, path = pick_conn()
    out = dict(db=os.path.basename(path), checked=0, a_mismatch=0, b_extra=0, examples=[])
    try:
        for m in markets_of(con)[:60]:
            bars = load_market(con, m, now - days * 86400 - 86400, now)
            if not bars or len(bars["ts"]) < 200:
                continue
            ts = bars["ts"]
            for i in np.flatnonzero(ts > now - days * 86400)[::17]:
                i = int(i)
                fa = gen3_features_ab(ts, bars["high"], bars["low"], bars["close"], bars["vol"], i, "A")
                fg = G.gen3_features(ts, bars["high"], bars["low"], bars["close"], bars["vol"], i)
                fb = gen3_features_ab(ts, bars["high"], bars["low"], bars["close"], bars["vol"], i, "B")
                out["checked"] += 1
                if (fa is None) != (fg is None):
                    out["a_mismatch"] += 1
                    if len(out["examples"]) < 5:
                        out["examples"].append(dict(market=m, i=i, ab=bool(fa), frozen=bool(fg)))
                    continue
                if fa is not None:
                    for k in ("intraday_pos", "ret_60m_pct", "turnover_60m_krw", "day_high", "day_low"):
                        if abs(float(fa[k]) - float(fg[k])) > 1e-9 * max(1.0, abs(float(fg[k]))):
                            out["a_mismatch"] += 1
                            if len(out["examples"]) < 5:
                                out["examples"].append(dict(market=m, i=i, key=k,
                                                            a=fa[k], frozen=fg[k]))
                            break
                elif fb is not None:
                    out["b_extra"] += 1
    finally:
        try:
            con.close()
        except Exception:
            pass
    out["ok"] = (out["a_mismatch"] == 0)
    return out


# ---------------------------------------------------------------- main
def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["tick", "summary", "selftest"])
    ap.add_argument("--state", default=os.path.join(ACTION_DIR, "state"))
    ap.add_argument("--asof", type=int, default=None)
    ap.add_argument("--out", default=SUMMARY_OUT)
    ap.add_argument("--max-markets", type=int, default=None)
    ap.add_argument("--days", type=int, default=1)
    ap.add_argument("--no-write", action="store_true")
    a = ap.parse_args(argv)
    if a.cmd == "tick":
        out = tick(a.state, asof=a.asof, max_markets=a.max_markets)
        print(json.dumps(out, ensure_ascii=False))
        if out.get("status") == "error":
            return 2
        if int(out.get("lock_streak") or 0) >= 3:
            return 2
        if out.get("verdict_due"):
            return 0
        return 1
    if a.cmd == "selftest":
        print(json.dumps(selftest(a.days, a.asof), ensure_ascii=False))
        return 0
    print(json.dumps(summary(a.state, a.out, write=not a.no_write), ensure_ascii=False, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
