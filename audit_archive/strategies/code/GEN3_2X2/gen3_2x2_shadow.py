#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GEN3 2×2(−15% · 120분/24시간) Shadow — 비거래·관측 전용.

사용자님 2026-11-28 14:53 KST 지시(「P101 철회 및 GEN3 전진검증」 2~5항)의 실행기.
5분마다 한 회차씩 Python 단독으로 돌린다(AI 호출 0원). 실주문·추천발송·원장수정 없음.

네 군을 **같은 진입·같은 비용**에서 동시에 기록한다(문턱 −15.0% 고정, −10/−20·R2 결합 제외).
  A : GEN3 후보 전체 × 120분 고정 청산
  B : GEN3 후보 전체 × 24시간(1,440분) 고정 청산
  C : GEN3 후보 중 직전 24h 고점 대비 −15.0% 이하 × 120분
  D : 같은 −15.0% 조건 × 24시간
주 비교는 **D − A**(전체 후보당 비용 차감 손익). C−A·D−B 는 필터 효과, B−A·D−C 는 보유기간 효과.

인과 규약(동결, `research/gen3_causal_common.py` 와 공유)
  · 24h 고점 = 판단 시각 t 까지 마감(bar_ts+60 ≤ t)되고 최초 수신(bar_receipts.received_at ≤ t)된 봉만,
    신호봉 제외 직전 1,440분.  disc = close/hi24 − 1.
  · GEN3 후보 = 당일 레인지 하단 15% & 같은 KST 일자 60분 수익률 ≤ −1.5% & 60분 거래대금 ≥ 1,000만원.
  · 신호 ID = G3X2-{market}-{bar_epoch}. 연구 코드와 같은 수신 로그에서 같은 값이 나와야 한다.
  · 진입 = 판단 시각 이후 시작하는 첫 1분봉 시가(소급 체결 없음). 15분 안에 봉이 없으면 no_fill.
  · 비용 = 수수료 편도 0.05% + 슬리피지 편도 0.05%(왕복 ≈ 0.20%). 호가가 관측되면 슬리피지 대신
    실제 스프레드 절반(둘 중 큰 값, 더하지 않음 — 중복 차감 금지).
  · 호가: `upbit_micro.db:micro_5m`(5분 스냅숏)의 spread_bp·매수잔량5단·호가비율. 매도 잔량은
    저장되지 않으므로 매수잔량 5단을 두께 프록시로 쓰고 `ask_depth_available=false` 로 표시한다.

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
import gen3_causal_common as G  # noqa: E402

UP_STATE = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state")
UP_DB = os.path.join(UP_STATE, "upbit_1m.db")
UP_DB_RO = os.path.join(UP_STATE, "upbit_1m.replica.db")
MICRO_DB = os.path.join(UP_STATE, "upbit_micro.db")
GEN3_LEDGER = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state",
                           "forward_trades_gen3.json")
SUMMARY_OUT = os.path.join(WS, "research", "evaluation_summaries",
                           "gen3_2x2_shadow_latest.json")

VERSION = "gen3_2x2/1.1.0"
RULE_ID = G.RULE_ID
TIER = "전진검증 중 · 비거래"

# 전진 기준 시각(2026-11-28 16:07 지시 2항 — 등록 전 백필 분리).
#   플랫폼 등록 기록(meta.json registered_at = 2026-11-28T06:14:46.431707Z) = 15:14:46 KST.
#   준비 단계 시험 tick 이 만든 상태 파일의 registered_epoch(15:06:52)는 전진 기준이 아니다.
FORWARD_EPOCH = 1795846486          # 2026-11-28 15:14:46 KST(등록)
FORWARD_EPOCH_BRIEF = 1795846531    # 지시서 표기 15:15:31 KST — 두 값 사이에 마감된 봉이 없어 분류 동일
MTM_STEP_SEC = 300                  # 평가손익 포함 자본곡선 표본 간격(5분)

COLD_START_SEC = 900            # 첫 관측(등록 직후) 평가 구간 — 과거 봉 소급 진입 금지
ENTRY_MAX_WAIT_MIN = 15         # GEN3 PENDING_MAX_SEC(900초)와 동일
EXIT_STALE_SEC = 6 * 3600       # 만기 후 6시간까지 봉이 없으면 마지막 종가로 종결(지연 표기)
SLOT_CAPS = (3,)                # 3슬롯 자본곡선(동일 초기자본)
INITIAL_CAPITAL = 100.0
ALERT_BUDGETS = (1, 3, 5, 10)   # 동일 알림 예산 비교
TARGET_UP_PCT = 5.0             # 포착·선행시간 기준(+5% 도달)

VERIFY_PLAN = dict(
    min_common_matured=200, min_time_blocks=10, progress_check_days=7,
    criteria=[
        "① 공통 성숙 후보 200건 이상(D 체결 표본 포함)",
        "② 독립 시간 블록(KST 일) 10개 이상",
        "③ D − A 일블록 부트스트랩 95% CI 하한 > 0",
        "④ D 비용 차감 평균 > 0",
        "⑤ D 미체결률 50% 미만(체결 표본이 결론을 지탱)",
    ],
    note="7일은 진행 점검용. D 의 체결 표본이 부족하면 판정을 유보한다. "
         "+2.81%(−15%·24h)는 149건의 **과거 모의** 결과이며 전진 근거가 아니다.")


# ---------------------------------------------------------------- 공통
def now_s() -> int:
    return int(time.time())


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


# ---------------------------------------------------------------- DB
def _connect(path: str):
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=8)
    con.execute("pragma busy_timeout=8000")
    con.execute("pragma cache_size=-65536")
    return con


PROBE_MARKETS = ("KRW-BTC", "KRW-ETH", "KRW-XRP", "KRW-SOL", "KRW-DOGE")
FRESH_WINDOW_SEC = 1800


def _probe_epochs(con) -> tuple[int, int]:
    """(봉 최신, 수신영수증 최신) — 액체 종목 몇 개와 PK 인덱스만 본다(전 종목 스캔 없음)."""
    latest = 0
    recv = 0
    for m in PROBE_MARKETS:
        try:
            row = con.execute("select max(ts_utc) from candles_1m where market=?", (m,)).fetchone()
        except sqlite3.Error:
            row = None
        if row and row[0]:
            ep = G.parse_utc(row[0])
            if ep > latest:
                latest = ep
        try:
            row = con.execute("select max(bar_ts) from bar_receipts where market=?", (m,)).fetchone()
        except sqlite3.Error:
            row = None
        if row and row[0]:
            v = int(row[0])
            if v > recv:
                recv = v
    return latest, recv


def pick_conn():
    """평시 tick 연결 — 최신 봉과 **bar_receipts** 가 모두 신선한 DB 를 고른다.

    종전에는 KRW-BTC 한 종목의 최신 봉만 보았다. BTC 수집이 잠깐 빌 때(2026-11-28 15:14 정지)
    원본이 '납음'으로 판정돼 **bar_receipts 가 비어 있는 복제본**으로 넘어가고, 그 순간 판단
    시각이 봉 마감으로 되돌아가 소급 체결(관측 전 봉 시가)이 생겼다(실측: 신규 38건 중
    20건 receipt 없음·36건 backfilled). 그래서 ① 액체 종목 몇 개의 최신 봉 ② bar_receipts
    최신을 함께 보고, 둘 다 신선한 DB 를 우선한다(둘 다 안 되면 봉이 신선한 쪽).
    """
    cands = []
    for p in (UP_DB, UP_DB_RO):
        if not os.path.exists(p):
            continue
        try:
            con = _connect(p)
        except sqlite3.Error:
            continue
        latest, recv = _probe_epochs(con)
        now = now_s()
        cands.append(dict(path=p, con=con,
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
    raise RuntimeError("upbit 1분봉 DB 없음")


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


def receipts_for(con, market: str, lo_ep: int, hi_ep: int):
    """구간 봉들의 최초 수신 시각 배열(봉 ts 기준). 없으면 −1."""
    try:
        rows = con.execute("select bar_ts,received_at from bar_receipts "
                           "where market=? and bar_ts>=? and bar_ts<=?",
                           (market, int(lo_ep), int(hi_ep))).fetchall()
    except sqlite3.Error:
        rows = []
    d = {int(a): int(b) for a, b in rows}
    return d


# ---------------------------------------------------------------- 호가(micro)
def micro_at(con_micro, market: str, ep: int):
    """ep 에 가장 가까운 5분 호가 스냅숏. 반환 (row_dict, age_sec) 또는 (None, None)."""
    if con_micro is None:
        return None, None
    try:
        rows = con_micro.execute(
            "select ts,spread_bp10,bar_top5_bp,bar_all_bp,bid_depth5_krw,buy_ratio_bp "
            "from micro_5m where market=? and ts between ? and ? order by abs(ts-?) limit 1",
            (market, int(ep) - G.BOOK_STALE_SEC, int(ep) + 120, int(ep))).fetchone()
    except sqlite3.Error:
        return None, None
    if not rows:
        return None, None
    ts = int(rows[0])
    return dict(ts=ts, spread_bp=((float(rows[1]) / 10.0) if rows[1] is not None else None),
                top5_bp=rows[2], all_bp=rows[3],
                bid_depth5_krw=rows[4], buy_ratio_bp=rows[5]), abs(int(ep) - ts)


def book_view(row: dict | None, age: int | None) -> dict:
    """호가 관측 상태·참여율·체결위험. 매도 잔량은 원천에 없으므로 매수5단을 두께 프록시로 쓴다."""
    if row is None:
        return dict(book_state="missing", book_age_sec=None, spread_bp=None, top5_bp=None,
                    bid_depth5_krw=None, participation_pct=None, fill_risk=None,
                    ask_depth_available=False, size_proxy_ok=None)
    state = "observed" if (age is not None and age <= G.BOOK_MAX_AGE_SEC) else "stale"
    depth = row.get("bid_depth5_krw")
    part = (G.ORDER_KRW / float(depth) * 100.0) if depth else None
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
                top5_bp=row.get("top5_bp"), bid_depth5_krw=depth,
                participation_pct=(round(part, 2) if part is not None else None),
                fill_risk=risk, ask_depth_available=False,
                size_proxy_ok=(None if part is None else bool(part < 100)))


# ---------------------------------------------------------------- 상태
def state_path(state_dir: str) -> str:
    return os.path.join(state_dir, "gen3_2x2_shadow.json")


def new_state(reg_ep: int) -> dict:
    return dict(
        version=VERSION, rule_id=RULE_ID, tier=TIER,
        config=dict(
            universe="업비트 KRW 전 종목(fetch_log, KRW-USDT/USDC 제외)",
            gen3="pos<=0.15 (KST 00:00 누적 레인지) & ret60<=-1.5% & 60분거래대금>=1,000만원, 30분 쿨다운",
            highs="직전 1,440분 고점(신호봉 제외) — t 까지 마감·최초수신 봉만",
            filter_pct=G.DISC_THR_PCT, excluded=("-10%", "-20%", "R2 결합"),
            entry=f"판단 이후 시작 첫 1분봉 시가, {ENTRY_MAX_WAIT_MIN}분 내 미체결은 no_fill",
            hold_a_min=G.HOLD_A_MIN, hold_b_min=G.HOLD_B_MIN,
            cost="수수료 0.05%/편도 + 슬리피지 0.05%/편도(호가 관측 시 스프레드 절반과 max, 중복차감 없음)",
            order_krw_assumed=G.ORDER_KRW, slot_caps=list(SLOT_CAPS),
            initial_capital=INITIAL_CAPITAL, alert_budgets=list(ALERT_BUDGETS),
            book_source="upbit_micro.db:micro_5m(5분) — 매도잔량 미저장, 매수5단 깊이를 프록시로 사용"),
        verify_plan=VERIFY_PLAN,
        registered_at=G.iso_kst(reg_ep), registered_epoch=int(reg_ep),
        tick_count=0, last_tick_at=None, last_status=None,
        cursor={}, last_sig={}, obs=[], stats={}, retro_summary=None, archive_counts=None)


def _migrate_cohorts(L: dict, fwd_ep: int = FORWARD_EPOCH) -> int:
    """등록 전 백필 분리(2026-11-28 16:07 지시 2항).

    `forward` = **등록 시각 이후에 마감된 신호봉**만. 그 이전에 마감된 봉은 준비 단계
    cold-start 백필이므로 `pre_reg_backfill` 로 옮겨 판정·전진 집계에서 뺀다
    (등록 뒤에 관측됐더라도 신호봉이 등록 전에 마감됐으면 전진이 아니다).
    retro cohort 는 손대지 않는다. 멱등.
    """
    moved = 0
    for o in L.get("obs") or []:
        if o.get("cohort") == "retro":
            continue
        bc = int(o.get("bar_close_epoch") or 0)
        want = "forward" if bc >= int(fwd_ep) else "pre_reg_backfill"
        if o.get("cohort") != want:
            o["cohort_before_migration"] = o.get("cohort")
            o["cohort"] = want
            moved += 1
        if want == "pre_reg_backfill" and o.get("capture") != "pre_reg_backfill":
            o["capture_before_migration"] = o.get("capture")
            o["capture"] = "pre_reg_backfill"
    return moved


def load_state(state_dir: str, reg_ep: int) -> dict:
    p = state_path(state_dir)
    L = None
    if os.path.exists(p):
        try:
            L = load_json(p)
        except Exception:
            os.replace(p, p + ".corrupt")
    if L is None:
        L = new_state(reg_ep)
    if int(L.get("forward_epoch") or 0) != int(FORWARD_EPOCH):
        moved = _migrate_cohorts(L)
        L["forward_epoch"] = int(FORWARD_EPOCH)
        L["forward_epoch_kst"] = G.iso_kst(FORWARD_EPOCH)
        L["forward_epoch_basis"] = (
            "플랫폼 등록 기록 meta.json registered_at=2026-11-28T06:14:46Z(15:14:46 KST). "
            "지시서 표기 15:15:31 과 사이에 마감된 봉이 없어 두 기준의 분류가 동일하다. "
            "등록 이전에 마감된 신호봉은 pre_reg_backfill(판정 제외).")
        L["cohort_migration"] = dict(at=G.iso_kst(), rows_moved=int(moved),
                                     rule="bar_close_epoch < forward_epoch → pre_reg_backfill")
    if not L.get("registered_at_fixed"):
        # 준비 단계 시험 tick(15:06:52)이 적은 등록 시각을 플랫폼 등록 기록(15:14:46)으로 바로잡는다.
        L["registered_at_before_fix"] = L.get("registered_at")
        L["registered_at"] = G.iso_kst(FORWARD_EPOCH)
        L["registered_epoch"] = int(FORWARD_EPOCH)
        L["registered_at_fixed"] = ("준비 단계 시험 tick 이 만든 등록 시각을 플랫폼 등록 기록"
                                   "(meta.json registered_at = 2026-11-28T06:14:46Z)으로 바로잡았다.")
    return L


def next_seq(L: dict) -> int:
    n = int(L.get("seq") or 0) + 1
    L["seq"] = n
    return n


# ---------------------------------------------------------------- 관측 행
def make_row(L: dict, market: str, bar_ep: int, feat: dict, hi: dict, disc: float | None,
             recv_ep, detect_ep: int, fwd_ep: int = FORWARD_EPOCH) -> dict:
    seq = next_seq(L)
    bar_close = bar_ep + 60
    is_fwd = bar_close >= int(fwd_ep)
    # 전진 = 등록 이후 마감된 신호봉. 등록 전 마감분은 백필(pre_reg_backfill)로만 남긴다.
    cohort = "forward" if is_fwd else "pre_reg_backfill"
    capture = "prospective" if is_fwd else "pre_reg_backfill"
    t_det = int(detect_ep)
    # 판단 시각 = 신호봉 마감과 최초 수신 중 늦은 시각(**정보 시각**). 24h 고점은 이 시각 기준으로만 계산한다.
    decision = max(bar_close, int(recv_ep) if recv_ep is not None else bar_close)
    row = dict(
        id=G.signal_id(market, bar_ep), market=market, cohort=cohort,
        seq=seq, capture=capture,
        capture_origin=("post_registration" if is_fwd else "cold_start_backfill"),
        signal_bar_ts=G.utc_str(bar_ep), signal_epoch=int(bar_ep), bar_close_epoch=bar_close,
        receipt_epoch=(int(recv_ep) if recv_ep is not None else None),
        decision_epoch=decision, decision_ts=G.utc_str(decision),
        decision_basis=("received_bar" if recv_ep is not None else "bar_close"),
        detect_epoch=t_det, detect_ts=G.utc_str(t_det),
        detect_lag_sec=(int(recv_ep) - bar_close) if recv_ep is not None else None,
        observe_lag_sec=int(t_det - decision),
        feat_basis=hi["basis"], n_bars_24h=int(hi["n_bars"]),
        n_unknown_receipts=int(hi["n_unknown_receipts"]),
        pos=round(feat["intraday_pos"], 4), ret60=round(feat["ret_60m_pct"], 3),
        to60=round(feat["turnover_60m_krw"], 0),
        day_high=round(feat["day_high"], 8), day_low=round(feat["day_low"], 8),
        hi24=(round(hi["hi24"], 8) if hi["hi24"] else None),
        signal_close=round(float(feat["signal_close"]), 8) if feat.get("signal_close") else None,
        disc_pct=(round(disc, 4) if disc is not None else None),
        hi24_ok=bool(hi["n_bars"] >= G.MIN_BARS_24H),
        filtered=G.is_filtered(disc),
        order_krw=G.ORDER_KRW,
        status="awaiting_fill", entry_target_epoch=max(G.ceil_minute(decision), decision),
        entry_epoch=None, entry_ts=None, entry_price=None, entry_wait_min=None,
        entry_fill_kind=None, slip_entry=G.SLIP_PER_SIDE, no_fill_reason=None,
        book=None,
        a=dict(st="open"), b=dict(st="open"),
    )
    return row


def _book_fields(con_micro, market: str, entry_ep: int) -> dict:
    row, age = micro_at(con_micro, market, entry_ep)
    bv = book_view(row, age)
    bv["book_ts"] = (G.utc_str(row["ts"]) if row else None)
    return bv


def resolve_fill(o: dict, con, con_micro, now: int) -> str:
    target = int(o["entry_target_epoch"])
    window_end = int(o["decision_epoch"]) + ENTRY_MAX_WAIT_MIN * 60
    row = con.execute("select ts_utc,open from candles_1m where market=? and ts_utc>=? "
                      "order by ts_utc asc limit 1", (o["market"], G.utc_str(target))).fetchone()
    if row:
        ts = G.parse_utc(row[0])
        px = float(row[1])
        if ts <= window_end and px > 0:
            bv = _book_fields(con_micro, o["market"], ts)
            o["entry_epoch"] = ts
            o["entry_ts"] = G.utc_str(ts)
            o["entry_price"] = px
            o["entry_wait_min"] = round((ts - int(o["signal_epoch"])) / 60.0, 1)
            o["slip_entry"] = G.slip_used(bv.get("spread_bp"))
            o["book"] = bv
            if bv["book_state"] == "observed":
                o["entry_fill_kind"] = "book_fill"
            elif bv["book_state"] == "stale":
                o["entry_fill_kind"] = "book_stale_fill"
            else:
                o["entry_fill_kind"] = "bar_open_no_book"
            o["status"] = "open"
            o["entry_observe_basis"] = ("live" if ts >= int(o["detect_epoch"]) else "backfilled")
            return "filled"
        o["status"] = "no_fill"
        o["no_fill_reason"] = "entry_window(첫 봉이 판단 후 %d분 초과)" % ENTRY_MAX_WAIT_MIN
        return "no_fill"
    if now > window_end:
        o["status"] = "no_fill"
        o["no_fill_reason"] = "no_bar_within_window(수집 공백)"
        return "no_fill"
    return "wait"


def _close_arm(o: dict, arm: str, con, minutes: int, now: int) -> str:
    """arm('a'|'b') 만기 청산. 반환 'wait'|'closed'."""
    d = o.get(arm) or {}
    if d.get("st") == "closed" or o.get("entry_epoch") is None:
        return "wait"
    entry = int(o["entry_epoch"])
    target = entry + minutes * 60
    if now < target + 60:
        return "wait"
    row = con.execute("select ts_utc,close from candles_1m where market=? and ts_utc<=? "
                      "and ts_utc>? order by ts_utc desc limit 1",
                      (o["market"], G.utc_str(target), G.utc_str(entry))).fetchone()
    if not row:
        if now - target > EXIT_STALE_SEC:
            last = con.execute("select ts_utc,close from candles_1m where market=? and ts_utc<=? "
                               "order by ts_utc desc limit 1",
                               (o["market"], G.utc_str(target))).fetchone()
            if last:
                ts = G.parse_utc(last[0])
                _mark_closed(o, arm, float(last[1]), ts + 60, "bar_close_stale", entry,
                             minutes, gap_min=None)
                return "closed"
        return "wait"
    ts = G.parse_utc(row[0])
    gap = (target - ts) / 60.0
    kind = "bar_close" if gap <= 5 else "bar_close_gap"
    _mark_closed(o, arm, float(row[1]), ts + 60, kind, entry, minutes, gap_min=round(gap, 1))
    return "closed"


def _mark_closed(o: dict, arm: str, px: float, exit_ep: int, kind: str, entry: int,
                 minutes: int, gap_min=None) -> None:
    slip = float(o.get("slip_entry") or G.SLIP_PER_SIDE)
    pnl = G.pnl_pct(o["entry_price"], px, slip_entry=slip, slip_exit=G.SLIP_PER_SIDE)
    d = dict(st="closed", ex_ep=int(exit_ep), ex_ts=G.utc_str(exit_ep), ex_px=round(float(px), 10),
             ex_kind=kind, pnl=round(pnl, 4),
             hold_min=round((int(exit_ep) - int(entry)) / 60.0, 1), gap_min=gap_min)
    o[arm] = d


def measure_path(o: dict, con, minutes: int) -> None:
    """MFE/MAE·+5% 첫 도달 시각을 arm 청산 시점에 1회 계산해 붙인다(알림 예산 비교용)."""
    entry = int(o["entry_epoch"])
    end = entry + minutes * 60
    row = con.execute("select max(high),min(low) from candles_1m where market=? "
                      "and ts_utc>? and ts_utc<=?",
                      (o["market"], G.utc_str(entry), G.utc_str(end))).fetchone()
    if not row or row[0] is None:
        return
    px = float(o["entry_price"])
    slot = "a" if minutes == G.HOLD_A_MIN else "b"
    d = o.get(slot) or {}
    d["mfe"] = round((float(row[0]) / px - 1.0) * 100.0, 4)
    d["mae"] = round((float(row[1]) / px - 1.0) * 100.0, 4)
    tgt = px * (1.0 + TARGET_UP_PCT / 100.0)
    hit = con.execute("select min(ts_utc) from candles_1m where market=? and ts_utc>? "
                      "and ts_utc<=? and high>=?",
                      (o["market"], G.utc_str(entry), G.utc_str(end), tgt)).fetchone()
    d["t5_ep"] = (G.parse_utc(hit[0]) if hit and hit[0] else None)
    o[slot] = d
    if slot == "a":
        # 관측 지연 민감도 — '우리가 관측한 시각 이후 첫 봉' 대안 진입가와의 차이(%)
        alt = con.execute("select ts_utc,open from candles_1m where market=? and ts_utc>=? "
                          "order by ts_utc asc limit 1",
                          (o["market"], G.utc_str(int(o["detect_epoch"])))).fetchone()
        if alt and float(alt[1]) > 0:
            o["alt_entry_px"] = float(alt[1])
            o["alt_entry_ts"] = alt[0]
            o["entry_delay_px_pct"] = round((float(alt[1]) / px - 1.0) * 100.0, 4)


def _repair_unknown_receipts(L: dict, con, now: int) -> int:
    """수신영수증이 없어 봉 마감 시각으로 소급 체결된 전진 행을 원본 영수증으로 바로잡는다(1회성).

    2026-11-28 15:14~16:15 에 KRW-BTC 봉이 비어 `pick_conn` 이 복제본(영수증 없음)을 고르면서
    판단 시각이 봉 마감으로 돌아갔다. **아직 청산되지 않은 행만**(손익 확정 전) 되돌린다:
      · 영수증·판단 시각·인과 24h 고점·disc·filtered 를 원본 영수증 기준으로 다시 계산
      · 체결을 비우고 판단 이후 첫 봉으로 다시 잡는다(같은 tick 의 resolve_fill).
    """
    fixed = 0
    for o in L.get("obs") or []:
        if o.get("cohort") != "forward" or o.get("receipt_epoch") is not None:
            continue
        if (o.get("a") or {}).get("st") == "closed" or (o.get("b") or {}).get("st") == "closed":
            continue
        market = o.get("market")
        bar_ep = int(o.get("signal_epoch") or 0)
        recv = bar_receipt(con, market, bar_ep)
        if recv is None:
            continue
        bar_close = int(o.get("bar_close_epoch") or (bar_ep + 60))
        dec = max(bar_close, int(recv))
        lo = bar_ep - (G.WIN24_MIN + 180) * 60
        bars = load_market(con, market, lo, dec)
        if bars is not None and len(bars["ts"]):
            j = int(np.searchsorted(bars["ts"], bar_ep))
            if j < len(bars["ts"]) and int(bars["ts"][j]) == bar_ep:
                recv_arr = _recv_vec(con, market, bars["ts"])
                hi = G.causal_hi24(bars["ts"], bars["high"], recv_arr, j, dec)
                disc = G.disc_pct(float(bars["close"][j]), hi["hi24"])
                o["feat_basis"] = hi["basis"]
                o["n_bars_24h"] = int(hi["n_bars"])
                o["n_unknown_receipts"] = int(hi["n_unknown_receipts"])
                o["hi24"] = (round(hi["hi24"], 8) if hi["hi24"] else None)
                o["hi24_ok"] = bool(hi["n_bars"] >= G.MIN_BARS_24H)
                o["disc_pct"] = (round(disc, 4) if disc is not None else None)
                o["filtered"] = G.is_filtered(disc)
                o["signal_close"] = round(float(bars["close"][j]), 8)
        o["receipt_epoch"] = int(recv)
        o["receipt_before_repair"] = dict(decision_ts=o.get("decision_ts"),
                                          decision_basis=o.get("decision_basis"),
                                          entry_ts=o.get("entry_ts"),
                                          entry_price=o.get("entry_price"),
                                          filtered=o.get("filtered"),
                                          disc_pct=o.get("disc_pct"))
        o["receipt_repaired_at"] = G.iso_kst(now)
        o["decision_epoch"] = dec
        o["decision_ts"] = G.utc_str(dec)
        o["decision_basis"] = "received_bar"
        o["detect_lag_sec"] = int(recv) - bar_close
        o["observe_lag_sec"] = int(o.get("detect_epoch") or dec) - dec
        o["status"] = "awaiting_fill"
        o["entry_target_epoch"] = max(G.ceil_minute(dec), dec)
        for k in ("entry_epoch", "entry_ts", "entry_price", "entry_wait_min", "entry_fill_kind",
                  "no_fill_reason", "book", "alt_entry_px", "alt_entry_ts",
                  "entry_delay_px_pct", "entry_observe_basis", "slip_entry"):
            o.pop(k, None)
        o["slip_entry"] = G.SLIP_PER_SIDE
        o["a"] = dict(st="open")
        o["b"] = dict(st="open")
        fixed += 1
    return fixed


# ---------------------------------------------------------------- tick
def tick(state_dir: str, asof=None, max_markets=None) -> dict:
    t0 = time.monotonic()
    os.makedirs(state_dir, exist_ok=True)
    now = int(asof) if asof else now_s()
    L = load_state(state_dir, now)
    L["tick_count"] = int(L.get("tick_count") or 0) + 1
    res = dict(status="ok", markets=0, new=0, skip_thin=0, stale=0, filled=0, no_fill=0,
               closed_a=0, closed_b=0, sec=0.0, scan_sec=0.0, pos_sec=0.0)
    con = None
    con_micro = None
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
        rep = _repair_unknown_receipts(L, con, now)
        if rep:
            res["receipt_repaired"] = int(rep)
            L["receipt_repair"] = dict(
                at=G.iso_kst(now), n=int(rep),
                note=("영수증 미상으로 봉 마감 시각에 소급 체결된 전진 행을 원본 영수증 기준으로 "
                      "재판정했다(24h 고점·disc·filtered·진입 재계산). 1회성·멱등."))
        cursor = L.get("cursor") or {}
        last_sig = L.get("last_sig") or {}
        reg_ep = int(L.get("registered_epoch") or now)          # 표기·로그용
        fwd_ep = int(L.get("forward_epoch") or FORWARD_EPOCH)

        # ---- 1) 신규 봉에서 GEN3 후보 읽기(한 번만) ---------------------------
        t_scan = time.monotonic()
        lookback = (G.WIN24_MIN + 180) * 60
        for m in markets:
            lb = latest_bar(con, m)
            if not lb:
                continue
            last_ep = lb[0]
            prev = cursor.get(m)
            prev_ep = G.parse_utc(prev) if prev else 0
            if last_ep <= prev_ep:
                continue
            eval_from = prev_ep if prev_ep else now - COLD_START_SEC
            lo = min(eval_from, last_ep) - lookback
            bars = load_market(con, m, lo, last_ep)
            cursor[m] = G.utc_str(last_ep)
            if not bars or len(bars["ts"]) < 62:
                continue
            ts = bars["ts"]
            idxs = np.flatnonzero(ts > eval_from)
            if len(idxs) == 0:
                continue
            recv_arr = _recv_vec(con, m, ts)      # 종목·슬라이스당 1회
            for i in idxs:
                i = int(i)
                bar_ep = int(ts[i])
                if bar_ep < now - 26 * 3600:
                    res["stale"] += 1
                    continue
                feat = G.gen3_features(ts, bars["high"], bars["low"], bars["close"],
                                       bars["vol"], i)
                if feat is None:
                    continue
                ls = last_sig.get(m)
                if ls and bar_ep - int(ls) < G.GEN3_COOLDOWN_SEC:
                    continue
                rv = int(recv_arr[i])
                recv = rv if rv >= 0 else None
                dec = max(bar_ep + 60, recv if recv is not None else bar_ep + 60)
                hi = G.causal_hi24(ts, bars["high"], recv_arr, i, dec)
                if hi["hi24"] is None:
                    res["skip_thin"] += 1
                    continue
                disc = G.disc_pct(float(bars["close"][i]), hi["hi24"])
                if hi["n_bars"] < G.MIN_BARS_24H:
                    res["skip_thin"] += 1
                f = dict(feat)
                f["signal_close"] = float(bars["close"][i])
                row = make_row(L, m, bar_ep, f, hi, disc, recv, now, fwd_ep=fwd_ep)
                L["obs"].append(row)
                last_sig[m] = bar_ep
                res["new"] += 1
        L["cursor"] = cursor
        L["last_sig"] = last_sig
        res["scan_sec"] = round(time.monotonic() - t_scan, 2)

        # ---- 2) 체결·청산 -----------------------------------------------------
        t_pos = time.monotonic()
        for o in L["obs"]:
            if o.get("status") == "awaiting_fill":
                r = resolve_fill(o, con, con_micro, now)
                if r == "filled":
                    res["filled"] += 1
                elif r == "no_fill":
                    res["no_fill"] += 1
            if o.get("entry_epoch") is None:
                continue
            for arm, minutes in G.HORIZONS.items():
                if (o.get(arm) or {}).get("st") == "closed":
                    continue
                if _close_arm(o, arm, con, minutes, now) == "closed":
                    measure_path(o, con, minutes)
                    if arm == "a":
                        res["closed_a"] += 1
                    else:
                        res["closed_b"] += 1
        res["pos_sec"] = round(time.monotonic() - t_pos, 2)

        # ---- 3) 통계 ---------------------------------------------------------
        L["stats"] = compute_stats(L["obs"], now, L, con=con)
        L["lock_streak"] = 0
        res["sec"] = round(time.monotonic() - t0, 2)
        L["last_tick_at"] = G.iso_kst(now)
        st = L["stats"]
        res["arm"] = dict(A=st["arms"]["A"]["n"], B=st["arms"]["B"]["n"],
                          C=st["arms"]["C"]["n"], D=st["arms"]["D"]["n"])
        res["fwd"] = st["counts"]["candidates"]
        res["pre_reg"] = st["counts"]["pre_reg_candidates"]
        res["D_minus_A"] = (st["compare"]["D_minus_A"] or {}).get("diff")
        res["D_minus_A_full"] = (st["compare"].get("D_minus_A_full") or {}).get("diff")
        L["last_status"] = res
        pend = os.path.join(state_dir, "verdict_pending.json")
        if st["maturity"]["verdict_ready"] and not os.path.exists(pend):
            save_json(pend, dict(at=G.iso_kst(now), rule_id=RULE_ID,
                                 maturity=st["maturity"], compare=st["compare"],
                                 arms=st["arms"], portfolio=st["portfolio"],
                                 note="전진 표본 성숙 — 판정 검토 필요. 검토 후 이 파일을 지우면 다시 quiet."))
            res["verdict_due"] = True
        _compact(state_dir, L)
        save_json(state_path(state_dir), L)
        log_line(state_dir, f"{G.iso_kst(now)} status=ok mkt={res['markets']} new={res['new']} "
                            f"fill={res['filled']} nofill={res['no_fill']} "
                            f"A={st['arms']['A']['n']} B={st['arms']['B']['n']} "
                            f"C={st['arms']['C']['n']} D={st['arms']['D']['n']} "
                            f"fwd={res['fwd']} pre={res['pre_reg']} "
                            f"dma={res['D_minus_A']} dmaF={res['D_minus_A_full']} "
                            f"scan={res['scan_sec']}s "
                            f"pos={res['pos_sec']}s sec={res['sec']}")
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


def _recv_vec(con, market: str, ts: np.ndarray, idx: int | None = None, recv_now=None) -> np.ndarray:
    """슬라이스 봉들의 최초 수신 시각 배열(모르면 −1). idx 봉은 방금 조회한 값으로 맞춘다."""
    d = receipts_for(con, market, int(ts[0]), int(ts[-1]))
    out = np.array([d.get(int(t), -1) for t in ts], np.int64)
    if idx is not None and recv_now is not None and 0 <= int(idx) < len(out):
        out[int(idx)] = int(recv_now)
    return out


def _compact(state_dir: str, L: dict) -> None:
    """45일 지난 종료 관측은 state/closed_archive.jsonl 로 옮겨 상태 파일을 가볍게 유지."""
    cutoff = now_s() - 45 * 86400
    keep, move = [], []
    for o in L["obs"]:
        done = (o.get("a", {}).get("st") == "closed" and o.get("b", {}).get("st") == "closed")
        if done and int(o.get("a", {}).get("ex_ep") or 0) < cutoff:
            move.append(o)
        else:
            keep.append(o)
    if not move:
        return
    with open(os.path.join(state_dir, "closed_archive.jsonl"), "a", encoding="utf-8") as fh:
        for o in move:
            fh.write(json.dumps(o, ensure_ascii=False) + "\n")
    ac = L.get("archive_counts") or dict(n=0)
    ac["n"] = int(ac.get("n") or 0) + len(move)
    L["archive_counts"] = ac
    L["obs"] = keep


# ---------------------------------------------------------------- 통계
def _pf(x: np.ndarray):
    pos = float(x[x > 0].sum())
    neg = float(-x[x < 0].sum())
    if neg <= 0:
        return None if pos == 0 else "inf"
    return round(pos / neg, 4)


def _day_block_ci(vals: list, days: list, n_boot: int = 3000, seed: int = 20261128):
    """KST 일 블록 부트스트랩 95% CI(거래 단위 평균)."""
    if len(vals) < 5:
        return None
    by = {}
    for v, d in zip(vals, days):
        by.setdefault(d, []).append(float(v))
    keys = list(by)
    if len(keys) < 2:
        return None
    rng = np.random.default_rng(seed)
    means = []
    for _ in range(n_boot):
        pick = rng.choice(len(keys), size=len(keys), replace=True)
        v = np.concatenate([np.array(by[keys[j]], float) for j in pick])
        means.append(v.mean())
    return [round(float(np.percentile(means, 2.5)), 4), round(float(np.percentile(means, 97.5)), 4)]


def arm_stats(rows: list, arm: str) -> dict:
    ok = [r for r in rows if (r.get(arm) or {}).get("st") == "closed"
          and (r.get(arm) or {}).get("pnl") is not None]
    empty = dict(n=0, mean_pct=None, median_pct=None, win_rate=None, pf=None, sum_pct=None,
                 ci95=None, days=0, big_loss_n=0, big_loss_share=None,
                 big_win_n=0, big_win_sum=None, big_loss_sum=None,
                 top1_removed_mean=None, top3_removed_mean=None, top5_removed_mean=None,
                 max_win=None, max_loss=None, avg_hold_min=None, by_day=[])
    if not ok:
        return empty
    x = np.array([r[arm]["pnl"] for r in ok], float)
    days = [G.kst_day(int(r[arm]["ex_ep"])) for r in ok]
    srt = np.sort(x)
    n = len(x)
    big_loss = x <= -3.0
    big_win = x >= 5.0
    by = {}
    for r in ok:
        d = G.kst_day(int(r[arm]["ex_ep"]))
        by.setdefault(d, []).append(float(r[arm]["pnl"]))

    def top_removed(k):
        return round((float(x.sum()) - float(srt[-k:].sum())) / max(n - k, 1), 4) if n > k else None

    return dict(n=n, mean_pct=round(float(x.mean()), 4), median_pct=round(float(np.median(x)), 4),
                win_rate=round(float((x > 0).mean()) * 100, 2), pf=_pf(x),
                sum_pct=round(float(x.sum()), 3), ci95=_day_block_ci(list(x), days),
                days=len(by), big_loss_n=int(big_loss.sum()),
                big_loss_share=round(float(big_loss.mean()) * 100, 2),
                big_loss_sum=round(float(x[big_loss].sum()), 3) if big_loss.any() else 0.0,
                big_win_n=int(big_win.sum()),
                big_win_sum=round(float(x[big_win].sum()), 3) if big_win.any() else 0.0,
                top1_removed_mean=top_removed(1), top3_removed_mean=top_removed(3),
                top5_removed_mean=top_removed(5),
                max_win=round(float(x.max()), 3), max_loss=round(float(x.min()), 3),
                avg_hold_min=round(float(np.mean([r[arm]["hold_min"] for r in ok])), 1),
                by_day=[dict(day=d, n=len(v), mean_pct=round(float(np.mean(v)), 4),
                             sum_pct=round(float(np.sum(v)), 3))
                        for d, v in sorted(by.items())])


def mean_diff(rows_hi: list, arm_hi: str, rows_lo: list, arm_lo: str) -> dict:
    """서로 다른 표본(필터군 vs 전체)의 비용 차감 평균 차이 — 일 블록 부트스트랩 95% CI.

    같은 KST 일을 단위로 두 표본을 함께 리샘플해 (mean_hi − mean_lo) 의 분포를 만든다.
    """
    def collect(rows, arm):
        by = {}
        for r in rows:
            d = (r.get(arm) or {})
            if d.get("pnl") is None:
                continue
            by.setdefault(G.kst_day(int(d["ex_ep"])), []).append(float(d["pnl"]))
        return by

    hi, lo = collect(rows_hi, arm_hi), collect(rows_lo, arm_lo)
    nh = sum(len(v) for v in hi.values())
    nl = sum(len(v) for v in lo.values())
    if not nh or not nl:
        return dict(n_hi=nh, n_lo=nl, mean_hi=None, mean_lo=None, diff=None, ci95=None, days=0)
    mh = float(np.mean([x for v in hi.values() for x in v]))
    ml = float(np.mean([x for v in lo.values() for x in v]))
    keys = sorted(set(hi) | set(lo))
    ci = None
    if len(keys) >= 2:
        rng = np.random.default_rng(20261128)
        diffs = []
        for _ in range(3000):
            pick = rng.choice(len(keys), size=len(keys), replace=True)
            fh = [x for j in pick for x in hi.get(keys[j], [])]
            fl = [x for j in pick for x in lo.get(keys[j], [])]
            if fh and fl:
                diffs.append(float(np.mean(fh) - np.mean(fl)))
        if diffs:
            ci = [round(float(np.percentile(diffs, 2.5)), 4),
                  round(float(np.percentile(diffs, 97.5)), 4)]
    return dict(n_hi=nh, n_lo=nl, mean_hi=round(mh, 4), mean_lo=round(ml, 4),
                diff=round(mh - ml, 4), paired_mean=round(mh - ml, 4), ci95=ci, days=len(keys),
                basis="표본이 다른 평균 차이(전체 A 성숙 vs D 성숙) — 전통적 비교용")


def paired_delta(rows: list, arm_hi: str, arm_lo: str) -> dict:
    """같은 후보의 쌍대 차이(hi − lo). 일 블록 CI 포함."""
    ok = [r for r in rows
          if (r.get(arm_hi) or {}).get("pnl") is not None
          and (r.get(arm_lo) or {}).get("pnl") is not None]
    if not ok:
        return dict(n=0, paired_mean=None, median=None, better_share=None, ci95=None, days=0)
    d = np.array([r[arm_hi]["pnl"] - r[arm_lo]["pnl"] for r in ok], float)
    days = [G.kst_day(int(r[arm_lo]["ex_ep"])) for r in ok]
    return dict(n=len(d), paired_mean=round(float(d.mean()), 4),
                median=round(float(np.median(d)), 4),
                better_share=round(float((d > 0).mean()) * 100, 2),
                ci95=_day_block_ci(list(d), days), days=len(set(days)))


def portfolio_sim(rows: list, arm: str, slots: int = 3, initial: float = INITIAL_CAPITAL,
                  con=None, now: int | None = None) -> dict:
    """3슬롯 자본곡선 — 실현(realized) MDD + **미실현 평가손익 포함(MTM) MDD**.

    실현 수치는 `_portfolio_realized`(기존 계산 그대로)이고, 그 위에 같은 초기자본·3슬롯·
    비복리·초기자본/3 고정 주문 규칙의 **시간별 자본곡선**(portfolio_mtm)을 더한다.
    """
    out = _portfolio_realized(rows, arm, slots, initial)
    mtm = portfolio_mtm(rows, arm, slots, initial, con, (int(now) if now else now_s()))
    out["mtm"] = mtm
    out["mtm_equity_mdd_pct"] = mtm.get("mdd_pct")
    out["mtm_final_equity"] = mtm.get("final_equity")
    return out


def _arm_end(r: dict, arm: str, now: int):
    """그 포지션이 슬롯을 점유하는 마지막 시각과 '이미 청산됐는지'. 미청산이면 now 까지 점유."""
    d = r.get(arm) or {}
    if d.get("st") == "closed" and d.get("pnl") is not None and d.get("ex_ep"):
        return int(d["ex_ep"]), True
    if r.get("entry_epoch") and d.get("st") != "closed":
        return int(now), False
    return None, None


def portfolio_mtm(rows: list, arm: str, slots: int, initial: float, con,
                  now: int, step_sec: int = MTM_STEP_SEC) -> dict:
    """3슬롯 자본곡선 — **미실현 평가손익 포함**(mark-to-market) 시간별 MDD.

    portfolio_sim 과 **같은 규칙**(동일 초기자본 · 3슬롯 · 비복리 · 초기자본/3 고정 주문 ·
    시간순 배정)이되 세 가지가 다르다.
      1) 슬롯 배정에 **아직 청산되지 않은 포지션도 포함**한다(실제로 슬롯을 점유하므로).
      2) 자본 = 초기 + Σ(청산 손익 **또는** 보유 중 평가손익) — `now` 까지 5분 간격 표본.
      3) 평가손익 = 그 시각까지의 **마지막 1분봉 종가**에 편도 수수료·슬리피지(청산 비용)를
         적용한 값 — “지금 청산하면 얼마인가”의 보수적 평가.
    반환의 `mdd_pct` 가 지시서의 `mtm_equity_mdd_pct` 다. DB 가 없거나 포지션이 없으면 None.
    """
    out = dict(enabled=False, slots=slots, taken=0, open_positions=0, skipped=0,
               samples=0, mdd_pct=None, min_equity=None, max_equity=None, final_equity=None,
               return_pct=None, peak_at=None, worst_at=None, step_sec=int(step_sec), basis=None)
    if con is None:
        out["basis"] = "DB 연결 없음 — MTM 계산 생략"
        return out
    try:
        cand = []
        for r in rows:
            if not r.get("entry_epoch") or not r.get("entry_price"):
                continue
            end, closed = _arm_end(r, arm, now)
            s = int(r["entry_epoch"])
            if end is None or end <= s:
                continue
            cand.append(dict(s=s, e=int(end), closed=bool(closed), row=r,
                             pnl=(float(r[arm]["pnl"]) if closed else None),
                             px=float(r["entry_price"]),
                             slip=float(r.get("slip_entry") or G.SLIP_PER_SIDE),
                             market=r["market"]))
        out["candidates"] = len(cand)
        if not cand:
            out["basis"] = "슬롯 배정 가능한 포지션 없음"
            return out
        cand.sort(key=lambda c: c["s"])
        cap = initial / slots
        heap: list[int] = []
        taken = []
        for c in cand:
            while heap and heap[0] <= c["s"]:
                heapq.heappop(heap)
            if len(heap) >= slots:
                out["skipped"] += 1
                continue
            heapq.heappush(heap, max(c["e"], c["s"] + 1))
            taken.append(c)
        if not taken:
            out["basis"] = "슬롯 배정 0건"
            return out
        for c in taken:
            rows_px = con.execute(
                "select ts_utc,close from candles_1m where market=? and ts_utc>=? and ts_utc<=? "
                "order by ts_utc", (c["market"], G.utc_str(c["s"]), G.utc_str(c["e"]))).fetchall()
            c["ts"] = np.array([G.parse_utc(x[0]) for x in rows_px], np.int64)
            c["cl"] = np.array([float(x[1]) for x in rows_px], float)
            if c["closed"]:
                c["final"] = float(c["pnl"])
            elif len(c["cl"]):
                c["final"] = G.pnl_pct(c["px"], float(c["cl"][-1]), slip_entry=c["slip"],
                                       slip_exit=G.SLIP_PER_SIDE)
            else:
                c["final"] = 0.0
        t0 = min(c["s"] for c in taken)
        t1 = max(c["e"] for c in taken)
        t1 = max(t1, t0 + step_sec)
        grid = list(range(int(t0), int(t1) + 1, int(step_sec)))
        if grid[-1] != int(t1):
            grid.append(int(t1))
        peak, peak_at = -1e18, None
        mdd, mdd_at = 0.0, None
        lo, hi_, eq = None, None, initial
        for t in grid:
            tot = 0.0
            for c in taken:
                if t >= c["e"]:
                    tot += c["final"]
                elif t >= c["s"] and len(c["ts"]):
                    k = int(np.searchsorted(c["ts"], t, side="right")) - 1
                    if k >= 0:
                        tot += G.pnl_pct(c["px"], float(c["cl"][k]), slip_entry=c["slip"],
                                         slip_exit=G.SLIP_PER_SIDE)
            eq = initial + cap * tot / 100.0
            if eq > peak:
                peak, peak_at = eq, t
            dd = (peak - eq) / peak * 100.0 if peak > 0 else 0.0
            if dd > mdd:
                mdd, mdd_at = dd, t
            lo = eq if lo is None else min(lo, eq)
            hi_ = eq if hi_ is None else max(hi_, eq)
        out.update(enabled=True, taken=len(taken),
                   open_positions=sum(1 for c in taken if not c["closed"]),
                   samples=len(grid), mdd_pct=round(mdd, 3),
                   min_equity=round(lo, 3), max_equity=round(hi_, 3),
                   final_equity=round(eq, 3), return_pct=round((eq / initial - 1.0) * 100.0, 3),
                   peak_at=(G.iso_kst(peak_at) if peak_at else None),
                   worst_at=(G.iso_kst(mdd_at) if mdd_at else None),
                   basis=("미실현 평가손익 포함 · 슬롯 배정에 미청산 포지션 포함 · "
                          f"{int(step_sec) // 60}분 표본 · 평가는 마지막 1분봉 종가에 청산비용 적용"))
    except Exception as exc:                                  # MTM 이 tick 을 깨지 않는다
        out["basis"] = f"계산 실패: {type(exc).__name__}: {exc}"[:200]
    return out


def full_denominator_compare(rows: list) -> dict:
    """공통 성숙 후보 **전체**를 분모로 한 D−A (2026-11-28 16:07 지시 3항).

    기존 `D_minus_A`(mean_diff)는 “A 가 성숙한 전체 후보의 평균”과 “D 가 성숙한 필터군의 평균”을
    서로 다른 표본에서 비교했다. 여기서는 **A·B(D 의 지평)가 모두 청산된 공통 성숙 후보 집합 S**
    하나를 분모로 쓰고, C/D 미진입 후보는 **0% 손익(거래하지 않음)** 으로 처리한다.
        A_c = a.pnl,   D_c = b.pnl (filtered) / 0.0 (미진입)
    → diff = mean(D) − mean(A) = mean(D − A) (같은 후보의 쌍대 평균과 같은 값).
    """
    basis = ("공통 성숙(A·B 모두 청산) 후보 전체 분모 · C/D 미진입 후보는 0% 손익(거래 없음). "
             "전통 비교(서로 다른 표본 평균 차이)와 나란히 읽는다.")
    S = [r for r in rows if (r.get("a") or {}).get("pnl") is not None
         and (r.get("b") or {}).get("pnl") is not None]
    out = dict(n=0, n_entered=0, n_zero=0, mean_A=None, mean_D=None, diff=None,
               ci95=None, days=0, sum_diff_pct=None, entered_mean_A=None,
               entered_mean_D=None, basis=basis)
    if not S:
        return out
    a = np.array([float(r["a"]["pnl"]) for r in S], float)
    d = np.array([float(r["b"]["pnl"]) if r.get("filtered") else 0.0 for r in S], float)
    diff = d - a
    days = [G.kst_day(int(r["a"]["ex_ep"])) for r in S]
    ent = np.array([bool(r.get("filtered")) for r in S], bool)
    out.update(n=len(S), n_entered=int(ent.sum()), n_zero=int((~ent).sum()),
               mean_A=round(float(a.mean()), 4), mean_D=round(float(d.mean()), 4),
               diff=round(float(diff.mean()), 4),
               ci95=_day_block_ci(list(diff), days), days=len(set(days)),
               sum_diff_pct=round(float(diff.sum()), 3),
               entered_mean_A=(round(float(a[ent].mean()), 4) if ent.any() else None),
               entered_mean_D=(round(float(d[ent].mean()), 4) if ent.any() else None))
    return out


def _portfolio_realized(rows: list, arm: str, slots: int = 3,
                        initial: float = INITIAL_CAPITAL) -> dict:
    """동일 초기자본·3슬롯 비복리 자본곡선(초기자본/3 고정 주문). 실현 자본 MDD."""
    cand = [r for r in rows if r.get("entry_epoch") and (r.get(arm) or {}).get("pnl") is not None
            and (r.get(arm) or {}).get("ex_ep")]
    cand.sort(key=lambda r: int(r["entry_epoch"]))
    out = dict(slots=slots, candidates=len(cand), taken=0, skipped=0,
               capital_per_trade=round(initial / slots, 4),
               return_on_capital_pct=None, compound_pct=None, mdd_pct=None,
               util_mean=None, util_max=None, peak_slots=0, worst_day=None, by_day=[])
    if not cand:
        return out
    cap = initial / slots
    open_until: list[int] = []
    taken = []
    for r in cand:
        s = int(r["entry_epoch"])
        e = int(r[arm]["ex_ep"])
        while open_until and open_until[0] <= s:
            heapq.heappop(open_until)
        if len(open_until) >= slots:
            out["skipped"] += 1
            continue
        heapq.heappush(open_until, max(e, s + 1))
        taken.append((s, max(e, s + 1), float(r[arm]["pnl"])))
    if not taken:
        return out
    # 실현 자본곡선: 청산 시점에 손익 반영
    equity = initial
    peak = initial
    mdd = 0.0
    curve = []
    by_day = {}
    for s, e, pnl in sorted(taken, key=lambda x: x[1]):
        equity += cap * (pnl / 100.0)
        peak = max(peak, equity)
        mdd = max(mdd, (peak - equity) / peak * 100.0)
        d = G.kst_day(e)
        by_day.setdefault(d, 0.0)
        by_day[d] += cap * (pnl / 100.0)
        curve.append((e, round(equity, 4)))
    # 점유율
    ev = []
    for s, e, _ in taken:
        ev.append((s, 1))
        ev.append((e, -1))
    ev.sort()
    cur = 0
    peak_slots = 0
    area = 0.0
    prev = ev[0][0]
    for t, dd in ev:
        area += cur * (t - prev)
        cur += dd
        peak_slots = max(peak_slots, cur)
        prev = t
    span = max(ev[-1][0] - ev[0][0], 1)
    total_pnl = sum(cap * (p / 100.0) for _, _, p in taken)
    comp = 1.0
    for _, _, p in taken:
        comp *= (1.0 + (p / 100.0) / slots)
    worst = min(by_day.items(), key=lambda kv: kv[1]) if by_day else None
    out.update(taken=len(taken), return_on_capital_pct=round(total_pnl, 3),
               compound_pct=round((comp - 1.0) * 100, 3), mdd_pct=round(mdd, 3),
               util_mean=round(area / span / slots, 4), util_max=round(peak_slots / slots, 4),
               peak_slots=peak_slots,
               worst_day=(dict(day=worst[0], pnl=round(worst[1], 3)) if worst else None),
               final_equity=round(equity, 3))
    return out


def alert_parity(rows: list, budgets=ALERT_BUDGETS) -> dict:
    """동일 알림 예산(하루 K건)에서 포착률·선행시간·상승폭 오차를 비교한다.

    포촍률의 분모는 **팔과 상관없이 그 지평(120분/24h)의 전체 후보 중 +5% 도달 건**이다
    (픽터군은 같은 분모에서 고를 수 있는 범위만 좁아진다 — 그래야 같은 예산에서 비교된다).
    순위는 **사전 고정 규칙(그날 먼저 발생한 K건, 시간순)** — 결과를 본 뒤 고르지 않는다.
    (깊은 할인 순으로 고르면 −15% 필터와 선택 집합이 같아져 비교가 무의미해진다.)
    """
    out = {}
    for horizon, arm_key in (("120m", "a"), ("1440m", "b")):
        pool = [r for r in rows if (r.get(arm_key) or {}).get("mfe") is not None
                and (r.get(arm_key) or {}).get("pnl") is not None]
        pool_hits = {r["id"] for r in pool if (r[arm_key].get("mfe") or -1) >= TARGET_UP_PCT}
        for arm_name in (("A", "C") if arm_key == "a" else ("B", "D")):
            filt = arm_name in ("C", "D")
            base = [r for r in pool if (not filt or r.get("filtered"))]
            by_day = {}
            for r in base:
                by_day.setdefault(G.kst_day(int(r["signal_epoch"])), []).append(r)
            for k in budgets:
                sel = []
                for d, rs in by_day.items():
                    rs = sorted(rs, key=lambda r: int(r["signal_epoch"]))
                    sel.extend(rs[:k])
                key = f"{arm_name}@{k}_{horizon}"
                if not sel:
                    out[key] = dict(alerts=0, horizon=horizon, budget=k)
                    continue
                hits = [r for r in sel if (r[arm_key].get("mfe") or -1) >= TARGET_UP_PCT]
                leads = [((int(r[arm_key]["t5_ep"]) - int(r["signal_epoch"])) / 60.0)
                         for r in hits if r[arm_key].get("t5_ep")]
                upside = [float(r[arm_key]["mfe"]) for r in sel]
                err = [u - TARGET_UP_PCT for u in upside]
                out[key] = dict(
                    alerts=len(sel), days=len(by_day), horizon=horizon, budget=k,
                    capture_rate_pct=(round(len({x["id"] for x in hits}) / max(len(pool_hits), 1) * 100, 2)
                                      if pool_hits else None),
                    capture_n=len({x["id"] for x in hits}), capture_denominator=len(pool_hits),
                    hit_n=len(hits),
                    lead_time_min_median=(round(float(np.median(leads)), 1) if leads else None),
                    upside_mean_pct=(round(float(np.mean(upside)), 3) if upside else None),
                    upside_error_mean_pct=(round(float(np.mean(err)), 3) if err else None),
                    upside_abs_error_mean_pct=(round(float(np.mean(np.abs(err))), 3) if err else None))
    return out


def compute_stats(obs: list, now: int, L: dict | None = None, cohort: str = "forward",
                  con=None) -> dict:
    fwd = [o for o in obs if o.get("cohort") == cohort]
    filt = [o for o in fwd if o.get("filtered")]
    fwd_p = [o for o in fwd if o.get("capture") != "at_registration"]
    filt_p = [o for o in fwd_p if o.get("filtered")]
    pre = [o for o in obs if o.get("cohort") == "pre_reg_backfill"]
    counts = dict(
        candidates=len(fwd),
        prospective=len(fwd_p), at_registration=len(fwd) - len(fwd_p),
        filled=sum(1 for o in fwd if o.get("entry_epoch")),
        awaiting_fill=sum(1 for o in fwd if o.get("status") == "awaiting_fill"),
        no_fill=sum(1 for o in fwd if o.get("status") == "no_fill"),
        pending_close=sum(1 for o in fwd if o.get("entry_epoch") and
                          (o.get("b") or {}).get("st") != "closed"),
        filtered=len(filt),
        filtered_filled=sum(1 for o in filt if o.get("entry_epoch")),
        filtered_no_fill=sum(1 for o in filt if o.get("status") == "no_fill"),
        filtered_pending_close=sum(1 for o in filt if o.get("entry_epoch") and
                                   (o.get("b") or {}).get("st") != "closed"),
        no_fill_rate=(round(sum(1 for o in fwd if o.get("status") == "no_fill") / len(fwd), 4)
                      if fwd else None),
        no_fill_rate_filtered=(round(sum(1 for o in filt if o.get("status") == "no_fill")
                                     / len(filt), 4) if filt else None),
        # 등록 전 백필 — 판정 집계에서 제외(참고 표시용)
        pre_reg_candidates=len(pre),
        pre_reg_filled=sum(1 for o in pre if o.get("entry_epoch")),
        pre_reg_no_fill=sum(1 for o in pre if o.get("status") == "no_fill"),
        pre_reg_filtered=sum(1 for o in pre if o.get("filtered")),
    )
    arms = dict(A=arm_stats(fwd, "a"), B=arm_stats(fwd, "b"),
                C=arm_stats(filt, "a"), D=arm_stats(filt, "b"))
    arms_p = dict(A=arm_stats(fwd_p, "a"), B=arm_stats(fwd_p, "b"),
                  C=arm_stats(filt_p, "a"), D=arm_stats(filt_p, "b"))
    pre_filt = [o for o in pre if o.get("filtered")]
    pre_reg = dict(
        n=len(pre), n_filtered=len(pre_filt),
        filled=sum(1 for o in pre if o.get("entry_epoch")),
        no_fill=sum(1 for o in pre if o.get("status") == "no_fill"),
        arms=dict(A=arm_stats(pre, "a"), B=arm_stats(pre, "b"),
                  C=arm_stats(pre_filt, "a"), D=arm_stats(pre_filt, "b")) if pre else {},
        note=("등록(2026-11-28 15:14:46 KST) 전에 마감된 신호봉의 cold-start 백필. "
              "전진·판정 집계에서 제외하고 참고로만 둔다."))
    _fwd_ep = int((L or {}).get("forward_epoch") or FORWARD_EPOCH)
    pre_reg["late_receipt"] = sum(1 for o in pre
                                 if int(o.get("receipt_epoch") or 0) >= _fwd_ep)
    pre_reg["late_receipt_note"] = (
        "그중 late_receipt = 신호봉은 등록 전에 마감됐지만 우리 수신(bar_receipts)이 등록 뒤인 건. "
        "진입은 수신 뒤 첫 봉(관측 시각)이라 미래 참조는 없다. 다만 신호 자체가 등록 전 것이므로 "
        "지시서 기준(등록 전 건 제외)에 따라 pre_reg_backfill 로 둔다.")
    compare = dict(
        # 전통 비교 — 서로 다른 표본(필터군 vs 전체)의 후보당 평균 차이(분모 = 전체 A 성숙)
        D_minus_A=mean_diff(filt, "b", fwd, "a"),
        C_minus_A=mean_diff(filt, "a", fwd, "a"),
        D_minus_B=mean_diff(filt, "b", fwd, "b"),
        # 같은 후보의 쌍대 비교(보유기간 효과)
        B_minus_A=paired_delta(fwd, "b", "a"),
        D_minus_C=paired_delta(filt, "b", "a"),
        # 16:07 지시 3항 — 공통 성숙 후보 전체를 분모로 한 D−A(미진입 0%)
        D_minus_A_full=full_denominator_compare(fwd),
        note="D−A·C−A·D−B 는 표본이 다른 평균 차이(필터 효과; 분모 = 전체 후보)이고, "
             "B−A·D−C 는 같은 후보의 쌍대 차이(보유기간 효과)다. "
             "D_minus_A_full 은 공통 성숙 후보 전체를 분모로 하고 C/D 미진입을 0%로 둔 값이다.",
        whole_sample=dict(
            A_mean=arms["A"]["mean_pct"], B_mean=arms["B"]["mean_pct"],
            C_mean=arms["C"]["mean_pct"], D_mean=arms["D"]["mean_pct"]),
    )
    port = {}
    for arm_name, arm_key in (("A", "a"), ("B", "b"), ("C", "a"), ("D", "b")):
        rows = filt if arm_name in ("C", "D") else fwd
        port[arm_name] = portfolio_sim(rows, arm_key, slots=SLOT_CAPS[0],
                                       initial=INITIAL_CAPITAL, con=con, now=now)
    book = dict(
        entry_kind={k: sum(1 for o in fwd if o.get("entry_fill_kind") == k)
                    for k in ("book_fill", "book_stale_fill", "bar_open_no_book")},
        book_state={k: sum(1 for o in fwd if (o.get("book") or {}).get("book_state") == k)
                    for k in ("observed", "stale", "missing")},
        fill_risk={k: sum(1 for o in fwd if (o.get("book") or {}).get("fill_risk") == k)
                   for k in ("low", "medium", "high", None)},
        ask_depth_available=False,
        note="매도 잔량 원천 미저장 → 매수 5단 깊이를 두께 프록시로 사용(ask_depth_available=false).",
        spread_bp_median=_median([(o.get("book") or {}).get("spread_bp") for o in fwd]),
        slip_entry_mean=round(float(np.mean([o.get("slip_entry") or G.SLIP_PER_SIDE for o in fwd])), 6)
        if fwd else None)
    mat = maturity(counts, arms_p, port)
    if L:
        mat["forward_epoch"] = L.get("forward_epoch")
        mat["forward_epoch_kst"] = L.get("forward_epoch_kst")
    mat["n_pre_reg_excluded"] = len(pre)
    mat["sample_basis"] = ("①·②·⑤ 는 등록(forward_epoch) 이후 마감된 신호봉의 전진(forward) 표본만 "
                           "기준이다. 등록 전 백필(pre_reg_backfill)과 retro 는 제외한다.")
    return dict(counts=counts, arms=arms, arms_prospective=arms_p, compare=compare,
                portfolio=port, book=book, alert_parity=alert_parity(fwd), maturity=mat,
                pre_reg=pre_reg)


def _median(vals):
    v = [float(x) for x in vals if x is not None]
    return round(float(np.median(v)), 4) if v else None


def maturity(counts: dict, arms: dict, port: dict) -> dict:
    n_d = arms["D"]["n"] or 0
    days_d = arms["D"]["days"] or 0
    dma = None
    crit = []
    crit.append(dict(k="①공통 성숙 200건", ok=bool(n_d >= VERIFY_PLAN["min_common_matured"]),
                     value=n_d, need=VERIFY_PLAN["min_common_matured"]))
    crit.append(dict(k="②독립 일블록 10개", ok=bool(days_d >= VERIFY_PLAN["min_time_blocks"]),
                     value=days_d, need=VERIFY_PLAN["min_time_blocks"]))
    crit.append(dict(k="⑤미체결률<50%",
                     ok=bool((counts.get("no_fill_rate_filtered") or 0) < 0.5),
                     value=counts.get("no_fill_rate_filtered"), need=0.5))
    return dict(arms_matured=dict(A=arms["A"]["n"], B=arms["B"]["n"],
                                  C=arms["C"]["n"], D=arms["D"]["n"]),
                arms_days=dict(A=arms["A"]["days"], B=arms["B"]["days"],
                               C=arms["C"]["days"], D=arms["D"]["days"]),
                n_common_matured=n_d, days=days_d,
                min_common_matured=VERIFY_PLAN["min_common_matured"],
                min_time_blocks=VERIFY_PLAN["min_time_blocks"],
                progress_check_days=VERIFY_PLAN["progress_check_days"],
                criteria=crit,
                verdict_ready=all(c["ok"] for c in crit),
                sample_basis="①·②·⑤ 는 등록 직후 콜드스타트(at_registration) 행을 제외한 "
                             "prospective 표본 기준이다.",
                note="①·②·⑤ 충족 + ③(D−A CI 하한>0)·④(D 평균>0)은 summary 판정부에서 계산. "
                     "7일은 진행 점검용이며 이 값이 채워지기 전 표기는 '전진검증 중 · 비거래'.")


def verdict_block(st: dict) -> dict:
    cmp_da = st["compare"]["D_minus_A"]
    cmp_full = (st.get("compare") or {}).get("D_minus_A_full") or {}
    arms = st["arms"]
    c3 = bool((cmp_da.get("ci95") or [None, None])[0] is not None
              and cmp_da["ci95"][0] > 0)
    c3f = bool((cmp_full.get("ci95") or [None, None])[0] is not None
               and cmp_full["ci95"][0] > 0)
    c4 = bool((arms["D"]["mean_pct"] or 0) > 0)
    base = {c["k"]: c["ok"] for c in st["maturity"]["criteria"]}
    crit = dict(base)
    crit["③D−A CI 하한>0"] = c3
    crit["④D 평균>0"] = c4
    crit_full = dict(crit)
    crit_full["③전체분모 D−A CI 하한>0"] = c3f
    has_d = bool(st["maturity"]["arms_matured"]["D"])
    ready = all(crit.values()) and has_d
    ready_full = all(crit_full.values()) and has_d
    return dict(criteria=crit, ready=ready, criteria_full=crit_full, ready_full=ready_full,
                tier=("판정 검토 가능" if (ready and ready_full) else TIER),
                tier_basis=("사전 고정 ⑤조건(전통 D−A)과 전체분모 D−A 조건을 **둘 다** 충족할 때만 "
                            "판정 검토 가능으로 올린다. 승격은 사용자 결정."))


# ---------------------------------------------------------------- summary
def _summary_groups(st: dict) -> dict:
    """04시 보고 블록(`p99_r2_blocks.gen3_2x2_block`)이 읽는 정규화된 군별 표."""
    c = st.get("counts") or {}
    out = {}
    for k in ("A", "B", "C", "D"):
        a = (st.get("arms") or {}).get(k) or {}
        p = (st.get("portfolio") or {}).get(k) or {}
        filt = k in ("C", "D")
        out[k] = dict(
            n_matured=a.get("n"),
            n_pending=(c.get("filtered_pending_close") if filt else c.get("pending_close")),
            n_nofill=(c.get("filtered_no_fill") if filt else c.get("no_fill")),
            mean_pct=a.get("mean_pct"), ci95=a.get("ci95"),
            mdd_pct=p.get("mtm_equity_mdd_pct"), realized_mdd_pct=p.get("mdd_pct"),
            big_loss_share=a.get("big_loss_share"),
            ex_top1=a.get("top1_removed_mean"), ex_top3=a.get("top3_removed_mean"),
            ex_top5=a.get("top5_removed_mean"), days=a.get("days"), slots=SLOT_CAPS[0])
    return out


def _summary_diffs(st: dict) -> dict:
    cmp = st.get("compare") or {}
    out = {}
    for key, name in (("D_minus_A", "D-A"), ("D_minus_A_full", "D-A(전체분모)"),
                      ("C_minus_A", "C-A"), ("D_minus_B", "D-B"),
                      ("B_minus_A", "B-A"), ("D_minus_C", "D-C")):
        v = cmp.get(key) or {}
        out[name] = dict(diff=v.get("diff", v.get("paired_mean")), ci95=v.get("ci95"),
                         n=(v.get("n") if v.get("n") is not None else v.get("n_hi")),
                         days=v.get("days"))
    return out


def _retro_ref(state_dir: str):
    """`state/retro_seed.json`(과거 재계산)에서 요약 블록만 뽑는다 — 판정 표본 아님."""
    p = os.path.join(state_dir, "retro_seed.json")
    if not os.path.exists(p):
        return None
    try:
        R = load_json(p)
    except Exception:
        return None
    return dict(built_at=R.get("built_at"), n_obs=R.get("n_obs"), window=R.get("window"),
                counts=R.get("counts"), arms=R.get("arms"), compare=R.get("compare"),
                portfolio=R.get("portfolio"), alert_parity=R.get("alert_parity"),
                note="retro = 과거 재계산. 판정 표본이 아니고 전진 집계에도 들어가지 않는다.")


def summary(state_dir: str, out_path: str = SUMMARY_OUT) -> dict:
    L = load_state(state_dir, now_s())
    now = now_s()
    con = None
    try:
        con, _ = pick_conn()
    except Exception:
        con = None
    try:
        st = compute_stats(L.get("obs") or [], now, L, con=con)
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass
    vb = verdict_block(st) if st else dict(criteria={}, criteria_full={}, ready=False,
                                           ready_full=False, tier=TIER)
    d = dict(rule_id=RULE_ID, version=VERSION, generated_at=G.iso_kst(now), as_of=G.iso_kst(now),
             tier=vb["tier"], tier_basis=vb.get("tier_basis"),
             verdict_ready=vb["ready"], verdict_ready_full=vb.get("ready_full"),
             criteria=vb["criteria"], criteria_full=vb.get("criteria_full"),
             definition=("A=GEN3 후보 전체×120분 고정 · B=전체×1,440분 고정 · "
                         "C=직전 24h 고점 대비 −15.0% 이하×120분 · D=같은 −15% 조건×1,440분. "
                         "주 비교 D−A(공통 성숙 후보 전체 분모·C/D 미진입 0%)."),
             forward_epoch=L.get("forward_epoch"),
             forward_epoch_kst=L.get("forward_epoch_kst"),
             forward_epoch_basis=L.get("forward_epoch_basis"),
             cohort_migration=L.get("cohort_migration"),
             config=L.get("config"), verify_plan=L.get("verify_plan"),
             registered_at=L.get("registered_at"), last_tick_at=L.get("last_tick_at"),
             counts=st.get("counts"), arms=st.get("arms"),
             arms_prospective=st.get("arms_prospective"), compare=st.get("compare"),
             portfolio=st.get("portfolio"), book=st.get("book"),
             alert_parity=st.get("alert_parity"), maturity=st.get("maturity"),
             pre_reg=st.get("pre_reg"), groups=_summary_groups(st), diffs=_summary_diffs(st),
             retro=(_retro_ref(state_dir) or L.get("retro_summary")),
             state_file=os.path.relpath(state_path(state_dir), WS),
             reference=dict(
                 gen3_120m_ledger="research/reports/gpt_99th_p101_audit_and_gen3_20261128.md §5.3 "
                                  "(원장 756건, 필터 없음 −0.12%/건, −15% 226건 −0.25%/건)",
                 d15_24h_past_sim="같은 보고서 §5.4: −15% 이하 149건 · 24h 반사실 +2.81%/건 — "
                                  "**과거 모의**이며 이 Shadow 의 전진 근거가 아니다.",
                 p101_retracted="P101 깊은 할인(+3.14/+3.22)은 look-ahead 로 철회됨(−15% 24h는 "
                                "인과 재계산에서도 +2.81 이 남았으나 149건·8일의 과거 표본)."),
             note=("A=GEN3 전체×120분, B=전체×24h, C=−15%×120분, D=−15%×24h. "
                   "주 비교 D−A — 전통 비교와 전체분모(D-A(전체분모))를 나란히 싣는다. "
                   "판정은 등록 이후 전진(forward) 표본만·등록 전 백필(pre_reg_backfill) 제외. "
                   "자본 MDD 는 실현(mdd_pct)과 평가손익 포함(mtm_equity_mdd_pct)을 모두 기록. "
                   "승격·파라미터 변경 없음."))
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    save_json(out_path, d)
    return dict(status="ok", out=out_path, tier=d["tier"],
                A=(st.get("arms") or {}).get("A", {}).get("n"),
                B=(st.get("arms") or {}).get("B", {}).get("n"),
                C=(st.get("arms") or {}).get("C", {}).get("n"),
                D=(st.get("arms") or {}).get("D", {}).get("n"),
                forward=(st.get("counts") or {}).get("candidates"),
                pre_reg=(st.get("counts") or {}).get("pre_reg_candidates"),
                D_minus_A=(st.get("compare") or {}).get("D_minus_A", {}).get("diff"),
                D_minus_A_full=(st.get("compare") or {}).get("D_minus_A_full", {}).get("diff"),
                mtm_mdd={k: ((st.get("portfolio") or {}).get(k) or {}).get("mtm_equity_mdd_pct")
                         for k in ("A", "B", "C", "D")})


# ---------------------------------------------------------------- replay(retro)
def replay(state_dir: str, days: int = 20, asof=None, db: str | None = None) -> dict:
    """과거 구간 재계산(retro) — 구현 재현성·리포트 대조용. **판정 표본 아니다.**
    진입은 '신호봉 마감과 최초 수신 중 늦은 시각 이후 첫 봉 시가'(관측 지연은 제외).

    `db` 를 주면 그 파일 하나를 봉·수신영수증의 공통 원천으로 고정한다(재현성). 생략하면
    `pick_conn()` 이 실행 시점의 신선도로 고른다 — 이 경우 봉과 `bar_receipts` 의 기준이
    달라질 수 있어(예: replica 는 영수증이 더 적다) 기존 기준선과 평균이 이동할 수 있다.
    """
    t0 = time.monotonic()
    os.makedirs(state_dir, exist_ok=True)
    now = int(asof) if asof else now_s()
    L = load_state(state_dir, now)
    if db:
        con_path = db if os.path.isabs(db) else os.path.join(WS, db)
        con = _connect(con_path)
    else:
        con, con_path = pick_conn()
    cons = [con]
    if os.path.exists(UP_DB_RO) and not con_path.endswith("replica.db"):
        try:
            cons.append(_connect(UP_DB_RO))
        except sqlite3.Error:
            pass
    con_micro = None
    try:
        if os.path.exists(MICRO_DB):
            con_micro = _connect(MICRO_DB)
    except sqlite3.Error:
        con_micro = None
    obs = []
    try:
        markets = markets_of(con)
        lo_all = now - int(days) * 86400 - (G.WIN24_MIN + 180) * 60
        for m in markets:
            bars = None
            for c in cons:
                bars = load_market(c, m, lo_all, now)
                if bars and len(bars["ts"]) >= 200:
                    break
            if not bars or len(bars["ts"]) < 200:
                continue
            rv = receipts_for(con, m, int(bars["ts"][0]), int(bars["ts"][-1]))
            recv = np.array([rv.get(int(t), -1) for t in bars["ts"]], np.int64)
            sigs = G.evaluate_gen3_signals(bars["ts"], bars["open"], bars["high"], bars["low"],
                                           bars["close"], bars["vol"], recv, now, market=m)
            if not sigs:
                continue
            ts = bars["ts"]
            for s in sigs:
                if s["signal_epoch"] < now - int(days) * 86400:
                    continue
                i = int(np.searchsorted(ts, s["signal_epoch"]))
                recv_ep = int(recv[i]) if 0 <= i < len(recv) and recv[i] >= 0 else None
                t_dec = max(s["bar_close_epoch"], recv_ep or 0)
                o = dict(id=s["id"], market=m, cohort="retro", capture="retro",
                         signal_bar_ts=s["signal_bar_ts"], signal_epoch=s["signal_epoch"],
                         bar_close_epoch=s["bar_close_epoch"], receipt_epoch=recv_ep,
                         decision_epoch=t_dec, decision_ts=G.utc_str(t_dec),
                         detect_epoch=t_dec, detect_ts=G.utc_str(t_dec),
                         detect_lag_sec=(recv_ep - s["bar_close_epoch"]) if recv_ep else None,
                         feat_basis=s["feat_basis"], n_bars_24h=s["n_bars_24h"],
                         n_unknown_receipts=s["n_unknown_receipts"],
                         pos=round(s["intraday_pos"], 4), ret60=round(s["ret_60m_pct"], 3),
                         to60=round(s["turnover_60m_krw"], 0),
                         hi24=(round(s["hi24"], 8) if s["hi24"] else None),
                         signal_close=round(float(bars["close"][i]), 8),
                         disc_pct=(round(s["disc_pct"], 4) if s["disc_pct"] is not None else None),
                         hi24_ok=bool(s["n_bars_24h"] >= G.MIN_BARS_24H),
                         filtered=bool(s["filtered"]), status="awaiting_fill",
                         order_krw=G.ORDER_KRW, a=dict(st="open"), b=dict(st="open"))
                # 진입: 판단 이후 첫 봉(15분 내)
                tgt = max(G.ceil_minute(t_dec), t_dec)
                j = int(np.searchsorted(ts, tgt, side="left"))
                if j < len(ts) and int(ts[j]) <= t_dec + ENTRY_MAX_WAIT_MIN * 60:
                    o["entry_epoch"] = int(ts[j])
                    o["entry_ts"] = G.utc_str(int(ts[j]))
                    o["entry_price"] = float(bars["open"][j])
                    o["entry_wait_min"] = round((int(ts[j]) - s["signal_epoch"]) / 60.0, 1)
                    bv = book_view(*micro_at(con_micro, m, int(ts[j]))) if con_micro else book_view(None, None)
                    o["slip_entry"] = G.slip_used(bv.get("spread_bp"))
                    o["book"] = bv
                    o["entry_fill_kind"] = ("book_fill" if bv["book_state"] == "observed"
                                            else ("book_stale_fill" if bv["book_state"] == "stale"
                                                  else "bar_open_no_book"))
                    o["status"] = "open"
                    o["entry_observe_basis"] = ("live" if int(ts[j]) >= t_dec else "backfilled")
                    for arm, minutes in G.HORIZONS.items():
                        _retro_exit(o, arm, ts, bars, j, minutes, now)
                else:
                    o["status"] = "no_fill"
                    o["no_fill_reason"] = "entry_window(15분 내 봉 없음)"
                obs.append(o)
        st = compute_stats(obs, now, L, cohort="retro", con=con)
    finally:
        for c in cons + ([con_micro] if con_micro else []):
            try:
                c.close()
            except Exception:
                pass
    d = dict(built_at=G.iso_kst(now), built_epoch=int(now), n_obs=len(obs),
             window=dict(lo=G.iso_kst(min([o["signal_epoch"] for o in obs] or [now])),
                         hi=G.iso_kst(max([o["signal_epoch"] for o in obs] or [now])),
                         days=days, source=os.path.basename(con_path)),
             counts=st["counts"], arms=st["arms"], compare=st["compare"],
             portfolio=st["portfolio"], book=st["book"], alert_parity=st["alert_parity"],
             reference=dict(
                 note="retro = 과거 재계산. 판정 표본이 아니다. 진입에 Shadow 관측 지연(최대 5분)을 "
                      "넣지 않았고, 수신 영수증이 없는 구간은 completed_bar_partial 이다.",
                 gpt_99th=dict(source="research/reports/gpt_99th_p101_audit_and_gen3_20261128.md §5.3/5.4",
                               ledger_n=756, ledger_120m_mean=-0.12,
                               d15_120m_n=226, d15_120m_mean=-0.25,
                               d15_24h_n=149, d15_24h_mean=2.81)))
    save_json(os.path.join(state_dir, "retro_seed.json"), dict(d, obs=obs))
    L["retro_summary"] = dict(built_at=d["built_at"], n_obs=len(obs), counts=st["counts"],
                              arms={k: {kk: st["arms"][k][kk] for kk in
                                        ("n", "mean_pct", "median_pct", "win_rate", "pf",
                                         "ci95", "days", "big_loss_share", "big_loss_n",
                                         "big_win_n", "top1_removed_mean", "top3_removed_mean",
                                         "top5_removed_mean", "avg_hold_min")}
                                    for k in ("A", "B", "C", "D")},
                              compare={k: {kk: v.get(kk) for kk in
                                          ("diff", "n_hi", "n_lo", "mean_hi", "mean_lo",
                                           "paired_mean", "median", "better_share", "ci95", "days", "n")
                                           if isinstance(v, dict) and v.get(kk) is not None}
                                       for k, v in st["compare"].items() if isinstance(v, dict)},
                              portfolio=st["portfolio"],
                              alert_parity=st["alert_parity"],
                              book=st["book"],
                              window=d["window"],
                              file=os.path.relpath(os.path.join(state_dir, "retro_seed.json"), WS))
    save_json(state_path(state_dir), L)
    return dict(status="ok", n=len(obs), filled=st["counts"]["filled"],
                A=st["arms"]["A"]["mean_pct"], B=st["arms"]["B"]["mean_pct"],
                C=st["arms"]["C"]["mean_pct"], D=st["arms"]["D"]["mean_pct"],
                sec=round(time.monotonic() - t0, 2))


def _retro_exit(o: dict, arm: str, ts: np.ndarray, bars: dict, j: int, minutes: int, now: int) -> None:
    entry = int(o["entry_epoch"])
    target = entry + minutes * 60
    if target > now:
        o[arm] = dict(st="open")
        return
    k = int(np.searchsorted(ts, target, side="right")) - 1
    if k <= j:
        o[arm] = dict(st="open")
        return
    px = float(bars["close"][k])
    exit_ep = int(ts[k]) + 60
    gap = (target - int(ts[k])) / 60.0
    _mark_closed(o, arm, px, exit_ep, "bar_close" if gap <= 5 else "bar_close_gap",
                 entry, minutes, gap_min=round(gap, 1))
    # MFE/MAE/+5% 도달
    seg_h = bars["high"][j + 1:k + 1]
    seg_l = bars["low"][j + 1:k + 1]
    if len(seg_h):
        px0 = float(o["entry_price"])
        o[arm]["mfe"] = round((float(seg_h.max()) / px0 - 1.0) * 100.0, 4)
        o[arm]["mae"] = round((float(seg_l.min()) / px0 - 1.0) * 100.0, 4)
        hit = np.flatnonzero(seg_h >= px0 * (1.0 + TARGET_UP_PCT / 100.0))
        o[arm]["t5_ep"] = int(ts[j + 1 + int(hit[0])]) if len(hit) else None


# ---------------------------------------------------------------- main
def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["tick", "replay", "summary"])
    ap.add_argument("--state", default="state")
    ap.add_argument("--asof", type=int, default=None)
    ap.add_argument("--out", default=SUMMARY_OUT)
    ap.add_argument("--max-markets", type=int, default=None)
    ap.add_argument("--days", type=int, default=20)
    ap.add_argument("--db", default=None, help="replay 원천 DB 고정(재현성)")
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
    if a.cmd == "replay":
        print(json.dumps(replay(a.state, days=a.days, asof=a.asof, db=a.db), ensure_ascii=False))
        return 0
    print(json.dumps(summary(a.state, a.out), ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
