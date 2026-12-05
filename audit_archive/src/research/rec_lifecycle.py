#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/rec_lifecycle.py — 제85차 트랙E: 실시간 추천의 **생애주기**·조건변경·이중시각 평가·실패 6분류·재학습 연결.

무엇을 붙이나(정욱님 보완 지시 #16933 1~5항)
  1. 후보 1건이 가져야 할 기록: 종목명·코드, 데이터 최초 수신시각(first_received_ts), 전략 버전,
     판단 근거, 검토 가격 범위(entry zone), 유효시간.
  2. **발송 준비 상태(readiness)** 와 **실제 발송 자격(eligibility)** 을 분리 판정한다.
     readiness = 자료·가격·이름·유효창이 갖춰졌는가(발송 가능한 상태인가).
     eligibility = 시장·전략 승인 + 11개 발송 기준(rec_market_link.send_gate).
     자격을 충족한 유효 후보만 새 승인 없이 즉시 발송 대기열로 간다. 미충족이면 차단 사유를 남긴다.
  3. **동일 rec_id 추적**: ① 가격 검토 범위 이탈 ② 상승 근거 약화 ③ 하락 위험 증가 ④ 데이터 노후
     → '조건 변경' 또는 '철회' 이벤트·메시지(바뀐 내용·사유·재확인할 판단).
     사용자의 실제 매수를 가정하지 않는다(원장·모의 기록 전용).
  4. **판단 시각 vs 발송 시각 이중 평가**: 유효시간 내 진입 가능가·가정 체결가·지연·비용 차감 모의손익·
     예상 상승폭 대비 실제·이후 급등·미체결·만료를 각각 기록한다.
  5. **실패 6분류 누적**(종목 선택 / 수집 지연 / 발송 지연 / 가격 이탈·미체결 / 진입 후 반전 / 청산 판단)
     + 놓친 급등 누적 → 재학습용 라벨·특징·개선 후보 내보내기.
     백필(연구 재생)은 `is_backfill=1` 로 구분하고 실시간 포착 실적으로 소급 계상하지 않는다.

경계
  · 시장 원장·1분봉 DB 는 **읽기 전용(mode=ro)**. 쓰기는 rec_market_link 가 여는 추천 원장 DB 안에서만.
  · 실거래·자동주문·D70c·투자금 변경 0. 운영 텔레그램 발송은 rec_market_link 의 3중 잠금을 통과해야만 열린다.
  · 백필 라벨은 재학습 입력으로만 쓰고, 실시간 성과·발송 판단에 소급 반영하지 않는다.

사용
  python3 research/rec_lifecycle.py --selftest     # 단위 회귀(준비도·조건·6분류·이중시각·놓친급등)
  (통합 종단 시험은 rec_market_link.py --lifecycle-test)
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("/workspace")
KST = timezone(timedelta(hours=9))
import safe_ro  # research/ 안전 읽기 도우미 — WAL 1분봉 DB 를 읽기전용 샌드박스에서도 읽는다

WORK = Path(os.environ.get("REC_WORK_DIR") or (ROOT / "research" / ".p85_track_e"))

# ─────────────────────────────────────────────────────── 시장 원장/DB(읽기 전용)
MARKET_DB = {
    "UP": "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
    "KR": "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
    "US": "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
}
KEY_COL = {"UP": "market", "KR": "symbol", "US": "symbol"}
# ts_utc 저장 형식: UP = ISO 문자열, KR/US = epoch 정수 (각 원장 DB 스키마)
TS_INT = {"UP": False, "KR": True, "US": True}
SURGE_FILES = {
    "UP": "scheduled-actions/📈-업비트-모의투자-분석/state/surge_patterns.json",
    "KR": "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/surge_patterns.json",
    "US": "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/surge_patterns.json",
}

FAILURE_CLASSES = ("종목 선택", "수집 지연", "발송 지연", "가격 이탈·미체결", "진입 후 반전", "청산 판단")

LIFECYCLE_SCHEMA = """
CREATE TABLE IF NOT EXISTS rec_readiness(
  rec_id     TEXT PRIMARY KEY,
  at         TEXT NOT NULL,
  market     TEXT NOT NULL,
  strategy   TEXT NOT NULL,
  state      TEXT NOT NULL,           -- READY | WAITING | BLOCKED
  checks_json TEXT NOT NULL,
  blocking   TEXT
);
CREATE TABLE IF NOT EXISTS rec_state(
  rec_id      TEXT PRIMARY KEY,
  market      TEXT NOT NULL,
  strategy    TEXT NOT NULL,
  symbol      TEXT NOT NULL,
  symbol_name TEXT,
  version     TEXT NOT NULL,
  first_received_ts INTEGER,
  judged_at   INTEGER NOT NULL,
  decision_ts INTEGER,
  sent_at     INTEGER,
  valid_until INTEGER NOT NULL,
  zone_low    REAL,
  zone_high   REAL,
  observed_px REAL,
  stop_pct    REAL,
  target_pct  REAL,
  cost_bp     REAL,
  exp_return_pct REAL,
  basis_ret_60m REAL,
  recv_lag_sec REAL,
  entry_delay_sec REAL,
  state       TEXT NOT NULL,          -- ACTIVE | CHANGED | RETRACTED | CONFIRMED | EXPIRED
  last_px     REAL,
  last_checked_at INTEGER,
  n_changes   INTEGER NOT NULL DEFAULT 0,
  updated_at  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS rec_event(
  event_id    INTEGER PRIMARY KEY AUTOINCREMENT,
  rec_id      TEXT NOT NULL,
  at          TEXT NOT NULL,
  event_kind  TEXT NOT NULL,          -- change | retract | expire | confirm
  reason_code TEXT NOT NULL,
  reason_text TEXT NOT NULL,
  detail_json TEXT,
  message_kind TEXT,                  -- change | retract | None(내부 기록만)
  message_id  TEXT,
  state_after TEXT,
  visible_to_user INTEGER NOT NULL DEFAULT 0,   -- 1 = 원 추천이 실제 발송되어 알림까지 나감
  UNIQUE(rec_id, event_kind, reason_code)
);
CREATE TABLE IF NOT EXISTS dual_time_eval(
  rec_id      TEXT PRIMARY KEY,
  at          TEXT NOT NULL,
  judged_at   INTEGER NOT NULL,
  decision_ts INTEGER,
  sent_at     INTEGER,
  latency_sec INTEGER,
  judged_fillable INTEGER,
  sent_fillable   INTEGER,
  judged_fill_px  REAL,
  sent_fill_px    REAL,
  judged_pnl_pct  REAL,
  sent_pnl_pct    REAL,
  exp_return_pct  REAL,
  actual_max_pct  REAL,
  actual_rise_pct REAL,
  surge_5pct      INTEGER,
  unfilled        INTEGER,
  expired         INTEGER,
  settle_basis    TEXT NOT NULL,
  provenance      TEXT NOT NULL,       -- prospective | backfill
  detail_json     TEXT
);
CREATE TABLE IF NOT EXISTS failure_class(
  rec_id     TEXT NOT NULL,
  class_code TEXT NOT NULL,
  at         TEXT NOT NULL,
  is_backfill INTEGER NOT NULL,
  evidence_json TEXT,
  PRIMARY KEY(rec_id, class_code)
);
CREATE TABLE IF NOT EXISTS missed_surge(
  event_key   TEXT PRIMARY KEY,
  market      TEXT NOT NULL,
  symbol      TEXT NOT NULL,
  symbol_name TEXT,
  start_ts    INTEGER NOT NULL,
  max_jump_pct REAL,
  n_hits      INTEGER,
  captured    INTEGER NOT NULL,
  class_code  TEXT,
  gate_blocked INTEGER,
  detail_json TEXT,
  is_backfill INTEGER NOT NULL DEFAULT 0,
  at          TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS scheduled_round(
  round_id    INTEGER PRIMARY KEY AUTOINCREMENT,
  at          TEXT NOT NULL,
  trigger     TEXT NOT NULL,
  send_mode   TEXT NOT NULL,
  status      TEXT NOT NULL,           -- OK | PARTIAL | DATA_GAP | SKIPPED_OVERLAP | ERROR
  n_candidates INTEGER NOT NULL DEFAULT 0,
  n_ready      INTEGER NOT NULL DEFAULT 0,
  n_eligible   INTEGER NOT NULL DEFAULT 0,
  n_sent       INTEGER NOT NULL DEFAULT 0,
  n_changed    INTEGER NOT NULL DEFAULT 0,
  n_retracted  INTEGER NOT NULL DEFAULT 0,
  elapsed_ms   INTEGER,
  markets_json TEXT,
  blocked_json TEXT,
  note         TEXT
);
CREATE TABLE IF NOT EXISTS relearn_export(
  at         TEXT PRIMARY KEY,
  path       TEXT NOT NULL,
  sha256     TEXT NOT NULL,
  counters_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_event_rec ON rec_event(rec_id);
CREATE INDEX IF NOT EXISTS ix_state_state ON rec_state(state);
CREATE INDEX IF NOT EXISTS ix_round_at ON scheduled_round(at);
"""


# ─────────────────────────────────────────────────────── 공용 유틸
def iso(epoch):
    return datetime.fromtimestamp(int(epoch), KST).strftime("%Y-%m-%dT%H:%M:%S")


def now_epoch():
    return int(time.time())


def utc_iso(epoch):
    return datetime.fromtimestamp(int(epoch), timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def parse_ts(value):
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)):
        return int(value)
    s = str(value).strip()
    if s.isdigit():
        return int(s)
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=KST)
        return int(dt.timestamp())
    except Exception:
        return None


def load_json(path, default=None):
    p = Path(path)
    if not p.is_absolute():
        p = ROOT / p
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return default


def save_json(path, data):
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, p)
    return p


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


# 스키마 진화(기존 원장에 열이 없으면 추가) — CREATE TABLE IF NOT EXISTS 는 열을 더하지 않는다.
_ADD_COLUMNS = {
    "rec_state": [("decision_ts", "INTEGER"), ("basis_ret_60m", "REAL"),
                  ("recv_lag_sec", "REAL"), ("entry_delay_sec", "REAL")],
}


def ensure_schema(con):
    con.executescript(LIFECYCLE_SCHEMA)
    for table, cols in _ADD_COLUMNS.items():
        have = {r[1] for r in con.execute("PRAGMA table_info(%s)" % table)}
        for name, typ in cols:
            if name not in have:
                con.execute("ALTER TABLE %s ADD COLUMN %s %s" % (table, name, typ))
    con.commit()


# ─────────────────────────────────────────────────────── 시장 1분봉(읽기 전용)
def symbol_variants(market, symbol):
    """1분봉 DB 조회용 심볼 변형(우선순위 순).

    KR: 유니버스·추천 원장은 6자리 코드(`005930`), 1분봉 DB는 야후식 접미사(`005930.KS`/`.KQ`)를
    쓴다. 2026-12-02 실측: 접미사 없이 조회하면 KR 은 **항상 0행**이라 Shadow 채점이 전부
    PENDING(지평 경과 41건)으로 남아 UP 채점 대기열까지 막았다. 두 표기를 모두 시도한다.
    """
    s = str(symbol)
    if market == "KR" and "." not in s:
        return [s + ".KS", s + ".KQ", s]
    return [s]


class Bars:
    """시장별 1분봉 DB 읽기 전용 접근자(연결 캐시)."""

    def __init__(self, market_db=None):
        self.paths = dict(market_db or MARKET_DB)
        self._con = {}
        self.unavailable = {}

    def con(self, market):
        if market in self._con:
            return self._con[market]
        if market in self.unavailable:
            return None
        p = Path(self.paths.get(market) or "")
        if not p.is_absolute():
            p = ROOT / p
        if not p.exists():
            self.unavailable[market] = "db_missing:%s" % p
            return None
        try:
            # 2026-12-03 DOT01: WAL 전환 뒤에는 `mode=ro` 단독 오픈이 읽기전용 샌드박스에서 실패한다
            #   (`-shm` 생성 불가). `-wal` 이 깨끗할 때만 immutable 로 폴백하고, `-wal` 이 남아 있으면
            #   아래 except 로 떨어져 시장을 'db_open:<오류>' 로 표시한다(조용한 '봉 없음' 금지).
            c = safe_ro.open_ro_simple(p, timeout=10)
            c.execute("PRAGMA query_only=ON")
            self._con[market] = c
            return c
        except Exception as exc:
            self.unavailable[market] = "db_open:%s:%s" % (type(exc).__name__, str(exc)[:80])
            return None

    def rows(self, market, symbol, start_ep, end_ep):
        c = self.con(market)
        if c is None:
            return []
        key = KEY_COL[market]
        lo, hi = ((int(start_ep), int(end_ep)) if TS_INT.get(market)
                  else (utc_iso(start_ep), utc_iso(end_ep)))
        try:
            out = []
            for cand in symbol_variants(market, symbol):
                out = []
                for ts, o, h, l, cl in c.execute(
                        "SELECT ts_utc, open, high, low, close FROM candles_1m WHERE %s=? AND ts_utc>=? "
                        "AND ts_utc<=? ORDER BY ts_utc" % key, (cand, lo, hi)):
                    ep = int(ts) if isinstance(ts, (int, float)) else parse_ts(str(ts) + "+00:00")
                    out.append((ep, o, h, l, cl))
                if out:
                    break
            return out
        except Exception:
            return []

    def last_close(self, market, symbol, upto_ep=None):
        c = self.con(market)
        if c is None:
            return None
        key = KEY_COL[market]
        hi = int(upto_ep or now_epoch())
        if not TS_INT.get(market):
            hi = utc_iso(hi)
        try:
            for cand in symbol_variants(market, symbol):
                row = c.execute("SELECT close, ts_utc FROM candles_1m WHERE %s=? AND ts_utc<=? "
                                "ORDER BY ts_utc DESC LIMIT 1" % key, (cand, hi)).fetchone()
                if row:
                    ep = (int(row[1]) if isinstance(row[1], (int, float))
                          else parse_ts(str(row[1]) + "+00:00"))
                    return float(row[0]), ep
            return None
        except Exception:
            return None

    def last_receipt(self, market, symbol, upto_ep=None):
        c = self.con(market)
        if c is None:
            return None
        key = KEY_COL[market]
        upto = int(upto_ep or now_epoch())
        cache = getattr(self, "_last_receipt_cache", None)
        if cache is None:
            cache = self._last_receipt_cache = {}
        ckey = (market, str(symbol), upto // 60)
        if ckey in cache:
            return cache[ckey]
        try:
            row = c.execute(
                "SELECT MAX(received_at) FROM bar_receipts WHERE %s=? AND bar_ts>=? AND bar_ts<=?" % key,
                (str(symbol), upto - 172800, upto)).fetchone()
            if not row or row[0] is None:
                row = c.execute(
                    "SELECT MAX(received_at) FROM bar_receipts WHERE %s=? AND bar_ts<=?" % key,
                    (str(symbol), upto)).fetchone()
            val = int(row[0]) if row and row[0] else None
            cache[ckey] = val
            return val
        except Exception:
            return None

    def ret_60m(self, market, symbol, now, minutes=60):
        """현재 시점 기준 60분 수익률(%) — 1분봉으로 계산. 봉이 모자라면 None(미측정)."""
        now = int(now)
        rows = self.rows(market, symbol, now - (minutes + 3) * 60, now)
        if len(rows) < 2:
            return None
        start = now - minutes * 60
        base = None
        for ep, _o, _h, _l, _c in rows:
            if ep >= start:
                base = float(_c)
                break
        if base is None:
            base = float(rows[0][4])
        last = float(rows[-1][4])
        if base <= 0:
            return None
        return round((last / base - 1.0) * 100.0, 4)

    def close(self):
        for c in self._con.values():
            try:
                c.close()
            except Exception:
                pass
        self._con.clear()


# ─────────────────────────────────────────────────────── 1) 준비 상태(readiness)
def readiness(*, market, symbol, symbol_name, version, observed_px, zone_low, zone_high,
              valid_until, now, first_received_ts=None, last_receipt_ts=None,
              stale_sec=1800, bars_available=True, evidence_ok=True):
    """발송 '준비 상태'를 판정한다 — 수익성·승인 판단(자격)과 분리한다.

    READY   : 지금 발송 절차를 밟을 수 있는 상태(자료·가격·이름·유효창·수신 신선도).
    WAITING : 유효창이 아직 열리지 않았거나(미래 신호) 수신 신선도가 경계(재확인 필요).
    BLOCKED : 가격·이름·수신 자료가 없어 발송 절차 자체가 성립하지 않는다.
    반환: dict(state, checks, blocking)  — checks 각 항목은 {ok, detail}.
    """
    checks = {}
    # 이름은 원장 기록·표시 품질 항목이다. 이름이 없어도 코드로 보낼 수 있으므로 **차단하지 않는다**.
    checks["symbol_name"] = {"ok": bool(symbol_name) and str(symbol_name) != str(symbol),
                             "detail": "이름=%s%s" % (symbol_name,
                                                      "" if (symbol_name and str(symbol_name) != str(symbol))
                                                      else " (미확인 — 코드로 표기)")}
    checks["price_valid"] = {"ok": bool(observed_px) and float(observed_px) > 0,
                             "detail": "관측가=%s" % observed_px}
    checks["zone_valid"] = {
        "ok": bool(zone_low and zone_high and float(zone_low) > 0 and float(zone_high) >= float(zone_low)),
        "detail": "검토 범위=[%s, %s]" % (zone_low, zone_high)}
    checks["valid_window"] = {"ok": int(valid_until or 0) > int(now),
                              "detail": "valid_until=%s now=%s" % (iso(valid_until or 0), iso(now))}
    age = None
    if last_receipt_ts:
        age = max(0, int(now) - int(last_receipt_ts))
    elif first_received_ts:
        age = max(0, int(now) - int(first_received_ts))
    checks["freshness"] = {
        "ok": age is not None and age <= int(stale_sec),
        "detail": "마지막 수신 후 %s초 (허용 %d초)" % (age, stale_sec)}
    checks["bars"] = {"ok": bool(bars_available), "detail": "1분봉 조회=%s" % bool(bars_available)}
    checks["evidence"] = {"ok": bool(evidence_ok), "detail": "판단 근거·버전=%s" % bool(evidence_ok)}
    hard = [k for k in ("price_valid", "zone_valid", "bars", "evidence") if not checks[k]["ok"]]
    soft = [k for k in ("valid_window", "freshness") if not checks[k]["ok"]]
    # symbol_name 은 표시 품질 항목 — 상태(READY/WAITING/BLOCKED)를 바꾸지 않고 기록만 한다.
    if hard:
        state = "BLOCKED"
    elif soft:
        state = "WAITING"
    else:
        state = "READY"
    blocking = hard + soft
    return {"state": state, "checks": checks,
            "blocking": ", ".join("%s(%s)" % (k, checks[k]["detail"]) for k in blocking)}


# ─────────────────────────────────────────────────────── 2) 조건 변경·철회
def evaluate_condition(*, last_px, observed_px, zone_low, zone_high, stop_pct,
                       valid_until, now, stale_age_sec, stale_sec,
                       upside_metric_pct=None, upside_weak_pct=-1.5, upside_weakening=None,
                       price_tol_pct=1.0, change_tol_pct=0.3):
    """동일 rec_id 의 현재 상태를 4가지 조건으로 검사한다(사용자 매수 가정 없음).

    반환 dict(action=KEEP|CHANGE|RETRACT, reason_code, reason_text, new_zone, detail)
    우선순위: 유효시간 경과 > 하락 위험(손절 이탈) > 가격 검토 범위 이탈 > 데이터 노후 > 상승 근거 약화.
    """
    now = int(now)
    if valid_until and now > int(valid_until):
        return dict(action="RETRACT", reason_code="valid_expired",
                    reason_text="유효시간 %s 경과 — 검토 종료" % iso(valid_until),
                    new_zone=None, detail={"now": iso(now), "valid_until": iso(valid_until)})
    if not last_px or not observed_px:
        return dict(action="KEEP", reason_code="no_price", reason_text="가격 미확인", new_zone=None,
                    detail={})
    last_px = float(last_px)
    observed_px = float(observed_px)
    move_pct = (last_px / observed_px - 1.0) * 100.0
    detail = {"last_px": last_px, "observed_px": observed_px, "move_pct": round(move_pct, 4),
              "zone": [zone_low, zone_high], "stop_pct": stop_pct}
    if stop_pct is not None and move_pct <= float(stop_pct):
        return dict(action="RETRACT", reason_code="downside_break",
                    reason_text="하락 위험 증가 — 관측가 대비 %.2f%% (손절 기준 %s%%)"
                                % (move_pct, stop_pct),
                    new_zone=None, detail=detail)
    if stop_pct is not None and move_pct <= float(stop_pct) / 2.0:
        return dict(action="CHANGE", reason_code="downside_risk_up",
                    reason_text="하락 위험 증가 — 관측가 대비 %.2f%% (손절 기준의 절반 도달)"
                                % move_pct,
                    new_zone=None, detail=detail)
    if zone_low and zone_high:
        zl, zh = float(zone_low), float(zone_high)
        up_dev = (last_px / zh - 1.0) * 100.0
        dn_dev = (zl / last_px - 1.0) * 100.0 if last_px < zl else -100.0
        detail.update({"up_dev_pct": round(up_dev, 4), "down_dev_pct": round(dn_dev, 4)})
        if up_dev > price_tol_pct:
            return dict(action="RETRACT", reason_code="price_deviation_up",
                        reason_text="가격 검토 범위 이탈 — 상단 대비 +%.2f%% (추격 금지)" % up_dev,
                        new_zone=None, detail=detail)
        if up_dev > change_tol_pct:
            return dict(action="CHANGE", reason_code="price_range_up",
                        reason_text="검토 가격 범위 상향 — 관측가 %s" % last_px,
                        new_zone=(last_px * 0.998, last_px * 1.002), detail=detail)
        if last_px < zl and dn_dev > change_tol_pct:
            if dn_dev > price_tol_pct * 2:
                return dict(action="RETRACT", reason_code="price_deviation_down",
                            reason_text="가격 검토 범위 이탈 — 하단 대비 -%.2f%%" % dn_dev,
                            new_zone=None, detail=detail)
            return dict(action="CHANGE", reason_code="price_range_down",
                        reason_text="검토 가격 범위 하향 — 관측가 %s" % last_px,
                        new_zone=(last_px * 0.998, last_px * 1.002), detail=detail)
    if stale_age_sec is not None and stale_age_sec > int(stale_sec):
        return dict(action="RETRACT", reason_code="data_stale",
                    reason_text="데이터 노후 — 마지막 수신 후 %d초 (허용 %d초)"
                                % (int(stale_age_sec), int(stale_sec)),
                    new_zone=None, detail=detail)
    if stale_age_sec is not None and stale_age_sec > int(stale_sec) / 2:
        return dict(action="CHANGE", reason_code="data_stale_warn",
                    reason_text="데이터 노후 경고 — 마지막 수신 후 %d초, 판단 재확인 필요"
                                % int(stale_age_sec),
                    new_zone=None, detail=detail)
    if upside_weakening:
        return dict(action="CHANGE", reason_code="upside_weakening",
                    reason_text="상승 근거 약화 — 60분 수익률 %s%% (판단 시점 대비 악화)"
                                % (("%+.2f" % float(upside_metric_pct)) if upside_metric_pct is not None
                                   else "미측정"),
                    new_zone=None, detail=detail)
    if upside_metric_pct is not None and upside_weak_pct is not None \
            and float(upside_metric_pct) <= float(upside_weak_pct):
        return dict(action="CHANGE", reason_code="upside_weakening",
                    reason_text="상승 근거 약화 — 60분 수익률 %+.2f%% (기준 %+.1f%%)"
                                % (float(upside_metric_pct), float(upside_weak_pct)),
                    new_zone=None, detail=detail)
    return dict(action="KEEP", reason_code="ok", reason_text="조건 유지", new_zone=None, detail=detail)


def record_event(con, *, rec_id, at, event_kind, reason_code, reason_text, detail=None,
                 message_kind=None, message_id=None, state_after=None, visible_to_user=False):
    """이벤트 1건 기록(rec_id+kind+reason 멱등). 새로 넣었으면 True."""
    cur = con.execute(
        "INSERT OR IGNORE INTO rec_event(rec_id,at,event_kind,reason_code,reason_text,detail_json,"
        "message_kind,message_id,state_after,visible_to_user) VALUES(?,?,?,?,?,?,?,?,?,?)",
        (rec_id, at, event_kind, reason_code, reason_text,
         json.dumps(detail or {}, ensure_ascii=False), message_kind, message_id, state_after,
         1 if visible_to_user else 0))
    con.commit()
    return cur.rowcount > 0


# ─────────────────────────────────────────────────────── 3) 이중 시각 평가
def _first_fill(rows, start_ep, zone_low, zone_high):
    """start 이후 첫 봉들에서 검토 범위 안에 닿는 체결 가정. (fillable, px, fill_ep)"""
    for ts, o, h, l, c in rows:
        ep = int(ts) if isinstance(ts, (int, float)) else parse_ts(str(ts) + "+00:00")
        if ep is None or ep < start_ep:
            continue
        if zone_low and zone_high and (float(l) <= float(zone_high) and float(h) >= float(zone_low)):
            px = min(max(float(o), float(zone_low)), float(zone_high))
            return True, px, ep
    return False, None, None


def evaluate_dual_time(*, bars: Bars, market, symbol, judged_at, sent_at, valid_until,
                       zone_low, zone_high, observed_px, cost_bp, hold_sec,
                       exp_return_pct=None, target_pct=None, stop_pct=None,
                       provenance="prospective", at=None):
    """판단 시각·발송 시각 각각으로 '유효시간 내 진입 가능가·가정 체결가·지연·모의손익'을 계산한다.

    · 가격은 시장 1분봉(당시 관측 가능 봉)만 쓴다. 봉이 없으면 미측정(None)으로 남긴다.
    · 사용자의 실제 매수를 가정하지 않는다 — 전부 모의 기록이다.
    """
    now = int(at or now_epoch())
    judged_at = int(judged_at)
    valid_until = int(valid_until or judged_at)
    horizon_end = valid_until + max(int(hold_sec or 0), 0)
    rows = bars.rows(market, symbol, judged_at - 60, horizon_end)
    out = dict(rec_id=None, at=iso(now), judged_at=judged_at, sent_at=sent_at,
               latency_sec=(int(sent_at) - judged_at) if sent_at else None,
               judged_fillable=None, sent_fillable=None, judged_fill_px=None, sent_fill_px=None,
               judged_pnl_pct=None, sent_pnl_pct=None, exp_return_pct=exp_return_pct,
               actual_max_pct=None, actual_rise_pct=None, surge_5pct=None, unfilled=None,
               expired=None, settle_basis="unmeasured", provenance=provenance, detail={})
    if not rows:
        out["detail"]["reason"] = "no_bars"
        return out
    # 자료 충분성: 유효창 끝(또는 지금)까지 봉이 닿아야 '미체결'을 단정할 수 있다.
    last_ep = rows[-1][0]
    expected_end = min(now, valid_until)
    covered = last_ep >= expected_end - 180
    out["detail"]["last_bar"] = iso(last_ep)
    out["detail"]["covered_to"] = iso(expected_end)
    out["detail"]["partial_bars"] = (not covered)
    jf, jpx, jep = _first_fill(rows, judged_at, zone_low, zone_high)
    sf, spx, sep = (None, None, None)
    if sent_at:
        sf, spx, sep = _first_fill(rows, int(sent_at), zone_low, zone_high)
    elif sent_at is None:
        sf = None
    if not covered:
        out.update(dict(judged_fillable=None, judged_fill_px=None, sent_fillable=None,
                        sent_fill_px=None, settle_basis="PARTIAL_BARS"))
    else:
        out.update(dict(judged_fillable=bool(jf), judged_fill_px=jpx,
                        sent_fillable=(bool(sf) if sf is not None else None),
                        sent_fill_px=spx,
                        settle_basis="BAR_CLOSE_1M"))

    def pnl(fill_px, fill_ep):
        if fill_px is None or fill_ep is None:
            return None
        end = min(fill_ep + int(hold_sec or 3600), horizon_end)
        path = [r for r in rows if (int(r[0]) if isinstance(r[0], (int, float))
                                    else parse_ts(str(r[0]) + "+00:00") or 0) <= end]
        if not path:
            return None
        exit_px = float(path[-1][4])
        return round((exit_px / fill_px - 1.0) * 100.0 - float(cost_bp or 0) / 100.0, 4)

    out["judged_pnl_pct"] = pnl(jpx, jep)
    out["sent_pnl_pct"] = pnl(spx, sep)
    ref = jpx or spx or (float(observed_px) if observed_px else None)
    if ref:
        after = [r for r in rows if (int(r[0]) if isinstance(r[0], (int, float))
                                     else parse_ts(str(r[0]) + "+00:00") or 0) >= judged_at]
        if after:
            hi = max(float(r[2]) for r in after)
            last = float(after[-1][4])
            out["actual_max_pct"] = round((hi / ref - 1.0) * 100.0, 4)
            out["actual_rise_pct"] = round((last / ref - 1.0) * 100.0, 4)
            if target_pct is not None:
                out["target_gap_pct"] = round(out["actual_max_pct"] - float(target_pct), 4)
            out["surge_5pct"] = bool((hi / ref - 1.0) * 100.0 >= 5.0)
    if covered:
        out["unfilled"] = not bool(jf)
        out["expired"] = bool(now > valid_until and not jf)
    out["detail"].update({"bars": len(rows), "zone": [zone_low, zone_high],
                          "horizon_sec": int(hold_sec or 0), "cost_bp": cost_bp})
    return out


def save_dual_time(con, ev):
    con.execute(
        "INSERT OR REPLACE INTO dual_time_eval(rec_id,at,judged_at,sent_at,latency_sec,"
        "judged_fillable,sent_fillable,judged_fill_px,sent_fill_px,judged_pnl_pct,sent_pnl_pct,"
        "exp_return_pct,actual_max_pct,actual_rise_pct,surge_5pct,unfilled,expired,settle_basis,"
        "provenance,detail_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (ev["rec_id"], ev["at"], ev["judged_at"], ev["sent_at"], ev["latency_sec"],
         (None if ev["judged_fillable"] is None else (1 if ev["judged_fillable"] else 0)),
         (None if ev["sent_fillable"] is None else (1 if ev["sent_fillable"] else 0)),
         ev["judged_fill_px"], ev["sent_fill_px"], ev["judged_pnl_pct"], ev["sent_pnl_pct"],
         ev["exp_return_pct"], ev["actual_max_pct"], ev["actual_rise_pct"],
         (None if ev["surge_5pct"] is None else (1 if ev["surge_5pct"] else 0)),
         (None if ev["unfilled"] is None else (1 if ev["unfilled"] else 0)),
         (None if ev["expired"] is None else (1 if ev["expired"] else 0)),
         ev["settle_basis"], ev["provenance"], json.dumps(ev["detail"], ensure_ascii=False)))
    con.commit()


# ─────────────────────────────────────────────────────── 4) 실패 6분류
def classify_failure(*, pnl_pct, filled, mfe_pct=None, mae_pct=None, target_pct=None,
                     stop_pct=None, exit_reason=None, judged_fillable=None,
                     sent_fillable=None, latency_sec=None, entry_delay_sec=None,
                     recv_lag_sec=None, actual_max_pct=None):
    """실패 1건의 **주 원인**을 6분류로 돌려준다. 성공(순손익>0)이면 None.

    우선순위(원인 사슬의 앞단부터): 수집 지연 → 발송 지연 → 가격 이탈·미체결 →
    청산 판단(목표 도달 후 반납) → 진입 후 반전 → 종목 선택.
    반환: (class_code, evidence dict) 또는 (None, {})
    """
    ev = dict(pnl_pct=pnl_pct, filled=filled, mfe_pct=mfe_pct, mae_pct=mae_pct,
              target_pct=target_pct, stop_pct=stop_pct, exit_reason=exit_reason,
              judged_fillable=judged_fillable, sent_fillable=sent_fillable,
              latency_sec=latency_sec, entry_delay_sec=entry_delay_sec,
              recv_lag_sec=recv_lag_sec, actual_max_pct=actual_max_pct)
    peak = mfe_pct if isinstance(mfe_pct, (int, float)) else actual_max_pct
    giveback = (isinstance(peak, (int, float)) and target_pct is not None
                and peak >= float(target_pct)
                and (not isinstance(pnl_pct, (int, float)) or pnl_pct < float(target_pct) * 0.5))
    bad = ((pnl_pct is None and filled is not True)
           or (isinstance(pnl_pct, (int, float)) and pnl_pct <= 0) or giveback)
    if not bad:
        return None, ev                      # 순손익 양수 + 목표 반납 없음 = 성공
    if recv_lag_sec is not None and float(recv_lag_sec) > 120:
        return "수집 지연", ev
    if latency_sec is not None and float(latency_sec) > 300:
        return "발송 지연", ev
    if entry_delay_sec is not None and float(entry_delay_sec) > 300:
        return "발송 지연", ev
    if judged_fillable and sent_fillable is False:
        return "발송 지연", ev
    if filled is False or (judged_fillable is False and filled is not True):
        return "가격 이탈·미체결", ev
    if giveback:
        return "청산 판단", ev                 # 목표까지 올랐는데 청산에서 반납
    half = (float(target_pct) * 0.5) if target_pct is not None else None
    if isinstance(pnl_pct, (int, float)) and pnl_pct < 0:
        reversed_after_rise = (isinstance(peak, (int, float)) and half is not None
                               and peak >= half) or (isinstance(mae_pct, (int, float))
                                                     and stop_pct is not None
                                                     and mae_pct <= float(stop_pct))
        if reversed_after_rise:
            return "진입 후 반전", ev
        return "종목 선택", ev                 # 상승 없이 손실 = 종목 선택 실패
    if peak is not None and half is not None and isinstance(peak, (int, float)) and peak < half:
        return "종목 선택", ev
    if pnl_pct is None and filled is not True:
        return "가격 이탈·미체결", ev
    return "종목 선택", ev


def save_failure(con, *, rec_id, class_code, at, is_backfill, evidence):
    cur = con.execute(
        "INSERT OR IGNORE INTO failure_class(rec_id,class_code,at,is_backfill,evidence_json)"
        " VALUES(?,?,?,?,?)",
        (rec_id, class_code, at, 1 if is_backfill else 0,
         json.dumps(evidence or {}, ensure_ascii=False)))
    con.commit()
    return cur.rowcount > 0


# ─────────────────────────────────────────────────────── 5) 놓친 급등
def load_surge_events(market, since_ep, *, merge_sec=1800):
    """시장 급등 감지 기록을 **고유 사건**으로 묶는다(같은 종목 30분 내 중복은 1사건)."""
    doc = load_json(SURGE_FILES.get(market), {}) or {}
    out, by_sym = [], {}
    for r in (doc.get("surges") or []):
        if market == "UP":
            sym = r.get("market") or r.get("symbol")
        elif market == "KR":
            sym = r.get("code") or r.get("symbol")
        else:
            sym = r.get("symbol")
        ep = parse_ts(r.get("detected_at"))
        if not sym or not ep or ep < since_ep:
            continue
        jump = r.get("jump_pct_since_prev")
        cur = by_sym.get(sym)
        if cur and ep - cur["last_ts"] <= merge_sec:
            cur["last_ts"] = ep
            cur["n_hits"] += 1
            cur["max_jump_pct"] = max(cur["max_jump_pct"], float(jump or 0))
            cur["name"] = cur["name"] or r.get("name")
            continue
        ev = dict(symbol=str(sym), name=r.get("name"), start_ts=ep, last_ts=ep, n_hits=1,
                  max_jump_pct=float(jump or 0))
        by_sym[sym] = ev
        out.append(ev)
    return out


def attribute_surge(con, *, market, ev, bars: Bars, now, stale_sec=1800):
    """놓친 급등 1사건의 원인을 6분류로 귀속한다(추천·발송·수신 기록 대조)."""
    sym = ev["symbol"]
    start = int(ev["start_ts"])
    recs = con.execute(
        "SELECT rec_id, signal_ts, recommend_ts, tier FROM recommendation WHERE market=? AND symbol=?"
        " AND signal_ts BETWEEN ? AND ? ORDER BY signal_ts DESC LIMIT 3",
        (market, sym, start - 3600, start)).fetchall()
    detail = {"n_recs_1h": len(recs)}
    if recs:
        rec_id, sig_ts, rec_ts, tier = recs[0]
        ob = con.execute("SELECT state, message_id FROM outbox WHERE signal_id=?", (rec_id,)).fetchone()
        gate = con.execute("SELECT eligible, failing FROM gate_eval WHERE rec_id=? ORDER BY id DESC LIMIT 1",
                           (rec_id,)).fetchone()
        detail.update({"rec_id": rec_id, "rec_state": ob[0] if ob else None,
                       "gate_eligible": bool(gate[0]) if gate else None,
                       "gate_failing": gate[1] if gate else None})
        if ob and ob[0] in ("SERVER_ACCEPTED", "CONFIRMED"):
            return dict(captured=True, class_code=None, gate_blocked=False, detail=detail)
        # 추천은 있었지만 나가지 못함 → 발송 게이트 차단인지, 가격 이탈인지
        if gate is not None and not gate[0]:
            return dict(captured=False, class_code="발송 지연", gate_blocked=True, detail=detail)
        return dict(captured=False, class_code="가격 이탈·미체결", gate_blocked=False, detail=detail)
    # 추천 자체가 없음 → 수신 공백인지, 탐지 실패(종목 선택)인지
    last_rcv = bars.last_receipt(market, sym, upto_ep=start)
    gap = (start - last_rcv) if last_rcv else None
    detail["last_receipt_sec_before_event"] = gap
    if gap is None:
        # 그 종목의 수신 기록이 아예 없다 = 감시 대상에서 빠져 있었다(미수집·미선정).
        detail["reason"] = "no_receipt(감시 대상 아님)"
        return dict(captured=False, class_code="종목 선택", gate_blocked=False, detail=detail)
    # 101차(2026-11-28): 종전에는 이 값이 음수(사건 시작 뒤에 받은 봉)여도 '종목 선택'으로 적혀
    #   실제로는 '그 시점 우리 손에 사건 전 데이터가 없었다'인 건이 선택 실패로 둔갑했다.
    #   손에 있던 마지막 봉이 사건 시작 전에 도착했는지(gap>=0)를 먼저 가른다.
    if gap < 0:
        detail["reason"] = "pre_event_bar_received_%dsec_after_start" % (-gap)
        detail["decision_data_in_hand"] = False
        return dict(captured=False, class_code="수집 지연", gate_blocked=False, detail=detail)
    detail["decision_data_in_hand"] = True
    if gap > stale_sec:
        detail["reason"] = "receipt_gap_%dsec" % gap
        return dict(captured=False, class_code="수집 지연", gate_blocked=False, detail=detail)
    return dict(captured=False, class_code="종목 선택", gate_blocked=False, detail=detail)


def collect_missed_surges(con, *, markets, bars: Bars, now, lookback_sec=24 * 3600,
                          stale_sec=1800, at=None):
    """3시장 급등 감지 → 고유 사건 → 포착/미포착 귀속 → missed_surge 누적(멱등)."""
    at = at or iso(now_epoch())
    since = int(now) - int(lookback_sec)
    added, scanned = 0, 0
    existing_keys = {r[0] for r in con.execute("SELECT event_key FROM missed_surge")}
    for market in markets:
        for ev in load_surge_events(market, since):
            scanned += 1
            key = "%s|%s|%d" % (market, ev["symbol"], int(ev["start_ts"]) // 60)
            if key in existing_keys:
                continue
            attr = attribute_surge(con, market=market, ev=ev, bars=bars, now=now, stale_sec=stale_sec)
            cur = con.execute(
                "INSERT OR IGNORE INTO missed_surge(event_key,market,symbol,symbol_name,start_ts,"
                "max_jump_pct,n_hits,captured,class_code,gate_blocked,detail_json,is_backfill,at)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,0,?)",
                (key, market, ev["symbol"], ev.get("name"), int(ev["start_ts"]),
                 ev["max_jump_pct"], ev["n_hits"], 1 if attr["captured"] else 0,
                 attr["class_code"], 1 if attr["gate_blocked"] else 0,
                 json.dumps(attr["detail"], ensure_ascii=False), at))
            if cur.rowcount:
                existing_keys.add(key)
            added += cur.rowcount
    con.commit()
    return {"scanned": scanned, "added": added,
            "missed": con.execute("SELECT COUNT(*) FROM missed_surge WHERE captured=0").fetchone()[0],
            "captured": con.execute("SELECT COUNT(*) FROM missed_surge WHERE captured=1").fetchone()[0]}


# ─────────────────────────────────────────────────────── 6) 재학습 연결
RELEARN_ACTIONS = {
    "수집 지연": {"action": "수신 지연 구간·우선 감시 종목의 수집 주기 단축", "next_test":
              "동일 창에서 수집 지연 사건을 제외한 포착률 재계산 → 지연 <120초 구간만의 성과 비교"},
    "발송 지연": {"action": "판단→발송 경로 단축(대기열 즉시 발송·게이트 캐시)", "next_test":
              "판단 시각 기준 체결가능 표본과 발송 시각 기준 표본의 순손익 차이(지연 비용) 측정"},
    "가격 이탈·미체결": {"action": "검토 범위·유효시간 재설계(동적 범위)", "next_test":
                   "가격 이탈률 vs 범위 폭의 곡선을 독립 구간에서 비교(체결률·순손익 동시)"},
    "진입 후 반전": {"action": "진입 필터(60분 기울기·당일 위치) 강화 후보", "next_test":
                "반전 손실 표본의 진입 시점 특징을 대조군과 비교 → 새 독립 구간 A/B"},
    "청산 판단": {"action": "청산 규칙(고정 만기 vs 동적) 비교", "next_test":
              "사전등록한 청산 규칙을 새 Shadow 데이터에서 검증(85차 트랙C 규약 준수)"},
    "종목 선택": {"action": "종목 선정 특징(거래대금 가속·상대강도) 확장", "next_test":
              "놓친 급등 사건의 급등 전 특징을 비급등 대조군과 비교 → 순차 선정 A/B"},
}


def export_relearn(con, *, out_path=None, at=None):
    """성공·실패 6분류·놓친 급등을 **재학습 입력**으로 내보낸다(자동 적용 금지, 연구 전용)."""
    at = at or iso(now_epoch())
    by_class = {}
    for row in con.execute("SELECT class_code, is_backfill, COUNT(*) FROM failure_class "
                           "GROUP BY 1,2 ORDER BY 1"):
        by_class.setdefault(row[0], {"realtime": 0, "backfill": 0})
        by_class[row[0]]["backfill" if row[1] else "realtime"] += int(row[2])
    by_strategy = {}
    for row in con.execute(
            "SELECT r.market, r.strategy, f.class_code, COUNT(*) FROM failure_class f "
            "JOIN recommendation r ON r.rec_id=f.rec_id WHERE f.is_backfill=0 GROUP BY 1,2,3"):
        by_strategy.setdefault("%s/%s" % (row[0], row[1]), {})[row[2]] = int(row[3])
    missed = {"realtime": 0, "backfill": 0, "gate_blocked": 0, "by_class": {}}
    for row in con.execute("SELECT class_code, is_backfill, gate_blocked, COUNT(*) FROM missed_surge "
                           "WHERE captured=0 GROUP BY 1,2,3"):
        missed["backfill" if row[1] else "realtime"] += int(row[3])
        if row[2]:
            missed["gate_blocked"] += int(row[3])
        missed["by_class"][row[0]] = missed["by_class"].get(row[0], 0) + int(row[3])
    dual = {}
    for row in con.execute("SELECT provenance, COUNT(*), SUM(judged_fillable), SUM(sent_fillable), "
                           "AVG(latency_sec) FROM dual_time_eval GROUP BY 1"):
        dual[row[0]] = {"n": int(row[1]), "judged_fillable": int(row[2] or 0),
                        "sent_fillable": int(row[3] or 0),
                        "latency_mean_sec": (round(float(row[4]), 1) if row[4] is not None else None)}
    out = {
        "at": at,
        "scope": "research_only — 자동 적용 금지, 독립 전진검증 통과 후 승인 절차 필요",
        "failure_by_class": by_class,
        "failure_by_strategy": by_strategy,
        "missed_surges": missed,
        "dual_time": dual,
        "classes": list(FAILURE_CLASSES),
        "candidate_actions": [
            dict(class_code=c, **RELEARN_ACTIONS[c], status="research_candidate",
                 requires_independent_forward=True) for c in FAILURE_CLASSES],
        "provenance_rule": ("백필(is_backfill=1)은 재학습 입력으로만 쓰고 실시간 포착·발송 실적으로 "
                            "소급 계상하지 않는다."),
    }
    path = save_json(out_path or (WORK / "rec_relearn_export.json"), out)
    digest = sha256_file(path)
    con.execute("INSERT OR REPLACE INTO relearn_export(at,path,sha256,counters_json) VALUES(?,?,?,?)",
                (at, str(path), digest,
                 json.dumps({"by_class": by_class, "missed": missed.get("realtime")},
                            ensure_ascii=False)))
    con.commit()
    return dict(path=str(path), sha256=digest, counters=out)


# ─────────────────────────────────────────────────────── 단위 자체 시험
def selftest(verbose=True):
    checks = []

    def chk(name, ok, detail=None):
        checks.append({"name": name, "ok": bool(ok), "detail": detail})
        return ok

    now = now_epoch()
    # readiness: 정상 / 유효창 전 / 자료 없음
    r = readiness(market="UP", symbol="KRW-BTC", symbol_name="비트코인", version="v",
                  observed_px=100.0, zone_low=99.8, zone_high=100.2, valid_until=now + 600,
                  now=now, last_receipt_ts=now - 30, stale_sec=1800)
    chk("준비 상태 READY(모든 자료 충족)", r["state"] == "READY" and not r["blocking"], r["blocking"])
    r2 = readiness(market="UP", symbol="KRW-BTC", symbol_name="비트코인", version="v",
                   observed_px=100.0, zone_low=99.8, zone_high=100.2, valid_until=now - 1,
                   now=now, last_receipt_ts=now - 30, stale_sec=1800)
    chk("준비 상태 WAITING(유효창 경과)", r2["state"] == "WAITING" and "valid_window" in r2["blocking"],
        r2["blocking"])
    r3 = readiness(market="UP", symbol="KRW-XXX", symbol_name=None, version="v",
                   observed_px=None, zone_low=None, zone_high=None, valid_until=now + 600,
                   now=now, last_receipt_ts=None, stale_sec=1800, bars_available=False)
    chk("준비 상태 BLOCKED(가격·이름·봉 없음)", r3["state"] == "BLOCKED", r3["blocking"])

    # 조건 변경 4종 + 유지
    base = dict(observed_px=100.0, zone_low=99.8, zone_high=100.2, stop_pct=-2.0,
                valid_until=now + 600, now=now, stale_age_sec=10, stale_sec=1800)
    c1 = evaluate_condition(last_px=101.5, **base)
    chk("조건: 가격 범위 이탈 → 철회", c1["action"] == "RETRACT" and c1["reason_code"] == "price_deviation_up",
        c1["reason_code"])
    c2 = evaluate_condition(last_px=97.5, **base)
    chk("조건: 하락 위험 증가 → 철회", c2["action"] == "RETRACT" and c2["reason_code"] == "downside_break",
        c2["reason_code"])
    c3 = evaluate_condition(last_px=100.0, upside_metric_pct=-2.4, **base)
    chk("조건: 상승 근거 약화 → 변경", c3["action"] == "CHANGE" and c3["reason_code"] == "upside_weakening",
        c3["reason_code"])
    c4 = evaluate_condition(last_px=100.0, **dict(base, stale_age_sec=2400))
    chk("조건: 데이터 노후 → 철회", c4["action"] == "RETRACT" and c4["reason_code"] == "data_stale",
        c4["reason_code"])
    c5 = evaluate_condition(last_px=100.1, **base)
    chk("조건: 변화 없음 → 유지", c5["action"] == "KEEP", c5["reason_code"])
    c6 = evaluate_condition(last_px=100.0, **dict(base, valid_until=now - 5))
    chk("조건: 유효시간 경과 → 철회", c6["action"] == "RETRACT" and c6["reason_code"] == "valid_expired",
        c6["reason_code"])

    # 6분류
    f1 = classify_failure(pnl_pct=-1.0, filled=True, recv_lag_sec=400, target_pct=3.0)
    chk("6분류: 수집 지연", f1[0] == "수집 지연", f1[0])
    f2 = classify_failure(pnl_pct=-1.0, filled=True, latency_sec=900, target_pct=3.0)
    chk("6분류: 발송 지연", f2[0] == "발송 지연", f2[0])
    f3 = classify_failure(pnl_pct=None, filled=False, judged_fillable=False, target_pct=3.0)
    chk("6분류: 가격 이탈·미체결", f3[0] == "가격 이탈·미체결", f3[0])
    f4 = classify_failure(pnl_pct=0.4, filled=True, mfe_pct=3.9, target_pct=3.0)
    chk("6분류: 청산 판단", f4[0] == "청산 판단", f4[0])
    f5 = classify_failure(pnl_pct=-1.7, filled=True, mfe_pct=2.0, target_pct=3.0)
    chk("6분류: 진입 후 반전", f5[0] == "진입 후 반전", f5[0])
    f6 = classify_failure(pnl_pct=-0.2, filled=True, mfe_pct=0.3, actual_max_pct=0.5, target_pct=3.0)
    chk("6분류: 종목 선택", f6[0] == "종목 선택", f6[0])
    f7 = classify_failure(pnl_pct=1.2, filled=True, target_pct=3.0)
    chk("6분류: 성공은 분류 없음", f7[0] is None, f7[0])

    # 이중 시각 평가 — 합성 봉
    tmp = Path(os.environ.get("REC_LIFECYCLE_TMP") or (WORK / "selftest"))
    tmp.mkdir(parents=True, exist_ok=True)
    dbp = tmp / "bars.db"
    if dbp.exists():
        dbp.unlink()
    c = sqlite3.connect(dbp)
    c.execute("CREATE TABLE candles_1m(symbol TEXT, ts_utc INTEGER, open REAL, high REAL, low REAL, close REAL)")
    c.execute("CREATE TABLE bar_receipts(symbol TEXT, bar_ts INTEGER, received_at INTEGER)")
    # KR 스키마(symbol 열)를 쓴다 — UP 은 market 열이라 합성 시험이 섞이지 않게 한다.
    t0 = now - 3600
    rows = []
    for i in range(0, 120):
        px = 100.0 + i * 0.05
        rows.append(("TEST", t0 + i * 60, px, px + 0.2, px - 0.2, px + 0.1))
    c.executemany("INSERT INTO candles_1m VALUES(?,?,?,?,?,?)", rows)
    c.commit()
    c.close()
    bars = Bars({"KR": str(dbp)})
    ev = evaluate_dual_time(bars=bars, market="KR", symbol="TEST", judged_at=t0 + 60,
                            sent_at=t0 + 300, valid_until=t0 + 900, zone_low=99.7, zone_high=100.3,
                            observed_px=100.0, cost_bp=20.0, hold_sec=600, exp_return_pct=2.0,
                            target_pct=3.0, stop_pct=-2.0)
    chk("이중시각: 판단 시각 진입 가능", ev["judged_fillable"] is True, ev["judged_fill_px"])
    chk("이중시각: 발송 시각 진입 가능·지연 기록", ev["sent_fillable"] is True and ev["latency_sec"] == 240,
        ev["latency_sec"])
    chk("이중시각: 모의손익 계산(비용 차감)", isinstance(ev["judged_pnl_pct"], float)
        and isinstance(ev["sent_pnl_pct"], float), [ev["judged_pnl_pct"], ev["sent_pnl_pct"]])
    ev2 = evaluate_dual_time(bars=bars, market="KR", symbol="TEST", judged_at=t0 + 60,
                             sent_at=t0 + 1200, valid_until=t0 + 900, zone_low=99.0, zone_high=99.2,
                             observed_px=100.0, cost_bp=20.0, hold_sec=600)
    chk("이중시각: 미체결·만료 구분", ev2["judged_fillable"] is False and ev2["expired"] is True,
        {"jf": ev2["judged_fillable"], "exp": ev2["expired"]})
    chk("이중시각: 봉 없으면 미측정", evaluate_dual_time(
        bars=Bars({"KR": str(tmp / "none.db")}), market="KR", symbol="NONE", judged_at=t0,
        sent_at=None, valid_until=t0 + 600, zone_low=1.0, zone_high=2.0, observed_px=1.5,
        cost_bp=20.0, hold_sec=600)["settle_basis"] == "unmeasured")

    # 놓친 급등 귀속 — 합성 원장
    con = sqlite3.connect(":memory:")
    con.executescript(LIFECYCLE_SCHEMA)
    con.execute("CREATE TABLE recommendation(rec_id TEXT PRIMARY KEY, market TEXT, symbol TEXT,"
                " strategy TEXT, signal_ts INTEGER, recommend_ts INTEGER, tier TEXT)")
    con.execute("CREATE TABLE outbox(signal_id TEXT PRIMARY KEY, state TEXT, message_id TEXT)")
    con.execute("CREATE TABLE gate_eval(id INTEGER PRIMARY KEY AUTOINCREMENT, rec_id TEXT,"
                " eligible INTEGER, failing TEXT)")
    con.execute("CREATE TABLE rec_item(rec_id TEXT, item_key TEXT, value REAL, text_value TEXT)")
    con.execute("CREATE TABLE outcome(rec_id TEXT PRIMARY KEY, realized_pct REAL)")
    con.execute("CREATE TABLE tier_event(event_id INTEGER PRIMARY KEY AUTOINCREMENT, rec_id TEXT)")
    con.execute("CREATE TABLE delivery_attempt(attempt_id INTEGER PRIMARY KEY, rec_id TEXT, ok INTEGER)")
    con.execute("CREATE TABLE fill_link(signal_id TEXT PRIMARY KEY, trade_id TEXT)")
    fake = dict(symbol="SURGE1", name="급등1", start_ts=now - 600, last_ts=now - 600, n_hits=2,
                max_jump_pct=7.5)
    a1 = attribute_surge(con, market="UP", ev=fake, bars=bars, now=now, stale_sec=1800)
    chk("놓친 급등: 추천·수신 없음 → 종목 선택/수집 지연 귀속",
        a1["class_code"] in ("종목 선택", "수집 지연") and a1["captured"] is False, a1)
    con.execute("INSERT INTO recommendation VALUES('r1','UP','SURGE1','v',?,?, '실험 후보')",
                (now - 900, now - 800))
    con.execute("INSERT INTO outbox VALUES('r1','QUEUED',NULL)")
    con.execute("INSERT INTO gate_eval(rec_id,eligible,failing) VALUES('r1',0,'version_approved')")
    a2 = attribute_surge(con, market="UP", ev=fake, bars=bars, now=now, stale_sec=1800)
    chk("놓친 급등: 게이트 차단 → 발송 지연(차단 표시)",
        a2["class_code"] == "발송 지연" and a2["gate_blocked"] is True, a2)
    con.execute("CREATE TABLE missed_surge_preexist(x)")
    con.execute("INSERT INTO missed_surge(event_key,market,symbol,start_ts,captured,at) "
                "VALUES('k1','UP','SURGE1',?,0,?)", (now - 600, iso(now)))
    exp = export_relearn(con, out_path=tmp / "relearn.json")
    chk("재학습: 내보내기 파일·해시", Path(exp["path"]).exists() and len(exp["sha256"]) == 64, exp["path"])
    chk("재학습: 6분류 개선 후보 전부 포함",
        len(exp["counters"]["candidate_actions"]) == 6 and all(
            a["requires_independent_forward"] for a in exp["counters"]["candidate_actions"]), None)
    con.close()

    ok = sum(1 for c in checks if c["ok"])
    res = {"kind": "rec_lifecycle_selftest", "at": iso(now_epoch()), "passed": ok,
           "total": len(checks), "all_pass": ok == len(checks), "checks": checks}
    if verbose:
        for c in checks:
            print(("PASS " if c["ok"] else "FAIL ") + c["name"] +
                  ("" if c["ok"] else "  %s" % (c["detail"],)))
        print("rec_lifecycle selftest: %d/%d PASS" % (ok, len(checks)))
    return res


def main():
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    if a.selftest:
        r = selftest()
        save_json(a.out or (WORK / "rec_lifecycle_selftest.json"), r)
        return 0 if r["all_pass"] else 1
    ap.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
