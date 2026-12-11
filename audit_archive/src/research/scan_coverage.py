#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/scan_coverage.py — 3시장 스캔 커버리지 공통 집계 · 이월/급감 감지 · 연구 대기열 등록 (91차)

## 왜 필요한가
11-24 13:43 `🇰🇷-한국주식-패턴-분석/check.sh` 의 `TIME_BUDGET_SEC` 가 36→20초로 줄면서
회차당 방문이 15~18종목이 됐고, 하루 81회차로도 3,210종목 순환이 끝나지 않아
11-26 에 **1,758종목(54.8%)이 그날 한 번도 방문되지 않았다**(`research/reports/gpt_91st_track_b_20261127.md` 2.2).
그런데 보고서에는 "후보 0건"만 남아, 그것이 "패턴이 없었다"인지 "스캔이 덜 끝났다"인지 구분되지 않았다.

그래서 세 시장(UP·KR·US)을 같은 형식으로 **대상 · 완료 · 제외 · 미처리**로 세고,
스캔이 덜 끝난 경우 '후보 0건' 옆에 붙일 한 줄(`candidate_zero_suffix`)을 만들어 준다.
그리고 **스캔 급감·반복 이월**을 감지하면 기존 연구 대기열에 원인 진단을 자동 등록한다.

## 읽는 것(전부 읽기 전용)
- UP: `scheduled-actions/📈-업비트-모의투자-분석/state/{upbit_1m.db,collector_cursor.json,dashboard_stats.json}`
- KR: `scheduled-actions/🇰🇷-한국주식-패턴-분석/state/{kr_1m.db,collector_cursor.json,scan_coverage_round.json,session_state.json}`
- US: `scheduled-actions/🇺🇸-미국주식-패턴-분석/state/{us_1m.db,us_universe.json,collector_cursor.json,session_gate.json,us_scan_manifest.json}`

## 쓰는 것
- `research/evaluation_summaries/scan_coverage_latest.json`      3시장 공통(병합용, `markets` 아래 시장 키)
- `research/evaluation_summaries/kr_scan_recovery_latest.json`   KR 복구 상태(3단 커버리지 + 회차 진행)
- `research/evaluation_summaries/scan_coverage_history.jsonl`    일별 1줄(감지 기준선, 멱등 upsert)
- `research/evaluation_summaries/scan_coverage_alerts.json`      이번 감지 결과
- `research/.p78_work/research_queue.json`                       기존 연구 대기열(중복 제거 후 append)
- `research/knowledge.db` 테이블 `scan_anomalies`                감지 원장(멱등)

## 사용
    python3 research/scan_coverage.py                # 집계 + 기록 + 감지 + 대기열 등록
    python3 research/scan_coverage.py --json          # stdout JSON 만
    python3 research/scan_coverage.py --no-queue      # 감지만, 대기열 등록 없음
    python3 research/scan_coverage.py --cut 15:45     # 마감 컷 기준(장후 감시 실행이 쓰는 값)
    python3 research/scan_coverage.py --light --out state/scan_coverage_latest.json --quiet
                                                      # 5분 게시 경로(📊 check.sh ⓪-2)가 state/ 사본을 TTL 갱신

## 두 가지 실행 모드 (2026-11-28, 97차 0031 감사 대응 C)
- `--light`: KR 상세(`on_time`·`fresh`·`attribution`)를 생략한다. 실측 9.8초(상세) → 1.8초(경량)로
  줄어 5분 회차 예산(60초, 대시보드 몫 25초) 안에서 `markers` 갱신이 가능하다.
  `judged`·`session_state`·대상/완료/미처리/커버리지는 그대로 계산한다.
- `--out PATH`: 결과 JSON 을 **그 경로에만** 쓴다. 예약 check 샌드박스는 자기 `state/` 밖이
  읽기전용이라 `research/evaluation_summaries/` 에 쓸 수 없기 때문이다(실측).
  지정 시 `research/evaluation_summaries/*`·대기열·knowledge.db 기록은 **전부 건너뛴다**
  (감지 결과는 문서 안 `alerts` 로만 남는다). 정본 기록은 종전대로 전체 실행이 맡는다.

경계: 운영 DB 는 `mode=ro`+`query_only=ON` 로만 열고, 실거래·발송 잠금·예약 정의는 건드리지 않는다.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sqlite3
import statistics
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = Path("/workspace")
RES = WS / "research"
SA = WS / "scheduled-actions"
SUMM = RES / "evaluation_summaries"

SA_UP = SA / "📈-업비트-모의투자-분석" / "state"
SA_KR = SA / "🇰🇷-한국주식-패턴-분석" / "state"
SA_US = SA / "🇺🇸-미국주식-패턴-분석" / "state"

OUT_ALL = SUMM / "scan_coverage_latest.json"
OUT_KR = SUMM / "kr_scan_recovery_latest.json"
OUT_HIST = SUMM / "scan_coverage_history.jsonl"
OUT_ALERTS = SUMM / "scan_coverage_alerts.json"
QUEUE_PATH = RES / ".p78_work" / "research_queue.json"
KNOWLEDGE_DB = RES / "knowledge.db"

sys.path.insert(0, str(RES))

# 감지 임계값(사전 고정 — 결과를 보고 바꾸지 않는다)
DROP_PCT_POINT = 10.0        # 전일/기준선 대비 커버리지 10%p 이상 하락 → 급감
DROP_RATIO = 0.80            # 완료 종목이 기준선의 80% 미만 → 급감
CARRYOVER_UNPROCESSED = 0.25  # 미처리 비율 25% 이상이 2일 연속 → 반복 이월
ROUND_YIELD_MIN = 25         # KR 회차 순환 처리 25종목 미만 → 처리량 저하
HISTORY_KEEP = 40


# ───────────────────────────────────────────────────────────── 공통 유틸
def now_kst() -> datetime:
    return datetime.now(KST)


def kst_epoch(date_str: str, hhmm: str) -> int:
    return int(datetime.strptime(f"{date_str} {hhmm}", "%Y-%m-%d %H:%M")
               .replace(tzinfo=KST).timestamp())


def load_json(path: Path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


def save_json(path: Path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, path)


def ro(path: Path) -> sqlite3.Connection:
    from safe_ro import open_ro
    con, _info = open_ro(path, timeout=15.0)
    con.execute("PRAGMA query_only=ON")
    return con


def count_keys_with_bar_in_window(con, key_col, keys, lo_epoch, hi_epoch):
    """키(=종목)별 [lo, hi) 안에 봉이 1개 이상 있는지 — PK(symbol, ts_utc) 범위 조회라 정확·저렴하다.

    실측(2026-11-27): UP 303키 0.1초 · KR 3,210키 0.5~3.5초.
    ts_kst LIKE 나 COUNT(DISTINCT) 전체 스캔(3.8~29초, 편차 큼)을 대체한다.
    **DB마다 ts_utc 타입이 다르다** — KR·US 는 INTEGER epoch, UP 은 TEXT(UTC ISO). 둘 다 처리한다.
    """
    n = 0
    lo_t = hi_t = None
    cur = con.cursor()
    for k in keys:
        probe = cur.execute("SELECT ts_utc FROM candles_1m WHERE %s=? ORDER BY ts_utc DESC LIMIT 1"
                            % key_col, (k,)).fetchone()
        if probe is None:
            continue
        mx = probe[0]
        if isinstance(mx, (int, float)):
            lo, hi = int(lo_epoch), int(hi_epoch)
        else:
            if lo_t is None:
                lo_t = datetime.fromtimestamp(int(lo_epoch), timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
                hi_t = datetime.fromtimestamp(int(hi_epoch), timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
            lo, hi = lo_t, hi_t
        if not (lo <= mx < hi):
            # 최신 봉이 창 밖이면 창 안에 봉이 있는지 한 번 더 본다(과거 날짜 재구성용)
            hit = cur.execute("SELECT 1 FROM candles_1m WHERE %s=? AND ts_utc>=? AND ts_utc<? LIMIT 1"
                              % key_col, (k, lo, hi)).fetchone()
            if hit is None:
                continue
        n += 1
    return n


def utc_text(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def with_deadline(con, seconds, fn):
    """SQLite 진행 핸들러로 벽시계 상한을 건다 — 큰 스캔이 check 시간을 잡아먹지 않게.

    캐시 상태에 따라 같은 쿼리가 1초~30초로 흔들리는 것을 실측했다(UP 봉 보유 스캔).
    상한을 넘으면 sqlite3.OperationalError('interrupted') 이 나고 호출자가 저렴한 대체값으로 간다.
    """
    deadline = time.monotonic() + float(seconds)

    def _guard():
        return 1 if time.monotonic() > deadline else 0

    con.set_progress_handler(_guard, 20000)
    try:
        return fn()
    finally:
        con.set_progress_handler(None, 0)


def pct(a, b):
    return round(100.0 * a / b, 1) if b else None


def iso_ts_text(dt: datetime) -> str:
    """fetch_log.last_fetched_at(TEXT ISO, +09:00)와 사전순 비교가 성립하는 형식."""
    return dt.replace(microsecond=0).isoformat()


# ───────────────────────────────────────────────────────────── 공통: fetch_log 파싱
def parse_iso_epoch(text):
    """fetch_log.last_fetched_at(TEXT) → epoch. 형식이 섞여도 파이썬 파서로 정확히 읽는다."""
    if not text:
        return None
    try:
        return int(datetime.fromisoformat(str(text).replace("Z", "+00:00")).timestamp())
    except Exception:
        return None


def fetch_log_rows(con, cols=("symbol", "last_fetched_at")):
    """fetch_log 전체(≤3,210행)를 읽어 (key, epoch) 목록으로. 큰 테이블 스캔을 피하는 경로."""
    try:
        rows = con.execute("SELECT %s FROM fetch_log" % ",".join(cols)).fetchall()
    except sqlite3.Error:
        return []
    return [(r[0], parse_iso_epoch(r[1])) for r in rows]


# ───────────────────────────────────────────────────────────── KR
def kr_block(cut_hhmm: str, date_str: str, detail: bool = False) -> dict:
    """KR 커버리지 — ①봉 보유(세션 내) ②제때 수신 ③a 지금 평가 가능 + 미처리/제외.

    수집기가 매 회차 `state/scan_coverage_round.json` 에 자기 원장 기준의 완료/미처리를 남긴다.
    그 파일이 그날 것이면 **그 값을 그대로 쓴다**(2.6M행 스캔 없이 즉시). 없거나 낡았을 때만
    candles_1m 을 직접 세고, 그 경로는 `--json`(예약 check)에서 느릴 수 있으므로 fallback 으로 표시한다.
    """
    out = {"market": "KR", "date": date_str, "cut": cut_hhmm}
    db = SA_KR / "kr_1m.db"
    if not db.exists():
        out.update(ok=False, error="kr_1m.db 없음")
        return out
    rnd = load_json(SA_KR / "scan_coverage_round.json", {}) or {}
    qz = load_json(SA_KR / "yahoo_404_quarantine.json", {}) or {}
    sess = load_json(SA_KR / "session_state.json", {}) or {}
    cur = load_json(SA_KR / "collector_cursor.json", {}) or {}
    snap = load_json(SA_KR / "market_history.json", {}) or {}
    sess_state = sess.get("state") if sess.get("date") == date_str else "historical"
    if date_str != now_kst().strftime("%Y-%m-%d"):
        sess_state = "historical"
    con = ro(db)
    try:
        target_rows = con.execute("SELECT COUNT(*) FROM fetch_log").fetchone()[0]
        err_rows = con.execute("SELECT COUNT(*) FROM fetch_log WHERE status='error'").fetchone()[0]
        try:
            q_rows = con.execute("SELECT COUNT(*) FROM fetch_log WHERE status='quarantined'").fetchone()[0]
        except sqlite3.Error:
            q_rows = None
        fl = fetch_log_rows(con)
    finally:
        con.close()
    today0 = int(now_kst().replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
    sess_open = kst_epoch(date_str, "09:00")
    visited_today = sum(1 for _k, t in fl if t is not None and t >= today0)
    visited_session = sum(1 for _k, t in fl if t is not None and t >= sess_open)

    completed = None
    on_time = fresh = None
    basis = None
    is_today = rnd.get("date") == date_str
    # 수집기 원장값은 '방문' 기준이라 봉 0 종목까지 센다(실측 09:27: 원장 409 vs 실제 봉 277).
    # 복구 판정은 기준선(3,085=봉 보유)과 같은 척도여야 하므로 **정확한 봉 기준**을 쓴다.
    ledger_completed = int(rnd["completed_today"]) if (is_today and isinstance(rnd.get("completed_today"), int)) else None
    if completed is None:
        if cut_hhmm < "09:05":
            completed, basis = 0, "preopen(세션 전)"
        else:
            # ①봉 보유 — A248(2026-12-08)부터 **session_symbols 표**를 먼저 읽는다.
            #   종전에는 ts 단독 인덱스를 탄 범위 COUNT(DISTINCT symbol)(0.2초)이었는데,
            #   수집기 쓰기 비용의 대부분이 그 인덱스 유지라 A248 P1 에서 지웠다(1,801행 3.79→0.18초).
            #   인덱스가 없으면 같은 질의가 콜드에서 5.7~13.8초라 10초 예산을 넘기므로, 수집기가
            #   (KST 일자, 종목)마다 최초·최종 봉 시각을 유지하는 표로 대신 센다(표 조회는 수 ms).
            #   db_meta 에 백필 표시가 없으면(다른 DB로 교체·백필 전) 종전 봉 기준으로 되돌아간다.
            con = ro(db)
            try:
                _hi = kst_epoch(date_str, cut_hhmm) + 60
                try:
                    ready = bool(con.execute(
                        "SELECT value FROM db_meta WHERE key='session_symbols_bootstrapped'").fetchone())
                    if ready:
                        # 보관 구간 밖 날짜는 라이브 봉이 지워져 있는데 표에는 남아 있다 → 종전(봉 기준)으로.
                        _mn = con.execute("SELECT value FROM db_meta WHERE key='min_ts_utc'").fetchone()
                        _mnd = (datetime.fromtimestamp(int(_mn[0]), KST).strftime("%Y-%m-%d")
                                if _mn and str(_mn[0] or "").strip() else None)
                        if _mnd and date_str < _mnd:
                            ready = False
                except (sqlite3.Error, ValueError, TypeError):
                    ready = False
                if ready:
                    completed = con.execute(
                        "SELECT COUNT(*) FROM session_symbols WHERE day=? AND last_ts>=? AND first_ts<?",
                        (date_str, sess_open, _hi)).fetchone()[0]
                    basis = "bars_in_session(session_symbols)"
                else:
                    completed = with_deadline(con, 10.0, lambda: con.execute(
                        "SELECT COUNT(DISTINCT symbol) FROM candles_1m WHERE ts_utc>=? AND ts_utc<?",
                        (sess_open, _hi)).fetchone()[0])
                    basis = "bars_in_session(candles_1m_idx)"
            except sqlite3.Error as exc:
                completed = visited_session
                basis = "visited_session(fetch_log fallback:%s)" % type(exc).__name__
            finally:
                con.close()
    if detail and sess_state != "preopen":
        con = ro(db)
        try:
            cut_ep = kst_epoch(date_str, cut_hhmm) + 60
            try:
                ready = bool(con.execute(
                    "SELECT value FROM db_meta WHERE key='session_symbols_bootstrapped'").fetchone())
                if ready:
                    _mn = con.execute("SELECT value FROM db_meta WHERE key='min_ts_utc'").fetchone()
                    _mnd = (datetime.fromtimestamp(int(_mn[0]), KST).strftime("%Y-%m-%d")
                            if _mn and str(_mn[0] or "").strip() else None)
                    if _mnd and date_str < _mnd:
                        ready = False
            except (sqlite3.Error, ValueError, TypeError):
                ready = False
            if ready:
                held = con.execute(
                    "SELECT COUNT(*) FROM session_symbols WHERE day=? AND last_ts>=? AND first_ts<?",
                    (date_str, sess_open, cut_ep)).fetchone()[0]
                fresh = con.execute(
                    "SELECT COUNT(*) FROM session_symbols WHERE day=? AND last_ts>=? AND first_ts<? "
                    "AND ? - last_ts <= 300",
                    (date_str, sess_open, cut_ep, cut_ep - 60)).fetchone()[0]
            else:
                held = con.execute("SELECT COUNT(DISTINCT symbol) FROM candles_1m WHERE ts_utc>=? AND ts_utc<?",
                                   (sess_open, cut_ep)).fetchone()[0]
                fresh = con.execute(
                    "SELECT COUNT(*) FROM (SELECT symbol, MAX(ts_utc) AS m FROM candles_1m "
                    "WHERE ts_utc>=? AND ts_utc<? GROUP BY symbol) WHERE ? - m <= 300",
                    (sess_open, cut_ep, cut_ep - 60)).fetchone()[0]
            try:
                if ready:
                    # A248: ts 인덱스가 없으면 봉 기준 수신 조인은 콜드 11.3초, 수신 원장(ix_bar_receipts_at)
                    #   기준으로 돌리면 같은 값(실측 221 vs 221)이 콜드 2.7초·웜 0.02초다.
                    on_time = with_deadline(con, 5.0, lambda: con.execute(
                        "SELECT COUNT(*) FROM (SELECT DISTINCT r.symbol FROM bar_receipts r "
                        "JOIN candles_1m c ON c.symbol=r.symbol AND c.ts_utc=r.bar_ts "
                        "WHERE r.received_at>=? AND r.received_at<? AND c.ts_utc>=? AND c.ts_utc<? "
                        "AND (r.received_at - r.bar_ts) <= 120)",
                        (sess_open, cut_ep, sess_open, cut_ep)).fetchone()[0])
                else:
                    on_time = with_deadline(con, 4.0, lambda: con.execute(
                        "SELECT COUNT(*) FROM (SELECT DISTINCT c.symbol FROM candles_1m c "
                        "JOIN bar_receipts r ON r.symbol=c.symbol AND r.bar_ts=c.ts_utc "
                        "WHERE c.ts_utc>=? AND c.ts_utc<? AND (r.received_at - c.ts_utc) <= 120)",
                        (sess_open, cut_ep)).fetchone()[0])
            except sqlite3.Error:
                on_time = None      # A248: 전 구간 스캔이 예산을 넘을 수 있다(상세 모드 전용 값)
        finally:
            con.close()
        if basis != "collector_ledger(scan_coverage_round.json)":
            completed, basis = int(held), "bars_in_session(candles_1m)"
        out["held_bars"] = int(held)
    excluded = (rnd.get("excluded") or {}).get("total")
    out.update({
        "ok": True,
        "session_state": sess_state,
        "target": int(target_rows),
        "target_snapshot": len(snap.get("prev_snapshot") or {}) or None,
        "completed": int(completed),
        "completed_basis": basis,
        "on_time": on_time,
        "fresh": fresh,
        "visited_today": int(visited_today),
        "visited_session": int(visited_session),
        "unprocessed": max(0, int(target_rows) - int(completed)),
        "excluded": excluded,
        "listed_raw": rnd.get("listed_raw"),
        "excluded_by_reason": (rnd.get("excluded") or {}).get("by_reason"),
        # 94차(2026-11-27): 야후 404 격리 — 수집을 건너뛰는 종목·사유를 커버리지에 그대로 싣는다.
        "quarantined": (qz.get("active_count") if isinstance(qz.get("active_count"), int)
                        else (q_rows if q_rows is not None else None)),
        "quarantine_by_reason": (qz.get("active_by_reason") or None),
        "quarantine_symbols": (qz.get("active_symbols") or None),
        "quarantine_updated_at": qz.get("updated_at"),
        "quarantine_note": ("야후 404 격리 종목 — 순환 재시도에서 제외(네이버 실시간 보강은 유지), "
                            "1·2·4·7일 간격으로 자동 재시도. 사유: 봉 0 + 404 / 연속 3회 404 / 유니버스 밖 잔존"
                            if qz else None),
        "coverage_pct": pct(int(completed), target_rows),
        "unprocessed_pct": pct(max(0, int(target_rows) - int(completed)), target_rows),
        "completed_ledger": ledger_completed,
        "ledger_gap_note": ("원장(방문) − 봉 기준 차이는 ① 네이버 실시간 보강이 넣은 봉(방문 원장에 남지 않는다) "
                            "② 방문했으나 봉 0 종목이다 — 12-08 15:45 실측 412 vs 267 = 네이버 145 + 봉 0 8"
                            if ledger_completed is not None else None),
        "fetch_errors": int(err_rows),
        "round": {
            "visited": (rnd.get("round") or {}).get("visited"),
            "rotation": (rnd.get("round") or {}).get("rotation"),
            "priority": (rnd.get("round") or {}).get("priority"),
            "budget_s": rnd.get("budget_s"),
            "elapsed_s": rnd.get("elapsed_s"),
            "naver_seconds": (rnd.get("round") or {}).get("naver_seconds"),
            "at": rnd.get("at"),
            "order_mode": cur.get("order_mode"),
            "pending_priority": len(cur.get("pending_priority") or []),
        },
        "source": "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/{kr_1m.db,scan_coverage_round.json}",
    })
    if detail and out.get("held_bars") is not None:
        try:
            import kr_coverage_compare as KCC
            con = KCC.open_db(db)
            try:
                # A248: ts 인덱스를 지운 뒤 `stage_counts`(봉 전 구간 + 수신 조인)는 이 DB 에서
                #   15초가 걸렸다(실측). session_symbols 가 있으면 그 표로 held 집합을 만들고,
                #   표에 없는 '제때 수신'은 이 경로에서 비운다(상세 값은 위에서 따로 센다).
                try:
                    ready2 = bool(con.execute(
                        "SELECT value FROM db_meta WHERE key='session_symbols_bootstrapped'").fetchone())
                except sqlite3.Error:
                    ready2 = False
                if ready2:
                    _b = kst_epoch(date_str, cut_hhmm) + 60
                    held_set = set(r[0] for r in con.execute(
                        "SELECT symbol FROM session_symbols WHERE day=? AND last_ts>=? AND first_ts<?",
                        (date_str, sess_open, _b)))
                else:
                    held_set = KCC.stage_counts(con, date_str, cut_hhmm, 120, 5)["held"]
                out["attribution"] = KCC.visit_split(con, date_str, held_set)
            finally:
                con.close()
        except Exception as exc:
            out["attribution_error"] = f"{type(exc).__name__}: {exc}"
    return out


def kr_recovery(date_str: str, cut_hhmm: str) -> dict:
    """KR 복구 상태 — 3단 커버리지 + 전일 같은 컷 비교 + 복구 판정."""
    doc = {"kind": "kr_scan_recovery", "schema": 1, "as_of": now_kst().isoformat(timespec="seconds"),
           "date": date_str, "cut": cut_hhmm,
           "baseline": {"2026-11-24": 3085, "2026-11-25": 2310, "2026-11-26": 1400,
                        "note": "①봉 보유(15:45 컷) 실측. 11-24 13:43 개정 전/직후."},
           "fixed": {"TIME_BUDGET_SEC": 42.0, "prev_value": 20.0, "prev_value_before_incident": 36.0,
                     "applied_at": "2026-11-27 07:55 KST", "policy": "LRU 미처리 우선 순환 + 3초 부분 저장"}}
    cur = kr_block(cut_hhmm, date_str, detail=True)
    doc["current"] = cur
    # 개장 전에는 1분 창이 되어 비교가 성립하지 않는다 → 전일 '마감 컷'과 비교하고 판정은 보류.
    preopen = cur.get("session_state") == "preopen" or cut_hhmm < "09:05"
    cmp_cut = "15:45" if preopen else cut_hhmm
    doc["compare_cut"] = cmp_cut
    doc["cut_in_future"] = kst_epoch(date_str, cut_hhmm) > int(now_kst().timestamp()) + 60
    yesterday = (datetime.strptime(date_str, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")
    prev = kr_block(cmp_cut, yesterday, detail=False)
    doc["previous_day"] = {k: prev.get(k) for k in ("date", "completed", "completed_basis", "target",
                                                    "coverage_pct", "unprocessed", "on_time", "fresh")}
    doc["delta_vs_prev"] = (int(cur["completed"]) - int(prev["completed"])) if not preopen else None
    target = cur.get("target") or 0
    done = cur.get("completed") or 0
    if not cur.get("ok"):
        doc["verdict"] = "unknown"
    elif preopen:
        doc["verdict"] = "pending_preopen"
    elif doc.get("cut_in_future"):
        doc["verdict"] = "pending_cut"
    elif cut_hhmm < "15:40":
        doc["verdict"] = "pending_intraday"
    else:
        doc["verdict"] = ("recovered" if target and done / target >= 0.90 else
                          "recovering" if target and done / target >= 0.60 else "unresolved")
    doc["verdict_rule"] = ("복구=①봉보유 ≥ 90% · 복구중 = 60~90% · 미해결 < 60% (분모=fetch_log 고유 종목). "
                           "개장 전에는 판정 보류(pending_preopen) — 전일 마감 컷과만 비교한다.")
    doc["candidate_zero_suffix"] = candidate_suffix(cur)
    if doc.get("cut_in_future"):
        doc["note"] = ("컷 시각(%s) 전에 실행됐다 — current 값은 진행 중 스냅숏이며 최종값이 아니다. "
                       "마감 뒤 다시 실행하면 그때가 최종 판정이다." % cut_hhmm)
    return doc


def candidate_suffix(m: dict) -> str:
    """'후보 0건' 옆에 붙일 한 줄 — 평가 범위와 미처리 수(덜 끝난 스캔을 숨기지 않는다).

    2026-11-28: 휴장일·개장 전(session_state=holiday/preopen 또는 judged=false)에는 미처리를
    '스캔 미완료'로 적지 않는다 — 0/3,218 이 스캔 실패가 아닌 날이 있다(주말·휴장).
    """
    if not m.get("ok") or not m.get("target"):
        return "평가 범위 확인 불가(수집 상태 읽기 실패)"
    done, tgt = int(m.get("completed") or 0), int(m.get("target") or 0)
    un = max(0, tgt - done)
    sess = m.get("session_state")
    off = (m.get("judged") is False) or sess in ("holiday", "preopen")
    tag = "" if (un == 0 or off) else " — 스캔 미완료"
    note = ""
    if m.get("judged") is False or sess == "holiday":
        note = " (휴장일 — 마지막 거래일 기준, 미처리 판정 면제)"
    elif sess == "preopen":
        note = " (개장 전 — 아직 평가 없음)"
    return "평가 범위 %s/%s(%s%%) · 미처리 %s종목(%s%%)%s%s" % (
        f"{done:,}", f"{tgt:,}", m.get("coverage_pct"), f"{un:,}", m.get("unprocessed_pct"), tag, note) + (
        " · 404 격리 %d종목" % int(m["quarantined"]) if m.get("quarantined") else "")


# ───────────────────────────────────────────────────────────── UP
def up_block() -> dict:
    """UP 은 24시간 시장 — '오늘 방문(fetch_log)'을 완료의 기준으로 쓴다(2.3M행 스캔 회피)."""
    out = {"market": "UP"}
    db = SA_UP / "upbit_1m.db"
    if not db.exists():
        out.update(ok=False, error="upbit_1m.db 없음")
        return out
    cur = load_json(SA_UP / "collector_cursor.json", {}) or {}
    dash = load_json(SA_UP / "dashboard_stats.json", {}) or {}
    today0 = int(now_kst().replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
    con = ro(db)
    try:
        target = con.execute("SELECT COUNT(*) FROM fetch_log").fetchone()[0]
        err = con.execute("SELECT COUNT(*) FROM fetch_log WHERE status='error'").fetchone()[0]
        fl = fetch_log_rows(con, ("market", "last_fetched_at"))
        # 오늘 봉 보유: ts_kst 인덱스가 없어 COUNT(DISTINCT) 전체 스캔은 3.8~29초로 편차가 컸다.
        # 키(마켓)별 MAX(ts_utc) 는 PK 인덱스만 타서 303키 0.04초에 정확히 같은 값을 준다.
        keys = [m for (m,) in con.execute("SELECT market FROM fetch_log")]
        try:
            _d0 = int(now_kst().replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
            held = with_deadline(con, 12.0, lambda: count_keys_with_bar_in_window(
                con, "market", keys, _d0, int(now_kst().timestamp()) + 60))
            basis = "bars_today(window_probe)"
        except sqlite3.Error as exc:
            held = 0
            basis = "bars_today(read_failed:%s)" % type(exc).__name__
    finally:
        con.close()
    if not held:
        held = sum(1 for _m, t in fl if t is not None and t >= today0)
        basis = "visited_today(fetch_log fallback)"
    visited = sum(1 for _m, t in fl if t is not None and t >= today0)
    stale = sorted([m for m, t in fl if t is None or t < today0])[:5]
    out.update({
        "ok": True, "session_state": "24h",
        "target": int(target), "completed": int(held), "completed_basis": basis,
        "visited_today": int(visited),
        "unprocessed": max(0, int(target) - int(held)),
        "coverage_pct": pct(held, target), "unprocessed_pct": pct(max(0, int(target) - held), target),
        "fetch_errors": int(err), "last_bar_kst": dash.get("last_candle_kst"),
        "stale_examples": stale,
        "stale_note": "fetch_log.last_fetched_at 은 UP 에서 갱신되지 않는 행이 많다(예: KRW-BTC 11-24 기록인데 오늘 봉은 계속 유입) — 완료는 봉 기준을 쓴다",
        "excluded": None, "listed_raw": None,
        "excluded_note": "KRW 마켓만 감시(BTC/USDT 마켓 제외) — 원천 목록 수는 수집기가 남기지 않음",
        "round": {"last_batch_processed": cur.get("last_batch_processed"),
                  "last_unique_fetched": cur.get("last_unique_fetched"),
                  "last_dedup_skipped": cur.get("last_dedup_skipped"),
                  "missing_markets": len(cur.get("last_missing_markets") or [])},
        "db": {"candles_1m": dash.get("candles_1m"), "db_bytes": dash.get("db_bytes")},
        "source": "scheduled-actions/📈-업비트-모의투자-분석/state/{upbit_1m.db,dashboard_stats.json}",
    })
    return out


# ───────────────────────────────────────────────────────────── US
def us_block() -> dict:
    """US — 감시 풀(1,400) 대비 '마지막 거래일 방문'을 완료 기준으로(fetch_log 파싱, 스캔 없음)."""
    out = {"market": "US"}
    db = SA_US / "us_1m.db"
    if not db.exists():
        out.update(ok=False, error="us_1m.db 없음")
        return out
    gate = load_json(SA_US / "session_gate.json", {}) or {}
    cur = load_json(SA_US / "collector_cursor.json", {}) or {}
    uni = load_json(SA_US / "us_universe.json", {}) or {}
    manifest = load_json(SA_US / "us_scan_manifest.json", {}) or {}
    pool = set(uni.get("symbols") or [])
    con = ro(db)
    try:
        target_log = con.execute("SELECT COUNT(*) FROM fetch_log").fetchone()[0]
        err = con.execute("SELECT COUNT(*) FROM fetch_log WHERE status='error'").fetchone()[0]
        fl = fetch_log_rows(con)
        last_bar = con.execute("SELECT MAX(ts_kst) FROM candles_1m").fetchone()[0]
    finally:
        con.close()
    last_day = (last_bar or "")[:10]
    day0 = int(datetime.strptime(last_day, "%Y-%m-%d").replace(tzinfo=KST).timestamp()) if last_day else 0
    tgt = len(pool) or int(cur.get("universe_size") or target_log or 0)
    # 감시 풀 종목이 '마지막 거래일' 봉을 가졌는지 — 키별 MAX(ts_utc) 로 정확히 센다(1,400키 ≈ 0.2초)
    con = ro(db)
    try:
        keys = sorted(pool) if pool else [x for (x,) in con.execute("SELECT symbol FROM fetch_log")]
        _d0 = int(datetime.strptime(last_day, "%Y-%m-%d").replace(tzinfo=KST).timestamp()) if last_day else 0
        held = with_deadline(con, 15.0, lambda: count_keys_with_bar_in_window(
            con, "symbol", keys, _d0, _d0 + 86400))
        held_basis = "bars_on_last_session_day(window_probe)"
    except sqlite3.Error as exc:
        held = sum(1 for x, t in fl if (not pool or x in pool) and t is not None and t >= day0)
        held_basis = "visited_on_last_session_day(fetch_log fallback:%s)" % type(exc).__name__
    finally:
        con.close()
    out.update({
        "ok": True,
        "session_state": gate.get("kind"),
        "in_session": bool(gate.get("in_session")),
        "target": int(tgt),
        "target_source": "us_universe.json 감시 풀" if pool else "collector_cursor.universe_size",
        "fetch_log_rows": int(target_log),
        "universe_base": cur.get("universe_base"),
        "universe_dynamic": cur.get("universe_dynamic"),
        "completed": int(held),
        "completed_basis": held_basis,
        "visited_today": int(held),
        "unprocessed": max(0, int(tgt) - int(held)),
        "coverage_pct": pct(int(held), tgt),
        "unprocessed_pct": pct(max(0, int(tgt) - int(held)), tgt),
        "fetch_errors": int(err),
        "last_bar_kst": last_bar,
        "excluded": None,
        "excluded_note": "후보 목록에서 시총·유동성 조건 미달로 제외(수집기는 제외 수를 남기지 않음)",
        "scan_manifest": {"bars": (manifest.get("data") or {}).get("bars"),
                          "symbols": (manifest.get("data") or {}).get("symbols"),
                          "max_bar_kst": (manifest.get("data") or {}).get("max_bar_kst")},
        "source": "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/{us_1m.db,us_universe.json}",
    })
    if gate.get("kind") == "holiday":
        out["note"] = "휴장일 — 완료/미처리는 '마지막 거래일' 기준이다(미처리 판정 면제)"
        out["judged"] = False
    return out


# ───────────────────────────────────────────────────────────── 기록·감지
def history_samples(day: str) -> list:
    rows = []
    if OUT_HIST.exists():
        for line in OUT_HIST.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except ValueError:
                continue
    return [r for r in rows if r.get("date") != day]


def backfill_history() -> None:
    """91차 이전 실측(트랙B 2.1)을 기준선으로 넣는다 — 없으면 감지가 첫날부터 헛돈다."""
    known = {
        "2026-11-23": {"completed": 3098, "target": 3210},
        "2026-11-24": {"completed": 3085, "target": 3210},
        "2026-11-25": {"completed": 2310, "target": 3210},
        "2026-11-26": {"completed": 1400, "target": 3210},
    }
    have = {}
    if OUT_HIST.exists():
        for line in OUT_HIST.read_text(encoding="utf-8").splitlines():
            try:
                r = json.loads(line)
            except ValueError:
                continue
            have.setdefault(r.get("date"), r)
    add = []
    for d, v in known.items():
        if d in have:
            continue
        add.append({"date": d, "market": "KR", "cut": "15:45", "target": v["target"],
                    "completed": v["completed"], "unprocessed": v["target"] - v["completed"],
                    "coverage_pct": pct(v["completed"], v["target"]),
                    "source": "gpt_91st_track_b_20261127(2.1)", "backfilled": True})
    if add:
        with OUT_HIST.open("a", encoding="utf-8") as fh:
            for r in sorted(add, key=lambda x: x["date"]):
                fh.write(json.dumps(r, ensure_ascii=False) + "\n")


def detect(blocks: dict, today: str) -> list:
    hist = history_samples(today)
    kr = blocks.get("KR") or {}
    # 개장 전·휴장일·수집 전에는 판정하지 않는다(0종목이 정상인 시각에 '급감'을 만들지 않는다).
    # 장중 중간값(09:15 등)을 마감 기준선과 비교하면 '급감'이 가짜로 뜬다 — 마감 컷(≥15:40)만 판정한다.
    kr_judged = (bool(kr.get("ok")) and kr.get("cut", "00:00") >= "15:40"
                 and (int(kr.get("completed") or 0) > 0 or kr.get("session_state") == "historical"))
    kr_hist = sorted([r for r in hist if r.get("market") == "KR" and r.get("coverage_pct") is not None
                      and (r.get("cut") or "15:45") >= "15:40"], key=lambda r: r["date"])[-5:]
    alerts = []
    if kr_judged and kr_hist:
        base = statistics.median([r["coverage_pct"] for r in kr_hist])
        base_done = statistics.median([r["completed"] for r in kr_hist])
        cur_pct, cur_done = kr.get("coverage_pct") or 0, kr.get("completed") or 0
        if cur_pct is not None and (base - cur_pct >= DROP_PCT_POINT or cur_done < base_done * DROP_RATIO):
            alerts.append(dict(kind="scan_drop", market="KR", severity="alert",
                               evidence={"today_pct": cur_pct, "baseline_pct": round(base, 1),
                                         "today_completed": cur_done, "baseline_completed": int(base_done),
                                         "samples": [r["date"] for r in kr_hist]},
                               cause=kr_cause(kr)))
    # 반복 이월: 미처리 비율 25% 이상이 오늘 포함 2일 연속
    series = kr_hist + ([{"date": today, "unprocessed_pct": kr.get("unprocessed_pct"),
                          "completed": kr.get("completed"), "target": kr.get("target")}]
                        if kr_judged else [])
    tail = series[-2:]
    if kr_judged and len(tail) == 2 and all((r.get("unprocessed_pct") or 0) >= CARRYOVER_UNPROCESSED * 100 for r in tail):
        alerts.append(dict(kind="carryover_repeat", market="KR", severity="alert",
                           evidence={"days": [r["date"] for r in tail],
                                     "unprocessed_pct": [r.get("unprocessed_pct") for r in tail],
                                     "threshold_pct": CARRYOVER_UNPROCESSED * 100},
                           cause=kr_cause(kr)))
    # 회차 처리량 저하
    rot = ((kr.get("round") or {}).get("rotation"))
    if kr_judged and isinstance(rot, int) and rot < ROUND_YIELD_MIN:
        alerts.append(dict(kind="round_yield_low", market="KR", severity="warn",
                           evidence={"round_rotation": rot, "threshold": ROUND_YIELD_MIN,
                                     "budget_s": (kr.get("round") or {}).get("budget_s"),
                                     "elapsed_s": (kr.get("round") or {}).get("elapsed_s"),
                                     "naver_seconds": (kr.get("round") or {}).get("naver_seconds")},
                           cause=kr_cause(kr)))
    # UP·US 급감(세션 중일 때만 판정)
    for mk in ("UP", "US"):
        b = blocks.get(mk) or {}
        if not b.get("ok") or b.get("judged") is False:
            continue
        h = sorted([r for r in hist if r.get("market") == mk and r.get("coverage_pct") is not None],
                   key=lambda r: r["date"])[-5:]
        if not h:
            continue
        base = statistics.median([r["coverage_pct"] for r in h])
        if (b.get("coverage_pct") or 0) + DROP_PCT_POINT <= base:
            alerts.append(dict(kind="scan_drop", market=mk, severity="alert",
                               evidence={"today_pct": b.get("coverage_pct"), "baseline_pct": round(base, 1),
                                         "samples": [r["date"] for r in h]},
                               cause="%s 커버리지가 기준선보다 %s%%p 낮다 — 수집기 회차·유니버스 변경 이력 확인" % (
                                   mk, round(base - (b.get("coverage_pct") or 0), 1))))
    for a in alerts:
        a["sig"] = "SCAN_" + hashlib.sha1(
            json.dumps([a["market"], a["kind"], today], sort_keys=True).encode()).hexdigest()[:10].upper()
        a["date"] = today
        a["detected_at"] = now_kst().isoformat(timespec="seconds")
    return alerts


def kr_cause(kr: dict) -> str:
    """원인 진단 문장 — 실측 숫자만으로 쓴다(추정은 '추정'으로 표시)."""
    parts = []
    at = kr.get("attribution") or {}
    if at.get("missing_unvisited") is not None:
        parts.append("순환 미방문 %s종목 · 요청 실패 %s · 방문했으나 봉 0 %s" % (
            at.get("missing_unvisited"), at.get("missing_error"), at.get("missing_visited_no_bars")))
    r = kr.get("round") or {}
    if r.get("rotation") is not None:
        parts.append("최근 회차 순환 처리 %s종목(예산 %ss, 회차 %ss, 네이버 보강 %ss)" % (
            r.get("rotation"), r.get("budget_s"), r.get("elapsed_s"), r.get("naver_seconds")))
    if not parts:
        parts.append("미처리 %s/%s (%s%%)" % (kr.get("unprocessed"), kr.get("target"), kr.get("unprocessed_pct")))
    return "KR 스캔 미완료: " + " · ".join(parts) + " → 예산·선행비용(유니버스+네이버) 대비 순환 처리량 부족"


def register_queue(alerts: list) -> dict:
    """기존 연구 대기열(research/.p78_work/research_queue.json)에 중복 없이 등록."""
    q = load_json(QUEUE_PATH, {}) or {}
    items = q.get("queue") or []
    have = {it.get("id") or it.get("sig") or it.get("key") for it in items}
    added, skipped = [], []
    for a in alerts:
        if a["sig"] in have:
            skipped.append(a["sig"])
            continue
        items.append({
            "id": a["sig"], "sig": a["sig"], "priority": 1, "kind": "scan_coverage",
            "market": a["market"], "detected_at": a["detected_at"], "date": a["date"],
            "title": "[%s] %s — 원인 진단" % (a["market"], a["kind"]),
            "hypothesis": "스캔이 덜 끝난 상태에서 나온 '후보 0건'은 패턴 부재가 아니다 — 커버리지를 먼저 복구해야 판정이 성립한다",
            "basis": a.get("cause") or "",
            "next_test": ("커버리지를 기준선(3,085/3,210)으로 복구한 뒤 같은 조건에서 후보·정밀도를 다시 측정하고, "
                          "복구 전/후 평가표본을 분리 기록"),
            "evidence": a.get("evidence"),
            "blocked_by": "",
        })
        added.append(a["sig"])
    q["queue"] = items
    q["generated_kst"] = now_kst().strftime("%Y-%m-%d %H:%M:%S")
    q["last_scan_coverage_append"] = {"added": added, "skipped": skipped,
                                      "at": now_kst().isoformat(timespec="seconds")}
    save_json(QUEUE_PATH, q)
    return {"added": added, "skipped": skipped, "queue_size": len(items)}


def register_knowledge(alerts: list) -> dict:
    """knowledge.db `scan_anomalies` 에 멱등 적재(기존 연구 원장과 같은 DB, 새 테이블만 추가)."""
    if not KNOWLEDGE_DB.exists():
        return {"ok": False, "error": "knowledge.db 없음"}
    con = sqlite3.connect(str(KNOWLEDGE_DB), timeout=15)
    try:
        con.execute("PRAGMA busy_timeout=15000")
        con.execute("""CREATE TABLE IF NOT EXISTS scan_anomalies(
            anomaly_id TEXT PRIMARY KEY, market TEXT NOT NULL, kind TEXT NOT NULL,
            detected_at TEXT NOT NULL, date TEXT NOT NULL, severity TEXT,
            cause TEXT, evidence_json TEXT, status TEXT NOT NULL DEFAULT 'open',
            fixed_at TEXT, fixed_by TEXT)""")
        n = 0
        for a in alerts:
            con.execute(
                "INSERT OR REPLACE INTO scan_anomalies(anomaly_id,market,kind,detected_at,date,severity,"
                "cause,evidence_json,status) VALUES(?,?,?,?,?,?,?,?,"
                "COALESCE((SELECT status FROM scan_anomalies WHERE anomaly_id=?),'open'))",
                (a["sig"], a["market"], a["kind"], a["detected_at"], a["date"], a.get("severity"),
                 a.get("cause"), json.dumps(a.get("evidence"), ensure_ascii=False), a["sig"]))
            n += 1
        con.commit()
        total = con.execute("SELECT COUNT(*) FROM scan_anomalies").fetchone()[0]
        return {"ok": True, "upserted": n, "rows": total}
    except Exception as exc:
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
    finally:
        con.close()


def close_anomalies(block: dict) -> dict:
    """오늘 커버리지가 정상 범위면 열린 이상을 'recovered'로 닫는다(복구 여부를 원장에 남긴다)."""
    if not KNOWLEDGE_DB.exists() or not block.get("ok"):
        return {}
    tgt, done = block.get("target") or 0, block.get("completed") or 0
    if not tgt or done / tgt < 0.90:
        return {"closed": 0, "reason": "복구 기준(90%) 미달"}
    con = sqlite3.connect(str(KNOWLEDGE_DB), timeout=15)
    try:
        con.execute("PRAGMA busy_timeout=15000")
        con.execute("CREATE TABLE IF NOT EXISTS scan_anomalies("
                    "anomaly_id TEXT PRIMARY KEY, market TEXT NOT NULL, kind TEXT NOT NULL,"
                    "detected_at TEXT NOT NULL, date TEXT NOT NULL, severity TEXT, cause TEXT,"
                    "evidence_json TEXT, status TEXT NOT NULL DEFAULT 'open', fixed_at TEXT, fixed_by TEXT)")
        cur = con.execute("UPDATE scan_anomalies SET status='recovered', fixed_at=?, fixed_by=? "
                          "WHERE market='KR' AND status='open'",
                          (now_kst().isoformat(timespec="seconds"),
                           "scan_coverage.py 자동 판정(커버리지 %s%%)" % block.get("coverage_pct")))
        con.commit()
        return {"closed": cur.rowcount}
    except Exception as exc:
        return {"error": f"{type(exc).__name__}: {exc}"}
    finally:
        con.close()


# ───────────────────────────────────────────────────────────── main
def build(cut: str, date_str: str, detail: bool = True) -> dict:
    blocks = {"UP": up_block(), "KR": kr_block(cut, date_str, detail=detail), "US": us_block()}
    doc = {
        "kind": "scan_coverage", "schema": 1,
        "as_of": now_kst().isoformat(timespec="seconds"),
        "date": date_str, "cut": cut,
        "definitions": {
            "target": "감시 대상 = 수집기 fetch_log 고유 종목(유니버스)",
            "completed": "완료 = 대상 중 해당 세션(장중) 1분봉을 가진 종목",
            "excluded": "제외 = 유니버스 구성에서 걸러진 종목(비코드·저가·ETF/ETN/스팩/우선주 등)",
            "quarantined": ("격리 = Yahoo 404 를 계속 내는 종목(봉 0 + 404 / 연속 3회 404 / 유니버스 밖 잔존) — "
                            "순환 재시도에서 빠지고 1·2·4·7일 간격으로 자동 재시도(state/yahoo_404_quarantine.json)"),
            "unprocessed": "미처리 = 대상 − 완료 (스캔이 덜 끝난 종목)",
            "note": "UP 은 24시간 시장이라 '오늘 00:00 이후 봉', US 는 '마지막 거래일 봉' 기준",
        },
        "markets": blocks,
        "candidate_zero_suffix": {k: candidate_suffix(v) for k, v in blocks.items()},
    }
    return doc


def main() -> int:
    ap = argparse.ArgumentParser(description="3시장 스캔 커버리지 집계·감지")
    ap.add_argument("--date", default=None)
    ap.add_argument("--cut", default=None, help="컷 HH:MM (기본: 현재 시각, 09:00~15:45 클램프)")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--no-queue", action="store_true")
    ap.add_argument("--no-write", action="store_true")
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--merge", default=None,
                    help="이 경로의 기존 보고 JSON에 scan_coverage 키로 합친다(다른 트랙 산출물과 충돌 없이)")
    ap.add_argument("--merge-key", default="scan_coverage")
    ap.add_argument("--light", action="store_true",
                    help="KR 상세(on_time·fresh·attribution)를 생략한다 — 5분 회차 예산용")
    ap.add_argument("--out", default=None,
                    help="결과 JSON 을 이 경로에만 쓴다(예약 check state/ 사본). 지정 시 research/ 기록·대기열 등록 생략")
    a = ap.parse_args()
    t_start = time.time()
    now = now_kst()
    date_str = a.date or now.strftime("%Y-%m-%d")
    cut = a.cut
    cut_note = None
    if not cut:
        hm = (now.hour, now.minute)
        if hm < (9, 0):
            cut, cut_note = "09:00", "개장 전 — 09:00 기준으로 계산"
        elif hm > (15, 45):
            cut, cut_note = "15:45", "장 마감 후 — 15:45 마감 컷"
        else:
            cut = "%02d:%02d" % hm
    cut_ahead = kst_epoch(date_str, cut) > int(now.timestamp()) + 60
    doc = build(cut, date_str, detail=not a.light)
    doc["cut_note"] = cut_note
    doc["cut_in_future"] = cut_ahead
    doc["alerts"] = detect(doc["markets"], date_str)
    doc["producer"] = dict(script="research/scan_coverage.py", mode=("light" if a.light else "full"),
                           elapsed_s=None)
    # --out: state/ 사본만 쓴다(예약 check 샌드박스는 research/ 쓰기 불가).
    if a.out:
        out_path = Path(a.out)
        doc["producer"]["elapsed_s"] = round(time.time() - t_start, 2)
        doc["written"] = {"out": str(out_path)}
        doc["detection"] = {"skipped": "--out: research/ 기록·대기열·knowledge.db 등록 생략"}
        save_json(out_path, doc)
        if a.json:
            print(json.dumps(doc, ensure_ascii=False, indent=1))
        elif not a.quiet:
            print("wrote %s (%s mode, %.2fs)" % (out_path, doc["producer"]["mode"],
                                                  doc["producer"]["elapsed_s"]))
            for k in ("UP", "KR", "US"):
                m = doc["markets"][k]
                print(" %-2s 대상 %s · 완료 %s(%s%%) · 제외 %s · 미처리 %s [%s]" % (
                    k, m.get("target"), m.get("completed"), m.get("coverage_pct"),
                    m.get("excluded"), m.get("unprocessed"), m.get("session_state")))
        return 0
    if not a.no_write:
        save_json(OUT_KR, kr_recovery(date_str, cut))
        backfill_history()
        kr = doc["markets"]["KR"]
        # 기록은 '실제로 거래가 있는 시각'의 값만 남긴다(개장 전 0종목이 기준선을 오염시키지 않게).
        # 명시 컷이면 '그 컷 시각이 이미 지났는가'로만 판단한다(장중에 15:45 컷을 미리 돌려도 기준선을 오염시키지 않게).
        # 컷을 주지 않은 라이브 측정이면 장중·마감 상태를 신뢰한다.
        attested = ((a.cut is not None and not cut_ahead)
                    or (a.cut is None and kr.get("session_state") in ("in_session", "postclose")))
        # 일별 기준선에는 '마감 컷(≥15:40)' 값만 남긴다 — 장중 스냅숏은 다음 날 비교를 흐린다.
        attested = attested and cut >= "15:40"
        if kr.get("ok") and attested:
            row = {"date": date_str, "market": "KR", "cut": cut, "attested": True,
                   "target": kr["target"], "completed": kr["completed"],
                   "unprocessed": kr["unprocessed"], "coverage_pct": kr["coverage_pct"],
                   "unprocessed_pct": kr["unprocessed_pct"], "on_time": kr["on_time"],
                   "round_rotation": (kr.get("round") or {}).get("rotation"),
                   "source": "scan_coverage.py"}
            prev = [r for r in (history_samples(date_str)) if r.get("market") == "KR"]
            rows = prev + [row]
            rows = sorted(rows, key=lambda r: r.get("date") or "")[-HISTORY_KEEP:]
            other = [r for r in history_samples(date_str) if r.get("market") != "KR"]
            with OUT_HIST.open("w", encoding="utf-8") as fh:
                for r in sorted(other + rows, key=lambda r: (r.get("date") or "", r.get("market") or "")):
                    fh.write(json.dumps(r, ensure_ascii=False) + "\n")
        res = {"alerts": doc["alerts"], "queue": None, "knowledge": None, "closed": None}
        if not a.no_queue and doc["alerts"]:
            res["queue"] = register_queue(doc["alerts"])
            res["knowledge"] = register_knowledge(doc["alerts"])
        if doc["markets"]["KR"].get("ok"):
            res["closed"] = close_anomalies(doc["markets"]["KR"])
        save_json(OUT_ALERTS, {"at": doc["as_of"], "alerts": doc["alerts"], **res})
        doc["written"] = {"all": str(OUT_ALL), "kr": str(OUT_KR), "history": str(OUT_HIST),
                          "alerts": str(OUT_ALERTS)}
        doc["detection"] = res
        doc["producer"]["elapsed_s"] = round(time.time() - t_start, 2)
        # 2026-11-28: `written`·`detection`·`producer.elapsed_s` 를 채운 **뒤에** 정본을 쓴다
        # (종전에는 맨 앞에서 써서 파일에는 세 키가 null 로 남았다).
        save_json(OUT_ALL, doc)
    doc["producer"]["elapsed_s"] = doc["producer"].get("elapsed_s") or round(time.time() - t_start, 2)
    if a.merge:
        target = Path(a.merge)
        base = load_json(target, {}) or {}
        base[a.merge_key] = {"as_of": doc["as_of"], "date": doc["date"], "cut": doc["cut"],
                             "markets": doc["markets"],
                             "candidate_zero_suffix": doc["candidate_zero_suffix"],
                             "alerts": doc.get("alerts") or []}
        save_json(target, base)
        if not a.quiet:
            print("merged → %s[%s]" % (a.merge, a.merge_key))
    if a.json:
        print(json.dumps(doc, ensure_ascii=False, indent=1))
    elif not a.quiet:
        print("== 스캔 커버리지 (%s %s컷) ==" % (date_str, cut))
        for k in ("UP", "KR", "US"):
            m = doc["markets"][k]
            if not m.get("ok"):
                print(" %-2s  읽기 실패: %s" % (k, m.get("error")))
                continue
            print(" %-2s  대상 %s · 완료 %s(%s%%) · 제외 %s · 격리 %s · 미처리 %s  [%s]" % (
                k, m.get("target"), m.get("completed"), m.get("coverage_pct"),
                m.get("excluded"), (m.get("quarantined") or 0), m.get("unprocessed"), m.get("session_state")))
            print("      후보0건 문구: %s" % doc["candidate_zero_suffix"][k])
        print(" 감지: %s" % ([(x["market"], x["kind"]) for x in (doc.get("alerts") or [])] or "없음"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
