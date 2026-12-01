#!/usr/bin/env python3
"""#1 US 수집 커버리지 회귀 감시 (경량 초안, 2026-11-24 트랙1).

무엇을 보는가
  `us_1m.db`(1분봉) 한 파일만 `mode=ro`로 읽어, **지금 몇 종목이 실제로 차고 있는지**를
  최근 창과 직전 창으로 나눠 비교한다. 크레딧 소진·수집기 정지·백필 실패처럼
  "조용히 종목이 사라지는" 사고를 30초 안에 문장 하나로 바꾸는 것이 목적이다.

지표(모두 실측, 추정 없음)
  cov_now      최근 window_min 동안 분당 평균 종목 수
  cov_prev     그 직전 window_min 의 같은 값 (= 기준선)
  ratio        cov_now / cov_prev
  zero_run_min 최근 창에서 연속으로 0종목이던 최장 분
  stale_p50_s  fetch_log 기준 종목별 마지막 수집 경과의 중앙값
  receipt_p90  최근 30분 봉의 (봉 마감 → 최초 수신) 지연 p90
  hb_gap_s     check_heartbeat.log 마지막 두 줄의 시간 간격

판정
  ALERT: ratio < 0.60 · zero_run_min ≥ 10 · hb_gap_s > 900 · cov_now < 10
  WARN : ratio < 0.85 · stale_p50_s > 3600 · receipt_p90 > 600
  OK   : 그 밖

경계
  · 원천은 읽기 전용. state 파일은 자기 경로(--out)에만 쓴다.
  · 텔레그램 발송·AI 호출 없음(0원). 종료코드는 기본 0(호출자가 판단), --strict 면 ALERT=2.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import statistics
import sys
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
DEFAULT_DB = ("<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db")
DEFAULT_HB = ("<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/"
              "check_heartbeat.log")


def _connect(path):
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=10)
    con.execute("PRAGMA query_only=ON")
    return con


def _minute_count(con, start_ts, end_ts):
    """[start,end) 분당 distinct 종목 수 목록."""
    rows = con.execute(
        "SELECT (ts_utc/60)*60 AS m, COUNT(DISTINCT symbol) AS n FROM candles_1m "
        "WHERE ts_utc >= ? AND ts_utc < ? GROUP BY m ORDER BY m", (start_ts, end_ts)).fetchall()
    return {int(m): int(n) for m, n in rows}


def _fresh_count(con, start_ts, end_ts, max_lag=300):
    """분당 **제때(≤max_lag초) 도착한** 봉의 종목 수.

    백필로 과거 봉이 채워지면 '봉 존재' 지표는 회복된 것처럼 보인다. 실제 수집이 살아 있는지는
    '봉 마감 후 5분 안에 도착한 봉'만 세야 드러난다(2026-11-24 사고의 신호).
    """
    rows = con.execute(
        "SELECT (bar_ts/60)*60 AS m, COUNT(DISTINCT symbol) AS n FROM bar_receipts "
        "WHERE bar_ts >= ? AND bar_ts < ? AND (received_at - bar_ts) <= ? "
        "GROUP BY m ORDER BY m", (start_ts, end_ts, max_lag)).fetchall()
    return {int(m): int(n) for m, n in rows}


def _zero_run(minutes, start_ts, end_ts, step=60):
    best = cur = 0
    t = start_ts
    while t < end_ts:
        if minutes.get(t, 0) == 0:
            cur += step // 60
            best = max(best, cur)
        else:
            cur = 0
        t += step
    return best


def _stale_p50(con, now):
    stamps = [r[0] for r in con.execute(
        "SELECT last_fetched_at FROM fetch_log WHERE last_fetched_at IS NOT NULL")]
    ages = []
    for s in stamps:
        try:
            ages.append((now - datetime.fromisoformat(s).timestamp()))
        except ValueError:
            continue
    return round(statistics.median(ages), 1) if ages else None


def _receipt_p90(con, now, lookback=1800):
    rows = [r[0] for r in con.execute(
        "SELECT received_at - bar_ts FROM bar_receipts WHERE bar_ts >= ?",
        (int(now) - lookback,))]
    if not rows:
        return None
    rows.sort()
    return round(rows[min(len(rows) - 1, int(len(rows) * 0.9))], 1)


def _hb_gap(path, now):
    if not path or not os.path.exists(path):
        return None
    last = []
    with open(path, encoding="utf-8", errors="replace") as fh:
        for line in fh:
            if not line.strip():
                continue
            last.append(line)
            if len(last) > 3:
                last.pop(0)
    stamps = []
    for line in last:
        head = line.split("\t")[0].strip()
        try:
            stamps.append(datetime.strptime(head, "%Y-%m-%d %H:%M:%S KST")
                          .replace(tzinfo=KST).timestamp())
        except ValueError:
            continue
    if len(stamps) >= 2:
        return round(stamps[-1] - stamps[-2], 1)
    if stamps:
        return round(now - stamps[-1], 1)
    return None


def _arrival_count(con, start_ts, end_ts):
    """분당 **도착**(received_at) 종목 수 — ix_bar_receipts_at 를 타는 경량 경로.

    candles_1m 로 '봉 존재'를 세면 백필로 채워진 과거 구간이 회복처럼 보이고,
    ts_utc 인덱스가 없어 전표 스캔(콜드 20초)이 든다. 2026-11-24 82차 트랙A 연결판은
    수신기록(최대 3일 보관)으로 **제때 도착**만 세는 이 경로를 기본으로 쓴다.
    """
    rows = con.execute(
        "SELECT (received_at/60)*60 AS m, COUNT(DISTINCT symbol) AS n FROM bar_receipts "
        "WHERE received_at >= ? AND received_at < ? GROUP BY m ORDER BY m",
        (start_ts, end_ts)).fetchall()
    return {int(m): int(n) for m, n in rows}


def _us_regular_session(now_ts):
    """KST 23:30~06:00 이 미국 정규장(EDT/EST 무관, 이 저장소 규약). 주말은 제외."""
    d = datetime.fromtimestamp(now_ts, KST)
    mins = d.hour * 60 + d.minute
    if d.weekday() >= 5:
        return False
    return mins >= 23 * 60 + 30 or mins < 6 * 60


def assess(db=DEFAULT_DB, hb=DEFAULT_HB, now=None, window_min=60, baseline_min=180,
           session_now=None, light=False):
    now = int(now if now is not None else datetime.now(timezone.utc).timestamp())
    # 정규장 밖(프리·애프터마켓)에는 봉 도착 자체가 종목별 거래 유무에 따라 줄어드는 것이 정상이다.
    # 그래서 비율 경보는 정규장 안에서만 낸다(장 밖은 하트비트·정체·도착 0 연속으로 본다).
    in_session = _us_regular_session(now) if session_now is None else bool(session_now)
    now_min = (now // 60) * 60
    con = _connect(db)
    try:
        w0 = now_min - window_min * 60
        w1 = w0 - baseline_min * 60
        if light:
            cur, prev = _arrival_count(con, w0, now_min), _arrival_count(con, w1, w0)
        else:
            try:
                cur = _minute_count(con, w0, now_min)
                prev = _minute_count(con, w1, w0)
            except sqlite3.Error:
                cur, prev = {}, {}
        try:
            total = con.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
            max_ts = con.execute("SELECT MAX(ts_utc) FROM candles_1m").fetchone()[0]
        except sqlite3.Error:
            total, max_ts = 0, None
        # 분모는 **창 전체 분**(봉이 없는 분 = 0종목). 그래야 수집 정지가 평균을 끌어내린다.
        exp_now = max(1, window_min)
        exp_prev = max(1, baseline_min)
        cov_now = round(sum(cur.values()) / exp_now, 2)
        cov_prev = round(sum(prev.values()) / exp_prev, 2)
        ratio = round(cov_now / cov_prev, 3) if cov_prev else None
        zero_run = _zero_run(cur, w0, now_min)
        try:
            stale = _stale_p50(con, now)
        except sqlite3.Error:
            stale = None
        try:
            receipt = _receipt_p90(con, now, lookback=900 if light else 1800)
        except sqlite3.Error:
            receipt = None
        try:
            fresh_now_map = _fresh_count(con, w0, now_min)
            fresh_prev_map = _fresh_count(con, w1, w0)
        except sqlite3.Error:
            fresh_now_map, fresh_prev_map = {}, {}
        fresh_now = round(sum(fresh_now_map.values()) / exp_now, 2)
        fresh_prev = round(sum(fresh_prev_map.values()) / exp_prev, 2)
        fresh_ratio = round(fresh_now / fresh_prev, 3) if fresh_prev else None
    finally:
        con.close()
    hb_gap = _hb_gap(hb, now)

    alerts, warns = [], []
    if light:
        # 경량 모드: '봉 존재' 대신 '제때 도착'을 주지표로 쓴다(장 마감 뒤에는 봉이 안 늘어도 정상).
        cov_now = cov_prev = None
        ratio = None
    if in_session:
        if cov_now is not None and cov_now < 10:
            alerts.append("coverage_collapsed(cov_now=%.1f)" % cov_now)
        if ratio is not None and ratio < 0.60:
            alerts.append("coverage_ratio_low(%.2f)" % ratio)
        elif ratio is not None and ratio < 0.85:
            warns.append("coverage_ratio_soft(%.2f)" % ratio)
        if fresh_ratio is not None and fresh_ratio < 0.60:
            alerts.append("fresh_coverage_ratio_low(%.2f)" % fresh_ratio)
        elif light and fresh_ratio is not None and fresh_ratio < 0.85:
            warns.append("fresh_coverage_soft(%.2f)" % fresh_ratio)
        if zero_run >= 10:
            alerts.append("zero_bar_run_min(%d)" % zero_run)
    else:
        if zero_run >= 30:
            alerts.append("zero_bar_run_min_offsession(%d)" % zero_run)
    if hb_gap is not None and hb_gap > 900:
        alerts.append("heartbeat_gap_s(%.0f)" % hb_gap)
    if stale is not None and stale > 3600:
        warns.append("stale_p50_s(%.0f)" % stale)
    if receipt is not None and receipt > 600:
        warns.append("receipt_p90_s(%.0f)" % receipt)
    verdict = "ALERT" if alerts else ("WARN" if warns else "OK")
    return {
        "verdict": verdict,
        "at": datetime.fromtimestamp(now, KST).strftime("%Y-%m-%dT%H:%M:%S"),
        "us_regular_session": in_session,
        "db": db,
        "window_min": window_min, "baseline_min": baseline_min,
        "coverage": {"now": cov_now, "prev": cov_prev, "ratio": ratio,
                     "peak_now": max(cur.values()) if cur else 0,
                     "zero_run_min": zero_run},
        # 백필에 속지 않는 '제때 도착' 커버리지(≤300초)
        "fresh_coverage": {"now": fresh_now, "prev": fresh_prev, "ratio": fresh_ratio},
        "staleness": {"stale_p50_s": stale, "receipt_p90_s": receipt,
                      "heartbeat_gap_s": hb_gap,
                      "db_last_bar": (datetime.fromtimestamp(max_ts, KST).strftime("%Y-%m-%dT%H:%M:%S")
                                      if max_ts else None),
                      "total_bars": total},
        "alerts": alerts, "warns": warns,
        "thresholds": {"alert_fresh_ratio": 0.60, "alert_ratio": 0.60, "warn_ratio": 0.85, "alert_zero_run_min": 10,
                       "alert_hb_gap_s": 900, "warn_stale_p50_s": 3600,
                       "warn_receipt_p90_s": 600},
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--heartbeat", default=DEFAULT_HB)
    ap.add_argument("--now", type=int, default=None)
    ap.add_argument("--window-min", type=int, default=60)
    ap.add_argument("--baseline-min", type=int, default=180)
    ap.add_argument("--out", default=None)
    ap.add_argument("--strict", action="store_true", help="ALERT면 exit 2")
    ap.add_argument("--log", default=None,
                    help="한 줄 요약을 append할 파일(예: state/us_coverage_guard.log)")
    ap.add_argument("--light", action="store_true",
                    help="수신기록 인덱스만 쓰는 경량 모드(예약 check.sh 60초 예산용)")
    a = ap.parse_args()
    rep = assess(a.db, a.heartbeat, a.now, a.window_min, a.baseline_min, light=a.light)
    if a.light:
        rep["mode"] = "light"
    text = json.dumps(rep, ensure_ascii=False)
    if a.out:
        with open(a.out, "w", encoding="utf-8") as fh:
            fh.write(text + "\n")
    print(text)
    if a.log:
        try:
            with open(a.log, "a", encoding="utf-8") as fh:
                fh.write("%s\t%s\t%s\t%s\n" % (
                    rep["at"], rep["verdict"],
                    "mode=light" if a.light else "mode=full",
                    (rep.get("alerts") or rep.get("warns") or ["-"])))
        except OSError:
            pass
    if a.strict and rep["verdict"] == "ALERT":
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
