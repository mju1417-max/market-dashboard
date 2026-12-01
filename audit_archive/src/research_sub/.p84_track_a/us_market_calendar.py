#!/usr/bin/env python3
"""US 시장 달력 (America/New_York 기준) — 제84차 트랙A 2항.

수집기(`check.sh`)는 **요일만** 보고 장중을 판단한다. 그래서
  · 11-26(추수감사절)에는 하루 종일 요청을 던지고(전부 실패/빈 응답),
  · 11-27(조기폐장 13:00 ET)에는 장이 끝난 뒤 03:00 KST 이후로도 계속 돈다.
이 모듈은 휴장·조기폐장을 계산해 그 낭비와 오분류를 막기 위한 **판정 기준**을 제공한다.

사용
    from us_market_calendar import classify, session_bounds, is_trading_day
    classify(1795481999)          # -> dict(kind='regular'|'pre'|'after'|'closed'|'holiday', ...)
    session_bounds(date(2026,11,27))

근거: NYSE Holidays & Trading Hours(2026~2028) — Thanksgiving 2026-11-26 휴장,
     2026-11-27 13:00 ET 조기폐장, 2026-12-24 조기폐장, 2026-12-25 휴장.
"""
from __future__ import annotations

from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
KST = ZoneInfo("Asia/Seoul")

HOLIDAYS_2026 = {
    date(2026, 1, 1),    # New Year's Day
    date(2026, 1, 19),   # Martin Luther King, Jr. Day
    date(2026, 2, 16),   # Washington's Birthday
    date(2026, 4, 3),    # Good Friday
    date(2026, 5, 25),   # Memorial Day
    date(2026, 6, 19),   # Juneteenth
    date(2026, 7, 3),    # Independence Day (observed)
    date(2026, 9, 7),    # Labor Day
    date(2026, 11, 26),  # Thanksgiving
    date(2026, 12, 25),  # Christmas
}
EARLY_CLOSES_2026 = {
    date(2026, 11, 27): time(13, 0),   # day after Thanksgiving
    date(2026, 12, 24): time(13, 0),   # Christmas Eve
}
PRE_OPEN = time(4, 0)
REGULAR_OPEN = time(9, 30)
REGULAR_CLOSE = time(16, 0)
AFTER_CLOSE = time(20, 0)


def is_trading_day(d: date) -> bool:
    return d.weekday() < 5 and d not in HOLIDAYS_2026


def regular_close_time(d: date) -> time:
    return EARLY_CLOSES_2026.get(d, REGULAR_CLOSE)


def extended_close_time(d: date) -> time:
    """에프터장 종료. 조기폐장일은 13:00 + 4시간 = 17:00 ET 까지(거래소 발표 기준)."""
    if d in EARLY_CLOSES_2026:
        return time(17, 0)
    return AFTER_CLOSE


def session_bounds(d: date) -> dict:
    """ET 날짜 d 의 세션 경계(ET, 초 단위 timestamp)."""
    base = datetime.combine(d, time(0, 0), tzinfo=ET)
    def ts(t):
        return int(datetime.combine(d, t, tzinfo=ET).timestamp())
    return {
        "date_et": d.isoformat(),
        "trading_day": is_trading_day(d),
        "early_close": d in EARLY_CLOSES_2026,
        "pre_open": ts(PRE_OPEN),
        "regular_open": ts(REGULAR_OPEN),
        "regular_close": ts(regular_close_time(d)),
        "extended_close": ts(extended_close_time(d)),
        "kst_regular_open": datetime.combine(d, REGULAR_OPEN, tzinfo=ET).astimezone(KST).isoformat(),
        "kst_regular_close": datetime.combine(d, regular_close_time(d), tzinfo=ET).astimezone(KST).isoformat(),
    }


def classify(ts_utc: int) -> dict:
    """UTC 초 → 세션 분류.

    저장된 봉의 시각이 분 시작이 아닐 수 있으므로(부분봉) **분 키로 정규화한 뒤** 판정한다.
    `aligned=False` 는 그 분의 확정봉이 아닌 부분봉을 뜻한다(원 시각은 `raw_ts_utc`에 남긴다).
    """
    raw_ts = int(ts_utc)
    ts_utc = raw_ts // 60 * 60
    dt_et = datetime.fromtimestamp(ts_utc, tz=ET)
    d = dt_et.date()
    b = session_bounds(d)
    if not b["trading_day"]:
        kind = "holiday" if d in HOLIDAYS_2026 else "closed"
    elif ts_utc < b["pre_open"] or ts_utc > b["extended_close"]:
        kind = "closed"
    elif ts_utc < b["regular_open"]:
        kind = "pre"
    elif ts_utc <= b["regular_close"]:
        kind = "regular"
    else:
        kind = "after"
    return {"kind": kind, "et": dt_et.isoformat(), "kst": datetime.fromtimestamp(ts_utc, KST).isoformat(),
            "is_close_bar": bool(kind == "regular" and ts_utc == b["regular_close"]),
            "aligned": raw_ts % 60 == 0, "raw_ts_utc": raw_ts, "minute_ts_utc": ts_utc,
            "date_et": b["date_et"], "trading_day": b["trading_day"], "early_close": b["early_close"]}


if __name__ == "__main__":
    import json
    for d in (date(2026, 11, 23), date(2026, 11, 26), date(2026, 11, 27), date(2026, 11, 28), date(2026, 12, 24)):
        print(d, json.dumps(session_bounds(d), ensure_ascii=False))
