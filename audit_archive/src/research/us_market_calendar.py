#!/usr/bin/env python3
"""US 거래소 달력 (America/New_York) — 제85차 트랙B 3항 운영 모듈.

수집기(`scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh`)는 2026-11-25 이전까지
**KST 요일·시각만** 보고 장중을 판정했다. 그래서
  · 11-26(ET 추수감사절)에는 16시간 15분을 장중으로 오판해 요청을 계속 던지고,
  · 11-27(ET 13:00 조기폐장)에는 에프터장 종료 뒤 3시간 15분을 더 돌았다.
이 모듈은 **거래소 현지 날짜**로 휴장·조기폐장·정규장·장외 구간을 계산한다.

사용
    from us_market_calendar import classify, session_bounds, gate, is_trading_day
    gate(datetime.now(timezone.utc))        # -> (in_session: bool, info: dict)
    classify(1795481999)                    # -> dict(kind='pre'|'regular'|'after'|'closed'|'holiday', ...)
    session_bounds(date(2026, 11, 27))

경계
  · 판정만 한다. 수집·조회·발송은 하지 않는다.
  · 시각은 전부 America/New_York(거래소 현지) 기준이고, 반환의 kst_* 는 표기용이다.
  · 저장 봉의 시각이 분 시작이 아닐 수 있으므로(부분봉) classify 는 **분 키로 정규화한 뒤** 판정한다.

근거: NYSE Holidays & Trading Hours. 2026-11-26(목) 추수감사절 휴장,
      2026-11-27(금) 13:00 ET 조기폐장(= 11-28 03:00 KST), 2026-12-24 조기폐장, 12-25 휴장.
"""
from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
KST = ZoneInfo("Asia/Seoul")

# NYSE/Nasdaq 정규 휴장일 (2026, 2027)
HOLIDAYS = {
    date(2026, 1, 1),    # New Year's Day
    date(2026, 1, 19),   # Martin Luther King, Jr. Day
    date(2026, 2, 16),   # Washington's Birthday
    date(2026, 4, 3),    # Good Friday
    date(2026, 5, 25),   # Memorial Day
    date(2026, 6, 19),   # Juneteenth
    date(2026, 7, 3),    # Independence Day (observed, 7/4 = Sat)
    date(2026, 9, 7),    # Labor Day
    date(2026, 11, 26),  # Thanksgiving
    date(2026, 12, 25),  # Christmas
    date(2027, 1, 1),
    date(2027, 1, 18),
    date(2027, 2, 15),
    date(2027, 3, 26),
    date(2027, 5, 31),
    date(2027, 6, 18),   # Juneteenth (observed, 6/19 = Sat)
    date(2027, 7, 5),    # Independence Day (observed, 7/4 = Sun)
    date(2027, 9, 6),
    date(2027, 11, 25),
    date(2027, 12, 24),  # Christmas (observed, 12/25 = Sat)
}

# 조기폐장일: 정규장 13:00 ET 종료, 에프터장 17:00 ET 종료
EARLY_CLOSES = {
    date(2026, 11, 27): time(13, 0),   # day after Thanksgiving
    date(2026, 12, 24): time(13, 0),   # Christmas Eve
    date(2027, 11, 26): time(13, 0),   # day after Thanksgiving (2027-12-24 는 관측 휴장)
}

PRE_OPEN = time(4, 0)          # 프리마켓 개시
REGULAR_OPEN = time(9, 30)     # 정규장 개시
REGULAR_CLOSE = time(16, 0)    # 정규장 종료
AFTER_CLOSE = time(20, 0)      # 에프터장 종료(정상일)

# 수집기 유예: 마지막 봉을 받기 위한 여유(기존 10:15 KST 게이트의 15분과 같은 값)
GRACE_MIN = 15


def is_trading_day(d: date) -> bool:
    return d.weekday() < 5 and d not in HOLIDAYS


def regular_close_time(d: date) -> time:
    return EARLY_CLOSES.get(d, REGULAR_CLOSE)


def extended_close_time(d: date) -> time:
    """에프터장 종료. 조기폐장일은 13:00 + 4시간 = 17:00 ET."""
    if d in EARLY_CLOSES:
        return (datetime.combine(d, EARLY_CLOSES[d]) + timedelta(hours=4)).time()
    return AFTER_CLOSE


def _ts(d: date, t: time) -> int:
    return int(datetime.combine(d, t, tzinfo=ET).timestamp())


def session_bounds(d: date) -> dict:
    """ET 날짜 d 의 세션 경계(UTC epoch 초)."""
    close_t = regular_close_time(d)
    ext_t = extended_close_time(d)
    return {
        "date_et": d.isoformat(),
        "trading_day": is_trading_day(d),
        "holiday": d in HOLIDAYS,
        "early_close": d in EARLY_CLOSES,
        "pre_open": _ts(d, PRE_OPEN),
        "regular_open": _ts(d, REGULAR_OPEN),
        "regular_close": _ts(d, close_t),
        "extended_close": _ts(d, ext_t),
        "grace_end": _ts(d, ext_t) + GRACE_MIN * 60,
        "kst_regular_open": datetime.combine(d, REGULAR_OPEN, tzinfo=ET).astimezone(KST).isoformat(),
        "kst_regular_close": datetime.combine(d, close_t, tzinfo=ET).astimezone(KST).isoformat(),
        "kst_extended_close": datetime.combine(d, ext_t, tzinfo=ET).astimezone(KST).isoformat(),
    }


def classify(ts_utc: int) -> dict:
    """UTC epoch 초 → 세션 분류. 부분봉은 분 키로 정규화한 뒤 판정한다."""
    raw = int(ts_utc)
    ts = raw // 60 * 60
    dt_et = datetime.fromtimestamp(ts, tz=ET)
    d = dt_et.date()
    b = session_bounds(d)
    if not b["trading_day"]:
        kind = "holiday" if b["holiday"] else "closed"   # closed = 주말
    elif ts < b["pre_open"] or ts > b["extended_close"]:
        kind = "closed"
    elif ts < b["regular_open"]:
        kind = "pre"
    elif ts <= b["regular_close"]:
        kind = "regular"
    else:
        kind = "after"
    return {
        "kind": kind,
        "et": dt_et.isoformat(),
        "kst": datetime.fromtimestamp(ts, KST).isoformat(),
        "date_et": b["date_et"],
        "trading_day": b["trading_day"],
        "early_close": b["early_close"],
        "is_close_bar": bool(kind == "regular" and ts == b["regular_close"]),
        "aligned": raw % 60 == 0,
        "raw_ts_utc": raw,
        "minute_ts_utc": ts,
    }


def gate(when: datetime | None = None) -> tuple[bool, dict]:
    """수집기 게이트. when(aware datetime) 의 ET 현지 시각으로 세션 여부를 판정한다.

    in_session 은 프리마켓 개시 ~ 에프터장 종료 + GRACE_MIN 분이다.
    반환 info 는 상태 파일에 그대로 남길 수 있는 최소 필드만 담는다.
    """
    if when is None:
        when = datetime.now(timezone.utc)
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    et = when.astimezone(ET)
    d = et.date()
    b = session_bounds(d)
    ts = int(when.timestamp())
    if not b["trading_day"]:
        kind = "holiday" if b["holiday"] else "closed"
        reason = "휴장일" if b["holiday"] else "주말"
        in_session = False
    elif ts < b["pre_open"]:
        kind, reason, in_session = "closed", "프리마켓 전", False
    elif ts > b["grace_end"]:
        kind, reason, in_session = "closed", "장외 종료+유예 초과", False
    elif ts < b["regular_open"]:
        kind, reason, in_session = "pre", "프리마켓", True
    elif ts <= b["regular_close"]:
        kind, reason, in_session = "regular", "정규장", True
    else:
        kind, reason, in_session = "after", "에프터장", True
    return in_session, {
        "at_et": et.isoformat(),
        "at_kst": et.astimezone(KST).isoformat(),
        "date_et": b["date_et"],
        "kind": kind,
        "reason": reason,
        "in_session": bool(in_session),
        "early_close": b["early_close"],
        "regular_close_et": datetime.fromtimestamp(b["regular_close"], tz=ET).strftime("%H:%M"),
        "extended_close_et": datetime.fromtimestamp(b["extended_close"], tz=ET).strftime("%H:%M"),
        "grace_min": GRACE_MIN,
    }


if __name__ == "__main__":
    import json
    for d in (date(2026, 11, 25), date(2026, 11, 26), date(2026, 11, 27),
              date(2026, 11, 28), date(2026, 12, 24), date(2026, 12, 25)):
        print(d, json.dumps(session_bounds(d), ensure_ascii=False))
