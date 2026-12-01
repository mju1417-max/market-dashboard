#!/usr/bin/env python3
"""research/krx_calendar.py — 한국거래소(KRX) 영업일 캘린더 (P0-1·P0-2 공용).

왜 필요한가
  2026-11-20 P0-1 사고: KR_S16 이 평가일 T 를 **자기 일봉 DB 의 최대일**에서 유도해서,
  하루 수집이 밀리자 목표일도 같이 멈추는 '자기잠금'이 생겼다(11-18 에 고정, 11-19·11-20 미평가).
  목표일은 데이터가 아니라 **거래소 영업일 + 종가확정 시각**에서 정하고,
  실제 데이터 준비 여부는 별도의 완전성 게이트(커버리지)로 판정한다.

경계
  · 주말과 아래 공휴일만 뺀다. 목록에 없는 임시휴장은 '그날 봉이 유니버스 전 종목에 없다'는
    수집 결과로 판정해 각 트랙이 `nontrading:<날짜>` 로 남긴다(여기서는 판정하지 않는다).
  · 읽기 전용 순수 함수만 둔다(네트워크·DB 접근 없음).
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
CLOSE_FREEZE_HM = "1546"   # 평일 이 시각(KST) 이후면 당일 종가를 확정값으로 본다(시간외 단일가 종료 전)

# 한국거래소 휴장일(주말 제외). 설·추석 연휴, 대체공휴일, 임시공휴일(지방선거 등) 포함.
KRX_HOLIDAYS = set("""
2025-01-01 2025-01-28 2025-01-29 2025-01-30 2025-03-03 2025-05-05 2025-05-06
2025-06-03 2025-06-06 2025-08-15 2025-10-03 2025-10-06 2025-10-07 2025-10-08
2025-10-09 2025-12-25 2025-12-31
2026-01-01 2026-02-16 2026-02-17 2026-02-18 2026-03-02 2026-05-05 2026-05-25
2026-06-03 2026-06-06 2026-08-17 2026-09-24 2026-09-25 2026-09-26 2026-10-05
2026-10-09 2026-12-25 2026-12-31
2027-01-01 2027-02-08 2027-02-09 2027-02-10 2027-03-01 2027-05-05 2027-05-13
2027-06-07 2027-08-16 2027-09-15 2027-09-16 2027-09-17 2027-10-04 2027-10-11
2027-12-27 2027-12-31
""".split())


def now_kst(now=None):
    return now or datetime.now(KST)


def is_trading_day(date_str):
    """거래소 영업일인가(주말·공휴일 제외). date_str = 'YYYY-MM-DD'."""
    d = datetime.strptime(str(date_str)[:10], "%Y-%m-%d")
    return d.weekday() < 5 and d.strftime("%Y-%m-%d") not in KRX_HOLIDAYS


def prev_trading_day(date_str, steps=1):
    d = datetime.strptime(str(date_str)[:10], "%Y-%m-%d")
    k = 0
    while k < steps:
        d -= timedelta(days=1)
        if is_trading_day(d.strftime("%Y-%m-%d")):
            k += 1
    return d.strftime("%Y-%m-%d")


def next_trading_day(date_str, steps=1):
    d = datetime.strptime(str(date_str)[:10], "%Y-%m-%d")
    k = 0
    while k < steps:
        d += timedelta(days=1)
        if is_trading_day(d.strftime("%Y-%m-%d")):
            k += 1
    return d.strftime("%Y-%m-%d")


def target_eval_date(now=None):
    """목표 평가일 T — 거래소 영업일 + 종가확정 시각(15:46 KST) 기준. DB 최대일과 무관하다."""
    n = now_kst(now)
    today = n.strftime("%Y-%m-%d")
    if is_trading_day(today) and n.strftime("%H%M") >= CLOSE_FREEZE_HM:
        return today
    return prev_trading_day(today)


def trading_days_between(after_date, upto_date):
    """(after_date, upto_date] 구간의 거래일(오름차순). after_date 가 없으면 [upto_date]."""
    if not after_date:
        return [upto_date] if is_trading_day(upto_date) else []
    d = datetime.strptime(str(after_date)[:10], "%Y-%m-%d")
    end = datetime.strptime(str(upto_date)[:10], "%Y-%m-%d")
    out = []
    while d < end:
        d += timedelta(days=1)
        s = d.strftime("%Y-%m-%d")
        if is_trading_day(s):
            out.append(s)
    return out


def project_trading_day(start_date, n):
    """start_date 이후 n번째 거래일(공휴일 반영) — 청산예정일 표시용."""
    return next_trading_day(start_date, n)
