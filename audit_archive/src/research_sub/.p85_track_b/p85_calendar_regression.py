#!/usr/bin/env python3
"""제85차 트랙B — US 거래소 달력 회귀시험 (11-26 휴장 · 11-27 조기폐장 · DST · 종가 경계).

실행: python3 research/.p85_track_b/p85_calendar_regression.py [--json out.json]
"""
from __future__ import annotations

import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path("<WORKSPACE>")
sys.path.insert(0, str(ROOT / "research"))
import us_market_calendar as cal  # noqa: E402

KST = ZoneInfo("Asia/Seoul")
ET = ZoneInfo("America/New_York")
RESULTS = []


def check(name, got, want, detail=None):
    ok = got == want
    RESULTS.append({"test": name, "result": "PASS" if ok else "FAIL", "got": got, "want": want,
                    "detail": detail})
    if not ok:
        print("FAIL", name, "got", got, "want", want, detail)


def kst(y, m, d, hh, mm):
    return datetime(y, m, d, hh, mm, tzinfo=KST)


def legacy_gate(now):
    """2026-11-25 이전 수집기 게이트(KST 요일·시각) — 비교 기준."""
    wd = now.weekday()
    hm = (now.hour, now.minute)
    return ((wd == 0 and hm >= (18, 0))
            or (1 <= wd <= 4 and (hm <= (10, 15) or hm >= (18, 0)))
            or (wd == 5 and hm <= (10, 15)))


# ── 1. 휴장·조기폐장 달력 사실 ───────────────────────────────────────────────
check("T1 11-26 휴장", cal.is_trading_day(date(2026, 11, 26)), False)
check("T2 11-27 조기폐장 표시", cal.session_bounds(date(2026, 11, 27))["early_close"], True)
b27 = cal.session_bounds(date(2026, 11, 27))
check("T3 11-27 정규장 13:00 ET", datetime.fromtimestamp(b27["regular_close"], tz=ET).strftime("%H:%M"), "13:00")
check("T4 11-27 에프터장 17:00 ET", datetime.fromtimestamp(b27["extended_close"], tz=ET).strftime("%H:%M"), "17:00")
check("T5 11-27 13:00 ET = 11-28 03:00 KST",
      datetime.fromtimestamp(b27["regular_close"], tz=KST).strftime("%Y-%m-%d %H:%M"),
      "2026-11-28 03:00")
check("T6 11-25 정상일 종료 16:00 ET",
      datetime.fromtimestamp(cal.session_bounds(date(2026, 11, 25))["regular_close"], tz=ET).strftime("%H:%M"),
      "16:00")
check("T7 11-28(토) 휴장", cal.is_trading_day(date(2026, 11, 28)), False)

# ── 2. 게이트: 11-26 ET 휴장일 (KST 11-26 18:00 ~ 11-27 10:15) ──────────────
for label, when in (
    ("T8  휴장일 프리마켓시각", kst(2026, 11, 26, 18, 0)),
    ("T9  휴장일 정규장시각", kst(2026, 11, 27, 1, 0)),
    ("T10 휴장일 에프터장시각", kst(2026, 11, 27, 8, 0)),
    ("T11 휴장일 게이트 종료 직전", kst(2026, 11, 27, 10, 14)),
):
    ok, info = cal.gate(when)
    check(label, (ok, info["kind"]), (False, "holiday"), info["reason"])

# 같은 시각의 옛 게이트는 계속 '장중'이었다(=16시간 15분 낭비의 근거)
waste = [t for t in (kst(2026, 11, 26, 18, 0) + timedelta(minutes=i) for i in range(0, 16 * 60 + 16))
         if legacy_gate(t) and not cal.gate(t)[0]]
check("T12 휴장일 낭비 분(옛 게이트 장중·새 게이트 아님) = 976", len(waste), 976,
      {"first": waste[0].isoformat(), "last": waste[-1].isoformat()})

# ── 3. 게이트: 11-27 조기폐장일 ──────────────────────────────────────────────
cases = [
    ("T13 조기폐장일 프리마켓", kst(2026, 11, 27, 18, 0), True, "pre"),
    ("T14 조기폐장일 정규장 개시", kst(2026, 11, 28, 0, 30), True, "regular"),
    ("T15 조기폐장일 마지막 정규분(12:59 ET)", kst(2026, 11, 28, 2, 59), True, "regular"),
    ("T16 조기폐장 종가봉(13:00 ET)", kst(2026, 11, 28, 3, 0), True, "regular"),
    ("T17 조기폐장 뒤 에프터장", kst(2026, 11, 28, 3, 1), True, "after"),
    ("T18 에프터장 종료 직전(16:59 ET)", kst(2026, 11, 28, 6, 59), True, "after"),
    ("T19 에프터장 종료(17:00 ET)", kst(2026, 11, 28, 7, 0), True, "after"),
    ("T20 유예 끝(17:15 ET)", kst(2026, 11, 28, 7, 15), True, "after"),
    ("T21 유예 초과(17:16 ET)", kst(2026, 11, 28, 7, 16), False, "closed"),
]
for label, when, want_on, want_kind in cases:
    ok, info = cal.gate(when)
    check(label, (ok, info["kind"]), (want_on, want_kind), info["reason"])

waste2 = [t for t in (kst(2026, 11, 27, 18, 0) + timedelta(minutes=i) for i in range(0, 16 * 60 + 16))
          if legacy_gate(t) and not cal.gate(t)[0]]
check("T22 조기폐장일 낭비 분 = 180 (3시간)", len(waste2), 180,
      {"first": waste2[0].isoformat(), "last": waste2[-1].isoformat()})

# ── 4. 정상일 경계 ───────────────────────────────────────────────────────────
cases = [
    ("T23 정상일 프리마켓 전(03:59 ET)", kst(2026, 11, 25, 17, 59), False, "closed"),
    ("T24 정상일 프리마켓 개시(04:00 ET)", kst(2026, 11, 25, 18, 0), True, "pre"),
    ("T25 정상일 정규장 개시 전(09:29 ET)", kst(2026, 11, 25, 23, 29), True, "pre"),
    ("T26 정상일 정규장 개시(09:30 ET)", kst(2026, 11, 25, 23, 30), True, "regular"),
    ("T27 정상일 종가봉(16:00 ET)", kst(2026, 11, 26, 6, 0), True, "regular"),
    ("T28 정상일 종가 뒤 1분(16:01 ET)", kst(2026, 11, 26, 6, 1), True, "after"),
    ("T29 정상일 에프터장 종료(20:00 ET)", kst(2026, 11, 26, 10, 0), True, "after"),
    ("T30 정상일 유예 초과(20:16 ET)", kst(2026, 11, 26, 10, 16), False, "closed"),
    ("T31 주말(토 12:00 KST)", kst(2026, 11, 28, 12, 0), False, "closed"),
]
for label, when, want_on, want_kind in cases:
    ok, info = cal.gate(when)
    check(label, (ok, info["kind"]), (want_on, want_kind), info["reason"])

# ── 5. 봉 시각 분류(부분봉 분 키 정규화 포함) ────────────────────────────────
def et_ts(y, m, d, hh, mm, ss=0):
    return int(datetime(y, m, d, hh, mm, ss, tzinfo=ET).timestamp())

t = cal.classify(et_ts(2026, 11, 25, 15, 59))
check("T32 정규장 안 봉", t["kind"], "regular")
t = cal.classify(et_ts(2026, 11, 25, 16, 0))
check("T33 16:00 종가봉", (t["kind"], t["is_close_bar"]), ("regular", True))
t = cal.classify(et_ts(2026, 11, 25, 16, 0, 30))
check("T34 16:00:30 부분봉 = 같은 분(정규장)", (t["kind"], t["aligned"], t["minute_ts_utc"]),
      ("regular", False, et_ts(2026, 11, 25, 16, 0)))
t = cal.classify(et_ts(2026, 11, 27, 13, 0, 45))
check("T35 조기폐장 13:00:45 부분봉 = 종가 분", (t["kind"], t["is_close_bar"]), ("regular", True))
t = cal.classify(et_ts(2026, 11, 27, 13, 1))
check("T36 조기폐장 13:01 = 에프터장", t["kind"], "after")
t = cal.classify(et_ts(2026, 11, 26, 11, 0))
check("T37 휴장일 봉 = holiday", t["kind"], "holiday")

# ── 6. DST ──────────────────────────────────────────────────────────────────
jul = cal.session_bounds(date(2026, 7, 15))
nov = cal.session_bounds(date(2026, 11, 25))
check("T38 7월 정규장 개장 = 22:30 KST",
      datetime.fromtimestamp(jul["regular_open"], tz=KST).strftime("%H:%M"), "22:30")
check("T39 11월 정규장 개장 = 23:30 KST",
      datetime.fromtimestamp(nov["regular_open"], tz=KST).strftime("%H:%M"), "23:30")
check("T40 7월 프리마켓 개시 = 17:00 KST",
      datetime.fromtimestamp(jul["pre_open"], tz=KST).strftime("%H:%M"), "17:00")

# ── 7. 2027 달력 (경계 넘김 안전) ────────────────────────────────────────────
check("T41 2027-11-25 휴장", cal.is_trading_day(date(2027, 11, 25)), False)
check("T42 2027-11-26 조기폐장", cal.session_bounds(date(2027, 11, 26))["early_close"], True)
check("T43 2027-12-24 관측 휴장(12/25=토)", cal.is_trading_day(date(2027, 12, 24)), False)

passed = sum(1 for r in RESULTS if r["result"] == "PASS")
summary = {"total": len(RESULTS), "pass": passed, "fail": len(RESULTS) - passed,
           "results": RESULTS}
out = ROOT / "research" / ".p85_track_b" / "calendar_regression.json"
out.parent.mkdir(parents=True, exist_ok=True)
out.write_text(json.dumps(summary, ensure_ascii=False, indent=1), encoding="utf-8")
print("PASS %d/%d" % (passed, len(RESULTS)), "->", out)
sys.exit(0 if passed == len(RESULTS) else 1)
