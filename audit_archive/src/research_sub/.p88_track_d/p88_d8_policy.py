#!/usr/bin/env python3
"""88차 트랙D — UP·US 자동 절체 정책 평가기(읽기 전용, 등록 없음).

정책(등록안의 판정 로직 그대로)
  · 트리거: 파일 크기 ≥ 상한의 85%  OR  (최근 증가율 기준 남은 일수 ≤ 2)
  · 증가율: UP = 최근 7 KST일 행수 × bytes/row, US = 최근 3거래일 ET 세션당 행수 × bytes/row
  · 실행 창: UP = 회차 유휴(heartbeat 종료 후 45초 이상) + -wal 0B, US = 장외(달력 게이트 False)
  · 안전: 백업 검증 실패 → 중단, 교체 후 통합 지문 불변 아니면 → 롤백 + 텔레그램 경보
산출: research/.p88_track_d/d8_policy.json
"""
from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
CAP = 536870912
UP = "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state"
US = "<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
OUT = "<WORKSPACE>/research/.p88_track_d/d8_policy.json"


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=60)
    c.execute("pragma busy_timeout=60000")
    c.execute("pragma temp_store=memory")
    return c


def days_to_cap(size, per_day_mib):
    hc = (CAP - size) / 1048576
    return round(hc / per_day_mib, 2) if per_day_mib > 0 else None


res = {"at_kst": datetime.now(KST).isoformat(timespec="seconds"),
       "policy": {"trigger_pct": 85, "trigger_days_to_cap": 2, "cap_bytes": CAP,
                  "keep": {"UP_days": 7, "US_sessions": 3}}}

# UP
p = f"{UP}/upbit_1m.db"
st = os.stat(p)
c = ro(p)
days = [r[0] for r in c.execute("select distinct substr(ts_kst,1,10) d from candles_1m order by d")]
per = {r[0]: r[1] for r in c.execute(
    "select substr(ts_kst,1,10) d, count(*) from candles_1m group by d")}
rows = c.execute("select count(*) from candles_1m").fetchone()[0]
c.close()
bpr = st.st_size / rows
rpd = sum(per[d] for d in days[-7:]) / 7
res["UP"] = {"path": p, "bytes": st.st_size, "mib": round(st.st_size / 1048576, 2),
             "pct_of_cap": round(st.st_size / CAP * 100, 2),
             "headroom_mib": round((CAP - st.st_size) / 1048576, 2),
             "rows": rows, "bytes_per_row": round(bpr, 2),
             "rows_per_day_7d": round(rpd), "mib_per_day_7d": round(rpd * bpr / 1048576, 2),
             "days_to_cap_7d": days_to_cap(st.st_size, rpd * bpr / 1048576),
             "trigger_at_mib": round(CAP * 0.85 / 1048576, 1),
             "mib_to_trigger": round((CAP * 0.85 - st.st_size) / 1048576, 1)}
res["UP"]["trigger"] = bool(res["UP"]["pct_of_cap"] >= 85
                            or (res["UP"]["days_to_cap_7d"] or 99) <= 2)
res["UP"]["next_check_recommendation"] = "매 30분(회차 유휴 창에서만 실행). 트리거 예상: " + (
    f"{(CAP * 0.85 - st.st_size) / 1048576 / (rpd * bpr / 1048576):.1f}일 후"
    if rpd * bpr / 1048576 > 0 else "미상")

# US
p = f"{US}/us_1m.db"
st = os.stat(p)
c = ro(p)
sess = {r[0]: r[1] for r in c.execute(
    "select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m group by d")}
rows = c.execute("select count(*) from candles_1m").fetchone()[0]
c.close()
bpr = st.st_size / rows
trading = [d for d in sorted(sess) if sess[d] > 100000][-3:]
per_sess = sum(sess[d] for d in trading) / max(1, len(trading))
res["US"] = {"path": p, "bytes": st.st_size, "mib": round(st.st_size / 1048576, 2),
             "pct_of_cap": round(st.st_size / CAP * 100, 2),
             "headroom_mib": round((CAP - st.st_size) / 1048576, 2),
             "rows": rows, "bytes_per_row": round(bpr, 2),
             "sessions": trading, "rows_per_session": round(per_sess),
             "mib_per_session": round(per_sess * bpr / 1048576, 2),
             "sessions_to_cap": round((CAP - st.st_size) / (per_sess * bpr), 2),
             "trigger_at_mib": round(CAP * 0.85 / 1048576, 1),
             "mib_to_trigger": round((CAP * 0.85 - st.st_size) / 1048576, 1)}
res["US"]["trigger"] = bool(res["US"]["pct_of_cap"] >= 85
                            or (res["US"]["sessions_to_cap"] or 99) <= 2)
res["US"]["next_check_recommendation"] = ("장외(달력 게이트 False) 30분 주기. 트리거 예상: "
                                          f"{res['US']['mib_to_trigger'] / max(0.01, res['US']['mib_per_session']):.1f}거래일 후")
json.dump(res, open(OUT, "w"), ensure_ascii=False, indent=1)
print(json.dumps(res, ensure_ascii=False, indent=1))
