#!/usr/bin/env python3
"""제84차 트랙A 2항 — 회귀 시험: 달력(휴장·조기폐장·DST) + 부분봉 처리 5개 시나리오.

· 부분봉 시험은 메모리 SQLite 에 최소 데이터를 넣고 세 정책(RAW / NORM_LAST / CONF_FIRST)으로
  조회 결과를 비교한다. **원본 DB는 읽지 않고 건드리지도 않는다.**
· 각 시험은 기대값과 함께 PASS/FAIL 로 남긴다.
"""
import json, sqlite3, os
from datetime import datetime, date, timezone, timedelta
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from us_market_calendar import classify, session_bounds, is_trading_day, regular_close_time, ET, KST

ROOT = "<WORKSPACE>"
OUTP = f"{ROOT}/research/.p84_track_a/calendar_partial"
os.makedirs(OUTP, exist_ok=True)
R = []


def check(name, cond, detail):
    R.append({"test": name, "pass": bool(cond), "detail": detail})


# ---------------- 1) 달력 ----------------
b1126 = session_bounds(date(2026, 11, 26))
check("D1 11-26 ET 휴장", b1126["trading_day"] is False and b1126["early_close"] is False, b1126)
c = classify(int(datetime(2026, 11, 26, 15, 0, tzinfo=ET).timestamp()))
check("D2 11-26 15:00 ET 봉 = holiday", c["kind"] == "holiday", c)

b1127 = session_bounds(date(2026, 11, 27))
check("D3 11-27 거래일·조기폐장 13:00", b1127["trading_day"] and b1127["early_close"]
      and b1127["regular_close"] - b1127["regular_open"] == 3 * 3600 + 1800,
      {"open": b1127["kst_regular_open"], "close": b1127["kst_regular_close"],
       "regular_seconds": b1127["regular_close"] - b1127["regular_open"]})
check("D4 11-27 13:00 ET = 11-28 03:00 KST",
      datetime.fromtimestamp(b1127["regular_close"], KST).strftime("%Y-%m-%d %H:%M") == "2026-11-28 03:00",
      datetime.fromtimestamp(b1127["regular_close"], KST).isoformat())
c = classify(b1127["regular_close"])
check("D5 13:00 ET 봉 = 정규장 종가봉", c["kind"] == "regular" and c["is_close_bar"], c)
c = classify(b1127["regular_close"] + 60)
check("D6 13:01 ET 봉 = after", c["kind"] == "after" and not c["is_close_bar"], c)
c = classify(b1127["regular_close"] + 4 * 3600)
check("D7 17:00 ET 봉 = after(조기폐장일 에프터장 끝)", c["kind"] == "after", c)
c = classify(b1127["regular_close"] + 4 * 3600 + 60)
check("D8 17:01 ET = closed", c["kind"] == "closed", c)

# 정규일(11-23) — 16:00 종가봉과 16:01 이후 에프터
b1123 = session_bounds(date(2026, 11, 23))
check("D9 11-23 정규장 6.5시간", b1123["regular_close"] - b1123["regular_open"] == 6 * 3600 + 1800, b1123)
c = classify(b1123["regular_close"])
check("D10 11-23 16:00 ET = 종가봉", c["is_close_bar"] and c["kind"] == "regular", c)
c = classify(b1123["regular_close"] + 60)
check("D11 11-23 16:01 = after", c["kind"] == "after", c)
c = classify(b1123["pre_open"] + 60)
check("D12 11-23 04:01 ET = pre", c["kind"] == "pre", c)
c = classify(b1123["pre_open"] - 60)
check("D13 11-23 03:59 ET = closed", c["kind"] == "closed", c)
# DST: 서머타임(7월) 정규장이 KST 22:30 시작, 겨울(11월)은 23:30 시작
jul = session_bounds(date(2026, 7, 15))
nov = session_bounds(date(2026, 11, 23))
check("D14 DST 반영(7월 22:30 KST / 11월 23:30 KST)",
      datetime.fromtimestamp(jul["regular_open"], KST).hour == 22
      and datetime.fromtimestamp(nov["regular_open"], KST).hour == 23,
      {"jul": datetime.fromtimestamp(jul["regular_open"], KST).isoformat(),
       "nov": datetime.fromtimestamp(nov["regular_open"], KST).isoformat()})
check("D15 주말 휴장", not is_trading_day(date(2026, 11, 28)), {"2026-11-28": is_trading_day(date(2026, 11, 28))})

# 현재 수집기 게이트(요일만)로 11-26·11-27 을 판정하면?
def sh_gate(dt_kst):
    wd = dt_kst.weekday(); hm = (dt_kst.hour, dt_kst.minute)
    return ((wd == 0 and hm >= (18, 0)) or (1 <= wd <= 4 and (hm <= (10, 15) or hm >= (18, 0)))
            or (wd == 5 and hm <= (10, 15)))


k11_26 = datetime(2026, 11, 27, 2, 0, tzinfo=KST)   # = 11-26 12:00 ET (휴장일 낮)
check("G1 11-26 휴장일 12:00 ET(=11-27 02:00 KST) 에 수집기 게이트가 '장중'으로 오판",
      sh_gate(k11_26) and classify(int(k11_26.timestamp()))["kind"] == "holiday",
      {"gate": sh_gate(k11_26), "calendar": classify(int(k11_26.timestamp()))["kind"]})
n1126 = int(datetime(2026, 11, 27, 10, 15, tzinfo=KST).timestamp()) - int(datetime(2026, 11, 26, 18, 0, tzinfo=KST).timestamp())
check("G1b 휴장일 밤샘 가동 창(18:00~10:15 KST) = 16시간 15분", n1126 == 16 * 3600 + 15 * 60, {"seconds": n1126})
k11_28 = datetime(2026, 11, 28, 9, 0, tzinfo=KST)   # 조기폐장 뒤 3시간 15분
check("G2 11-28 09:00 KST(장 종료 6시간 뒤) 에도 게이트가 열려 있다", sh_gate(k11_28), {"gate": sh_gate(k11_28)})
extra = int((datetime(2026, 11, 28, 10, 15, tzinfo=KST) - datetime.fromtimestamp(b1127["extended_close"], KST)).total_seconds())
check("G3 조기폐장일 초과 가동 시간", extra == 3 * 3600 + 15 * 60, {"extra_seconds": extra})

# ---------------- 2) 부분봉 처리 시나리오 ----------------
T = lambda y, mo, d, h, mi, s=0: int(datetime(y, mo, d, h, mi, s, tzinfo=timezone.utc).timestamp())


def policy(rows, mode):
    """(symbol, ts, close) rows → 분 키로 접은 결과. mode: NORM_LAST | CONF_FIRST"""
    picks = {}
    for sym, ts, cl in rows:
        m = ts // 60
        cur = picks.get((sym, m))
        aligned = ts % 60 == 0
        if cur is None:
            picks[(sym, m)] = (ts, cl)
        elif mode == "CONF_FIRST":
            if aligned and cur[0] % 60 != 0:
                picks[(sym, m)] = (ts, cl)          # 확정봉이 오면 부분봉을 밀어낸다
            elif aligned == (cur[0] % 60 == 0):
                if ts > cur[0]:
                    picks[(sym, m)] = (ts, cl)
        else:
            if ts > cur[0]:
                picks[(sym, m)] = (ts, cl)
    return picks


def raw_rows(rows):
    return len(rows)


# T1: 확정봉 먼저, 부분봉 나중(실측에서 가장 흔한 순서)
m = T(2026, 11, 23, 14, 0)
rows1 = [("X", m, 100.0), ("X", m + 59, 101.0)]
p_norm = policy(rows1, "NORM_LAST"); p_conf = policy(rows1, "CONF_FIRST")
check("T1 확정→부분 순서: RAW는 2행, NORM_LAST는 부분값(101), CONF_FIRST는 확정값(100)",
      raw_rows(rows1) == 2 and p_norm[("X", m // 60)][1] == 101.0 and p_conf[("X", m // 60)][1] == 100.0,
      {"raw_rows": raw_rows(rows1), "norm": p_norm[("X", m // 60)], "conf": p_conf[("X", m // 60)]})

# T2: 순서 뒤바뀐 수신(부분 먼저, 확정 나중) — 도착순 갱신 vs 타임스탬프 최대
rows2 = [("X", m + 59, 101.0), ("X", m, 100.0)]
upsert = {}
for sym, ts, cl in rows2:
    upsert[(sym, ts // 60)] = (ts, cl)          # 도착 순서대로 덮어쓰기(수집기 upsert 와 같은 의미)
check("T2a 도착순 갱신이면 확정봉이 마지막에 와서 확정값(100)이 남는다",
      upsert[("X", m // 60)][1] == 100.0, {"arrival_last": upsert[("X", m // 60)]})
check("T2b 타임스탬프 최대값 정책은 순서와 무관하게 부분봉(101)을 남긴다 — 순서 뒤바뀜에 취약",
      policy(rows2, "NORM_LAST")[("X", m // 60)][1] == 101.0
      and policy(rows2, "CONF_FIRST")[("X", m // 60)][1] == 100.0,
      {"norm": policy(rows2, "NORM_LAST")[("X", m // 60)], "conf": policy(rows2, "CONF_FIRST")[("X", m // 60)]})

# T3: 재시작·재처리 — 같은 봉 재삽입은 멱등
db = sqlite3.connect(":memory:")
db.execute("""CREATE TABLE candles_1m(symbol TEXT, ts_utc INTEGER, ts_kst TEXT, open REAL, high REAL,
              low REAL, close REAL, volume REAL, PRIMARY KEY(symbol, ts_utc))""")
ins = "INSERT OR IGNORE INTO candles_1m VALUES (?,?,?,?,?,?,?,?)"
for _ in range(3):
    db.execute(ins, ("X", m, "t", 1, 1, 1, 100.0, 10))
db.execute(ins, ("X", m + 59, "t", 1, 1, 1, 101.0, 0))
check("T3 재시작·재처리 멱등(3회 재삽입 후 2행)", db.execute("select count(*) from candles_1m").fetchone()[0] == 2,
      {"rows": db.execute("select count(*) from candles_1m").fetchone()[0]})

# T4: 종가 경계 — 15:59 확정, 16:00 종가봉, 16:00:30 부분
c0 = int(datetime(2026, 11, 23, 16, 0, tzinfo=ET).timestamp())
rows4 = [("Y", c0 - 60, 10.0), ("Y", c0, 10.5), ("Y", c0 + 30, 10.7)]
cls = [classify(ts) for _, ts, _ in rows4]
check("T4 종가 경계: 16:00봉=종가봉, 16:00:30 부분은 같은 분(정규장)으로 분류",
      cls[1]["is_close_bar"] and cls[2]["kind"] == "regular" and cls[2]["minute_ts_utc"] == c0
      and cls[2]["aligned"] is False,
      {"kinds": [x["kind"] for x in cls], "close_bar": [x["is_close_bar"] for x in cls],
       "minute": [x["minute_ts_utc"] for x in cls]})

# T5: 조기폐장(11-27 13:00 ET) — 12:59, 13:00 종가, 13:00:45 부분, 13:01 에프터
e0 = int(datetime(2026, 11, 27, 13, 0, tzinfo=ET).timestamp())
rows5 = [("Z", e0 - 60, 5.0), ("Z", e0, 5.2), ("Z", e0 + 45, 5.3), ("Z", e0 + 60, 5.1)]
cls5 = [classify(ts) for _, ts, _ in rows5]
check("T5 조기폐장: 13:00=종가봉, 13:00:45=정규장(같은 분), 13:01=after",
      cls5[0]["kind"] == "regular" and cls5[1]["is_close_bar"] and cls5[2]["kind"] == "regular"
      and cls5[2]["minute_ts_utc"] == e0 and cls5[3]["kind"] == "after",
      {"kinds": [x["kind"] for x in cls5], "close_bar": [x["is_close_bar"] for x in cls5],
       "kst": [x["kst"] for x in cls5]})

# T6: 휴장일 봉은 전부 holiday → 신호 계산에서 제외 가능
h = int(datetime(2026, 11, 26, 15, 0, tzinfo=ET).timestamp())
check("T6 휴장일 봉 = holiday", classify(h)["kind"] == "holiday", classify(h))

# T7: 5분 +5% 계산에서 부분봉이 만드는 '가짜 5분' 신호
base = 100.0
rows7 = [("W", m - 4 * 60, base), ("W", m - 3 * 60, base), ("W", m - 2 * 60, base),
         ("W", m - 60, base), ("W", m - 1, base * 1.01), ("W", m, base * 1.06)]
# 행 6개 규칙: span = 240초(4분) → '5분'으로 오인
check("T7 행 개수 규칙은 4분 안의 +6%를 '5분 급등'으로 오인할 수 있다",
      (rows7[-1][1] - rows7[0][1]) < 300 and (rows7[-1][2] / rows7[0][2] - 1) >= 0.05,
      {"span_sec": rows7[-1][1] - rows7[0][1], "ret": round(rows7[-1][2] / rows7[0][2] - 1, 4)})

p = f"{OUTP}/regression_{datetime.now(KST).strftime('%Y%m%dT%H%M%S')}.json"
res = {"kind": "p84_calendar_partial_regression", "at": datetime.now(KST).isoformat(),
       "passed": sum(1 for r in R if r["pass"]), "total": len(R), "tests": R}
json.dump(res, open(p, "w"), ensure_ascii=False, indent=1, default=str)
for r in R:
    print(("PASS " if r["pass"] else "FAIL ") + r["test"])
print(f"{res['passed']}/{res['total']} PASS -> {p}")
