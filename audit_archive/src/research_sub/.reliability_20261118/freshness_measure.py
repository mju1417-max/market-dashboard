#!/usr/bin/env python3
"""읽기 전용 신선도 실측 (2026-11-18). 사용/운영 DB는 mode=ro 로만 연다."""
import json
import os
import sqlite3
import statistics
from datetime import datetime, timedelta, timezone

os.environ.setdefault("SQLITE_TMPDIR", os.path.expanduser("~") if False else "<WORKSPACE>/.sqltmp2")
KST = timezone(timedelta(hours=9))
NOW = datetime.now(KST)
OUT = {}


def pct(vals, q):
    if not vals:
        return None
    v = sorted(vals)
    i = min(len(v) - 1, int(round(q * (len(v) - 1))))
    return v[i]


def dist(vals, label):
    if not vals:
        return {}
    n = len(vals)
    return {
        "label": label,
        "n": n,
        "p50": round(pct(vals, .50), 1),
        "p90": round(pct(vals, .90), 1),
        "p95": round(pct(vals, .95), 1),
        "p99": round(pct(vals, .99), 1),
        "max": round(max(vals), 1),
        "le5": round(100.0 * sum(1 for x in vals if x <= 5) / n, 1),
        "le15": round(100.0 * sum(1 for x in vals if x <= 15) / n, 1),
        "le60": round(100.0 * sum(1 for x in vals if x <= 60) / n, 1),
        "gt60": sum(1 for x in vals if x > 60),
    }


def parse(ts):
    if not ts:
        return None
    try:
        d = datetime.fromisoformat(ts)
        return d if d.tzinfo else d.replace(tzinfo=KST)
    except ValueError:
        return None


def load(db):
    c = sqlite3.connect("file:%s?mode=ro" % db, uri=True, timeout=30)
    c.execute("PRAGMA query_only=1")
    syms = [r[0] for r in c.execute("SELECT DISTINCT symbol FROM candles_1m")]
    last_bar, first_bar, nbars = {}, {}, {}
    for s in syms:
        r = c.execute("SELECT MAX(ts_kst), MIN(ts_kst), COUNT(*) FROM candles_1m WHERE symbol=?", (s,)).fetchone()
        last_bar[s] = parse(r[0])
        first_bar[s] = r[1]
        nbars[s] = r[2]
    flog = {}
    for row in c.execute("SELECT symbol, last_fetched_at, status FROM fetch_log"):
        flog[row[0]] = (parse(row[1]), row[2])
    return c, syms, last_bar, first_bar, nbars, flog


def bars_in(c, sym, lo, hi):
    return [parse(r[0]) for r in c.execute(
        "SELECT ts_kst FROM candles_1m WHERE symbol=? AND ts_kst>=? AND ts_kst<? ORDER BY ts_kst",
        (sym, lo.strftime("%Y-%m-%dT%H:%M:%S"), hi.strftime("%Y-%m-%dT%H:%M:%S")))]


# ---------------- US ----------------
us_db = "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
c, syms, last_bar, first_bar, nbars, flog = load(us_db)
US = {"now_kst": NOW.isoformat(), "symbols_with_bars": len(syms), "fetch_log_rows": len(flog)}
PRE_OPEN = NOW.replace(hour=18, minute=0, second=0, microsecond=0)
REG_END = NOW.replace(hour=6, minute=0, second=0, microsecond=0)  # 오늘 06:00 = 전 정규장 마감

delay_now, fetch_age, feed_lag = [], [], []
pre_active = 0
pre_delay = []
for s in syms:
    lb, fb = last_bar[s], flog.get(s, (None, None))[0]
    if lb:
        d = (NOW - lb).total_seconds() / 60.0
        delay_now.append(d)
        if lb >= PRE_OPEN:
            pre_active += 1
            pre_delay.append(d)
    if fb:
        fetch_age.append((NOW - fb).total_seconds() / 60.0)
        if lb:
            feed_lag.append((fb - lb).total_seconds() / 60.0)
US["latest_bar_delay_now_min"] = dist(delay_now, "now-latest_bar (전 종목)")
US["fetch_age_min"] = dist(fetch_age, "now-fetch_log.last_fetched_at")
US["feed_lag_at_fetch_min"] = dist([x for x in feed_lag if -5 < x < 300], "last_fetched_at-latest_bar")
US["premarket_active_symbols"] = pre_active
US["premarket_active_delay_min"] = dist(pre_delay, "프리마켓 거래중 종목 now-latest_bar")

# 전 정규장(11-17 23:30 ~ 11-18 06:00) 종목별 마지막 봉 지연
rs_lo = (NOW - timedelta(days=1)).replace(hour=23, minute=30, second=0, microsecond=0)
rs_hi = REG_END
reg_delay, reg_have, reg_bar_counts = [], 0, []
for s in syms:
    bars = bars_in(c, s, rs_lo, rs_hi)
    if bars:
        reg_have += 1
        reg_delay.append((NOW - bars[-1]).total_seconds() / 60.0)
        reg_bar_counts.append(len(bars))
US["regular_session"] = {
    "window": [rs_lo.isoformat(), rs_hi.isoformat()],
    "symbols_with_any_bar": reg_have,
    "bars_per_symbol_median": statistics.median(reg_bar_counts) if reg_bar_counts else None,
    "expected_minutes": 390,
}
# 정규장 내부 '1분 연속성' — 각 종목의 최대 공백(분)
max_gaps = []
zero_vol_share = [0, 0]
for s in syms[:400]:
    bars = bars_in(c, s, rs_lo, rs_hi)
    if len(bars) < 5:
        continue
    gaps = [(bars[i] - bars[i - 1]).total_seconds() / 60.0 for i in range(1, len(bars))]
    max_gaps.append(max(gaps))
    n0 = c.execute("SELECT COUNT(*) FROM candles_1m WHERE symbol=? AND ts_kst>=? AND ts_kst<? AND volume=0",
                   (s, rs_lo.strftime("%Y-%m-%dT%H:%M:%S"), rs_hi.strftime("%Y-%m-%dT%H:%M:%S"))).fetchone()[0]
    zero_vol_share[0] += n0
    zero_vol_share[1] += len(bars)
US["regular_max_gap_min"] = dist(max_gaps, "정규장 내 최대 연속 공백(분, 표본 400종목)")
US["regular_zero_volume_share_pct"] = round(100.0 * zero_vol_share[0] / max(1, zero_vol_share[1]), 1)
OUT["US"] = US
c.close()

# ---------------- KR ----------------
kr_db = "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
c, syms, last_bar, first_bar, nbars, flog = load(kr_db)
KR = {"now_kst": NOW.isoformat(), "symbols_with_bars": len(syms), "fetch_log_rows": len(flog)}
CLOSE = NOW.replace(hour=15, minute=30, second=0, microsecond=0)
OPEN_T = NOW.replace(hour=9, minute=0, second=0, microsecond=0)
delay_close, fetch_age, feed_lag, today_have = [], [], [], 0
cov = []
for s in syms:
    lb, f = last_bar[s], flog.get(s, (None, None))[0]
    if lb and lb >= OPEN_T:
        today_have += 1
        delay_close.append((CLOSE - lb).total_seconds() / 60.0)
    if f:
        fetch_age.append((NOW - f).total_seconds() / 60.0)
        if lb:
            feed_lag.append((f - lb).total_seconds() / 60.0)
KR["today_symbols_with_bars"] = today_have
KR["delay_vs_close_min"] = dist([x for x in delay_close if x > -60], "15:30 - 오늘 마지막 봉")
KR["fetch_age_min"] = dist(fetch_age, "now(=20:2x) - last_fetched_at")
KR["feed_lag_at_fetch_min"] = dist([x for x in feed_lag if -5 < x < 300], "last_fetched_at - 마지막 봉")
# 세션 내 1분 커버리지(종목별 09:00~15:30 보유 분 수) — 390분 만점
minute_cov = []
for s in syms[:800]:
    n = c.execute("SELECT COUNT(DISTINCT ts_kst) FROM candles_1m WHERE symbol=? AND ts_kst>=? AND ts_kst<?",
                  (s, OPEN_T.strftime("%Y-%m-%dT%H:%M:%S"), CLOSE.strftime("%Y-%m-%dT%H:%M:%S"))).fetchone()[0]
    minute_cov.append(n)
KR["session_minutes_held_median_800syms"] = statistics.median(minute_cov) if minute_cov else None
KR["session_minutes_held_p10_p90"] = [pct(minute_cov, .10), pct(minute_cov, .90)]
# 마지막 15분(15:15~15:30) 봉을 가진 종목 수 = 세션 종료 직전 신선도
tail_have = 0
tail_lo = CLOSE - timedelta(minutes=15)
for s in syms:
    n = c.execute("SELECT 1 FROM candles_1m WHERE symbol=? AND ts_kst>=? LIMIT 1",
                  (s, tail_lo.strftime("%Y-%m-%dT%H:%M:%S"))).fetchone()
    if n:
        tail_have += 1
KR["symbols_with_bar_in_last15min_of_session"] = tail_have
KR["share_with_bar_in_last15min_pct"] = round(100.0 * tail_have / len(syms), 1)
OUT["KR"] = KR
c.close()

print(json.dumps(OUT, ensure_ascii=False, indent=2, default=str))
