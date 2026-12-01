#!/usr/bin/env python3
"""87차 트랙A 2항 — US 11-25 정규장 봉이 0인 457종목 분류(복구분/정상 무거래/제공자 미반환).

분류 규칙(증거를 종목별로 남긴다)
  1) 1분봉(11-25 00:00~11-26 00:00 UTC, includePrePost) 요청 → 정규장(14:30~21:00 UTC) 봉 수
     · >=1  → ① 복구분(제공자에 봉이 있는데 우리가 못 받음) → 백필 대상
  2) 정규장 봉이 0이면 일봉(range=1mo)으로 11-25 행을 확인
     · 11-25 일봉 volume > 0  → ③ 제공자 미반환(일봉은 거래가 있는데 1분봉을 안 준다)
     · 11-25 일봉 volume == 0 → ② 정상 무거래(거래 자체가 없음)
     · 11-25 일봉 없음        → ③ 제공자 미반환(해당일 자료 자체가 없음)
  3) HTTP 404/오류 → ③ (심볼 주소 불일치·미반환)

출력: research/.p87_track_a/class457.json + 백필 스테이징 DB(staging_1125.db)
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
W = "<WORKSPACE>/research/.p87_track_a"
SRC = "<WORKSPACE>/research/evaluation_summaries/gpt_86th_track_b_20261126.json"
STAGE = f"{W}/staging_1125.db"
OUT = f"{W}/class457.json"
CHART = "https://query1.finance.yahoo.com/v8/finance/chart/{sym}"
# 11-25 00:00 UTC ~ 11-26 00:00 UTC
P1, P2 = 1795564800, 1795651200
REG_OPEN, REG_CLOSE = 1795617000, 1795640400   # 11-25 14:30Z ~ 21:00Z (09:30~16:00 ET)


def log(m):
    print(f"[{datetime.now(KST).strftime('%H:%M:%S')}] {m}", flush=True)


def ysym(s):
    return s.replace(".", "-")


def fetch(url, timeout=12):
    req = urllib.request.Request(url, headers={
        "Accept": "application/json, text/plain, */*",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) USStockAnalyzer/2.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, json.load(r)


def probe_1m(sym):
    url = (CHART.format(sym=ysym(sym)) + "?interval=1m&includePrePost=true"
           f"&period1={P1}&period2={P2}")
    try:
        code, d = fetch(url)
    except urllib.error.HTTPError as e:
        return {"http": e.code, "error": f"HTTP {e.code}"}
    except Exception as e:
        return {"http": 0, "error": f"{type(e).__name__}: {e}"}
    res = (d.get("chart") or {}).get("result") or []
    if not res:
        return {"http": code, "error": (d.get("chart") or {}).get("error"),
                "bars_reg": 0, "bars_all": 0}
    r = res[0]
    ts = r.get("timestamp") or []
    q = r["indicators"]["quote"][0]
    reg, pre, after, rows = 0, 0, 0, []
    for i, t in enumerate(ts):
        if q["close"][i] is None:
            continue
        if REG_OPEN <= t <= REG_CLOSE:
            reg += 1
        elif t < REG_OPEN:
            pre += 1
        else:
            after += 1
        rows.append((t, q["open"][i], q["high"][i], q["low"][i], q["close"][i], q["volume"][i] or 0))
    meta = r.get("meta") or {}
    return {"http": code, "bars_reg": reg, "bars_pre": pre, "bars_after": after,
            "bars_all": len(rows), "rows": rows,
            "meta": {"symbol": meta.get("symbol"), "currency": meta.get("currency"),
                     "exchange": meta.get("exchangeName") or meta.get("fullExchangeName"),
                     "regularMarketPrice": meta.get("regularMarketPrice"),
                     "firstTradeDate": meta.get("firstTradeDate")}}


def probe_daily(sym):
    url = CHART.format(sym=ysym(sym)) + "?interval=1d&range=1mo"
    try:
        code, d = fetch(url)
    except Exception as e:
        return {"http": getattr(e, "code", 0), "error": f"{type(e).__name__}: {e}"}
    res = (d.get("chart") or {}).get("result") or []
    if not res:
        return {"http": code, "bars": 0}
    r = res[0]
    ts = r.get("timestamp") or []
    q = r["indicators"]["quote"][0]
    rows = []
    for i, t in enumerate(ts):
        day = datetime.fromtimestamp(t, timezone.utc).astimezone(
            timezone(timedelta(hours=-5))).date().isoformat()
        rows.append({"day_et": day, "volume": q["volume"][i], "close": q["close"][i]})
    return {"http": code, "bars": len(rows), "rows": rows}


def main():
    tb = json.load(open(SRC))
    syms = tb["us_session_coverage"]["missing_11_25_symbols"]
    log(f"대상 {len(syms)}종목")
    live = sqlite3.connect("file:<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db?mode=ro",
                           uri=True, timeout=120)
    have = {r[0] for r in live.execute(
        "select distinct symbol from candles_1m where ts_utc between ? and ?", (REG_OPEN, REG_CLOSE))}
    last = dict(live.execute("select symbol, max(ts_kst) from candles_1m group by symbol"))
    live.close()
    for e in ("", "-journal", "-wal"):
        if os.path.exists(STAGE + e):
            os.remove(STAGE + e)
    st = sqlite3.connect(STAGE, timeout=60)
    st.execute("pragma journal_mode=delete")
    st.execute("CREATE TABLE candles_1m (symbol TEXT NOT NULL, ts_utc INTEGER NOT NULL, "
               "ts_kst TEXT NOT NULL, open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, "
               "close REAL NOT NULL, volume REAL NOT NULL, PRIMARY KEY (symbol, ts_utc))")
    st.execute("CREATE TABLE bar_receipts (symbol TEXT NOT NULL, bar_ts INTEGER NOT NULL, "
               "received_at INTEGER NOT NULL, PRIMARY KEY (symbol, bar_ts))")
    out = {"kind": "p87_class457", "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "target_count": len(syms), "window_utc": [P1, P2], "reg_window_utc": [REG_OPEN, REG_CLOSE],
           "defs": {
               "① 복구분": "제공자 1분봉에 11-25 정규장 봉이 있는데 라이브 DB 에 없다 → 백필 대상",
               "② 정상 무거래": "11-25 일봉이 있는데 volume=0 (거래 자체가 없음)",
               "③ 제공자 미반환": "일봉에 11-25 거래(volume>0)가 있는데 1분봉을 안 주거나, 심볼·자료 없음"},
           "symbols": {}}
    now = int(time.time())
    for i, sym in enumerate(syms):
        a = probe_1m(sym)
        rec = {"symbol": sym, "probe_1m": {k: v for k, v in a.items() if k != "rows"},
               "in_live_reg_1125": sym in have, "last_bar_kst_before": last.get(sym)}
        if a.get("bars_reg", 0) > 0:
            rec["class"] = "①복구분"
            rec["action"] = "백필"
            rows = [r for r in a["rows"] if REG_OPEN <= r[0] <= REG_CLOSE]
            for t, o, hi, lo, cl, v in rows:
                st.execute("INSERT OR IGNORE INTO candles_1m VALUES (?,?,?,?,?,?,?,?)",
                           (sym, t, datetime.fromtimestamp(t, KST).strftime("%Y-%m-%dT%H:%M:%S"),
                            o or 0, hi or 0, lo or 0, cl or 0, v or 0))
                st.execute("INSERT OR IGNORE INTO bar_receipts VALUES (?,?,?)", (sym, t, now))
            rec["backfill_rows"] = len(rows)
            rec["bars_pre"] = a.get("bars_pre", 0)
            rec["bars_after"] = a.get("bars_after", 0)
        else:
            dly = probe_daily(sym)
            rec["probe_1d"] = {"http": dly.get("http"), "bars": dly.get("bars")}
            d1125 = next((r for r in dly.get("rows", []) if r["day_et"] == "2026-11-25"), None)
            rec["daily_1125"] = d1125
            if d1125 and (d1125.get("volume") or 0) > 0:
                rec["class"] = "③제공자 미반환"
                rec["reason"] = "일봉은 11-25 거래(volume>0)인데 1분봉 응답이 0"
            elif d1125:
                rec["class"] = "②정상 무거래"
                rec["reason"] = "11-25 일봉 volume=0 — 거래 자체가 없음"
            elif a.get("http") == 404 or dly.get("http") == 404:
                rec["class"] = "③제공자 미반환"
                rec["reason"] = f"심볼 조회 실패(HTTP {a.get('http')}/{dly.get('http')})"
            else:
                rec["class"] = "③제공자 미반환"
                rec["reason"] = "11-25 일봉 자체가 없음(자료 미반환)"
        out["symbols"][sym] = rec
        if (i + 1) % 50 == 0:
            log(f"{i+1}/{len(syms)} … ①{sum(1 for v in out['symbols'].values() if v['class'].startswith('①'))} "
                f"②{sum(1 for v in out['symbols'].values() if v['class'].startswith('②'))} "
                f"③{sum(1 for v in out['symbols'].values() if v['class'].startswith('③'))}")
            st.commit()
            json.dump(out, open(OUT + ".tmp", "w"), ensure_ascii=False, indent=1)
            os.replace(OUT + ".tmp", OUT)
    st.commit()
    agg = {}
    for v in out["symbols"].values():
        agg[v["class"]] = agg.get(v["class"], 0) + 1
    out["summary"] = agg
    out["staging"] = {"path": STAGE,
                      "rows": st.execute("select count(*) from candles_1m").fetchone()[0],
                      "symbols": st.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
                      "receipts": st.execute("select count(*) from bar_receipts").fetchone()[0]}
    # 복구분 종목별 행수 상위
    out["top_recovered"] = sorted(
        [{"symbol": k, "rows": v.get("backfill_rows", 0)} for k, v in out["symbols"].items()
         if v["class"].startswith("①")], key=lambda x: -x["rows"])[:10]
    st.close()
    json.dump(out, open(OUT + ".tmp", "w"), ensure_ascii=False, indent=1)
    os.replace(OUT + ".tmp", OUT)
    log(f"done {agg} staging={out['staging']}")


if __name__ == "__main__":
    main()
