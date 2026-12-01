#!/usr/bin/env python3
"""P119 1시간봉 증분 최신화 — 빠진 최근 1시간봉만 모아 bars.db 에 넣는다.

설계 원칙
 - **기존 종목 집합을 그대로 유지한다**(신규 상장 추가 없음). feat_*.npz 의 행 순서
   (symbol, ts)와 DB 가 어긋나면 lib120.hourly_volume 의 체결필터가 밀리므로,
   "종목은 그대로, 봉만 최신" 이 안전하다.
 - UP  : 업비트 공개 REST candles/minutes/60 (KRW-BTC 포함). 종목당 최근 페이지만.
 - KR/US: yfinance 1h (period 기본 10d) + 지수(REF: ^KS11·^KQ11·^GSPC·^IXIC·^SOX).
 - **진행 중(미마감) 봉은 넣지 않는다** — `ts + 3600 > now` 는 제외.
 - 쓰기는 `insert or replace` 한 트랜잭션 + busy_timeout. 읽는 프로세스(mode=ro)는
   WAL 이라 막히지 않는다. DB 스키마·기존 봉 값은 바꾸지 않는다.
 - 결과는 JSON 1줄로 출력한다(예약·수동 모두 파싱 가능).
"""
import argparse
import calendar
import json
import os
import sqlite3
import sys
import time

BASE = os.path.dirname(os.path.abspath(__file__)) + "/"
DB = BASE + "bars.db"
IDX = ["^KS11", "^KQ11", "^GSPC", "^IXIC", "^SOX"]


def log(*a):
    print(*a, file=sys.stderr, flush=True)


def connect_rw():
    con = sqlite3.connect(DB, timeout=180)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.execute("PRAGMA busy_timeout=180000")
    return con


def symbols(con, market):
    return [r[0] for r in con.execute(
        "select distinct symbol from bars where market=? and interval='1h' order by symbol", (market,))]


def last_ts(con, market):
    r = con.execute("select max(ts) from bars where market=? and interval='1h'", (market,)).fetchone()
    return int(r[0] or 0)


def last_map(con, market):
    return {s: int(t or 0) for s, t in con.execute(
        "select symbol, max(ts) from bars where market=? and interval='1h' group by symbol", (market,))}


def upsert(con, market, rows, last=None, interval="1h"):
    """rows = [(symbol, (ts,o,h,l,c,v,val))] — 이미 있는 봉은 다시 쓰지 않는다(마지막 봉만 갱신).
    반환: (쓴 행 수, 새로 늘어난 봉 수)."""
    if not rows:
        return 0, 0
    if last is not None:
        rows = [r for r in rows if r[1][0] >= last.get(r[0], 0)]
        new = sum(1 for r in rows if r[1][0] > last.get(r[0], 0))
    else:
        new = len(rows)
    if not rows:
        return 0, 0
    con.executemany(
        "insert or replace into bars(market,symbol,interval,ts,open,high,low,close,volume,value) "
        "values(?,?,?,?,?,?,?,?,?,?)",
        [(market, s, interval) + tuple(v) for s, v in rows])
    return len(rows), new


# ------------------------------------------------------------------ UP (업비트)
def up_update(con, markets, now, pages=1):
    import requests

    have = set(symbols(con, "UP"))
    mks = [m for m in markets if m in have]
    if not mks:
        return dict(added=0, n_sym=0, note="no-symbols")
    t0 = time.time()
    added = new = n = 0
    fails = []
    batch = []
    last = last_map(con, "UP")
    for i, mk in enumerate(mks):
        js = None
        got = []
        to = None
        for _page in range(max(1, pages)):
            params = {"market": mk, "count": 200}
            if to:
                params["to"] = to
            page = None
            for attempt in range(4):
                try:
                    r = requests.get("https://api.upbit.com/v1/candles/minutes/60",
                                     params=params, timeout=20)
                    if r.status_code == 429:
                        time.sleep(0.4 + 0.2 * attempt)
                        continue
                    r.raise_for_status()
                    page = r.json()
                    break
                except Exception:
                    time.sleep(0.5 * (attempt + 1))
            if not page:
                break
            got += page
            if len(page) < 200:
                break
            to = page[-1]["candle_date_time_utc"]   # 내림차순 → 마지막이 가장 오래된 봉
            time.sleep(0.11)
        if not got:
            fails.append(mk)
            continue
        js = got
        for c in js:
            ts = calendar.timegm(time.strptime(c["candle_date_time_utc"], "%Y-%m-%dT%H:%M:%S"))
            if ts + 3600 > now:          # 마감 전 봉 제외
                continue
            batch.append((mk, (ts, float(c["opening_price"]), float(c["high_price"]),
                               float(c["low_price"]), float(c["trade_price"]),
                               float(c["candle_acc_trade_volume"]),
                               float(c["candle_acc_trade_price"]))))
        if len(batch) >= 4000:
            a, nn = upsert(con, "UP", batch, last)
            added += a; new += nn
            con.commit()
            batch = []
        n += 1
        if i % 40 == 0:
            log(f"UP {i}/{len(mks)} {time.time()-t0:.0f}s")
        time.sleep(0.11)                  # 공개 API 초당 8회 이하
    a, nn = upsert(con, "UP", batch, last)
    added += a; new += nn
    con.commit()
    return dict(new=new, upserted=added, n_sym=n, fails=fails[:10], n_fail=len(fails),
                sec=round(time.time() - t0, 1))


# ------------------------------------------------------------------ KR/US (yfinance)
def yf_update(con, market, syms, now, period="10d", batch=40):
    import numpy as np
    import yfinance as yf

    t0 = time.time()
    added = new = 0
    ok = 0
    fails = []
    KEEP = ["Open", "High", "Low", "Close", "Volume"]
    last = last_map(con, market)
    for j in range(0, len(syms), batch):
        chunk = syms[j:j + batch]
        df = None
        for attempt in range(3):
            try:
                df = yf.download(tickers=chunk, period=period, interval="1h", auto_adjust=True,
                                 progress=False, group_by="column", threads=8, actions=False)
                if df is not None and len(df) > 0:
                    break
            except Exception as e:
                log(market, "batch err", repr(e)[:120])
            time.sleep(1.5 * (attempt + 1))
        if df is None or not len(df):
            fails += chunk
            continue
        for s in chunk:
            try:
                sub = df.xs(s, axis=1, level=1) if getattr(df.columns, "nlevels", 1) > 1 else df
            except Exception:
                fails.append(s)
                continue
            sub = sub[[c for c in KEEP if c in sub.columns]].dropna(subset=["Close"])
            if not len(sub):
                fails.append(s)
                continue
            idx = sub.index
            if getattr(idx, "tz", None) is not None:
                idx = idx.tz_convert("UTC")
            else:
                idx = idx.tz_localize("UTC")
            idx = idx.tz_localize(None)
            ts = idx.astype("datetime64[s]").astype("int64")
            keep = ts + 3600 <= now                     # 마감된 봉만
            rows = []
            for k in np.flatnonzero(keep):
                r = sub.iloc[int(k)]
                o, h, l, c = float(r["Open"]), float(r["High"]), float(r["Low"]), float(r["Close"])
                v = float(r["Volume"]) if "Volume" in r and np.isfinite(r["Volume"]) else 0.0
                if not (np.isfinite(o) and np.isfinite(c)) or o <= 0 or c <= 0:
                    continue
                rows.append((s, (int(ts[k]), o, h, l, c, v, c * v)))
            if rows:
                a, nn = upsert(con, market, rows, last)
                added += a; new += nn
                ok += 1
        con.commit()
        log(f"{market} {min(j+batch,len(syms))}/{len(syms)} new+={new} {time.time()-t0:.0f}s")
    return dict(new=new, upserted=added, n_sym=ok, fails=fails[:10], n_fail=len(fails),
                sec=round(time.time() - t0, 1))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--market", default="all", choices=["all", "UP", "KR", "US"])
    ap.add_argument("--period", default="auto", help="yfinance 1h 기간(auto=공백에 맞춤, 최대 730d)")
    ap.add_argument("--up-markets", default="", help="쉼표 구분 업비트 마켓(기본: DB 기존 종목)")
    args = ap.parse_args()
    now = int(time.time())
    con = connect_rw()
    before = {m: last_ts(con, m) for m in ("UP", "KR", "US")}
    # 공백에 맞춰 수집 범위를 정한다 — 하루 1회면 1페이지/10d로 충분하고, 회차를 거려도 따라잡는다.
    gap_h = (now - min(v for v in before.values() if v)) / 3600.0
    pages = int(min(12, 1 + gap_h // 190))
    if args.period == "auto":
        period = "10d" if gap_h <= 8 * 24 else ("1mo" if gap_h <= 30 * 24 else ("3mo" if gap_h <= 90 * 24 else "730d"))
    else:
        period = args.period
    out = dict(at=now, before=before, gap_h=round(gap_h, 1), up_pages=pages, yf_period=period, markets={})
    try:
        if args.market in ("all", "UP"):
            mk = [m.strip() for m in args.up_markets.split(",") if m.strip()] or symbols(con, "UP")
            out["markets"]["UP"] = up_update(con, mk, now, pages=pages)
        if args.market in ("all", "KR", "US"):
            for m in (["KR", "US"] if args.market == "all" else [args.market]):
                syms = symbols(con, m)
                out["markets"][m] = yf_update(con, m, syms, now, period=period)
            if args.market == "all":
                ref = symbols(con, "REF")
                if ref:
                    out["markets"]["REF"] = yf_update(con, "REF", ref, now, period=period, batch=5)
    finally:
        after = {m: last_ts(con, m) for m in ("UP", "KR", "US")}
        con.close()
    out["after"] = after
    out["moved_sec"] = {m: after[m] - before[m] for m in after}
    print(json.dumps(out, ensure_ascii=False))


if __name__ == "__main__":
    main()
