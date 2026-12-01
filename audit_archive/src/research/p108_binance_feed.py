#!/usr/bin/env python3
"""P108 바이낸스 1분봉 수집기 — 외부 선행 재료(0원 · AI 호출 0).

왜: 원장 연구 큐의 P103-A("업비트 급등이 바이낸스 동시 상승을 동반하면 +5% 도달률이 높다")와
P103-C("바이낸스 3분 +2% 뒤 따라사면 60분 뒤 되돌린다")는 **바이낸스 1분봉이 없어서** 평가하지
못하고 있었다(사유: missing_source). 이 수집기가 그 재료를 로컬에 쌓는다.

동작
  · 업비트 KRW-XXX → 바이낸스 XXXUSDT 로 매핑(없으면 ok=0 으로 기록하고 건너뜀).
  · 회차마다 `--symbols` 개씩 **순환**하며 마지막 봉 이후만 받는다(limit 1000 ≈ 16시간).
  · 저장: `<state>/p108_binance.db` (bn_bars · bn_map · bn_meta). 운영 DB는 건드리지 않는다.
  · 예산(`--budget`)을 넘기면 그 자리에서 끝내고 JSON 한 줄을 남긴다. 네트워크 실패는 조용히 기록.

사용: python3 research/p108_binance_feed.py --state <액션 state> [--budget 6] [--symbols 20] [--quiet]
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import sqlite3
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
UP_STATE = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state"
HIST = UP_STATE / "market_history.json"
HOST = "https://data-api.binance.vision"
UA = "P108BinanceFeed/1.0"
STABLE = {"KRW-USDT", "KRW-USDC", "KRW-USDS", "KRW-USDE", "KRW-USDG", "KRW-PYUSD",
          "KRW-EURC", "KRW-JPYC", "KRW-BUSD", "KRW-DAI"}

SCHEMA = """
CREATE TABLE IF NOT EXISTS bn_bars(market TEXT, ts INTEGER, close REAL, high REAL, low REAL, volume REAL);
CREATE INDEX IF NOT EXISTS ix_bn_bars ON bn_bars(market, ts);
CREATE TABLE IF NOT EXISTS bn_map(market TEXT PRIMARY KEY, symbol TEXT, ok INTEGER, note TEXT, checked_at TEXT);
CREATE TABLE IF NOT EXISTS bn_meta(key TEXT PRIMARY KEY, value TEXT);
"""


def now_iso():
    return datetime.now(timezone(timedelta(hours=9))).strftime("%Y-%m-%d %H:%M:%S")


# 결과 JSON 을 **어떤 경우에도** 남긴다(2026-12-01). 종전에는 마지막 print 에 도달하지 못하면
# stdout 이 비어 상위 check.sh 가 `bn=cut` 으로 기록했고, 회차마다 6초를 그냥 버렸다.
# SIGALRM 은 C 함수(SQLite·소켓) 실행 중에도 다음 bytecode 에서 실행되므로,
# 남은 시간을 넘긴 워치독이 여기서 즉시 출력하고 종료한다.
_OUT: dict = {}
_EMITTED = {"done": False}


def _emit():
    if _EMITTED["done"]:
        return
    _EMITTED["done"] = True
    try:
        print(json.dumps({k: _OUT.get(k) for k in ("ok", "bars", "symbols", "failed", "skipped",
                                                  "rows_total", "markets", "sec", "budget_hit", "error")},
                         ensure_ascii=False), flush=True)
    except Exception:
        pass


def _alarm(_s, _f):
    _OUT.setdefault("budget_hit", True)
    _OUT.setdefault("sec", None)
    _emit()
    os._exit(0)


def universe(limit=80):
    """업비트 24h 거래대금 상위 종목(스테이블 제외). 파일이 없으면 DB에 있는 종목."""
    try:
        d = json.loads(HIST.read_text(encoding="utf-8"))
        snap = d.get("prev_snapshot") or {}
        rows = [(m, float(v.get("vol_억") or 0)) for m, v in snap.items() if m not in STABLE]
        rows.sort(key=lambda x: -x[1])
        if rows:
            return [m for m, _ in rows[:limit]]
    except Exception:
        pass
    return []


def fetch(symbol, since_ms, timeout=6.0):
    u = f"{HOST}/api/v3/klines?symbol={symbol}&interval=1m&startTime={since_ms}&limit=1000"
    req = urllib.request.Request(u, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", required=True)
    ap.add_argument("--budget", type=float, default=6.0)
    ap.add_argument("--symbols", type=int, default=20)
    ap.add_argument("--top", type=int, default=80)
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args(argv)
    t0 = time.monotonic()
    dl = t0 + max(0.5, float(a.budget))     # 내부 마감(이 시점부터는 새 작업을 시작하지 않는다)
    st = Path(a.state)
    st.mkdir(parents=True, exist_ok=True)
    out = dict(ok=False, at=now_iso(), fetched=0, bars=0, symbols=0, skipped=0, failed=0,
               sec=0.0, budget=a.budget)
    _OUT.clear()
    _OUT.update(out)
    try:
        signal.signal(signal.SIGALRM, _alarm)
        signal.alarm(int(max(2.0, float(a.budget) + 1.2 * 2)))
    except Exception:
        pass
    try:
        c = sqlite3.connect(str(st / "p108_binance.db"), timeout=3)
        c.execute("pragma journal_mode=WAL")
        c.execute("pragma synchronous=NORMAL")
        c.executescript(SCHEMA)
    except Exception as exc:
        out["error"] = f"{type(exc).__name__}: {exc}"
        print(json.dumps(out, ensure_ascii=False))
        return 0
    try:
        uni = universe(a.top)
        if not uni:
            out["error"] = "no_universe(market_history 없음)"
            print(json.dumps(out, ensure_ascii=False))
            return 0
        # 순환 커서
        try:
            cur = int(c.execute("select value from bn_meta where key='cursor'").fetchone()[0])
        except Exception:
            cur = 0
        n = len(uni)
        batch = [uni[(cur + i) % n] for i in range(min(a.symbols, n))]
        now_ms = int(time.time() * 1000)
        for mk in batch:
            if time.monotonic() > dl:
                out["budget_hit"] = True
                break
            sym = mk.replace("KRW-", "") + "USDT"
            try:
                maprow = c.execute("select symbol, ok from bn_map where market=?", (mk,)).fetchone()
                if maprow and maprow[0] != sym:
                    sym = maprow[0]
                if maprow and not maprow[1]:
                    out["skipped"] += 1
                    continue
                last = c.execute("select coalesce(max(ts),0) from bn_bars where market=?", (mk,)).fetchone()[0]
                # startTime 은 **밀리초**다(2026-11-29 실측 버그: 초로 넘겨 신규 봉이 0건이었다).
                since = (int(last) + 60) * 1000 if last else now_ms - 2 * 86400 * 1000
                left = dl - time.monotonic()
                # 한 종목 fetch 가 예산을 통째로 먹지 않게 1.5초 상한(종전 3초). 남은 시간이 없으면 멈춘다.
                if left < 0.5:
                    out["budget_hit"] = True
                    break
                kl = fetch(sym, since, timeout=max(0.6, min(1.5, left)))
                out["fetched"] += 1
                if not kl:
                    out["skipped"] += 1
                    continue
                rows = []
                for k in kl:
                    ts = int(int(k[0]) // 1000)
                    if last and ts <= int(last):
                        continue
                    rows.append((mk, ts, float(k[4]), float(k[2]), float(k[3]), float(k[5])))
                if rows:
                    lo = min(r[1] for r in rows)
                    c.execute("delete from bn_bars where market=? and ts>=?", (mk, lo))
                    c.executemany("insert into bn_bars(market,ts,close,high,low,volume) values(?,?,?,?,?,?)", rows)
                    outbars = len(rows)
                    out["bars"] += outbars
                c.execute("insert into bn_map(market,symbol,ok,note,checked_at) values(?,?,1,null,?)"
                          " on conflict(market) do update set symbol=excluded.symbol, ok=1, note=null,"
                          " checked_at=excluded.checked_at", (mk, sym, now_iso()))
                out["symbols"] += 1
                c.commit()
            except urllib.error.HTTPError as exc:
                # 400 = 그 심볼이 바이낸스에 없음 → 다시 묻지 않는다(1일 뒤 재확인)
                ok = 0 if exc.code == 400 else 1
                try:
                    c.execute("insert into bn_map(market,symbol,ok,note,checked_at) values(?,?,?,?,?)"
                              " on conflict(market) do update set ok=excluded.ok, note=excluded.note,"
                              " checked_at=excluded.checked_at", (mk, sym, ok, f"http{exc.code}", now_iso()))
                    c.commit()
                except Exception:
                    pass
                out["failed"] += 1
            except Exception as exc:
                out["failed"] += 1
                try:
                    c.execute("insert or ignore into bn_map(market,symbol,ok,note,checked_at) values(?,?,1,?,?)",
                              (mk, sym, f"{type(exc).__name__}", now_iso()))
                    c.commit()
                except Exception:
                    pass
        try:
            if time.monotonic() < dl + 1.0:
                c.execute("insert into bn_meta(key,value) values('cursor',?) on conflict(key) do update set value=excluded.value",
                          (str((cur + len(batch)) % n),))
                c.execute("insert into bn_meta(key,value) values('last_run',?) on conflict(key) do update set value=excluded.value",
                          (now_iso(),))
                c.commit()
        except Exception:
            pass
        try:
            # 2026-12-01: `count(distinct market)`·전수 count 가 캐시가 식은 회차에 3~6초를 먹어
            # 워치독이 먼저 찍고 끝나는 일이 반복됐다. 시간이 남을 때만 세고, 아니면 저장해 둔 값을 쓴다.
            tot = None
            if time.monotonic() < dl + 0.8:
                # 이 count 의 index 스캔이 캐시가 식으면 3~6초 동안 **C 안에서** 돌아 SIGALRM 핸들러를
                # 막았다(2026-12-01 faulthandler 실측). progress handler 로 0.7초에서 끊고,
                # 끊기면 저장해 둔 값을 쓴다(진단용 수치라 정확도 손실이 무시할 수 있다).
                _dq = time.monotonic() + 0.7
                try:
                    c.set_progress_handler(lambda: 1 if time.monotonic() > _dq else 0, 20000)
                    tot = c.execute("select count(*), max(ts) from bn_bars").fetchone()
                except Exception:
                    tot = None
                finally:
                    try:
                        c.set_progress_handler(None, 0)
                    except Exception:
                        pass
            if tot:
                out.update(rows_total=int(tot[0]), last_ts=(int(tot[1]) if tot[1] else None))
                try:
                    c.execute("insert into bn_meta(key,value) values('rows_total',?) on conflict(key)"
                              " do update set value=excluded.value", (str(int(tot[0])),))
                    c.commit()
                except Exception:
                    pass
            else:
                try:
                    cached = c.execute("select value from bn_meta where key='rows_total'").fetchone()
                    out["rows_total"] = int(cached[0]) if cached and cached[0] else None
                except Exception:
                    pass
                out["count_skipped"] = True
            nmk = c.execute("select count(*) from bn_map where ok=1 and note is null").fetchone()
            out["markets"] = int(nmk[0]) if nmk else None
        except Exception:
            pass
        out["ok"] = True
    except Exception as exc:
        out["error"] = f"{type(exc).__name__}: {exc}"
    out["sec"] = round(time.monotonic() - t0, 2)
    try:
        signal.alarm(0)
    except Exception:
        pass
    # 결과 JSON 은 **닫기 전에** 찍는다 — WAL 체크포인트가 느린 파일시스템에서 timeout 에 잘려
    # stdout 을 잃는 일을 막는다(2026-11-29 실측: close 가 7초 상한을 넘겨 no-json 이 됐다).
    _OUT.update(out)
    _emit()
    try:
        tmp = str(st / "p108_binance_status.json.tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(out, f, ensure_ascii=False, default=str, indent=1)
        os.replace(tmp, str(st / "p108_binance_status.json"))
    except Exception:
        pass
    try:
        c.close()
    except Exception:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
