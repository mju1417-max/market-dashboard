#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/symbol_names.py — 3시장 종목명 조회(메시지·원장 공용).

정욱님 요청(제84차, 2026-11-24 `#16374`): 텔레그램에 **종목명 (종목코드)** 로 표기.

왜 별도 모듈인가
  · 시장마다 이름 출처가 다르다(UP=업비트 한글명, KR=수집기 fetch_log.name, US=야후 shortName).
  · 메시지를 만드는 곳(telegram_reporter, rec_pipeline)이 여러 개라 이름 조회를 한 곳에 둔다.
  · 조회 실패는 메시지를 죽이지 않는다 — 이름이 없으면 코드만 쓴다(절대 'None (코드)' 를 만들지 않는다).

경계
  · 읽기 전용 조회만 한다(Upbit 공개 API·야후 공개 API·운영 DB mode=ro). 주문·발송 없음.
  · 캐시 쓰기는 best-effort — 예약 check 처럼 워크스페이스가 읽기 전용인 환경에서도 조용히 동작한다.
  · SYMBOL_NAMES_OFFLINE=1 이면 네트워크를 쓰지 않고 캐시/DB 만 본다.
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
import urllib.request
from pathlib import Path

ROOT = Path("<WORKSPACE>")
CACHE = Path(os.environ.get("SYMBOL_NAMES_CACHE") or (ROOT / "research" / ".symbol_names_cache.json"))
KR_DB = Path(os.environ.get("SYMBOL_NAMES_KR_DB")
             or (ROOT / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db"))
US_DB = Path(os.environ.get("SYMBOL_NAMES_US_DB")
             or (ROOT / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db"))
UPBIT_MARKETS_API = "https://api.upbit.com/v1/market/all"
YAHOO_QUOTE_TYPE = "https://query1.finance.yahoo.com/v1/finance/quoteType/{sym}"
CACHE_TTL_SEC = 12 * 3600
HTTP_TIMEOUT = 8

_MEM: dict = {}            # (market, symbol) -> name
_UPBIT: dict | None = None  # market -> korean_name
_KR_LOADED = False
_LOADED_CACHE: dict | None = None


# ─────────────────────────────────────────────────────── 시장 판별
def market_of(track=None, symbol=None):
    """트랙/종목 표기에서 시장(UP|KR|US)을 판별. 모르면 None."""
    t = str(track or "").upper()
    s = str(symbol or "").upper()
    if s.startswith("KRW-") or s.startswith("BTC-") or s.startswith("USDT-"):
        return "UP"
    if "UPBIT" in t or t.startswith("UP_") or t == "UP":
        return "UP"
    if s.endswith(".KS") or s.endswith(".KQ") or s.isdigit():
        return "KR"
    if "KR" in t and not t.startswith("KRW"):
        return "KR"
    if t.startswith("US") or "US_" in t or t == "US":
        return "US"
    if s and all(c.isalpha() or c in ".-" for c in s):
        return "US"
    return None


# ─────────────────────────────────────────────────────── 캐시(읽기/쓰기)
def _cache_load():
    global _LOADED_CACHE
    if _LOADED_CACHE is not None:
        return _LOADED_CACHE
    try:
        _LOADED_CACHE = json.loads(CACHE.read_text(encoding="utf-8")) or {}
    except Exception:
        _LOADED_CACHE = {}
    if not isinstance(_LOADED_CACHE, dict):
        _LOADED_CACHE = {}
    _LOADED_CACHE.setdefault("names", {})
    return _LOADED_CACHE


def _cache_put(key, name):
    c = _cache_load()
    if not name:
        return
    if c["names"].get(key) == name:
        return
    c["names"][key] = name
    c["updated_at"] = int(time.time())
    try:
        CACHE.parent.mkdir(parents=True, exist_ok=True)
        tmp = CACHE.with_suffix(".tmp")
        tmp.write_text(json.dumps(c, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, CACHE)
    except Exception:
        pass


# ─────────────────────────────────────────────────────── 출처별 조회
def _http_json(url):
    if os.environ.get("SYMBOL_NAMES_OFFLINE") == "1":
        return None
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as r:
            if r.status != 200:
                return None
            return json.loads(r.read(400000).decode("utf-8", "replace"))
    except Exception:
        return None


def upbit_names():
    """업비트 KRW 마켓 한글명(1회 조회, 실패 시 캐시)."""
    global _UPBIT
    if _UPBIT is not None:
        return _UPBIT
    doc = _http_json(UPBIT_MARKETS_API)
    if isinstance(doc, list):
        _UPBIT = {m["market"]: (m.get("korean_name") or m.get("english_name"))
                  for m in doc if isinstance(m, dict) and m.get("market")}
        for k, v in _UPBIT.items():
            if v:
                _cache_put("UP|" + k, v)
        return _UPBIT
    _UPBIT = {}
    return _UPBIT


def _kr_name(symbol):
    """한국 종목명 — 운영 1분봉 DB의 fetch_log(읽기 전용)."""
    if not KR_DB.exists():
        return None
    try:
        con = sqlite3.connect("file:%s?mode=ro" % KR_DB, uri=True, timeout=5)
        try:
            # fetch_log(symbol, name, market, ...) — 코드 컬럼명은 symbol 이다.
            for cand in (symbol, symbol + ".KS", symbol + ".KQ"):
                row = con.execute("SELECT name FROM fetch_log WHERE symbol=?", (cand,)).fetchone()
                if row and row[0]:
                    return str(row[0]).strip()
        finally:
            con.close()
    except Exception:
        return None
    return None


def _us_name(symbol):
    """미국 회사명 — 야후 quoteType(공개). 심볼당 1회, 캐시."""
    doc = _http_json(YAHOO_QUOTE_TYPE.format(sym=symbol))
    try:
        res = ((doc or {}).get("quoteType") or {}).get("result") or []
        if res:
            return (res[0].get("longName") or res[0].get("shortName") or "").strip() or None
    except Exception:
        pass
    return None


# ─────────────────────────────────────────────────────── 공개 API
def name_for(market, symbol):
    """이름 또는 None. 네트워크 실패·미등록은 None(예외 없음)."""
    if not symbol:
        return None
    market = market or market_of(symbol=symbol)
    key = "%s|%s" % (market, symbol)
    if key in _MEM:
        return _MEM[key]
    cached = _cache_load()["names"].get(key)
    name = cached
    if not name:
        try:
            if market == "UP":
                name = upbit_names().get(symbol)
            elif market == "KR":
                name = _kr_name(symbol)
            elif market == "US":
                name = _us_name(symbol)
        except Exception:
            name = None
        if name:
            _cache_put(key, name)
    _MEM[key] = name
    return name


def label(market, symbol, name=None, track=None):
    """'종목명 (종목코드)' — 이름을 모르면 코드만. 코드가 없으면 '-'.
    이미 같은 이름이 붙어 있으면(name == symbol) 코드만 쓴다."""
    symbol = (symbol or "").strip()
    if not symbol:
        return "-"
    nm = (name or "").strip()
    if not nm:
        nm = name_for(market or market_of(track, symbol), symbol) or ""
    if nm and nm != symbol:
        return "%s (%s)" % (nm, symbol)
    return symbol


def label_for_track(track, symbol, name=None):
    return label(market_of(track, symbol), symbol, name=name, track=track)


def prime(symbols, market=None):
    """여러 종목을 한 번에 데운다(메시지 조립 전). 반환: {symbol: name}."""
    out = {}
    for s in symbols or []:
        if not s:
            continue
        out[s] = name_for(market or market_of(symbol=s), s)
    return out


def _selftest():
    checks = []

    def chk(n, ok, d=None):
        checks.append({"name": n, "ok": bool(ok), "detail": d})

    chk("시장 판별 UP/KR/US",
        market_of("UPBIT_GEN3", "KRW-BTC") == "UP" and market_of("KR_S16", "005930.KS") == "KR"
        and market_of("US_GEN16", "NVDA") == "US")
    os.environ["SYMBOL_NAMES_OFFLINE"] = "1"
    chk("이름 없으면 코드만", label("US", "ZZZZ") == "ZZZZ", label("US", "ZZZZ"))
    chk("이름 있으면 '이름 (코드)'", label("US", "NVDA", name="NVIDIA Corporation")
        == "NVIDIA Corporation (NVDA)")
    chk("이름==코드면 코드만", label("US", "NVDA", name="NVDA") == "NVDA")
    chk("빈 종목은 '-'", label("US", "") == "-")
    kr = _kr_name("005930.KS")
    chk("KR 운영 DB 이름 조회", bool(kr), kr)
    ok = sum(1 for c in checks if c["ok"])
    return {"kind": "symbol_names_selftest", "passed": ok, "total": len(checks),
            "all_pass": ok == len(checks), "checks": checks}


if __name__ == "__main__":
    import sys
    if "--selftest" in sys.argv:
        r = _selftest()
        print(json.dumps(r, ensure_ascii=False, indent=1))
        sys.exit(0 if r["all_pass"] else 1)
    args = [a for a in sys.argv[1:] if not a.startswith("-")]
    if len(args) >= 2:
        print(label(args[0], args[1]))
    else:
        print("usage: symbol_names.py MARKET SYMBOL | --selftest")
