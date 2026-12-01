#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""미국 선물·VIX·프리마켓 시세의 **실제 지연**을 재서 기록한다 — 제100차 3항.

지시: 정욱님 2026-11-28 16:07 KST (제100차 3항)
  "ES=F·NQ=F·^VIX 및 Yahoo 프리마켓 시세의 실제 지연(시세 타임스탬프 vs 현재 시각)과 응답 속도를
   먼저 실측 검증하라. 기존 미국 `check.sh`(또는 0원 기록용 경량 수집기)의 60초 예산에 무리를 주지
   않는 선에서 기록용으로 연결하고(타임아웃/실패 시 전체 미국 수집을 깨뜨리지 않도록 격리) ..."

왜 Yahoo 인가: 파일럿(research/reports/p103_external_lead_sources_pilot_20261128.md §1)에서
  · `api.binance.com` 451(지역차단) · KRX 403(해외 IP) 인 반면,
  · Yahoo chart v8 은 ES/NQ/^VIX/프리마켓 1분봉을 **무료·무키**로 준다(브라우저 UA 필수).
  · 그래서 미국 선물·VIX 는 "시장 장세 선행 신호"로 쓸 수 있는 유일한 무료 경로다.

지연 정의(중요)
  · `lag_sec` = 지금 − **마지막 1분봉의 시각**. 시세가 실제로 얼마나 묵었는지를 그대로 잰다.
    휴장이면 이 값이 몇 시간이 되는데 그것은 **정상**이다 → `session` 을 함께 남겨 해석에서 가른다.
  · `quote_age_sec` = 지금 − `regularMarketTime`(거래소 마지막 체결시각). 정규장 밖에서는 같이 늙는다.
  · `resp_ms` = 요청 왕복. 이건 네트워크·Yahoo 상태만 말한다(데이터 신선도와 별개).
  · 24시간 거래되는 `BTC-USD` 를 **파이프라인 대조군**으로 함께 잰다 — 휴장일에 Yahoo 1분봉이
    실제로 몇 초 늦게 도착하는지 잴 수 있는 유일한 살아 있는 대상이다(선물 대체가 아니다).

출력
  · `<state-dir>/us_lead_signals.json`   — 최신 스냅숏(다른 도구가 이 파일만 읽는다)
  · `<state-dir>/us_lead_signals.jsonl`  — 회차별 1줄(최근 4000줄 유지 ≈ 5분 주기 14일)
  · stdout 1줄 JSON(요약) — check.sh 하트비트·로그용. 실패해도 exit 0(격리).

CLI
  python3 research/us_lead_signals.py --state-dir <dir> [--timeout 6] [--probe] [--symbols ES=F,NQ=F,^VIX]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
try:
    from zoneinfo import ZoneInfo
    ET = ZoneInfo("America/New_York")
except Exception:                     # tzdata 없으면 고정 오프셋으로 폴백(서머타임 오차 감수)
    ET = timezone(timedelta(hours=-5))

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/122.0 Safari/537.36")
CHART = "https://query1.finance.yahoo.com/v8/finance/chart/{sym}?range=1d&interval=1m&includePrePost=true"
DEFAULT_SYMBOLS = ("ES=F", "NQ=F", "^VIX", "SPY", "QQQ")
PIPELINE_CONTROL = "BTC-USD"           # 24시간 거래 — 휴장일에도 파이프라인 지연을 잴 수 있다
MAX_BYTES = 4_194_304
JSONL_KEEP = 4000


def now_kst_iso(ep=None):
    return datetime.fromtimestamp(ep if ep is not None else time.time(), KST).isoformat(timespec="seconds")


def session_of(dt_et, ts=None):
    """ET 시각 기준 세션 — premarket(04:00~09:30) / regular / afterhours(16:00~20:00) / closed.

    ts(UTC epoch)가 있으면 `research/us_market_calendar.classify` 를 먼저 쓴다 — 조기폐장
    (예: 2026-11-27 13:00 ET)을 달력으로 알기 때문이다. 종전 규칙만 쓰면 조기폐장 뒤
    13:00~16:00 ET 봉이 'regular' 로 잘못 분류된다(실측: SPY 11-27 15:59 ET 봉).
    """
    if ts is not None:
        try:
            import us_market_calendar as _cal
            k = _cal.classify(int(ts)).get("kind")
            return {"pre": "premarket", "regular": "regular", "after": "afterhours"}.get(k, "closed")
        except Exception:
            pass
    hm = dt_et.hour * 60 + dt_et.minute
    if dt_et.weekday() >= 5:
        return "closed"
    if 240 <= hm < 570:
        return "premarket"
    if 570 <= hm < 960:
        return "regular"
    if 960 <= hm < 1200:
        return "afterhours"
    return "closed"


def fetch_chart(sym, timeout):
    url = CHART.format(sym=urllib.parse.quote(sym, safe=""))
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    t0 = time.time()
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read(MAX_BYTES)
        status = int(resp.status)
    dt = time.time() - t0
    j = json.loads(raw.decode("utf-8"))
    res = ((j.get("chart") or {}).get("result") or [None])[0]
    if not res:
        err = ((j.get("chart") or {}).get("error") or {})
        raise ValueError("no result (%s)" % (err.get("description") or err.get("code") or "unknown"))
    return res, dt, status, len(raw)


def summarize(sym, res, dt, status, nbytes, now):
    meta = res.get("meta") or {}
    ts = res.get("timestamp") or []
    q = ((res.get("indicators") or {}).get("quote") or [{}])[0]
    closes = q.get("close") or []
    rows = []
    for i, t in enumerate(ts):
        try:
            c = closes[i]
        except (IndexError, TypeError):
            c = None
        if c is None:
            continue
        rows.append((int(t), float(c)))
    rows.sort()
    prev_close = meta.get("chartPreviousClose") or meta.get("previousClose")
    price = meta.get("regularMarketPrice")
    reg_time = meta.get("regularMarketTime")
    out = dict(symbol=sym, ok=True, http=status, bytes=nbytes, resp_ms=round(dt * 1000),
               price=price, prev_close=prev_close,
               change_pct=(round((price - prev_close) / prev_close * 100, 3)
                           if (price and prev_close) else None),
               quote_time_kst=now_kst_iso(reg_time) if reg_time else None,
               quote_age_sec=(round(now - reg_time) if reg_time else None),
               bars_1m=len(rows),
               last_bar_kst=now_kst_iso(rows[-1][0]) if rows else None,
               last_bar_close=rows[-1][1] if rows else None,
               lag_sec=(round(now - rows[-1][0]) if rows else None))
    # 세션별 봉은 24시간 거래 대조군에는 뜻이 없다(라벨이 ET 세션에 끼워진다) → 남기지 않는다.
    if sym != PIPELINE_CONTROL:
        # 세션별 마지막 봉 — 프리마켓/정규/애프터를 갈라 남긴다(지연 해석의 핵심).
        buckets = {"premarket": None, "regular": None, "afterhours": None}
        for t, c in rows:
            s = session_of(datetime.fromtimestamp(t, ET), t)
            if s in buckets:
                buckets[s] = (t, c)
        for s, v in buckets.items():
            out["last_%s_kst" % s] = now_kst_iso(v[0]) if v else None
            out["last_%s_bar_close" % s] = v[1] if v else None
            if v and prev_close:
                out["last_%s_pct" % s] = round((v[1] - prev_close) / prev_close * 100, 3)
            else:
                out["last_%s_pct" % s] = None
            out["%s_lag_sec" % s] = (round(now - v[0]) if v else None)
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description="미국 선물·VIX·프리마켓 시세 지연 실측·기록")
    ap.add_argument("--state-dir", default=None, help="기본: 이 저장소의 미국주식 액션 state")
    ap.add_argument("--symbols", default=",".join(DEFAULT_SYMBOLS))
    ap.add_argument("--timeout", type=float, default=6.0, help="요청 1건 타임아웃(초)")
    ap.add_argument("--deadline-s", type=float, default=8.0, help="전체 마감(초) — 넘으면 남은 심볼은 건너뛴다")
    ap.add_argument("--probe", action="store_true", help="심볼별 상세를 stdout 에 그대로 출력")
    ap.add_argument("--no-record", action="store_true", help="파일을 쓰지 않고 측정만")
    a = ap.parse_args(argv)

    ws = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    state_dir = a.state_dir or os.path.join(ws, "scheduled-actions", "🇺🇸-미국주식-패턴-분석", "state")
    t0 = time.time()
    deadline = t0 + max(2.0, a.deadline_s)
    now = time.time()
    syms = [s.strip() for s in a.symbols.split(",") if s.strip()]
    syms_all = [PIPELINE_CONTROL] + [s for s in syms if s != PIPELINE_CONTROL]
    out = {"schema": 1, "at_kst": now_kst_iso(now), "at_ep": int(now),
           "session_et": session_of(datetime.fromtimestamp(now, ET), now),
           "symbols": {}, "errors": [], "skipped": [],
           "deadline_s": a.deadline_s}
    for sym in syms_all:
        left = deadline - time.time()
        if left < 1.2:
            out["skipped"].append(sym)
            continue
        try:
            res, dt, status, nbytes = fetch_chart(sym, min(a.timeout, left))
            out["symbols"][sym] = summarize(sym, res, dt, status, nbytes, now)
        except Exception as exc:
            out["errors"].append("%s:%s" % (sym, type(exc).__name__))
            out["symbols"][sym] = {"symbol": sym, "ok": False,
                                   "error": "%s: %s" % (type(exc).__name__, str(exc)[:120])}
    out["elapsed_s"] = round(time.time() - t0, 2)
    ok_n = sum(1 for v in out["symbols"].values() if v.get("ok"))
    out["ok"] = ok_n > 0
    out["n_ok"] = ok_n
    out["resp_ms_max"] = max([v.get("resp_ms") or 0 for v in out["symbols"].values()] or [0])

    if not a.no_record:
        try:
            os.makedirs(state_dir, exist_ok=True)
            p = os.path.join(state_dir, "us_lead_signals.json")
            tmp = p + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(out, fh, ensure_ascii=False, indent=1)
            os.replace(tmp, p)
            lp = os.path.join(state_dir, "us_lead_signals.jsonl")
            with open(lp, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(out, ensure_ascii=False, separators=(",", ":")) + "\n")
            try:                                   # 로그 무한 증가 방지(최근 4000줄)
                with open(lp, encoding="utf-8") as fh:
                    lines = fh.readlines()
                if len(lines) > JSONL_KEEP + 200:
                    with open(lp, "w", encoding="utf-8") as fh:
                        fh.writelines(lines[-JSONL_KEEP:])
            except OSError:
                pass
        except Exception as exc:
            out["errors"].append("write:%s" % type(exc).__name__)

    if a.probe:
        print(json.dumps(out, ensure_ascii=False, indent=1))
        return 0
    # check.sh 용 1줄 요약 — 지연은 살아 있는 대조군(BTC-USD)과 선물·VIX 를 함께 보여준다.
    parts = []
    for sym in syms_all:
        v = out["symbols"].get(sym) or {}
        if not v.get("ok"):
            parts.append("%s:-" % sym)
            continue
        parts.append("%s=%ss/%sms" % (sym.replace("=F", ""), v.get("lag_sec"), v.get("resp_ms")))
    print(json.dumps({"ok": out["ok"], "at_kst": out["at_kst"], "session_et": out["session_et"],
                      "elapsed_s": out["elapsed_s"], "n_ok": out["n_ok"],
                      "errors": out["errors"], "skipped": out["skipped"],
                      "lag": " ".join(parts)}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except SystemExit:
        raise
    except Exception as exc:      # 어떤 예외도 check.sh 종료코드를 흔들지 않는다(호출부가 || true)
        print(json.dumps({"ok": False, "error": "%s:%s" % (type(exc).__name__, str(exc)[:160])},
                         ensure_ascii=False))
        sys.exit(0)
