#!/usr/bin/env python3
"""3시장 1분봉 백업 수집기 — GitHub Actions 러너에서 도는 무의존성(stdlib only) 수집기.

목적
  로컬 파이프라인(앱)이 사용량 한도나 크레딧 소진으로 멈춰도 업비트·한국·미국 1분봉 수집이
  끊기지 않도록, GitHub Actions 러너가 **같은 공개 API**를 직접 받아 백업한다.
  · 업비트 : https://api.upbit.com  (인증 불필요, KRW 마켓)
  · 한국   : Yahoo Finance chart 1m (005930.KS / 123456.KQ — 로컬 수집기와 동일 소스)
  · 미국   : Yahoo Finance chart 1m (includePrePost=true — 로컬 수집기와 동일 옵션)

출력
  out/<market>/<session-date>/bars.csv.gz
    헤더: symbol,ts_epoch,ts_utc_iso,ts_kst,open,high,low,close,volume
    · session-date = 업비트·한국은 KST 날짜, 미국은 America/New_York 날짜
    · scripts/import_backup.py 가 이 파일을 기존 SQLite(candles_1m)에 그대로 병합한다.

모드
  window : 지금 기준 최근 --window-min 분. 30분 주기 실행에서 창(기본 75분)이 겹치므로
           회차가 한두 번 밀려도 분 단위 공백이 남지 않는다.
  day    : 특정 날짜(거래일) 하루 전체. 정시 이후 백필·재수집용.

원칙
  · 실패는 종목 단위로 격리한다(한 종목 실패가 회차를 깨지 않는다). 429/5xx 는 지수 백오프.
  · --budget-sec 를 넘기면 새 종목을 시작하지 않고 남은 종목 수를 요약에 적는다(잘려도 부분 저장).
  · 시세(공개 데이터)만 다루며 토큰·계정·개인정보를 쓰지도 남기지도 않는다.
"""
import argparse
import csv
import gzip
import io
import json
import os
import random
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

KST = ZoneInfo("Asia/Seoul")
NY = ZoneInfo("America/New_York")
UTC = timezone.utc

UPBIT_MARKET_URL = "https://api.upbit.com/v1/market/all?isDetails=false"
UPBIT_CANDLE_URL = "https://api.upbit.com/v1/candles/minutes/1"
YF_CHART_URL = "https://query1.finance.yahoo.com/v8/finance/chart/"
UA_UPBIT = "mju-market-backup/1.0 (github actions; contact: repo owner)"
UA_YF = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
         "(KHTML, like Gecko) Chrome/122.0 Safari/537.36")

HERE = Path(__file__).resolve().parent
CONFIG_DIR = HERE.parent / "config"


# ────────────────────────────── 레이트 리미터 ──────────────────────────────
class Rate:
    """전역 초당 요청 제한. 429 를 받으면 gap 을 늘려 스스로 느려진다."""

    def __init__(self, rps):
        self.gap = 1.0 / max(rps, 0.1)
        self.next_at = 0.0
        self.lock = threading.Lock()
        self.slowed = 0

    def take(self):
        with self.lock:
            now = time.monotonic()
            wait = self.next_at - now
            if wait > 0:
                time.sleep(wait)
                now = time.monotonic()
            self.next_at = max(now, self.next_at) + self.gap

    def slow_down(self, factor=2.0, cap=1.0):
        with self.lock:
            self.gap = min(cap, self.gap * factor)
            self.slowed += 1


def http_json(url, headers, limiter, timeout=20, tries=4):
    last = None
    for attempt in range(tries):
        limiter.take()
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            last = exc
            if exc.code == 429:
                limiter.slow_down()
                time.sleep(min(20.0, 1.5 * (2 ** attempt)) + random.random())
                continue
            if exc.code in (500, 502, 503, 504):
                time.sleep(min(20.0, 1.5 * (2 ** attempt)) + random.random())
                continue
            raise  # 400/401/404 는 재시도 무의미(종목 단위 실패로 처리)
        except Exception as exc:  # noqa: BLE001 - 네트워크 계열 전부 재시도
            last = exc
            time.sleep(1.0 * (2 ** attempt) + random.random())
    raise last


# ────────────────────────────── 유니버스 ──────────────────────────────
def load_config_json(name, default):
    try:
        return json.loads((CONFIG_DIR / name).read_text(encoding="utf-8"))
    except Exception:
        return default


def load_config_list(name):
    try:
        return [ln.strip() for ln in (CONFIG_DIR / name).read_text(encoding="utf-8").splitlines()
                if ln.strip() and not ln.startswith("#")]
    except Exception:
        return []


def upbit_markets(limiter):
    """KRW 마켓 목록을 API 에서 받고, 실패하면 커밋된 config 로 폴백한다."""
    try:
        data = http_json(UPBIT_MARKET_URL, {"User-Agent": UA_UPBIT}, limiter, timeout=15)
        markets = sorted(d["market"] for d in data if d.get("market", "").startswith("KRW-"))
        if len(markets) >= 50:
            return markets, "api"
    except Exception as exc:  # noqa: BLE001
        print(f"[warn] upbit market list failed: {exc}", file=sys.stderr)
    return load_config_json("upbit_markets.json", {"markets": []}).get("markets", []), "config"


def yahoo_symbol(symbol):
    if symbol.endswith((".KS", ".KQ")):
        return symbol
    return symbol.replace(".", "-")


# ────────────────────────────── 수집 ──────────────────────────────
def upbit_bars(market, start_ts, end_ts, limiter):
    rows_by_ts = {}
    cursor = datetime.fromtimestamp(end_ts, UTC).strftime("%Y-%m-%dT%H:%M:%S")
    prev_oldest = None
    for _ in range(120):
        url = (f"{UPBIT_CANDLE_URL}?market={urllib.parse.quote(market)}"
               f"&count=200&to={urllib.parse.quote(cursor)}")
        data = http_json(url, {"User-Agent": UA_UPBIT}, limiter)
        if not data:
            break
        oldest = None
        for bar in data:
            ts = int(datetime.fromisoformat(bar["candle_date_time_utc"])
                     .replace(tzinfo=UTC).timestamp())
            if oldest is None or ts < oldest:
                oldest = ts
            if start_ts <= ts < end_ts:
                rows_by_ts[ts] = (market, ts, float(bar["opening_price"]), float(bar["high_price"]),
                                  float(bar["low_price"]), float(bar["trade_price"]),
                                  float(bar["candle_acc_trade_volume"]))
        if oldest is None or oldest <= start_ts:
            break
        if prev_oldest is not None and oldest >= prev_oldest:
            break  # 커서가 전진하지 않으면 무한 반복 방지
        prev_oldest = oldest
        # to 는 배타적 경계라 cursor=oldest 여야 다음 페이지가 oldest-60 부터 이어진다.
        # oldest-60 으로 잡으면 페이지 경계마다 1분이 누락된다. 경계 봉이 겹쳐 와도
        # rows_by_ts 가 중복을 제거한다.
        cursor = datetime.fromtimestamp(oldest, UTC).strftime("%Y-%m-%dT%H:%M:%S")
    return [rows_by_ts[ts] for ts in sorted(rows_by_ts)]


def yahoo_bars(symbol, start_ts, end_ts, prepost, limiter):
    ys = yahoo_symbol(symbol)
    url = (f"{YF_CHART_URL}{urllib.parse.quote(ys)}?interval=1m"
           f"&period1={int(start_ts)}&period2={int(end_ts)}")
    if prepost:
        url += "&includePrePost=true"
    data = http_json(url, {"User-Agent": UA_YF, "Accept": "application/json"}, limiter, timeout=25)
    chart = data.get("chart") or {}
    result = chart.get("result") or []
    if not result:
        raise RuntimeError((chart.get("error") or {}).get("description") or "empty chart")
    res = result[0] or {}
    stamps = res.get("timestamp") or []
    quote = (res.get("indicators", {}).get("quote") or [{}])[0]
    opens = quote.get("open") or []
    highs = quote.get("high") or []
    lows = quote.get("low") or []
    closes = quote.get("close") or []
    vols = quote.get("volume") or []
    now = time.time()
    by_min = {}
    for ts, o, h, lo, c, v in zip(stamps, opens, highs, lows, closes, vols):
        if ts is None or o is None or h is None or lo is None or c is None:
            continue
        if ts >= now:          # 진행 중인 봉은 확정 전이므로 버린다
            continue
        ts = int(ts)
        if ts % 60:            # 부분봉은 분 시작으로 내림(로컬 수집기와 동일 규칙)
            ts -= ts % 60
            by_min.setdefault(ts, (symbol, ts, float(o), float(h), float(lo), float(c), float(v or 0)))
        else:                  # 확정봉이 같은 분을 덮어쓴다
            by_min[ts] = (symbol, ts, float(o), float(h), float(lo), float(c), float(v or 0))
    return [by_min[k] for k in sorted(by_min)]


def session_date(market, ts):
    if market == "us":
        return datetime.fromtimestamp(ts, NY).strftime("%Y-%m-%d")
    return datetime.fromtimestamp(ts, KST).strftime("%Y-%m-%d")


def session_open(market, now):
    """회차 시작 시점에 그 시장이 거래 중인지(수집할 봉이 있는지) 판정한다."""
    if market == "upbit":
        return True
    if market == "kr":
        local = now.astimezone(KST)
        if local.weekday() >= 5:
            return False
        hm = local.strftime("%H:%M")
        return "08:50" <= hm <= "16:10"
    local = now.astimezone(NY)
    if local.weekday() >= 5:
        return False
    hm = local.strftime("%H:%M")
    # 정규장(09:30~16:00) + 시간외(16:00~20:00). 개장 전 프리마켓은 일일 백필이 덮는다.
    return "09:15" <= hm <= "20:10"


def day_window(market, date_str):
    tz = NY if market == "us" else KST
    start = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=tz)
    end = start + timedelta(days=1)
    return int(start.timestamp()), int(end.timestamp())


# ────────────────────────────── 메인 ──────────────────────────────
def main():
    ap = argparse.ArgumentParser(description="3시장 1분봉 백업 수집기")
    ap.add_argument("--markets", default="upbit,kr,us")
    ap.add_argument("--mode", choices=("window", "day", "recent"), default="window")
    ap.add_argument("--window-min", type=int, default=75)
    ap.add_argument("--days", type=int, default=5, help="recent 모드에서 최근 N일")
    ap.add_argument("--shard", default="1/1", help="유니버스 분할(i/n) — 매트릭스·시간 초과 대비")
    ap.add_argument("--date", default="", help="day 모드 날짜(YYYY-MM-DD). 비우면 시장별 '어제'")
    ap.add_argument("--days-back", type=int, default=1, help="day 모드에서 오늘로부터 며칠 전(기본 1)")
    ap.add_argument("--limit", type=int, default=0, help="시장별 종목 수 제한(검증용, 0=전체)")
    ap.add_argument("--budget-sec", type=float, default=600.0)
    ap.add_argument("--out", default="out")
    ap.add_argument("--summary", default="")
    ap.add_argument("--auto-sessions", action="store_true",
                    help="거래 중이 아닌 시장은 건너뛴다(수동 실행에서는 쓰지 않는다)")
    ap.add_argument("--print-plan", action="store_true")
    args = ap.parse_args()

    now = datetime.now(UTC)
    now_ts = int(now.timestamp())
    started = time.monotonic()
    markets = [m.strip() for m in args.markets.split(",") if m.strip()]
    out_root = Path(args.out)
    summary = {"generated_at": now.isoformat(timespec="seconds"), "mode": args.mode,
               "window_min": args.window_min, "markets": {}, "ok": True}

    up_limiter = Rate(8.0)     # 업비트 candles 그룹 한도 10/s → 8/s
    yf_limiter = Rate(5.0)     # 야후 1분봉: 실측 0.12s 간격. 5/s 로 시작, 429 면 느려진다

    up_markets, up_src = ([], "skip")
    if "upbit" in markets:
        up_markets, up_src = upbit_markets(up_limiter)

    plan = {}
    shard_i, shard_n = (int(x) for x in (args.shard.split("/") + ["1"])[:2])
    for market in markets:
        if market == "upbit":
            symbols = up_markets
            if args.limit:
                symbols = symbols[:args.limit]
            plan[market] = symbols
        else:
            symbols = load_config_list("kr_symbols.txt" if market == "kr" else "us_symbols.txt")
            if args.limit:
                symbols = symbols[:args.limit]
            plan[market] = symbols
        if shard_n > 1:
            plan[market] = plan[market][shard_i - 1::shard_n]
    if args.print_plan:
        print(json.dumps({m: {"symbols": len(plan[m]), "in_session": session_open(m, now),
                              "source": up_src if m == "upbit" else "config"}
                          for m in plan}, ensure_ascii=False))

    total_rows = 0
    for market in markets:
        symbols = plan[market]
        if not symbols:
            summary["markets"][market] = {"status": "empty_universe"}
            continue
        if args.auto_sessions and not session_open(market, now):
            summary["markets"][market] = {"status": "closed", "symbols": len(symbols)}
            continue

        if args.mode == "window":
            start_ts = now_ts - args.window_min * 60 - 120
            end_ts = now_ts + 60
            window_label = f"window {args.window_min}m"
        elif args.mode == "recent":
            start_ts = now_ts - args.days * 86400 - 3600
            end_ts = now_ts + 60
            window_label = f"recent {args.days}d"
        else:
            if args.date:
                date_str = args.date
            else:
                local_now = now.astimezone(NY if market == "us" else KST)
                date_str = (local_now - timedelta(days=args.days_back)).strftime("%Y-%m-%d")
            start_ts, end_ts = day_window(market, date_str)
            window_label = f"day {date_str}"
            if market != "upbit" and (now_ts - start_ts) > 7 * 86400:
                summary["markets"][market] = {"status": "skip_too_old", "date": date_str}
                continue

        t_market = time.monotonic()
        rows, errors, done, budget_hit = [], [], 0, False
        workers = 6 if market == "upbit" else 4
        limiter = up_limiter if market == "upbit" else yf_limiter
        prepost = market == "us"

        def fetch(sym):
            if market == "upbit":
                return upbit_bars(sym, start_ts, end_ts, limiter)
            return yahoo_bars(sym, start_ts, end_ts, prepost, limiter)

        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {}
            for sym in symbols:
                if time.monotonic() - started > args.budget_sec:
                    budget_hit = True
                    break
                futures[pool.submit(fetch, sym)] = sym
            for fut in as_completed(futures):
                sym = futures[fut]
                try:
                    got = fut.result()
                    rows.extend(got)
                    done += 1
                except Exception as exc:  # noqa: BLE001
                    errors.append((sym, str(exc)[:160]))

        # 파일 쓰기: 세션 날짜별 bars.csv.gz
        grouped = {}
        for (sym, ts, o, h, lo, c, v) in rows:
            if not (start_ts <= ts < end_ts):
                continue
            grouped.setdefault(session_date(market, ts), []).append((sym, ts, o, h, lo, c, v))
        files = []
        for date_str, drows in sorted(grouped.items()):
            drows.sort(key=lambda r: (r[0], r[1]))
            name = f"bars-s{shard_i}of{shard_n}.csv.gz" if shard_n > 1 else "bars.csv.gz"
            path = out_root / market / date_str / name
            path.parent.mkdir(parents=True, exist_ok=True)
            buf = io.StringIO()
            w = csv.writer(buf, lineterminator="\n")
            w.writerow(["symbol", "ts_epoch", "ts_utc_iso", "ts_kst", "open", "high", "low", "close", "volume"])
            for sym, ts, o, h, lo, c, v in drows:
                w.writerow([sym, ts,
                            datetime.fromtimestamp(ts, UTC).strftime("%Y-%m-%dT%H:%M:%S"),
                            datetime.fromtimestamp(ts, KST).strftime("%Y-%m-%dT%H:%M:%S"),
                            f"{o:.10g}", f"{h:.10g}", f"{lo:.10g}", f"{c:.10g}", f"{v:.10g}"])
            with path.open("wb") as raw, gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as gz:
                gz.write(buf.getvalue().encode("utf-8"))
            files.append({"date": date_str, "rows": len(drows), "bytes": path.stat().st_size,
                          "path": str(path)})
        total_rows += len(rows)
        summary["markets"][market] = {
            "status": "ok" if rows else ("no_rows" if not errors else "error"),
            "source": up_src if market == "upbit" else "yahoo",
            "window": window_label,
            "symbols": len(symbols), "fetched_ok": done, "errors": len(errors),
            "rows": len(rows), "files": files,
            "budget_hit": budget_hit,
            "not_attempted": len(symbols) - done - len(errors) if budget_hit else 0,
            "elapsed_s": round(time.monotonic() - t_market, 1),
            "rate_gap_x": round((limiter.gap / (0.125 if market == "upbit" else 0.2)), 2),
            "error_sample": [{"symbol": s, "error": e} for s, e in errors[:8]],
        }
        print(f"[{market}] {window_label} symbols={len(symbols)} ok={done} err={len(errors)} "
              f"rows={len(rows)} {summary['markets'][market]['elapsed_s']}s"
              + (" BUDGET" if budget_hit else ""), file=sys.stderr)

    summary["total_rows"] = total_rows
    summary["elapsed_s"] = round(time.monotonic() - started, 1)
    attempted = [m for m in markets if summary["markets"].get(m, {}).get("status") not in
                 ("closed", "empty_universe", "skip_too_old")]
    summary["ok"] = total_rows > 0 or not attempted
    if args.summary:
        Path(args.summary).write_text(json.dumps(summary, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"ok": summary["ok"], "total_rows": total_rows,
                      "elapsed_s": summary["elapsed_s"],
                      "markets": {m: summary["markets"][m].get("status") for m in markets}},
                     ensure_ascii=False))
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
