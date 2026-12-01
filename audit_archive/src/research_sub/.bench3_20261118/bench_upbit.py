#!/usr/bin/env python3
"""업비트 302마켓 5분 주기 전수 수집 — 60초 한도 격리 실측.

운영 코드/DB/스케줄러는 건드리지 않는다.
  · state 폴더를 통째로 복사해 그 복사본에서만 실행한다(--state-dir).
  · 요청은 7req/s 토큰버킷(사전 실측 안전 상한)으로만 낸다.
  · 각 단계(시세·수집·DB저장·트래커3·대시보드 export·텔레그램 dry-run)를 따로 계측한다.

실행: python3 bench_upbit.py [--passes 2]
"""
import argparse
import json
import os
import shutil
import sqlite3
import statistics
import subprocess
import sys
import time
import http.client
import urllib.error
from datetime import datetime, timezone, timedelta
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
HERE = Path(__file__).resolve().parent
BENCH = HERE / "upbit_bench"
STATE_SRC = WS / "scheduled-actions/📈-업비트-모의투자-분석/state"
RATE = 7.0            # req/s 토큰버킷(사전 실측: 300마켓 429 0건)
COUNT_MIN, COUNT_MAX = 5, 10
FULL_REFETCH_GAP_MIN = 180
API_HOST = "api.upbit.com"
UA = "UpbitBench3/1.0 (isolated read-only test)"

_local = __import__("threading").local()


def conn():
    c = getattr(_local, "c", None)
    if c is None:
        c = http.client.HTTPSConnection(API_HOST, timeout=15)
        _local.c = c
    return c


def api_get(path, retry=2):
    """GET + 429/5xx 백오프 재시도. (status, bytes, tries, ms)"""
    last = None
    for attempt in range(retry + 1):
        t0 = time.monotonic()
        try:
            c = conn()
            c.request("GET", path, headers={"Accept": "application/json",
                                            "Accept-Encoding": "identity",
                                            "User-Agent": UA})
            r = c.getresponse()
            raw = r.read()
            ms = (time.monotonic() - t0) * 1000
            if r.status == 200:
                return 200, raw, attempt + 1, ms
            last = r.status
            if r.status not in (429, 500, 502, 503, 504):
                return r.status, raw, attempt + 1, ms
        except Exception as exc:
            last = str(exc)
            try:
                conn().close()
            except Exception:
                pass
            _local.c = None
            ms = (time.monotonic() - t0) * 1000
        if attempt < retry:
            time.sleep(0.5 * (attempt + 1))
    return last, b"", retry + 1, ms


def paced_batch(jobs, rate=RATE, workers=12):
    """jobs: list of (key, path). 1/rate 간격 토큰버킷으로 동시 실행."""
    t0 = time.monotonic()
    rows = {}

    def job(i):
        target = t0 + i / rate
        d = target - time.monotonic()
        if d > 0:
            time.sleep(d)
        key, path = jobs[i]
        st, raw, tries, ms = api_get(path)
        return key, st, raw, tries, ms

    with ThreadPoolExecutor(max_workers=workers) as ex:
        for key, st, raw, tries, ms in ex.map(job, range(len(jobs))):
            rows[key] = {"status": st, "raw": raw, "tries": tries, "ms": ms}
    return time.monotonic() - t0, rows


def candle_count(con, market, now_utc):
    row = con.execute("SELECT MAX(ts_utc) FROM candles_1m WHERE market = ?", (market,)).fetchone()
    last = row[0] if row else None
    if not last:
        return COUNT_MAX, None
    try:
        last_dt = datetime.strptime(str(last)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
    except ValueError:
        return COUNT_MAX, None
    elapsed = max(0.0, (now_utc - last_dt).total_seconds() / 60.0)
    if elapsed >= FULL_REFETCH_GAP_MIN:
        return COUNT_MAX, elapsed
    return int(min(COUNT_MAX, max(COUNT_MIN, elapsed + 3))), elapsed


def stage_mark(name, t0, out):
    out[name] = round(time.monotonic() - t0, 2)
    print("  %-22s %6.2fs" % (name, out[name]), flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--passes", type=int, default=2)
    ap.add_argument("--rate", type=float, default=RATE)
    args = ap.parse_args()

    t_start = time.time()
    started_kst = datetime.fromtimestamp(t_start, KST).isoformat()
    if BENCH.exists():
        shutil.rmtree(BENCH)
    state = BENCH / "state"
    state.mkdir(parents=True)
    # DB + 장부 복사(복사본에서만 실행)
    shutil.copy2(STATE_SRC / "upbit_1m.db", state / "upbit_1m.db")
    for f in STATE_SRC.glob("*.json"):
        shutil.copy2(f, state / f.name)
    (state / "pending_report.json").unlink(missing_ok=True)
    print("copied state ->", state, flush=True)

    result = {"started_kst": started_kst, "rate": args.rate, "passes": [],
              "code_hashes": {}, "db_copy_bytes": (state / "upbit_1m.db").stat().st_size}

    for p in range(args.passes):
        print("== pass %d" % (p + 1), flush=True)
        rec = {"pass": p + 1, "stages": {}}
        total0 = time.monotonic()
        now_utc = datetime.now(timezone.utc)

        t = time.monotonic()
        st, raw, _, _ = api_get("/v1/market/all?isDetails=true")
        try:
            markets = json.loads(raw.decode())
        except Exception:
            markets = []
        krw = {m["market"]: m for m in markets
               if isinstance(m, dict) and str(m.get("market", "")).startswith("KRW-")
               and m.get("market_warning") != "CAUTION"}
        stage_mark("1_markets", t, rec["stages"])
        rec["markets"] = len(krw)

        codes = ",".join(krw.keys())
        t = time.monotonic()
        st, raw, _, _ = api_get("/v1/ticker?markets=" + codes)
        tickers = json.loads(raw.decode()) if st == 200 else []
        stage_mark("2_ticker", t, rec["stages"])
        rec["tickers"] = len(tickers)

        con = sqlite3.connect(state / "upbit_1m.db")
        all_markets = sorted(krw.keys())
        req_plan, cnts = [], []
        for m in all_markets:
            cnt, gap = candle_count(con, m, now_utc)
            cnts.append(cnt)
            req_plan.append((m, "/v1/candles/minutes/1?market=%s&count=%d" % (m, cnt)))
        rec["count_hist"] = {c: cnts.count(c) for c in sorted(set(cnts))}

        t = time.monotonic()
        elapsed_fetch, rows = paced_batch(req_plan, rate=args.rate)
        stage_mark("3_candle_fetch", t, rec["stages"])
        ok = [k for k, v in rows.items() if v["status"] == 200]
        rec.update({
            "fetch_wall_s": round(elapsed_fetch, 2),
            "n_ok": len(ok),
            "n_429_final": sum(1 for v in rows.values() if v["status"] == 429),
            "n_other_err": sum(1 for v in rows.values() if v["status"] not in (200, 429)),
            "n_retried": sum(1 for v in rows.values() if v["tries"] > 1),
            "ms_median": round(statistics.median(v["ms"] for v in rows.values()), 0),
            "ms_p95": round(sorted(v["ms"] for v in rows.values())[int(len(rows) * 0.95)], 0),
            "bytes_total": sum(len(v["raw"]) for v in rows.values()),
        })

        # DB 저장(운영과 같은 방식: 시장별 executemany + commit)
        current_minute_utc = now_utc.replace(second=0, microsecond=0).strftime("%Y-%m-%dT%H:%M:%S")
        t = time.monotonic()
        bars_total, inserted = 0, 0
        for m in all_markets:
            v = rows.get(m)
            if not v or v["status"] != 200:
                continue
            try:
                candles = json.loads(v["raw"].decode())
            except Exception:
                continue
            rows_ins = []
            for c in candles:
                ts_u = c.get("candle_date_time_utc", "")
                if not ts_u or ts_u >= current_minute_utc:
                    continue
                rows_ins.append((m, ts_u, c["candle_date_time_kst"], float(c["opening_price"]),
                                 float(c["high_price"]), float(c["low_price"]), float(c["trade_price"]),
                                 float(c["candle_acc_trade_volume"]), float(c["candle_acc_trade_price"])))
            bars_total += len(rows_ins)
            if rows_ins:
                before = con.total_changes
                con.executemany(
                    "INSERT OR IGNORE INTO candles_1m (market, ts_utc, ts_kst, open, high, low, close, volume, trade_price)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", rows_ins)
                con.commit()
                inserted += con.total_changes - before
        stage_mark("4_db_write", t, rec["stages"])
        rec["bars_returned"] = bars_total
        rec["bars_new"] = inserted
        con.close()

        # 트래커 3종(운영과 같은 인자)
        for track, maxrt in (("UPBIT_S1", 2.5), ("UPBIT_GEN2", 2.5), ("UPBIT_GEN3", 2.5)):
            t = time.monotonic()
            pr = subprocess.run(
                [sys.executable, str(WS / "research/forward_tracker.py"), "--track", track,
                 "--state-dir", str(state), "--max-runtime", str(maxrt)],
                capture_output=True, text=True)
            stage_mark("5_tracker_%s" % track, t, rec["stages"])
            rec.setdefault("trackers", {})[track] = {"rc": pr.returncode,
                                                    "out": (pr.stdout or "").strip()[:200]}

        # 대시보드 export (운영 workspace를 읽되 출력은 임시 파일)
        t = time.monotonic()
        pr = subprocess.run([sys.executable, str(WS / "research/export_dashboard_json.py"),
                             "--out", str(BENCH / "status.json")], capture_output=True, text=True)
        stage_mark("6_dashboard_export", t, rec["stages"])
        rec["export_rc"] = pr.returncode
        rec["status_bytes"] = (BENCH / "status.json").stat().st_size if (BENCH / "status.json").exists() else 0

        # 대시보드 push: 실제 커밋을 만들지 않기 위해 Contents API GET(읽기)만 계측
        t = time.monotonic()
        # GitHub Contents GET (push가 하는 첫 호출과 같은 읽기)
        import urllib.request
        tok = (WS / "research/.dashboard_pat").read_text(encoding="utf-8").strip() if (WS / "research/.dashboard_pat").exists() else ""
        if tok:
            req = urllib.request.Request(
                "https://api.github.com/repos/mju1417-max/market-dashboard/contents/data/status.json?ref=main",
                headers={"Authorization": "Bearer " + tok, "Accept": "application/vnd.github+json",
                         "User-Agent": "MarketDashboardSync/1.0"})
            try:
                with urllib.request.urlopen(req, timeout=10) as r:
                    _ = r.read()
                rec["gh_contents_get"] = "ok"
            except Exception as e:
                rec["gh_contents_get"] = str(e)[:80]
        stage_mark("7_dashboard_push", t, rec["stages"])

        # 텔레그램: 실제 발송 금지 — dry-run 으로 본문 생성 비용만 계측
        t = time.monotonic()
        pr = subprocess.run([sys.executable, str(WS / "research/telegram_reporter.py"), "--market", "upbit",
                             "--state-dir", str(state), "--events-only", "--dry-run"],
                            capture_output=True, text=True)
        stage_mark("8_telegram_dryrun", t, rec["stages"])
        rec["telegram_rc"] = pr.returncode

        rec["total_s"] = round(time.monotonic() - total0, 2)
        rec["total_excl_push_s"] = round(rec["total_s"] - rec["stages"]["7_dashboard_push"], 2)
        print("  TOTAL %.2fs (push 제외 %.2fs)" % (rec["total_s"], rec["total_excl_push_s"]), flush=True)
        result["passes"].append(rec)
        time.sleep(2)

    result["finished_kst"] = datetime.now(KST).isoformat()
    (HERE / "bench_upbit.json").write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: v for k, v in result.items() if k != "passes"}, ensure_ascii=False))
    for r in result["passes"]:
        print(json.dumps(r, ensure_ascii=False))


if __name__ == "__main__":
    main()
