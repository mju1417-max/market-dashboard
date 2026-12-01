#!/usr/bin/env python3
"""업비트 300마켓 전수 수집 — 단일 커밋 파이프라인 통합 실측 (5차 검증).

운영 코드·DB·스케줄러는 절대 건드리지 않는다.
  · state 폴더 전체를 `research/.bench5_20261118/upbit_bench/state` 로 복사해 그 복사본에서만 실행.
    (/tmp 는 이 환경에서 128MB tmpfs 라 52MB DB + SQLite 임시 B-tree 가 들어가지 않는다.
     이전 회차에서 `database or disk is full` 이 실제로 났고, 같은 격리 목적을 workspace 하위
     전용 폴더로 옮겼다. SQLITE_TMPDIR 도 그 폴더로 지정한다.)
  · 시세·1분봉 요청은 7req/s 토큰버킷(초당 한도 9의 78%)으로만 낸다.
  · 텔레그램 실발송 금지(--dry-run), 대시보드 실커밋 금지(Contents API GET 만).
  · 저장은 **수집 전량을 모아 마지막에 commit 1회** (제안 A). 운영의 시장별 commit 과 비교한다.

실행:
  python3 bench_single_commit.py --passes 4                # 정상 회차 4회
  python3 bench_single_commit.py --scenario gap20          # 20분 중단 복구 1회
  python3 bench_single_commit.py --scenario rollback       # 트랜잭션 실패 롤백
  python3 bench_single_commit.py --scenario kill60         # 60초 강제 종료(쓰기 중)
"""
import argparse
import hashlib
import http.client
import json
import os
import shutil
import signal
import sqlite3
import statistics
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
HERE = Path(__file__).resolve().parent
BENCH = HERE / "upbit_bench"
STATE_SRC = WS / "scheduled-actions/📈-업비트-모의투자-분석/state"
RATE = 7.0
CANDLE_COUNT_MAX = 200      # 운영 check.sh 와 같은 값
CANDLE_COUNT_MIN = 5
FULL_REFETCH_GAP_MIN = 180
API_HOST = "api.upbit.com"
UA = "UpbitBench5/1.0 (isolated read-only test)"
_local = threading.local()


def conn():
    c = getattr(_local, "c", None)
    if c is None:
        c = http.client.HTTPSConnection(API_HOST, timeout=15)
        _local.c = c
    return c


def api_get(path, retry=1):
    """GET. 운영 check.sh 와 같은 정책(실패 시 1회 재시도) + 429/5xx 백오프."""
    last = None
    ms = 0.0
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
            time.sleep(0.3 * (attempt + 1))
    return last, b"", retry + 1, ms


def paced_batch(jobs, rate=RATE, workers=12):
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
    """운영 check.sh 의 candle_count() 와 동일."""
    row = con.execute("SELECT MAX(ts_utc) FROM candles_1m WHERE market = ?", (market,)).fetchone()
    last = row[0] if row else None
    if not last:
        return CANDLE_COUNT_MAX, None
    try:
        last_dt = datetime.strptime(str(last)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
    except ValueError:
        return CANDLE_COUNT_MAX, None
    elapsed = max(0.0, (now_utc - last_dt).total_seconds() / 60.0)
    if elapsed >= FULL_REFETCH_GAP_MIN:
        return CANDLE_COUNT_MAX, elapsed
    return int(min(CANDLE_COUNT_MAX, max(CANDLE_COUNT_MIN, elapsed + 3))), elapsed


_GAP = {"prev": None}
def mark(name, t0, out):
    now = time.monotonic()
    out[name] = round(now - t0, 2)
    gap = (now - _GAP["prev"]) if _GAP["prev"] else 0.0
    _GAP["prev"] = now
    print("  %-22s %6.2fs   [unmeasured gap %5.2fs]" % (name, out[name], gap), flush=True)


def fresh_copy():
    """state 복사본 생성(운영은 읽기만). 기존 복사본은 지운다."""
    if BENCH.exists():
        shutil.rmtree(BENCH)
    state = BENCH / "state"
    state.mkdir(parents=True)
    shutil.copy2(STATE_SRC / "upbit_1m.db", state / "upbit_1m.db")
    for f in STATE_SRC.glob("*.json"):
        shutil.copy2(f, state / f.name)
    (state / "pending_report.json").unlink(missing_ok=True)
    return state


def sim_gap(state, minutes):
    """'minutes 분이 지난 뒤의 회차'와 같은 신규봉량을 만들기 위해 복사본에서 최근 minutes 분을 지운다.

    실시간으로 5분 기다리는 대신 같은 조건을 만든다(운영 DB 아님, 복사본).
    """
    now = datetime.now(timezone.utc)
    cut = (now - timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%S")
    cur = now.strftime("%Y-%m-%dT%H:%M:%S")
    con = sqlite3.connect(state / "upbit_1m.db")
    n = con.execute("DELETE FROM candles_1m WHERE ts_utc >= ? AND ts_utc < ?", (cut, cur)).rowcount
    con.commit()
    con.close()
    return n, cut


def run_pass(state, pass_no, kill_at=None, kill_after_markets=None, refresh_cursor=True, debug=False):
    rec = {"pass": pass_no, "stages": {}}
    total0 = time.monotonic()
    _GAP["prev"] = total0
    now = datetime.now(KST)
    now_utc = datetime.now(timezone.utc)
    current_minute_utc = now_utc.replace(second=0, microsecond=0).strftime("%Y-%m-%dT%H:%M:%S")

    t = time.monotonic()
    st, raw, _, _ = api_get("/v1/market/all?isDetails=true")
    try:
        markets = json.loads(raw.decode())
    except Exception:
        markets = []
    krw = {m["market"]: m for m in markets
           if isinstance(m, dict) and str(m.get("market", "")).startswith("KRW-")
           and m.get("market_warning") != "CAUTION"}
    mark("1_markets", t, rec["stages"])
    rec["markets"] = len(krw)

    codes = ",".join(krw.keys())
    t = time.monotonic()
    st, raw, _, _ = api_get("/v1/ticker?markets=" + codes)
    tickers = json.loads(raw.decode()) if st == 200 else []
    mark("2_ticker", t, rec["stages"])
    rec["tickers"] = len(tickers)

    con = sqlite3.connect(state / "upbit_1m.db", timeout=30)
    all_markets = sorted(krw.keys())
    req_plan, cnts = [], []
    for m in all_markets:
        cnt, gap = candle_count(con, m, now_utc)
        cnts.append(cnt)
        req_plan.append((m, "/v1/candles/minutes/1?market=%s&count=%d" % (m, cnt)))
    rec["count_hist"] = {str(c): cnts.count(c) for c in sorted(set(cnts))}

    t = time.monotonic()
    elapsed_fetch, rows = paced_batch(req_plan, rate=RATE)
    mark("3_candle_fetch", t, rec["stages"])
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

    # ---- 4) DB 저장: 전량을 모아 commit 1회 (제안 A) -------------------------
    t = time.monotonic()
    bars_returned, bars_new, expected = 0, 0, {}
    committed_markets = 0
    con.execute("BEGIN IMMEDIATE")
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
        bars_returned += len(rows_ins)
        expected[m] = len(rows_ins)
        if rows_ins:
            before = con.total_changes
            con.executemany(
                "INSERT OR IGNORE INTO candles_1m (market, ts_utc, ts_kst, open, high, low, close, volume, trade_price)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", rows_ins)
            bars_new += con.total_changes - before
        # 운영과 같은 fetch_log upsert (시장별 COUNT/MIN/MAX 조회 포함)
        cur = con.execute("SELECT COUNT(*), MIN(ts_kst), MAX(ts_kst) FROM candles_1m WHERE market = ?",
                          (m,)).fetchone()
        con.execute(
            "INSERT INTO fetch_log (market, last_fetched_at, status, error_msg, candles_saved, earliest_kst, latest_kst)"
            " VALUES (?, ?, 'ok', NULL, ?, ?, ?)"
            " ON CONFLICT(market) DO UPDATE SET last_fetched_at=excluded.last_fetched_at, status='ok',"
            " error_msg=NULL, candles_saved=excluded.candles_saved, earliest_kst=excluded.earliest_kst,"
            " latest_kst=excluded.latest_kst",
            (m, now.isoformat(), cur[0], cur[1], cur[2]))
        committed_markets += 1
        if kill_at == "db_write" and kill_after_markets and committed_markets >= kill_after_markets:
            print("  !! SIGKILL at db_write after %d markets (commit 전)" % committed_markets, flush=True)
            con.close()
            os.kill(os.getpid(), signal.SIGKILL)
    rec["run_current_minute_utc"] = current_minute_utc
    rec["uncommitted_markets"] = committed_markets
    con.commit()
    mark("4_db_write_single_commit", t, rec["stages"])
    rec["bars_returned"] = bars_returned
    rec["bars_new"] = bars_new

    # ---- 커서: 커밋 이후에만 저장 -------------------------------------------
    cursor_path = state / "collector_cursor.json"
    cur_state = json.loads(cursor_path.read_text(encoding="utf-8")) if cursor_path.exists() else {}
    if refresh_cursor:
        cur_state.update({
            "next_idx": (cur_state.get("next_idx", 0) + len(all_markets)) % len(all_markets),
            "total_cycles": cur_state.get("total_cycles", 0) + 1,
            "last_batch_processed": len(all_markets),
            "last_batch_errors": rec["n_other_err"],
            "last_count_avg": round(sum(cnts) / float(len(cnts)), 1),
            "last_full_refetch": sum(1 for c in cnts if c == CANDLE_COUNT_MAX),
            "last_run_at": now.isoformat(),
        })
        tmp = cursor_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(cur_state, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, cursor_path)

    # ---- 커서 vs DB 행 일치 검증 --------------------------------------------
    mism = []
    for m in all_markets:
        v = rows.get(m)
        if not v or v["status"] != 200:
            continue
        db_max = con.execute("SELECT MAX(ts_utc) FROM candles_1m WHERE market = ?", (m,)).fetchone()[0]
        api_max = None
        try:
            for c in json.loads(v["raw"].decode()):
                tsu = c.get("candle_date_time_utc", "")
                if tsu and tsu < current_minute_utc and (api_max is None or tsu > api_max):
                    api_max = tsu
        except Exception:
            pass
        if db_max != api_max:
            mism.append({"market": m, "db_max": db_max, "api_max": api_max})
    rec["cursor_vs_db_mismatch"] = len(mism)
    rec["cursor_vs_db_samples"] = mism[:5]
    rec["cursor_after"] = {"next_idx": cur_state.get("next_idx"),
                           "total_cycles": cur_state.get("total_cycles")}
    con.close()

    # ---- 5) 트래커 3종 ------------------------------------------------------
    for track, maxrt in (("UPBIT_S1", 2.5), ("UPBIT_GEN2", 2.5), ("UPBIT_GEN3", 2.5)):
        t = time.monotonic()
        pr = subprocess.run(
            [sys.executable, str(WS / "research/forward_tracker.py"), "--track", track,
             "--state-dir", str(state), "--max-runtime", str(maxrt)],
            capture_output=True, text=True)
        mark("5_tracker_%s" % track, t, rec["stages"])
        rec.setdefault("trackers", {})[track] = {"rc": pr.returncode,
                                                "out": (pr.stdout or "").strip()[:160]}

    # ---- 6) 대시보드 export -------------------------------------------------
    t = time.monotonic()
    pr = subprocess.run([sys.executable, str(WS / "research/export_dashboard_json.py"),
                         "--out", str(BENCH / "status.json")], capture_output=True, text=True)
    mark("6_dashboard_export", t, rec["stages"])
    rec["export_rc"] = pr.returncode
    rec["status_bytes"] = (BENCH / "status.json").stat().st_size if (BENCH / "status.json").exists() else 0

    # ---- 7) 대시보드 push: GET 만(실커밋 없음) -------------------------------
    t = time.monotonic()
    import urllib.request
    tok_p = WS / "research/.dashboard_pat"
    tok = tok_p.read_text(encoding="utf-8").strip() if tok_p.exists() else ""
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
    mark("7_dashboard_push", t, rec["stages"])

    # ---- 8) 텔레그램 dry-run ------------------------------------------------
    t = time.monotonic()
    pr = subprocess.run([sys.executable, str(WS / "research/telegram_reporter.py"), "--market", "upbit",
                         "--state-dir", str(state), "--events-only", "--dry-run"],
                        capture_output=True, text=True)
    mark("8_telegram_dryrun", t, rec["stages"])
    rec["telegram_rc"] = pr.returncode

    print("  %-22s %6.2fs   [unmeasured gap %5.2fs]" % ("END", time.monotonic() - total0, time.monotonic() - _GAP["prev"]), flush=True)
    _GAP["prev"] = time.monotonic()
    rec["total_s"] = round(time.monotonic() - total0, 2)
    print("  TOTAL %.2fs" % rec["total_s"], flush=True)
    return rec


def code_hashes():
    out = {}
    for rel in ("scheduled-actions/📈-업비트-모의투자-분석/check.sh",
                "research/forward_tracker.py", "research/export_dashboard_json.py",
                "research/telegram_reporter.py"):
        p = WS / rel
        out[rel] = hashlib.sha256(p.read_bytes()).hexdigest() if p.exists() else None
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--passes", type=int, default=4)
    ap.add_argument("--scenario", choices=("normal", "gap20", "rollback", "kill60"), default="normal")
    ap.add_argument("--gap-min", type=float, default=5.0)
    args = ap.parse_args()

    os.environ["SQLITE_TMPDIR"] = str(BENCH)
    started = datetime.now(KST).isoformat()
    result = {"started_kst": started, "scenario": args.scenario, "rate": RATE,
              "code_hashes": code_hashes(), "passes": []}

    state = fresh_copy()
    result["db_copy_bytes"] = (state / "upbit_1m.db").stat().st_size
    print("state copy ->", state, flush=True)

    if args.scenario == "normal":
        for p in range(1, args.passes + 1):
            n, cut = sim_gap(state, args.gap_min)
            print("== pass %d (최근 %.0f분 봉 %d행 제거해 실제 5분 경과 회차와 같은 조건)"
                  % (p, args.gap_min, n), flush=True)
            print("== pass %d" % p, flush=True)
            result["passes"].append(run_pass(state, p))

    elif args.scenario == "gap20":
        n, cut = sim_gap(state, 20)
        print("20분 중단 시뮬레이션: 최근 20분 봉 %d행 제거 (cut=%s)" % (n, cut), flush=True)
        rec = run_pass(state, 1)
        # 복구 검증: 20분 창의 분당 봉이 시장별로 모두 들어왔는가
        con = sqlite3.connect(state / "upbit_1m.db")
        cur = datetime.strptime(rec["run_current_minute_utc"], "%Y-%m-%dT%H:%M:%S")
        want = [(cur - timedelta(minutes=k)).strftime("%Y-%m-%dT%H:%M:%S") for k in range(1, 21)]
        miss = {}
        for m, in con.execute("SELECT DISTINCT market FROM candles_1m"):
            have = {r[0] for r in con.execute(
                "SELECT ts_utc FROM candles_1m WHERE market = ? AND ts_utc >= ?", (m, want[-1]))}
            lost = [w for w in want if w not in have]
            if lost:
                miss[m] = len(lost)
        total_markets = con.execute("SELECT COUNT(DISTINCT market) FROM candles_1m").fetchone()[0]
        con.close()
        rec["recovery"] = {"window_min": len(want), "markets_total": total_markets,
                           "markets_with_gap_after_run": len(miss),
                           "gap_minutes_total": sum(miss.values()),
                           "gap_samples": dict(list(miss.items())[:5])}
        result["passes"].append(rec)

    elif args.scenario == "rollback":
        # ① 실패 주입: write 트랜잭션 중 예외 → 롤백 후 DB 불변 확인
        before = {}
        con = sqlite3.connect(state / "upbit_1m.db")
        b_cnt = con.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
        b_max = con.execute("SELECT MAX(ts_utc) FROM candles_1m").fetchone()[0]
        b_log = con.execute("SELECT COUNT(*) FROM fetch_log").fetchone()[0]
        con.close()
        con = sqlite3.connect(state / "upbit_1m.db", timeout=30)
        t0 = time.monotonic()
        err = None
        try:
            con.execute("BEGIN IMMEDIATE")
            for m, in list(con.execute("SELECT DISTINCT market FROM candles_1m"))[:50]:
                con.execute(
                    "INSERT OR IGNORE INTO candles_1m VALUES (?,?,?,?,?,?,?,?,?)",
                    (m, "2026-11-18T00:00:00", "2026-11-18T09:00:00", 1, 1, 1, 1, 1, 1))
            raise RuntimeError("injected failure before commit")
        except Exception as exc:
            err = str(exc)[:80]
            con.rollback()
        con.close()
        con = sqlite3.connect(state / "upbit_1m.db")
        a_cnt = con.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
        a_max = con.execute("SELECT MAX(ts_utc) FROM candles_1m").fetchone()[0]
        a_log = con.execute("SELECT COUNT(*) FROM fetch_log").fetchone()[0]
        con.close()
        result["passes"].append({
            "scenario": "rollback", "error": err, "elapsed_s": round(time.monotonic() - t0, 3),
            "rows_before": b_cnt, "rows_after": a_cnt, "max_before": b_max, "max_after": a_max,
            "fetch_log_before": b_log, "fetch_log_after": a_log,
            "unchanged": (b_cnt == a_cnt and b_max == a_max and b_log == a_log)})

    elif args.scenario == "kill60":
        # 60초 강제 종료: 수집은 정상, 쓰기 150마켓 지점에서 SIGKILL(커밋 전)
        n, cut = sim_gap(state, 30)
        cursor_before = json.loads((state / "collector_cursor.json").read_text(encoding="utf-8"))
        con = sqlite3.connect(state / "upbit_1m.db")
        b_cnt = con.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
        b_max = con.execute("SELECT MAX(ts_utc) FROM candles_1m").fetchone()[0]
        con.close()
        env = dict(os.environ, SQLITE_TMPDIR=str(BENCH))
        t0 = time.monotonic()
        pr = subprocess.run([sys.executable, str(Path(__file__).resolve()), "--scenario", "kill_inner"],
                            capture_output=True, text=True, env=env)
        wall = time.monotonic() - t0
        con = sqlite3.connect(state / "upbit_1m.db")
        a_cnt = con.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
        a_max = con.execute("SELECT MAX(ts_utc) FROM candles_1m").fetchone()[0]
        con.close()
        cursor_after = json.loads((state / "collector_cursor.json").read_text(encoding="utf-8"))
        result["passes"].append({
            "scenario": "kill60", "rc": pr.returncode, "wall_s": round(wall, 2),
            "rows_before": b_cnt, "rows_after": a_cnt, "max_before": b_max, "max_after": a_max,
            "db_unchanged": (b_cnt == a_cnt and b_max == a_max),
            "cursor_next_idx_before": cursor_before.get("next_idx"),
            "cursor_next_idx_after": cursor_after.get("next_idx"),
            "cursor_unchanged": cursor_before.get("next_idx") == cursor_after.get("next_idx"),
            "note": "SIGKILL 은 커밋 전이므로 SQLite 가 롤백하고 커서도 저장 전 상태로 남아야 한다",
        })
        # 이어서 정상 1회 → 누락 분이 모두 채워지는지
        rec = run_pass(state, 2)
        con = sqlite3.connect(state / "upbit_1m.db")
        cur = datetime.strptime(rec["run_current_minute_utc"], "%Y-%m-%dT%H:%M:%S")
        want = [(cur - timedelta(minutes=k)).strftime("%Y-%m-%dT%H:%M:%S") for k in range(1, 31)]
        miss = {}
        for m, in con.execute("SELECT DISTINCT market FROM candles_1m"):
            have = {r[0] for r in con.execute(
                "SELECT ts_utc FROM candles_1m WHERE market = ? AND ts_utc >= ?", (m, want[-1]))}
            lost = [w for w in want if w not in have]
            if lost:
                miss[m] = len(lost)
        con.close()
        rec["recovery_after_kill"] = {"window_min": len(want),
                                      "markets_with_gap_after_next_run": len(miss),
                                      "gap_minutes_total": sum(miss.values()),
                                      "gap_samples": dict(list(miss.items())[:5])}
        result["passes"].append(rec)

    result["finished_kst"] = datetime.now(KST).isoformat()
    out = HERE / ("bench_%s.json" % args.scenario)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: v for k, v in result.items() if k != "passes"}, ensure_ascii=False))
    for r in result["passes"]:
        print(json.dumps(r, ensure_ascii=False))


if __name__ == "__main__":
    if "--scenario" in sys.argv and sys.argv[sys.argv.index("--scenario") + 1] == "kill_inner":
        # kill60 이 띄우는 내부 실행: 같은 복사본에서 쓰기 도중 SIGKILL
        state = BENCH / "state"
        run_pass(state, 0, kill_at="db_write", kill_after_markets=150)
        sys.exit(0)
    main()
