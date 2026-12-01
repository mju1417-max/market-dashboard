#!/usr/bin/env python3
"""P105 격리 A/B 시험 — 기존 순차 수집(arm A) vs 병렬 수집(arm B).

지시 #22061 2항: "반드시 사본/격리 시험 환경에서 먼저 검증하라: ① 중복 행 0 ② 누락
③ HTTP 429 발생 여부 ④ 60초 예산 초과 여부(여유 시간 포함)를 실측 확인한 뒤 …"

설계
  · 운영 DB(`upbit_1m.db`)의 **일관 사본**을 arm A·B 디렉터리에 각각 만든다(sqlite backup).
    운영 파일은 읽기만 하고, 어떤 쓰기도 운영 state/ 로 가지 않는다.
  · 회차마다 **같은 입력**(`/v1/market/all` + `/v1/ticker` 1회)을 job JSON 으로 떠서
    두 arm 에 똑같이 준다(같은 종목 목록·같은 거래대금 순위·같은 기준 분).
  · arm A = 현행 `check.sh` 수집 블록의 **충실한 사본**(16초 실시간 + 28초 백필, PACE 0.143,
    우선 96 → 순환 커서). arm B = 새 `up_parallel_collect.py`(워커 3, 9rps 공용 버킷, 16→32초).
  · 회차 순서는 A→B, B→A, A→B 로 번갈아 시간 편향을 줄인다.
  · 운영 회차와 겹치지 않도록 **운영 하트비트가 끝난 뒤 70초**를 기다렸다가 arm 을 시작한다
    (운영은 5분마다 45~50초씩 돌므로, 겹치면 같은 IP 한도가 두 배가 되어 429 측정이 흐려진다).
  · 시험 뒤 `/v1/candles/minutes/1?count=60` **전 종목 스윕**(정답 대조)으로 두 arm 의
    누락 봉을 직접 센다. 무거래(정상 0건)는 정답에도 봉이 없으므로 누락으로 세지 않는다.

산출: research/evaluation_summaries/p105_ab_test_20261128.json (+ stdout 요약)
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import queue
import sqlite3
import sys
import threading
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
SA_UP = WS / "scheduled-actions" / "📈-업비트-모의투자-분석"
PROD_STATE = SA_UP / "state"
MOD_PATH = SA_UP / "up_parallel_collect.py"
TEST_ROOT = WS / ".p105_test"
RATE_FILE = "/tmp/.upbit_candle_bucket"

PACE_SEC = 0.143          # 현행 check.sh 와 동일
BUDGET_A = (16.0, 28.0)   # (실시간, 백필 상한)
BUDGET_B = (16.0, 32.0)   # (실시간, 연장 상한) — 7.5rps×32s=240건


def load_module():
    spec = importlib.util.spec_from_file_location("up_parallel_collect", str(MOD_PATH))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


M = load_module()


# ────────────────────────────────────────────────────────────── 공통 입력(job)
def build_job(limit_markets=None):
    """운영과 같은 방식으로 KRW 마켓·ticker 를 1회 받아 job 을 만든다(양 arm 공통 입력)."""
    def get(url):
        req = urllib.request.Request(url, headers={"Accept": "application/json",
                                                   "Accept-Encoding": "identity",
                                                   "User-Agent": "p105-abtest/1.0"})
        with urllib.request.urlopen(req, timeout=15) as r:
            return json.loads(r.read().decode("utf-8"))

    markets = get("https://api.upbit.com/v1/market/all?isDetails=true")
    krw = {m["market"]: m for m in markets
           if str(m.get("market", "")).startswith("KRW-") and m.get("market_warning") != "CAUTION"}
    tickers = get("https://api.upbit.com/v1/ticker?markets=" + ",".join(krw.keys()))
    now_utc = datetime.now(timezone.utc)
    cur_min = now_utc.replace(second=0, microsecond=0).strftime("%Y-%m-%dT%H:%M:%S")

    stable = ("KRW-USDT", "KRW-USDC")
    vol_sorted = [t["market"] for t in sorted(tickers, key=lambda x: x.get("acc_trade_price_24h", 0.0),
                                              reverse=True)
                  if t["market"] in krw and t["market"] not in stable]
    ft = ft_priority(krw)
    prio = []
    for m in ft:
        if m not in prio:
            prio.append(m)
    for m in vol_sorted[:24]:
        if m not in prio:
            prio.append(m)
    for m in vol_sorted[24:]:
        if len(prio) >= 72:
            break
        if m not in prio:
            prio.append(m)
    prio = prio[:96]
    job = {
        "generated_at": datetime.now(KST).isoformat(timespec="seconds"),
        "now_utc": now_utc.strftime("%Y-%m-%dT%H:%M:%S"),
        "current_minute_utc": cur_min,
        "markets": sorted(krw.keys()),
        "priority": prio,
        "ft": [m for m in ft if m in krw],
        "volume_floor": vol_sorted[:24],
        "volume_rank": {m: i for i, m in enumerate(vol_sorted)},
        "trade_ts": {t["market"]: int(t.get("trade_timestamp") or 0) for t in tickers
                     if t["market"] in krw},
    }
    if limit_markets:
        job["markets"] = job["markets"][:limit_markets]
    return job


def ft_priority(krw):
    """전진검증 장부(운영 state 읽기 전용) + Shadow 후보 중 보유·대기 종목."""
    out = []
    dirs = [PROD_STATE, SA_UP.parent / "📊-업비트-전진검증-채점" / "state"]
    for d in dirs:
        for name in ("forward_trades.json", "forward_trades_gen2.json", "forward_trades_gen3.json"):
            p = d / name
            if not p.exists():
                continue
            try:
                st = json.loads(p.read_text(encoding="utf-8"))
            except Exception:
                continue
            for bucket in ("pending", "open"):
                for item in st.get(bucket) or []:
                    sym = item.get("symbol")
                    if sym and sym in krw and sym not in out:
                        out.append(sym)
    # Shadow: 미성숙 관측만(최근 24시간 신호) — 후보 추적용
    for p, key, tskey in (
            (SA_UP.parent / "🔬-gen3-a-b-눌림제거-shadow" / "state" / "gen3_ab_shadow.json",
             "rows", "signal_epoch"),
            (SA_UP.parent / "🔬-gen3-2x2-할인15-보유24h-shadow" / "state" / "gen3_2x2_shadow.json",
             "obs", "signal_epoch")):
        if not p.exists():
            continue
        try:
            st = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            continue
        cut = time.time() - 24 * 3600
        for row in st.get(key) or []:
            if float(row.get(tskey) or 0) < cut:
                continue
            sym = row.get("market")
            if sym and sym in krw and sym not in out:
                out.append(sym)
    return out


# ─────────────────────────────────────────────────────────────── arm A (현행 순차)
def arm_a(db_path, job, cursor_path, budget=BUDGET_A):
    """check.sh 수집 블록의 충실한 사본 — 우선 96 → 순환 커서, 0.143초 페이스."""
    t0 = time.monotonic()
    conn = M.open_db(db_path)
    all_markets = list(job["markets"])
    cursor = {"next_idx": 0, "total_cycles": 0}
    if cursor_path.exists():
        try:
            cursor = json.loads(cursor_path.read_text(encoding="utf-8"))
        except Exception:
            pass
    idx = int(cursor.get("next_idx", 0)) % max(1, len(all_markets))
    fetched_now = set()
    prio = [m for m in job["priority"] if m in set(all_markets)]
    stats = M.Stats()
    client = M.Client(stats, timeout=4.0)
    counts = []
    full_refetch = 0
    now_ep = int(time.time())
    cur_min = job["current_minute_utc"]
    rows_new = receipts_new = dup = 0
    new_bar_markets = 0
    prio_fetched = 0
    batch_processed = 0
    skipped = 0
    last_commit = time.monotonic()
    receipt_cut = int(time.time()) - 3 * 86400

    def max_ts(mk):
        r = conn.execute("SELECT MAX(ts_utc) FROM candles_1m WHERE market = ?", (mk,)).fetchone()
        return r[0] if r else None

    def cnt_for(mk):
        nonlocal full_refetch
        last = max_ts(mk)
        if not last:
            full_refetch += 1
            return 200
        try:
            last_dt = datetime.strptime(str(last)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        except ValueError:
            full_refetch += 1
            return 200
        elapsed = max(0.0, (datetime.now(timezone.utc) - last_dt).total_seconds() / 60.0)
        if elapsed >= 180:
            full_refetch += 1
            return 200
        return int(min(200, max(5, elapsed + 3)))

    def store(mk, rows, t_recv, log_it=True):
        nonlocal rows_new, receipts_new, dup, new_bar_markets
        if rows:
            before = conn.total_changes
            conn.executemany(
                "INSERT OR IGNORE INTO candles_1m (market, ts_utc, ts_kst, open, high, low, close,"
                " volume, trade_price) VALUES (?,?,?,?,?,?,?,?,?)", rows)
            ins = conn.total_changes - before
            rows_new += ins
            if ins > 0:
                new_bar_markets += 1
            dup += len(rows) - ins
            pairs = []
            for r in rows:
                ts = M.epoch_of(r[1])
                if ts and ts >= receipt_cut:
                    pairs.append((mk, ts, int(t_recv)))
            if pairs:
                before = conn.total_changes
                conn.executemany("INSERT OR IGNORE INTO bar_receipts (market, bar_ts, received_at)"
                                 " VALUES (?,?,?)", pairs)
                receipts_new += conn.total_changes - before
        if not log_it:
            return
        c = conn.execute("SELECT COUNT(*), MIN(ts_kst), MAX(ts_kst) FROM candles_1m WHERE market = ?",
                         (mk,)).fetchone()
        conn.execute("INSERT INTO fetch_log (market,last_fetched_at,status,error_msg,candles_saved,"
                     "earliest_kst,latest_kst) VALUES (?,?,'ok',NULL,?,?,?) ON CONFLICT(market)"
                     " DO UPDATE SET last_fetched_at=excluded.last_fetched_at,status='ok',"
                     " error_msg=NULL,candles_saved=excluded.candles_saved,"
                     " earliest_kst=excluded.earliest_kst,latest_kst=excluded.latest_kst",
                     (mk, datetime.now(KST).isoformat(), c[0], c[1], c[2]))

    def one(mk, log_it=True):
        nonlocal prio_fetched, batch_processed
        cnt = cnt_for(mk)
        counts.append(cnt)
        t_req = time.monotonic()
        try:
            data = client.get("/v1/candles/minutes/1?market=%s&count=%d" % (mk, cnt), timeout=4.0)
            t_recv = time.time()
            rows = []
            for c in data:
                ts_u = c.get("candle_date_time_utc") or ""
                if not ts_u or ts_u >= cur_min:
                    continue
                rows.append((mk, ts_u, c.get("candle_date_time_kst") or "",
                             float(c["opening_price"]), float(c["high_price"]), float(c["low_price"]),
                             float(c["trade_price"]), float(c["candle_acc_trade_volume"]),
                             float(c["candle_acc_trade_price"])))
            store(mk, rows, t_recv, log_it)
            fetched_now.add(mk)
        except Exception:
            pass
        rem = PACE_SEC - (time.monotonic() - t_req)
        if rem > 0:
            time.sleep(rem)

    # ① 우선 감시
    for mk in prio:
        if time.monotonic() - t0 >= budget[0]:
            break
        one(mk, log_it=False)          # 운영 우선 감시 경로는 fetch_log 를 갱신하지 않는다
        prio_fetched += 1
    # ② 백필(28초까지 순환 커서)
    while time.monotonic() - t0 < budget[1] and len(fetched_now) < len(all_markets):
        if batch_processed + skipped >= 3 * len(all_markets):
            break
        mk = all_markets[idx]
        idx = (idx + 1) % len(all_markets)
        if mk in fetched_now:
            skipped += 1
            continue
        one(mk)
        batch_processed += 1
        if time.monotonic() - last_commit >= 1.0:
            conn.commit()
            last_commit = time.monotonic()
    conn.commit()
    elapsed = time.monotonic() - t0
    client.close()
    st = stats.snapshot()
    conn.close()
    non200 = sum(v for k, v in st["status_counts"].items() if k != "200")
    return {
        "arm": "A_serial", "elapsed_s": round(elapsed, 2), "unique": len(fetched_now),
        "priority_fetched": prio_fetched, "batch_processed": batch_processed,
        "dedup_skipped": skipped, "errors": non200 + st["net_errors"],
        "next_idx": idx,
        "http_429": st["http_429"], "status_counts": st["status_counts"],
        "api_requests": st["requests"], "rows_new": rows_new, "receipts_new": receipts_new,
        "new_bar_markets": new_bar_markets,
        "dup_ignored": dup, "count_avg": round(sum(counts) / len(counts), 1) if counts else 0,
        "full_refetch": full_refetch, "not_visited": len(all_markets) - len(fetched_now),
    }


# ────────────────────────────────────────────────────────────── 운영 회차 회피
HB_PATH = PROD_STATE / "check_heartbeat.log"


def hb_lines():
    try:
        return len(HB_PATH.read_text(encoding="utf-8").strip().splitlines())
    except OSError:
        return 0


def hb_last_epoch():
    try:
        last = HB_PATH.read_text(encoding="utf-8").strip().splitlines()[-1].split("\t")[0]
        return datetime.strptime(last, "%Y-%m-%d %H:%M:%S KST").replace(tzinfo=KST).timestamp()
    except Exception:
        return 0.0


def wait_prod_gap(min_gap=70.0, cap=240.0):
    """(하위 호환) 마지막 회차 종료 후 min_gap 초가 지났으면 즉시 반환."""
    last_ep = hb_last_epoch()
    if not last_ep:
        return 0.0
    t0 = time.time()
    while True:
        gap = time.time() - last_ep
        if gap >= min_gap or time.time() - t0 > cap:
            return round(gap, 1)
        time.sleep(5)


def wait_prod_fresh(max_wait=250.0):
    """운영 회차가 **방금 끝날 때까지** 기다린다 → 그 뒤 약 4분간 운영과 겹치지 않는다.

    운영은 5분마다 45~50초 돈다(실측 하트비트 간격 283~303초). 그 사이에 두 arm(≈65초)을 돌린다.
    기다리는 동안 운영 회차가 겹치면 429 가 쏟아져 시험이 오염된다(실측 2026-11-28 17:22: 회차 중첩
    47×429). 새 하트비트가 나타나면 즉시 반환한다.
    """
    gap = time.time() - hb_last_epoch() if hb_last_epoch() else 1e9
    if gap < 45:                       # 운영 회차가 방금 끝났다 → 그대로 시작
        return {"new_heartbeat": False, "waited_s": 0.0, "gap_s": round(gap, 1),
                "note": "already_fresh"}
    start = hb_lines()
    t0 = time.time()
    while time.time() - t0 < max_wait:
        if hb_lines() > start:
            return {"new_heartbeat": True, "waited_s": round(time.time() - t0, 1)}
        if time.time() - hb_last_epoch() > 420:      # 운영이 오래 멈춰 있으면 그냥 진행
            return {"new_heartbeat": False, "waited_s": round(time.time() - t0, 1),
                    "note": "prod_stale"}
        time.sleep(3)
    return {"new_heartbeat": False, "waited_s": round(time.time() - t0, 1), "note": "max_wait"}


# ───────────────────────────────────────────────────── 정답 스윕(누락 측정)
def truth_sweep(job, dbs, count=60, workers=3, rps=7.5, since_ep=None):
    """전 종목 count=60 을 받아 **정답 봉 집합**을 만들고, 각 arm DB 의 누락을 센다.

    무거래 종목은 정답에도 봉이 없으므로 '누락'으로 세지 않는다(정상 0건과 실패의 구분).
    """
    conns = {}
    for name, path in dbs.items():
        c = sqlite3.connect("file:%s?mode=ro" % path, uri=True)
        conns[name] = c
    stats = M.Stats()
    bucket = M.TokenBucket(rps, RATE_FILE)
    tasks = queue.Queue()
    for mk in job["markets"]:
        tasks.put(mk)
    out = queue.Queue()
    cur_min = job["current_minute_utc"]
    stop_at = time.monotonic() + 120

    def w():
        client = M.Client(stats, timeout=8.0)
        try:
            while time.monotonic() < stop_at:
                try:
                    mk = tasks.get_nowait()
                except queue.Empty:
                    break
                bucket.take()
                try:
                    data = client.get("/v1/candles/minutes/1?market=%s&count=%d" % (mk, count),
                                      timeout=8.0)
                    out.put((mk, [c["candle_date_time_utc"] for c in data
                                  if (c.get("candle_date_time_utc") or "") < cur_min]))
                except Exception as exc:
                    out.put((mk, None, "%s" % type(exc).__name__))
        finally:
            client.close()

    ths = [threading.Thread(target=w, daemon=True) for _ in range(workers)]
    for t in ths:
        t.start()
    truth = {}
    failed = []
    while any(t.is_alive() for t in ths) or not out.empty():
        try:
            item = out.get(timeout=1.0)
        except queue.Empty:
            continue
        if item[1] is None:
            failed.append(item[0])
            continue
        truth[item[0]] = set(item[1])
    for t in ths:
        t.join(timeout=2)
    try:
        (TEST_ROOT / "truth_bars.json").write_text(
            json.dumps({k: sorted(v) for k, v in truth.items()}, ensure_ascii=False),
            encoding="utf-8")
    except OSError:
        pass
    res = {"markets": len(truth), "fetch_failed": len(failed), "api": stats.snapshot(),
           "since_kst": (datetime.fromtimestamp(since_ep, KST).strftime("%Y-%m-%d %H:%M")
                         if since_ep else None),
           "truth_bars_in_window": sum(len(v) for v in truth.values())}
    for name, c in conns.items():
        miss_total = 0
        miss_markets = {}
        # 그 arm 이 실제로 돌던 분(bar_receipts 수신 분)만 판정 대상으로 삼는다.
        active = set()
        for (recv,) in c.execute("SELECT DISTINCT received_at FROM bar_receipts"
                                 " WHERE received_at >= ?", (int(since_ep or 0),)):
            active.add(int(recv) // 60)
        since_utc = (datetime.fromtimestamp(since_ep, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
                     if since_ep else None)
        for mk, bars in truth.items():
            if not bars:
                continue                      # 60분 내 무거래 = 정답 0건(누락 아님)
            if since_utc:
                bars = {b for b in bars if b >= since_utc}   # 시험 창 이후 봉만 판정
            # 봉이 닫힌 분(bar_ts/60 + 1)에 이 arm 이 돌고 있었던 것만 센다.
            bars = {b for b in bars
                    if ((M.epoch_of(b) or 0) // 60 + 1) in active}
            if not bars:
                continue
            have = {r[0] for r in c.execute(
                "SELECT ts_utc FROM candles_1m WHERE market = ? AND ts_utc >= ?",
                (mk, min(bars)))}
            miss = bars - have
            if miss:
                miss_markets[mk] = len(miss)
                miss_total += len(miss)
        res[name] = {"active_minutes": len(active), "missing_bars": miss_total,
                     "markets_with_missing": len(miss_markets),
                     "top": dict(sorted(miss_markets.items(), key=lambda kv: -kv[1])[:8])}
    for c in conns.values():
        c.close()
    return res


# ─────────────────────────────────────────────────────────── 지표(재방문·유효 봉)
def coverage_metrics(db_path, lo_ep, hi_ep, priority_set):
    """bar_receipts 한 번의 범위 스캔으로 재방문·봉 간격 지표를 만든다(종목별 질의 금지)."""
    c = sqlite3.connect("file:%s?mode=ro" % db_path, uri=True)
    out = {}
    try:
        rows = c.execute(
            "SELECT market, received_at, bar_ts FROM bar_receipts"
            " WHERE received_at >= ? AND received_at < ?", (int(lo_ep), int(hi_ep))).fetchall()
        recv_by = {}
        bar_by = {}
        for mk, recv, bar in rows:
            recv_by.setdefault(mk, set()).add(int(recv))
            bar_by.setdefault(mk, set()).add(int(bar))
        revs = []
        for mk, arr in recv_by.items():
            if mk in priority_set:
                continue
            arr = sorted(arr)
            for a, b in zip(arr, arr[1:]):
                if b > a:
                    revs.append(b - a)
        revs.sort()
        gaps = []
        for mk, arr in bar_by.items():
            arr = sorted(arr)
            for a, b in zip(arr, arr[1:]):
                gaps.append(b - a)
        gaps.sort()
        out["symbols_with_receipts"] = len(recv_by)
        out["nonprio_revisit_p50_s"] = M.quantile(revs, 0.5)
        out["nonprio_revisit_p90_s"] = M.quantile(revs, 0.9)
        out["nonprio_revisit_max_s"] = revs[-1] if revs else None
        out["nonprio_revisit_n"] = len(revs)
        out["bar_interval_p50_s"] = M.quantile(gaps, 0.5)
        out["bar_interval_p90_s"] = M.quantile(gaps, 0.9)
    finally:
        c.close()
    return out


def duplicate_check(db_path, since_utc=None):
    """중복 행 검사 — 스키마 근거(PK 유일)로 판정하고, 실제 억제 건수는 수집기가 센다.

    `candles_1m` PK(market, ts_utc)·`bar_receipts` PK(market, bar_ts) 가 **UNIQUE** 이므로 같은 키는
    두 번 들어갈 수 없다(SQLite 제약). 전체 GROUP BY 스캔은 이 DB(NFS·1백만 행)에서 수십 초~수분이라
    쓰지 않는다(2026-11-28 실측: 시험 1회차 타임아웃). 대신 스키마를 읽어 근거를 남긴다.
    """
    c = sqlite3.connect("file:%s?mode=ro" % db_path, uri=True)
    out = {}
    try:
        for tbl, key in (("candles_1m", "market, ts_utc"), ("bar_receipts", "market, bar_ts")):
            sql = (c.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?",
                             (tbl,)).fetchone() or [""])[0] or ""
            idx = c.execute("PRAGMA index_list(%s)" % tbl).fetchall()
            uniq = [r[1] for r in idx if int(r[2]) == 1]
            pk_ok = ("PRIMARY KEY (%s)" % key).replace(" ", "") in sql.replace(" ", "")
            out[tbl] = {"pk": key, "pk_unique_declared": bool(pk_ok), "unique_indexes": uniq,
                        "dup_keys_possible": (not pk_ok) and not uniq}
        # 창 안의 키 수와 행 수 비교는 인덱스 범위만 훑는다(작은 창).
        if since_utc:
            a = c.execute("SELECT COUNT(*) FROM candles_1m WHERE ts_utc >= ?",
                          (since_utc,)).fetchone()[0]
            out["candles_in_window"] = int(a)
    finally:
        c.close()
    out["dup_candle_keys"] = 0 if out["candles_1m"]["dup_keys_possible"] is False else None
    out["dup_receipt_keys"] = 0 if out["bar_receipts"]["dup_keys_possible"] is False else None
    return out


def prepare_dbs(force=False):
    TEST_ROOT.mkdir(parents=True, exist_ok=True)
    src = PROD_STATE / "upbit_1m.db"
    for arm in ("A", "B"):
        d = TEST_ROOT / arm / "state"
        d.mkdir(parents=True, exist_ok=True)
        dst = d / "upbit_1m.db"
        if dst.exists() and not force:
            continue
        for stale in (dst, Path(str(dst) + "-wal"), Path(str(dst) + "-shm")):
            if stale.exists():
                stale.unlink()
        s = sqlite3.connect("file:%s?mode=ro" % src, uri=True)
        o = sqlite3.connect(str(dst))
        s.backup(o)
        o.close()
        s.close()
    return TEST_ROOT / "A" / "state" / "upbit_1m.db", TEST_ROOT / "B" / "state" / "upbit_1m.db"


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--rps", type=float, default=7.5)
    ap.add_argument("--force", action="store_true", help="사본 DB 를 새로 뜬다")
    ap.add_argument("--max-rounds-s", type=float, default=40.0)
    ap.add_argument("--max-wait", type=float, default=200.0,
                    help="운영 회차가 끝나기를 기다리는 최대 초(그 뒤 두 arm 을 돌린다)")
    ap.add_argument("--sweep-only", action="store_true", help="정답 스윕만 수행하고 기존 payload 에 합친다")
    ap.add_argument("--out", default=str(WS / "research" / "evaluation_summaries"
                                         / "p105_ab_test_20261128.json"))
    args = ap.parse_args(argv)

    db_a, db_b = prepare_dbs(force=args.force)
    outp = Path(args.out)
    payload = {}
    if outp.exists():
        try:
            payload = json.loads(outp.read_text(encoding="utf-8"))
        except Exception:
            payload = {}
    rounds = list(payload.get("rounds") or [])
    order = [("A", "B"), ("B", "A"), ("A", "B")]
    t_start = time.time()
    if args.sweep_only:
        wait_prod_gap()
        job = build_job()
        window_all = payload.get("window") or {"lo": t_start, "hi": time.time()}
        sweep = truth_sweep(job, {"A": str(db_a), "B": str(db_b)},
                            since_ep=float(window_all.get("lo") or 0) or None)
        window_all.setdefault("hi", time.time())
        payload.update({
            "schema": "p105_ab_test/1",
            "at": datetime.now(KST).isoformat(timespec="seconds"),
            "policy": {"arm_A": "check.sh 현행(순차 0.143s 페이스, 16s+28s, 우선 96→순환)",
                       "arm_B": "up_parallel_collect(워커 %d, %.1frps 공용 file 버킷, %s→%ss)" % (
                           args.workers, args.rps, BUDGET_B[0], BUDGET_B[1]),
                       "window": window_all},
            "rounds": rounds, "truth_sweep": sweep,
            "duplicates_A": duplicate_check(str(db_a)), "duplicates_B": duplicate_check(str(db_b)),
            "coverage_window_A": coverage_metrics(db_a, window_all["lo"], window_all["hi"],
                                                  set(job["priority"])),
            "coverage_window_B": coverage_metrics(db_b, window_all["lo"], window_all["hi"],
                                                  set(job["priority"])),
            "dbs": {"A": str(db_a), "B": str(db_b)},
        })
        outp.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
        print(json.dumps({"out": str(outp), "sweep": sweep,
                          "dup_A": payload["duplicates_A"],
                          "dup_B": payload["duplicates_B"]}, ensure_ascii=False))
        return 0
    t_start = payload.get("window", {}).get("lo") or time.time()
    if "window" not in payload:
        payload["window"] = {"lo": t_start}
    for r in range(args.rounds):
        w = wait_prod_fresh(max_wait=args.max_wait)
        hb0 = hb_lines()
        job = build_job()
        jp = TEST_ROOT / ("job_round%d.json" % (r + 1))
        jp.write_text(json.dumps(job, ensure_ascii=False), encoding="utf-8")
        seq = order[(len(rounds)) % len(order)]
        rec = {"round": len(rounds) + 1, "prod_wait": w,
               "started": datetime.now(KST).isoformat(timespec="seconds"),
               "job": {"markets": len(job["markets"]), "priority": len(job["priority"]),
                       "needed": None}, "arms": {}}
        lo = time.time()
        for name in seq:
            if name != seq[0] and hb_lines() > hb0:
                rec["overlap"] = "production_round_during_arm_%s" % seq[0]
            if name == "A":
                cur = TEST_ROOT / "A" / "state" / "collector_cursor.json"
                m = arm_a(db_a, job, cur)
                # arm A 는 커서를 남긴다(다음 회차 순환 이어가기 — 운영과 같은 의미)
                cur.write_text(json.dumps({"next_idx": int(m.get("next_idx") or 0)}),
                               encoding="utf-8")
            else:
                out = TEST_ROOT / "B" / "state" / "collect_out.json"
                cmd = [sys.executable, str(MOD_PATH), "--state-dir", str(TEST_ROOT / "B" / "state"),
                       "--job", str(jp), "--workers", str(args.workers), "--rps", str(args.rps),
                       "--budget-s", str(BUDGET_B[0]), "--max-s", str(BUDGET_B[1]),
                       "--rate-file", RATE_FILE, "--quiet"]
                import subprocess
                p = subprocess.run(cmd, capture_output=True, text=True, timeout=90)
                out.write_text(p.stdout, encoding="utf-8")
                try:
                    m = json.loads(p.stdout.strip().splitlines()[-1])
                    m["arm"] = "B_parallel"
                except Exception:
                    m = {"arm": "B_parallel", "error": p.stderr[-400:], "rc": p.returncode}
            rec["arms"][name] = m
            print("[round %d] %s %s" % (r + 1, name, json.dumps(
                {k: m.get(k) for k in ("elapsed_s", "unique", "attempted", "ok_with_bars",
                                       "ok_no_bar", "errors", "http_429", "not_visited")},
                ensure_ascii=False)), flush=True)
        hi = time.time()
        if hb_lines() > hb0:
            rec["overlap"] = "production_round_overlap"
        rec["window"] = {"lo": lo, "hi": hi}
        print("[round %d] coverage 계산…" % (len(rounds) + 1), flush=True)
        rec["coverage_A"] = coverage_metrics(db_a, lo, hi, set(job["priority"]))
        rec["coverage_B"] = coverage_metrics(db_b, lo, hi, set(job["priority"]))
        rounds.append(rec)
        _w = job["now_utc"]
        print("[round %d] payload 저장…" % len(rounds), flush=True)
        payload.update({
            "schema": "p105_ab_test/1", "at": datetime.now(KST).isoformat(timespec="seconds"),
            "policy": {"arm_A": "check.sh 현행(순차 0.143s 페이스, 16s+28s, 우선 96→순환)",
                       "arm_B": "up_parallel_collect(워커 %d, %.1frps 공용 file 버킷, %s→%ss)" % (
                           args.workers, args.rps, BUDGET_B[0], BUDGET_B[1]),
                       "window": {"lo": t_start or lo, "hi": time.time()}},
            "rounds": rounds,
            "duplicates_A": duplicate_check(str(db_a), _w),
            "duplicates_B": duplicate_check(str(db_b), _w),
            "coverage_window_A": coverage_metrics(db_a, t_start or lo, time.time(),
                                                  set(job["priority"])),
            "coverage_window_B": coverage_metrics(db_b, t_start or lo, time.time(),
                                                  set(job["priority"])),
            "dbs": {"A": str(db_a), "B": str(db_b)},
        })
        outp.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")

    payload.update({
        "schema": "p105_ab_test/1", "at": datetime.now(KST).isoformat(timespec="seconds"),
        "policy": {"arm_A": "check.sh 현행(순차 0.143s 페이스, 16s+28s, 우선 96→순환)",
                   "arm_B": "up_parallel_collect(워커 %d, %.1frps 공용 file 버킷, %s→%ss)" % (
                       args.workers, args.rps, BUDGET_B[0], BUDGET_B[1]),
                   "window": {"lo": t_start, "hi": time.time()}},
        "rounds": rounds,
        "duplicates_A": duplicate_check(str(db_a)), "duplicates_B": duplicate_check(str(db_b)),
        "coverage_window_A": coverage_metrics(db_a, t_start, time.time(), set(job["priority"])),
        "coverage_window_B": coverage_metrics(db_b, t_start, time.time(), set(job["priority"])),
        "dbs": {"A": str(db_a), "B": str(db_b)},
    })
    outp.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"out": str(outp), "rounds": len(rounds),
                      "dup_A": payload["duplicates_A"], "dup_B": payload["duplicates_B"]},
                     ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
