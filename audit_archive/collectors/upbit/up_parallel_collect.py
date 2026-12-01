#!/usr/bin/env python3
"""P105 — 업비트 1분봉 **병렬 수집기**(공용 토큰 버킷 · 단일 writer).

2026-11-28 지시 #22061 「UP 전 종목 5분 커버(순환 병렬화) 별도 시험 및 단계적 적용」.

구조
  · HTTP 캔들 조회만 **2~3 워커 스레드**가 병렬로 수행한다(keep-alive 스레드별 1연결).
  · 모든 캔들 요청은 **공용 토큰 버킷**을 통과한다. 기본 구현은 파일+flock 기반이라
    **같은 호스트(=같은 IP)의 다른 프로세스**(운영 회차·시험 회차)와도 한도가 공유된다.
  · **DB 쓰기는 메인 스레드(writer) 단 한 곳**만 한다. 워커는 결과를 큐에 넣기만 하므로
    SQLite 쓰기 잠금·경합이 없다(작업자끼리 DB를 건드리지 않는다).
  · `bar_receipts.received_at` 은 워커가 **응답을 받은 그 시각**(time.time())이고,
    `INSERT OR IGNORE` 로 **최초 수신 시각**을 보존한다(늦게 온 중복 봉이 덮어쓰지 않는다).
  · 조회 순서(지시 1항):
      ① 추적 중인 후보(전진검증 장부 + Shadow 후보) 중 신규 봉 가능 종목
      ② 거래대금 상위 24종목
      ③ 그 밖의 **신규 봉 가능** 종목(거래대금 순) — `ticker.trade_timestamp` 로 판정
      ④ 나머지(비우선)는 **마지막 방문이 오래된 순(LRU)**
    신규 봉 가능 판정은 `trade_timestamp > last_bar_ts + 60s` 다. 조용한 종목(마지막 거래가
    이미 수집한 봉보다 앞섬)은 새로 생길 봉이 없으므로 뒤로 밀리지만 **LRU 로 빠짐없이 순환**한다.
  · 예산: `--budget-s`(실시간)까지 ①②③ 을 우선 처리하고, `--allow-continue` 면 `--max-s` 까지
    이어서 ④(LRU)를 채운다. 예산이 끝나면 **새 요청을 보내지 않고** 진행 중인 것만 회수한다.
    백필은 별도 단계가 아니라 증분 count 가 자동으로 덮는다(밀린 만큼 count 가 커진다).

한도·성능
  · 업비트 시세 캔들 한도는 10회/초(같은 IP) — 기본 9rps 로 10% 여유를 둔다.
    실제 429 는 `http_429` 로 세어 반환·커서에 남긴다(0 이 아니면 보고).
  · `candles_1m` 의 종목별 `COUNT(*)/MIN/MAX` 는 이 DB(200MB·NFS)에서 **건당 1~8초**였다
    (2026-11-28 실측). 그래서 종목 상태(`market_visit`)를 **회차 시작에 1회 읽어 메모리에서**
    갱신하고 회차 끝에 한 번에 쓴다 — 수집 경로에 종목별 집계 질의가 없다.

산출
  · stdout 마지막 줄에 요약 JSON 1개(수집 지표 전부). 그 앞 줄은 사람이 읽는 1줄.
  · `state/collect_metrics.jsonl` 에 회차 1줄(04시 보고 비교 지표의 원천, 최근 3000줄 유지).
  · DB `market_visit`(LRU·마지막 봉·행수), `collect_runs`(회차 요약) 테이블.
"""

from __future__ import annotations

import argparse
import fcntl
import http.client
import json
import os
import queue
import sqlite3
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
API_HOST = "api.upbit.com"
UA = "UpbitParallelCollect/1.0"
SCHEMA = "up_parallel_collect/1"

CANDLE_COUNT_MAX = 200      # 업비트 1회 최대 1분봉 수
CANDLE_COUNT_MIN = 5        # 증분 요청 하한(비는 분 몇 개는 덮는다)
FULL_REFETCH_GAP_MIN = 180  # 이만큼(분) 밀린 종목은 count=200 전량
DEFAULT_RATE_FILE = "/tmp/.upbit_candle_bucket"   # 같은 IP 전체가 공유하는 캔들 한도 파일
LAG_WINDOW_SEC = 900        # 수신 지연 지표는 최근 15분 봉만 센다(과거 백필 봉 제외)


# ────────────────────────────────────────────────────────────── 공용 계수·토큰 버킷
class Stats:
    """스레드 공용 계수(요청·상태코드·네트워크 오류·429)."""

    def __init__(self):
        self.lock = threading.Lock()
        self.requests = 0
        self.status = {}
        self.net_errors = 0
        self.last_status = None
        self.slowest = 0.0
        self.lat_sum = 0.0

    def count(self, status=None, net_error=False, elapsed=0.0):
        with self.lock:
            self.requests += 1
            if status is not None:
                key = str(status)
                self.status[key] = self.status.get(key, 0) + 1
                self.last_status = key
            if net_error:
                self.net_errors += 1
            if elapsed:
                self.lat_sum += elapsed
                if elapsed > self.slowest:
                    self.slowest = elapsed

    def snapshot(self):
        with self.lock:
            return {
                "requests": self.requests,
                "status_counts": dict(sorted(self.status.items())),
                "http_429": int(self.status.get("429", 0)),
                "net_errors": self.net_errors,
                "last_status": self.last_status,
                "slowest_req_s": round(self.slowest, 2),
                "avg_req_s": round(self.lat_sum / self.requests, 3) if self.requests else None,
            }


class TokenBucket:
    """균등 간격 토큰 버킷. 같은 IP(=같은 호스트)의 모든 프로세스가 **한 파일**로 한도를 공유한다.

    파일에는 '다음 예약 가능 시각(epoch)'만 적는다. take() 는 flock 으로 그 값을 읽어
    `slot = max(now, next)` 를 예약하고 `next = slot + step` 을 되쓴다. 예약 뒤 slot 까지 잔다.
    · 크래시·시계 역행으로 미래 값이 남으면(now+3초 초과) now 로 리셋한다 — 무한 대기 방지.
    · 파일을 못 쓰는 환경이면 프로세스 내부 락으로 자동 폴백한다(그 사실을 `rate_scope` 로 반환).
    """

    def __init__(self, rps, path=None):
        self.step = 1.0 / float(max(0.1, rps))
        self.path = Path(path) if path else None
        self.lock = threading.Lock()
        self.next_t = time.monotonic()
        self.resets = 0
        self.takes = 0
        self.scope = "proc" if self.path is None else "file"
        if self.path is not None:
            try:
                with open(self.path, "a+") as fh:
                    fcntl.flock(fh, fcntl.LOCK_EX)
                    fh.seek(0)
                    raw = fh.read().strip()
                    fh.seek(0)
                    fh.truncate()
                    try:
                        nxt = float(raw.split()[0]) if raw else time.time()
                    except Exception:
                        nxt = time.time()
                    fh.write("%.6f\n" % max(nxt, time.time()))
            except OSError:
                self.path = None
                self.scope = "proc_open_fail"

    def _take_local(self):
        with self.lock:
            now = time.monotonic()
            t = max(now, self.next_t)
            self.next_t = t + self.step
            wait = t - now
        if wait > 0:
            time.sleep(wait)

    def take(self):
        if self.path is None:
            self._take_local()
            return
        for _ in range(3):
            try:
                fh = open(self.path, "a+")
            except OSError:
                self._take_local()
                return
            slot = None
            try:
                fcntl.flock(fh, fcntl.LOCK_EX)
                fh.seek(0)
                raw = fh.read().strip()
                now = time.time()
                try:
                    nxt = float(raw.split()[0]) if raw else now
                except Exception:
                    nxt = now
                if nxt > now + 3.0:          # 이상값(크래시·시계 역행) 리셋
                    nxt = now
                    self.resets += 1
                slot = max(now, nxt)
                fh.seek(0)
                fh.truncate()
                fh.write("%.6f\n" % (slot + self.step))
                fh.flush()
            except OSError:
                self._take_local()
                return
            finally:
                try:
                    fcntl.flock(fh, fcntl.LOCK_UN)
                except Exception:
                    pass
                fh.close()
            wait = slot - time.time()
            if wait > 0:
                time.sleep(wait)
            self.takes += 1
            return
        self._take_local()


# ───────────────────────────────────────────────────────────────────── HTTP 클라이언트
class Client:
    """keep-alive 연결 1개를 재사용하는 GET 클라이언트(스레드별 1개)."""

    def __init__(self, stats, timeout=6.0):
        self.stats = stats
        self.timeout = timeout
        self.conn = None

    def close(self):
        try:
            if self.conn is not None:
                self.conn.close()
        except Exception:
            pass
        self.conn = None

    def get(self, path, timeout=None):
        last = None
        tmo = self.timeout if timeout is None else max(0.8, min(self.timeout, timeout))
        for attempt in (0, 1):
            got_status = None
            t0 = time.monotonic()
            try:
                if self.conn is None:
                    self.conn = http.client.HTTPSConnection(API_HOST, timeout=tmo)
                else:
                    try:
                        self.conn.sock.settimeout(tmo)
                    except Exception:
                        pass
                self.conn.request("GET", path, headers={
                    "Accept": "application/json",
                    "Accept-Encoding": "identity",
                    "User-Agent": UA,
                })
                resp = self.conn.getresponse()
                got_status = int(resp.status)
                if resp.status != 200:
                    self.stats.count(status=resp.status, elapsed=time.monotonic() - t0)
                    raise ValueError("HTTP %s" % resp.status)
                if resp.getheader("Content-Encoding", "identity") != "identity":
                    raise ValueError("unsupported response encoding")
                raw = resp.read(2_097_153)
                if len(raw) > 2_097_152:
                    raise ValueError("response too large")
                data = json.loads(raw.decode("utf-8"))
                self.stats.count(status=resp.status, elapsed=time.monotonic() - t0)
                return data
            except Exception as exc:      # 연결 손상·타임아웃·비200 → 연결 버리고 1회만 재시도
                last = exc
                self.close()
                if got_status is None:
                    self.stats.count(net_error=True, elapsed=time.monotonic() - t0)
                if attempt == 1:
                    break
        raise last if last is not None else RuntimeError("request failed")


# ─────────────────────────────────────────────────────────────────────── DB (단일 writer)
def open_db(path):
    conn = sqlite3.connect(str(path), timeout=30.0)
    conn.execute("PRAGMA busy_timeout=30000")
    try:
        conn.execute("PRAGMA journal_mode=WAL")
    except sqlite3.OperationalError:
        pass
    conn.execute("""
        CREATE TABLE IF NOT EXISTS candles_1m (
            market TEXT NOT NULL, ts_utc TEXT NOT NULL, ts_kst TEXT NOT NULL,
            open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
            close REAL NOT NULL, volume REAL NOT NULL, trade_price REAL NOT NULL,
            PRIMARY KEY (market, ts_utc))
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS fetch_log (
            market TEXT PRIMARY KEY, last_fetched_at TEXT, status TEXT NOT NULL,
            error_msg TEXT, candles_saved INTEGER DEFAULT 0,
            earliest_kst TEXT, latest_kst TEXT)
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS bar_receipts (
            market TEXT NOT NULL, bar_ts INTEGER NOT NULL, received_at INTEGER NOT NULL,
            PRIMARY KEY(market, bar_ts))
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS ix_bar_receipts_at ON bar_receipts(received_at)")
    # P105: LRU·마지막 봉·행수. last_attempt = 마지막 **조회 시도** 시각(실패도 포함 → 다음 회차 재시도).
    conn.execute("""
        CREATE TABLE IF NOT EXISTS market_visit (
            market TEXT PRIMARY KEY, last_attempt INTEGER NOT NULL DEFAULT 0,
            last_ok INTEGER NOT NULL DEFAULT 0, last_bar_ts INTEGER NOT NULL DEFAULT 0,
            misses INTEGER NOT NULL DEFAULT 0, bars_n INTEGER NOT NULL DEFAULT 0,
            earliest_kst TEXT, latest_kst TEXT)
    """)
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(market_visit)").fetchall()}
        for name, ddl in (("bars_n", "ALTER TABLE market_visit ADD COLUMN bars_n INTEGER NOT NULL DEFAULT 0"),
                          ("earliest_kst", "ALTER TABLE market_visit ADD COLUMN earliest_kst TEXT"),
                          ("latest_kst", "ALTER TABLE market_visit ADD COLUMN latest_kst TEXT")):
            if name not in cols:
                conn.execute(ddl)
    except sqlite3.Error:
        pass
    # P105: 회차 요약(04시 보고·비교 지표 원천).
    conn.execute("""
        CREATE TABLE IF NOT EXISTS collect_runs (
            run_ts INTEGER PRIMARY KEY, phase TEXT, workers INTEGER, rps REAL,
            elapsed_ms INTEGER, attempted INTEGER, ok_n INTEGER, ok_bar_n INTEGER,
            ok_no_bar_n INTEGER, err_n INTEGER, not_visited INTEGER,
            http_429 INTEGER, receipts_new INTEGER, rows_new INTEGER,
            revisit_p50_s REAL, revisit_p90_s REAL, revisit_max_s REAL,
            lag_p50_s REAL, lag_p90_s REAL)
    """)
    conn.commit()
    return conn


def epoch_of(ts_utc):
    """UTC 문자열('...T..:..:..') → epoch 초."""
    try:
        return int(datetime.strptime(str(ts_utc)[:19], "%Y-%m-%dT%H:%M:%S")
                   .replace(tzinfo=timezone.utc).timestamp())
    except (ValueError, TypeError):
        return None


def epoch_of_kst(ts_kst):
    """**KST** 문자열 → epoch 초. fetch_log.latest_kst/earliest_kst 는 KST 다.

    2026-11-28 시험에서 이 구분을 놓쳐 KST 를 UTC 로 읽어 마지막 봉이 9시간 미래가 됐고,
    그 결과 신규 봉 판정이 전부 '아니오', 증분 count 가 5로 고정됐다(시험이 잡은 결함).
    """
    try:
        return int(datetime.strptime(str(ts_kst)[:19], "%Y-%m-%dT%H:%M:%S")
                   .replace(tzinfo=KST).timestamp())
    except (ValueError, TypeError):
        return None


def quantile(sorted_vals, q):
    if not sorted_vals:
        return None
    idx = min(len(sorted_vals) - 1, max(0, int(round((len(sorted_vals) - 1) * q))))
    return sorted_vals[idx]


# ─────────────────────────────────────────────────────────────────────────── 워커
def worker_loop(tasks, bucket, stats, out_q, stop_at, hard_deadline, current_minute_utc):
    client = Client(stats, timeout=6.0)
    try:
        while True:
            now_m = time.monotonic()
            if now_m >= stop_at or now_m >= hard_deadline:
                break
            try:
                task = tasks.get_nowait()
            except queue.Empty:
                break
            market, cnt, gap_min, tag, prev_la = task
            bucket.take()                          # 공용 한도(같은 IP 전체) 통과
            now_m = time.monotonic()
            if now_m >= hard_deadline:
                out_q.put({"market": market, "status": "skipped", "tag": tag,
                           "t_req": time.time(), "gap": gap_min, "cnt": cnt, "prev_la": prev_la})
                continue
            remain = min(4.0, max(1.0, hard_deadline - now_m))
            # 진행 중 봉 제외 기준은 **요청 시점의 분**이다. job 생성 시각(회차 시작)을 쓰면 회차가
            # 분 경계를 넘는 순간 닫힌 봉을 '진행 중'으로 오인해 버린다(실측 2026-11-28: 08:48 봉 유실).
            t_req = time.time()
            cut_min = datetime.now(timezone.utc).replace(second=0, microsecond=0) \
                .strftime("%Y-%m-%dT%H:%M:%S")
            try:
                data = client.get("/v1/candles/minutes/1?market=%s&count=%d" % (market, cnt),
                                  timeout=remain)
                t_recv = time.time()
                if not isinstance(data, list):
                    raise ValueError("invalid candles response")
                rows = []
                for c in data:
                    ts_u = c.get("candle_date_time_utc") or ""
                    if not ts_u or ts_u >= cut_min:
                        continue                     # 진행 중 봉 제외
                    rows.append((market, ts_u, c.get("candle_date_time_kst") or "",
                                 float(c["opening_price"]), float(c["high_price"]),
                                 float(c["low_price"]), float(c["trade_price"]),
                                 float(c["candle_acc_trade_volume"]),
                                 float(c["candle_acc_trade_price"])))
                out_q.put({"market": market, "status": "ok", "tag": tag,
                           "rows": rows, "t_req": t_req, "t_recv": t_recv,
                           "gap": gap_min, "cnt": cnt, "prev_la": prev_la})
            except Exception as exc:
                out_q.put({"market": market, "status": "error", "tag": tag,
                           "err": "%s:%s" % (type(exc).__name__, str(exc)[:80]),
                           "t_req": t_req, "t_recv": time.time(), "gap": gap_min, "cnt": cnt,
                           "prev_la": prev_la})
    finally:
        client.close()


# ─────────────────────────────────────────────────────────────────────── 메인
def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--state-dir", required=True)
    ap.add_argument("--job", required=True, help="check.sh 가 쓴 작업 JSON(markets·priority·volume·trade_ts)")
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--rps", type=float, default=9.0)
    ap.add_argument("--budget-s", type=float, default=16.0, help="실시간(우선) 예산")
    ap.add_argument("--max-s", type=float, default=34.0, help="연장 포함 수집 마감(신규 요청 중단)")
    ap.add_argument("--allow-continue", type=int, default=1)
    ap.add_argument("--rate-file", default=os.environ.get("UP_CANDLE_BUCKET", DEFAULT_RATE_FILE))
    ap.add_argument("--metrics-jsonl", default="collect_metrics.jsonl")
    ap.add_argument("--quiet", action="store_true")
    args = ap.parse_args(argv)

    t0 = time.monotonic()
    state = Path(args.state_dir)
    state.mkdir(parents=True, exist_ok=True)
    job = json.loads(Path(args.job).read_text(encoding="utf-8"))
    markets = [m for m in (job.get("markets") or []) if isinstance(m, str)]
    mset = set(markets)
    priority = [m for m in (job.get("priority") or []) if m in mset]
    trade_ms = job.get("trade_ts") or {}
    vol_rank = job.get("volume_rank") or {}
    current_minute_utc = job.get("current_minute_utc") or \
        datetime.now(timezone.utc).replace(second=0, microsecond=0).strftime("%Y-%m-%dT%H:%M:%S")
    vol_floor = set((job.get("volume_floor") or [])[:24])
    ft_list = set(job.get("ft") or [])

    result = {
        "schema": SCHEMA, "ok": False, "phase": "start", "workers": int(args.workers),
        "rps": float(args.rps), "rate_scope": None, "rate_resets": 0,
        "markets_total": len(markets), "priority_targets": len(priority),
        "ft_n": len(ft_list), "volume_floor_n": len(vol_floor),
        "attempted": 0, "ok_n": 0, "ok_with_bars": 0, "ok_no_bar": 0,
        "errors": 0, "err_by_type": {}, "not_visited": 0, "skipped_deadline": 0,
        "http_429": 0, "http_status_counts": {}, "net_errors": 0,
        "rows_new": 0, "rows_dup_ignored": 0, "receipts_new": 0,
        "receipt_lag_p50_s": None, "receipt_lag_p90_s": None, "receipt_lag_max_s": None,
        "revisit_p50_s": None, "revisit_p90_s": None, "revisit_max_s": None,
        "needed_n": 0, "needed_attempted": 0,
        "elapsed_s": 0.0, "collect_end_s": 0.0, "budget_s": args.budget_s, "max_s": args.max_s,
        "count_avg": 0.0, "full_refetch": 0, "errors_sample": [], "db": {},
    }

    def finish(code=0):
        result["elapsed_s"] = round(time.monotonic() - t0, 2)
        if not result.get("collect_end_s"):
            result["collect_end_s"] = result["elapsed_s"]
        if not args.quiet:
            print("[p105] attempted=%s bar=%s nobar=%s err=%s 429=%s elapsed=%ss" % (
                result["attempted"], result["ok_with_bars"], result["ok_no_bar"],
                result["errors"], result["http_429"], result["elapsed_s"]))
        print(json.dumps(result, ensure_ascii=False))
        return code

    if not markets:
        result["error"] = "empty_job_markets"
        return finish(2)

    conn = open_db(state / "upbit_1m.db")
    _t_open = round(time.monotonic() - t0, 2)
    now_ep = int(time.time())

    # ── 시드: market_visit 이 비어 있으면 fetch_log 의 마지막 봉·행수로 채운다.
    #   (candles_1m 종목별 COUNT/MIN/MAX 는 실측 1~8초/건 — 회차 예산에 못 쓴다. fetch_log 는 0.006초.)
    try:
        n_visit = conn.execute("SELECT COUNT(*) FROM market_visit").fetchone()[0]
        if n_visit < max(10, int(len(markets) * 0.9)):
            seeds = []
            for mk, saved, first, latest in conn.execute(
                    "SELECT market, candles_saved, earliest_kst, latest_kst FROM fetch_log"):
                ts = epoch_of_kst(latest) if latest else None
                if ts:
                    seeds.append((mk, 0, 0, ts, 0, int(saved or 0), first, latest))
            if seeds:
                conn.executemany(
                    "INSERT OR IGNORE INTO market_visit(market,last_attempt,last_ok,last_bar_ts,"
                    "misses,bars_n,earliest_kst,latest_kst) VALUES (?,?,?,?,?,?,?,?)", seeds)
                conn.commit()
    except sqlite3.Error:
        pass

    visits = {}
    try:
        for mk, la, lb, bn, e, l in conn.execute(
                "SELECT market,last_attempt,last_bar_ts,bars_n,earliest_kst,latest_kst"
                " FROM market_visit").fetchall():
            visits[mk] = {"la": int(la or 0), "lb": int(lb or 0), "bn": int(bn or 0),
                          "e": e, "latest": l, "miss": 0}
    except sqlite3.Error:
        pass

    # ── 조회 계획: ① priority∩needed ② volume_floor∩needed ③ needed(거래대금 순) ④ LRU
    planned = []          # (market, cnt, gap_min, needed, last_attempt)
    needed_flags = {}
    count_sum = 0
    full_refetch = 0
    for mk in markets:
        v = visits.get(mk) or {"la": 0, "lb": 0}
        la, lb = v["la"], v["lb"]
        elapsed_min = max(0.0, (now_ep - lb) / 60.0) if lb else None
        if elapsed_min is None or elapsed_min >= FULL_REFETCH_GAP_MIN:
            cnt = CANDLE_COUNT_MAX
            full_refetch += 1
        else:
            cnt = int(min(CANDLE_COUNT_MAX, max(CANDLE_COUNT_MIN, elapsed_min + 3)))
        trade_ep = float(trade_ms.get(mk) or 0) / 1000.0
        needed = bool(trade_ep) and (trade_ep > (lb + 60) if lb else True)
        needed_flags[mk] = needed
        count_sum += cnt
        planned.append((mk, cnt, elapsed_min, needed, la))
    result["needed_n"] = sum(1 for v in needed_flags.values() if v)

    _t_plan = round(time.monotonic() - t0, 2)
    prio_set = set(priority)
    phase1 = [it for it in planned if it[0] in prio_set and it[3]]
    phase2 = [it for it in planned if it[3] and it[0] in vol_floor and it[0] not in prio_set]
    phase3 = [it for it in planned if it[3] and it[0] not in prio_set and it[0] not in vol_floor]
    phase3.sort(key=lambda it: vol_rank.get(it[0], 10 ** 6))
    phase4 = [it for it in planned if not it[3]]
    phase4.sort(key=lambda it: it[4])            # 마지막 방문이 오래된 순(LRU)

    ordered = phase1 + phase2 + phase3 + phase4
    tag = {}
    for it in phase1:
        tag[it[0]] = "prio"
    for it in phase2:
        tag[it[0]] = "vol24"
    for it in phase3:
        tag[it[0]] = "needed"
    for it in phase4:
        tag[it[0]] = "lru"
    tasks = queue.Queue()
    for it in ordered:
        tasks.put((it[0], it[1], it[2], tag[it[0]], int(it[4] or 0)))
    result["count_avg"] = round(count_sum / float(len(planned)), 1) if planned else 0.0
    result["full_refetch"] = full_refetch
    result["order_plan"] = {"prio_needed": len(phase1), "vol24_needed": len(phase2),
                            "needed_others": len(phase3), "lru_quiet": len(phase4)}

    # ── 예산: ①②③ 는 budget-s, ④(LRU)는 max-s 까지
    budget = max(2.0, float(args.budget_s))
    max_s = max(budget, float(args.max_s)) if args.allow_continue else budget
    stop_at = t0 + max_s
    hard_deadline = stop_at + 1.0           # 워커가 이 시각 전에만 요청을 시작한다

    bucket = TokenBucket(args.rps, args.rate_file)
    result["rate_scope"] = bucket.scope
    stats = Stats()
    out_q = queue.Queue()
    workers = []
    for wid in range(max(1, int(args.workers))):
        th = threading.Thread(target=worker_loop, name="p105w%d" % wid, daemon=True,
                              args=(tasks, bucket, stats, out_q, stop_at,
                                    hard_deadline, current_minute_utc))
        th.start()
        workers.append(th)

    # ── 단일 writer(메인 스레드): 큐에서 결과를 받아 DB에 쓴다.
    attempted = []
    attempted_set = set()
    touched = []
    receipt_lags = []
    revisit_nonprio = []
    ok_n = ok_bar_n = ok_no_bar_n = err_n = 0
    new_bar_markets = 0
    rows_new = rows_dup = receipts_new = skipped_dl = 0
    err_by_type = {}
    last_commit = time.monotonic()
    receipt_cut = int(time.time()) - 3 * 86400     # bar_receipts 3일 보관(기존 규칙 유지)
    lag_floor = int(time.time()) - LAG_WINDOW_SEC

    def apply(item):
        nonlocal ok_n, ok_bar_n, ok_no_bar_n, err_n, rows_new, rows_dup, receipts_new
        nonlocal skipped_dl, new_bar_markets
        mk = item["market"]
        if mk not in attempted_set:
            attempted_set.add(mk)
            attempted.append(mk)
            touched.append(mk)
        st = item["status"]
        if st == "skipped":
            skipped_dl += 1
            return
        v = visits.setdefault(mk, {"la": 0, "lb": 0, "bn": 0, "e": None, "latest": None,
                                   "miss": 0})
        v["la"] = int(item["t_req"])
        if st == "error":
            err_n += 1
            v["miss"] = int(v.get("miss") or 0) + 1
            v["err"] = item.get("err") or "fetch_error"
            key = (item.get("err") or "err").split(":")[0]
            err_by_type[key] = err_by_type.get(key, 0) + 1
            if len(result["errors_sample"]) < 8:
                result["errors_sample"].append({mk: item.get("err")})
            return
        # ok
        ok_n += 1
        v["ok"] = int(item["t_recv"])
        v["miss"] = 0
        prev_lb = int(v.get("lb") or 0)
        rows = item.get("rows") or []
        if rows:
            ok_bar_n += 1
            before = conn.total_changes
            conn.executemany(
                """INSERT OR IGNORE INTO candles_1m
                   (market, ts_utc, ts_kst, open, high, low, close, volume, trade_price)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""", rows)
            inserted = conn.total_changes - before
            rows_new += inserted
            if inserted > 0:
                new_bar_markets += 1
            rows_dup += len(rows) - inserted
            v["bn"] = int(v.get("bn") or 0) + inserted
            first_kst, last_kst = rows[-1][2], rows[0][2]
            if last_kst and (not v.get("latest") or last_kst > v["latest"]):
                v["latest"] = last_kst
            if first_kst and (not v.get("e") or first_kst < v["e"]):
                v["e"] = first_kst
            recv = int(item["t_recv"])
            pairs = []
            for r in rows:
                ts = epoch_of(r[1])
                if ts is None or ts < receipt_cut:
                    continue
                pairs.append((r[0], ts, recv))
                # 수신 지연은 **새로 받은 봉**만 센다(이미 갖고 있던 봉의 지연은 의미가 없다).
                if ts > prev_lb and ts >= lag_floor:
                    receipt_lags.append(max(0, recv - (ts + 60)))
            if pairs:
                before = conn.total_changes
                conn.executemany(
                    "INSERT OR IGNORE INTO bar_receipts (market, bar_ts, received_at)"
                    " VALUES (?, ?, ?)", pairs)
                receipts_new += conn.total_changes - before
        else:
            ok_no_bar_n += 1
        lb_new = 0
        if rows:
            for r in (rows[0], rows[-1]):
                ts = epoch_of(r[1])
                if ts and ts > lb_new:
                    lb_new = ts
        if lb_new > int(v.get("lb") or 0):
            v["lb"] = lb_new
        if mk not in prio_set:                 # 비우선 종목 재방문 간격(이전 방문 → 이번 시도)
            prev_la = int(item.get("prev_la") or 0)
            if prev_la:
                revisit_nonprio.append(max(0, v["la"] - prev_la))

    while True:
        try:
            item = out_q.get(timeout=0.20)
        except queue.Empty:
            if not any(th.is_alive() for th in workers) and out_q.empty():
                break
            if time.monotonic() > hard_deadline + 8.0:     # 안전 상한
                break
            continue
        try:
            apply(item)
        except sqlite3.Error as exc:
            result["errors_sample"].append({"writer": "%s:%s" % (type(exc).__name__, str(exc)[:80])})
        nowm = time.monotonic()
        if nowm - last_commit >= 1.0:
            try:
                conn.commit()
            except sqlite3.Error:
                pass
            last_commit = nowm

    result["collect_end_s"] = round(time.monotonic() - t0, 2)
    for th in workers:
        th.join(timeout=2.0)
    while True:                                # 워커 종료 직후 잔여
        try:
            item = out_q.get_nowait()
        except queue.Empty:
            break
        try:
            apply(item)
        except sqlite3.Error:
            pass
    result["phase"] = ("continue" if (time.monotonic() - t0) > budget else "realtime") \
        if args.allow_continue else "realtime_cut"

    # ── 종목 상태·fetch_log 를 **한 번에** 쓴다(회차 1회, NFS 지연을 밖으로 뺀다).
    flushed = 0
    try:
        mv_rows = []
        fl_rows = []
        now_iso = datetime.now(KST).isoformat()
        for mk in touched:
            v = visits.get(mk) or {}
            if int(v.get("la") or 0) <= 0:
                continue
            mv_rows.append((mk, int(v.get("la") or 0), int(v.get("ok") or 0),
                            int(v.get("lb") or 0), int(v.get("miss") or 0),
                            int(v.get("bn") or 0), v.get("e"), v.get("latest")))
            if int(v.get("ok") or 0) > 0:
                fl_rows.append((mk, now_iso, "ok", None, int(v.get("bn") or 0),
                                v.get("e"), v.get("latest")))
            else:
                fl_rows.append((mk, now_iso, "error", (v.get("err") or "fetch_error")[:200],
                                int(v.get("bn") or 0), v.get("e"), v.get("latest")))
        conn.executemany(
            """INSERT INTO market_visit(market,last_attempt,last_ok,last_bar_ts,misses,bars_n,
                                        earliest_kst,latest_kst)
               VALUES (?,?,?,?,?,?,?,?)
               ON CONFLICT(market) DO UPDATE SET
                 last_attempt=excluded.last_attempt,
                 last_ok=CASE WHEN excluded.last_ok > market_visit.last_ok
                              THEN excluded.last_ok ELSE market_visit.last_ok END,
                 last_bar_ts=CASE WHEN excluded.last_bar_ts > market_visit.last_bar_ts
                                  THEN excluded.last_bar_ts ELSE market_visit.last_bar_ts END,
                 misses=excluded.misses, bars_n=excluded.bars_n,
                 earliest_kst=excluded.earliest_kst, latest_kst=excluded.latest_kst""", mv_rows)
        conn.executemany(
            """INSERT INTO fetch_log(market,last_fetched_at,status,error_msg,candles_saved,
                                     earliest_kst,latest_kst)
               VALUES (?,?,?,?,?,?,?)
               ON CONFLICT(market) DO UPDATE SET
                 last_fetched_at=excluded.last_fetched_at,
                 status=excluded.status, error_msg=excluded.error_msg,
                 candles_saved=excluded.candles_saved,
                 earliest_kst=excluded.earliest_kst, latest_kst=excluded.latest_kst""", fl_rows)
        conn.commit()
        flushed = len(mv_rows)
    except sqlite3.Error as exc:
        result["flush_error"] = "%s:%s" % (type(exc).__name__, str(exc)[:80])
    result["state_flushed"] = flushed

    # ── 요약·지표
    st = stats.snapshot()
    receipt_lags.sort()
    rev = sorted(v for v in revisit_nonprio if v > 0)
    result.update({
        "attempted": len(attempted),
        "ok_n": ok_n, "ok_with_bars": ok_bar_n, "ok_with_new_bars": new_bar_markets,
        "ok_no_bar": ok_no_bar_n, "no_new_row": max(0, ok_bar_n - new_bar_markets),
        "errors": err_n, "err_by_type": err_by_type,
        "not_visited": max(0, len(markets) - len(attempted)),
        "missing_markets": [m for m in markets if m not in attempted_set][:400],
        "skipped_deadline": skipped_dl,
        "rows_new": rows_new, "rows_dup_ignored": rows_dup, "receipts_new": receipts_new,
        "http_429": st["http_429"], "http_status_counts": st["status_counts"],
        "net_errors": st["net_errors"], "api_requests": st["requests"],
        "slowest_req_s": st["slowest_req_s"], "avg_req_s": st["avg_req_s"],
        "receipt_lag_p50_s": quantile(receipt_lags, 0.5),
        "receipt_lag_p90_s": quantile(receipt_lags, 0.9),
        "receipt_lag_max_s": receipt_lags[-1] if receipt_lags else None,
        "revisit_p50_s": quantile(rev, 0.5), "revisit_p90_s": quantile(rev, 0.9),
        "revisit_max_s": rev[-1] if rev else None,
        "revisit_samples": len(rev),
        "needed_attempted": sum(1 for m in attempted if needed_flags.get(m)),
        "rate_resets": bucket.resets,
        "priority_attempted": sum(1 for m in attempted if m in prio_set),
        "volume_floor_attempted": sum(1 for m in attempted if m in vol_floor),
        "timing": {"db_open_s": _t_open, "plan_s": _t_plan,
                   "collect_s": result["collect_end_s"],
                   "post_s": round(time.monotonic() - t0 - result["collect_end_s"], 2)},
    })

    try:
        _f = conn.execute(
            "SELECT COALESCE(SUM(candles_saved),0), COUNT(*), "
            "COUNT(CASE WHEN status='ok' THEN 1 END), "
            "COUNT(CASE WHEN candles_saved>0 THEN 1 END), MAX(last_fetched_at), "
            "MIN(earliest_kst), MAX(latest_kst) FROM fetch_log").fetchone()
        err_cnt = conn.execute("SELECT COUNT(*) FROM fetch_log WHERE status='error'").fetchone()[0]
        (state / "dashboard_stats.json").write_text(json.dumps({
            "schema": 1, "generated_at": datetime.now(KST).isoformat(),
            "candles_1m": int(_f[0]), "symbols": int(_f[3]), "fetch_rows": int(_f[1]),
            "fetch_ok": int(_f[2]), "last_fetched_at": _f[4],
            "first_candle_kst": _f[5], "last_candle_kst": _f[6],
            "errors": int(err_cnt),
            "db_bytes": (state / "upbit_1m.db").stat().st_size,
        }, ensure_ascii=False, indent=2), encoding="utf-8")
        result["db"] = {"candles_1m": int(_f[0]), "symbols": int(_f[3]),
                        "fetch_rows": int(_f[1]), "fetch_ok": int(_f[2]),
                        "last_fetched_at": _f[4], "first_candle_kst": _f[5],
                        "last_candle_kst": _f[6], "errors": int(err_cnt)}
    except (sqlite3.Error, OSError) as exc:
        result["db_error"] = "%s:%s" % (type(exc).__name__, str(exc)[:80])

    try:
        conn.execute(
            """INSERT OR REPLACE INTO collect_runs
               (run_ts, phase, workers, rps, elapsed_ms, attempted, ok_n, ok_bar_n, ok_no_bar_n,
                err_n, not_visited, http_429, receipts_new, rows_new,
                revisit_p50_s, revisit_p90_s, revisit_max_s, lag_p50_s, lag_p90_s)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (now_ep, result["phase"], int(args.workers), float(args.rps),
             int(result["elapsed_s"] * 1000), len(attempted), ok_n, ok_bar_n, ok_no_bar_n,
             err_n, result["not_visited"], st["http_429"], receipts_new, rows_new,
             result["revisit_p50_s"], result["revisit_p90_s"], result["revisit_max_s"],
             result["receipt_lag_p50_s"], result["receipt_lag_p90_s"]))
        conn.commit()
    except sqlite3.Error as exc:
        result["run_row_error"] = "%s:%s" % (type(exc).__name__, str(exc)[:80])
    try:
        conn.close()
    except sqlite3.Error:
        pass

    # ── 회차 지표 1줄(04시 보고·비교의 원천)
    result["elapsed_s"] = round(time.monotonic() - t0, 2)
    try:
        mpath = state / args.metrics_jsonl
        row = {"ts": now_ep, "kst": datetime.now(KST).isoformat(timespec="seconds"),
               "phase": result["phase"], "workers": int(args.workers), "rps": float(args.rps),
               "budget_s": float(args.budget_s), "max_s": float(args.max_s),
               "elapsed_s": result["elapsed_s"], "collect_end_s": result["collect_end_s"],
               "markets": len(markets), "needed": result["needed_n"],
               "attempted": len(attempted), "ok_with_bars": ok_bar_n, "ok_no_bar": ok_no_bar_n,
               "new_bar_markets": new_bar_markets, "no_new_row": max(0, ok_bar_n - new_bar_markets),
               "errors": err_n, "not_visited": result["not_visited"],
               "http_429": st["http_429"], "net_errors": st["net_errors"],
               "rows_new": rows_new, "receipts_new": receipts_new, "dup_ignored": rows_dup,
               "lag_p50_s": result["receipt_lag_p50_s"], "lag_p90_s": result["receipt_lag_p90_s"],
               "revisit_p50_s": result["revisit_p50_s"], "revisit_p90_s": result["revisit_p90_s"],
               "revisit_max_s": result["revisit_max_s"], "order_plan": result["order_plan"]}
        lines = []
        if mpath.exists():
            try:
                lines = mpath.read_text(encoding="utf-8").splitlines()
            except OSError:
                lines = []
        lines.append(json.dumps(row, ensure_ascii=False))
        if len(lines) > 3000:
            lines = lines[-3000:]
        tmp = mpath.with_suffix(".tmp")
        tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
        os.replace(tmp, mpath)
    except OSError as exc:
        result["metrics_error"] = "%s:%s" % (type(exc).__name__, str(exc)[:60])

    result["ok"] = True
    return finish(0)


if __name__ == "__main__":
    sys.exit(main())
