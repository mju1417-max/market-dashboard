#!/usr/bin/env python3
"""업비트 마이크로구조(양방향 호가·잔량 + 체결강도) 5분 스냅숏 수집기.

설계 근거: research/reports/p99_up_micro_pilot_20261127.md §5 (2026-11-27 19:45 KST)
  · 호가 3피처는 1분봉 6피처로 R² 0.05만 설명 → 95%가 새 정보(실측).
  · 60초 체결창은 전종목에 성립하지 않아 **300초 창**을 기본으로 한다.
  · 5분 1행·정수 양자화 = 약 4.0 MiB/일 (upbit_1m.db 와 분리 보관).

2026-11-28 P100 수리 (09시 공백·양방향 잔량)
  · **공백 원인**: 호가·체결을 다 받은 뒤에야 저장해서, check.sh 의 `timeout` 이 회차를
    끊으면(꼬리가 길어진 회차) 그 5분 버킷이 **행 0개로 통째로 비었다**(실측 46/232 구간).
  · **수리 1 — 호가 선(先) 커밋**: 호가(전종목 1회·약 1.1초)를 받자마자 DB에 커밋하고,
    체결강도는 그 뒤에 UPDATE 한다. 어느 시점에 끊겨도 **호가는 그 버킷에 남는다**.
  · **수리 2 — 양방향 호가·잔량**: 매수 5단·매도 5단의 잔량 합(코인)과 원화 깊이,
    최우선 1단 잔량, 집중도를 양쪽 모두 기록한다(schema 2). 기존 행은 NULL(하위 호환).
  · **수리 3 — 마감 준수**: 체결 요청마다 남은 시간을 보고 소켓 타임아웃을 줄이며,
    SIGTERM 을 받으면 하던 일을 접고 결과 JSON 을 출력한다(부분 저장 유지).
  · `--skip-ticks` 로 호가·잔량만 받는 모드(좁은 예산 회차용)를 둔다.

원칙
  · **AI 호출 0** — 이 파일은 `check.sh` 가 `timeout` 으로 직접 부르는 Python 단독 실행이다.
  · 원천: `/v1/orderbook` 전종목 1회(실측 1.05초·0.82MB, orderbook 그룹 600/분) +
          `/v1/trades/ticks?count=200` 당일 거래대금 상위 100종목(8rps·6동시, crix-trades 그룹).
  · 저장: `state/upbit_micro.db` (upbit_1m.db 와 **별도 파일** → 락 경합 0).
  · 실패 시 동작: 호가 1회 실패 → 그 회차 호가 행 없음(0으로 채우지 않음),
    체결 일부 실패 → 그 종목만 결측, 나머지 커버리지 유지. 예외로 check.sh 를 깨지 않는다.

스키마(5분 1행, 정수 양자화 / 잔량만 REAL):
  micro_5m(market, ts,
           bar_top5_bp, bar_all_bp, spread_bp10,          -- 호가 불균형(매수/매도 ×1e4)
           bid_depth5_krw, bid_conc5_bp,                  -- 매수 5단 원화 깊이·집중도
           ask_depth5_krw, ask_conc5_bp,                  -- 매도 5단 원화 깊이·집중도 (v2)
           bid_size5, ask_size5, bid_size1, ask_size1,    -- 5단·1단 잔량(코인) (v2)
           buy_ratio_bp, net_buy_krw, n_trades, tick_span_s)
  · ts = 스냅숏 시각을 **분 단위로 절삭**한 epoch 초. 회차 간격이 5분이라 자연히 5분 격자가 된다.
    (버킷 시작으로 내림하면 최대 5분 전 시점으로 라벨이 붙어, 10분 전방수익과의 정렬에서
     최대 4분가량의 시점 오차가 생긴다 → 스냅숏 시각 기준으로 라벨한다.)
  · tick_span_s = count=200 이 덮은 구간(초). 300초보다 짧으면 그 종목의 300초 창은 잘린 것이다
    (활성 종목). 분석에서 창 절단 여부를 판별하는 데 쓴다.
  · ask/bid 잔량은 **거래소가 준 값 그대로**(코인 수)를 REAL 로 둔다. 원화 깊이는
    가격×잔량이라 정수(원)로 양자화한다(기존 bid_depth5_krw 와 같은 정의).
"""
import argparse
import http.client
import json
import os
import signal
import sqlite3
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
API_HOST = "api.upbit.com"
UA = "UpbitMicroCollect/2.0"
TICK_WINDOW_S = 300          # 체결강도 기본 창(파일럿 §1-3: 60초 창은 전종목에 성립하지 않음)
EXCLUDE_TICK = {"KRW-USDT", "KRW-USDC"}   # 스테이블코인은 체결 대상에서 제외(호가에는 남긴다)
SCHEMA_VERSION = 2
QUOTE_MIN_ROWS = 200         # 같은 분 재실행 시 '호가 완료' 판정(전종목 302 중)
TICK_MIN_ROWS = 20           # 같은 분 재실행 시 '체결 완료' 판정

_STOP = threading.Event()    # SIGTERM/SIGINT → 남은 체결 요청을 접는다(부분 저장 유지)


# ────────────────────────────── 공용 유틸 ──────────────────────────────
def read_json(path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


def write_json_atomic(path, data):
    path = Path(path)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, path)


def iso_kst(epoch):
    return datetime.fromtimestamp(epoch, KST).isoformat(timespec="seconds")


def parse_iso_epoch(value):
    try:
        d = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if d.tzinfo is None:
            d = d.replace(tzinfo=KST)
        return d.timestamp()
    except Exception:
        return None


class Client:
    """keep-alive 연결 1개를 재사용하는 GET 클라이언트(스레드별 1개)."""

    def __init__(self, timeout=8.0):
        self.timeout = timeout
        self.conn = None

    def close(self):
        try:
            if self.conn is not None:
                self.conn.close()
        except Exception:
            pass
        self.conn = None

    def get(self, path, retry=True, timeout=None):
        """timeout 을 주면 이 요청만 그 값으로 소켓 타임아웃을 줄인다(마감 임박 시)."""
        last = None
        tmo = self.timeout if timeout is None else max(0.8, min(self.timeout, timeout))
        for attempt in (0, 1):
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
                raw = resp.read()
                if resp.status != 200:
                    raise ValueError("HTTP %s" % resp.status)
                return json.loads(raw.decode("utf-8"))
            except Exception as exc:      # 연결 손상·타임아웃·비200 → 연결 버리고 1회만 재시도
                last = exc
                self.close()
                if not retry or attempt == 1:
                    break
        raise last if last else RuntimeError("request failed")


class RateBucket:
    """균등 간격 토큰 버킷 — 업비트 10회/초 한도에 여유를 두고 8회/초로 돈다(파일럿 §1-3)."""

    def __init__(self, rps):
        self.step = 1.0 / float(rps)
        self.lock = threading.Lock()
        self.next_t = time.monotonic()

    def take(self):
        with self.lock:
            now = time.monotonic()
            t = max(now, self.next_t)
            self.next_t = t + self.step
            wait = t - now
        if wait > 0:
            time.sleep(wait)


# ────────────────────────────── 대상 목록 ──────────────────────────────
def load_universe(state_dir, client):
    """(markets, vols, source) — 수집 액션이 방금 쓴 market_history.json 을 우선 쓴다.

    market_history.json 에는 이 회차 `/v1/ticker` 전종목 결과(24h 거래대금 억 단위)가 있으므로
    상위 N 필터에 **추가 API 호출이 필요 없다**(파일럿 §1-2). 20분 넘게 낡았거나 종목이 100개
    미만이면 market/all + ticker 로 직접 만든다(회당 2회 호출).
    """
    hist = read_json(Path(state_dir) / "market_history.json", {}) or {}
    prev = hist.get("prev_snapshot") or {}
    age = None
    pt = parse_iso_epoch(hist.get("prev_time"))
    if pt:
        age = time.time() - pt
    if len(prev) >= 100 and (age is None or age <= 1200):
        markets = sorted(prev.keys())
        vols = {m: float((prev.get(m) or {}).get("vol_억") or 0) * 1e8 for m in markets}
        return markets, vols, "market_history(age=%ss)" % (None if age is None else int(age))

    allm = client.get("/v1/market/all?isDetails=true")
    if not isinstance(allm, list) or not allm:
        raise ValueError("invalid market/all response")
    markets = sorted(m["market"] for m in allm
                     if isinstance(m, dict) and str(m.get("market", "")).startswith("KRW-")
                     and m.get("market_warning") != "CAUTION")
    if not markets:
        raise ValueError("no KRW markets")
    tickers = client.get("/v1/ticker?markets=" + ",".join(markets))
    vols = {}
    for t in tickers or []:
        try:
            vols[t["market"]] = float(t.get("acc_trade_price_24h") or 0)
        except Exception:
            continue
    return markets, vols, "api"


# ────────────────────────────── 피처 계산 ──────────────────────────────
def _q(value, lo=None, hi=None):
    """정수 양자화(반올림 + 상·하한). None 은 NULL 로 남긴다(0 으로 오인 금지)."""
    if value is None:
        return None
    try:
        v = int(round(float(value)))
    except (TypeError, ValueError):
        return None
    if lo is not None and v < lo:
        v = lo
    if hi is not None and v > hi:
        v = hi
    return v


def _f(value, nd=4):
    """잔량(코인 수)은 REAL 로 남긴다 — 정수 양자화하면 소액 알트의 잔량이 0 이 된다."""
    if value is None:
        return None
    try:
        return round(float(value), nd)
    except (TypeError, ValueError):
        return None


def orderbook_rows(ob, ts):
    """`/v1/orderbook` 응답 → micro_5m 호가 열.

    실측 필드: total_bid_size/total_ask_size/orderbook_units[{bid_price,bid_size,ask_price,ask_size}].
    **양방향**: 매수 5단·매도 5단의 잔량(코인)과 원화 깊이, 최우선 1단 잔량, 5단 집중도를 모두 남긴다.
    """
    rows = {}
    for x in ob or []:
        try:
            m = x["market"]
            u = x.get("orderbook_units") or []
            if not u:
                continue
            b5 = sum(float(d["bid_size"]) for d in u[:5])
            a5 = sum(float(d["ask_size"]) for d in u[:5])
            ball = float(x.get("total_bid_size") or sum(float(d["bid_size"]) for d in u))
            aall = float(x.get("total_ask_size") or sum(float(d["ask_size"]) for d in u))
            b1 = float(u[0]["bid_price"])
            a1 = float(u[0]["ask_price"])
            mid = (b1 + a1) / 2.0
            rows[m] = {
                # 불균형(양방향)
                "bar_top5_bp": _q(b5 / a5 * 1e4, 0, 1_000_000) if a5 > 0 else None,
                "bar_all_bp": _q(ball / aall * 1e4, 0, 1_000_000) if aall > 0 else None,
                "spread_bp10": _q((a1 - b1) / mid * 1e4 * 10, 0, 1_000_000) if mid > 0 else None,
                # 매수측
                "bid_size5": _f(b5), "bid_size1": _f(u[0]["bid_size"]),
                "bid_depth5_krw": _q(sum(float(d["bid_price"]) * float(d["bid_size"]) for d in u[:5])),
                "bid_conc5_bp": _q(b5 / ball * 1e4, 0, 10_000) if ball > 0 else None,
                # 매도측(v2)
                "ask_size5": _f(a5), "ask_size1": _f(u[0]["ask_size"]),
                "ask_depth5_krw": _q(sum(float(d["ask_price"]) * float(d["ask_size"]) for d in u[:5])),
                "ask_conc5_bp": _q(a5 / aall * 1e4, 0, 10_000) if aall > 0 else None,
            }
        except Exception:
            continue
    return rows


def trade_features(ticks, anchor_ms):
    """체결 틱 → 300초 창 체결강도. 창은 **스냅숏 시각(anchor) 기준**으로 자른다.

    (파일럿 정정 1건: '마지막 체결 시각' 기준으로 재면 커버리지가 100%로 부풀려진다.)
    """
    if not isinstance(ticks, list) or not ticks:
        return None
    lo = anchor_ms - TICK_WINDOW_S * 1000
    bk = sk = 0.0
    n = 0
    oldest = None
    for t in ticks:
        try:
            tms = int(t["timestamp"])
        except Exception:
            continue
        if oldest is None or tms < oldest:
            oldest = tms
        if tms > anchor_ms or tms < lo:
            continue
        try:
            krw = float(t["trade_price"]) * float(t["trade_volume"])
        except Exception:
            continue
        if t.get("ask_bid") == "BID":
            bk += krw
        elif t.get("ask_bid") == "ASK":
            sk += krw
        n += 1
    tot = bk + sk
    return {
        "buy_ratio_bp": _q(bk / tot * 1e4, 0, 10_000) if tot > 0 else None,
        "net_buy_krw": _q(bk - sk),
        "n_trades": n,
        "tick_span_s": _q((anchor_ms - oldest) / 1000.0) if oldest is not None else None,
    }


# ────────────────────────────── DB ──────────────────────────────
QUOTE_COLS = ("bar_top5_bp", "bar_all_bp", "spread_bp10", "bid_depth5_krw", "bid_conc5_bp")
V2_COLS = (("ask_depth5_krw", "INTEGER"), ("ask_conc5_bp", "INTEGER"),
           ("bid_size5", "REAL"), ("ask_size5", "REAL"),
           ("bid_size1", "REAL"), ("ask_size1", "REAL"))


def open_db(db_path):
    conn = sqlite3.connect(db_path, timeout=5.0, isolation_level=None)
    conn.execute("PRAGMA busy_timeout=5000")
    try:
        # WAL 을 쓰지 않는다: 다른 액션/도구가 **읽기 전용**으로 열 때 -shm 을 만들지 못해 실패하는
        #   문제(upbit_1m.db 에서 2026-11-20 관측)를 피하고, 단일 파일 복사로 백업이 끝나게 한다.
        conn.execute("PRAGMA journal_mode=DELETE")
    except sqlite3.OperationalError:
        pass
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("""CREATE TABLE IF NOT EXISTS micro_5m (
        market TEXT NOT NULL,
        ts INTEGER NOT NULL,
        bar_top5_bp INTEGER, bar_all_bp INTEGER, spread_bp10 INTEGER,
        bid_depth5_krw INTEGER, bid_conc5_bp INTEGER,
        ask_depth5_krw INTEGER, ask_conc5_bp INTEGER,
        bid_size5 REAL, ask_size5 REAL, bid_size1 REAL, ask_size1 REAL,
        buy_ratio_bp INTEGER, net_buy_krw INTEGER, n_trades INTEGER, tick_span_s INTEGER,
        PRIMARY KEY(market, ts)
    ) WITHOUT ROWID""")
    # 하위 호환 마이그레이션: 기존 DB(schema 1)에는 없는 열만 ALTER 로 붙인다(기존 행은 NULL).
    have = {r[1] for r in conn.execute("PRAGMA table_info(micro_5m)")}
    for name, typ in V2_COLS:
        if name not in have:
            try:
                conn.execute("ALTER TABLE micro_5m ADD COLUMN %s %s" % (name, typ))
            except sqlite3.OperationalError:
                pass
    conn.execute("CREATE TABLE IF NOT EXISTS micro_runs ("
                 "run_ts INTEGER PRIMARY KEY, bucket_ts INTEGER, elapsed_ms INTEGER,"
                 "n_ob INTEGER, n_tick_ok INTEGER, n_tick_fail INTEGER, n_rows INTEGER,"
                 "budget_hit INTEGER, note TEXT)")
    conn.execute("CREATE TABLE IF NOT EXISTS micro_meta (key TEXT PRIMARY KEY, value TEXT)")
    return conn


def meta_get(conn, key, default=None):
    row = conn.execute("SELECT value FROM micro_meta WHERE key=?", (key,)).fetchone()
    return row[0] if row else default


def meta_set(conn, key, value):
    conn.execute("INSERT INTO micro_meta(key, value) VALUES(?, ?) "
                 "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))


def save_quotes(db_path, quote_rows, run_ts, ts):
    """호가 행을 **즉시 커밋**한다(체결보다 먼저 — 끊겨도 이 버킷은 남는다)."""
    conn = open_db(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        before = conn.total_changes
        conn.executemany(
            "INSERT OR IGNORE INTO micro_5m (market, ts, bar_top5_bp, bar_all_bp, spread_bp10,"
            " bid_depth5_krw, bid_conc5_bp, ask_depth5_krw, ask_conc5_bp,"
            " bid_size5, ask_size5, bid_size1, ask_size1)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", quote_rows)
        n = conn.total_changes - before
        # 같은 분에 부분 저장(예: 이전 회차가 체결 전에 끊김)이 있으면 남은 열만 채운다.
        conn.executemany(
            "UPDATE micro_5m SET bar_top5_bp=?, bar_all_bp=?, spread_bp10=?, bid_depth5_krw=?,"
            " bid_conc5_bp=?, ask_depth5_krw=?, ask_conc5_bp=?, bid_size5=?, ask_size5=?,"
            " bid_size1=?, ask_size1=? WHERE market=? AND ts=? AND bar_top5_bp IS NULL",
            [(q[2], q[3], q[4], q[5], q[6], q[7], q[8], q[9], q[10], q[11], q[12], q[0], q[1])
             for q in quote_rows])
        conn.execute("INSERT OR REPLACE INTO micro_runs (run_ts, bucket_ts, elapsed_ms, n_ob,"
                     " n_tick_ok, n_tick_fail, n_rows, budget_hit, note)"
                     " VALUES (?,?,?,?,0,0,?,0,'quote-committed')", (run_ts, ts, 0, len(quote_rows), n))
        conn.execute("COMMIT")
        conn.close()
        return n
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass
        raise


# ────────────────────────────── 본체 ──────────────────────────────
def main(argv=None):
    ap = argparse.ArgumentParser(description="업비트 양방향 호가·잔량 + 체결강도 5분 스냅숏 → state/upbit_micro.db")
    ap.add_argument("--state-dir", default=str(Path(__file__).resolve().parent / "state"))
    ap.add_argument("--budget-s", type=float, default=16.0, help="내부 마감(초). check.sh 가 hard timeout - 2 로 넘긴다")
    ap.add_argument("--top-n", type=int, default=100, help="체결강도 수집 종목 수(당일 거래대금 상위)")
    ap.add_argument("--count", type=int, default=200, help="종목당 체결 틱 요청 수(최대 500)")
    ap.add_argument("--rps", type=float, default=8.0, help="체결 요청 레이트(업비트 한도 10/초)")
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--retain-days", type=int, default=30)
    ap.add_argument("--skip-ticks", action="store_true", help="호가·잔량만 받는다(좁은 예산 회차)")
    ap.add_argument("--bucket-ts", type=int, default=None, help="앞 단계와 같은 버킷으로 묶을 때 지정")
    ap.add_argument("--quiet", action="store_true", help="성공 시 stdout 1줄 JSON 만")
    args = ap.parse_args(argv)

    t0 = time.monotonic()
    deadline = t0 + max(2.0, args.budget_s)
    state_dir = Path(args.state_dir).resolve()
    db_path = state_dir / "upbit_micro.db"
    state_dir.mkdir(parents=True, exist_ok=True)

    now = time.time()
    run_ts = int(now)
    anchor_ms = int(now * 1000)
    ts = int(now // 60 * 60) if args.bucket_ts is None else int(args.bucket_ts)

    client = Client(timeout=8.0)
    result = {"schema": SCHEMA_VERSION, "ok": False, "bucket_ts": ts, "bucket_kst": iso_kst(ts),
              "elapsed_s": 0.0, "n_ob": 0, "n_tick_ok": 0, "n_tick_fail": 0, "n_rows": 0,
              "budget_hit": 0, "stage": "start", "errors": []}

    def _left():
        return deadline - time.monotonic()

    # 같은 분에 이미 적재된 정도를 보고 필요한 단계만 돈다.
    #   수동 check 와 예약 회차가 겹칠 때 API 100회·14초를 다시 쓰지 않는다(2026-11-27 20:48:09·20:48:58 실측).
    have_quote = have_tick = 0
    try:
        _c0 = sqlite3.connect(db_path, timeout=3.0)
        have_quote = _c0.execute("SELECT COUNT(*) FROM micro_5m WHERE ts=? AND bar_top5_bp IS NOT NULL",
                                 (ts,)).fetchone()[0]
        have_tick = _c0.execute("SELECT COUNT(*) FROM micro_5m WHERE ts=? AND buy_ratio_bp IS NOT NULL",
                                (ts,)).fetchone()[0]
        _c0.close()
    except Exception:
        have_quote = have_tick = 0
    need_quote = have_quote < QUOTE_MIN_ROWS
    need_tick = (not args.skip_ticks) and have_tick < TICK_MIN_ROWS
    if not need_quote and not need_tick:
        result.update({"ok": True, "skipped": "dedup", "n_rows": 0, "existing_rows": have_quote,
                       "existing_ticks": have_tick, "targets": 0})
        try:      # 건너뛴 회차도 로그에 1줄 남긴다(관측성).
            with open(state_dir / "micro_collect.log", "a", encoding="utf-8") as fh:
                fh.write("%s\tts=%s\tskipped=dedup(existing=%d,tick=%d)\t0.0s\n" % (
                    iso_kst(int(now)), iso_kst(ts), have_quote, have_tick))
        except Exception:
            pass
        print(json.dumps(result, ensure_ascii=False))
        return 0

    try:
        markets, vols, src = load_universe(state_dir, client)
    except Exception as exc:
        result["errors"].append("universe:%s" % type(exc).__name__)
        print(json.dumps(result, ensure_ascii=False))
        return 2

    # ① 호가 전종목 — 1회 호출(전종목). **받자마자 커밋**(이 회차가 끊겨도 잔량은 남는다).
    ob_feats = {}
    if need_quote:
        try:
            ob = client.get("/v1/orderbook?markets=" + ",".join(markets))
            if not isinstance(ob, list) or not ob:
                raise ValueError("invalid orderbook response")
            ob_feats = orderbook_rows(ob, ts)
        except Exception as exc:
            result["errors"].append("orderbook:%s" % type(exc).__name__)
        result["n_ob"] = len(ob_feats)
        if ob_feats:
            quote_rows = [(m, ts, o.get("bar_top5_bp"), o.get("bar_all_bp"), o.get("spread_bp10"),
                           o.get("bid_depth5_krw"), o.get("bid_conc5_bp"),
                           o.get("ask_depth5_krw"), o.get("ask_conc5_bp"),
                           o.get("bid_size5"), o.get("ask_size5"),
                           o.get("bid_size1"), o.get("ask_size1"))
                          for m, o in ((mm, ob_feats.get(mm)) for mm in markets) if o]
            try:
                result["n_rows"] = save_quotes(db_path, quote_rows, run_ts, ts)
                result["stage"] = "quote"
            except Exception as exc:
                result["errors"].append("db_quote:%s" % type(exc).__name__)
    else:
        result["stage"] = "quote-existing"

    # ② 체결강도 — 당일 거래대금 상위 N(스테이블코인 제외), 8rps·6동시. 남은 시간 안에서만.
    ranked = [m for m, _ in sorted(vols.items(), key=lambda kv: kv[1], reverse=True)
              if m not in EXCLUDE_TICK and m in set(markets)]
    targets = ranked[:max(0, args.top_n)] if need_tick else []
    bucket = RateBucket(args.rps)
    local = threading.local()
    trade_feats = {}
    fail = [0]
    fail_msgs = []
    guard = threading.Lock()
    time_up = [False]

    def job(m):
        if _STOP.is_set() or time.monotonic() >= deadline:
            with guard:
                time_up[0] = True
            return
        c = getattr(local, "client", None)
        if c is None:
            c = Client(timeout=6.0)
            local.client = c
        bucket.take()
        left = deadline - time.monotonic()
        if left <= 1.2:                      # 남은 시간이 없으면 요청을 걸지 않는다
            with guard:
                time_up[0] = True
            return
        try:
            ticks = c.get("/v1/trades/ticks?market=%s&count=%d" % (m, args.count),
                          timeout=min(4.0, left))
            f = trade_features(ticks, anchor_ms)
            if f is not None:
                with guard:
                    trade_feats[m] = f
        except Exception as exc:
            with guard:
                fail[0] += 1
                if len(fail_msgs) < 2:
                    fail_msgs.append("%s:%s" % (m, type(exc).__name__))

    if targets:
        try:
            with ThreadPoolExecutor(max_workers=max(1, args.workers)) as ex:
                list(ex.map(job, targets))
        except Exception as exc:
            result["errors"].append("trades:%s" % type(exc).__name__)
    result["n_tick_ok"] = len(trade_feats)
    result["n_tick_fail"] = fail[0]
    result["budget_hit"] = 1 if time_up[0] else 0
    if result["n_tick_ok"]:
        result["stage"] = "full" if result["n_ob"] else "ticks"
    client.close()

    # ③ 체결강도 저장 — 같은 분 재실행은 UPDATE/INSERT OR IGNORE 로 중복이 없다.
    conn = None
    inserted = 0
    updated = 0
    upd_rows = [(f.get("buy_ratio_bp"), f.get("net_buy_krw"), f.get("n_trades"),
                 f.get("tick_span_s"), m, ts) for m, f in trade_feats.items()]
    trade_only_rows = [(m, ts, f.get("buy_ratio_bp"), f.get("net_buy_krw"), f.get("n_trades"),
                        f.get("tick_span_s")) for m, f in trade_feats.items() if m not in ob_feats]
    try:
        conn = open_db(db_path)
        conn.execute("BEGIN IMMEDIATE")
        before = conn.total_changes
        if upd_rows:
            conn.executemany("UPDATE micro_5m SET buy_ratio_bp=?, net_buy_krw=?, n_trades=?,"
                             " tick_span_s=? WHERE market=? AND ts=?", upd_rows)
        updated = max(0, conn.total_changes - before)
        _b2 = conn.total_changes
        if trade_only_rows:
            conn.executemany("INSERT OR IGNORE INTO micro_5m "
                             "(market, ts, buy_ratio_bp, net_buy_krw, n_trades, tick_span_s)"
                             " VALUES (?,?,?,?,?,?)", trade_only_rows)
        inserted = max(0, conn.total_changes - _b2)
        elapsed_s = round(time.monotonic() - t0, 2)
        if result["n_rows"] or inserted:
            prev_rows = int(meta_get(conn, "rows_total", 0) or 0)
            prev_min = meta_get(conn, "min_ts")
            prev_max = meta_get(conn, "max_ts")
            meta_set(conn, "rows_total", prev_rows + result["n_rows"] + inserted)
            meta_set(conn, "min_ts", min(int(prev_min), ts) if prev_min else ts)
            meta_set(conn, "max_ts", max(int(prev_max), ts) if prev_max else ts)
            meta_set(conn, "last_bucket_ts", ts)
        meta_set(conn, "last_run_at", iso_kst(int(now)))
        meta_set(conn, "schema_version", SCHEMA_VERSION)
        conn.execute("INSERT OR REPLACE INTO micro_runs (run_ts, bucket_ts, elapsed_ms, n_ob,"
                     " n_tick_ok, n_tick_fail, n_rows, budget_hit, note) VALUES (?,?,?,?,?,?,?,?,?)",
                     (run_ts, ts, int(elapsed_s * 1000), len(ob_feats), len(trade_feats),
                      fail[0], result["n_rows"] + inserted, 1 if time_up[0] else 0,
                      ("src=%s;targets=%d;stage=%s;err=%s%s" % (
                          src, len(targets), result["stage"], ",".join(result["errors"]),
                          (";" + ",".join(fail_msgs)) if fail_msgs else ""))[:300]))
        # 보관 정리: 7일 넘은 실행로그, 30일 넘은 5분 행(하루 1회만).
        conn.execute("DELETE FROM micro_runs WHERE run_ts < ?", (int(now) - 7 * 86400,))
        kst = datetime.fromtimestamp(now, KST)
        if kst.hour == 4 and kst.minute < 10:
            keep = args.retain_days
            try:
                if db_path.stat().st_size > 400 * 1024 * 1024:
                    keep = 7                     # 크기 안전가드: 400MiB 를 넘으면 7일만 보관
                    result["errors"].append("prune:size_guard")
            except OSError:
                pass
            conn.execute("DELETE FROM micro_5m WHERE ts < ?", (int(now) - keep * 86400,))
        conn.execute("COMMIT")
    except Exception as exc:
        try:
            if conn is not None:
                conn.execute("ROLLBACK")
        except Exception:
            pass
        result["errors"].append("db:%s" % type(exc).__name__)
        result["elapsed_s"] = round(time.monotonic() - t0, 2)
        print(json.dumps(result, ensure_ascii=False))
        return 2

    # ④ 관측용 요약 — 다른 액션·대시보드가 이 파일만 읽으면 현황이 보인다(DB 재조회 없음).
    try:
        db_bytes = db_path.stat().st_size if db_path.exists() else 0
        rows_total = int(meta_get(conn, "rows_total", 0) or 0)
        min_ts = meta_get(conn, "min_ts")
        max_ts = meta_get(conn, "max_ts")
        span_min = ((int(max_ts) - int(min_ts)) // 60) if (min_ts and max_ts) else 0
        # `buckets` 는 **실제 고유 버킷 수**(DB `COUNT(DISTINCT ts)`)다.
        #   종전 식 (최근−최초)/60+1 은 수집이 비었던 분까지 메운 '분 스팬'이라 실제보다 부풀었다
        #   (실측 2026-11-28 00:31: 스팬 225 vs 실제 52 — 회차 간격이 5분인데 1분 격자로 셈).
        buckets = None
        try:
            buckets = int(conn.execute("SELECT COUNT(DISTINCT ts) FROM micro_5m").fetchone()[0])
        except Exception as exc:
            result["errors"].append("stats_buckets:%s" % type(exc).__name__)
        # 양방향 잔량 커버리지 — 이번 회차에 매수·매도 5단 잔량이 모두 들어간 마켓 수.
        both5 = None
        try:
            both5 = int(conn.execute("SELECT COUNT(*) FROM micro_5m WHERE ts=? AND bid_size5 IS NOT NULL"
                                     " AND ask_size5 IS NOT NULL", (ts,)).fetchone()[0])
        except Exception as exc:
            result["errors"].append("stats_both5:%s" % type(exc).__name__)
        # 최근 연속 버킷 공백(5분 격자 대비) — 하트비트 없이도 요약 파일만 보고 판정 가능.
        gap_max = None
        try:
            _ts_rows = [int(r[0]) for r in conn.execute(
                "SELECT DISTINCT ts FROM micro_5m ORDER BY ts DESC LIMIT 288").fetchall()]
            if len(_ts_rows) > 1:
                gap_max = max(_ts_rows[i] - _ts_rows[i + 1] for i in range(len(_ts_rows) - 1))
        except Exception:
            pass
        stats = {
            "schema": SCHEMA_VERSION,
            "generated_at": iso_kst(int(now)),
            "db": "state/upbit_micro.db",
            "db_bytes": db_bytes,
            "rows_total": rows_total,
            "buckets": buckets,
            "span_min": span_min,
            "first_bucket_kst": iso_kst(int(min_ts)) if min_ts else None,
            "last_bucket_kst": iso_kst(int(max_ts)) if max_ts else None,
            "both5_rows_this_bucket": both5,
            "recent_bucket_gap_max_s": gap_max,
            "last_run": {
                "bucket_kst": result["bucket_kst"], "n_ob": len(ob_feats),
                "n_tick_ok": len(trade_feats), "n_tick_fail": fail[0],
                "n_rows": result["n_rows"] + inserted, "budget_hit": 1 if time_up[0] else 0,
                "stage": result["stage"], "tick_fail_msgs": fail_msgs,
                "elapsed_s": round(time.monotonic() - t0, 2),
                "top_n": args.top_n, "tick_window_s": TICK_WINDOW_S, "universe": len(markets),
                "source": src, "errors": result["errors"],
            },
        }
        write_json_atomic(state_dir / "upbit_micro_stats.json", stats)
    except Exception as exc:
        result["errors"].append("stats:%s" % type(exc).__name__)
        db_bytes = 0
        rows_total = 0
    finally:
        try:
            conn.close()
        except Exception:
            pass

    try:
        with open(state_dir / "micro_collect.log", "a", encoding="utf-8") as fh:
            fh.write("%s\tts=%s\tob=%d\ttick=%d/%d\tfail=%d\trows=%d\tbudget_hit=%d\t%.1fs\t%s\n" % (
                iso_kst(int(now)), iso_kst(ts), len(ob_feats), len(trade_feats), len(targets),
                fail[0], result["n_rows"] + inserted, 1 if time_up[0] else 0,
                time.monotonic() - t0, ",".join(result["errors"]) or "ok"))
        if datetime.fromtimestamp(now, KST).minute == 0:
            p = state_dir / "micro_collect.log"
            lines = p.read_text(encoding="utf-8").splitlines()[-500:]
            p.write_text("\n".join(lines) + "\n", encoding="utf-8")
    except Exception:
        pass

    result["ok"] = bool(result["n_rows"] or inserted or updated or ob_feats)
    result["elapsed_s"] = round(time.monotonic() - t0, 2)
    result["db_bytes"] = db_bytes
    result["rows_total"] = rows_total
    result["source"] = src
    result["targets"] = len(targets)
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result["ok"] else 2


if __name__ == "__main__":
    def _on_term(signum, frame):
        # check.sh 의 `timeout` 이 보내는 SIGTERM: 남은 요청을 접고 지금까지를 저장·출력한다.
        _STOP.set()
    try:
        signal.signal(signal.SIGTERM, _on_term)
        signal.signal(signal.SIGINT, _on_term)
    except Exception:
        pass
    try:
        sys.exit(main())
    except SystemExit:
        raise
    except Exception as exc:      # 어떤 예외도 check.sh 종료코드를 흔들지 않는다(호출부가 || true)
        print(json.dumps({"schema": SCHEMA_VERSION, "ok": False,
                          "error": "%s:%s" % (type(exc).__name__, str(exc)[:160])}, ensure_ascii=False))
        sys.exit(2)
