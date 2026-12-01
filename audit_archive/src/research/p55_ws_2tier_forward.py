#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p55_ws_2tier_forward.py — GPT 55차 트랙A (2계층 WS · 연속 안정성 · 실호가 전진연결)

지시(55차 트랙A 항목 1·2·3)
  1  2계층 302종목 WS 수신기
     · 계층1(상시 전종목): 활성 KRW ~300종목 `candle.1m` + `ticker`
     · 계층2(후보·보유 집중): 급등 전조/규칙 후보 또는 가상보유 종목만 동적 `orderbook`(30단·100만원 VWAP)
       + `trade`(체결 방향) 구독·기록
     · 구독 변경 방식(같은 소켓 증분/안전 재구독/2번째 소켓) 중 가장 안정적·무손실인 구조를 실측해 선택
     · 54차 1계층(전종목 candle+orderbook) 대비 수신량(msg/s, KB/s)·디스크(MB/분, GB/일 환산)·
       후보 선정 지연(ms)·CPU·RSS 정량 비교
  2  장시간 연속 안정성: 재연결·진성 손실(무거래 분 분리)·봉 정확도(운영 DB 대조)·CPU·RSS·디스크 증가 실측,
     24시간 연속 실행을 위한 프로세스·재시작·디스크 상한 설계 문서화, 운영 `http_429_total` 전/중/후 비교
  3  실제 WS 기반 전진 손익 원장: `2026-11-22 08:25:00 KST` 이후 신규 P1·P2 신호만,
     신호 시각 이후 **실제 WS 진입 ask VWAP**와 **청산 bid VWAP**가 모두 관측된 가상거래만 `both_sides_observed=1`.
     과거 시뮬레이션(-0.95%)·pre_freeze 백필은 합산하지 않는다.

경계(불변)
  · 운영 3시장 수집기(`📈-업비트-모의투자-분석`), `📊-업비트-전진검증-채점`, D70c, 예산, `forward_trades*`,
    동결모델(`fold_models.pkl`·v16), 모의투자·실거래·운영 원장 **무수정**. `upbit_1m.db`는 `mode=ro`.
  · 예약 액션 등록·주문·예산 변경 없음. 격리 경로 `research/.p55_ws/` 만 쓴다.
  · P1/P2 동결 정의(`.p54_shadow/frozen_prototypes.json`, param_sha256 동일)를 그대로 계승한다.
  · 테스트 PASS 는 수익성 근거가 아니다.

사용
  run      --markets 302 --seconds 280 --tag s1 [--mode second_socket|same_socket] [--resume]
           [--tier2-max 15] [--watch-top 6] [--no-forward]
  analyze  [--tag s1]                 구간 통계·디스크·지연·손실·429·전진 원장 요약
  compare                            54차 1계층(.p54_ws) 원본과 정량 비교표
"""
from __future__ import annotations

import argparse
import asyncio
import gzip
import hashlib
import json
import os
import shutil
import sqlite3
import statistics
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p55_ws"
SESS_ROOT = OUT / "sessions"
LEDGER = OUT / "forward_ws.db"
P54_WS = RES / ".p54_ws"
P54_FROZEN = RES / ".p54_shadow" / "frozen_prototypes.json"
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
CURSOR = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "collector_cursor.json"
KST = timezone(timedelta(hours=9))
UTC = timezone.utc
URL = "wss://api.upbit.com/websocket/v1"

ORDER_KRW = 1_000_000.0
FEE_RT = 0.0010            # 왕복 0.10% (편도 0.05%)
EVAL_START = int(datetime(2026, 11, 22, 8, 25, 0, tzinfo=KST).timestamp())
HOLD_MIN, TP_PCT, SL_PCT = 60, 5.0, -3.0
BUDGET, COOLDOWN_MIN = 15, 60
ROTATE_SEC = 3600          # 로그 1시간 단위 로테이션 → 이전 시간 gzip
RETENTION_H = 72           # 보존 정책(시간)
DISK_CAP_MB = 6000.0       # 세션 디스크 상한(넘으면 원시 호가 → 분 단위 집계로 강등)


def now_kst() -> str:
    return datetime.now(KST).isoformat(timespec="milliseconds")


def iso(ts: int | float) -> str:
    return datetime.fromtimestamp(int(ts), KST).isoformat(timespec="seconds")


def jload(p: Path, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def jsave(p: Path, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, p)


# ════════════════════════════════════════════════════ 프로세스·환경 계측
def proc_cpu_sec() -> float:
    try:
        parts = Path("/proc/self/stat").read_text().split()
        return (int(parts[13]) + int(parts[14])) / os.sysconf("SC_CLK_TCK")
    except Exception:
        return 0.0


def proc_rss_mb() -> float:
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024.0
    except Exception:
        pass
    return 0.0


def cursor_snapshot() -> dict:
    d = jload(CURSOR, {}) or {}
    return {"ts_kst": now_kst(), "http_429_total": d.get("http_429_total"),
            "http_requests_total": d.get("http_requests_total"),
            "last_http_429_count": d.get("last_http_429_count"),
            "last_run_at": d.get("last_run_at"), "total_cycles": d.get("total_cycles")}


def live_krw_markets() -> list[str]:
    with urllib.request.urlopen("https://api.upbit.com/v1/market/all", timeout=10) as r:
        data = json.loads(r.read().decode())
    return [d["market"] for d in data if d["market"].startswith("KRW-")]


def universe(n: int = 302) -> dict:
    live = live_krw_markets()
    con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True)
    ops = sorted(r[0] for r in con.execute("select market from fetch_log"))
    con.close()
    sel = [m for m in ops if m in live]
    new = [m for m in live if m not in ops]
    return {"markets": sel[:n] if n else sel, "ops_universe_n": len(ops), "live_n": len(live),
            "delisted_excluded": [m for m in ops if m not in live], "new_listing_not_in_ops": new}


def sub_msg(types: list[str], codes: list[str], ticket: str) -> str:
    msg = [{"ticket": ticket}]
    for t in types:
        msg.append({"type": t, "codes": codes})
    msg.append({"format": "DEFAULT"})
    return json.dumps(msg)


def book_metrics(units: list[dict], side: str) -> dict:
    """100만원 시장가 체결 시뮬레이션: buy=ask 사다리, sell=bid 사다리."""
    ladder = [(float(u["ask_price"]), float(u["ask_size"])) if side == "buy"
              else (float(u["bid_price"]), float(u["bid_size"])) for u in units]
    remaining, qty, spent, lv = ORDER_KRW, 0.0, 0.0, 0
    for price, size in ladder:
        if price <= 0 or size <= 0:
            continue
        avail = price * size
        take = min(remaining, avail)
        qty += take / price
        spent += take
        remaining -= take
        lv += 1
        if remaining <= 1e-9:
            break
    vwap = spent / qty if qty > 0 else None
    best = ladder[0][0] if ladder else None
    return {"vwap": round(vwap, 8) if vwap else None, "filled_krw": round(spent, 2),
            "unfilled_krw": round(max(0.0, remaining), 2), "levels": lv,
            "slip_bps": round((vwap - best) / best * 1e4, 3) if (vwap and best) else None,
            "best": best, "depth_krw": round(sum(p * s for p, s in ladder if p > 0 and s > 0), 0)}


# ════════════════════════════════════════════════════ 병합 봉(운영 DB 시드 + WS 실시간)
class MergedBars:
    """1분봉 = (운영 DB 3시간 시드) ∪ (WS candle.1m 실측). 같은 봉은 WS 우선.

    `p54_track_b_precursor_chasing.fresh_rows` 가 쓰는 `_db_bars` 를 대체(patch)해
    **특징 정의를 한 줄도 바꾸지 않고** 신선 봉만 WS 로 공급한다.
    """

    def __init__(self, markets: list[str], seed_hours: float = 3.0):
        self.markets = markets
        self.seed_hours = seed_hours
        self.db: dict[str, dict[int, tuple]] = {}
        self.ws: dict[str, dict[int, tuple]] = {}
        self.cache: dict[str, dict | None] = {}
        self.dirty: set[str] = set()
        self.seed_at = 0.0
        self.provenance: dict[str, int] = {}
        self.seed(force=True)

    def seed(self, force: bool = False):
        if not force and time.time() - self.seed_at < 300:
            return
        t0 = time.time()
        lo = datetime.now(KST) - timedelta(hours=self.seed_hours)
        lo_s = lo.strftime("%Y-%m-%dT%H:%M:%S")
        con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True)
        rows = con.execute("select market, ts_kst, open, high, low, close, volume from candles_1m "
                           "where ts_kst>=? order by market, ts_kst", (lo_s,)).fetchall()
        con.close()
        self.db = {}
        for mk, ts_s, o, h, l, c, v in rows:
            t = int(datetime.strptime(ts_s, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())
            self.db.setdefault(mk, {})[t] = (float(o), float(h), float(l), float(c), float(v))
        self.seed_at = time.time()
        self.cache.clear()
        self.provenance["seed_rows"] = len(rows)
        self.provenance["seed_ms"] = round((time.time() - t0) * 1000)

    def add_ws_bar(self, code: str, bar_ts: int, o, h, l, c, v):
        self.ws.setdefault(code, {})[int(bar_ts)] = (float(o), float(h), float(l), float(c), float(v))
        self.dirty.add(code)

    def drop_ws_prefix(self, keep_min: int = 180):
        """오래된 WS 봉은 DB 시드가 커버하므로 메모리에서 정리(실행 24시간 대비)."""
        cut = int(time.time()) - keep_min * 60
        for code in list(self.ws):
            d = self.ws[code]
            for t in [t for t in d if t < cut]:
                del d[t]

    def get(self, code: str) -> dict | None:
        if code not in self.dirty and code in self.cache:
            return self.cache[code]
        merged = dict(self.db.get(code) or {})
        merged.update(self.ws.get(code) or {})
        if len(merged) < 30:
            self.cache[code] = None
            self.dirty.discard(code)
            return None
        ts = np.fromiter(sorted(merged), dtype=np.int64, count=len(merged))
        arr = np.array([merged[t] for t in ts], dtype=np.float64)
        out = {"ts": ts, "open": arr[:, 0], "high": arr[:, 1], "low": arr[:, 2],
               "close": arr[:, 3], "vol": arr[:, 4]}
        self.cache[code] = out
        self.dirty.discard(code)
        return out

    def last_ws_ts(self, code: str) -> int | None:
        d = self.ws.get(code) or {}
        return max(d) if d else None

    def stats(self) -> dict:
        return {"ws_markets": len(self.ws), "ws_bars": sum(len(v) for v in self.ws.values()),
                "db_markets": len(self.db), "db_bars": self.provenance.get("seed_rows"),
                "seed_ms": self.provenance.get("seed_ms")}


# ════════════════════════════════════════════════════ 전진 원장(p55 연동)
class Ledger:
    def __init__(self, path: Path = LEDGER):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.con = sqlite3.connect(str(self.path), timeout=10)
        self.con.execute("PRAGMA journal_mode=WAL")
        self.init()

    def init(self):
        self.con.executescript("""
        CREATE TABLE IF NOT EXISTS prototypes(
          proto_id TEXT PRIMARY KEY, role TEXT, name TEXT, params_json TEXT, param_sha256 TEXT,
          source TEXT, linked_p54_signal_max INTEGER, evaluation_start TEXT, status TEXT, notes TEXT);
        CREATE TABLE IF NOT EXISTS signals(
          id INTEGER PRIMARY KEY AUTOINCREMENT, proto_id TEXT, market TEXT, signal_at INTEGER,
          decision_at INTEGER, phase TEXT, rank_score REAL, rule_score REAL, pre_score REAL, chase REAL,
          gate_pass INT, gate_ws INT, feature_source TEXT, feature_ms REAL, trigger_bar_ws INT,
          tier2_added_at INTEGER, entry_at INTEGER, entry_buy_vwap REAL, entry_fillable INT,
          entry_delay_ms INTEGER, entry_spread_pct REAL, entry_depth_krw REAL,
          exit_at INTEGER, exit_reason TEXT, exit_sell_vwap REAL, exit_fillable INT,
          gross_pct REAL, net_pct REAL, both_sides_observed INT, quote_status TEXT,
          bar_ref_gross_pct REAL, bar_ref_net_pct REAL, bar_ref_note TEXT,
          session TEXT, created_at TEXT, UNIQUE(proto_id, market, signal_at));
        CREATE TABLE IF NOT EXISTS quote_obs(
          id INTEGER PRIMARY KEY AUTOINCREMENT, session TEXT, market TEXT, leg TEXT, observed_at INTEGER,
          best_bid REAL, best_ask REAL, spread_pct REAL, buy_vwap REAL, sell_vwap REAL,
          depth_bid_krw REAL, depth_ask_krw REAL, fillable_1m INT, source TEXT);
        CREATE TABLE IF NOT EXISTS tier2_log(
          id INTEGER PRIMARY KEY AUTOINCREMENT, session TEXT, at_ms INTEGER, at_kst TEXT, action TEXT,
          market TEXT, reason TEXT, bar_close_ts INTEGER, sub_sent_ms INTEGER, first_obs_ms INTEGER,
          latency_ms INTEGER, codes_n INTEGER, version INTEGER);
        CREATE TABLE IF NOT EXISTS runs(id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT, session TEXT,
          stage TEXT, note TEXT);
        """)
        self.con.commit()

    # ── 원형 계승
    def link_prototypes(self) -> dict:
        frozen = jload(P54_FROZEN, {}) or {}
        protos = {p["id"]: p for p in (frozen.get("prototypes") or [])}
        for pid, p in protos.items():
            self.con.execute("""INSERT OR REPLACE INTO prototypes(proto_id, role, name, params_json, param_sha256,
                source, linked_p54_signal_max, evaluation_start, status, notes) VALUES(?,?,?,?,?,?,?,?,?,?)""",
                             (pid, p.get("role"), p.get("name"),
                              json.dumps(p, ensure_ascii=False, sort_keys=True),
                              p.get("param_sha256"), "p54_forward_shadow.frozen_prototypes.json", None,
                              "2026-11-22T08:25:00+09:00", "frozen_forward_linked",
                              "55차 WS 실호가 전진 연결 — 파라미터·해시 동일, 동결 정의 변경 없음"))
        # p54 원장의 최대 signal_at(연결 참조용, 읽기만)
        p54db = RES / ".p54_shadow" / "forward_shadow.db"
        try:
            c2 = sqlite3.connect(f"file:{p54db}?mode=ro", uri=True)
            mx = c2.execute("select max(signal_at) from signals").fetchone()[0]
            c2.close()
            self.con.execute("update prototypes set linked_p54_signal_max=?", (mx,))
        except Exception:
            pass
        self.con.commit()
        return protos

    def today_count(self, proto_id: str, day: int) -> int:
        lo = int(datetime.fromtimestamp(day * 86400 - 9 * 3600, KST).timestamp())
        return self.con.execute("select count(*) from signals where proto_id=? and signal_at>=? and signal_at<?",
                                (proto_id, lo, lo + 86400)).fetchone()[0]

    def last_signal_at(self, proto_id: str, market: str, day: int) -> int | None:
        lo = int(datetime.fromtimestamp(day * 86400 - 9 * 3600, KST).timestamp())
        r = self.con.execute("select max(signal_at) from signals where proto_id=? and market=? "
                             "and signal_at>=? and signal_at<?", (proto_id, market, lo, lo + 86400)).fetchone()
        return r[0] if r and r[0] else None

    def insert_signal(self, row: dict) -> int | None:
        cols = ["proto_id", "market", "signal_at", "decision_at", "phase", "rank_score", "rule_score",
                "pre_score", "chase", "gate_pass", "gate_ws", "feature_source", "feature_ms",
                "trigger_bar_ws", "tier2_added_at", "quote_status", "session", "created_at"]
        vals = [row.get(c) for c in cols]
        cur = self.con.execute(f"INSERT OR IGNORE INTO signals({','.join(cols)}) "
                               f"VALUES({','.join('?' * len(cols))})", vals)
        self.con.commit()
        if cur.rowcount == 0:
            return None
        return cur.lastrowid

    def open_positions(self) -> list[dict]:
        rows = self.con.execute(
            "select id, proto_id, market, signal_at, decision_at, entry_at, entry_buy_vwap, exit_at from signals "
            "where entry_at is not null and exit_at is null order by entry_at").fetchall()
        return [dict(id=r[0], proto_id=r[1], market=r[2], signal_at=r[3], decision_at=r[4],
                     entry_at=r[5], entry_buy_vwap=r[6], exit_at=r[7]) for r in rows]

    def awaiting_entry(self) -> list[dict]:
        rows = self.con.execute(
            "select id, proto_id, market, decision_at from signals where entry_at is null "
            "and (quote_status is null or quote_status like 'awaiting%') order by decision_at").fetchall()
        return [dict(id=r[0], proto_id=r[1], market=r[2], decision_at=r[3]) for r in rows]

    def stats(self) -> dict:
        q = lambda s: self.con.execute(s).fetchone()[0]  # noqa: E731
        return {
            "forward_signals": q("select count(*) from signals where phase='forward'"),
            "pre_freeze_backfill": q("select count(*) from signals where phase='pre_freeze_backfill'"),
            "entry_observed": q("select count(*) from signals where phase='forward' and entry_at is not null"),
            "closed": q("select count(*) from signals where phase='forward' and exit_at is not null"),
            "both_sides_observed": q("select count(*) from signals where phase='forward' "
                                     "and both_sides_observed=1"),
            "quote_obs": q("select count(*) from quote_obs"),
            "tier2_changes": q("select count(*) from tier2_log where action in ('add','rebuild')"),
        }


# ════════════════════════════════════════════════════ 세션(수신기)
class Session:
    def __init__(self, tag: str, markets: list[str], seconds: float, mode: str = "second_socket",
                 tier2_max: int = 15, watch_top: int = 6, forward: bool = True, resume: bool = False):
        self.tag = tag
        self.markets = markets
        self.seconds = seconds
        self.mode = mode
        self.tier2_max = tier2_max
        self.watch_top = watch_top
        self.forward = forward
        self.dir = SESS_ROOT / tag
        for sub in ("events", "segments", "state"):
            (self.dir / sub).mkdir(parents=True, exist_ok=True)
        self.mono0 = time.monotonic()
        self.t0 = time.time()
        self.end_at = self.t0 + seconds
        self.cpu0 = proc_cpu_sec()
        self.rss0 = proc_rss_mb()
        self.cursor_before = cursor_snapshot()
        self.cursor_mid: dict | None = None
        self.cursor_after: dict | None = None
        self.connects = {"tier1": 0, "tier2": 0}
        self.reconnects = {"tier1": 0, "tier2": 0}
        self.conn_events: list[dict] = []
        self.errors: list[dict] = []
        self.msg = {"tier1": {"candle.1m": 0, "ticker": 0, "orderbook": 0, "trade": 0, "error": 0},
                    "tier2": {"candle.1m": 0, "ticker": 0, "orderbook": 0, "trade": 0, "error": 0}}
        self.bytes_by = {"tier1": {"candle.1m": 0, "ticker": 0, "orderbook": 0, "trade": 0, "error": 0, "other": 0},
                         "tier2": {"candle.1m": 0, "ticker": 0, "orderbook": 0, "trade": 0, "error": 0, "other": 0}}
        self.bars: dict[str, dict] = {}
        self.bar_first: dict[tuple, dict] = {}
        self.seen_market_bar: set[str] = set()
        self.last_bar_ts: dict[str, int] = {}
        self.perf: list[dict] = []
        self.last_sig: dict[tuple, str] = {}
        self.dup_bars = 0
        self.book_n = 0
        self.trade_n = 0
        self.ticker_last: dict[str, dict] = {}
        self.tier2: dict[str, dict] = {}
        self.tier2_version = 0
        self.tier2_wanted: dict[str, dict] = {}
        self.tier2_first_obs: dict[str, float] = {}
        self.tier2_connect_ms: list[int] = []
        self.tier2_add_pending = False
        self.attempts_done: dict[int, set] = {}
        self.sig_done: dict[tuple, set] = {}
        self.tier1_connect_ms = None
        self.resumed_from = None
        self.close_lat: list[int] = []
        self.rss_samples: list[float] = []
        self.cpu_samples: list[tuple[float, float]] = []
        self.pending_rounds: dict[int, list[float]] = {}
        self.rounds_done: dict[int, set] = {}
        self.last_round = 0
        self.feature_ms: list[float] = []
        self.forward_stats = {"signals": 0, "rounds": 0, "rows": 0, "skips": 0}
        self.degraded = False
        self.rotate_at = self.t0 + ROTATE_SEC
        self.cur_hour = datetime.fromtimestamp(self.t0, KST).strftime("%Y%m%d_%H")
        self._open_files()
        self.mb = MergedBars(markets)
        self.led = Ledger()
        self.protos = self.led.link_prototypes()
        self.prune_ledger()
        self._patch_tb()
        self.seg_idx = len(list((self.dir / "segments").glob("seg_*.json"))) + 1
        self.state_path = self.dir / "state" / "checkpoint.json"
        if resume:
            self._load_checkpoint()

    # ── 파일(1시간 로테이션)
    def _open_files(self):
        ev = self.dir / "events"
        self.fh = {
            "candle": (ev / f"candles_{self.cur_hour}.jsonl").open("a", encoding="utf-8"),
            "book": (ev / f"book_{self.cur_hour}.jsonl").open("a", encoding="utf-8"),
            "trade": (ev / f"trades_{self.cur_hour}.jsonl").open("a", encoding="utf-8"),
            "tickermin": (ev / f"ticker_min_{self.cur_hour}.jsonl").open("a", encoding="utf-8"),
            "conn": (ev / f"conn_{self.cur_hour}.jsonl").open("a", encoding="utf-8"),
            "tier2": (ev / f"tier2_{self.cur_hour}.jsonl").open("a", encoding="utf-8"),
        }

    def _maybe_rotate(self):
        hour = datetime.now(KST).strftime("%Y%m%d_%H")
        if hour == self.cur_hour:
            return
        old = self.cur_hour
        for f in self.fh.values():
            try:
                f.close()
            except Exception:
                pass
        self.cur_hour = hour
        self._open_files()
        for p in sorted((self.dir / "events").glob(f"*_{old}.jsonl")):
            try:
                with p.open("rb") as src, gzip.open(str(p) + ".gz", "wb", compresslevel=5) as dst:
                    shutil.copyfileobj(src, dst)
                p.unlink()
            except Exception:
                pass
        cutoff = time.time() - RETENTION_H * 3600
        for p in (self.dir / "events").glob("*.jsonl.gz"):
            try:
                if p.stat().st_mtime < cutoff:
                    p.unlink()
            except Exception:
                pass

    def _w(self, kind: str, obj: dict):
        self.fh[kind].write(json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n")

    def disk_mb(self, include_gz: bool = True) -> float:
        tot = 0
        for p in (self.dir / "events").glob("*"):
            try:
                tot += p.stat().st_size
            except Exception:
                pass
        return round(tot / 1e6, 2)

    # ── 54차 특징 코드 재사용(패치)
    def _patch_tb(self):
        os.environ.setdefault("P54TB_REEXEC", "1")
        if str(RES) not in sys.path:
            sys.path.insert(0, str(RES))
        import p54_track_b_precursor_chasing as TB
        self.TB = TB
        TB._db_bars = lambda market, from_kst: self.mb.get(market)
        P, S = TB.build_scores()
        self.S = S
        self.P = P
        self.struct = TB.STRUCT

    # ── 체크포인트(프로세스 재시작 연속성)
    def save_checkpoint(self):
        st = {"at": now_kst(), "tag": self.tag,
              "rounds_done": {str(k): sorted(v) for k, v in self.rounds_done.items()},
              "last_round": self.last_round, "tier2_wanted": self.tier2_wanted,
              "bars": {c: [[int(t), d["o"], d["h"], d["l"], d["c"], d["v"], d.get("ap"), int(d["first_ms"])]
                          for t, d in sorted(bars_.items())][-120:]
                       for c, bars_ in self.bars.items() if bars_}}
        jsave(self.state_path, st)

    def _load_checkpoint(self):
        st = jload(self.state_path) or {}
        for c, rows in (st.get("bars") or {}).items():
            d = self.bars.setdefault(c, {})
            for r in rows:
                d[int(r[0])] = {"o": r[1], "h": r[2], "l": r[3], "c": r[4], "v": r[5], "ap": r[6],
                                "first_ms": int(r[7]), "last_ms": int(r[7]), "n": 1}
                self.mb.add_ws_bar(c, int(r[0]), r[1], r[2], r[3], r[4], r[5])
        self.rounds_done = {int(k): set(v) for k, v in (st.get("rounds_done") or {}).items()}
        self.last_round = int(st.get("last_round") or 0)
        self.resumed_from = st.get("at")

    def prune_ledger(self, hours: int = RETENTION_H):
        """보존 정책: quote_obs 원시 관측은 72시간만 유지(24시간 가동 시 무한 증가 방지)."""
        cut = int(time.time()) - hours * 3600
        try:
            n = self.led.con.execute("delete from quote_obs where observed_at < ?", (cut,)).rowcount
            self.led.con.execute("delete from tier2_log where at_ms < ?", (cut * 1000,))
            self.led.con.commit()
            self.pruned_quote_obs = n
        except Exception:
            pass

    # ── 공통
    def keep(self) -> bool:
        return time.monotonic() - self.mono0 < self.seconds

    def on_conn(self, tier: str, attempt: int, why: str = ""):
        self.connects[tier] += 1
        if attempt > 1:
            self.reconnects[tier] += 1
        rec = {"ts_kst": now_kst(), "mono": round(time.monotonic() - self.mono0, 3), "tier": tier,
               "attempt": attempt, "why": why, "codes": len(self.markets) if tier == "tier1" else len(self.tier2)}
        self.conn_events.append(rec)
        self._w("conn", rec)

    def handle_err(self, tier: str, raw) -> bool:
        """구독 오류 → 문제 코드/타입 제거, 재구독 필요 여부 반환."""
        try:
            m = json.loads(raw)
        except Exception:
            return False
        err = m.get("error") or {}
        text = str(err.get("message") or "")
        self.msg[tier]["error"] += 1
        import re
        mm = re.search(r"(KRW-[A-Z0-9]+)", text)
        action = None
        if mm:
            for d in (self.tier2, self.tier2_wanted):
                d.pop(mm.group(1), None)
            action = f"drop_code:{mm.group(1)}"
        self.errors.append({"ts_kst": now_kst(), "tier": tier, "error": err, "action": action})
        return True

    # ── 계층1: candle.1m + ticker (전종목)
    def handle_tier1(self, raw):
        tier = "tier1"
        n = len(raw)
        self.bytes_by[tier]["other"] += n
        try:
            m = json.loads(raw)
        except Exception:
            return
        if "error" in m:
            self.handle_err(tier, raw)
            return
        typ = m.get("type")
        if typ not in self.msg[tier]:
            return
        self.msg[tier][typ] += 1
        self.bytes_by[tier]["other"] -= n
        self.bytes_by[tier][typ] += n
        if typ == "candle.1m":
            self._candle(m)
        elif typ == "ticker":
            self.ticker_last[m["code"]] = {"p": m.get("trade_price"), "ms": m.get("market_state"),
                                           "ap24": m.get("acc_trade_price_24h"), "t": m.get("timestamp")}

    def _candle(self, m):
        now = time.time()
        code, bar_utc = m["code"], m["candle_date_time_utc"]
        bar_ts = int(datetime.strptime(bar_utc, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC).timestamp())
        close_ts = bar_ts + 60
        recv_ms = int(now * 1000)
        o, h, l, c = m["opening_price"], m["high_price"], m["low_price"], m["trade_price"]
        v, ap = m.get("candle_acc_trade_volume"), m.get("candle_acc_trade_price")
        sig = hashlib.sha1(json.dumps([o, h, l, c, v, ap], sort_keys=True).encode()).hexdigest()[:16]
        d = self.bars.setdefault(code, {})
        prev = d.get(bar_ts)
        if prev is None:
            d[bar_ts] = {"o": o, "h": h, "l": l, "c": c, "v": v, "ap": ap, "first_ms": recv_ms,
                         "last_ms": recv_ms, "n": 1}
            prev_ts = self.last_bar_ts.get(code)
            self.last_bar_ts[code] = bar_ts
            first_of_market = code not in self.seen_market_bar
            self.seen_market_bar.add(code)
            self.bar_first[(code, bar_ts)] = {"lat": recv_ms - close_ts * 1000, "st": m.get("stream_type")}
            if prev_ts is not None and bar_ts == prev_ts + 60 and not first_of_market:
                self.close_lat.append(recv_ms - (prev_ts + 60) * 1000)
        else:
            prev.update({"h": h, "l": l, "c": c, "v": v, "ap": ap, "last_ms": recv_ms})
            prev["n"] += 1
            if self.last_sig.get((code, bar_ts)) == sig:
                self.dup_bars += 1
        self.last_sig[(code, bar_ts)] = sig
        self.mb.add_ws_bar(code, bar_ts, o, h, l, c, v)
        self._w("candle", {"t": recv_ms, "c": code, "b": bar_ts, "st": m.get("stream_type"),
                           "o": o, "h": h, "l": l, "p": c, "v": v, "ap": ap, "sig": sig})

    # ── 계층2: orderbook + trade (후보·보유)
    def handle_tier2(self, raw):
        tier = "tier2"
        n = len(raw)
        self.bytes_by[tier]["other"] += n
        try:
            m = json.loads(raw)
        except Exception:
            return
        if "error" in m:
            self.handle_err(tier, raw)
            return
        typ = m.get("type")
        if typ not in self.msg[tier]:
            return
        self.msg[tier][typ] += 1
        self.bytes_by[tier]["other"] -= n
        self.bytes_by[tier][typ] += n
        if typ == "orderbook":
            self._orderbook(m)
        elif typ == "trade":
            self._trade(m)

    def _orderbook(self, m):
        now = time.time()
        code = m["code"]
        units = m.get("orderbook_units") or []
        ask, bid = book_metrics(units, "buy"), book_metrics(units, "sell")
        recv_ms = int(now * 1000)
        ex = m.get("timestamp")
        spread = ((ask["best"] - bid["best"]) / ((ask["best"] + bid["best"]) / 2) * 1e4) if (ask["best"] and bid["best"]) else None
        self.book_n += 1
        self.tier2_first_obs.setdefault(code, now)
        self._w("book", {"t": recv_ms, "c": code, "ex": ex, "ba": ask["best"], "bb": bid["best"],
                         "spr": round(spread, 3) if spread is not None else None,
                         "bvw": ask["vwap"], "svw": bid["vwap"], "afk": ask["filled_krw"],
                         "bfk": bid["filled_krw"], "ada": ask["depth_krw"], "bda": bid["depth_krw"],
                         "alv": ask["levels"], "blv": bid["levels"]})
        self.led.con.execute("""INSERT INTO quote_obs(session, market, leg, observed_at, best_bid, best_ask,
            spread_pct, buy_vwap, sell_vwap, depth_bid_krw, depth_ask_krw, fillable_1m, source)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                             (self.tag, code, (self.tier2.get(code) or {}).get("reason", "watch"),
                              int(recv_ms // 1000), bid["best"], ask["best"],
                              round(spread / 100.0, 5) if spread is not None else None, ask["vwap"], bid["vwap"],
                              bid["depth_krw"], ask["depth_krw"], int(ask["filled_krw"] >= ORDER_KRW - 1.0),
                              "upbit_ws_orderbook"))
        self._update_forward_on_quote(code, recv_ms, ask, bid, spread)

    def _trade(self, m):
        now = time.time()
        code = m["code"]
        self.trade_n += 1
        self._w("trade", {"t": int(now * 1000), "c": code, "ts": m.get("trade_timestamp"),
                          "p": m.get("trade_price"), "v": m.get("trade_volume"),
                          "ab": m.get("ask_bid"), "seq": m.get("sequential_id")})

    # ── 전진 원장 갱신(호가 관측 즉시)
    def _update_forward_on_quote(self, code, recv_ms, ask, bid, spread):
        if not self.forward:
            return
        tsec = recv_ms // 1000
        # 1) 진입 대기 신호 → 결정시각 이후 첫 관측을 진입으로 확정
        for s in self.led.awaiting_entry():
            if s["market"] != code or tsec < s["decision_at"]:
                continue
            delay = int(recv_ms - s["decision_at"] * 1000)
            if delay > 180_000:
                self.led.con.execute("update signals set quote_status='entry_unobserved' where id=?", (s["id"],))
                continue
            if not ask["vwap"]:
                continue
            self.led.con.execute("""update signals set entry_at=?, entry_buy_vwap=?, entry_fillable=?,
                entry_delay_ms=?, entry_spread_pct=?, entry_depth_krw=?, quote_status='entry_observed'
                where id=?""", (tsec, ask["vwap"], int(ask["filled_krw"] >= ORDER_KRW - 1.0), delay,
                                round(spread / 100.0, 5) if spread is not None else None, ask["depth_krw"], s["id"]))
            self.tier2_wanted.setdefault(code, {})["reason"] = "holding"
        # 2) 보유 → 청산(take-profit/stop-loss/만기) bid VWAP 관측
        for p in self.led.open_positions():
            if p["market"] != code:
                continue
            e = p["entry_buy_vwap"]
            if not e or not bid["vwap"]:
                continue
            gross = (bid["vwap"] / e - 1.0) * 100.0
            reason = None
            if gross <= SL_PCT:
                reason = "stop"
            elif gross >= TP_PCT:
                reason = "target"
            elif tsec >= int(p["entry_at"]) + HOLD_MIN * 60:
                reason = "timeout"
            if reason:
                net = round(gross - FEE_RT * 100.0, 4)
                self.led.con.execute("""update signals set exit_at=?, exit_reason=?, exit_sell_vwap=?,
                    exit_fillable=?, gross_pct=?, net_pct=?, both_sides_observed=1, quote_status='both_sides'
                    where id=?""", (tsec, reason, bid["vwap"], int(bid["filled_krw"] >= ORDER_KRW - 1.0),
                                    round(gross, 4), net, p["id"]))
                self.tier2_wanted.pop(code, None)
        self.led.con.commit()

    # ── 계층2 목표 집합 갱신
    def set_tier2(self, why: str, bar_close_ts: int | None = None) -> int:
        want = {m: v for m, v in self.tier2_wanted.items() if m in self.markets}
        if len(want) > self.tier2_max:
            items = sorted(want.items(), key=lambda kv: -float(kv[1].get("score", 0.0)))[: self.tier2_max]
            want = dict(items)
        added, removed = set(), set()
        if set(want) != set(self.tier2):
            added = set(want) - set(self.tier2)
            removed = set(self.tier2) - set(want)
            self.tier2 = want
            self.tier2_version += 1
            sub_ms = int(time.time() * 1000)
            for mk in sorted(added):
                self.tier2_first_obs.pop(mk, None)
                self.led.con.execute(
                    """INSERT INTO tier2_log(session, at_ms, at_kst, action, market, reason,
                       bar_close_ts, sub_sent_ms, codes_n, version) VALUES(?,?,?,?,?,?,?,?,?,?)""",
                    (self.tag, sub_ms, now_kst(), "add", mk, want[mk].get("reason", why),
                     bar_close_ts, sub_ms, len(want), self.tier2_version))
                self._w("tier2", {"t": sub_ms, "a": "add", "m": mk, "r": want[mk].get("reason", why),
                                  "bc": bar_close_ts, "n": len(want), "v": self.tier2_version})
            for mk in sorted(removed):
                self.led.con.execute(
                    """INSERT INTO tier2_log(session, at_ms, at_kst, action, market, reason,
                       codes_n, version) VALUES(?,?,?,?,?,?,?,?)""",
                    (self.tag, sub_ms, now_kst(), "drop", mk, "no_longer_needed",
                     len(want), self.tier2_version))
                self._w("tier2", {"t": sub_ms, "a": "drop", "m": mk, "n": len(want),
                                  "v": self.tier2_version})
            self.led.con.commit()
        return len(added)

    def mark_first_obs(self):
        """구독 후 첫 호가 도착 → 후보 선정 지연 확정."""
        for mk, first in list(self.tier2_first_obs.items()):
            row = self.led.con.execute("select id, sub_sent_ms, bar_close_ts from tier2_log where session=? "
                                       "and market=? and action='add' and first_obs_ms is null "
                                       "order by id desc limit 1", (self.tag, mk)).fetchone()
            if not row:
                continue
            lat = int(first * 1000) - int(row[1] or 0)
            bar_lat = int(first * 1000) - int(row[2] or 0) * 1000 if row[2] else None
            self.led.con.execute("update tier2_log set first_obs_ms=?, latency_ms=? where id=?",
                                 (int(first * 1000), bar_lat, row[0]))
            self.tier2_first_obs.pop(mk, None)
        self.led.con.commit()


# ════════════════════════════════════════════════════ 루프
async def tier1_loop(sess: Session):
    from websockets.asyncio.client import connect
    attempt, backoff = 0, 0.5
    while sess.keep():
        attempt += 1
        t_conn = time.time()
        try:
            async with connect(URL, open_timeout=10, close_timeout=2, max_size=None,
                               ping_interval=20, ping_timeout=20) as ws:
                await ws.send(sub_msg(["candle.1m", "ticker"], sess.markets, f"p55-t1-{sess.tag}-{attempt}"))
                sess.on_conn("tier1", attempt)
                sess.tier1_connect_ms = round((time.time() - t_conn) * 1000)
                last_rx = time.time()
                last_tick = time.time()
                while sess.keep():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=0.2)
                        last_rx = time.time()
                        sess.handle_tier1(raw)
                    except asyncio.TimeoutError:
                        pass
                    if time.time() - last_rx > 45:
                        raise TimeoutError("tier1 no message 45s")
                    if time.time() - last_tick >= 60:
                        last_tick = time.time()
                        sess._w("tickermin", {"t": int(time.time() * 1000), "n": len(sess.ticker_last),
                                              "s": sess.ticker_last, "bars": len(sess.bars)})
                        sess.mb.drop_ws_prefix()
                        sess.save_checkpoint()
                    sess._maybe_rotate()
                    if sess.mode == "same_socket" and sess.tier2_add_pending:
                        sess.tier2_add_pending = False
                        codes = sorted(sess.tier2)
                        if codes:
                            try:
                                await ws.send(sub_msg(["orderbook", "trade"], codes,
                                                      f"p55-t1-t2-{sess.tag}-{int(time.time())}"))
                                for mk in codes:
                                    sess.led.con.execute(
                                        "insert into tier2_log(session, at_ms, at_kst, action, market, reason, "
                                        "sub_sent_ms, codes_n, version) values(?,?,?,?,?,?,?,?,?)",
                                        (sess.tag, int(time.time() * 1000), now_kst(), "add", mk,
                                         (sess.tier2.get(mk) or {}).get("reason", "incr"), int(time.time() * 1000),
                                         len(codes), sess.tier2_version))
                                sess.led.con.commit()
                            except Exception as e:  # noqa: BLE001
                                sess.errors.append({"ts_kst": now_kst(), "tier": "tier1",
                                                    "error": f"incremental_sub_fail {e}"})
                return
        except Exception as e:  # noqa: BLE001
            rec = {"ts_kst": now_kst(), "tier": "tier1", "why": f"{type(e).__name__}: {e}"[:200],
                   "backoff": backoff}
            sess.conn_events.append(rec)
            sess._w("conn", {"reconnect_after_error": rec})
            if not sess.keep():
                return
            await asyncio.sleep(backoff)
            backoff = min(5.0, backoff * 2)
        else:
            backoff = 0.5


async def tier2_loop(sess: Session):
    from websockets.asyncio.client import connect
    backoff = 0.5
    while sess.keep():
        codes = sorted(sess.tier2)
        if not codes:
            sess.tier2_add_pending = True
            await asyncio.sleep(0.5)
            continue
        version = sess.tier2_version
        t_conn = time.time()
        try:
            async with connect(URL, open_timeout=10, close_timeout=2, max_size=None,
                               ping_interval=20, ping_timeout=20) as ws:
                await ws.send(sub_msg(["orderbook", "trade"], codes, f"p55-t2-{sess.tag}-{version}"))
                sess.on_conn("tier2", 1)
                sess.tier2_connect_ms.append(round((time.time() - t_conn) * 1000))
                last_rx = time.time()
                while sess.keep():
                    if sess.tier2_version != version:
                        break
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=0.2)
                        last_rx = time.time()
                        sess.handle_tier2(raw)
                        sess.mark_first_obs()
                    except asyncio.TimeoutError:
                        pass
                    if time.time() - last_rx > 45:
                        raise TimeoutError("tier2 no message 45s")
                if not sess.keep():
                    return
        except Exception as e:  # noqa: BLE001
            if sess.tier2_version != version:
                continue
            rec = {"ts_kst": now_kst(), "tier": "tier2", "why": f"{type(e).__name__}: {e}"[:200],
                   "backoff": backoff}
            sess.conn_events.append(rec)
            sess._w("conn", {"reconnect_after_error": rec})
            if not sess.keep():
                return
            await asyncio.sleep(backoff)
            backoff = min(5.0, backoff * 2)


async def feature_loop(sess: Session):
    """분 마감 후 2패스(+5s, +35s, +70s) 신선 특징 평가 → P1/P2 신호 → 계층2 승격."""
    while sess.keep():
        now = time.time()
        cur = int(now // 60) * 60
        for T in (cur, cur - 60):
            if T >= EVAL_START and T not in sess.pending_rounds and T not in sess.rounds_done:
                sess.pending_rounds[T] = [T + 5.0, T + 35.0, T + 70.0]
                sess.attempts_done[T] = set()
        for T in list(sess.pending_rounds):
            sch = sess.pending_rounds[T]
            done = sess.attempts_done.setdefault(T, set())
            for i, at in enumerate(sch):
                if now >= at and i not in done:
                    done.add(i)
                    try:
                        await evaluate_round(sess, T, i)
                    except Exception as e:  # noqa: BLE001
                        sess.errors.append({"ts_kst": now_kst(), "error": f"feature_round {T}: {e}"[:200]})
            if now > sch[-1] + 5:
                sess.pending_rounds.pop(T, None)
                sess.attempts_done.pop(T, None)
        await asyncio.sleep(2.0)


async def evaluate_round(sess: Session, T: int, attempt: int):
    if not sess.forward:
        return
    t0 = time.monotonic()
    done = sess.rounds_done.setdefault(T, set())
    TB = sess.TB
    mkts = [m for m in sess.markets if (sess.mb.last_ws_ts(m) or 0) >= T - 60]
    mkts = [m for m in mkts if m not in done]
    if not mkts:
        return
    rows = TB.fresh_rows(mkts, np.array([T], dtype=np.int64), iso(T - 3 * 3600))
    sess.forward_stats["rounds"] += 1
    if not rows:
        return
    sc = TB.score_fresh(rows, sess.S)
    sess.forward_stats["rows"] += len(rows)
    feat_ms = round((time.monotonic() - t0) * 1000, 1)
    sess.feature_ms.append(feat_ms)
    day = int((T + 9 * 3600) // 86400)
    done.update(r["market"] for r in rows)
    for pid in ("P1_rule_struct", "P2_natural_rule_chase_demote"):
        lam = 1.0 if pid.startswith("P2") else 0.0
        gate_req = pid.startswith("P1")
        sdone = sess.sig_done.setdefault((T, pid), set())
        cand = [k for k in range(len(rows))
                if sc["rule"][k] >= 1.0 and (bool(sc["gate"][k]) or not gate_req)
                and rows[k]["market"] not in sdone]
        cand.sort(key=lambda k: -(float(sc["rule"][k]) - lam * float(sc["chase"][k])))
        for k in cand:
            mk = rows[k]["market"]
            if mk in sdone:
                continue
            last = sess.led.last_signal_at(pid, mk, day)
            if last is not None and T - last < COOLDOWN_MIN * 60:
                continue
            if sess.led.today_count(pid, day) >= BUDGET:
                break
            extra = {"_lam": lam}
            rc = add_signal(sess, pid, rows[k], sc, k, T, attempt, feat_ms, extra)
            sdone.add(mk)
            if rc is None:
                continue
            sess.forward_stats["signals"] += 1
            sess.tier2_wanted[mk] = {"reason": "signal_wait_entry", "score": float(sc["rule"][k]), "ts": T}
    # 워치(신호 미달 상위 후보) — 후보→상세 호가 지연 측정용
    ks = [k for k in range(len(rows))]
    ks.sort(key=lambda k: -float(sc["rule"][k]))
    for k in ks[: sess.watch_top]:
        mk = rows[k]["market"]
        if mk in sess.tier2_wanted:
            continue
        sess.tier2_wanted[mk] = {"reason": "watch_top_rule", "score": float(sc["rule"][k]), "ts": T}
    # 보유 유지
    for p in sess.led.open_positions():
        sess.tier2_wanted.setdefault(p["market"], {"reason": "holding", "score": 99.0, "ts": T})
    for s in sess.led.awaiting_entry():
        sess.tier2_wanted.setdefault(s["market"], {"reason": "signal_wait_entry", "score": 98.0, "ts": T})
    for mk in list(sess.tier2_wanted):
        v = sess.tier2_wanted[mk]
        if v.get("reason") in ("watch_top_rule", "signal_wait_entry") and T - int(v.get("ts") or 0) > 300:
            sess.tier2_wanted.pop(mk, None)
    added = sess.set_tier2("feature_round", T)
    if sess.mode == "same_socket" and added:
        sess.tier2_add_pending = True


def add_signal(sess: Session, pid: str, row: dict, sc: dict, k: int, T: int, attempt: int,
               feat_ms: float, extra: dict) -> int | None:
    """동결 정의로 신호 1건 기록. 진입/청산 호가는 WS 관측으로만 채운다(봉 대체는 참고용 별도 열)."""
    TB = sess.TB
    mk = row["market"]
    lam = extra["_lam"]
    rule = float(sc["rule"][k])
    chase = float(sc["chase"][k])
    rank = rule - lam * chase
    now_ms = int(time.time() * 1000)
    spread_pct = float(sc["spread"][k]) if np.isfinite(sc["spread"][k]) else None
    depth = float(sc["depth"][k]) if np.isfinite(sc["depth"][k]) else None
    gate_ws = None
    if spread_pct is not None and depth is not None:
        gate_ws = int(spread_pct <= sess.struct["spread_max_pct"] and depth >= sess.struct["depth_min_krw"])
    rec = dict(proto_id=pid, market=mk, signal_at=int(T), decision_at=int(now_ms // 1000),
               phase="forward" if T >= EVAL_START else "pre_freeze_backfill",
               rank_score=round(rank, 6), rule_score=round(rule, 6), pre_score=round(float(sc["pre"][k]), 6),
               chase=round(chase, 6), gate_pass=int(bool(sc["gate"][k])), gate_ws=gate_ws,
               feature_source="ws_candle+db_seed", feature_ms=feat_ms,
               trigger_bar_ws=int((sess.mb.last_ws_ts(mk) or 0) >= T - 60),
               tier2_added_at=int(now_ms // 1000), quote_status="awaiting_entry_quote", session=sess.tag,
               created_at=now_kst())
    sid = sess.led.insert_signal(rec)
    if sid is None:
        return None
    # 참고용 봉 기준 손익(집계 금지 — 표에 not_for_aggregation 으로 명시)
    try:
        bars = sess.mb.get(mk)
        tr = TB.fresh_trade(mk, int(now_ms // 1000), bars)
        if tr.get("gross_pct") is not None:
            sess.led.con.execute("update signals set bar_ref_gross_pct=?, bar_ref_net_pct=?, bar_ref_note=? "
                                 "where id=?", (tr.get("gross_pct"),
                                                round(tr["gross_pct"] - TB.FEE_PCT, 4) if tr.get("gross_pct") is not None else None,
                                                "참고용·봉기준 시뮬레이션(집계/승격 제외)", sid))
            sess.led.con.commit()
    except Exception:
        pass
    return sid


async def sampler_loop(sess: Session):
    while sess.keep():
        now = time.time()
        sess.rss_samples.append(proc_rss_mb())
        sess.cpu_samples.append((now, proc_cpu_sec()))
        sess.perf.append({"t": round(now - sess.t0, 1), "rss": round(proc_rss_mb(), 2),
                          "cpu": round(proc_cpu_sec(), 3),
                          "m1": int(sum(sess.msg["tier1"].values())),
                          "m2": int(sum(sess.msg["tier2"].values())),
                          "b1": int(sum(sess.bytes_by["tier1"].values())),
                          "b2": int(sum(sess.bytes_by["tier2"].values())),
                          "disk": sess.disk_mb()})
        if sess.cursor_mid is None and now >= sess.t0 + sess.seconds / 2:
            sess.cursor_mid = cursor_snapshot()
        if sess.disk_mb() > DISK_CAP_MB and not sess.degraded:
            sess.degraded = True
            sess.errors.append({"ts_kst": now_kst(), "error": "disk_cap_reached_degrade"})
            for k in ("book", "trade"):
                try:
                    sess.fh[k].close()
                except Exception:
                    pass
                sess.fh[k] = open(os.devnull, "w")
        await asyncio.sleep(2.0)


async def cancel_tasks(tasks):
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def run_session(sess: Session) -> dict:
    tasks = [asyncio.create_task(tier1_loop(sess)), asyncio.create_task(feature_loop(sess)),
             asyncio.create_task(sampler_loop(sess))]
    if sess.mode == "second_socket":
        tasks.append(asyncio.create_task(tier2_loop(sess)))
    try:
        await asyncio.gather(*[t for t in tasks if t is not None], return_exceptions=True)
    finally:
        await cancel_tasks([t for t in tasks if not t.done()])
        sess.cursor_after = cursor_snapshot()
        for f in sess.fh.values():
            try:
                f.close()
            except Exception:
                pass
        sess.led.con.commit()
    wall = time.time() - sess.t0
    cpu = 0.0
    if len(sess.cpu_samples) >= 2:
        cpu = (sess.cpu_samples[-1][1] - sess.cpu_samples[0][1]) / max(1e-6, sess.cpu_samples[-1][0] - sess.cpu_samples[0][0])
    def pctl(v, q):
        if not v:
            return None
        s = sorted(v)
        return s[min(len(s) - 1, int(round(q / 100 * (len(s) - 1))))]
    lat = sess.close_lat
    seg = {
        "session": sess.tag, "segment": sess.seg_idx, "mode": sess.mode,
        "start_kst": iso(sess.t0), "end_kst": iso(time.time()), "wall_sec": round(wall, 2),
        "markets": len(sess.markets), "tier2_max": sess.tier2_max,
        "msgs": sess.msg, "bytes_by_type": sess.bytes_by,
        "msgs_per_sec": {t: round(sum(sess.msg[t].values()) / max(wall, 1e-6), 2) for t in sess.msg},
        "kbps": {t: round(sum(sess.bytes_by[t].values()) / 1024.0 / max(wall, 1e-6), 1) for t in sess.bytes_by},
        "connects": sess.connects, "reconnects": sess.reconnects,
        "errors": sess.errors[-20:], "conn_events": sess.conn_events[-30:],
        "dup_bar_updates": sess.dup_bars, "book_records": sess.book_n, "trade_records": sess.trade_n,
        "bars_seen": len({k[0] for k in sess.bar_first}), "bar_updates": len(sess.bar_first),
        "close_detect_ms": {"n": len(lat), "median": pctl(lat, 50), "p90": pctl(lat, 90),
                            "max": max(lat) if lat else None,
                            "mean": round(statistics.fmean(lat), 1) if lat else None},
        "cpu_pct_of_core": round(cpu * 100, 2), "cpu_sec": round(cpu * wall, 3),
        "rss_mb_first": round(sess.rss0, 2), "rss_mb_last": round(sess.rss_samples[-1], 2) if sess.rss_samples else None,
        "rss_mb_max": round(max(sess.rss_samples), 2) if sess.rss_samples else None,
        "disk_mb_end": sess.disk_mb(), "disk_degraded": sess.degraded,
        "feature_ms": {"n": len(sess.feature_ms), "median": pctl(sess.feature_ms, 50),
                       "p90": pctl(sess.feature_ms, 90), "max": max(sess.feature_ms) if sess.feature_ms else None},
        "forward": dict(sess.forward_stats), "tier2_final": sorted(sess.tier2),
        "tier2_connects": len(sess.tier2_connect_ms),
        "tier2_connect_ms": pctl(sess.tier2_connect_ms, 50),
        "perf_series": sess.perf[:: 10][:400],
        "merged_bars": sess.mb.stats(), "resumed_from": getattr(sess, "resumed_from", None),
        "cursor_before": sess.cursor_before, "cursor_mid": sess.cursor_mid, "cursor_after": sess.cursor_after,
        "tier2_n": len(sess.tier2),
    }
    jsave(sess.dir / "segments" / f"seg_{sess.seg_idx:03d}.json", seg)
    sess.save_checkpoint()
    print(json.dumps({k: seg[k] for k in ("session", "segment", "wall_sec", "markets", "msgs_per_sec", "kbps",
                                          "connects", "reconnects", "book_records", "dup_bar_updates",
                                          "close_detect_ms", "cpu_pct_of_core", "rss_mb_last", "disk_mb_end",
                                          "feature_ms", "forward", "tier2_final")}, ensure_ascii=False, indent=1))
    return seg


# ════════════════════════════════════════════════════ 분석
def pctl(v, q):
    if not v:
        return None
    s = sorted(v)
    return s[min(len(s) - 1, int(round(q / 100 * (len(s) - 1))))]


def _load_session_events(tag: str) -> dict:
    d = SESS_ROOT / tag
    ev = d / "events"
    files = sorted(ev.glob("*.jsonl")) + sorted(ev.glob("*.jsonl.gz"))
    out = {}
    def rows(prefix):
        for p in files:
            if not p.name.startswith(prefix):
                continue
            op = gzip.open if p.suffix == ".gz" else open
            with op(p, "rt", encoding="utf-8") as f:
                for line in f:
                    try:
                        yield json.loads(line)
                    except Exception:
                        continue
    out["candle"] = list(rows("candles_"))
    out["book"] = list(rows("book_"))
    out["trade"] = list(rows("trades_"))
    out["tier2"] = list(rows("tier2_"))
    out["conn"] = list(rows("conn_"))
    out["tickermin"] = list(rows("ticker_min_"))
    out["segments"] = [jload(p) for p in sorted((d / "segments").glob("seg_*.json"))]
    return out


def analyze_session(tag: str) -> dict:
    d = SESS_ROOT / tag
    ev = _load_session_events(tag)
    segs = [s for s in ev["segments"] if s]
    if not segs:
        return {"session": tag, "error": "no segments"}
    t0 = int(datetime.strptime(segs[0]["start_kst"], "%Y-%m-%dT%H:%M:%S%z").timestamp())
    t1 = int(datetime.strptime(segs[-1]["end_kst"], "%Y-%m-%dT%H:%M:%S%z").timestamp())
    wall = max(1, t1 - t0)
    # ㅡ 봉 정확도: WS 최종 누적거래량 vs 운영 DB(마감 5분 이상 경과 봉)
    per_bar: dict[tuple, dict] = {}
    for r in ev["candle"]:
        k = (r["c"], r["b"])
        cur = per_bar.get(k)
        if cur is None:
            per_bar[k] = {"first": r["t"], "last": r["t"], "n": 1, "v": r.get("v"), "p": r.get("p"),
                          "sig": r.get("sig"), "st": r.get("st")}
        else:
            cur["last"] = r["t"]; cur["n"] += 1; cur["v"] = r.get("v"); cur["p"] = r.get("p")
    con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True)
    cutoff = t1 - 300
    cmp_n = eq = deficit = 0
    close_cmp_n = close_eq = 0
    deficits = []
    for (code, b), v in per_bar.items():
        if b + 60 > cutoff:
            continue
        row = con.execute("select volume, close from candles_1m where market=? and ts_utc=?",
                          (code, datetime.fromtimestamp(b, UTC).strftime("%Y-%m-%dT%H:%M:00"))).fetchone()
        if row is None or float(row[0]) <= 0:
            continue
        cmp_n += 1
        dv = float(row[0])
        wv = float(v["v"] or 0.0)
        if abs(wv - dv) <= max(1e-9, dv * 1e-6):
            eq += 1
        elif wv < dv:
            deficit += 1
            deficits.append((dv - wv) / dv)
        if v.get("p") is not None:
            close_cmp_n += 1
            if abs(float(v["p"]) - float(row[1])) <= 1e-9:
                close_eq += 1
    # ㅡ 그리드: 무거래 분 vs 진성 손실 (세션 구간·전 종목)
    m_lo = (t0 // 60 + 1) * 60
    m_hi = ((t1 - 90) // 60) * 60
    uni = sorted({c for (c, b) in per_bar})
    cells = obs = no_trade = loss = 0
    loss_sample = []
    tt = m_lo
    while tt <= m_hi:
        ts = datetime.fromtimestamp(tt, UTC).strftime("%Y-%m-%dT%H:%M:00")
        rows = con.execute("select market, volume from candles_1m where ts_utc=? and market in (%s)"
                           % ",".join("?" * len(uni)), (ts, *uni)).fetchall()
        dbv = {r[0]: float(r[1]) for r in rows}
        for c in uni:
            cells += 1
            if (c, tt) in per_bar:
                obs += 1
                continue
            v = dbv.get(c)
            if v is None or v == 0.0:
                no_trade += 1
            else:
                loss += 1
                if len(loss_sample) < 10:
                    loss_sample.append({"code": c, "bar_kst": iso(tt), "db_volume": v})
        tt += 60
    con.close()
    # ㅡ 마감 감지 지연(연속 봉 쌍)
    bars_by: dict[str, list[int]] = {}
    for (c, b) in per_bar:
        bars_by.setdefault(c, []).append(b)
    lats = []
    for c, bs in bars_by.items():
        bs.sort()
        for i in range(len(bs) - 1):
            if bs[i + 1] - bs[i] == 60:
                lats.append(per_bar[(c, bs[i + 1])]["first"] - (bs[i] + 60) * 1000)
    # ㅡ 후보 선정 지연(구독→첫 호가, 봉마감→첫 호가)
    sub_lat, bar_lat = [], []
    for r in ev["tier2"]:
        if r.get("a") != "add":
            continue
        firsts = [b["t"] for b in ev["book"] if b["c"] == r["m"] and b["t"] >= r["t"]]
        if not firsts:
            continue
        f = min(firsts)
        sub_lat.append(f - r["t"])
        if r.get("bc"):
            bar_lat.append(f - int(r["bc"]) * 1000)
    # ㅡ 디스크: 스트림별 크기/분
    stream_bytes = {k: 0 for k in ("candles", "book", "trades", "ticker_min", "conn", "tier2")}
    for p in (d / "events").glob("*"):
        for k in stream_bytes:
            if p.name.startswith(k + "_"):
                try:
                    stream_bytes[k] += p.stat().st_size
                except Exception:
                    pass
                break
    total_mb = sum(stream_bytes.values()) / 1e6
    per_min = total_mb / (wall / 60.0)
    gb_day = per_min * 1440 / 1000.0
    per_min_by = {k: round(v / 1e6 / (wall / 60.0), 4) for k, v in stream_bytes.items()}
    # ㅡ 429
    cb = segs[0].get("cursor_before") or {}
    ca = segs[-1].get("cursor_after") or {}
    cm = [sg.get("cursor_mid") for sg in segs if sg.get("cursor_mid")]
    return {
        "session": tag, "window_kst": [iso(t0), iso(t1)], "wall_sec": wall,
        "segments": len(segs), "mode": segs[-1]["mode"], "markets": segs[-1]["markets"],
        "transport": {
            "msgs_per_sec": {t: round(sum(sum((sg["msgs"][t] or {}).values()) for sg in segs) / wall, 2)
                             for t in ("tier1", "tier2")},
            "msg_breakdown": {t: {k: sum((sg["msgs"][t] or {}).get(k, 0) for sg in segs)
                                  for k in ("candle.1m", "ticker", "orderbook", "trade", "error")}
                              for t in ("tier1", "tier2")},
            "kbps": {t: round(sum(sum((sg["bytes_by_type"][t] or {}).values()) for sg in segs) / 1024.0 / wall, 1)
                     for t in ("tier1", "tier2")},
            "kbps_by_type": {t: {k: round(sum((sg["bytes_by_type"][t] or {}).get(k, 0) for sg in segs) / 1024.0 / wall, 2)
                                 for k in ("candle.1m", "ticker", "orderbook", "trade")}
                             for t in ("tier1", "tier2")},
        },
        "connection": {
            "connects": {t: sum((sg["connects"] or {}).get(t, 0) for sg in segs) for t in ("tier1", "tier2")},
            "reconnects": {t: sum((sg["reconnects"] or {}).get(t, 0) for sg in segs) for t in ("tier1", "tier2")},
            "errors": [e for sg in segs for e in (sg.get("errors") or [])][:15],
            "tier2_changes": len([r for r in ev["tier2"] if r.get("a") in ("add", "drop")]),
            "tier2_adds": len([r for r in ev["tier2"] if r.get("a") == "add"]),
            "tier2_drops": len([r for r in ev["tier2"] if r.get("a") == "drop"]),
        },
        "bars": {
            "per_bar_observed": len(per_bar), "markets_observed": len(bars_by),
            "dup_bar_updates": sum(sg["dup_bar_updates"] for sg in segs),
            "volume_vs_db": {"compared": cmp_n, "exact": eq,
                             "exact_share": round(eq / cmp_n, 5) if cmp_n else None,
                             "ws_lt_db": deficit, "ws_lt_db_share": round(deficit / cmp_n, 5) if cmp_n else None,
                             "median_deficit_pct": round(pctl(deficits, 50) * 100, 3) if deficits else None},
            "close_vs_db": {"compared": close_cmp_n, "exact": close_eq,
                            "exact_share": round(close_eq / close_cmp_n, 5) if close_cmp_n else None},
            "grid": {"cells": cells, "observed": obs, "coverage_rate": round(obs / cells, 5) if cells else None,
                     "no_trade_cells": no_trade, "no_trade_share": round(no_trade / cells, 5) if cells else None,
                     "true_loss_cells": loss, "true_loss_share": round(loss / cells, 5) if cells else None,
                     "effective_excl_no_trade": round(obs / (cells - no_trade), 5) if cells - no_trade > 0 else None,
                     "loss_sample": loss_sample},
        },
        "latency": {
            "close_detect_ms": {"n": len(lats), "median": pctl(lats, 50), "p90": pctl(lats, 90),
                                "max": max(lats) if lats else None,
                                "mean": round(statistics.fmean(lats), 1) if lats else None},
            "candidate_subscribe_ms": {"n": len(sub_lat), "median": pctl(sub_lat, 50), "p90": pctl(sub_lat, 90),
                                       "max": max(sub_lat) if sub_lat else None},
            "bar_close_to_first_book_ms": {"n": len(bar_lat), "median": pctl(bar_lat, 50),
                                           "p90": pctl(bar_lat, 90), "max": max(bar_lat) if bar_lat else None},
            "feature_compute_ms": {"n": sum(sg["feature_ms"]["n"] for sg in segs),
                                   "median": pctl([sg["feature_ms"]["median"] for sg in segs
                                                   if sg["feature_ms"]["median"]], 50),
                                   "max": max([sg["feature_ms"]["max"] or 0 for sg in segs])},
        },
        "resource": {
            "cpu_pct_of_core_mean": round(statistics.fmean([sg["cpu_pct_of_core"] for sg in segs]), 2),
            "rss_mb_max": max(sg["rss_mb_max"] or 0 for sg in segs),
            "rss_mb_last": segs[-1]["rss_mb_last"],
            "rss_growth_mb": round((segs[-1]["rss_mb_last"] or 0) - (segs[0]["rss_mb_first"] or 0), 2),
        },
        "disk": {
            "bytes_by_stream": stream_bytes, "total_mb": round(total_mb, 2),
            "mb_per_min": round(per_min, 3), "gb_per_day_projected": round(gb_day, 2),
            "mb_per_min_by_stream": per_min_by, "cap_mb": DISK_CAP_MB,
            "degraded": any(sg["disk_degraded"] for sg in segs),
            "rotation_sec": ROTATE_SEC, "retention_h": RETENTION_H,
        },
        "currency_429": {
            "before": cb.get("http_429_total"), "mid": (cm[0] if cm else {}).get("http_429_total"),
            "after": ca.get("http_429_total"),
            "last_429_count_after": ca.get("last_http_429_count"),
            "collector_cycles": [cb.get("total_cycles"), ca.get("total_cycles")],
            "collector_last_run_before": cb.get("last_run_at"), "collector_last_run_after": ca.get("last_run_at"),
            "increase": (ca.get("http_429_total") or 0) - (cb.get("http_429_total") or 0),
        },
        "forward": forward_report(),
    }


def forward_report() -> dict:
    led = Ledger()
    st = led.stats()
    led.con.row_factory = sqlite3.Row
    protos = [dict(r) for r in led.con.execute(
        "select proto_id, name, param_sha256, evaluation_start, status from prototypes").fetchall()]
    rows = [dict(zip([c[0] for c in led.con.execute("select * from signals limit 0").description], r))
            for r in led.con.execute("select * from signals where phase='forward' order by signal_at").fetchall()]
    agg = {}
    for p in protos:
        pid = p["proto_id"]
        sub = [r for r in rows if r["proto_id"] == pid]
        closed = [r for r in sub if r["both_sides_observed"] == 1]
        agg[pid] = {
            "name": p["name"], "signals": len(sub),
            "entry_observed": len([r for r in sub if r["entry_at"] is not None]),
            "exit_observed": len(closed),
            "both_sides_trades": len(closed),
            "entry_unobserved": len([r for r in sub if r["quote_status"] == "entry_unobserved"]),
            "open": len([r for r in sub if r["entry_at"] is not None and r["exit_at"] is None]),
            "net_pct_sum_both_sides": round(sum(r["net_pct"] or 0 for r in closed), 4),
            "net_pct_mean_both_sides": round(statistics.fmean([r["net_pct"] for r in closed]), 4) if closed else None,
            "bar_ref_sum": round(sum(r["bar_ref_net_pct"] or 0 for r in sub if r["bar_ref_net_pct"] is not None), 4),
        }
    # 관측일수: 첫 forward 신호/세션 시작 ~ now
    segs = []
    for sd in sorted(SESS_ROOT.glob("*")):
        if sd.name.startswith(("smoke", "unit")):
            continue
        for p in sorted((sd / "segments").glob("seg_*.json")):
            s = jload(p)
            if s:
                segs.append(s)
    if segs:
        lo = min(int(datetime.strptime(sg["start_kst"], "%Y-%m-%dT%H:%M:%S%z").timestamp()) for sg in segs)
        hi = max(int(datetime.strptime(sg["end_kst"], "%Y-%m-%dT%H:%M:%S%z").timestamp()) for sg in segs)
        obs_sec = hi - lo
    else:
        obs_sec = 0
    out = {
        "generated_kst": now_kst(),
        "evaluation_start": "2026-11-22T08:25:00+09:00",
        "observation": {"first_session_start": iso(int(datetime.now(KST).timestamp())) if not segs else iso(lo),
                        "last_session_end": iso(int(datetime.now(KST).timestamp())) if not segs else iso(hi),
                        "observed_hours": round(obs_sec / 3600.0, 3), "observed_days": round(obs_sec / 86400.0, 4)},
        "ledger_stats": st, "per_prototype": agg,
        "signals": rows,
        "aggregation_rule": ("phase='forward'(signal_at>=2026-11-22T08:25:00+09:00)만 집계. "
                             "pre_freeze_backfill·과거 시뮬레이션·bar_ref 는 합산하지 않는다. "
                             "both_sides_observed=1 은 WS ask VWAP(진입)와 bid VWAP(청산)가 모두 관측된 경우뿐"),
        "promotion_gate": {"min_days": 14, "min_priced_forward": 300, "ci_lower_gt": 0.0,
                           "status": "미달 — 승격 없음(표본 0 또는 소수)"},
    }
    jsave(OUT / "forward_report.json", out)
    return out


def compare_54() -> dict:
    """54차 1계층(전종목 candle+orderbook) vs 55차 2계층 정량 비교."""
    base = {}
    for nm in ("stage302", "stage302b"):
        s = jload(P54_WS / f"summary_{nm}.json")
        if not s:
            continue
        d = P54_WS / nm
        size = sum(p.stat().st_size for p in d.glob("*.jsonl"))
        wall = s.get("wall_sec") or 1
        base[nm] = {"wall_sec": wall, "msgs_per_sec": s.get("msgs_per_sec"),
                    "kbps": round(s.get("bytes_per_sec", 0) / 1024.0, 1),
                    "cpu_pct": s.get("cpu_pct_of_core"), "rss_mb": s.get("rss_mb_max"),
                    "book_records": s.get("book_records"), "msgs": s.get("msgs"),
                    "disk_mb": round(size / 1e6, 2), "disk_mb_per_min": round(size / 1e6 / (wall / 60), 3),
                    "disk_gb_per_day": round(size / 1e6 / (wall / 60) * 1440 / 1000, 2),
                    "types": s.get("types")}
    cur = {}
    for sd in sorted(SESS_ROOT.glob("*")):
        a = analyze_session(sd.name) if list((sd / "segments").glob("seg_*.json")) else None
        if a and "error" not in a:
            cur[sd.name] = a
    return {"generated_kst": now_kst(), "p54_one_tier": base, "p55_two_tier": cur}


def replay_window(from_ts: int, to_ts: int, tag: str = "replay") -> dict:
    """세션 개시 이전(EVAL_START~첫 세션) 구간을 **운영 DB 봉으로만** 재생해 규칙 발생 건수를 센다.

    용도: "WS 관측 이전 구간에 신호가 몇 번 났는가"를 정직하게 기록(관측 공백 명시).
    절대 전진 집계에 넣지 않는다(별도 테이블 replay_events, not_for_aggregation=1).
    """
    os.environ.setdefault("P54TB_REEXEC", "1")
    if str(RES) not in sys.path:
        sys.path.insert(0, str(RES))
    import p54_track_b_precursor_chasing as TB
    u = universe(302)
    P, S = TB.build_scores()
    rounds = np.arange((from_ts // 60 + 1) * 60, to_ts, 60, dtype=np.int64)
    rows = TB.fresh_rows(u["markets"], rounds, iso(from_ts - 3 * 3600))
    led = Ledger()
    led.con.execute("""CREATE TABLE IF NOT EXISTS replay_events(session TEXT, from_kst TEXT, to_kst TEXT,
        proto_id TEXT, market TEXT, as_of INTEGER, as_of_kst TEXT, rule REAL, chase REAL, gate_pass INT,
        rank_score REAL, not_for_aggregation INT, note TEXT)""")
    led.con.execute("delete from replay_events where session=?", (tag,))
    out = {"from_kst": iso(from_ts), "to_kst": iso(to_ts), "rounds": int(len(rounds)), "rows": len(rows),
           "per_proto": {}}
    if not rows:
        led.con.commit()
        return out
    sc = TB.score_fresh(rows, S)
    for pid in ("P1_rule_struct", "P2_natural_rule_chase_demote"):
        lam = 1.0 if pid.startswith("P2") else 0.0
        gate_req = pid.startswith("P1")
        ev = [k for k in range(len(rows)) if sc["rule"][k] >= 1.0 and (bool(sc["gate"][k]) or not gate_req)]
        for k in ev:
            led.con.execute("""INSERT INTO replay_events(session, from_kst, to_kst, proto_id, market, as_of,
                as_of_kst, rule, chase, gate_pass, rank_score, not_for_aggregation, note)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                            (tag, iso(from_ts), iso(to_ts), pid, rows[k]["market"], int(rows[k]["as_of"]),
                             iso(int(rows[k]["as_of"])), round(float(sc["rule"][k]), 6),
                             round(float(sc["chase"][k]), 6), int(bool(sc["gate"][k])),
                             round(float(sc["rule"][k]) - lam * float(sc["chase"][k]), 6), 1,
                             "DB 봉 재생 · 예산/쿨다운 미적용 · 전진 집계 제외"))
        by_round = {}
        for k in ev:
            by_round.setdefault(int(rows[k]["as_of"]), []).append(rows[k]["market"])
        out["per_proto"][pid] = {"rule_pass_events": len(ev), "rounds_with_event": len(by_round),
                                 "markets": sorted({rows[k]["market"] for k in ev}),
                                 "gate_pass_events": int(sum(1 for k in ev if bool(sc["gate"][k])))}
    led.con.commit()
    jsave(OUT / "replay_window.json", out)
    print(json.dumps(out, ensure_ascii=False, indent=1)[:2000])
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--tag", required=True)
    r.add_argument("--seconds", type=float, default=280)
    r.add_argument("--markets", type=int, default=302)
    r.add_argument("--mode", default="second_socket", choices=["second_socket", "same_socket"])
    r.add_argument("--tier2-max", type=int, default=15)
    r.add_argument("--watch-top", type=int, default=6)
    r.add_argument("--resume", action="store_true")
    r.add_argument("--no-forward", action="store_true")
    a2 = sub.add_parser("analyze")
    a2.add_argument("--tag", default=None)
    rp = sub.add_parser("replay")
    rp.add_argument("--from", dest="from_kst", required=True)
    rp.add_argument("--to", dest="to_kst", required=True)
    rp.add_argument("--tag", default="pre_session")
    sub.add_parser("compare")
    args = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    if args.cmd == "run":
        u = universe(args.markets)
        jsave(OUT / f"universe_{args.tag}.json", u)
        sess = Session(args.tag, u["markets"], args.seconds, mode=args.mode, tier2_max=args.tier2_max,
                       watch_top=args.watch_top, forward=not args.no_forward, resume=args.resume)
        asyncio.run(run_session(sess))
    elif args.cmd == "analyze":
        tags = [args.tag] if args.tag else [p.name for p in sorted(SESS_ROOT.glob("*"))]
        out = {}
        for t in tags:
            a = analyze_session(t)
            out[t] = a
            print(json.dumps({t: {k: a.get(k) for k in ("window_kst", "transport", "bars", "latency", "resource",
                                                        "disk", "currency_429")}}, ensure_ascii=False, indent=1)[:6000])
        jsave(OUT / "analysis_p55.json", out)
    elif args.cmd == "replay":
        parse = lambda v: int(datetime.strptime(v, "%Y-%m-%dT%H:%M").replace(tzinfo=KST).timestamp())  # noqa: E731
        replay_window(parse(args.from_kst), parse(args.to_kst), args.tag)
    elif args.cmd == "compare":
        c = compare_54()
        jsave(OUT / "compare_54_vs_55.json", c)
        print(json.dumps(c, ensure_ascii=False, indent=1)[:6000])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
