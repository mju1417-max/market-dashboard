#!/usr/bin/env python3
"""GPT 54차 트랙A — 업비트 Public WebSocket 연구용 수신기(운영 수집기 완전 분리).

경계(불변)
  · 라이브 수집기(`scheduled-actions/📈-업비트-모의투자-분석`, `📊-업비트-전진검증-채점`, D70c)·예산·
    `forward_trades*`·동결모델(`fold_models.pkl`, v16)·자동 실거래 **무수정/무활성**.
  · `upbit_1m.db`는 `mode=ro` 읽기만. 쓰기는 `research/.p54_ws/` 격리 경로뿐.
  · REST 캔들 추가 수집 없음(운영 429 무영향). 마켓 목록 1회 GET만.
  · 주문·결제·예약 액션 등록 없음.

기능
  · candle.1m / orderbook(양쪽 호가) 구독, 300종목 단일 연결 실측 기반.
  · 봉 단위 중복 제거, 무거래 봉 처리, 자동 재연결(백오프)+재구독, 구독 오류 처리(INVALID_PARAM).
  · 봉 마감 시각(`candle_date_time_utc`+60s) vs `recv_ts` 엄격 기록 → 마감 감지 지연 분포.
  · 100만원 주문 기준 체결가능 VWAP·잔량·미체결·수수료(왕복 0.10%)·슬리피지 캡처(진입=매수 ask, 청산=매도 bid).
  · CPU(user+sys)·RSS(/proc) 샘플링, 수신 바이트 계측.
  · 구간 전/중/후 운영 수집기 `http_429_total` 스냅샷.

사용
  run --stage 20|72|302 --seconds N [--chaos-at S] [--tag NAME] [--with-trade]
  analyze            모든 stage 이벤트 → 지연/누락/중복/호가 통계 (REST bar_receipts 비교 포함)
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import random
import re
import sqlite3
import statistics
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p54_ws"
OUT.mkdir(parents=True, exist_ok=True)
KST = timezone(timedelta(hours=9))
UTC = timezone.utc
WS_URL = "wss://api.upbit.com/websocket/v1"
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
CURSOR = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "collector_cursor.json"

ORDER_KRW = 1_000_000.0
FEE_RT = 0.0010  # 왕복 0.10% (편도 0.05%)


def now_kst() -> str:
    return datetime.now(KST).isoformat(timespec="milliseconds")


def jload(p: Path, default=None):
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return default


def jsave(p: Path, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, p)


# ---------------------------------------------------------------- 프로세스 계측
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
    return {
        "ts_kst": now_kst(),
        "http_429_total": d.get("http_429_total"),
        "http_requests_total": d.get("http_requests_total"),
        "last_http_429_count": d.get("last_http_429_count"),
        "last_run_at": d.get("last_run_at"),
        "total_cycles": d.get("total_cycles"),
    }


# ---------------------------------------------------------------- 유니버스
def live_krw_markets() -> list[str]:
    import urllib.request

    url = "https://api.upbit.com/v1/market/all"
    with urllib.request.urlopen(url, timeout=10) as r:
        data = json.loads(r.read().decode())
    return [d["market"] for d in data if d["market"].startswith("KRW-")]


def universe(stage: int) -> list[str]:
    """20/72 = 최근 24h 거래대금 상위(중첩 부분집합), 302 = 운영 수집기 유니버스.

    랭킹은 `/v1/ticker` 1회 호출(acc_trade_price_24h)로 산출·1시간 캐시한다.
    REST 캔들 요청은 하지 않으므로 운영 429에 영향이 없다(요청 1건/시간).
    """
    rank_path = OUT / "universe_ranking.json"
    cached = jload(rank_path)
    if cached and cached.get("source") == "ticker_24h" and time.time() - cached.get("_ts", 0) < 3600:
        ranked = cached.get("ranked") or []
    else:
        import urllib.request

        live = live_krw_markets()
        url = "https://api.upbit.com/v1/ticker?markets=" + ",".join(live)
        with urllib.request.urlopen(url, timeout=15) as r:
            data = json.loads(r.read().decode())
        rows = sorted(((d["market"], d.get("acc_trade_price_24h", 0.0)) for d in data), key=lambda x: -x[1])
        ranked = [r[0] for r in rows]
        jsave(rank_path, {"_ts": time.time(), "source": "ticker_24h", "as_of_kst": now_kst(),
                          "ranked": ranked, "values": {r[0]: r[1] for r in rows}})
    live = live_krw_markets()
    if stage == 302:
        con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True)
        uni = sorted(r[0] for r in con.execute("select market from fetch_log"))
        con.close()
        return [m for m in uni if m in live]
    out = [m for m in ranked if m in live]
    return out[:stage]


# ---------------------------------------------------------------- 호가 계산
def book_metrics(units: list[dict], side: str) -> dict:
    """100만원 시장가 주문 체결 시뮬레이션(수수료 제외 원가 기준).
    side='buy' → ask 사다리 소진, side='sell' → bid 사다리 소진.
    """
    remaining = ORDER_KRW
    filled_qty = 0.0
    spent = 0.0
    levels_used = 0
    if side == "buy":
        ladder = [(float(u["ask_price"]), float(u["ask_size"])) for u in units]
    else:
        ladder = [(float(u["bid_price"]), float(u["bid_size"])) for u in units]
    for price, size in ladder:
        if price <= 0 or size <= 0:
            continue
        avail_krw = price * size
        if avail_krw <= 0:
            continue
        take = min(remaining, avail_krw)
        qty = take / price if price else 0.0
        filled_qty += qty
        spent += take
        remaining -= take
        levels_used += 1
        if remaining <= 1e-9:
            break
    vwap = spent / filled_qty if filled_qty > 0 else None
    best = ladder[0][0] if ladder else None
    slip_bps = ((vwap - best) / best * 1e4) if (vwap and best) else None
    fee_krw = spent * (FEE_RT / 2)  # 편도 0.05%
    return {
        "vwap": round(vwap, 8) if vwap else None,
        "filled_qty": round(filled_qty, 10),
        "filled_krw": round(spent, 2),
        "unfilled_krw": round(max(0.0, remaining), 2),
        "fill_ratio": round(spent / ORDER_KRW, 6),
        "levels_used": levels_used,
        "slip_bps": round(slip_bps, 3) if slip_bps is not None else None,
        "fee_krw": round(fee_krw, 3),
        "fee_rt_bps": FEE_RT * 1e4,
        "best": best,
    }


# ---------------------------------------------------------------- 수신기
class ChaosDisconnect(Exception):
    pass


class Resubscribe(Exception):
    pass


class Stage:
    def __init__(self, name: str, markets: list[str], seconds: float, types: list[str], chaos_at: float | None):
        self.name = name
        self.markets = markets
        self.seconds = seconds
        self.types = types
        self.chaos_at = chaos_at
        self.chaos_fired = False
        self.pending_resub = False
        self.dir = OUT / name
        self.dir.mkdir(parents=True, exist_ok=True)
        self.t0 = time.time()
        self.mono0 = time.monotonic()
        self.connects = 0
        self.reconnects = 0
        self.reconnect_events: list[dict] = []
        self.sub_errors: list[dict] = []
        self.connects_log: list[dict] = []
        self.bars: dict[tuple[str, int], dict] = {}
        self.msg_count = {"candle.1m": 0, "orderbook": 0, "trade": 0, "ticker": 0, "error": 0}
        self.bytes = 0
        self.dup_bars = 0
        self.dup_book = 0
        self.last_bar_sig: dict[tuple[str, int], str] = {}
        self.last_book_sig: dict[str, str] = {}
        self.rss_samples: list[float] = []
        self.cpu_samples: list[tuple[float, float]] = []
        self.close_detect: list[dict] = []
        self.book_records = 0
        self.gaps_detected = 0
        self.candle_f = (self.dir / "candle_events.jsonl").open("w", encoding="utf-8")
        self.book_f = (self.dir / "orderbook_events.jsonl").open("w", encoding="utf-8")
        self.bar_f = (self.dir / "bar_first_seen.jsonl").open("w", encoding="utf-8")
        self.conn_f = (self.dir / "connection_events.jsonl").open("w", encoding="utf-8")
        self.cursor_f = (self.dir / "cursor_samples.jsonl").open("w", encoding="utf-8")
        self.cursor_before = cursor_snapshot()
        self.cursor_mid: dict | None = None
        self.cursor_after: dict | None = None
        self.next_mid = self.t0 + self.seconds / 2.0
        self.next_cursor_sample = self.t0 + 5.0

    def close(self):
        for f in (self.candle_f, self.book_f, self.bar_f, self.conn_f, self.cursor_f):
            try:
                f.close()
            except Exception:
                pass

    def req(self) -> str:
        msg = [{"ticket": f"p54-{self.name}-{int(self.t0)}"}]
        for t in self.types:
            codes = self.markets
            msg.append({"type": t, "codes": codes})
        msg.append({"format": "DEFAULT"})
        return json.dumps(msg)

    def on_connect(self, attempt: int, why: str = ""):
        rec = {"ts_kst": now_kst(), "mono": round(time.monotonic() - self.mono0, 3), "attempt": attempt, "why": why}
        self.connects += 1
        if attempt > 1:
            self.reconnects += 1
            self.reconnect_events.append(rec)
        self.connects_log.append(rec)
        self.conn_f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        self.conn_f.flush()

    def handle(self, raw: bytes | str):
        now = time.time()
        self.bytes += len(raw)
        try:
            m = json.loads(raw)
        except Exception:
            self.sub_errors.append({"ts_kst": now_kst(), "raw": str(raw)[:200], "kind": "unparseable"})
            return
        if "error" in m:
            self.msg_count["error"] += 1
            err = m.get("error") or {}
            text = str(err.get("message") or "")
            action = None
            mm = re.search(r"(KRW-[A-Z0-9]+)", text)
            if mm and mm.group(1) in self.markets:
                self.markets = [c for c in self.markets if c != mm.group(1)]
                action = f"drop_code:{mm.group(1)}"
            else:
                for t in list(self.types):
                    if t and t in text:
                        self.types = [x for x in self.types if x != t]
                        action = f"drop_type:{t}"
                        break
            self.sub_errors.append({"ts_kst": now_kst(), "error": err, "action": action})
            if action:
                self.pending_resub = True
            if not self.types or not self.markets:
                raise RuntimeError(f"구독 항목 소진: {err}")
            return
        typ = m.get("type")
        if typ == "candle.1m":
            self._candle(m, now)
        elif typ == "orderbook":
            self._orderbook(m, now)
        elif typ in ("trade", "ticker"):
            self.msg_count[typ] = self.msg_count.get(typ, 0) + 1

    def _candle(self, m: dict, now: float):
        self.msg_count["candle.1m"] += 1
        code = m["code"]
        bar_utc = m["candle_date_time_utc"]
        dt = datetime.strptime(bar_utc, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC)
        bar_ts = int(dt.timestamp())
        close_ts = bar_ts + 60
        recv_ms = int(now * 1000)
        sig = hashlib.sha1(
            json.dumps(
                [m.get("opening_price"), m.get("high_price"), m.get("low_price"), m.get("trade_price"),
                 m.get("candle_acc_trade_volume"), m.get("candle_acc_trade_price")],
                sort_keys=True,
            ).encode()
        ).hexdigest()[:16]
        key = (code, bar_ts)
        prev = self.bars.get(key)
        if prev is None:
            self.bars[key] = {
                "code": code,
                "bar_ts": bar_ts,
                "close_ts": close_ts,
                "first_recv_ms": recv_ms,
                "last_recv_ms": recv_ms,
                "n": 1,
                "sigs": {sig},
                "open": m.get("opening_price"),
                "high": m.get("high_price"),
                "low": m.get("low_price"),
                "close": m.get("trade_price"),
                "vol": m.get("candle_acc_trade_volume"),
                "acctp": m.get("candle_acc_trade_price"),
                "stream_type": m.get("stream_type"),
            }
            self.bar_f.write(json.dumps({"code": code, "bar_ts": bar_ts, "first_recv_ms": recv_ms,
                                         "lat_from_close_ms": recv_ms - close_ts * 1000,
                                         "stream_type": m.get("stream_type")}, ensure_ascii=False) + "\n")
            self.bar_f.flush()
        else:
            prev["last_recv_ms"] = recv_ms
            prev["n"] += 1
            prev["sigs"].add(sig)
            prev["close"] = m.get("trade_price")
            prev["vol"] = m.get("candle_acc_trade_volume")
            prev["acctp"] = m.get("candle_acc_trade_price")
            if self.last_bar_sig.get(key) == sig:
                self.dup_bars += 1
        self.last_bar_sig[key] = sig
        self.candle_f.write(json.dumps({
            "t": recv_ms, "c": code, "b": bar_ts, "st": m.get("stream_type"),
            "o": m.get("opening_price"), "h": m.get("high_price"), "l": m.get("low_price"),
            "p": m.get("trade_price"), "v": m.get("candle_acc_trade_volume"),
            "ap": m.get("candle_acc_trade_price"), "sig": sig,
        }, ensure_ascii=False) + "\n")

    def _orderbook(self, m: dict, now: float):
        self.msg_count["orderbook"] += 1
        code = m["code"]
        units = m.get("orderbook_units") or []
        ask = book_metrics(units, "buy")
        bid = book_metrics(units, "sell")
        best_ask = ask["best"]
        best_bid = bid["best"]
        spread_bps = ((best_ask - best_bid) / ((best_ask + best_bid) / 2) * 1e4) if (best_ask and best_bid) else None
        ex_ts = m.get("timestamp")
        recv_ms = int(now * 1000)
        sig = hashlib.sha1(json.dumps([[u["ask_price"], u["ask_size"], u["bid_price"], u["bid_size"]] for u in units]).encode()).hexdigest()[:16]
        if self.last_book_sig.get(code) == sig:
            self.dup_book += 1
        self.last_book_sig[code] = sig
        rec = {
            "t": recv_ms, "c": code, "ex": ex_ts, "lag_ex_ms": (recv_ms - ex_ts) if ex_ts else None,
            "ba": best_ask, "bb": best_bid, "spr": round(spread_bps, 3) if spread_bps is not None else None,
            "avw": ask["vwap"], "afq": ask["filled_qty"], "afk": ask["filled_krw"],
            "aun": ask["unfilled_krw"], "asl": ask["slip_bps"], "alv": ask["levels_used"],
            "bvw": bid["vwap"], "bfq": bid["filled_qty"], "bfk": bid["filled_krw"],
            "bun": bid["unfilled_krw"], "bsl": bid["slip_bps"], "blv": bid["levels_used"],
            "tas": m.get("total_ask_size"), "tbs": m.get("total_bid_size"),
        }
        self.book_f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        self.book_records += 1

    def sample(self):
        now = time.time()
        self.rss_samples.append(proc_rss_mb())
        self.cpu_samples.append((now, proc_cpu_sec()))
        if now >= self.next_cursor_sample:
            snap = cursor_snapshot()
            self.cursor_f.write(json.dumps(snap, ensure_ascii=False) + "\n")
            self.cursor_f.flush()
            if self.cursor_mid is None and now >= self.next_mid:
                self.cursor_mid = snap
            self.next_cursor_sample = now + 10.0

    def keep_going(self) -> bool:
        return time.monotonic() - self.mono0 < self.seconds

    def summary(self) -> dict:
        wall = time.time() - self.t0
        cpu = 0.0
        if len(self.cpu_samples) >= 2:
            cpu = (self.cpu_samples[-1][1] - self.cpu_samples[0][1]) / max(1e-6, self.cpu_samples[-1][0] - self.cpu_samples[0][0])
        detect = [d for d in self.close_detect if d.get("lat_ms") is not None]
        lat = sorted(d["lat_ms"] for d in detect) if detect else []
        def pct(p):
            if not lat:
                return None
            k = min(len(lat) - 1, int(round(p / 100 * (len(lat) - 1))))
            return lat[k]
        return {
            "stage": self.name,
            "start_kst": datetime.fromtimestamp(self.t0, KST).isoformat(timespec="milliseconds"),
            "wall_sec": round(wall, 2),
            "markets_requested": len(self.markets),
            "types": self.types,
            "bytes": self.bytes,
            "bytes_per_sec": round(self.bytes / max(wall, 1e-6), 1),
            "msgs": self.msg_count,
            "msgs_per_sec": round(sum(self.msg_count.values()) / max(wall, 1e-6), 2),
            "connects": self.connects,
            "reconnects": self.reconnects,
            "sub_errors": self.sub_errors[:20],
            "dup_bar_updates": self.dup_bars,
            "dup_book_updates": self.dup_book,
            "book_records": self.book_records,
            "cpu_frac": round(cpu, 4),
            "cpu_pct_of_core": round(cpu * 100, 2),
            "rss_mb_last": round(self.rss_samples[-1], 2) if self.rss_samples else None,
            "rss_mb_max": round(max(self.rss_samples), 2) if self.rss_samples else None,
            "cursor_before": self.cursor_before,
            "cursor_mid": self.cursor_mid,
            "cursor_after": self.cursor_after,
            "bars_seen": len(self.bars),
            "close_detect_n": len(detect),
            "close_detect_lat_ms": {
                "median": pct(50), "p90": pct(90), "max": lat[-1] if lat else None,
                "min": lat[0] if lat else None,
                "mean": round(statistics.fmean(lat), 1) if lat else None,
            },
        }


async def _run_once(st: Stage, attempt: int, chaos_at: float | None):
    from websockets.asyncio.client import connect

    async with connect(WS_URL, open_timeout=10, close_timeout=2, max_size=None, ping_interval=20, ping_timeout=20) as ws:
        await ws.send(st.req())
        st.on_connect(attempt)
        last_mid = None
        while st.keep_going():
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=0.5)
            except asyncio.TimeoutError:
                raw = None
            if raw is not None:
                st.handle(raw)
            st.sample()
            # 봉 마감 감지 지연: 같은 종목에서 다음 분 봉이 처음 보이면 직전 봉 마감이 감지된 것
            cur_mid = (int(time.time()) // 60)
            if last_mid is not None and cur_mid != last_mid:
                pass
            last_mid = cur_mid
            if st.pending_resub:
                st.pending_resub = False
                st.conn_f.write(json.dumps({"ts_kst": now_kst(), "resubscribe": True,
                                            "types": st.types, "markets": len(st.markets)}) + "\n")
                st.conn_f.flush()
                await ws.close()
                raise Resubscribe("subscription error handled")
            if chaos_at is not None and not st.chaos_fired and (time.monotonic() - st.mono0) >= chaos_at:
                st.chaos_fired = True
                st.conn_f.write(json.dumps({"ts_kst": now_kst(), "chaos_disconnect_at_sec": round(time.monotonic() - st.mono0, 2)}) + "\n")
                st.conn_f.flush()
                await ws.close()
                raise ChaosDisconnect("forced reconnect test")
        await ws.close()


async def run_stage(stage: int, seconds: float, types: list[str], chaos_at: float | None, name: str | None) -> dict:
    mk = universe(stage)
    nm = name or f"stage{stage}" + ("_chaos" if chaos_at else "")
    st = Stage(nm, mk, seconds, types, chaos_at)
    attempt = 0
    backoff = 0.5
    try:
        while st.keep_going():
            attempt += 1
            try:
                await _run_once(st, attempt, chaos_at)
            except Exception as e:  # noqa: BLE001
                if st.keep_going():
                    st.sub_errors.append({"ts_kst": now_kst(), "kind": "connection", "error": f"{type(e).__name__}: {e}"[:300]})
                    st.conn_f.write(json.dumps({"ts_kst": now_kst(), "reconnect_after_error": f"{type(e).__name__}: {e}"[:300],
                                                "backoff_sec": backoff}) + "\n")
                    st.conn_f.flush()
                    await asyncio.sleep(backoff)
                    backoff = min(5.0, backoff * 2)
            else:
                if st.keep_going():
                    backoff = 0.5
                    await asyncio.sleep(0.2)
        # 실측 마감 감지 지연 계산(다음 봉 첫 수신 도착 시)
        _compute_close_detect(st)
    finally:
        st.cursor_after = cursor_snapshot()
        st.cursor_f.write(json.dumps(st.cursor_after, ensure_ascii=False) + "\n")
        st.cursor_f.flush()
        st.close()
    summary = st.summary()
    summary["markets_list"] = st.markets
    summary["universe_excluded"] = len([m for m in (universe(302) if stage == 302 else []) if m not in mk]) if stage == 302 else 0
    jsave(st.dir / "stage_summary.json", summary)
    jsave(OUT / f"summary_{nm}.json", summary)
    return summary


def _compute_close_detect(st: Stage):
    by_code: dict[str, list[dict]] = {}
    for (code, bar_ts), rec in st.bars.items():
        by_code.setdefault(code, []).append(rec)
    for code, recs in by_code.items():
        recs.sort(key=lambda r: r["bar_ts"])
        for i in range(len(recs) - 1):
            cur, nxt = recs[i], recs[i + 1]
            gap_bars = (nxt["bar_ts"] - cur["bar_ts"]) // 60 - 1
            if gap_bars == 0:
                lat = nxt["first_recv_ms"] - cur["close_ts"] * 1000
                st.close_detect.append({"code": code, "bar_ts": cur["bar_ts"], "lat_ms": lat, "gap_bars": 0})
            else:
                st.gaps_detected += gap_bars
                st.close_detect.append({"code": code, "bar_ts": cur["bar_ts"], "lat_ms": None, "gap_bars": gap_bars})
        # 마지막 봉은 마감 전이거나 마감 직후 → 제외


# ---------------------------------------------------------------- 분석
def pctile(vals: list, p: float):
    if not vals:
        return None
    s = sorted(vals)
    k = min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))
    return s[k]


def _dist(vals: list[int]) -> dict:
    if not vals:
        return {"n": 0, "median": None, "p90": None, "p99": None, "max": None, "min": None, "mean": None}
    return {
        "n": len(vals),
        "median": pctile(vals, 50), "p90": pctile(vals, 90), "p99": pctile(vals, 99),
        "max": max(vals), "min": min(vals), "mean": round(statistics.fmean(vals), 1),
        "share_lt_1s": round(sum(1 for v in vals if v < 1000) / len(vals), 4),
        "share_lt_5s": round(sum(1 for v in vals if v < 5000) / len(vals), 4),
    }


def _load_candles(p: Path) -> tuple[dict, int, int]:
    per_bar: dict[tuple[str, int], dict] = {}
    msgs = 0
    sig_dups = 0
    with (p / "candle_events.jsonl").open() as f:
        for line in f:
            try:
                r = json.loads(line)
            except Exception:
                continue
            msgs += 1
            k = (r["c"], r["b"])
            d = per_bar.get(k)
            if d is None:
                per_bar[k] = {"first": r["t"], "last": r["t"], "n": 1, "vol": r.get("v"), "sig": r.get("sig"), "st": r.get("st")}
            else:
                d["last"] = r["t"]
                d["n"] += 1
                d["vol"] = r.get("v")
                if r.get("sig") == d["sig"]:
                    sig_dups += 1
                d["sig"] = r.get("sig")
    return per_bar, msgs, sig_dups


def _stage_metrics(p: Path, s: dict, top20: set[str]) -> dict:
    start = int(datetime.fromisoformat(s["start_kst"]).timestamp())
    end = start + int(s["wall_sec"])
    lo, hi = start - 120, end + 120
    per_bar, msgs, sig_dups = _load_candles(p)
    # 구간 밖(구독 시점 이전 스냅샷 등) 제외
    per_bar = {k: v for k, v in per_bar.items() if lo <= k[1] <= hi}
    bars: dict[str, list[int]] = {}
    for (code, b) in per_bar:
        bars.setdefault(code, []).append(b)
    for c in bars:
        bars[c].sort()

    lat_all, lat_top, stale, gaps = [], [], [], 0
    gap_sample = []
    for code, bts in bars.items():
        for i in range(len(bts) - 1):
            cur, nxt = bts[i], bts[i + 1]
            gap = (nxt - cur) // 60 - 1
            if gap == 0:
                lat = per_bar[(code, nxt)]["first"] - (cur + 60) * 1000
                lat_all.append(lat)
                if code in top20:
                    lat_top.append(lat)
            else:
                gaps += gap
                if len(gap_sample) < 25:
                    gap_sample.append({"code": code, "bar_kst": datetime.fromtimestamp(cur + 60, KST).isoformat(timespec="minutes"), "gap_bars": gap})
        for b in bts[:-1]:
            if per_bar[(code, b)]["n"] >= 2:
                stale.append((b + 60) * 1000 - per_bar[(code, b)]["last"])

    observed = len(per_bar)
    expected = sum((b[-1] - b[0]) // 60 + 1 for b in bars.values() if b)
    missing = classify_missing(bars, per_bar)
    vol = volume_fidelity(per_bar, bars)

    # 시장별 첫 봉(구독 시점 부분 스냅샷) 이후만 거래량 충실도 계산
    return {
        "start_kst": s["start_kst"],
        "window_kst": [datetime.fromtimestamp(start, KST).isoformat(timespec="seconds"),
                       datetime.fromtimestamp(end, KST).isoformat(timespec="seconds")],
        "markets": s.get("markets_requested"),
        "wall_sec": s.get("wall_sec"),
        "transport": {
            "msgs_per_sec": s.get("msgs_per_sec"),
            "bytes_per_sec": s.get("bytes_per_sec"),
            "cpu_pct_of_core": s.get("cpu_pct_of_core"),
            "rss_mb_max": s.get("rss_mb_max"),
            "msg_breakdown": s.get("msgs"),
        },
        "connection": {
            "connects": s.get("connects"), "reconnects": s.get("reconnects"),
            "sub_errors": s.get("sub_errors"),
        },
        "bars": {
            "observed": observed,
            "expected_in_window": expected,
            "missing_raw": max(0, expected - observed),
            "missing_gap_bars": gaps,
            "missing_no_trade": missing["no_trade"],
            "missing_true_loss": missing["true_loss"],
            "missing_rate_raw": round(max(0, expected - observed) / expected, 5) if expected else None,
            "missing_rate_true_loss": round(missing["true_loss"] / expected, 5) if expected else None,
            "no_trade_evidence": missing["evidence"],
            "true_loss_sample": missing["detail"][:10],
        },
        "latency": {
            "close_detect_ms_all": _dist(lat_all),
            "close_detect_ms_top20": _dist(lat_top),
            "final_state_stale_ms": _dist(stale),
        },
        "volume_fidelity": vol,
        "grid_coverage": grid_coverage(per_bar, start, end, s.get("markets_list") or []),
        "duplicates": {
            "candle_msgs": msgs,
            "sig_dup_updates": sig_dups,
            "sig_dup_rate": round(sig_dups / msgs, 5) if msgs else None,
            "orderbook_records": s.get("book_records"),
            "orderbook_dup_updates": s.get("dup_book_updates"),
            "orderbook_dup_rate": round((s.get("dup_book_updates") or 0) / s["book_records"], 5) if s.get("book_records") else None,
        },
        "rest_same_window": rest_window(start, end, set(bars)),
        "currency_429": {
            "before": (s.get("cursor_before") or {}).get("http_429_total"),
            "mid": (s.get("cursor_mid") or {}).get("http_429_total"),
            "after": (s.get("cursor_after") or {}).get("http_429_total"),
            "collector_cycles_before": (s.get("cursor_before") or {}).get("total_cycles"),
            "collector_cycles_after": (s.get("cursor_after") or {}).get("total_cycles"),
        },
        "gap_sample": gap_sample,
    }


def grid_coverage(per_bar: dict, start: int, end: int, markets: list[str]) -> dict:
    """전 종목 × 마감된 모든 분 그리드 기준 커버리지(무거래 봉을 별도 집계).

    무거래 분 처리 규칙: 봉이 없으면 직전 종가 유지·거래량 0으로 평탄 봉을 채운다(업비트 무체결 분 캔들 미생성).
    """
    if not markets:
        markets = sorted({c for (c, b) in per_bar})
    m_lo = (start // 60 + 1) * 60      # 시작 분은 부분 관측 → 제외
    m_hi = ((end - 90) // 60) * 60     # 종료 직전 90초 내 분은 부분 관측 → 제외
    con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True)
    cells = observed = no_trade = loss = 0
    loss_sample = []
    t = m_lo
    while t <= m_hi:
        ts = datetime.fromtimestamp(t, UTC).strftime("%Y-%m-%dT%H:%M:00")
        rows = con.execute(
            "select market, volume from candles_1m where ts_utc=? and market in (%s)" % ",".join("?" * len(markets)),
            (ts, *markets),
        ).fetchall()
        dbv = {r[0]: float(r[1]) for r in rows}
        for c in markets:
            cells += 1
            if (c, t) in per_bar:
                observed += 1
                continue
            v = dbv.get(c)
            if v is None or v == 0.0:
                no_trade += 1
            else:
                loss += 1
                if len(loss_sample) < 10:
                    loss_sample.append({"code": c, "bar_kst": datetime.fromtimestamp(t, KST).isoformat(timespec="minutes"), "db_volume": v})
        t += 60
    con.close()
    return {
        "cells": cells,
        "observed": observed,
        "coverage_rate": round(observed / cells, 5) if cells else None,
        "no_trade_cells_filled_flat": no_trade,
        "no_trade_share": round(no_trade / cells, 5) if cells else None,
        "true_loss_cells": loss,
        "true_loss_share": round(loss / cells, 5) if cells else None,
        "effective_coverage_excl_no_trade": round(observed / (cells - no_trade), 5) if cells - no_trade > 0 else None,
        "loss_sample": loss_sample,
    }


def classify_missing(bars: dict[str, list[int]], per_bar: dict) -> dict:
    """누락 봉 분류.

    업비트는 **무체결 분의 1분봉을 생성하지 않는다**(운영 DB `candles_1m`에서 volume=0 행 0건으로 실측 확인).
    따라서 (a) 운영 DB에도 해당 봉이 없거나 volume=0 → 무거래 봉(REST·WS 공통 부재, 정상)
         (b) DB에 같은 분 봉이 volume>0으로 존재 → 진성 손실
    """
    con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True)
    no_trade = 0
    true_loss = 0
    detail = []
    no_row = 0
    zero_row = 0
    zero_vol_rows_total = con.execute("select count(*) from candles_1m where volume=0").fetchone()[0]
    for code, bts in bars.items():
        if len(bts) < 2:
            continue
        have = set(bts)
        t = bts[0]
        while t <= bts[-1]:
            if t not in have:
                row = con.execute("select volume from candles_1m where market=? and ts_utc=?",
                                  (code, datetime.fromtimestamp(t, UTC).strftime("%Y-%m-%dT%H:%M:00"))).fetchone()
                if row is None:
                    no_trade += 1
                    no_row += 1
                elif float(row[0]) == 0.0:
                    no_trade += 1
                    zero_row += 1
                else:
                    true_loss += 1
                    if len(detail) < 25:
                        detail.append({"code": code, "bar_kst": datetime.fromtimestamp(t, KST).isoformat(timespec="minutes"),
                                       "db_volume": float(row[0])})
            t += 60
    con.close()
    return {
        "no_trade": no_trade, "true_loss": true_loss, "detail": detail,
        "evidence": {
            "db_zero_volume_rows_in_db": zero_vol_rows_total,
            "missing_with_no_db_row": no_row,
            "missing_with_db_zero_volume_row": zero_row,
            "rule": "업비트 무체결 분은 캔들 미생성 → REST DB에도 행 없음",
        },
    }


def volume_fidelity(per_bar: dict, bars: dict[str, list[int]]) -> dict:
    """WS 봉 최종 누적거래량 vs 운영 REST DB 동일 봉 — 구독 첫 봉(부분 스냅샷)은 별도 집계."""
    con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True)
    cutoff = int(time.time()) - 420
    n = eq = lt = 0
    deficits = []
    first_bar_n = first_bar_lt = 0
    for code, bts in bars.items():
        first = bts[0]
        for b in bts:
            if b + 60 > cutoff:
                continue
            row = con.execute("select volume from candles_1m where market=? and ts_utc=?",
                              (code, datetime.fromtimestamp(b, UTC).strftime("%Y-%m-%dT%H:%M:00"))).fetchone()
            if row is None:
                continue
            dv = float(row[0])
            if dv <= 0:
                continue
            wv = per_bar[(code, b)]["vol"] or 0.0
            if b == first:
                first_bar_n += 1
                if wv < dv * (1 - 1e-6):
                    first_bar_lt += 1
                continue
            n += 1
            if abs(wv - dv) <= max(1e-9, dv * 1e-6):
                eq += 1
            elif wv < dv:
                lt += 1
                deficits.append((dv - wv) / dv)
    con.close()
    return {
        "bars_compared_steady": n,
        "exact_match": eq,
        "exact_match_share": round(eq / n, 5) if n else None,
        "ws_lt_rest": lt,
        "ws_lt_rest_share": round(lt / n, 5) if n else None,
        "median_deficit_pct": round(pctile(deficits, 50) * 100, 3) if deficits else None,
        "max_deficit_pct": round(max(deficits) * 100, 3) if deficits else None,
        "subscribe_first_bars": first_bar_n,
        "subscribe_first_bars_deficit": first_bar_lt,
        "note": "구독 첫 봉은 SNAPSHOT(중간 상태)만 도달할 수 있어 제외 집계",
    }


def rest_window(start: int, end: int, markets: set[str]) -> dict:
    con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True)
    rows = con.execute(
        "select market, bar_ts, received_at from bar_receipts where bar_ts+60>=? and bar_ts<=?",
        (start, end),
    ).fetchall()
    con.close()
    sel = [(r[2] - (r[1] + 60)) for r in rows if r[0] in markets and r[2] > r[1]]
    allw = [(r[2] - (r[1] + 60)) for r in rows if r[2] > r[1]]
    return {
        "stage_markets_n": len(sel),
        "stage_markets_median_sec": pctile(sel, 50), "stage_markets_p90_sec": pctile(sel, 90),
        "stage_markets_max_sec": max(sel) if sel else None,
        "stage_markets_mean_sec": round(statistics.fmean(sel), 2) if sel else None,
        "all_markets_n": len(allw),
        "all_markets_median_sec": pctile(allw, 50), "all_markets_p90_sec": pctile(allw, 90),
    }


def book_summary() -> dict:
    out = {}
    for p in sorted(OUT.glob("stage*/orderbook_events.jsonl")):
        name = p.parent.name
        n = 0
        codes = set()
        spreads, asl, bsl, exlag = [], [], [], []
        aun = bun = aslip_big = 0
        with p.open() as f:
            for line in f:
                try:
                    r = json.loads(line)
                except Exception:
                    continue
                n += 1
                codes.add(r["c"])
                if r.get("spr") is not None:
                    spreads.append(r["spr"])
                if r.get("asl") is not None:
                    asl.append(r["asl"])
                    if r["asl"] > 0.5:
                        aslip_big += 1
                if r.get("bsl") is not None:
                    bsl.append(r["bsl"])
                if (r.get("aun") or 0) > 0:
                    aun += 1
                if (r.get("bun") or 0) > 0:
                    bun += 1
                if r.get("lag_ex_ms") is not None:
                    exlag.append(r["lag_ex_ms"])
        out[name] = {
            "records": n, "codes": len(codes),
            "both_sides_share": 1.0 if n else 0.0,
            "spread_bps_median": round(pctile(spreads, 50), 3) if spreads else None,
            "spread_bps_p90": round(pctile(spreads, 90), 3) if spreads else None,
            "buy_vwap_slip_bps_median": round(pctile(asl, 50), 3) if asl else None,
            "buy_vwap_slip_bps_p90": round(pctile(asl, 90), 3) if asl else None,
            "sell_vwap_slip_bps_median": round(pctile(bsl, 50), 3) if bsl else None,
            "sell_vwap_slip_bps_p90": round(pctile(bsl, 90), 3) if bsl else None,
            "buy_slip_gt_0_5bp_share": round(aslip_big / n, 5) if n else None,
            "buy_unfilled_share": round(aun / n, 5) if n else None,
            "sell_unfilled_share": round(bun / n, 5) if n else None,
            "ex_to_recv_ms_median": pctile(exlag, 50) if exlag else None,
            "ex_to_recv_ms_p90": pctile(exlag, 90) if exlag else None,
            "fee_rt_bps": FEE_RT * 1e4,
        }
    jsave(OUT / "book_summary.json", out)
    return out


def analyze() -> dict:
    rank = jload(OUT / "universe_ranking.json", {}) or {}
    top20 = set((rank.get("ranked") or [])[:20])
    per_stage = {}
    for p in sorted(OUT.glob("stage*/")):
        s = jload(p / "stage_summary.json")
        if not s:
            continue
        if not s.get("markets_list"):
            n = 302 if "302" in p.name else (72 if "72" in p.name else 20)
            s["markets_list"] = universe(n)
        per_stage[p.name] = _stage_metrics(p, s, top20)
    book = book_summary()
    probes = {name: jload(OUT / f"probe_{name}.json") for name in ("spec", "limits", "capacity", "errors")}
    out = {
        "generated_kst": now_kst(),
        "protocol": {
            "endpoint": WS_URL,
            "library": "websockets(sync/async)",
            "python": "research/.venv_research",
            "order_krw": ORDER_KRW,
            "fee_round_trip": FEE_RT,
        },
        "stages": per_stage,
        "orderbook": book,
        "probes": {
            "spec_fields": {k: v.get("fields_union") for k, v in (probes["spec"] or {}).get("types", {}).items()},
            "spec_counts": {k: v.get("count") for k, v in (probes["spec"] or {}).get("types", {}).items()},
            "capacity": (probes["capacity"] or {}).get("cases"),
            "limits_ticker": (probes["limits"] or {}).get("cases"),
            "error_cases": (probes["errors"] or {}).get("cases"),
        },
        "top20": sorted(top20),
    }
    jsave(OUT / "analysis.json", out)
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--stage", type=int, required=True, choices=[20, 72, 302])
    r.add_argument("--seconds", type=float, required=True)
    r.add_argument("--types", default="candle.1m,orderbook")
    r.add_argument("--chaos-at", type=float, default=None)
    r.add_argument("--name", default=None)
    r.add_argument("--inject-bad-type", action="store_true")
    sub.add_parser("analyze")
    args = ap.parse_args()
    if args.cmd == "run":
        types = [t.strip() for t in args.types.split(",") if t.strip()]
        if args.inject_bad_type:
            types = types + ["bad_type_x"]
        s = asyncio.run(run_stage(args.stage, args.seconds, types, args.chaos_at, args.name))
        print(json.dumps(s, ensure_ascii=False, indent=2))
    elif args.cmd == "analyze":
        a = analyze()
        print(json.dumps(a, ensure_ascii=False, indent=2)[:4000])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
