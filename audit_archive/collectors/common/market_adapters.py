#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/market_adapters.py — UP·KR·US 시장 어댑터 (GPT 29차 P1-3/P1-4)

`market_common.MarketAdapter`의 세 구현. 기존 운영 수집기(`check.sh`)와 전진 트랙
(`forward_tracker.py`)은 **건드리지 않고**, 그 산출물(1분봉 DB·전진 장부 JSON)을 읽기전용으로
감싼다. 시장별로 다른 것만 여기서 정의한다.

  UP  : 24시간 · 원화마켓 302종목 · 유동성 분리(10원/60분 1천만원) · 무거래 구간 · BTC 대비 상대강도
  KR  : 09:00~15:30 KST · KOSPI/KOSDAQ · 가격제한 ±30% · 거래정지/VI(블록 공백) 필터 · 보드별 상대강도
  US  : 정규/프리/애프터 세션 구분 · 서머타임(zoneinfo) · 프리/정규 유동성 격차 · 시장 중앙값 상대강도

사용:
  from market_adapters import UpbitAdapter, KrAdapter, UsAdapter
  a = UpbitAdapter(); a.universe(a.trading_days(), 40)
"""
from __future__ import annotations

import datetime as _dt
import json
import sqlite3
from pathlib import Path

import numpy as np

from market_common import (WS, BarBlock, MarketAdapter, SessionCalendar, cut_blocks)

UP_DB = WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
UP_FT = WS / "scheduled-actions/📊-업비트-전진검증-채점/state"
KR_DB = WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
KR_FT = WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state"
US_DB = WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
US_FT = WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state"


def _ro(path) -> sqlite3.Connection:
    """운영 DB는 항상 읽기전용. WAL이면 -wal도 읽되 immutable=1은 쓰지 않는다."""
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=8)
    con.execute("pragma temp_store=MEMORY")
    con.execute("pragma cache_size=-40000")
    con.execute("pragma query_only=1")
    return con


def _weekdays_back(last: _dt.date, n: int) -> list[str]:
    out, d = [], last
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.strftime("%Y-%m-%d"))
        d -= _dt.timedelta(days=1)
    return sorted(out)


def _days_back(last: _dt.date, n: int) -> list[str]:
    return sorted([(last - _dt.timedelta(days=k)).strftime("%Y-%m-%d") for k in range(n)])


class _SqlAdapter(MarketAdapter):
    db_path: Path = None
    table = "candles_1m"
    sym_col = "symbol"
    ts_col = "ts_utc"
    ts_expr = "ts_utc"
    ts_kst_col = "ts_kst"
    price_floor = 0.0
    turnover_floor = 0.0
    sessions = ("reg",)
    max_block_gap = 120
    n_days = 8

    # ── 공통 로더 ────────────────────────────────────────────
    def _max_date(self) -> _dt.date:
        con = _ro(self.db_path)
        try:
            if self.market == "UP":
                r = con.execute(f"select max({self.ts_kst_col}) from {self.table} where {self.sym_col}=?",
                                ("KRW-BTC",)).fetchone()
            else:
                sym = con.execute(f"select {self.sym_col} from {self.table} limit 1").fetchone()[0]
                r = con.execute(f"select max({self.ts_kst_col}) from {self.table} where {self.sym_col}=?",
                                (sym,)).fetchone()
        finally:
            con.close()
        s = (r or [None])[0]
        if not s:
            raise RuntimeError(f"{self.market}: DB 비어 있음")
        return _dt.date.fromisoformat(str(s)[:10])

    def trading_days(self, n: int | None = None) -> list[str]:
        n = int(n or self.n_days)
        last = self._max_date()
        return _days_back(last, n) if self.market == "UP" else _weekdays_back(last, n)

    def _turnover_rank(self, days: list[str], top_n: int) -> list[tuple[str, float]]:
        """기간 누적 거래대금(근사: close*volume) 상위. 한 번의 집계 SELECT(짧은 읽기)."""
        d0 = days[0] + "T00:00:00"
        con = _ro(self.db_path)
        try:
            q = (f"select {self.sym_col} s, sum(close*volume) tv from {self.table} "
                 f"where {self.ts_kst_col} >= ? group by s order by tv desc")
            rows = con.execute(q, (d0,)).fetchall()
        finally:
            con.close()
        return [(str(r[0]), float(r[1] or 0)) for r in rows]

    def universe(self, days: list[str], n: int) -> list[str]:
        """유동성 층화: 상위 60%는 거래대금 1위부터, 나머지 40%는 중·하위 구간에서 균등 추출."""
        ranked = self._turnover_rank(days, n)
        if not ranked:
            return []
        top_k = max(1, int(n * 0.5))
        out = [s for s, _ in ranked[:top_k]]
        # 나머지는 상위 직후~중위 구간(최대 400종목)에서 균등 추출 — 꼬리 초저유동은 넣지 않는다
        rest = [s for s, _ in ranked[top_k: top_k + max(200, 8 * n)]]
        need = n - len(out)
        if rest and need > 0:
            pick = np.linspace(0, len(rest) - 1, need).astype(int)
            out += [rest[k] for k in pick]
        return out

    def load_bars(self, symbols: list[str], days: list[str]) -> dict:
        d0 = days[0] + "T00:00:00"
        con = _ro(self.db_path)
        out = {}
        try:
            q = (f"select {self.sym_col},{self.ts_expr},{self.ts_kst_col},open,high,low,close,volume "
                 f"from {self.table} where {self.sym_col}=? and {self.ts_kst_col}>=? order by {self.ts_expr}")
            for s in symbols:
                rows = con.execute(q, (s, d0)).fetchall()
                if len(rows) < 80:
                    continue
                ts = np.array([int(r[1]) for r in rows], dtype=np.int64)
                o = np.array([r[3] for r in rows], dtype=np.float64)
                h = np.array([r[4] for r in rows], dtype=np.float64)
                lo = np.array([r[5] for r in rows], dtype=np.float64)
                c = np.array([r[6] for r in rows], dtype=np.float64)
                v = np.array([r[7] for r in rows], dtype=np.float64)
                out[s] = dict(ts=ts, o=o, h=h, l=lo, c=c, v=v, tv=c * v)
        finally:
            con.close()
        return out

    def blocks(self, bars: dict) -> list[BarBlock]:
        out = []
        for s, a in bars.items():
            out += cut_blocks(s, a["ts"], a["o"], a["h"], a["l"], a["c"], a["v"], a["tv"],
                              self.calendar, max_gap_sec=self.max_block_gap, sessions=self.sessions)
        return out

    # ── 시장 특화 게이트 ─────────────────────────────────────
    def candidate_filter(self, b: BarBlock, idx: np.ndarray) -> np.ndarray:
        c, h, lo, v, tv = b.c, b.h, b.l, b.v, b.tv
        keep = (c[idx] >= self.price_floor) & (c[idx] > 0)
        if len(idx) and np.isfinite(tv).all():
            pv = np.concatenate([[0.0], np.cumsum(tv)])
            j0 = np.maximum(idx - 59, 0)
            to60 = pv[idx + 1] - pv[j0]
            keep &= to60 >= self.turnover_floor
        # 1분 급변(호가 공백·상하한가 직행) 제외 — t 시점까지의 값만 본다
        r1 = np.zeros(len(c))
        r1[1:] = np.abs(np.diff(np.log(np.maximum(c, 1e-12))))
        keep &= r1[idx] <= 0.25
        # 무거래(직전 10봉 중 8봉 이상 volume 0) 제외
        vz = (v == 0).astype(np.int8)
        cz = np.concatenate([[0], np.cumsum(vz)])
        keep &= (cz[idx + 1] - cz[np.maximum(idx - 9, 0)]) <= 2
        return idx[keep]

    def relative_strength(self, ts, sym, sym_names, ret5, ret60, day) -> np.ndarray:
        """같은 날·같은 분의 시장 중앙값 60분 수익률을 뺀 상대강도."""
        idx = {}
        for d, t in zip(day.astype(str), ts):
            idx.setdefault(d, {}).setdefault(int(t), []).append(None)
        vals = {}
        for d, t, r in zip(day.astype(str), ts, ret60):
            vals.setdefault(d, {}).setdefault(int(t), []).append(float(r))
        med = {d: {t: float(np.nanmedian(v)) for t, v in m.items()} for d, m in vals.items()}
        out = np.full(len(ts), np.nan)
        for k, (d, t, r) in enumerate(zip(day.astype(str), ts, ret60)):
            m = med.get(d, {}).get(int(t))
            if m is None:
                continue
            out[k] = float(r) - m
        return out

    def describe(self) -> dict:
        return dict(adapter=self.__class__.__name__, db=self.db_path.name,
                    sessions=list(self.sessions), price_floor=self.price_floor,
                    turnover_floor_60m=self.turnover_floor, calendar=self.calendar.market,
                    source_id=f"{self.market.lower()}:{self.db_path.name}:{self.table}")

    def existing_track(self) -> dict:
        return {}


# ───────────────────────────────────────────────────── UP
class UpbitAdapter(_SqlAdapter):
    market = "UP"
    db_path = UP_DB
    sym_col = "market"
    ts_expr = "cast(strftime('%s',ts_utc) as integer)"   # 운영 DB는 ts_utc가 TEXT ISO
    price_floor = 10.0          # 원화 10원 미만 틱 노이즈 제외
    turnover_floor = 1e7        # 60분 거래대금 1천만원(GEN3와 동일)
    sessions = ("24h",)
    max_block_gap = 120         # 무거래 구간은 블록을 끊는다

    def candidate_filter(self, b: BarBlock, idx: np.ndarray) -> np.ndarray:
        idx = super().candidate_filter(b, idx)
        return idx

    def relative_strength(self, ts, sym, sym_names, ret5, ret60, day) -> np.ndarray:
        """BTC 대비 상대강도: 같은 시각 BTC의 60분 수익률을 뺀다."""
        btc = UpbitAdapter._btc_cache
        if not btc:
            return np.zeros(len(ts))
        bts, b_ret = btc["ts"], btc["ret60"]
        out = np.zeros(len(ts))
        for k, t in enumerate(ts):
            j = int(np.searchsorted(bts, t, "left"))
            cand = [b_ret[q] for q in (j - 1, j)
                    if 0 <= q < len(bts) and abs(int(bts[q]) - int(t)) <= 300]
            out[k] = float(ret60[k] - np.mean(cand)) if cand else 0.0
        return out

    _btc_cache: dict = {}

    def load_bars(self, symbols, days):
        out = super().load_bars(symbols, days)
        if "KRW-BTC" not in out and days:
            out.update(super().load_bars(["KRW-BTC"], days))
        if "KRW-BTC" in out:
            a = out["KRW-BTC"]
            ret60 = np.zeros(len(a["ts"]))
            if len(a["ts"]) > 60:
                ret60[60:] = a["c"][60:] / np.maximum(a["c"][:-60], 1e-12) - 1
            UpbitAdapter._btc_cache = dict(ts=a["ts"], ret60=ret60)
        return out

    def existing_track(self) -> dict:
        out = {}
        for name, fn in (("UPBIT_GEN3", "forward_trades_gen3.json"),
                         ("UPBIT_GEN2", "forward_trades_gen2.json"),
                         ("UP_ZVOL_GATE", "forward_trades_zvol.json")):
            p = UP_FT / fn
            if not p.exists():
                continue
            d = json.loads(p.read_text())
            out[name] = dict(run_count=d.get("run_count"), stats=d.get("stats"),
                             open=len(d.get("open") or []), pending=len(d.get("pending") or []),
                             last_run_at=d.get("last_run_at"), state_file=fn)
        return out


# ───────────────────────────────────────────────────── KR
class KrAdapter(_SqlAdapter):
    market = "KR"
    db_path = KR_DB
    price_floor = 1000.0        # 1,000원 미만 동전주 제외
    turnover_floor = 5e7        # 60분 거래대금 5천만원
    sessions = ("reg",)
    max_block_gap = 180         # VI/거래정지로 3분 이상 끊기면 블록 분리

    def __init__(self):
        super().__init__()
        self._board = {}

    def _boards(self) -> dict:
        if self._board:
            return self._board
        con = _ro(self.db_path)
        try:
            self._board = {str(r[0]): str(r[1]) for r in
                           con.execute("select symbol, market from fetch_log where market is not null")}
        finally:
            con.close()
        return self._board

    def candidate_filter(self, b: BarBlock, idx: np.ndarray) -> np.ndarray:
        # 가격제한폭 ±30%: 당일 시가 대비 ±29% 이상(상·하한가 근접) 봉은 왜곡 → 제외
        c = b.c
        keep = np.ones(len(idx), dtype=bool)
        if len(c):
            lim = c[idx] / np.maximum(c[0], 1e-9) - 1.0
            keep &= np.abs(lim) <= 0.29
        return super().candidate_filter(b, idx[keep])

    def relative_strength(self, ts, sym, sym_names, ret5, ret60, day) -> np.ndarray:
        """같은 보드(KOSPI/KOSDAQ)·같은 분의 중앙값을 뺀 상대강도."""
        boards = self._boards()
        key = np.array([boards.get(sym_names[int(s)], "?") for s in sym], dtype=object)
        vals = {}
        for d, t, k, r in zip(day.astype(str), ts, key, ret60):
            vals.setdefault((d, str(k)), {}).setdefault(int(t), []).append(float(r))
        med = {kk: {t: float(np.nanmedian(v)) for t, v in m.items()} for kk, m in vals.items()}
        out = np.full(len(ts), np.nan)
        for i, (d, t, k, r) in enumerate(zip(day.astype(str), ts, key, ret60)):
            m = med.get((d, str(k)), {}).get(int(t))
            out[i] = float(r) - m if m is not None else np.nan
        return out

    def existing_track(self) -> dict:
        out = {}
        for name, fn in (("KR_S16", "forward_trades_kr_s16.json"), ("KR_VCP", "forward_trades_kr_vcp.json")):
            p = KR_FT / fn
            if p.exists():
                d = json.loads(p.read_text())
                out[name] = dict(closed=len(d.get("closed") or []), open=len(d.get("open") or []),
                                 stats=d.get("stats"), state_file=fn)
        return out


# ───────────────────────────────────────────────────── US
class UsAdapter(_SqlAdapter):
    market = "US"
    db_path = US_DB
    price_floor = 1.0           # $1 미만 동전주 제외
    turnover_floor = 1e5        # 정규장 60분 거래대금 $10만
    offhours_turnover_floor = 3e4   # 프리/애프터 $3만(유동성 격차 반영)
    sessions = ("pre", "reg", "aft")   # 세션별 블록 분리(프리/정규/애프터 라벨이 섞이지 않는다)
    max_block_gap = 180

    def describe(self) -> dict:
        d = super().describe()
        d["session_detail"] = {"pre": "04:00-09:30 ET", "reg": "09:30-16:00 ET",
                               "aft": "16:00-20:00 ET", "dst": "zoneinfo America/New_York"}
        return d

    def candidate_filter(self, b: BarBlock, idx: np.ndarray) -> np.ndarray:
        # 정규장 개장 5분(09:30-09:35 ET)은 개장 경매 잡음 → 제외
        tod, _ = self.calendar._local(b.ts[idx])
        keep = ~((tod >= 570) & (tod < 575) & (b.session == "reg"))
        # 프리/애프터는 정규장보다 유동성 바닥을 낮춘다(별도 표기)
        floor = self.turnover_floor if b.session == "reg" else self.offhours_turnover_floor
        idx2 = idx[keep]
        c, v, tv = b.c, b.v, b.tv
        k2 = c[idx2] >= self.price_floor
        pv = np.concatenate([[0.0], np.cumsum(tv)])
        to60 = pv[idx2 + 1] - pv[np.maximum(idx2 - 59, 0)]
        k2 &= to60 >= floor
        r1 = np.zeros(len(c)); r1[1:] = np.abs(np.diff(np.log(np.maximum(c, 1e-12))))
        k2 &= r1[idx2] <= 0.30
        return idx2[k2]

    def existing_track(self) -> dict:
        out = {}
        for name, fn in (("US_GEN16", "forward_trades_gen16.json"), ("US_WAVE_RANK", "forward_trades_wave.json")):
            p = US_FT / fn
            if p.exists():
                d = json.loads(p.read_text())
                out[name] = dict(closed=len(d.get("closed") or []), open=len(d.get("open") or []),
                                 stats=d.get("stats"), run_count=d.get("run_count"), state_file=fn)
        return out


ADAPTERS = {"UP": UpbitAdapter, "KR": KrAdapter, "US": UsAdapter}
