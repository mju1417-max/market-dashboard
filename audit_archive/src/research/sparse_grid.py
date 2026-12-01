#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/sparse_grid.py — 저유동성 종목용 무거래 시간격자(sparse grid) 연구 경로.

GPT 제21차 §3 승인 사항의 구현. **운영 DB(upbit_1m.db)에는 아무것도 쓰지 않는다**
(`mode=ro` 로만 열고, 합성 0거래 봉을 만들지 않는다). 연구 전용 DB `research/sparse_grid.db`
의 `sparse_grid_panel` 에 시간격자 한 줄 = 1분 을 남긴다.

필드(§3-2 그대로)
  market, minute_ts(UTC epoch), observed_close(그 분 체결이 있을 때만 종가),
  last_trade_price(마지막 실제 체결가 — forward fill, 연구용),
  is_no_trade(그 분 무거래 확정), is_missing_fetch(수집 누락), is_unresolved(확인 불가),
  minutes_since_last_trade, active_minutes_60, turnover_5m, turnover_60m,
  trade_coverage_60, price_staleness_sec
  + 평가용 추가 열: x_r5, x_p15, x_zvol(트레일링 특징), lab, lab_code, censored, ambiguous, net
  + 품질 플래그 quality_flag.
  + 특징 버전 열: feat_ver('v1'|'v2'), x_zvol_v1(v1 시점 정의 그대로의 z 보존 — 삭제 금지, GPT 24차 P0-1)

거래대금 규칙
  · is_no_trade=1 만으로 이루어진 창 → 0 (확정 무거래)
  · 창에 is_missing_fetch=1 이나 is_unresolved=1 이 하나라도 있으면 → NULL (0 으로 대체 금지)

레이블(§3-4)
  · T 이후 **실제 경과 60분**(T+60분, 60개 분) 안의 실제 체결 캔들 고가/저가로 +5%/-3% 판정
  · 같은 1분봉에서 익절·손절이 동시 관측되면 **손절 우선** + ambiguous 카운트
  · 그 60분에 체결이 하나도 없으면 임의 가격 변화로 처리하지 않고 censored(None)
  · 수수료 0.20% 왕복 차감(net)

사용
  python3 research/sparse_grid.py --build            # 격자 구축(마켓 단위 커밋·재개 가능)
  python3 research/sparse_grid.py --recompute-v2 [--window dev] [--market ...]  # v1→v2 특징 재계산
  python3 research/sparse_grid.py --stats
  python3 research/sparse_grid.py --compare          # continuous_121 vs sparse_grid 6항목
  python3 research/sparse_grid.py --selftest
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
R = WS / "research"
sys.path.insert(0, str(R))
OP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
SG_DB = R / "sparse_grid.db"
OUT_JSON = R / "sparse_grid_compare_20261120.json"

KST = timezone(timedelta(hours=9))
# 특징 버전 — 2026-11-20 24차 P0-1: x_zvol 분자가 win[0](55분 전 5분 창)이던 결함을 고쳐
#   win[-1](현재 5분 창)로 바꿨다. v1 산출물은 x_zvol_v1 열·기존 JSON 에 그대로 보존한다.
FEAT_VER = "v2"
FEAT_VER_PREV = "v1"
FEE_PCT = 0.20          # 업비트 왕복(0.05%×2 + 슬리피지 여유) — 기존 연구와 동일
TP, SL, HOLD = 0.05, 0.03, 60
NOISE_KRW = 10.0
FLOOR_KRW = 1e9
WINDOWS = {"dev": ("2026-11-09 07:00", "2026-11-19 00:00"),
           "hold": ("2026-11-19 00:00", "2026-11-20 00:00")}

SCHEMA = """
-- ── 2026-11-20 24차: 파일 상한(512MiB)에 걸려 메인 파일이 잘렸던 패널을 **압축 저장**한다.
--   반복되는 문자열(마켓·창·라벨코드)은 사전 테이블의 정수 id 로 바꾸고, 파생 열
--   (quality_flag·trade_coverage_60·price_staleness_sec)은 뷰에서 계산한다.
--   읽기 쪽 호환: 뷰 `sparse_grid_panel` 이 예전 23열 이름·타입을 그대로 돌려준다.
CREATE TABLE IF NOT EXISTS pg_markets(id INTEGER PRIMARY KEY, market TEXT NOT NULL UNIQUE);
CREATE TABLE IF NOT EXISTS pg_windows(id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE);
CREATE TABLE IF NOT EXISTS pg_codes(id INTEGER PRIMARY KEY, code TEXT NOT NULL UNIQUE);
CREATE TABLE IF NOT EXISTS pg_panel(
  market_id INTEGER NOT NULL,
  minute_ts INTEGER NOT NULL,
  observed_close REAL,
  last_trade_price REAL,
  is_no_trade INTEGER NOT NULL,
  is_missing_fetch INTEGER NOT NULL,
  is_unresolved INTEGER NOT NULL,
  minutes_since_last_trade INTEGER,
  active_minutes_60 INTEGER,
  turnover_5m REAL,
  turnover_60m REAL,
  x_r5 REAL, x_p15 REAL, x_zvol REAL, x_zvol_v1 REAL,
  lab INTEGER, lab_code_id INTEGER, censored INTEGER NOT NULL DEFAULT 0,
  ambiguous INTEGER NOT NULL DEFAULT 0, net REAL,
  window_id INTEGER NOT NULL,
  PRIMARY KEY(market_id, minute_ts)
) WITHOUT ROWID;
-- 특징 버전은 행마다 반복하지 않고 (마켓, 창) 단위로 남긴다.
CREATE TABLE IF NOT EXISTS pg_feat_ver(
  market_id INTEGER NOT NULL, window_id INTEGER NOT NULL,
  feat_ver TEXT NOT NULL, updated_at TEXT NOT NULL,
  PRIMARY KEY(market_id, window_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS sparse_grid_market_stats(
  market TEXT NOT NULL, window TEXT NOT NULL,
  grid_minutes INTEGER, traded_minutes INTEGER, no_trade INTEGER,
  missing_fetch INTEGER, unresolved INTEGER, signal_rows INTEGER,
  first_ts INTEGER, last_ts INTEGER, built_at TEXT NOT NULL,
  PRIMARY KEY(market, window)
);
CREATE TABLE IF NOT EXISTS sparse_grid_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
-- 호환 뷰: 예전 `sparse_grid_panel` 의 23열(마켓·창·라벨코드 문자열 포함) + x_zvol_v1.
CREATE VIEW IF NOT EXISTS sparse_grid_panel AS
  SELECT m.market AS market, p.minute_ts AS minute_ts,
         p.observed_close AS observed_close, p.last_trade_price AS last_trade_price,
         p.is_no_trade AS is_no_trade, p.is_missing_fetch AS is_missing_fetch,
         p.is_unresolved AS is_unresolved,
         p.minutes_since_last_trade AS minutes_since_last_trade,
         p.active_minutes_60 AS active_minutes_60,
         p.turnover_5m AS turnover_5m, p.turnover_60m AS turnover_60m,
         CASE WHEN p.turnover_60m IS NULL THEN NULL
              ELSE p.active_minutes_60 / 60.0 END AS trade_coverage_60,
         CASE WHEN p.minutes_since_last_trade IS NULL OR p.minutes_since_last_trade < 0 THEN NULL
              ELSE p.minutes_since_last_trade * 60 END AS price_staleness_sec,
         CASE WHEN p.is_unresolved = 1 THEN 'unresolved'
              WHEN p.is_missing_fetch = 1 THEN 'missing_fetch'
              WHEN p.is_no_trade = 1 THEN 'no_trade'
              ELSE 'ok' END AS quality_flag,
         p.x_r5 AS x_r5, p.x_p15 AS x_p15, p.x_zvol AS x_zvol, p.x_zvol_v1 AS x_zvol_v1,
         p.lab AS lab, c.code AS lab_code, p.censored AS censored,
         p.ambiguous AS ambiguous, p.net AS net, w.name AS window
    FROM pg_panel p
    JOIN pg_markets m ON m.id = p.market_id
    JOIN pg_windows w ON w.id = p.window_id
    LEFT JOIN pg_codes c ON c.id = p.lab_code_id;
-- 22차 P0-1: 상태 분류를 **한 곳에서** 정의한다(상호배타).
--   실제 체결(observed_close 존재) > 수집누락 > 판정불가 > 무거래 순으로 우선하고,
--   어떤 행도 두 상태에 동시에 속하지 않는다. 네 상태의 합 == 전체 행 수.
CREATE VIEW IF NOT EXISTS sparse_grid_state AS
  SELECT market, window, minute_ts,
    CASE WHEN observed_close IS NOT NULL      THEN 'traded'
         WHEN is_missing_fetch = 1            THEN 'missing_fetch'
         WHEN is_unresolved = 1               THEN 'unresolved'
         WHEN is_no_trade = 1                 THEN 'no_trade'
         ELSE 'invalid' END AS state
  FROM sparse_grid_panel;
"""

_REF_CACHE: dict = {}


def ensure_schema(sg: sqlite3.Connection) -> None:
    """스키마·뷰 보장 + 창 사전(dev/hold) 시드."""
    sg.executescript(SCHEMA)
    for w in WINDOWS:
        sg.execute("insert or ignore into pg_windows(name) values(?)", (w,))
    sg.commit()


def _refmap(sg, table: str, col: str) -> dict:
    key = (id(sg), table)
    m = _REF_CACHE.get(key)
    if m is None:
        m = {r[1]: r[0] for r in sg.execute(f"select id,{col} from {table}")}
        _REF_CACHE[key] = m
    return m


def ref_id(sg, table: str, col: str, value, create: bool = True):
    """이름 → 사전 id(마켓·창·라벨코드). 없으면 만든다."""
    m = _refmap(sg, table, col)
    if value in m:
        return m[value]
    if not create:
        return None
    sg.execute(f"insert or ignore into {table}({col}) values(?)", (value,))
    row = sg.execute(f"select id from {table} where {col}=?", (value,)).fetchone()
    m[value] = int(row[0])
    return m[value]


def _wkey(sg, window: str) -> int:
    return int(ref_id(sg, "pg_windows", "name", window))


def _mkey(sg, market: str, create: bool = True):
    return ref_id(sg, "pg_markets", "market", market, create)


def ep(s: str) -> int:
    return int(datetime.strptime(s, "%Y-%m-%d %H:%M").replace(tzinfo=KST).timestamp())


def connect(path: Path, ro: bool = False) -> sqlite3.Connection:
    if ro:
        c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)
    else:
        c = sqlite3.connect(path, timeout=30)
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA busy_timeout=15000")
        c.execute("PRAGMA synchronous=NORMAL")
    return c


# ─────────────────────────────────────────── 순수 함수(검증 대상)
def build_grid(ts, o, h, l, c, v, tv, t0, t1, unresolved_market=False, missing_minutes=None):
    """한 마켓의 1분봉 → 밀집 시간격자(1분 간격) 배열.

    ts: 봉 시각(초, 오름차순). t0..t1-60 까지 1분 격자를 만든다.
    is_no_trade: 같은 마켓의 첫 봉~마지막 봉 사이에서 봉이 없는 분(거래소에도 봉이 없음이
                 백필 분해로 확인된 구간). is_unresolved: 첫 봉 이전·마지막 봉 이후(판정 불가).
                 2026-11-20 22차 P0-1 수리: 상폐 시장(unresolved_market)에서도 **실제 체결이 있는 분은
                 is_unresolved=0** 이다. 이전에는 상폐 2종목(KRW-SOPH·KRW-ZIL)의 체결 분 891개가
                 '체결'과 '판정불가'에 동시에 계수돼 세 상태 합이 COUNT(*)보다 정확히 891 많았다.
    missing_minutes: 집합(초) — 수집 누락으로 **확인된** 분(지금은 0, 근거는 gap_class 감사).
    """
    n = int((t1 - t0) // 60)
    g = dict(t0=t0, n=n, ts=np.full(n, -1, np.int64), obs=np.full(n, np.nan),
             tv=np.zeros(n, np.float64), has=np.zeros(n, bool),
             no_trade=np.zeros(n, bool), missing=np.zeros(n, bool), unresolved=np.zeros(n, bool))
    if n <= 0:
        return g
    if len(ts):
        idx = ((ts - t0) // 60).astype(np.int64)
        ok = (idx >= 0) & (idx < n)
        idx, ok_i = idx[ok], ok
        g["ts"][idx] = ts[ok_i]
        g["obs"][idx] = c[ok_i]
        g["tv"][idx] = tv[ok_i]
        g["has"][idx] = True
        first_i, last_i = int(idx.min()), int(idx.max())
    else:
        first_i, last_i = n, -1
    if unresolved_market:
        g["unresolved"][:] = True
        g["unresolved"][g["has"]] = False   # 체결이 실제로 있는 분은 '판정불가'가 아니다
    else:
        if first_i < n:
            g["unresolved"][:first_i] = True
            g["unresolved"][last_i + 1:] = True
        else:
            g["unresolved"][:] = True
    inside = ~g["has"] & ~g["unresolved"]
    g["no_trade"][inside] = True
    if missing_minutes:
        for m in missing_minutes:
            i = (int(m) - t0) // 60
            if 0 <= i < n:
                g["missing"][i] = True
                g["no_trade"][i] = False
    return g


def grid_derived(g, staleness_cap=None):
    """격자 배열 → last_trade_price·경과시간·60분 창 지표·trade_coverage."""
    n, has, obs, tv = g["n"], g["has"], g["obs"], g["tv"]
    ltp = np.full(n, np.nan)
    mslt = np.full(n, -1, np.int64)
    last_i = -10 ** 9
    last_p = np.nan
    for i in range(n):
        if has[i]:
            last_i, last_p = i, obs[i]
        if last_i >= 0:
            ltp[i] = last_p
            mslt[i] = i - last_i
    active60 = np.zeros(n, np.int64)
    cs = np.concatenate([[0], np.cumsum(has.astype(np.int64))])
    for i in range(n):
        a = max(0, i - 59)
        active60[i] = cs[i + 1] - cs[a]
    tv5 = np.full(n, np.nan)
    tv60 = np.full(n, np.nan)
    bad = (g["missing"] | g["unresolved"]).astype(np.int64)
    csb = np.concatenate([[0], np.cumsum(bad)])
    cstv = np.concatenate([[0], np.cumsum(np.where(has, tv, 0.0))])
    for i in range(n):
        a5, a60 = max(0, i - 4), max(0, i - 59)
        if csb[i + 1] - csb[a5] == 0:
            tv5[i] = cstv[i + 1] - cstv[a5]
        if csb[i + 1] - csb[a60] == 0:
            tv60[i] = cstv[i + 1] - cstv[a60]
    cov60 = np.where(np.isnan(tv60), np.nan, active60 / 60.0)
    stale = np.where(mslt >= 0, mslt * 60, np.nan)
    g.update(ltp=ltp, mslt=mslt, active60=active60, tv5=tv5, tv60=tv60, cov60=cov60, stale=stale)
    return g


def sparse_feats(g, feat_ver: str = FEAT_VER):
    """트레일링 특징 — t 까지의 값만 쓴다(미래 고가/저가·미래 체결 금지).

    x_r5   : last_trade_price[t] / last_trade_price[t-5] - 1
    x_p15  : last_trade_price[t-5] / last_trade_price[t-20] - 1
    x_zvol : 5분 거래대금(확정 무거래=0, 미확인=NULL) 의 직전 11창 대비 z-score
             (NULL 이 하나라도 있으면 NaN → 신호 불가: 수집 누락을 0 거래로 보지 않는다)
             v2(2026-11-20 24차 P0-1): 분자 = win[-1] (현재 5분 창), 기준 = win[:-1] (직전 11창).
             v1(보존용): 분자 = win[0] (55분 전 창) — 23차 A-4 에서 발견된 결함.
             online_evaluator.compute_feats 의 z_vol 과 같은 시점 정렬이다.
    """
    ltp, tv5, n = g["ltp"], g["tv5"], g["n"]
    r5 = np.full(n, np.nan)
    p15 = np.full(n, np.nan)
    if n > 20:
        r5[5:] = ltp[5:] / ltp[:-5] - 1.0
        p15[20:] = ltp[15:-5] / ltp[:-20] - 1.0
    z = np.full(n, np.nan)
    W = 12
    for i in range(25, n):
        win = tv5[i - 5 * (W - 1): i + 1: 5]
        if len(win) == W and not np.isnan(win).any():
            num = win[-1] if feat_ver == FEAT_VER else win[0]
            base = win[:-1] if feat_ver == FEAT_VER else win[1:]
            sd = base.std()
            z[i] = (num - base.mean()) / max(sd, 1e-9)
    g.update(r5=r5, p15=p15, zvol=z)
    return g


def zvol_series(tv5: np.ndarray, feat_ver: str = FEAT_VER) -> np.ndarray:
    """sparse_feats 의 z 계산을 **전체 1분 격자 배열**에 대해 벡터화한 것(마이그레이션·검증용).

    sparse_feats 와 수학적으로 동일하다(같은 창·같은 ddof=0·같은 1e-9 하한).
    """
    n = len(tv5)
    z = np.full(n, np.nan)
    W = 12
    if n <= 5 * (W - 1):
        return z
    off = 5 * np.arange(-(W - 1), 1)
    idx = np.arange(-int(off[0]), n)
    M = tv5[idx[:, None] + off[None, :]]
    ok = ~np.isnan(M).any(1)
    if feat_ver == FEAT_VER:
        num, base = M[:, -1], M[:, :-1]
    else:
        num, base = M[:, 0], M[:, 1:]
    sd = base.std(1)
    z[idx[ok]] = (num[ok] - base.mean(1)[ok]) / np.maximum(sd[ok], 1e-9)
    return z


def label_forward_bars(entry, fwd_hi, fwd_lo, close_end, tp=TP, sl=SL, fee_pct=FEE_PCT):
    """전방 체결 캔들(고가/저가 배열) → (lab, code, ambiguous, net%)."""
    if entry is None or not np.isfinite(entry) or entry <= 0:
        return None, "no_entry", 0, None
    if len(fwd_hi) == 0:
        return None, "no_trade_in_window", 0, None
    hit_tp = fwd_hi >= entry * (1 + tp)
    hit_sl = fwd_lo <= entry * (1 - sl)
    it = int(np.argmax(hit_tp)) if hit_tp.any() else 10 ** 6
    isl = int(np.argmax(hit_sl)) if hit_sl.any() else 10 ** 6
    amb = 1 if (hit_tp.any() and hit_sl.any() and it == isl) else 0
    if it < isl:
        return 1, "tp", amb, tp * 100 - fee_pct
    if isl < it:
        return 0, "sl", amb, -sl * 100 - fee_pct
    if hit_tp.any() and hit_sl.any():          # 같은 봉 동시 충족 → 보수적 손절
        return 0, "sl_same_bar", 1, -sl * 100 - fee_pct
    if close_end is None or not np.isfinite(close_end) or close_end <= 0:
        return None, "no_close", 0, None
    net = (close_end / entry - 1.0) * 100 - fee_pct
    return (1 if net > 0 and (close_end / entry - 1.0) >= tp else 0), "time", amb, net


# ─────────────────────────────────────────── 구축
def read_market(c, market, lo, hi):
    rows = c.execute("select ts_utc,open,high,low,close,volume,trade_price from candles_1m"
                     " where market=? and ts_utc>=? and ts_utc<=? order by ts_utc",
                     (market, _iso(lo), _iso(hi))).fetchall()
    if not rows:
        return None
    a = np.array(rows, dtype=object)
    ts = np.array([int(datetime.strptime(str(x)[:19], "%Y-%m-%dT%H:%M:%S")
                       .replace(tzinfo=timezone.utc).timestamp()) for x in a[:, 0]], dtype=np.int64)
    return dict(ts=ts,
                o=a[:, 1].astype(np.float64), h=a[:, 2].astype(np.float64),
                l=a[:, 3].astype(np.float64), c=a[:, 4].astype(np.float64),
                v=a[:, 5].astype(np.float64), tv=a[:, 6].astype(np.float64))


def _iso(sec):
    return datetime.fromtimestamp(int(sec), timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def build(window="dev", only=None, limit=None, full_grid=True, force=False):
    """한 창의 시간격자를 만든다(마켓 단위 커밋 → 중단해도 이어서 재개).

    full_grid=True 면 **모든 1분**을 저장한다(무거래·판정불가 분 포함 → 필드 의미가 행마다 보인다).
    특징·라벨은 그 분에 실제 체결이 있고 가격이 잡음 하한(10원) 이상일 때만 계산한다.
    """
    lo_s, hi_s = WINDOWS[window]
    lo, hi = ep(lo_s), ep(hi_s)
    # 25차 P0-3: 쓰기 전에 (a) 파일 상한 여유 (b) 아카이브된 구간인지 확인한다.
    import sparse_shards as SH
    SH.guard_capacity()
    _assert_not_archived(SH, lo, hi, window)
    op = connect(OP_DB, ro=True)
    sg = connect(SG_DB)
    sg.executescript(SCHEMA)
    markets = [r[0] for r in op.execute("select distinct market from candles_1m order by market")]
    done = {r[0] for r in sg.execute("select market from sparse_grid_market_stats where window=?", (window,))}
    if force and only:                      # 지정 마켓만 지우고 다시 만든다(22차 P0-1 재산출)
        for m_ in only:
            sg.execute("delete from sparse_grid_panel where window=? and market=?", (window, m_))
            sg.execute("delete from sparse_grid_market_stats where window=? and market=?", (window, m_))
        sg.commit()
        done -= set(only)
    todo = [m for m in markets if m not in done]
    if only:
        todo = [m for m in todo if m in set(only)]
    if limit:
        todo = todo[:limit]
    t_start = time.time()
    for k, m in enumerate(todo):
        A = read_market(op, m, lo - 3600, hi + 3600)
        if A is None:
            sg.execute("insert or replace into sparse_grid_market_stats values(?,?,?,?,?,?,?,?,?,?,?)",
                       (m, window, 0, 0, 0, 0, 0, 0, None, None, _now()))
            sg.commit()
            continue
        n_full = int((hi - lo) // 60)
        g = build_grid(A["ts"], A["o"], A["h"], A["l"], A["c"], A["v"], A["tv"], lo, hi,
                       unresolved_market=m in ("KRW-SOPH", "KRW-ZIL"))
        g["hi"] = np.full(g["n"], np.nan)
        g["lo"] = np.full(g["n"], np.nan)
        g["close"] = np.full(g["n"], np.nan)
        idx = ((A["ts"] - lo) // 60).astype(np.int64)
        ok = (idx >= 0) & (idx < g["n"])
        g["hi"][idx[ok]] = A["h"][ok]
        g["lo"][idx[ok]] = A["l"][ok]
        g["close"][idx[ok]] = A["c"][ok]
        g = grid_derived(g)
        g = sparse_feats(g)
        base_idx = set(int(i) for i in np.flatnonzero(g["has"] & (g["obs"] >= NOISE_KRW)))
        ev = {}
        for i in base_idx:
            ev[i] = _label_row(g, i)
        n = g["n"]
        lab = np.full(n, -1, np.int64)
        cens = np.zeros(n, np.int8)
        amb = np.zeros(n, np.int8)
        net = np.full(n, np.nan)
        code = np.array([""] * n, dtype=object)
        for i, (lb, cd, cs, am, nt) in ev.items():
            if lb is not None:
                lab[i] = int(lb)
            cens[i] = 1 if cs else 0
            amb[i] = am
            code[i] = cd or ""
            if nt is not None:
                net[i] = nt
        ts_list = [int(lo + i * 60) for i in range(n)]
        mid_ = _mkey(sg, m)
        wid_ = _wkey(sg, window)
        code_ids = [None if (not c) else ref_id(sg, "pg_codes", "code", c) for c in code.tolist()]
        rows = list(zip([mid_] * n, ts_list,
                        _nl(g["obs"]), _nl(g["ltp"]),
                        [int(x) for x in g["no_trade"]], [int(x) for x in g["missing"]],
                        [int(x) for x in g["unresolved"]],
                        [int(x) for x in g["mslt"]], [int(x) for x in g["active60"]],
                        _nl(g["tv5"]), _nl(g["tv60"]),
                        _nl(g["r5"]), _nl(g["p15"]), _nl(g["zvol"]), [None] * n,
                        [None if x < 0 else int(x) for x in lab], code_ids,
                        [int(x) for x in cens], [int(x) for x in amb], _nl(net), [wid_] * n))
        sg.executemany("insert or replace into pg_panel("
                       "market_id,minute_ts,observed_close,last_trade_price,is_no_trade,"
                       "is_missing_fetch,is_unresolved,minutes_since_last_trade,active_minutes_60,"
                       "turnover_5m,turnover_60m,x_r5,x_p15,x_zvol,x_zvol_v1,lab,lab_code_id,"
                       "censored,ambiguous,net,window_id) values("
                       + ",".join(["?"] * 21) + ")", rows)
        sg.execute("insert or replace into pg_feat_ver values(?,?,?,?)",
                   (mid_, wid_, FEAT_VER, _now()))
        sg.execute("insert or replace into sparse_grid_market_stats values(?,?,?,?,?,?,?,?,?,?,?)",
                   (m, window, n, int(g["has"].sum()), int(g["no_trade"].sum()),
                    int(g["missing"].sum()), int(g["unresolved"].sum()), len(base_idx),
                    int(A["ts"].min()), int(A["ts"].max()), _now()))
        sg.commit()
        del rows
        if (k + 1) % 25 == 0:
            print(f"    build {window} {k+1}/{len(todo)}  {time.time()-t_start:.0f}s", flush=True)
    sg.execute("insert or replace into sparse_grid_meta values(?,?)",
               (f"built:{window}", json.dumps(dict(markets=len(todo), at=_now(),
                                                   lo=lo_s, hi=hi_s, full_grid=full_grid),
                                              ensure_ascii=False)))
    sg.commit()
    sg.close()
    op.close()
    return dict(window=window, markets=len(todo), sec=round(time.time() - t_start, 1))


def _assert_not_archived(SH, lo: int, hi: int, window: str) -> None:
    """아카이브된 구간에 새로 쓰면 통합 리더가 활성 행을 가려(shadowing) 결과가 안 보인다 — 먼저 막는다.

    되돌리기: `python3 research/sparse_shards.py --restore <샤드>` 로 샤드를 활성으로 복원한 뒤 재구축한다.
    """
    try:
        c = SH.connect_active(ro=True)
        hits = [r for r in c.execute("select shard,t_start,t_end from shard_catalog"
                                     " where status in ('verified','pruned') and t_start<? and t_end>?",
                                     (hi, lo))]
        c.close()
    except sqlite3.OperationalError:
        return
    if hits:
        raise SystemExit(
            "이 창 구간이 이미 아카이브(shard)에 있습니다: "
            + ", ".join(f"{h[0]}({SH.day_str(SH.kst_day(h[1]))})" for h in hits)
            + " — 재구축하려면 `python3 research/sparse_shards.py --restore <shard>` 로 먼저 복원하세요.")


def _nl(a):
    """numpy float 배열 → NaN 은 None 인 파이썬 리스트."""
    return [None if not np.isfinite(x) else float(x) for x in a]


# ─────────────────────────────── v1 → v2 특징 마이그레이션(24차 P0-1)
def ensure_v2_columns(sg: sqlite3.Connection) -> dict:
    """패널에 v2 열(feat_ver·x_zvol_v1)을 보장한다. 기존 v1 행은 건드리지 않는다."""
    sg.executescript(SCHEMA)
    cols = [r[1] for r in sg.execute("pragma table_info(sparse_grid_panel)")]
    added = []
    if "x_zvol_v1" not in cols:
        sg.execute("alter table sparse_grid_panel add column x_zvol_v1 REAL")
        added.append("x_zvol_v1")
    if "feat_ver" not in cols:
        sg.execute("alter table sparse_grid_panel add column feat_ver TEXT")
        added.append("feat_ver")
    sg.commit()
    return dict(added=added, columns=len(cols))


def recompute_v2(window: str = "dev", only=None, limit=None, verbose: bool = True) -> dict:
    """저장된 v1 패널의 **x_zvol 을 v2(현재 창 정렬)로 재계산**한다.

    · v1 값은 지우지 않고 x_zvol_v1 열로 옮긴다(이미 채워져 있으면 보존 — 재실행 안전).
    · 특징 계산은 저장된 turnover_5m 시계열만 다시 쓰므로 원본 캐시를 다시 읽지 않는다
      (build 시점과 수학적으로 동일 — zvol_series).
    · 마켓 단위 커밋·pg_feat_ver 로 재개 가능(중단해도 이어서 돈다).
    """
    t0 = time.time()
    sg = connect(SG_DB)
    ensure_schema(sg)
    try:
        import sparse_shards as SH
        _cat = SH.catalog(SH.connect_active(ro=True), ("verified", "pruned"))
        if _cat:
            print(f"    [주의] 아카이브된 구간 {len(_cat)}개는 활성 표에 없다 — 이 함수는 활성 행만 재계산한다."
                  f" 전체 재계산은 `sparse_shards.py --restore all` 후 실행하세요.", flush=True)
    except Exception:
        pass
    wid_ = _wkey(sg, window)
    ms = [r[0] for r in sg.execute("select m.market from pg_panel p join pg_markets m on m.id=p.market_id"
                                  " where p.window_id=? group by m.market order by m.market", (wid_,))]
    if only:
        keep = set(only)
        ms = [m for m in ms if m in keep]
    done = {r[0] for r in sg.execute("select market_id from pg_feat_ver where window_id=? and feat_ver=?",
                                     (wid_, FEAT_VER))}
    todo = [(m, _mkey(sg, m)) for m in ms if _mkey(sg, m) not in done]
    if limit:
        todo = todo[:limit]
    upd = 0
    sg.execute("pragma wal_autocheckpoint=400")
    sg.execute("create temp table if not exists zupd(minute_ts integer primary key, z real, old real)")
    for k, (m, mid_) in enumerate(todo):
        rows = sg.execute("select minute_ts,turnover_5m,x_zvol from pg_panel"
                          " where market_id=? and window_id=? order by minute_ts", (mid_, wid_)).fetchall()
        if not rows:
            continue
        tv5 = np.array([np.nan if r[1] is None else float(r[1]) for r in rows], dtype=float)
        z = zvol_series(tv5, FEAT_VER)
        sg.execute("delete from zupd")
        sg.executemany("insert into zupd values(?,?,?)",
                       [(int(rows[i][0]), None if not np.isfinite(z[i]) else float(z[i]),
                         None if rows[i][2] is None else float(rows[i][2]))
                        for i in range(len(rows))])
        # v1 보존(coalesce) + v2 저장을 한 문장으로 — 행별 UPDATE 문장 4백만 번보다 50~100배 빠르다.
        sg.execute("update pg_panel set x_zvol=zupd.z, x_zvol_v1=coalesce(x_zvol_v1, x_zvol)"
                   " from zupd where pg_panel.market_id=? and pg_panel.window_id=?"
                   " and pg_panel.minute_ts=zupd.minute_ts", (mid_, wid_))
        sg.execute("insert or replace into pg_feat_ver values(?,?,?,?)", (mid_, wid_, FEAT_VER, _now()))
        sg.commit()
        upd += len(rows)
        if verbose and (k + 1) % 50 == 0:
            print(f"    v2 {window} {k+1}/{len(todo)} markets  rows={upd}  {time.time()-t0:.0f}s",
                  flush=True)
    left = sg.execute("select count(*) from pg_panel p where p.window_id=? and not exists"
                      " (select 1 from pg_feat_ver v where v.market_id=p.market_id"
                      "  and v.window_id=p.window_id and v.feat_ver=?)", (wid_, FEAT_VER)).fetchone()[0]
    sg.execute("insert or replace into sparse_grid_meta values(?,?)",
               (f"feat_ver:{window}",
                json.dumps(dict(feat_ver=FEAT_VER, at=_now(), markets=len(todo), rows=upd,
                                rows_left_v1=int(left), sec=round(time.time() - t0, 1)),
                           ensure_ascii=False)))
    sg.commit()
    sg.close()
    out = dict(window=window, markets=len(todo), rows_updated=upd, rows_left_v1=int(left),
               sec=round(time.time() - t0, 1))
    if verbose:
        print(json.dumps(out, ensure_ascii=False))
    return out


def _label_row(g, i):
    """평가 행 하나의 라벨 → (lab, code, censored, ambiguous, net_pct)."""
    n = g["n"]
    if not g["has"][i]:
        return None, "no_entry_trade", True, 0, None
    ent = g["obs"][i]
    end = i + HOLD
    if end >= n:
        return None, "window_incomplete", True, 0, None
    sel = slice(i + 1, end + 1)
    has = g["has"][sel]
    if not has.any():
        return None, "no_trade_in_window", True, 0, None
    hi = np.where(has, g["hi"][sel], -np.inf)
    lo = np.where(has, g["lo"][sel], np.inf)
    last_j = int(np.flatnonzero(has)[-1])
    close_end = g["close"][i + 1 + last_j]
    lab, code, amb, net = label_forward_bars(ent, hi, lo, close_end)
    return lab, code, (lab is None), amb, net


def _f(x, as_int=False):
    if x is None:
        return None
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    if not np.isfinite(v):
        return None
    return int(v) if as_int else v


# ────────────────────────── 레거시 평판 테이블 → 압축형(24차 P0-1, 2026-11-20)
def migrate_legacy(new_path: Path = R / "sparse_grid.new.db", legacy: Path = SG_DB,
                   verbose: bool = True) -> dict:
    """v1/v2 열이 든 레거시 패널을 읽어 압축 스키마로 옮긴다.

    왜: 파일 상한(512MiB)에 걸려 레거시 파일이 잘렸다(page_count 144,792 > 파일 131,072 페이지).
        읽기는 WAL 로 가능하지만 체크포인트가 실패해 쓰기가 안 되는 상태다.
    옮길 때: ① v1 z 는 x_zvol_v1 에 보존(coalesce(x_zvol_v1, x_zvol)) ② x_zvol 은 v2 로 **재계산**
             ③ 반복 문자열은 사전 id 로, 파생 열은 뷰에서 계산.
    """
    t0 = time.time()
    src = sqlite3.connect(f"file:{legacy}?mode=ro", uri=True, timeout=60)
    if new_path.exists():
        new_path.unlink()
    for suffix in ("-wal", "-shm"):
        p = Path(str(new_path) + suffix)
        if p.exists():
            p.unlink()
    dst = sqlite3.connect(new_path, timeout=60)
    dst.execute("PRAGMA journal_mode=WAL")
    dst.execute("PRAGMA synchronous=OFF")
    dst.execute("PRAGMA cache_size=-200000")
    ensure_schema(dst)
    cols = [r[1] for r in src.execute("pragma table_info(sparse_grid_panel)")]
    has_v1col = "x_zvol_v1" in cols
    q = ("select market,window,minute_ts,observed_close,last_trade_price,is_no_trade,"
         "is_missing_fetch,is_unresolved,minutes_since_last_trade,active_minutes_60,"
         "turnover_5m,turnover_60m,x_r5,x_p15,x_zvol," + ("x_zvol_v1" if has_v1col else "NULL") +
         ",lab,lab_code,censored,ambiguous,net"
         " from sparse_grid_panel order by market, minute_ts")
    n_rows = n_group = 0
    cur_mkt = None
    cur_win = None
    buf = []

    def flush(mkt, win, rows):
        nonlocal n_rows, n_group
        if not rows:
            return
        mid_ = _mkey(dst, mkt)
        wid_ = _wkey(dst, win)
        tv5 = np.array([np.nan if r[10] is None else float(r[10]) for r in rows], dtype=float)
        z2 = zvol_series(tv5, FEAT_VER)
        out = []
        cids = {}
        for i, r in enumerate(rows):
            code = r[17]
            cid = None
            if code:
                if code not in cids:
                    cids[code] = ref_id(dst, "pg_codes", "code", code)
                cid = cids[code]
            out.append((mid_, int(r[2]), r[3], r[4], int(r[5]), int(r[6]), int(r[7]),
                        None if r[8] is None else int(r[8]),
                        None if r[9] is None else int(r[9]),
                        r[10], r[11], r[12], r[13],
                        None if not np.isfinite(z2[i]) else float(z2[i]),
                        (r[15] if r[15] is not None else r[14]),
                        None if r[16] is None else int(r[16]), cid,
                        int(r[18]), int(r[19]), r[20], wid_))
        dst.executemany("insert or replace into pg_panel values(" + ",".join(["?"] * 21) + ")", out)
        dst.execute("insert or replace into pg_feat_ver values(?,?,?,?)", (mid_, wid_, FEAT_VER, _now()))
        n_rows += len(out)
        n_group += 1
        if verbose and n_group % 50 == 0:
            print(f"    migrate {n_group} groups  {n_rows} rows  {time.time()-t0:.0f}s", flush=True)

    for r in src.execute(q):
        key = (r[0], r[1])
        if key != (cur_mkt, cur_win):
            flush(cur_mkt, cur_win, buf)
            buf = []
            cur_mkt, cur_win = key
        buf.append(r)
    flush(cur_mkt, cur_win, buf)
    # 마켓 통계·메타 복사
    dst.executemany("insert or replace into sparse_grid_market_stats values(?,?,?,?,?,?,?,?,?,?,?)",
                    src.execute("select * from sparse_grid_market_stats").fetchall())
    dst.executemany("insert or replace into sparse_grid_meta values(?,?)",
                    src.execute("select * from sparse_grid_meta").fetchall())
    dst.commit()
    chk = dict(rows=n_rows, groups=n_group,
               markets=dst.execute("select count(*) from pg_markets").fetchone()[0],
               codes=dst.execute("select count(*) from pg_codes").fetchone()[0],
               grid_minutes=dst.execute("select sum(grid_minutes) from sparse_grid_market_stats").fetchone()[0],
               traded=dst.execute("select count(*) from pg_panel where observed_close is not null").fetchone()[0],
               sec=round(time.time() - t0, 1), path=str(new_path))
    dst.execute("pragma wal_checkpoint(TRUNCATE)")
    dst.close()
    src.close()
    chk["db_bytes"] = new_path.stat().st_size
    if verbose:
        print(json.dumps(chk, ensure_ascii=False))
    return chk


def _now():
    return datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")


# ─────────────────────────────────────────── 비교(§3-5)
def _panel_table(conn) -> str:
    """25차 P0-3: 이 연결이 통합 뷰(panel_all)를 갖고 있으면 그것으로, 아니면 pg_panel."""
    try:
        import sparse_shards as SH
        return SH.panel_table(conn)
    except Exception:
        return "pg_panel"


def compare(windows=("dev", "hold")):
    """§3-5: 같은 시장·기간에서 continuous_121 vs sparse_grid 6항목 비교.

    시장별로 읽고 집계해 메모리를 상수로 유지한다(4백만 행 전체를 들고 있지 않는다).
    """
    import auto_researcher as AR
    op = connect(OP_DB, ro=True)
    import sparse_shards as SH
    sg = SH.open_panel(readonly=True)          # 활성 + 아카이브 샤드(25차 P0-3)
    markets = [r[0] for r in op.execute("select distinct market from candles_1m order by market")]
    out = dict(generated_at=_now(),
               params=dict(fee_pct=FEE_PCT, tp=TP, sl=SL, hold=HOLD, budget_per_day=10,
                           cooldown_sec=1800, windows=WINDOWS),
               windows={})
    for w in windows:
        lo_s, hi_s = WINDOWS[w]
        lo, hi = ep(lo_s), ep(hi_s)
        n_days = max(1, int(round((hi - lo) / 86400)))
        acc = {k: _empty_acc(n_days) for k in ("continuous", "sparse")}
        for m in markets:
            A = read_market(op, m, lo - 3600, hi + 3600)
            if A is None:
                continue
            _acc_continuous(acc["continuous"], m, A, lo, hi, n_days)
            _acc_sparse(acc["sparse"], m, sg, w, n_days)
        out["windows"][w] = {k: _finish(v, len(markets), n_days) for k, v in acc.items()}
    sg.close()
    op.close()
    OUT_JSON.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    return out


def _empty_acc(n_days):
    return dict(rows=0, labelled=0, censored=0, markets=0, events=[], signals={},
                sig_n=0, sel_lab=[], sel_net=[], sel_tv5=[], sel_tv60=[], n_days=n_days)


def _acc_continuous(acc, m, A, lo, hi, n_days):
    """continuous_121 패널 행 + **같은 보수적 라벨**(손절 우선)을 다시 계산해 공정 비교한다.

    기존 패널 라벨(lab)은 '+5% 도달 여부'만 본다(손절 무시) → 두 방법의 정밀도를 그대로
    비교하면 continuous 쪽이 유리하게 부풀려진다. 그래서 두 방법 모두
    `label_forward_bars`(동일 1분봉 동시 충족 시 손절 우선)로 통일한다.
    """
    import auto_researcher as AR
    rows = AR.panel_rows("UP", m, A, lo, hi, None)
    if not rows:
        return
    acc["markets"] += 1
    tsA, hA, lA, cA = A["ts"], A["h"], A["l"], A["c"]
    ev, sigs = [], {"ACCEL": [], "ZVOL2.5": []}
    for r in rows:
        ts, r5, p15, zvol, lab_tp, net_dc = r[2], r[7], r[23], r[15], r[25], r[26]
        k = int(np.searchsorted(tsA, int(ts)))
        if k >= len(tsA) or tsA[k] != int(ts):
            lab, code, cens = None, "no_bar", True
            net = None
        elif k + HOLD >= len(tsA):
            lab, code, cens, net = None, "window_incomplete", True, None
        else:
            lab, code, amb, net = label_forward_bars(float(cA[k]), hA[k + 1:k + HOLD + 1],
                                                     lA[k + 1:k + HOLD + 1], float(cA[k + HOLD]))
            cens = lab is None
        acc["rows"] += 1
        if lab is not None:
            acc["labelled"] += 1
        if cens:
            acc["censored"] += 1
        if lab == 1:
            ev.append(int(ts))
        rec = dict(ts=int(ts), lab=lab, net=net, lab_tp=int(lab_tp))
        if r5 >= 0.02 and r5 >= 2 * p15:
            sigs["ACCEL"].append(rec)
        if zvol >= 2.5 and r5 >= 0.01:
            sigs["ZVOL2.5"].append(rec)
    acc["events"].append((m, sorted(ev)))
    for k2, v in sigs.items():
        acc["signals"].setdefault(k2, []).append((m, v))


def _sparse_cur(sg: sqlite3.Connection, market: str, window: str):
    """한 마켓·창의 체결 분 특징 커서(압축 테이블 직접 질의 — 조인 뷰보다 10배 빠르다)."""
    mid_ = _mkey(sg, market, create=False)
    wid_ = _wkey(sg, window)
    if mid_ is None:
        return []
    pt = _panel_table(sg)
    return sg.execute(f"select minute_ts,observed_close,x_r5,x_p15,x_zvol,x_zvol_v1,lab,lab_code_id,"
                      f"censored,net,turnover_5m,turnover_60m,active_minutes_60"
                      f" from {pt} where market_id=? and window_id=? and observed_close is not null"
                      f" order by minute_ts", (mid_, wid_))


def _acc_sparse(acc, m, sg, w, n_days, zcol: str = "x_zvol"):
    cur = _sparse_cur(sg, m, w)
    zidx = 4 if zcol == "x_zvol" else 5
    ev, sigs, n = [], {"ACCEL": [], "ZVOL2.5": []}, 0
    for row in cur:
        ts, price, r5, p15, zvolv, zvol1, lab, code, cens, net, tv5, tv60, act = row
        n += 1
        if lab is not None:
            acc["labelled"] += 1
            if lab == 1:
                ev.append(int(ts))
            acc["sel_tv5"].append(tv5 or 0.0)
            acc["sel_tv60"].append(tv60 or 0.0)
        if cens:
            acc["censored"] += 1
        if r5 is None or p15 is None:
            continue
        zz = zvolv if zidx == 4 else zvol1
        rec = dict(ts=int(ts), lab=int(lab) if lab is not None else None, net=net,
                   tv5=tv5, tv60=tv60, act=act)
        if r5 >= 0.02 and r5 >= 2 * p15:
            sigs["ACCEL"].append(rec)
        if zz is not None and zz >= 2.5 and r5 >= 0.01:
            sigs["ZVOL2.5"].append(rec)
    acc["rows"] += n
    if n:
        acc["markets"] += 1
    acc["events"].append((m, sorted(ev)))
    for k, v in sigs.items():
        acc["signals"].setdefault(k, []).append((m, v))


def _finish(acc, n_markets, n_days):
    ev_all, dedup = [], []
    for m, ev in acc["events"]:
        ev_all += [t for t in ev]
        last = -10 ** 9
        for t in sorted(ev):
            if t - last > 3600:
                dedup.append((m, t))
                last = t
    rules = {}
    for name in ("ACCEL", "ZVOL2.5"):
        per = dict(acc["signals"].get(name, []))
        picked = []
        for m, lst in per.items():
            picked += _select_fifo(lst)
        lab = [r["lab"] for r in picked if r["lab"] is not None]
        nets = [r["net"] for r in picked if r.get("net") is not None]
        sig_ts = {m: sorted(r["ts"] for r in lst) for m, lst in per.items()}
        hits = 0
        for m, t in dedup:
            arr = sig_ts.get(m, [])
            # t 직전 60분 안에 신호가 있었는가(마지막 신호만 보면 충분)
            lo_i = 0
            for s in arr:
                if s > t:
                    break
                if t - s <= 3600:
                    hits += 1
                    break
        lab_tp = [r.get("lab_tp") for r in picked if r.get("lab_tp") is not None]
        rules[name] = dict(n_signals=len(picked), n_labelled=len(lab),
                           precision_tp_only=round(sum(1 for x in lab_tp if x == 1) / len(lab_tp), 4) if lab_tp else None,
                           precision=round(sum(1 for x in lab if x == 1) / len(lab), 4) if lab else None,
                           mean_net=round(float(np.mean(nets)), 3) if nets else None,
                           per_day=round(len(picked) / n_days, 2) if n_days else None,
                           false_per_day=round(sum(1 for x in lab if x == 0) / n_days, 2) if lab else None,
                           capture_hits=hits, capture=round(hits / len(dedup), 4) if dedup else None)
    trade = None
    if acc["sel_tv5"]:
        tv5 = np.array(acc["sel_tv5"], dtype=float)
        tv60 = np.array(acc["sel_tv60"], dtype=float)
        trade = dict(n=int(len(tv5)),
                     share_tv5_100k=round(float((tv5 >= 100_000).mean()), 4),
                     share_tv60_1e9=round(float((tv60 >= 1e9).mean()), 4),
                     median_tv5=float(np.median(tv5)),
                     median_tv60=float(np.median(tv60)))
    return dict(markets_analyzable=acc["markets"], markets_total=n_markets,
                share_markets=round(acc["markets"] / n_markets, 4) if n_markets else None,
                rows=acc["rows"], labelled=acc["labelled"],
                censored=acc["censored"],
                censored_rate=round(acc["censored"] / acc["rows"], 4) if acc["rows"] else None,
                events=len(ev_all), events_dedup=len(dedup), rules=rules,
                tradeable=trade, n_days=n_days)


def _select_fifo(rows, per_day=10, cd=1800):
    rows = sorted(rows, key=lambda r: r["ts"])
    last, cnt_day, out = {}, {}, []
    for r in rows:
        day = int((r["ts"] + 9 * 3600) // 86400)
        if cnt_day.get(day, 0) >= per_day:
            continue
        if r["ts"] - last.get(day, -10 ** 9) < cd:
            continue
        last[day] = r["ts"]
        cnt_day[day] = cnt_day.get(day, 0) + 1
        out.append(r)
    return out


def _stats(sel, rows_all, n_days):
    lab = [r["lab"] for r in sel if r["lab"] is not None]
    prec = (sum(1 for x in lab if x == 1) / len(lab)) if lab else None
    nets = [r["net"] for r in sel if r.get("net") is not None]
    return dict(n_signals=len(sel), n_labelled=len(lab), precision=round(prec, 4) if prec is not None else None,
                mean_net=round(float(np.mean(nets)), 3) if nets else None,
                per_day=round(len(sel) / n_days, 2) if n_days else None)


def _cmp_window(cont, sparse, n_markets):
    def summarize(d, method):
        n_days = 10 if method == "cont" else 10
        res = dict(markets_analyzable=sum(1 for m, v in d.items() if v),
                   rows=sum(len(v) for v in d.values()),
                   labelled=sum(1 for v in d.values() for r in v if r.get("lab") is not None),
                   censored=sum(1 for v in d.values() for r in v
                                if r.get("lab") is None or r.get("cens")),
                   events=0, events_dedup=0, accel={}, zvol={}, tradeable={})
        ev = []
        for m, v in d.items():
            for r in v:
                if r.get("lab") == 1:
                    ev.append((m, r["ts"]))
        res["events"] = len(ev)
        dedup = []
        last = {}
        for m, t in sorted(ev, key=lambda x: x[1]):
            if t - last.get(m, -10 ** 9) > 3600:
                dedup.append((m, t))
                last[m] = t
        res["events_dedup"] = len(dedup)
        for name, key, thr in (("accel", None, None), ("zvol", None, None)):
            sel = []
            for m, v in d.items():
                for r in v:
                    if method == "cont":
                        ok = (r["r5"] >= 0.02 and r["r5"] >= 2 * r["p15"]) if name == "accel" \
                            else (r["zvol"] >= 2.5 and r["r5"] >= 0.01)
                    else:
                        ok = (r["r5"] is not None and r["p15"] is not None and r["r5"] >= 0.02
                              and r["r5"] >= 2 * r["p15"]) if name == "accel" else \
                            (r["zvol"] is not None and r["r5"] is not None
                             and r["zvol"] >= 2.5 and r["r5"] >= 0.01)
                    if ok:
                        sel.append(dict(r, market=m))
            picked = []
            for m in d:
                picked += _select_fifo([r for r in sel if r["market"] == m])
            st = _stats(picked, None, n_days)
            # 사전포착: 독립 사건 중 신호가 직전 60분에 있던 비율
            sig_ts = {}
            for r in sel:
                sig_ts.setdefault(r["market"], []).append(r["ts"])
            hits = 0
            for m, t in dedup:
                arr = sorted(sig_ts.get(m, []))
                if any(0 <= t - s <= 3600 for s in arr[-5:]):
                    hits += 1
            st["capture"] = round(hits / len(dedup), 4) if dedup else None
            st["capture_hits"] = hits
            res[name] = st
        if method == "sparse":
            tr = [r for v in d.values() for r in v if r.get("lab") is not None]
            res["tradeable"] = dict(
                n=len(tr),
                share_tv5_100k=round(sum(1 for r in tr if (r.get("tv5") or 0) >= 100_000) / len(tr), 4) if tr else None,
                share_tv60_1e9=round(sum(1 for r in tr if (r.get("tv60") or 0) >= 1e9) / len(tr), 4) if tr else None,
                median_tv5=float(np.median([r.get("tv5") or 0 for r in tr])) if tr else None,
            )
        else:
            res["tradeable"] = dict(note="continuous_121 은 기준선 필터(60분 거래대금 ≥10억)를 통과한 행만 존재")
        res["coverage"] = dict(
            markets_total=n_markets,
            markets_with_rows=res["markets_analyzable"],
            share=round(res["markets_analyzable"] / n_markets, 4) if n_markets else None,
            censored_rate=round(res["censored"] / res["rows"], 4) if res["rows"] else None,
        )
        return res
    return dict(continuous=summarize(cont, "cont"), sparse=summarize(sparse, "sparse"))


def stats():
    sg = connect(SG_DB)
    out = {}
    for w in WINDOWS:
        r = sg.execute("select count(*), sum(traded_minutes), count(distinct market),"
                       " sum(no_trade), sum(missing_fetch), sum(unresolved), sum(signal_rows),"
                       " sum(grid_minutes) from sparse_grid_market_stats where window=?", (w,)).fetchone()
        out[w] = dict(rows=r[0], traded=r[1], markets=r[2], no_trade=r[3], missing=r[4],
                      unresolved=r[5], signal_rows=r[6], grid_minutes=r[7])
    sg.close()
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--build", action="store_true")
    ap.add_argument("--window", default="dev", choices=list(WINDOWS))
    ap.add_argument("--limit", type=int, default=None)
    ap.add_argument("--market", nargs="*", default=None)
    ap.add_argument("--force", action="store_true", help="--market 과 함께 쓰면 그 마켓을 지우고 재구축")
    ap.add_argument("--stats", action="store_true")
    ap.add_argument("--compare", action="store_true")
    ap.add_argument("--recompute-v2", action="store_true",
                    help="저장된 v1 패널의 x_zvol 을 v2(현재 창)로 재계산·보존(x_zvol_v1)")
    a = ap.parse_args(argv)
    if a.build:
        print(json.dumps(build(a.window, only=a.market, limit=a.limit, force=a.force),
                         ensure_ascii=False))
    if a.recompute_v2:
        recompute_v2(a.window, only=a.market, limit=a.limit)
    if a.stats:
        print(json.dumps(stats(), ensure_ascii=False, indent=1))
    if a.compare:
        print(json.dumps(compare(), ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
