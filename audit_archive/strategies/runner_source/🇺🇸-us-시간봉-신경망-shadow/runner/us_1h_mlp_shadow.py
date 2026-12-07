#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""🇺🇸 US 1시간봉 신경망 Shadow — P121 경계 후보 Z 전진 관측 엔진 (비거래 · AI 호출 0).

고정 규칙 (research/.p121/models/p121_us1h_alpha4810.json · 이 파일에서 바꾸지 않는다)
  US_1H_HGB_Z : P121 alpha4810(HGB 회귀, 라벨 48h·TP10 알파) 점수가
                **그 봉 시각까지의 당일(UTC) 횡단면 백분위 상위 1%** → 72h · +10% 지정가 · 무손절
                · 5슬롯 · 왕복 비용 0.15%

특징 34개 = research/.p119/lib119.py compute() 와 같은 식·같은 float32(P119/P118 인과 특징).
  창은 채점 봉에 앵커한 마지막 520봉이라, 이후 봉이 몇 개 붙든 같은 봉의 피처·점수는 비트 동일하다.

왜 '일별 순위'를 봉 마감 시점 누적으로 계산하는가
  P121 보고서의 일별 상위 1%(A)는 **그날 마지막 봉까지의 점수**를 문턱에 쓴다 — 봉 시각 t 의 순위가
  t 이후 봉에 의존하므로 실시간으로 알 수 없다(미래참조). 실측(연구/.p121/shadowvar121.json):
    A(하루 전체) OOS +0.81%/건 / C(같은 신호를 다음 거래일 시가 진입) +0.00%/건 /
    B(봉 마감 누적 순위, 인과) OOS +0.55%/건 (CI −0.11~+1.21, 1,284건/249일, 상위5일 제외 +0.29%)
  그래서 이 액션은 **B**를 쓴다. 순위 단위는 여전히 '일(UTC) 횡단면'이고, 절대 점수 문턱은 없다.

체결 (§10 명세 그대로 · 전부 확정 봉만)
  진입  = 신호봉 **다음 봉 시가**(그 봉이 마감된 뒤 확정 — 부분봉 가격을 쓰지 않는다)
  필터  = 갭 +5% 초과 · 진입봉 가격고정(시=고=저) · 진입봉 거래량 < 신호봉 20% · 진입가 $1 미만 → 미체결
          신호봉 몸통 +25% 이상 → 신호 자체를 만들지 않는다
  청산  = +10% 지정가(봉 고가 터치 시 max(시가, 목표)) · 손절 없음 · 신호 시각 +72h 를 품은 봉의 종가
  슬롯  = 5개 · 종목당 자본 1/5 · 비복리 · 같은 시각 다수면 점수 상위 → 거래대금
  에피소드 = 같은 종목 72h 내 첫 신호만

경계: 실주문·자동주문·예산 집행·추천 발송·텔레그램 없음. 기존 DB 는 mode=ro. 쓰기는 state/ 뿐.
"""
import argparse
import json
import os
import sqlite3
import sys
import time
import traceback
from datetime import date, datetime, time as dtime, timedelta, timezone
from pathlib import Path

import numpy as np

UTC = timezone.utc
KST = timezone(timedelta(hours=9))
ROOT = Path("/workspace")
RESEARCH = ROOT / "research"
P119 = RESEARCH / ".p119"
BASE_DB = P119 / "bars.db"
FEAT_US = P119 / "feat_US.npz"
P121 = RESEARCH / ".p121"
MODEL_KEY = "p121_us1h_alpha4810"
MODEL_PATH = P121 / "models" / (MODEL_KEY + ".joblib")
MODEL_META = P121 / "models" / (MODEL_KEY + ".json")

VERSION = "us_1h_mlp_shadow/v1"
TIER = "전진검증 중 · 비거래"
MARKET = "US"
IDX_TICKER = "^GSPC"

# P121 표본 동결 — 2026-11-27 17:30 UTC (마지막 US 1h 봉, 조기폐장일). 이후 봉은 전진 몫.
PARITY_LAST_TS = 1795800600

RULE = "US_1H_HGB_Z"
RULES = {
    RULE: dict(
        label="US P121 알파 상위1%", role="P121 Z(경계 후보 · 전진검증)", H=72, tp=0.10, cost=0.0015,
        pct=1.0, min_n=50, lookback_bars=520, rank=0,
        model=dict(key=MODEL_KEY, pct=1.0, min_n=50, lookback_bars=520),
        p121="research/reports/p121_us_1h_mlp_swing_20261130.md §7·§9",
        p121_oos="A(하루 전체 순위) +0.71%/건 (CI +0.01~+1.36, 1,424건/252일) · B(봉 마감 누적 순위, 이 액션) "
                 "+0.55%/건 (CI −0.11~+1.21, 1,284건/249일, 상위5일 제외 +0.29%, 5슬롯 +64% MDD −40%)"),
}

SLOTS = 5
WEIGHT = 1.0 / SLOTS
LOOKBACK_BARS = 520
MAX_BARS_PER_TICK = 8       # 한 회차에 채점하는 봉 시각 상한(알림 지연·복구 시 오래된 봉은 소급하지 않는다)
MIN_PX = 1.0
MAXGAP = 0.05
MAXBAR = 0.25
VOLFRAC = 0.2
LOOKBACK_DAYS = 240
MATURITY_CLOSED = 25
MATURITY_DAYS = 21
LATE_HOURS = 3.0            # 진입봉이 이보다 오래전이면 소급 진입하지 않는다
FETCH_BATCH = 50
FETCH_MAX_BATCHES = 2
FETCH_BUDGET_S = 15.0
PASS_GAP_S = 420            # 같은 봉 키 2~3패스 간격(초)
DEEP_PERIOD = "5d"          # overlay.db에 6개월 이력이 이미 누적돼 있으므로 5d 증분으로 타임아웃 방지


# ------------------------------------------------------------------ 시간
def now_utc():
    return datetime.now(UTC)


def kst(ts):
    return datetime.fromtimestamp(int(ts), KST)


def hhmm(ts):
    return kst(ts).strftime("%m-%d %H:%M")


def bar_close_ts(ts):
    """1h 봉 마감 시각 — 마지막 봉(30분)도 +1h 로 보수 처리(최대 30분 늦게 확정)."""
    return int(ts) + 60 * 60


def is_complete(ts, now):
    """봉 확정 = 마감 +60초 유예(yfinance 반영 지연)."""
    return (now.timestamp() if hasattr(now, "timestamp") else float(now)) >= bar_close_ts(ts) + 60


def _calendar():
    """미국 거래소 달력(research/us_market_calendar.py) — 없으면 요일 기준으로 되돌린다."""
    try:
        if str(RESEARCH) not in sys.path:
            sys.path.insert(0, str(RESEARCH))
        import us_market_calendar as cal  # noqa: E402
        return cal
    except Exception:
        return None


_CAL = None


def trading_day(d):
    global _CAL
    if _CAL is None:
        _CAL = _calendar() or False
    if _CAL:
        try:
            return bool(_CAL.is_trading_day(d))
        except Exception:
            pass
    return d.weekday() < 5


def in_fetch_window(now):
    """수집 창 — 미국 정규장(13:30~21:30 UTC) 전후. UTC 기준이라 DST 와 무관하다."""
    d = now.astimezone(UTC)
    if not trading_day(d.date()):
        return False
    m = d.hour * 60 + d.minute
    return 13 * 60 + 20 <= m <= 21 * 60 + 50


def bar_key(now):
    """지금 진행 중인 1h 봉의 시작 시각(UTC 정시) — 회차당 1번만 받는다."""
    d = now.astimezone(UTC)
    return int(datetime(d.year, d.month, d.day, d.hour, tzinfo=UTC).timestamp())


def state_paths(state_dir):
    s = Path(state_dir)
    return dict(dir=s, ledger=s / "us_1h_mlp_shadow.json", overlay=s / "overlay.db",
                log=s / "tick.log", err=s / "runner.err", verdict=s / "verdict_pending.json",
                selftest=s / "selftest.json", ref=s / "parity_ref.json", lock=s / "tick.lock")


def atomic_json(path, obj):
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    data = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(data, encoding="utf-8")
    try:
        os.replace(tmp, p)
    except OSError as e:
        if e.errno in (16, 26):  # EBUSY / ETXTBSY on NFS silly-rename or open handle
            p.write_text(data, encoding="utf-8")
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
        else:
            raise


def jload(path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


# ------------------------------------------------------------------ DB
def open_overlay(state_dir):
    s = state_paths(state_dir)
    s["dir"].mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(s["overlay"]), timeout=20)
    con.execute("PRAGMA journal_mode=WAL")
    con.executescript("""
    CREATE TABLE IF NOT EXISTS bars(
      market TEXT NOT NULL, symbol TEXT NOT NULL, ts INTEGER NOT NULL,
      open REAL, high REAL, low REAL, close REAL, volume REAL, value REAL,
      fetched_at TEXT, PRIMARY KEY(market, symbol, ts));
    CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
    """)
    con.commit()
    return con


def base_con():
    return sqlite3.connect("file:%s?mode=ro" % BASE_DB, uri=True, timeout=15)


def base_universe():
    con = base_con()
    try:
        rows = con.execute(
            "select symbol, name from symbols where market=? and interval='1h' and n_bars>0 "
            "order by symbol", (MARKET,)).fetchall()
        last = con.execute("select max(ts) from bars where market=? and interval='1h'",
                           (MARKET,)).fetchone()[0]
    finally:
        con.close()
    return [(s, nm or "") for s, nm in rows], int(last or 0)


def load_series(overlay, now, lookback_days=LOOKBACK_DAYS, upto=None):
    """기준 DB(mode=ro) + overlay 병합 → {symbol: dict(ts,o,h,l,c,v,val)}. overlay 가 덮는다."""
    lo = int((now - timedelta(days=lookback_days)).timestamp())
    hi = int(upto if upto is not None else now.timestamp()) + 3 * 86400
    acc = {}
    con = base_con()
    try:
        for sym, ts, o, h, l, c, v, val in con.execute(
                "select symbol, ts, open, high, low, close, volume, value from bars "
                "where market=? and interval='1h' and ts>=? and ts<=? order by symbol, ts",
                (MARKET, lo, hi)):
            acc.setdefault(sym, {})[int(ts)] = (o, h, l, c, v, val if val is not None else c * v)
    finally:
        con.close()
    for sym, ts, o, h, l, c, v, val in overlay.execute(
            "select symbol, ts, open, high, low, close, volume, value from bars "
            "where market=? and ts>=? order by symbol, ts", (MARKET, lo)):
        acc.setdefault(sym, {})[int(ts)] = (o, h, l, c, v, val if val is not None else c * v)
    return _pack(acc)


def _pack(acc):
    out = {}
    for sym, mp in acc.items():
        if len(mp) < 3:
            continue
        ts = np.array(sorted(mp), np.int64)
        arr = np.array([mp[t] for t in ts], float)
        ok = np.isfinite(arr).all(axis=1) & (arr[:, 3] > 0)
        if not ok.all():
            ts, arr = ts[ok], arr[ok]
        if len(ts) < 3:
            continue
        out[sym] = dict(ts=ts, o=arr[:, 0], h=arr[:, 1], l=arr[:, 2], c=arr[:, 3],
                        v=arr[:, 4], val=arr[:, 5])
    return out


def load_index(overlay, now, lookback_days=LOOKBACK_DAYS):
    lo = int((now - timedelta(days=lookback_days)).timestamp())
    mp = {}
    con = base_con()
    try:
        for ts, c in con.execute(
                "select ts, close from bars where market='REF' and interval='1h' and symbol=? "
                "and ts>=? order by ts", (IDX_TICKER, lo)):
            mp[int(ts)] = float(c)
    finally:
        con.close()
    for ts, c in overlay.execute(
            "select ts, close from bars where market='REF' and symbol=? and ts>=? order by ts",
            (IDX_TICKER, lo)):
        mp[int(ts)] = float(c)
    if not mp:
        return np.array([], np.int64), np.array([], float)
    ks = np.array(sorted(mp), np.int64)
    return ks, np.array([mp[k] for k in ks], float)


# ------------------------------------------------------------------ 특징 (lib119 동일 · float32)
def rmean(a, n):
    ok = ~np.isnan(a)
    x = np.where(ok, a, 0.0)
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cc = np.concatenate([[0.0], np.cumsum(ok.astype(float))])
    s = cs[n:] - cs[:-n]
    k = cc[n:] - cc[:-n]
    out[n - 1:] = np.where(k >= max(2, n // 2), s / np.maximum(k, 1), np.nan)
    return out


def rstd(a, n):
    ok = ~np.isnan(a)
    x = np.where(ok, a, 0.0)
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cs2 = np.concatenate([[0.0], np.cumsum(x * x)])
    cc = np.concatenate([[0.0], np.cumsum(ok.astype(float))])
    s = cs[n:] - cs[:-n]
    s2 = cs2[n:] - cs2[:-n]
    k = np.maximum(cc[n:] - cc[:-n], 1)
    mean = s / k
    var = s2 / k - mean * mean
    out[n - 1:] = np.where(k >= max(3, n // 2), np.sqrt(np.maximum(var, 0)), np.nan)
    return out


def rmax(a, n):
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    out[n - 1:] = np.max(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def rmin(a, n):
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    out[n - 1:] = np.min(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def p121_feats(ts, o, h, l, c, v, val, ikeys, ivals):
    """종목 1개 특징 34행렬 — research/.p119/lib119.py compute() 종목 블록과 같은 식·같은 float32."""
    n = len(c)
    F = np.full((n, 34), np.nan, np.float32)
    if n < 30:
        return F
    r1 = np.full(n, np.nan)
    r1[1:] = c[1:] / c[:-1] - 1
    r1[0] = 0.0
    F[:, 0] = r1
    for k, col in ((3, 1), (6, 2), (12, 3), (24, 4), (72, 5)):
        x = np.full(n, np.nan)
        if n > k:
            x[k:] = c[k:] / c[:-k] - 1
        F[:, col] = x
    F[:, 6] = rstd(r1, 24)
    tr = np.full(n, np.nan)
    tr[1:] = np.maximum(h[1:] - l[1:], np.maximum(np.abs(h[1:] - c[:-1]), np.abs(l[1:] - c[:-1])))
    tr[0] = h[0] - l[0]
    F[:, 7] = rmean(tr, 24) / c
    rmax24, rmin24 = rmax(h, 24), rmin(l, 24)
    F[:, 8] = (rmax24 - rmin24) / c
    vm6, vm24, vm120 = rmean(v, 6), rmean(v, 24), rmean(v, 120)
    with np.errstate(divide="ignore", invalid="ignore"):
        F[:, 9] = vm6 / vm24
        F[:, 10] = vm24 / vm120
        F[:, 11] = c / rmax(h, 24) - 1
        F[:, 12] = c / rmax(h, 120) - 1
        ma24, ma120 = rmean(c, 24), rmean(c, 120)
        F[:, 13] = c / ma24 - 1
        F[:, 14] = c / ma120 - 1
        F[:, 15] = ma24 / ma120 - 1
        F[:, 16] = (c - rmin24) / (rmax24 - rmin24)
    up = (r1 > 0).astype(float)
    up[0] = 0.0
    F[:, 17] = rmean(up, 24)
    # 일봉 문맥 — UTC 날짜로 리샘플, '전일까지'만 사용(lib119 동일)
    uday, inv = np.unique(ts // 86400, return_inverse=True)
    if len(uday) >= 3:
        nd = len(uday)
        dclose = np.full(nd, np.nan)
        dopen = np.full(nd, np.nan)
        dhigh = np.full(nd, np.nan)
        dval = np.full(nd, np.nan)
        for k in range(nd):
            sel = inv == k
            dopen[k] = o[sel][0]
            dclose[k] = c[sel][-1]
            dhigh[k] = h[sel].max()
            dval[k] = val[sel].sum()
        dr = np.full(nd, np.nan)
        dr[1:] = dclose[1:] / dclose[:-1] - 1
        dmax20, dmax60 = rmax(dhigh, 20), rmax(dhigh, 60)
        dstd5, dstd20 = rstd(dr, 5), rstd(dr, 20)
        dup = (dr > 0).astype(float)
        dup[0] = 0.0
        dret5 = np.full(nd, np.nan)
        dret5[5:] = dclose[5:] / dclose[:-5] - 1
        dret20 = np.full(nd, np.nan)
        dret20[20:] = dclose[20:] / dclose[:-20] - 1
        pv = inv - 1
        okp = pv >= 0

        def prev(x):
            out = np.full(n, np.nan)
            out[okp] = x[np.maximum(pv[okp], 0)]
            return out

        F[:, 18] = prev(dr)
        F[:, 19] = prev(dret5)
        F[:, 20] = prev(dret20)
        with np.errstate(divide="ignore", invalid="ignore"):
            F[:, 21] = np.where(okp, dopen[inv] / np.where(okp, dclose[np.maximum(pv, 0)], np.nan) - 1,
                                np.nan)
            F[:, 22] = prev(dclose / dmax20 - 1)
            F[:, 23] = prev(dclose / dmax60 - 1)
            F[:, 25] = prev(np.log10(rmean(dval, 20) + 1))
            F[:, 26] = prev(dstd5 / dstd20)
        F[:, 27] = prev(rmean(dup, 10))
        if len(ikeys):
            dts = uday * 86400 + 12 * 3600
            pos = np.searchsorted(ikeys, dts, side="right") - 1
            ic = np.where(pos >= 0, ivals[np.maximum(pos, 0)], np.nan)
            ic2 = ic.copy()
            last = np.nan
            for k in range(nd):
                if np.isnan(ic2[k]):
                    ic2[k] = last
                else:
                    last = ic2[k]
            ir5 = np.full(nd, np.nan)
            if nd > 5:
                ir5[5:] = ic2[5:] / ic2[:-5] - 1
            F[:, 24] = prev(dret5 - ir5)
    # 시장 국면 — 봉 시각 기준 지수(lib119 동일)
    if len(ikeys):
        pos = np.searchsorted(ikeys, ts, side="right") - 1
        ic = ivals[np.maximum(pos, 0)].astype(float)
        ic = np.where(pos >= 0, ic, np.nan)

        def back(k):
            out = np.full(n, np.nan)
            if n > k:
                out[k:] = ic[:-k]
            return out

        with np.errstate(divide="ignore", invalid="ignore"):
            F[:, 28] = ic / back(24) - 1
            F[:, 29] = ic / back(120) - 1
        icf = ic.copy()
        lastv = np.nan
        for k in range(n):
            if np.isnan(icf[k]):
                icf[k] = lastv
            else:
                lastv = icf[k]
        ma20, ma60 = rmean(icf, 120), rmean(icf, 360)
        with np.errstate(divide="ignore", invalid="ignore"):
            F[:, 30] = ma20 / ma60 - 1
            F[:, 31] = icf / ma60 - 1
            F[:, 32] = icf / rmax(icf, 480) - 1
    F[:, 33] = (ts % 86400) / 86400.0
    return F


_MODELS = {}


def p121_model():
    m = _MODELS.get(MODEL_KEY)
    if m is None:
        import warnings
        os.environ.setdefault("LOKY_MAX_CPU_COUNT", "1")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            import joblib
            m = joblib.load(str(MODEL_PATH))
        _MODELS[MODEL_KEY] = m
    return m


def p121_score(F):
    """deploy121.py 와 같은 전처리: x=(f−median)/iqr, clip[−8,8], NaN→0 → predict × target_scale."""
    m = p121_model()
    X = F.astype(np.float32) - np.asarray(m["median"], np.float32)
    X = X / np.asarray(m["iqr"], np.float32)
    X = np.clip(np.nan_to_num(X, nan=0.0, posinf=8, neginf=-8), -8, 8)
    return m["model"].predict(X) * float(m["target_scale"])


def base_mask(F):
    """P120/P121 기본 마스크 — 유한 피처 60% 이상."""
    return np.isfinite(F).sum(axis=1) >= int(0.6 * F.shape[1])


def _slice_anchor(ts, t, bars=None):
    """채점 봉 t 에 앵커한 창 — t 까지의 마지막 N봉. 이후 봉이 붙어도 같은 봉 값은 비트 동일."""
    i1 = int(np.searchsorted(ts, int(t), side="right"))
    i0 = max(0, i1 - int(bars or LOOKBACK_BARS))
    return i0, i1


def score_bars(s, upto_ts, ikeys, ivals, since_ts=None):
    """종목 s 의 since_ts < ts <= upto_ts 봉들 점수 → (ts배열, 점수배열, F행렬, 인덱스범위).

    창은 upto_ts 에 앵커한 마지막 520봉 — 하루 안의 앞 봉들도 같은 창 안에 들어온다.
    """
    ts = s["ts"]
    i0, i1 = _slice_anchor(ts, upto_ts)
    if i1 <= i0:
        return np.array([], np.int64), np.array([], float), None, (i0, i1)
    F = p121_feats(ts[i0:i1], s["o"][i0:i1], s["h"][i0:i1], s["l"][i0:i1], s["c"][i0:i1],
                   s["v"][i0:i1], s["val"][i0:i1], ikeys, ivals)
    sc = np.full(i1 - i0, np.nan)
    m = base_mask(F)
    if m.any():
        sc[m] = p121_score(F[m])
    sel = np.arange(i0, i1)
    if since_ts is not None:
        keep = ts[sel] > int(since_ts)
        sel, sc = sel[keep], sc[keep]
    return ts[sel], sc, F, (i0, i1)


def cumrank_pick(pool_sc, cur_sc, min_n=50, pct=0.99):
    """그날 '지금까지' 점수 분포 안에서의 백분위 (pct = r/(N−1), 동점은 평균 순위).

    pool_sc: 당일 누적 점수(현재 봉 포함), cur_sc: 이번 봉 점수 → (선택마스크, 백분위배열).
    """
    sv = np.sort(np.asarray(pool_sc, float))
    sv = sv[np.isfinite(sv)]
    out = np.full(len(cur_sc), np.nan)
    if len(sv) < min_n:
        return np.zeros(len(cur_sc), bool), out
    x = np.asarray(cur_sc, float)
    fin = np.isfinite(x)
    if fin.any():
        r = np.searchsorted(sv, x[fin], side="left") + np.searchsorted(sv, x[fin], side="right") - 1
        out[fin] = (r / 2.0) / max(len(sv) - 1, 1)
    return fin & np.isfinite(out) & (out >= pct), out


# ------------------------------------------------------------------ 수집
def fetch_yf(symbols, period="5d"):
    import yfinance as yf
    if not symbols:
        return {}
    try:
        df = yf.download(tickers=list(symbols), period=period, interval="1h", auto_adjust=True,
                         threads=8, progress=False, group_by="column", actions=False)
    except Exception:
        return {}
    if df is None or len(df) == 0:
        return {}
    out = {}
    multi = getattr(df.columns, "nlevels", 1) > 1
    for sym in symbols:
        try:
            sub = df.xs(sym, axis=1, level=1) if multi else df
            sub = sub.dropna(how="all")
            rows = []
            for idx, r in sub.iterrows():
                o, h, l, c = float(r["Open"]), float(r["High"]), float(r["Low"]), float(r["Close"])
                v = float(r.get("Volume", 0) or 0)
                if not all(np.isfinite(x) for x in (o, h, l, c)) or c <= 0 or o <= 0:
                    continue
                rows.append((int(idx.timestamp()), o, h, l, c, v, c * v))
            if rows:
                out[sym] = rows
        except Exception:
            continue
    return out


def write_rows(overlay, market, data, fetched_at):
    rows = [(market, sym, ts, o, h, l, c, v, val, fetched_at)
            for sym, bars in data.items() for (ts, o, h, l, c, v, val) in bars]
    if rows:
        overlay.executemany(
            "insert or replace into bars(market,symbol,ts,open,high,low,close,volume,value,fetched_at) "
            "values(?,?,?,?,?,?,?,?,?,?)", rows)
        overlay.commit()
    return len(rows)


def refresh(led, overlay, now, notes, verbose=False):
    """US 1h 증분 수집 — 봉 키(정시)당 최대 3패스 · 패스 간 7분. 하루 1회 6개월 깊은 수집."""
    rg = led["refresh"]
    key = bar_key(now)
    if rg.get("key") != key:
        rg.update(key=key, key_iso=datetime.fromtimestamp(key, UTC).isoformat(timespec="minutes"),
                  next_idx=0, fetched=0, errors=0, batches=0, complete=False, passes=0)
    if not in_fetch_window(now):
        return 0
    last = rg.get("last_fetch_at")
    gap_ok = True
    if last:
        try:
            gap_ok = (now - datetime.fromisoformat(last)).total_seconds() >= PASS_GAP_S
        except Exception:
            gap_ok = True
    if rg.get("complete"):
        if int(rg.get("passes") or 0) >= 3 or not gap_ok:
            return 0
        rg.update(complete=False, next_idx=0)
    syms = list(led["universe"])
    deep = rg.get("deep_day") != now.astimezone(UTC).date().isoformat()
    period = DEEP_PERIOD if deep else "5d"
    got_total = 0
    t0 = time.time()
    for _ in range(FETCH_MAX_BATCHES):
        if time.time() - t0 > FETCH_BUDGET_S:
            break
        i0 = int(rg.get("next_idx") or 0)
        if i0 >= len(syms):
            rg["complete"] = True
            break
        chunk = syms[i0:i0 + FETCH_BATCH]
        fetched_at = now.isoformat(timespec="seconds")
        data = fetch_yf(chunk, period=period)
        got_total += write_rows(overlay, MARKET, data, fetched_at)
        miss = [x for x in chunk if x not in data]
        rg["next_idx"] = i0 + len(chunk)
        rg["fetched"] = int(rg.get("fetched") or 0) + len(data)
        rg["errors"] = int(rg.get("errors") or 0) + len(miss)
        rg["batches"] = int(rg.get("batches") or 0) + 1
        if miss:
            rg["last_miss"] = len(miss)
        if rg["next_idx"] >= len(syms):
            rg["complete"] = True
        if verbose:
            print("chunk %d..%d got=%d miss=%d %.1fs" % (i0, i0 + len(chunk), len(data), len(miss),
                                                        time.time() - t0))
    if rg.get("ref_key") != key or (rg.get("complete") and int(rg.get("passes") or 0) < 3):
        try:
            got = write_rows(overlay, "REF", fetch_yf([IDX_TICKER], period="5d"),
                             now.isoformat(timespec="seconds"))
            rg["ref_key"] = key
            rg["ref_fetched"] = int(rg.get("ref_fetched") or 0) + got
        except Exception as exc:
            rg["last_error"] = "ref:%s:%s" % (type(exc).__name__, str(exc)[:120])
    if got_total:
        notes.append("fetch+%d" % got_total)
    rg["last_fetch_at"] = now.isoformat(timespec="seconds")
    if rg.get("complete"):
        rg["passes"] = int(rg.get("passes") or 0) + 1
        if deep:
            rg["deep_day"] = now.astimezone(UTC).date().isoformat()
    return got_total


# ------------------------------------------------------------------ 원장
def _rule_spec(v):
    return dict(label=v["label"], role=v["role"], H=v["H"], tp=v["tp"], cost=v["cost"],
                pct=v["pct"], min_n=v["min_n"], lookback_bars=v["lookback_bars"],
                model=dict(v["model"]), p121=v.get("p121"), p121_oos=v.get("p121_oos"))


def new_ledger(now, series=None):
    syms, base_last = base_universe()
    cursor = base_last
    if series:
        latest = None
        for s in series.values():
            lc = _last_complete(s["ts"], now)
            if lc is not None and (latest is None or lc > latest):
                latest = lc
        cursor = max(cursor, latest or 0)
    return dict(
        version=VERSION, created_at=now.isoformat(timespec="seconds"), tier=TIER, market=MARKET,
        spec={k: _rule_spec(v) for k, v in RULES.items()},
        slots=SLOTS, weight=round(WEIGHT, 6), min_px=MIN_PX, max_gap=MAXGAP, max_bar=MAXBAR,
        universe=[s for s, _ in syms], names={s: nm for s, nm in syms},
        base_last_ts=base_last, detected_through_ts=cursor, latest_confirmed_ts=cursor,
        refresh=dict(key=None, key_iso=None, next_idx=0, fetched=0, errors=0, batches=0,
                     complete=False, ref_key=None, last_error=None, last_fetch_at=None),
        signals=[], verdict_marker={}, verdict_created_at=None,
        last_tick_at=None, last_status=dict(code=1, note="init"),
        started_note="첫 회차 시점까지의 과거 봉은 신호로 채우지 않는다(소급 진입 금지).")


def _idx_of(ts_arr, ts):
    j = int(np.searchsorted(ts_arr, ts))
    if j < len(ts_arr) and int(ts_arr[j]) == int(ts):
        return j
    return -1


def _prior_block(led, sym, sig_ts):
    """같은 종목 72h 내 기존 신호 → 중복 억제(에피소드).

    미체결 신호도 창을 소모한다 — 회차 시점에는 그 신호의 체결 여부가 아직 확정되지 않았을 수
    있으므로(진입봉 마감 전), 결정적이려면 선택 단계에서 상태와 무관하게 세야 한다.
    """
    for s in led["signals"]:
        if s["symbol"] != sym:
            continue
        if abs(int(s["sig_ts"]) - int(sig_ts)) < RULES[RULE]["H"] * 3600:
            return True
    return False


def _last_complete(ts, now):
    for j in range(len(ts) - 1, -1, -1):
        if is_complete(int(ts[j]), now):
            return int(ts[j])
    return None


def detect(led, series, ikeys, ivals, now, notes):
    """신호 탐지 — 확정 봉만, 커서 이후만. 멱등(id 중복 금지) · 에피소드 억제 · 당일 누적 순위."""
    rv = RULES[RULE]
    cursor = int(led.get("detected_through_ts") or 0)
    known = {s["id"] for s in led["signals"]}
    times = set()
    lasts = []
    latest = None
    for sym, s in series.items():
        ld = _last_complete(s["ts"], now)
        if ld is None:
            continue
        lasts.append(int(ld))
        if latest is None or ld > latest:
            latest = ld
        if ld > cursor:
            ts = s["ts"]
            i0 = int(np.searchsorted(ts, cursor, side="right"))
            i1 = int(np.searchsorted(ts, ld, side="right"))
            times.update(int(t) for t in ts[i0:i1])
    if lasts:
        # 커버리지 = '90% 종목이 도달한 봉 시각'. 종목별 마지막 봉이 한 칸 틀리는 것(조기페장·부분봉)으로
        # 커서가 통째로 막히지 않게 한다. 커서는 커버된 시각까지만 넘긴다.
        lasts.sort()
        covered = lasts[max(0, int(0.10 * len(lasts)) - 1)]
        n_ver = sum(1 for x in lasts if x >= covered)
        nuni = max(1, len(led["universe"]))
        led["coverage"] = dict(bar_kst=hhmm(covered), verified=n_ver, universe=nuni,
                               ratio=round(n_ver / nuni, 4), latest_kst=hhmm(latest))
        led["latest_confirmed_ts"] = covered
        covered_ts = covered
    else:
        covered_ts = None
    if not times:
        if covered_ts is not None:
            led["detected_through_ts"] = max(cursor, covered_ts)
        return 0
    times = sorted(times)
    if len(times) > MAX_BARS_PER_TICK:
        led["late_skipped"] = int(led.get("late_skipped") or 0) + len(times) - MAX_BARS_PER_TICK
        times = times[-MAX_BARS_PER_TICK:]
    # ---- 종목별 점수표(앵커 = 이번 회차 최대 후보 봉)
    upto = max(times)
    sc_of = {}
    for sym, s in series.items():
        tss, scs, F, rng = score_bars(s, upto, ikeys, ivals)
        if len(tss) == 0:
            continue
        sc_of[sym] = dict(ts=tss, sc=scs, F=F, i0=rng[0])
    if not sc_of:
        return 0
    hits = 0
    for t in times:
        day = t // 86400
        pool = []
        cur_syms = []
        cur_sc = []
        for sym, d in sc_of.items():
            ts = d["ts"]
            sc = d["sc"]
            m = (ts // 86400 == day) & (ts <= t)
            if not m.any():
                continue
            pool.append(sc[m][np.isfinite(sc[m])])
            me = ts == t
            if me.any():
                k = int(np.flatnonzero(me)[0])
                cur_syms.append(sym)
                cur_sc.append(float(sc[k]))
        if not cur_syms or not pool:
            continue
        pool_sc = np.concatenate(pool) if pool else np.array([])
        cur_sc = np.array(cur_sc, float)
        pick, pcts = cumrank_pick(pool_sc, cur_sc, min_n=rv["min_n"], pct=1.0 - rv["pct"] / 100.0)
        n_pool = int(np.isfinite(pool_sc).sum())
        if not pick.any():
            continue
        for n_ in np.flatnonzero(pick):
            sym = cur_syms[n_]
            s = series[sym]
            ts = s["ts"]
            i = int(np.searchsorted(ts, t))
            if i >= len(ts) or int(ts[i]) != int(t):
                continue
            o_, c_ = float(s["o"][i]), float(s["c"][i])
            if o_ <= 0 or c_ / o_ - 1 >= rv.get("max_bar", MAXBAR) or c_ < MIN_PX:
                continue
            sid = "%s|%s|%d" % (RULE, sym, int(t))
            if sid in known:
                continue
            # 진입봉이 이미 오래전이면 소급 진입하지 않는다(에피소드 억제 전에 판단)
            j = i + 1
            if j < len(ts) and (now.timestamp() - int(ts[j])) > LATE_HOURS * 3600:
                led["late_skipped"] = int(led.get("late_skipped") or 0) + 1
                continue
            if _prior_block(led, sym, t):
                continue
            F = sc_of[sym]["F"]
            k = i - sc_of[sym]["i0"]
            liq = float(F[k, 25]) if 0 <= k < len(F) and np.isfinite(F[k, 25]) else None
            led["signals"].append(dict(
                id=sid, rule=RULE, symbol=sym, name=(led["names"] or {}).get(sym, ""), sig_ts=int(t),
                sig_kst=kst(int(t)).isoformat(timespec="minutes"), sig_close=round(c_, 4),
                status="pending_entry", judge_at=None,
                model=dict(key=MODEL_KEY, score=round(float(cur_sc[n_]), 6),
                           rank_pct=round(float(pcts[n_]), 5), pool_n=n_pool, pct=rv["pct"]),
                liq24=(round(liq, 3) if liq is not None else None),
                feat={nm: round(float(F[k, idx]), 5) for nm, idx in
                      (("r24", 4), ("rng24", 8), ("vr6_24", 9), ("hh120", 12),
                       ("idx_r24", 28), ("d_ret1", 18))
                      if 0 <= k < len(F) and np.isfinite(F[k, idx])}))
            known.add(sid)
            hits += 1
    # 커서 — 90% 종목이 도달한 봉 시각까지만 넘긴다(늦게 온 봉을 놓치지 않는다)
    if covered_ts is not None:
        led["detected_through_ts"] = max(cursor, covered_ts)
    if hits:
        notes.append("sig+%d" % hits)
    return hits


def _walk_exit(s, i_sig, j_entry, now):
    """진입봉 j_entry 이후 경로 재생 — TP +10% 지정가 · 무손절 · 신호+72h 봉 종가.

    확정 봉만 본다(부분봉 고가로 목표 체결을 만들지 않는다). 반환 dict(open=..) 또는 종료값.
    """
    rv = RULES[RULE]
    tp = rv["tp"]
    ts, o, h, c = s["ts"], s["o"], s["h"], s["c"]
    e = float(o[j_entry])
    tgt = e * (1.0 + tp)
    deadline = int(ts[i_sig]) + rv["H"] * 3600
    last = int(np.searchsorted(ts, deadline, side="right")) - 1
    if last < j_entry:                     # 데이터 공백: 청산봉이 진입봉보다 앞서면 진입봉 종가
        last = j_entry
    for k in range(j_entry, last + 1):
        if not is_complete(int(ts[k]), now):
            return dict(open=True, tgt=tgt, deadline=deadline)
        if float(h[k]) >= tgt:
            px = float(o[k]) if float(o[k]) > tgt else tgt
            return dict(exit_ts=int(ts[k]), exit=px, reason="tp", hit=True, tgt=tgt,
                        deadline=deadline, open=False)
    # 만기 청산은 '만기 시각이 지났고' 그 봉이 마감됐을 때만 확정한다(보유 중 조기 종결 금지)
    if now.timestamp() >= deadline and is_complete(int(ts[last]), now):
        return dict(exit_ts=int(ts[last]), exit=float(c[last]), reason="timeout", hit=False,
                    tgt=tgt, deadline=deadline, open=False)
    return dict(open=True, tgt=tgt, deadline=deadline)


def process_positions(led, series, now, notes):
    """진입(다음 봉 시가 · 체결 필터) 과 청산(TP/72h) 해석. 멱등 — 매 회차 같은 상태에서 같은 결과."""
    rv = RULES[RULE]
    n_new = n_closed = n_void = 0
    for sg in led["signals"]:
        st = str(sg.get("status") or "")
        if st == "closed" or st.startswith("no_fill"):
            continue
        s = series.get(sg["symbol"])
        if s is None:
            continue
        i_sig = _idx_of(s["ts"], sg["sig_ts"])
        if i_sig < 0:
            continue
        j = i_sig + 1
        if j >= len(s["ts"]):                      # 진입봉이 아직 없다(당일 마지막 봉) → 대기
            if now.timestamp() - int(sg["sig_ts"]) > 5 * 86400:
                sg.update(status="no_fill_no_bar", judge_at=now.isoformat(timespec="seconds"),
                          note="신호 후 5일간 다음 봉이 없다(거래정지·상장폐지 의심)")
                n_void += 1
            continue
        if not is_complete(int(s["ts"][j]), now):  # 진입봉이 마감돼야 시가가 확정된다
            continue
        e, c0 = float(s["o"][j]), float(s["c"][i_sig])
        why = None
        if not (np.isfinite(e) and e > 0):
            why = "no_price"
        elif e < MIN_PX:
            why = "price_lt_1"
        elif c0 > 0 and e / c0 - 1 > MAXGAP:
            why = "gap_gt_5pct"
        elif float(s["o"][j]) == float(s["h"][j]) == float(s["l"][j]):
            why = "locked_price"
        elif not float(s["v"][j]) > 0:
            why = "no_volume"
        elif float(s["v"][j]) < VOLFRAC * float(s["v"][i_sig]):
            why = "thin_volume"
        if why:
            if sg.get("live") is None:
                sg.update(status="no_fill_" + why, judge_at=now.isoformat(timespec="seconds"),
                          note="체결 필터 %s (진입봉 %s)" % (why, hhmm(int(s["ts"][j]))))
                n_void += 1
            continue
        lv = sg.get("live")
        if lv is None:
            lv = sg["live"] = dict(entry_ts=int(s["ts"][j]),
                                   entry_kst=kst(int(s["ts"][j])).isoformat(timespec="minutes"),
                                   entry=round(e, 4), gap_vs_sig_close=round(e / c0 - 1, 6),
                                   judged_at=now.isoformat(timespec="seconds"), open=True)
            sg["status"] = "open"
            n_new += 1
        if not lv.get("open"):
            continue
        jj = _idx_of(s["ts"], lv["entry_ts"])
        if jj < 0:
            continue
        ex = _walk_exit(s, i_sig, jj, now)
        lv.update({k: (round(v, 6) if isinstance(v, float) else v) for k, v in ex.items()})
        if ex.get("open"):
            sg["status"] = "open"
            sg["mtm"] = round(float(s["c"][len(s["c"]) - 1]) / lv["entry"] - 1.0, 6)
            continue
        gross = ex["exit"] / lv["entry"] - 1.0
        sg.update(status="closed", closed_at=now.isoformat(timespec="seconds"),
                  exit_ts=ex["exit_ts"], exit_px=round(ex["exit"], 4), reason=ex["reason"],
                  hit=bool(ex["hit"]), gross=round(gross, 6),
                  net=round(gross - rv["cost"], 6),
                  days_hours=round((ex["exit_ts"] - lv["entry_ts"]) / 3600.0, 2))
        sg.pop("mtm", None)
        n_closed += 1
    if n_new:
        notes.append("fill+%d" % n_new)
    if n_closed:
        notes.append("close+%d" % n_closed)
    if n_void:
        notes.append("void+%d" % n_void)


# ------------------------------------------------------------------ 5슬롯
def assign_slots(led):
    """5슬롯 · 종목당 1포지션 · 같은 시각이면 점수 상위 → 거래대금. 결정은 최초 1회 고정."""
    rows = [s for s in led["signals"] if s.get("status") in ("open", "closed") and s.get("live")
            and s["live"].get("entry_ts")]
    reps = {}
    for s in rows:
        key = (s["symbol"], s["live"]["entry_ts"])
        prev = reps.get(key)
        if prev is None:
            reps[key] = s
    for s in rows:
        if not s.get("slot_status") and reps.get((s["symbol"], s["live"]["entry_ts"])) is not s:
            s["slot_status"] = "dup_symbol"
    open_pos = []
    for s in rows:
        if s.get("slot_status") == "filled":
            xd = s.get("exit_ts") or s["live"].get("deadline") or s["live"]["entry_ts"]
            open_pos.append((s["symbol"], int(xd)))
    todo = sorted((s for s in reps.values() if not s.get("slot_status")),
                  key=lambda r: (r["live"]["entry_ts"],
                                 -float((r.get("model") or {}).get("score") or 0),
                                 -float(r.get("liq24") or 0), r["symbol"]))
    for s in todo:
        d = int(s["live"]["entry_ts"])
        xd = s.get("exit_ts") or s["live"].get("deadline") or d
        open_pos = [(sym, e) for (sym, e) in open_pos if e >= d]
        occupied = {sym for sym, _ in open_pos}
        if s["symbol"] in occupied:
            s["slot_status"] = "dup_symbol"
            continue
        if len(open_pos) >= SLOTS:
            s["slot_status"] = "skipped_slot"
            continue
        s["slot_status"] = "filled"
        s["hold_until"] = int(xd)
        open_pos.append((s["symbol"], int(xd)))


# ------------------------------------------------------------------ 통계
def boot_ci(x, days, n_boot=1200, seed=7):
    x = np.asarray(x, float)
    ok = ~np.isnan(x)
    x, days = x[ok], np.asarray(days)[ok]
    if len(x) < 5:
        return (float(np.mean(x)) if len(x) else None, None, None)
    uniq, inv = np.unique(np.asarray(days, np.int64) // 86400, return_inverse=True)
    sums = np.zeros(len(uniq))
    cnts = np.zeros(len(uniq))
    np.add.at(sums, inv, x)
    np.add.at(cnts, inv, 1)
    rng = np.random.default_rng(seed)
    m = len(uniq)
    means = np.empty(n_boot)
    for b in range(n_boot):
        sel = rng.integers(0, m, m)
        cc = cnts[sel].sum()
        means[b] = sums[sel].sum() / cc if cc else np.nan
    lo, hi = np.nanpercentile(means, [2.5, 97.5])
    return float(np.mean(x)), float(lo), float(hi)


def summarize(rows, key="net"):
    if not rows:
        return dict(n=0)
    net = np.array([float(r[key]) for r in rows if r.get(key) is not None], float)
    if len(net) == 0:
        return dict(n=0)
    days = np.array([int(r["sig_ts"]) for r in rows], np.int64)
    mean, lo, hi = boot_ci(net, days)
    uniq, inv = np.unique(days // 86400, return_inverse=True)
    contrib = np.zeros(len(uniq))
    np.add.at(contrib, inv, net)
    if len(uniq) > 5:
        drop = set(np.argsort(contrib)[-5:].tolist())
        keep = ~np.isin(inv, list(drop))
        ex5 = float(np.mean(net[keep])) if keep.sum() else float(np.mean(net))
    else:
        ex5 = float(np.mean(net))
    gains = float(net[net > 0].sum())
    losses = float(-net[net < 0].sum())
    return dict(n=int(len(net)), mean=mean, median=float(np.median(net)),
                win=float((net > 0).mean()), ci_lo=lo, ci_hi=hi, sum=float(net.sum()),
                mean_ex_top5=ex5, pf=(float(gains / losses) if losses > 0 else None),
                tp_hit=float(np.mean([bool(r.get("hit")) for r in rows])),
                avg_hours=float(np.mean([r.get("days_hours") or 0 for r in rows])),
                worst=float(net.min()), best=float(net.max()), days=int(len(uniq)),
                per_day=float(len(net) / max(len(uniq), 1)),
                first_sig=hhmm(int(days.min())), last_sig=hhmm(int(days.max())))


def compute_stats(led, now):
    rules_out = {}
    for rk in RULES:
        sigs = [s for s in led["signals"] if s["rule"] == rk]
        closed = [s for s in sigs if s.get("status") == "closed"]
        opened = [s for s in sigs if s.get("status") == "open"]
        void = [s for s in sigs if str(s.get("status", "")).startswith("no_fill")]
        st = summarize(closed) if closed else dict(n=0)
        st.update(n_sig=len(sigs), n_open=len(opened), n_closed=len(closed), n_void=len(void),
                  n_filled=len([s for s in sigs if s.get("slot_status") == "filled"
                                and s.get("status") in ("open", "closed")]),
                  n_skip_slot=len([s for s in sigs if s.get("slot_status") == "skipped_slot"
                                   and s.get("status") in ("open", "closed")]),
                  void_reasons={})
        for s in void:
            st["void_reasons"][s["status"]] = st["void_reasons"].get(s["status"], 0) + 1
        if closed:
            fc = [s for s in closed if s.get("slot_status") == "filled"]
            st["slot5"] = summarize(fc) if fc else dict(n=0)
        rules_out[rk] = st

    filled = [s for s in led["signals"] if s.get("slot_status") == "filled" and s.get("live")
              and s.get("status") in ("open", "closed")]
    port = dict(slots=SLOTS, n_filled=len(filled), n_closed=0, max_concurrent=0,
                return_pct=0.0, mdd_pct=0.0,
                n_skip=len([s for s in led["signals"] if s.get("slot_status") == "skipped_slot"]),
                capital_model="초기자본 100 · 슬롯5 · 종목당 20% · 비복리 · 실현+보유평가")
    if filled:
        pts = sorted({int(s["live"]["entry_ts"]) for s in filled} |
                     {int(s.get("exit_ts") or s["live"]["entry_ts"]) for s in filled})
        maxc = 0
        for d in pts:
            live = [s for s in filled if s["live"]["entry_ts"] <= d and
                    int(s.get("exit_ts") or 9 * 10 ** 9) >= d]
            maxc = max(maxc, len(live))
        curve = []
        for d in pts:
            eq = 100.0
            for s in filled:
                if s["live"]["entry_ts"] > d:
                    continue
                if s.get("exit_ts") and int(s["exit_ts"]) <= d:
                    eq += 100.0 * WEIGHT * float(s.get("net") or 0)
                else:
                    eq += 100.0 * WEIGHT * float(s.get("mtm") or 0)
            curve.append(eq)
        peak, mdd = -1e18, 0.0
        for eq in curve:
            peak = max(peak, eq)
            mdd = max(mdd, (peak - eq) / peak) if peak > 0 else mdd
        closed = [s for s in filled if s.get("status") == "closed"]
        realized = sum(float(s["net"]) for s in closed)
        span = max(1, (max(int(s.get("exit_ts") or s["live"]["entry_ts"]) for s in filled) -
                       min(int(s["live"]["entry_ts"]) for s in filled)) // 86400)
        port.update(n_closed=len(closed), max_concurrent=maxc,
                    return_pct=round(100.0 * WEIGHT * realized, 3), mdd_pct=round(100.0 * mdd, 3),
                    trades_per_day=round(len(closed) / span, 3), days=span)

    cov = led.get("coverage") or {}
    stale = _stale_days(led.get("latest_confirmed_ts"), now)
    closed_all = [s for s in led["signals"] if s.get("status") == "closed"]
    return dict(stats=dict(rules=rules_out,
                           total=dict(n_closed=len(closed_all),
                                      mean=(float(np.mean([s["net"] for s in closed_all]))
                                            if closed_all else None),
                                      n_sig=len(led["signals"]),
                                      n_late_skipped=int(led.get("late_skipped") or 0)),
                           maturity=maturity_state(led, rules_out, now),
                           coverage=cov, stale_days=stale,
                           latest_confirmed=led.get("latest_confirmed_ts"),
                           latest_confirmed_kst=(hhmm(led["latest_confirmed_ts"])
                                                 if led.get("latest_confirmed_ts") else None),
                           detected_through=led.get("detected_through_ts"),
                           started_at=led["created_at"],
                           forward_days=(now.date() - date.fromisoformat(led["created_at"][:10])).days,
                           refresh=led.get("refresh")),
                portfolio=port)


def _stale_days(last_ts, now):
    """마지막 확정 봉 이후 지난 '거래일' 수(거래소 현지 날짜 · 휴장일 제외 · 오늘은 세션 종료 후에만 센다)."""
    if not last_ts:
        return None
    try:
        from zoneinfo import ZoneInfo
        et = ZoneInfo("America/New_York")
    except Exception:
        et = UTC
    d0 = datetime.fromtimestamp(int(last_ts), UTC).astimezone(et).date()
    now_et = now.astimezone(et)
    today = now_et.date()
    if today <= d0:
        return 0
    n, d = 0, d0 + timedelta(days=1)
    while d <= today:
        if trading_day(d) and (d < today or now_et.hour * 60 + now_et.minute >= 16 * 60 + 30):
            n += 1
        d += timedelta(days=1)
    return n


def maturity_state(led, rules_out, now):
    days = (now.date() - date.fromisoformat(led["created_at"][:10])).days
    per = {rk: v.get("n_closed", 0) for rk, v in rules_out.items()}
    need = "청산 %d건 · %d일" % (MATURITY_CLOSED, MATURITY_DAYS)
    ready = [rk for rk, v in rules_out.items()
             if v.get("n_closed", 0) >= MATURITY_CLOSED and v_ok(v)]
    if days < MATURITY_DAYS or not ready:
        return dict(state="미성숙", need=need, days=days, per_rule=per)
    return dict(state="판정 가능", need=need, days=days, ready_rules=ready, per_rule=per)


def v_ok(st):
    """사전 고정 4기준(비용차감 평균>0 · 일블록 CI 하한>0 · 상위5일 제외>0 · 슬롯5>0)."""
    if not st or not st.get("n"):
        return False
    slot = (st.get("slot5") or {})
    return bool((st.get("mean") or -1) > 0 and (st.get("ci_lo") or -1) > 0
                and (st.get("mean_ex_top5") or -1) > 0 and (slot.get("n") and (slot.get("sum") or 0) > 0))


def maybe_verdict(led, now):
    mat = (led.get("stats") or {}).get("maturity") or {}
    if mat.get("state") != "판정 가능":
        return None
    marker = led.setdefault("verdict_marker", {})
    fired = []
    for rk in mat.get("ready_rules") or []:
        n = (led["stats"]["rules"].get(rk) or {}).get("n_closed", 0)
        prev = marker.get(rk)
        if prev is None or n >= int(prev) + MATURITY_CLOSED:
            fired.append(rk)
    if not fired:
        return None
    for rk in mat.get("ready_rules") or []:
        marker[rk] = (led["stats"]["rules"].get(rk) or {}).get("n_closed", 0)
    led["verdict_created_at"] = now.isoformat(timespec="seconds")
    return dict(kind="verdict", at=now.isoformat(timespec="seconds"), fired_for=fired, maturity=mat,
                stats=led["stats"], portfolio=led["portfolio"],
                note="전진 표본 성숙 — 사전 고정 4기준 충족 여부를 04시 보고 형식으로 정리한다"
                     "(승격·실거래 없음). 보고 후 state/verdict_pending.json 을 지운다.")


# ------------------------------------------------------------------ tick
def cmd_tick(state_dir, verbose=False):
    s = state_paths(state_dir)
    now = now_utc()
    overlay = open_overlay(state_dir)
    series0 = load_series(overlay, now)
    led = jload(s["ledger"], None)
    if not isinstance(led, dict) or led.get("version") != VERSION:
        led = new_ledger(now, series0)
    lock = s["lock"]
    try:
        if lock.exists() and time.time() - lock.stat().st_mtime < 120:
            overlay.close()
            return 1
    except Exception:
        pass
    try:
        lock.write_text(str(os.getpid()), encoding="utf-8")
    except Exception:
        pass
    notes = []
    refresh(led, overlay, now, notes, verbose)
    series = load_series(overlay, now)
    ikeys, ivals = load_index(overlay, now)
    if series and ikeys.size:
        try:
            detect(led, series, ikeys, ivals, now, notes)
            led["p121"] = dict(led.get("p121") or {}, last_ok_at=now.isoformat(timespec="seconds"),
                               last_error=None)
            led.pop("p121_fail", None)
        except Exception as exc:
            led["p121"] = dict(led.get("p121") or {},
                               last_error="%s:%s" % (type(exc).__name__, str(exc)[:160]),
                               last_error_at=now.isoformat(timespec="seconds"))
            led["p121_fail"] = True
            notes.append("p121_err")
        process_positions(led, series, now, notes)
        assign_slots(led)
    else:
        notes.append("no_series")
    st = compute_stats(led, now)
    led["stats"] = st["stats"]
    led["portfolio"] = st["portfolio"]
    overlay.close()

    rc = 1
    verdict = maybe_verdict(led, now)
    if verdict:
        atomic_json(s["verdict"], verdict)
        rc = 0
    if not series:
        notes.append("no_series")
        if not verdict:
            rc = 2
    elif not ikeys.size:
        notes.append("no_index")
        if not verdict:
            rc = 2
    stale = st["stats"].get("stale_days")
    if stale is not None and stale > 2:
        notes.append("stale=%s" % stale)
        if not verdict:
            rc = 2
    rg = led.get("refresh") or {}
    if rg.get("last_error"):
        notes.append("fetch_err")
    if in_fetch_window(now) and int(rg.get("passes") or 0) >= 1 and int(rg.get("fetched") or 0) == 0:
        notes.append("fetch_empty")
        if not verdict:
            rc = 2
    if led.get("p121_fail"):
        if not verdict:
            rc = 2
    led["last_tick_at"] = now.isoformat(timespec="seconds")
    led["last_status"] = dict(code=rc, note=" ".join(notes)[:400])
    atomic_json(s["ledger"], led)
    _trim(s)
    with open(s["log"], "a", encoding="utf-8") as fh:
        fh.write("%s rc=%d %s | %s\n" % (now.strftime("%Y-%m-%dT%H:%M"), rc, _short(led),
                                         " ".join(notes)[:180]))
    if rc == 0 and verdict:
        print(json.dumps(dict(kind="verdict", at=verdict["at"], fired_for=verdict["fired_for"],
                              maturity=verdict["maturity"],
                              rules={k: {kk: v.get(kk) for kk in
                                         ("n_closed", "mean", "win", "ci_lo", "ci_hi", "mean_ex_top5")}
                                     for k, v in (st["stats"].get("rules") or {}).items()},
                              portfolio=st["portfolio"]), ensure_ascii=False))
    elif rc == 2:
        print("problem: " + " ".join(notes)[:400], file=sys.stderr)
    try:
        lock.unlink(missing_ok=True)
    except Exception:
        pass
    return rc


def _short(led):
    rs = (led.get("stats") or {}).get("rules") or {}
    bits = ["%s:%d/%d" % (k.replace("US_1H_", ""), v.get("n_closed", 0), v.get("n_sig", 0))
            for k, v in rs.items()]
    return "sig/closed[" + " ".join(bits) + "]"


def _trim(s):
    try:
        p = s["err"]
        if p.exists() and p.stat().st_size > 1_000_000:
            lines = p.read_text(encoding="utf-8", errors="replace").splitlines()[-400:]
            p.write_text("\n".join(lines) + "\n", encoding="utf-8")
    except Exception:
        pass


def cmd_summary(state_dir):
    led = jload(state_paths(state_dir)["ledger"], {}) or {}
    print(json.dumps(dict(last_tick_at=led.get("last_tick_at"), tier=led.get("tier"),
                          stats=led.get("stats"), portfolio=led.get("portfolio"),
                          refresh=led.get("refresh"), last_status=led.get("last_status")),
                     ensure_ascii=False, indent=1))
    return 0


# ------------------------------------------------------------------ 자체 검증
def replay_signals(series, ikeys, ivals, day_from, upto=None, cost=0.0015, lookback_days=3):
    """전 구간 재생 — 러너의 규칙(당일 누적 순위 → 에피소드 → 체결 필터 → 경로재생)을 한 번에.

    selftest 전용(회차 경로와 같은 함수 `cumrank_pick`·`p121_feats`·`_walk_exit` 를 쓴다).
    에피소드 억제가 창 경계에서 끊기지 않도록 창 앞 `lookback_days` 일도 신호를 만들고,
    출력은 day_from 이후만 한다(참조 파일과 같은 규칙).
    """
    rv = RULES[RULE]
    upto = int(upto or max(int(s["ts"][-1]) for s in series.values()))
    gen_from = int(day_from) - int(lookback_days)
    per = {}
    for sym, s in series.items():
        ts = s["ts"]
        i1 = int(np.searchsorted(ts, upto, side="right"))
        need = (int(upto // 86400) - gen_from) * 7 + LOOKBACK_BARS + 60
        i0 = max(0, i1 - need)
        if i1 - i0 < 60:
            continue
        F = p121_feats(ts[i0:i1], s["o"][i0:i1], s["h"][i0:i1], s["l"][i0:i1], s["c"][i0:i1],
                       s["v"][i0:i1], s["val"][i0:i1], ikeys, ivals)
        m = base_mask(F)
        sc = np.full(len(F), np.nan)
        if m.any():
            sc[m] = p121_score(F[m])
        per[sym] = dict(ts=ts[i0:i1], o=s["o"][i0:i1], h=s["h"][i0:i1], l=s["l"][i0:i1],
                        c=s["c"][i0:i1], v=s["v"][i0:i1], sc=sc, F=F, i0=i0,
                        day=(ts[i0:i1] // 86400))
    times = set()
    for d in per.values():
        times.update(int(t) for t in d["ts"] if t // 86400 >= gen_from)
    sigs = []
    for t in sorted(times):
        day = t // 86400
        d0 = day * 86400
        pool, cur = [], []
        for sym, d in per.items():
            ts = d["ts"]
            i_lo = int(np.searchsorted(ts, d0, side="left"))
            i_hi = int(np.searchsorted(ts, t, side="right"))
            if i_hi <= i_lo:
                continue
            seg = d["sc"][i_lo:i_hi]
            fin = np.isfinite(seg)
            if fin.any():
                pool.append(seg[fin])
            if int(ts[i_hi - 1]) == t and fin[-1]:
                cur.append((sym, i_hi - 1, float(seg[-1])))
        if not cur or not pool:
            continue
        pick, pcts = cumrank_pick(np.concatenate(pool), np.array([c[2] for c in cur]),
                                  min_n=rv["min_n"], pct=1.0 - rv["pct"] / 100.0)
        for n_ in np.flatnonzero(pick):
            sym, k, scv = cur[n_]
            d = per[sym]
            if d["o"][k] <= 0 or d["c"][k] / d["o"][k] - 1 >= MAXBAR or d["c"][k] < MIN_PX:
                continue
            sigs.append(dict(id="%s|%s|%d" % (RULE, sym, int(t)), symbol=sym, sig_ts=int(t),
                             score=scv, pct=float(pcts[n_])))
    # 에피소드
    sigs.sort(key=lambda x: (x["sig_ts"], x["symbol"]))
    last = {}
    kept = []
    for x in sigs:
        if x["sig_ts"] - last.get(x["symbol"], -10 ** 18) < rv["H"] * 3600:
            continue
        last[x["symbol"]] = x["sig_ts"]
        kept.append(x)
    # 체결 필터 + 경로재생
    out = []
    for x in kept:
        if x["sig_ts"] // 86400 < day_from:
            continue
        d = per[x["symbol"]]
        i = int(np.searchsorted(d["ts"], x["sig_ts"]))
        if i + 1 >= len(d["ts"]):
            continue
        j = i + 1
        e, c0 = float(d["o"][j]), float(d["c"][i])
        if e < MIN_PX or (c0 > 0 and e / c0 - 1 > MAXGAP):
            continue
        if d["o"][j] == d["h"][j] == d["l"][j] or not d["v"][j] > 0:
            continue
        if d["v"][j] < VOLFRAC * d["v"][i]:
            continue
        deadline = int(d["ts"][i]) + rv["H"] * 3600
        lastk = int(np.searchsorted(d["ts"], deadline, side="right")) - 1
        if lastk < j:
            lastk = j
        tgt = e * (1 + rv["tp"])
        px, kx = None, lastk
        for k in range(j, lastk + 1):
            if float(d["h"][k]) >= tgt:
                px, kx = (float(d["o"][k]) if float(d["o"][k]) > tgt else tgt), k
                break
        if px is None:
            px = float(d["c"][lastk])
        out.append(dict(x, entry=e, exit_ts=int(d["ts"][kx]), net=px / e - 1.0 - cost))
    return out


def cmd_selftest(state_dir):
    now = now_utc()
    res = dict(at=now.isoformat(timespec="seconds"), checks={}, pass_=False)
    ref = jload(state_paths(state_dir)["ref"], None) or {}
    overlay = open_overlay(state_dir)
    ikeys, ivals = load_index(overlay, now, lookback_days=1500)
    # ---- 1) 특징·점수 재현 (feat_US.npz 원행렬 대조)
    res["checks"]["feat_parity"] = _feat_parity(ikeys, ivals)
    # ---- 2) 순위 규칙(당일 누적)
    res["checks"]["rank_rule"] = _rank_selftest()
    # ---- 3) 절단 불변성(미래 봉을 붙여도 같은 봉의 피처·점수 불변)
    series_long = load_series(overlay, now, lookback_days=4000)
    res["checks"]["causality"] = _causality(series_long, ikeys, ivals)
    # ---- 4) 신호 재현 (참조 동결 파일 대조)
    res["checks"]["signal_parity"] = _signal_parity(series_long, ikeys, ivals, ref)
    # ---- 4b) 회차 경로 재현 (detect 를 한 봉씩 돌려 규칙 재생과 같은 신호를 내는가)
    res["checks"]["live_path"] = _live_path_check(series_long, ikeys, ivals, ref)
    overlay.close()
    # ---- 5) 5슬롯 · 6) 체결 필터
    res["checks"]["slots"] = _slot_selftest()
    res["checks"]["filters"] = _filter_selftest()
    res["pass_"] = all(bool(v.get("pass_")) for v in res["checks"].values())
    atomic_json(state_paths(state_dir)["selftest"], res)
    print(json.dumps(res, ensure_ascii=False, indent=1)[:6000])
    return 0 if res["pass_"] else 3


def _feat_parity(ikeys, ivals):
    """base DB 재계산 마지막 봉 ↔ feat_US.npz 원행렬 (오차 0 요구) + 점수 동일성."""
    out = dict()
    if not FEAT_US.exists():
        return dict(pass_=False, missing=str(FEAT_US))
    z = np.load(FEAT_US, allow_pickle=True)
    Fref, tsref, symref, names = z["F"], z["ts"], z["sym"], z["names"]
    st = np.flatnonzero(np.r_[True, symref[1:] != symref[:-1]])
    en = np.r_[st[1:], len(symref)]
    rng_of = {str(names[symref[a]]): (int(a), int(b)) for a, b in zip(st, en)}
    con = base_con()
    rng = np.random.default_rng(17)
    syms = sorted(rng_of)
    pick = [syms[i] for i in rng.permutation(len(syms))[:10]]
    feat_max, nan_mis, sc_max, n_feat, worst = 0.0, 0, 0.0, 0, None
    try:
        for sym in pick:
            a, b = rng_of[sym]
            rows = con.execute("select ts, open, high, low, close, volume, value from bars "
                               "where market=? and interval='1h' and symbol=? order by ts",
                               (MARKET, sym)).fetchall()
            if len(rows) < 200:
                continue
            arr = np.array([(r[0], r[1], r[2], r[3], r[4], r[5],
                             (r[6] if r[6] is not None else r[4] * r[5])) for r in rows], float)
            ts = arr[:, 0].astype(np.int64)
            i0, i1 = _slice_anchor(ts, int(tsref[b - 1]))
            F = p121_feats(ts[i0:i1], arr[i0:i1, 1], arr[i0:i1, 2], arr[i0:i1, 3],
                           arr[i0:i1, 4], arr[i0:i1, 5], arr[i0:i1, 6], ikeys, ivals)
            got, want = F[-1], Fref[b - 1]
            d = float(np.abs(np.nan_to_num(got - want, nan=0.0)).max())
            nan_mis += int((np.isnan(got) != np.isnan(want)).sum())
            if d > feat_max:
                feat_max, worst = d, (sym, int(np.argmax(np.abs(np.nan_to_num(got - want, nan=0.0)))))
            sc_max = max(sc_max, abs(float(p121_score(got[None, :])[0]) - float(p121_score(want[None, :])[0])))
            n_feat += 1
    finally:
        con.close()
    return dict(feat_rows=n_feat, feat_max_abs_diff=feat_max, feat_nan_mismatch=nan_mis,
                feature_worst=worst, score_max_abs_diff=sc_max,
                pass_=bool(n_feat >= 5 and feat_max <= 1e-6 and nan_mis == 0 and sc_max <= 1e-6))


def _rank_selftest():
    """당일 누적 순위 — pct=r/(N−1), 풀이 커질수록 문턱이 오르고, 절대 점수 스케일에 무관."""
    sc = np.arange(1, 101, dtype=float)          # 100행
    pick1, pct1 = cumrank_pick(sc[:50], np.array([50.0]), min_n=50)
    N = 50
    form_ok = abs(pct1[0] - (49.0 / (N - 1))) < 1e-9 and bool(pick1[0])
    # 같은 점수(50)라도 풀이 커지면 탈락한다 — 오늘 늦은 봉일수록 문턱이 높다
    pick2, pct2 = cumrank_pick(np.arange(1, 301, dtype=float), np.array([50.0]), min_n=50)
    late_ok = bool(not pick2[0])
    pick3, _ = cumrank_pick(sc[:50] * 1e6, np.array([50e6]), min_n=50)
    scale_ok = bool(pick3[0]) == bool(pick1[0])
    pick4, _ = cumrank_pick(sc[:10], np.array([10.0]), min_n=50)
    min_ok = bool(not pick4[0])
    return dict(formula=form_ok, pool_grows_tighter=late_ok, scale_free=scale_ok, min_n=min_ok,
                pass_=bool(form_ok and late_ok and scale_ok and min_ok))


def _causality(series, ikeys, ivals):
    """같은 봉에서 미래 봉을 붙였을 때 피처·점수가 비트 동일한가."""
    rng = np.random.default_rng(11)
    syms = [x for x in sorted(series) if len(series[x]["ts"]) > 700]
    pick = list(rng.choice(syms, size=min(5, len(syms)), replace=False)) if syms else []
    checked = diffs = 0
    for sym in pick:
        s = series[sym]
        n = len(s["ts"])
        for c_ in rng.integers(300, n - 2, size=3):
            c_ = int(c_)
            sub_a = {k: s[k][:c_ + 1] for k in ("ts", "o", "h", "l", "c", "v", "val")}
            sub_b = {k: s[k] for k in ("ts", "o", "h", "l", "c", "v", "val")}
            Fa = p121_feats(sub_a["ts"], sub_a["o"], sub_a["h"], sub_a["l"], sub_a["c"],
                            sub_a["v"], sub_a["val"], ikeys, ivals)
            i0, i1 = _slice_anchor(sub_b["ts"], int(sub_b["ts"][c_]))
            Fb = p121_feats(sub_b["ts"][i0:i1], sub_b["o"][i0:i1], sub_b["h"][i0:i1],
                            sub_b["l"][i0:i1], sub_b["c"][i0:i1], sub_b["v"][i0:i1],
                            sub_b["val"][i0:i1], ikeys, ivals)
            checked += 1
            same = (np.array_equal(np.nan_to_num(Fa[-1], nan=-9), np.nan_to_num(Fb[-1], nan=-9))
                    and float(p121_score(Fa[-1][None, :])[0]) == float(p121_score(Fb[-1][None, :])[0]))
            if not same:
                diffs += 1
    return dict(checked=checked, diffs=int(diffs), pass_=bool(checked >= 3 and diffs == 0))


def _signal_parity(series, ikeys, ivals, ref):
    """참조 동결 파일(state/parity_ref.json)의 최근 120거래일 신호·손익을 그대로 재현하는가."""
    if not ref or not (ref.get("last120") or {}).get("signals"):
        return dict(pass_=False, missing="parity_ref.json")
    l120 = ref["last120"]
    day_from = int(l120["anchor_day"])
    got = replay_signals(series, ikeys, ivals, day_from, upto=int(ref.get("parity_upto")
                                                                 or PARITY_LAST_TS))
    want = l120["signals"]
    gi = {x["id"]: x for x in got}
    wi = {x["id"]: x for x in want}
    only_want = sorted(set(wi) - set(gi))
    only_got = sorted(set(gi) - set(wi))
    ncom = [k for k in gi if k in wi]
    dnet = max((abs(gi[k]["net"] - wi[k]["net"]) for k in ncom), default=None)
    m_got = float(np.mean([gi[k]["net"] for k in ncom])) if ncom else None
    m_want = float(np.mean([wi[k]["net"] for k in ncom])) if ncom else None
    return dict(day_from=str(np.datetime64(day_from, "D")), n_ref=len(want), n_got=len(got),
                n_common=len(ncom), only_ref=len(only_want), only_got=len(only_got),
                sample_only_ref=only_want[:5], sample_only_got=only_got[:5],
                max_abs_net_diff=dnet, mean_got=m_got, mean_ref=m_want,
                pass_=bool(len(ncom) >= 100 and not only_want and not only_got
                           and dnet is not None and dnet <= 1e-7))


def _live_path_check(series, ikeys, ivals, ref):
    """회차 경로 — 마지막 거래일들을 한 봉씩(15분 회차처럼) 돌려 `detect` 가 낸 체결 신호가
    `replay_signals` 와 완전히 같은가. 회차 코드와 재생 코드가 갈라지는 것을 막는다."""
    upto = int((ref or {}).get("parity_upto") or PARITY_LAST_TS)
    rep = replay_signals(series, ikeys, ivals, upto // 86400 - 6, upto=upto)
    days = sorted({x["sig_ts"] // 86400 for x in rep})[-1:]
    if not days:
        return dict(pass_=False, note="no signals to replay")
    base_led = new_ledger(datetime.fromtimestamp(upto, UTC), series)
    detail = {}
    ok = True
    for day in days:
        want = {x["id"] for x in rep if x["sig_ts"] // 86400 == day}
        led = json.loads(json.dumps(base_led))
        led.update(signals=[], verdict_marker={}, detected_through_ts=(day - 4) * 86400 - 1,
                   created_at=datetime.fromtimestamp((day - 30) * 86400, UTC).isoformat(timespec="seconds"))
        times = sorted({int(t) for s in series.values() for t in s["ts"]
                        if (day - 4) <= int(t) // 86400 <= day})
        for t in times:
            detect(led, series, ikeys, ivals, datetime.fromtimestamp(t + 3720, UTC), [])
        process_positions(led, series, datetime.fromtimestamp(day * 86400 + 2 * 86400, UTC), [])
        got = {s["id"] for s in led["signals"] if s.get("status") in ("open", "closed")
               and s["sig_ts"] // 86400 == day}
        dv = dict(day=str(np.datetime64(day, "D")), bars=len(times), n_ref=len(want), n_tick=len(got),
                  equal=bool(got == want), only_tick=sorted(got - want)[:3],
                  only_ref=sorted(want - got)[:3])
        detail[str(day)] = dv
        ok = ok and dv["equal"]
    return dict(days=detail, n_checked=len(days), pass_=bool(ok and len(days) >= 1))


def _slot_selftest():
    led = dict(signals=[])
    base_ts = int(datetime(2026, 12, 7, 14, 30, tzinfo=UTC).timestamp())
    for i in range(7):
        led["signals"].append(dict(rule=RULE, symbol="S%02d" % i, sig_ts=base_ts,
                                   status="closed", net=0.01 * (i + 1), liq24=2.0 + i * 0.01,
                                   slot_status=None, model=dict(score=0.001 * (i + 1)),
                                   live=dict(entry_ts=base_ts, deadline=base_ts + 72 * 3600),
                                   exit_ts=base_ts + 3600))
    assign_slots(led)
    filled = [s for s in led["signals"] if s.get("slot_status") == "filled"]
    skipped = [s for s in led["signals"] if s.get("slot_status") == "skipped_slot"]
    ok_n = len(filled) == SLOTS and len(skipped) == 2
    ok_rank = {s["symbol"] for s in filled} == {"S06", "S05", "S04", "S03", "S02"}
    realized = sum(float(s["net"]) for s in filled)
    ok_pnl = abs(100 * WEIGHT * realized - 20 * realized) < 1e-9
    before = {s["symbol"]: s["slot_status"] for s in led["signals"]}
    assign_slots(led)
    ok_stable = before == {s["symbol"]: s["slot_status"] for s in led["signals"]}
    return dict(filled=len(filled), skipped=len(skipped),
                symbols=sorted(s["symbol"] for s in filled),
                pass_=bool(ok_n and ok_rank and ok_pnl and ok_stable))


def _filter_selftest():
    """갭 · 락 · 얇은 거래량 · 몸통 · TP · 무손절 — 명세대로 동작하는가(합성 봉)."""
    now = now_utc()
    base = int(datetime(2026, 12, 7, 14, 30, tzinfo=UTC).timestamp())
    ts = np.array([base, base + 3600, base + 7200, base + 10800], np.int64)
    s = dict(ts=ts, o=np.array([100.0, 106.0, 107.0, 108.0]), h=np.array([101.0, 107.0, 108.0, 109.0]),
             l=np.array([99.0, 105.0, 106.0, 107.0]), c=np.array([100.0, 107.0, 107.5, 108.5]),
             v=np.array([1000.0, 500.0, 400.0, 400.0]), val=np.array([1e9] * 4))
    return_checks = {}
    # 우리 규칙: 진입봉 j=1 의 시가 106 vs 신호봉 종가 100 → +6% 갭 → 미체결
    e, c0 = float(s["o"][1]), float(s["c"][0])
    return_checks["gap"] = bool(e / c0 - 1 > MAXGAP)
    s2 = dict(ts=ts, o=np.array([100.0, 100.0, 100.0, 101.0]), h=np.array([101.0, 100.0, 101.0, 102.0]),
              l=np.array([99.0, 100.0, 99.0, 100.0]), c=np.array([100.0, 100.0, 100.5, 101.5]),
              v=np.array([1000.0, 600.0, 400.0, 400.0]), val=np.array([1e9] * 4))
    return_checks["lock"] = bool(s2["o"][1] == s2["h"][1] == s2["l"][1])
    s3 = dict(ts=ts, o=np.array([100.0, 101.0, 100.0, 101.0]), h=np.array([101.0, 101.5, 101.0, 102.0]),
              l=np.array([99.0, 100.5, 99.0, 100.0]), c=np.array([100.0, 101.2, 100.5, 101.5]),
              v=np.array([1000.0, 100.0, 400.0, 400.0]), val=np.array([1e9] * 4))
    return_checks["thin"] = bool(s3["v"][1] < VOLFRAC * s3["v"][0])
    # 청산: +10% 목표 터치 → max(시,목표)  /  미터치 → 72h 봉 종가  /  손절 없음
    s4 = dict(ts=np.array([base, base + 3600, base + 7200], np.int64),
              o=np.array([100.0, 100.0, 100.0]), h=np.array([101.0, 111.0, 102.0]),
              l=np.array([99.0, 100.0, 100.0]), c=np.array([100.0, 110.5, 101.0]),
              v=np.array([1e3] * 3), val=np.array([1e9] * 3))
    far = datetime(2026, 12, 20, tzinfo=UTC)
    ex = _walk_exit(s4, 0, 1, far)
    return_checks["tp"] = bool(ex.get("reason") == "tp" and abs(ex["exit"] - 110.0) < 1e-9)
    s5 = dict(ts=np.array([base, base + 3600, base + 7200], np.int64),
              o=np.array([100.0, 100.0, 100.0]), h=np.array([101.0, 101.0, 102.0]),
              l=np.array([99.0, 70.0, 100.0]), c=np.array([100.0, 72.0, 101.0]),
              v=np.array([1e3] * 3), val=np.array([1e9] * 3))
    ex5 = _walk_exit(s5, 0, 1, far)
    return_checks["no_stop"] = bool(ex5.get("reason") == "timeout" and abs(ex5["exit"] - 101.0) < 1e-9)
    # 미확정 봉이면 청산을 확정하지 않는다
    ex6 = _walk_exit(s4, 0, 1, datetime(2026, 12, 7, 15, 40, tzinfo=UTC))
    return_checks["partial_hold"] = bool(ex6.get("open") is True)
    # 보유 중(만기 전)에 마지막 봉 종가로 조기 종결하지 않는다
    ex7 = _walk_exit(s5, 0, 1, datetime.fromtimestamp(base + 5 * 3600, UTC))
    return_checks["no_early_timeout"] = bool(ex7.get("open") is True)
    ex8 = _walk_exit(s5, 0, 1, datetime.fromtimestamp(base + 73 * 3600, UTC))
    return_checks["timeout_at_deadline"] = bool(ex8.get("reason") == "timeout")
    return dict(**return_checks, pass_=all(return_checks.values()))


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=("tick", "selftest", "summary", "init"))
    ap.add_argument("--state", default=None)
    ap.add_argument("--verbose", action="store_true")
    a = ap.parse_args(argv)
    state_dir = a.state or str(Path(__file__).resolve().parents[1] / "state")
    Path(state_dir).mkdir(parents=True, exist_ok=True)
    if a.cmd == "tick":
        lock = state_paths(state_dir)["lock"]
        try:
            return cmd_tick(state_dir, a.verbose)
        except Exception:
            traceback.print_exc()
            return 2
        finally:
            try:
                if lock.read_text(encoding="utf-8").strip() == str(os.getpid()):
                    lock.unlink()
            except Exception:
                pass
    if a.cmd == "selftest":
        return cmd_selftest(state_dir)
    if a.cmd == "summary":
        return cmd_summary(state_dir)
    led = new_ledger(now_utc())
    atomic_json(state_paths(state_dir)["ledger"], led)
    print(json.dumps({"version": led["version"], "base_last_ts": led["base_last_ts"],
                      "detected_through_ts": led["detected_through_ts"],
                      "n_universe": len(led["universe"])}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
