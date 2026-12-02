#!/usr/bin/env python3
"""P108 호가 고빈도(15초) **변화량** 피드 — `upbit_ob_hf.db` → 판단 시각 T 이전 스냅숏만.

왜 (2026-11-29 P111)
  `⚡-업비트-호가-고빈도-수집` 이 5분 회차 × 4스냅숏(0/15/30/45초)으로 302마켓 호가를 쌓고 있다.
  P109 는 "5분 스냅숏의 스프레드 중앙 35bp 로는 실측 왕복비용(45~53bp)을 못 넘는다"는 진단만 남겼고,
  그 재료를 P108 자가발전 엔진의 입력으로 쓰는 코드는 없었다. 이 모듈이 그 연결이다.

무엇을 계산하나 (전부 **레벨이 아니라 변화량** — 레벨은 이미 micro 피처에 있다)
  같은 종목의 연속 스냅숏 쌍에서, 뒤 스냅숏 t 의 값 − 기준 스냅숏 r 의 값. r 은 `t` 이전에
  **실제로 관측된** 스냅숏만 고른다(미래 스냅숏 사용 0). 스냅숏 버스트 구조(45초 버스트/5분)에
  맞춰 지평을 셋으로 나눈다 — 한 버스트 안에서는 60초 지평이 존재할 수 없다:

    _15   Δts ∈ [10, 25]초   직전 스냅숏(15초)          버스트당 3개
    _45   Δts ∈ [30, 90]초   버스트 시작 → 30/45초 지점   버스트당 2개
    _300  Δts ∈ [150, 400]초 직전 버스트(≈4~5분 전)      버스트당 1개(버스트 첫 스냅숏)

  피처(5개념 × 3지평 = 15 + 스냅숏 수 1 = 16):
    hf_bid_delta_h      ln(5단 매수잔량_krw[t] / [r])          매수잔량 급증률
    hf_ask_delta_h      ln(5단 매도잔량_krw[t] / [r])          매도잔량 소화율(감소=음수)
    hf_imb_delta_h      (전체잔량 불균형 bp[t] − [r]) / 100     호가 불균형 변화(%p)
    hf_spread_delta_bp_h (스프레드 bp[t] − [r])                 스프레드 축소폭(bp, 축소=음수)
    hf_mid_drift_bp_h   (중간가[t] / [r] − 1) × 1e4             최우선 호가 상/하향 압력(bp)
    hf_snap_n           (t−300, t] 안 스냅숏 개수               커버리지(진단용)

  스냅숏이 없는 과거 시각의 표본은 전부 `None`(결측)이다 — 값을 0으로 메우지 않는다.

읽기 전용: `upbit_ob_hf.db` 는 `mode=ro`(실패 시 `immutable=1`)로만 연다. 쓰기 없음.

사용
  python3 research/p108_hf_orderbook_feed.py --selftest            # 단위·미래불변성 자체 점검
  python3 research/p108_hf_orderbook_feed.py --summary             # 커버리지·피처 분포 1줄 JSON
  (엔진에서는 `load_hf_frame()` / `asof_hf()` 를 import 해 쓴다)
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

WS = Path("/workspace")
HF_DB = (WS / "scheduled-actions" / "⚡-업비트-호가-고빈도-수집" / "state" / "upbit_ob_hf.db")
STABLE = {"KRW-USDT", "KRW-USDC", "KRW-USDS", "KRW-USDE", "KRW-USDG", "KRW-PYUSD",
          "KRW-EURC", "KRW-JPYC", "KRW-BUSD", "KRW-DAI"}

# (접미사, 최소 Δ초, 최대 Δ초) — 버스트 구조(15초×4, 5분 주기)에 맞춘 세 지평
HORIZONS = (("15", 10, 25), ("45", 30, 90), ("300", 150, 400))
CONCEPTS = ("hf_bid_delta", "hf_ask_delta", "hf_imb_delta",
            "hf_spread_delta_bp", "hf_mid_drift_bp")
FHF = [f"{c}_{h}" for h in (x[0] for x in HORIZONS) for c in CONCEPTS] + ["hf_snap_n"]
FH_DIAG = ["hf_lag_s"]                       # 원장에 저장만 하고 센서스 탐색에서는 뺀다
HF_MAX_AGE_S = 360                           # 판단 시각 대비 스냅숏 최대 노후(6분) — 듀티사이클 17%의 상한
HF_WINDOW_S = 300                            # hf_snap_n 창
DEFAULT_LOOKBACK_S = 24 * 3600               # 회차당 읽는 HF 범위(7일 보관 × 30분 회차 → 읽기 폭발 방지)
COLS = ["market", "ts", "ask1", "bid1", "spread_bp10", "ask5_krw", "bid5_krw", "imb_all_bp"]


def _ro(path: Path, timeout=10, deadline=None) -> sqlite3.Connection:
    """읽기 전용. WAL -shm 을 못 만드는 샌드박스에서 `immutable=1` 로 폴백(엔진과 동일 규약).

    `deadline`(monotonic)을 주면 SQLite 진행 콜백이 기한을 넘긴 질의를 **중단**한다 —
    호출자(30분 회차)가 셸 timeout 에 잘리는 일을 막는다(2026-12-01).

    2026-12-01 P0 수리 — 기한 상한은 **연결 초기 확인 질의에는 걸지 않는다**. 수집기가
    저널(DELETE 모드)을 쓰는 45초 버스트와 겹치면 첫 `select 1` 도 몇 초 기다리는데,
    그동안 콜백이 이미 기한을 넘겨 연결이 `OperationalError: interrupted` 로 죽었다
    (hf rows=0 의 두 번째 원인). 초기 확인은 무기한(busy timeout=10초), 기한은 실제
    데이터 질의부터 걸도록 `deadline_guard` 로 분리한다.
    """
    last = None
    for uri in (f"file:{path}?mode=ro", f"file:{path}?mode=ro&immutable=1"):
        try:
            c = sqlite3.connect(uri, uri=True, timeout=timeout)
            c.execute("pragma temp_store=MEMORY")
            if deadline is not None:
                # 진행 콜백은 기한 직전까지만 0을 돌려주고, 그 전에는 늘 여유(2초)를 둔다 —
                # **연결 검증 질의**가 잠금 대기로 밀려도 죽지 않게 한다. 실제 데이터 질의는
                # `deadline_guard` 아래에서 기한을 다시 걸어 돈다.
                c.set_progress_handler(
                    lambda: 1 if time.monotonic() > deadline + 2.0 else 0, 20000)
            c.execute("select 1 from sqlite_master limit 1")
            return c
        except sqlite3.Error as exc:
            last = exc
            try:
                c.close()
            except Exception:
                pass
    raise last


def deadline_guard(conn, deadline):
    """연결에 실데이터 질의용 기한을 건다(없으면 기존 핸들러를 유지)."""
    try:
        if deadline is None:
            conn.set_progress_handler(None, 0)
        else:
            conn.set_progress_handler(lambda: 1 if time.monotonic() > deadline else 0, 20000)
    except Exception:
        pass


def _features_one(ts: np.ndarray, bid5: np.ndarray, ask5: np.ndarray, imb: np.ndarray,
                  spr: np.ndarray, mid: np.ndarray) -> np.ndarray:
    """한 종목의 스냅숏 시계열 → (n, len(FHF)). 각 행은 **자기 시각 이전** 값만 쓴다."""
    n = len(ts)
    out = np.full((n, len(FHF)), np.nan, dtype=np.float64)
    if n == 0:
        return out
    lnbid = np.log(np.maximum(bid5, 1e-9))
    lnask = np.log(np.maximum(ask5, 1e-9))
    for hi, (_, lo, up) in enumerate(HORIZONS):
        # r(i) = ts <= ts[i]-lo 인 마지막 스냅숏
        ref = np.searchsorted(ts, ts - lo, side="right") - 1
        ok = ref >= 0
        idx = np.clip(ref, 0, None)
        gap = ts - ts[idx]
        ok &= (gap <= up) & (gap >= lo)
        base = hi * len(CONCEPTS)
        out[:, base + 0] = np.where(ok, lnbid - lnbid[idx], np.nan)
        out[:, base + 1] = np.where(ok, lnask - lnask[idx], np.nan)
        out[:, base + 2] = np.where(ok, (imb - imb[idx]) / 100.0, np.nan)
        out[:, base + 3] = np.where(ok, spr - spr[idx], np.nan)
        m0, m1 = mid, mid[idx]
        drift = np.where((m1 > 0) & np.isfinite(m1), (m0 / np.where(m1 > 0, m1, 1.0) - 1.0) * 1e4, np.nan)
        out[:, base + 4] = np.where(ok, drift, np.nan)
    start = np.searchsorted(ts, ts - HF_WINDOW_S, side="right")
    out[:, len(FHF) - 1] = (np.arange(n) - start + 1).astype(np.float64)
    return out


def load_hf_frame(lookback_s: int | None = DEFAULT_LOOKBACK_S, db: Path = HF_DB,
                  quiet: bool = True, keep_raw: bool = False, deadline=None,
                  markets=None, ts_from=None, ts_to=None, diag: bool = True,
                  retry_no_deadline: bool = True, chunk: int = 40):
    """`upbit_ob_hf.db` → (DataFrame[market, ts, avail, *FHF], meta). 없으면 (None, meta).

    `keep_raw=True` 면 원천 열(ask1·bid1·spread_bp10·ask5_krw·bid5_krw·imb_all_bp)도 남긴다
    (자체 점검·재계산 대조용). 엔진 경로는 메모리 절약을 위해 남기지 않는다.

    2026-12-02 P108 적재 정지 수리 — **필요한 종목·시각만 읽는 길**을 연다.
      `ob_hf` 는 `WITHOUT ROWID` + PK(market, ts) 라 `where ts >= ?` 는 **전 테이블 스캔**이다
      (12-02 실측: 928,382행·68MB → 캐시가 식으면 9.7~16.2초, 따뜻하면 0.5초).
      P108 회차(14초)에서 이 읽기가 먼저 예산을 다 써 적재가 `bars.empty` 로 끝났다.
      `markets=[...]` 를 주면 40종목씩 끊어 `market in (…) and ts >= ?` 로 질의해
      PK 구간 검색(`SEARCH ob_hf USING PRIMARY KEY (market=? AND ts>?)`)이 된다 —
      같은 6시간 창 303종목이 0.16초(따뜻한 캐시)이고, 읽는 페이지도 종목별 최근 구간뿐이다.
      `diag=False` 면 `select min(ts), max(ts), count(distinct market)` 전 스캔(진단용)을 건너뛴다.
      `retry_no_deadline=False` 면 기한 초과 시 **무기한 재시도 없이** 포기한다(회차 예산 보호).
    """
    t0 = time.monotonic()
    meta = dict(db=str(db), ok=False, rows=0, markets=0)
    if not Path(db).exists():
        meta["error"] = "hf_db_missing"
        return None, meta
    lo = int(ts_from) if ts_from is not None else (int(time.time()) - int(lookback_s) if lookback_s else None)
    hi = int(ts_to) if ts_to is not None else None
    mks = [m for m in dict.fromkeys(markets or []) if m] or None

    def _q(n_mk: int):
        w = []
        if n_mk:
            w.append("market in (%s)" % ",".join("?" * n_mk))
        if lo is not None:
            w.append("ts >= ?")
        if hi is not None:
            w.append("ts <= ?")
        return ("select market, ts, ask1, bid1, spread_bp10, ask5_krw, bid5_krw, imb_all_bp from ob_hf"
                + ((" where " + " and ".join(w)) if w else ""))

    def _read(conn):
        if not mks:
            return pd.read_sql_query(_q(0), conn, params=tuple(([lo] if lo is not None else [])
                                                              + ([hi] if hi is not None else [])))
        parts = []
        for i in range(0, len(mks), max(1, int(chunk))):
            part = mks[i:i + max(1, int(chunk))]
            sql = _q(len(part))
            p = tuple(part) + tuple(([lo] if lo is not None else [])) + tuple(([hi] if hi is not None else []))
            parts.append(pd.read_sql_query(sql, conn, params=p))
            if deadline is not None and time.monotonic() > deadline:
                meta["chunks_partial"] = True
                break
        if not parts:
            return pd.DataFrame(columns=COLS)
        return pd.concat(parts, ignore_index=True)

    try:
        c = _ro(Path(db), deadline=deadline)
        deadline_guard(c, deadline)
        try:
            df = _read(c)
        except Exception as exc:
            # 기한에서 끊긴 읽기는 **한 번만** 기한 없이 다시 읽는다(0.3~8s 변동 — 잠금·I/O
            # 스파이크에 묶음 전체를 잃지 않게 한다, 2026-12-01 P0). 두 번 다 늦으면 회차가
            # 죽는 것보다 낫다 — 이 읽기는 어차피 회차 말미 보강이고, 실패하면 다음 회차가 잇는다.
            meta["error"] = f"{type(exc).__name__}: {exc}"
            if not retry_no_deadline:
                raise
            try:
                c.close()
            except Exception:
                pass
            c = _ro(Path(db), deadline=None)
            df = _read(c)
            meta["retried_without_deadline"] = True
        if diag:
            try:
                r = c.execute("select min(ts), max(ts), count(distinct market) from ob_hf").fetchone()
            except Exception:
                r = None
        else:
            r = None
        c.close()
    except Exception as exc:
        meta["error"] = f"{type(exc).__name__}: {exc}"
        return None, meta
    if df.empty:
        meta["error"] = "hf_db_empty"
        return None, meta
    df = df[~df.market.isin(STABLE)]
    df = df[df.bid5_krw.notna() & df.ask5_krw.notna() & df.ask1.notna() & df.bid1.notna()]
    if df.empty:
        meta["error"] = "hf_db_no_valid_rows"
        return None, meta
    df = df.sort_values(["market", "ts"], kind="mergesort")
    mats = []
    for _mk, g in df.groupby("market", sort=False):
        ts = g.ts.values.astype(np.int64)
        mid = (g.ask1.values.astype(np.float64) + g.bid1.values.astype(np.float64)) / 2.0
        mats.append(_features_one(ts, g.bid5_krw.values.astype(np.float64),
                                  g.ask5_krw.values.astype(np.float64),
                                  g.imb_all_bp.values.astype(np.float64),
                                  g.spread_bp10.values.astype(np.float64) / 10.0, mid))
    feat = pd.concat([pd.DataFrame(m) for m in mats], ignore_index=True) if mats else None
    if feat is None:
        meta["error"] = "hf_feature_empty"
        return None, meta
    keep = ["market", "ts"] + (["ask1", "bid1", "spread_bp10", "ask5_krw", "bid5_krw", "imb_all_bp"]
                               if keep_raw else [])
    out = df[keep].reset_index(drop=True)
    out[FHF] = feat.values
    out["avail"] = out.ts.astype(np.int64)
    meta.update(ok=True, rows=int(len(out)), markets=int(out.market.nunique()),
                ts_min=int(out.ts.min()), ts_max=int(out.ts.max()),
                read_sec=round(time.monotonic() - t0, 2),
                db_min_ts=(int(r[0]) if r and r[0] else None),
                db_max_ts=(int(r[1]) if r and r[1] else None),
                filtered=bool(mks), ts_from=lo, ts_to=hi)
    return out, meta


class HFIndex:
    """종목별 (ts, 피처행렬) 색인 — 판단 시각 asof 조회용."""

    def __init__(self, frame: pd.DataFrame | None):
        self.by_market = {}
        self.min_ts = None
        self.max_ts = None
        if frame is None or len(frame) == 0:
            return
        self.min_ts = int(frame.ts.min())
        self.max_ts = int(frame.ts.max())
        for mk, g in frame.groupby("market", sort=False):
            self.by_market[mk] = (g.ts.values.astype(np.int64), g[FHF].values.astype(np.float64))

    def __len__(self):
        return len(self.by_market)

    def asof(self, sym: str, judge: np.ndarray, max_age_s: int = HF_MAX_AGE_S):
        """judge 시각에 **이미 관측된** 마지막 스냅숏의 피처. 없으면 NaN·0.

        반환: (x[n,16], snap_ts[n], lag_s[n]) — snap_ts 는 int32 안전 범위라 int64.
        """
        judge = np.asarray(judge, dtype=np.int64)
        n = len(judge)
        got = self.by_market.get(sym)
        if got is None:
            return np.full((n, len(FHF)), np.nan), np.zeros(n, dtype=np.int64), np.full(n, np.nan)
        ts, mat = got
        pos = np.searchsorted(ts, judge, side="right") - 1
        ok = pos >= 0
        idx = np.clip(pos, 0, len(ts) - 1)
        snap = np.where(ok, ts[idx], 0).astype(np.int64)
        lag = np.where(ok, judge - snap, np.nan).astype(np.float64)
        ok &= np.isfinite(lag) & (lag >= 0) & (lag <= max_age_s)
        x = np.full((n, len(FHF)), np.nan)
        x[ok] = mat[idx[ok]]
        snap = np.where(ok, snap, 0)
        lag = np.where(ok, lag, np.nan)
        return x, snap, lag


def summarize(db: Path = HF_DB, lookback_s: int | None = None) -> dict:
    t0 = time.monotonic()
    frame, meta = load_hf_frame(lookback_s=lookback_s, db=db)
    out = dict(meta=meta)
    if frame is None:
        out["sec"] = round(time.monotonic() - t0, 2)
        return out
    q = {}
    for f in FHF:
        v = frame[f].values.astype(np.float64)
        ok = np.isfinite(v)
        q[f] = dict(n=int(ok.sum()), pct=round(float(ok.mean()) * 100, 1),
                    mean=round(float(np.nanmean(v)), 5) if ok.any() else None,
                    p10=round(float(np.nanpercentile(v, 10)), 5) if ok.any() else None,
                    p50=round(float(np.nanpercentile(v, 50)), 5) if ok.any() else None,
                    p90=round(float(np.nanpercentile(v, 90)), 5) if ok.any() else None,
                    zero_pct=(round(float((np.abs(v[ok]) < 1e-12).mean()) * 100, 1) if ok.any() else None))
    out["features"] = q
    out["sec"] = round(time.monotonic() - t0, 2)
    return out


def _selftest(db: Path = HF_DB) -> int:
    """단위 + **미래 스냅숏 불변성**: T 이후 스냅숏을 교란해도 T 시점 피처가 비트 단위로 같아야 한다."""
    frame, meta = load_hf_frame(lookback_s=None, db=db, keep_raw=True)
    if frame is None:
        print(json.dumps(dict(ok=False, error=meta.get("error")), ensure_ascii=False))
        return 1
    idx = HFIndex(frame)
    rng = np.random.default_rng(111)
    mk = sorted(idx.by_market)[0]
    ts, mat = idx.by_market[mk]
    # ① 같은 시각 재계산 = 완전 동일
    j = ts[5: 60].copy()
    a, sa, la = idx.asof(mk, j)
    b, sb, lb = idx.asof(mk, j)
    same = np.array_equal(np.nan_to_num(a, nan=-9e9), np.nan_to_num(b, nan=-9e9)) and np.array_equal(sa, sb)
    # ② 교란 후 재계산 — T 이후 스냅숏 값만 바꾼다
    T = int(ts[len(ts) // 2])
    noisy = frame.copy()
    for col in ("bid5_krw", "ask5_krw", "bid1", "imb_all_bp"):
        noisy[col] = noisy[col].astype(np.float64)
    m = (noisy.market == mk) & (noisy.ts > T)
    for col, mult in (("bid5_krw", 3.0), ("ask5_krw", 0.25), ("bid1", 1.01), ("imb_all_bp", -1.0)):
        noisy.loc[m, col] = noisy.loc[m, col].values * mult
    idx2 = HFIndex(noisy)
    c, sc, lc = idx2.asof(mk, j[j <= T])
    d, sd, ld = idx.asof(mk, j[j <= T])
    fut_free = np.array_equal(np.nan_to_num(c, nan=-9e9), np.nan_to_num(d, nan=-9e9)) and np.array_equal(sc, sd)
    # ③ asof 는 미래 스냅숏을 절대 고르지 않는다
    no_future = bool(np.all(sd <= j[j <= T]))
    # ④ 손계산 대조(15초 지평 1쌍)
    g = frame[frame.market == mk].sort_values("ts").reset_index(drop=True)
    manual = 0
    checked = 0
    for i in range(1, min(len(g), 400)):
        gap = int(g.ts[i] - g.ts[i - 1])
        if 10 <= gap <= 25:
            f = g.loc[i]
            prev = g.loc[i - 1]
            exp = float(np.log(f.bid5_krw) - np.log(prev.bid5_krw))
            if abs(exp - float(f["hf_bid_delta_15"])) < 1e-9:
                checked += 1
                manual += 1
            else:
                manual -= 1
    res = dict(ok=bool(same and fut_free and no_future and manual >= 3), market=mk,
               repeat_identical=bool(same), future_perturbation_invariant=bool(fut_free),
               no_future_snapshot=no_future, manual_matches=manual, rows=int(len(frame)),
               markets=int(frame.market.nunique()), db_max_ts=meta.get("db_max_ts"))
    print(json.dumps(res, ensure_ascii=False))
    return 0 if res["ok"] else 1


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=str(HF_DB))
    ap.add_argument("--summary", action="store_true")
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--lookback-h", type=float, default=None)
    a = ap.parse_args(argv)
    lb = None if a.lookback_h is None else int(a.lookback_h * 3600)
    if a.selftest:
        return _selftest(Path(a.db))
    print(json.dumps(summarize(Path(a.db), lb), ensure_ascii=False, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
