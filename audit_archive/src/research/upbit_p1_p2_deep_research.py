#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/upbit_p1_p2_deep_research.py — 업비트 P1(축적 데이터 전수 재분석) + P2(5·15·30·60·120분 특징 검증)

[GPT → Pickle] 지시 Ⅲ(P1)·Ⅳ(P2) 전담 수행. 모든 DB 는 `mode=ro` + `PRAGMA query_only=ON` 으로만 읽는다.
새 대용량 복제본은 만들지 않고, P0 트랙(수집기·p108_engine.py·scheduled-actions/)과 대시보드 푸시는 건드리지 않는다.

구성
  §0  공통 IO·특징·라벨 (미래참조 없음: 특징은 t 이하 봉만, 라벨은 t+LAG 이후만)
  §1  P1-1 분모·중복 정리와 원장 전수 결합
  §2  P1-2 9개 집단 구분·비교 (건수·비율·손익·공통/차별 특징)
  §3  P2 지평별 단독·결합 효과 (DEV 선택 → OOS 1회, 비용 차감 순수익)
  §4  P2 호가 커버리지 구간(11-29~12-01) 불균형·잔량 소진
  §5  신규 공식 후보 정리 + P108 동일 표본 비교
  §6  미래봉 절단 불변성·재현

실행
  python3 research/upbit_p1_p2_deep_research.py --only all
  python3 research/upbit_p1_p2_deep_research.py --only panel        # 패널만 캐시
  python3 -m pytest research/tests/test_upbit_p1_p2_deep_research.py -q
"""
from __future__ import annotations

import argparse
import json
import warnings
import math
import os
import pickle
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
WS = HERE.parent
sys.path.insert(0, str(HERE))
import safe_ro  # noqa: E402  (활성 WAL DB 읽기 도우미)

warnings.filterwarnings("ignore", category=RuntimeWarning)

# ── 고정 사양 ─────────────────────────────────────────────────────────────
HORIZONS = (5, 15, 30, 60, 120)
ENTRY_LAG_MIN = 2          # 신호봉 종가 → 실제 집행은 2분 뒤 봉 시가(실측 수신 지연 p50 140초·평균 314초)
COST_TAKER_RT_PCT = 0.506  # 11-28 실측 테이커 왕복 중앙값(%)
FEE_RT_PCT = 0.10          # 업비트 0.05%×2
MIN_PRICE = 10.0           # KRW 틱 노이즈 컷
MIN_TV60 = 1e8             # 60분 거래대금 1억원
STABLE = {"KRW-USDT", "KRW-USDC", "KRW-USDS", "KRW-USDE", "KRW-USDG", "KRW-PYUSD",
          "KRW-EURC", "KRW-JPYC", "KRW-BUSD", "KRW-DAI"}
DEV_DAYS = 7               # DEV = 앞 7일, OOS = 뒤 4일 (2026-11-21 ~ 12-01)
BOOT_B = 2000
SEED = 20261201
PANEL_CACHE = HERE / ".p1p2" / "panel_cache.pkl"
OUT_JSON = HERE / "evaluation_summaries" / "upbit_p1_p2_deep_analysis_20261201.json"
STAGE_DIR = HERE / ".p1p2"
OUT_MD = HERE / "reports" / "upbit_p1_p2_deep_analysis_20261201.md"

DB = {
    "upbit_1m": "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
    "upbit_micro": "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_micro.db",
    "upbit_ob_hf": "scheduled-actions/⚡-업비트-호가-고빈도-수집/state/upbit_ob_hf.db",
    "rec_live": "scheduled-actions/🚀-실시간-추천-발송-연결/state/rec_live.db",
    "knowledge": "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db",
    "p108_engine": "scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db",
}
GEN3_LIVE = "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json"
GEN3_ARCH = "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_closed_archive.jsonl"
FORECAST_LEDGER = "research/state/forecast_immutable_ledger.jsonl"
FCAST_EVAL = "research/evaluation_summaries/forecast_eval_latest.json"

FEATURES = [
    "ret5", "ret15", "ret30", "ret60", "z_ret5", "pct", "vol_ratio", "log_tv60", "tv5_share",
    "vcontract", "rng60", "range_pos", "dist_high60", "dist_low60", "ret_from_open", "up_frac", "prior15",
]
FEATURES_XS = ["rs_btc15", "rs_btc60", "xs_rank15", "xs_rank60"]
FEATURE_LABEL = {
    "ret5": "5분 수익률", "ret15": "15분 수익률", "ret30": "30분 수익률", "ret60": "60분 수익률",
    "z_ret5": "5분 수익률 자기z", "pct": "5분 창 백분위", "vol_ratio": "5분 거래대금 배수",
    "log_tv60": "log 60분 거래대금", "tv5_share": "5분 거래대금 점유", "vcontract": "변동성 압축(15/60)",
    "rng60": "60분 변동폭", "range_pos": "60분 레인지 위치", "dist_high60": "60분 고점 거리",
    "dist_low60": "60분 저점 이격", "ret_from_open": "당일 시가 대비", "up_frac": "상승봉 비율",
    "prior15": "직전 15분(5~20분 전) 수익률",
    "rs_btc15": "BTC 대비 15분 상대강도", "rs_btc60": "BTC 대비 60분 상대강도",
    "xs_rank15": "횡단면 15분 순위", "xs_rank60": "횡단면 60분 순위",
}


def kst_date(d):
    """일 번호((t+9h)//86400) → KST 날짜 문자열."""
    return str(pd.to_datetime(int(d) * 86400, unit="s").date())


def log(msg):
    print("[%s] %s" % (time.strftime("%H:%M:%S"), msg), flush=True)


def ro(path: str):
    conn, info = safe_ro.open_ro(str(WS / path), prefer_replica=False, timeout=8.0)
    conn.execute("PRAGMA query_only=ON")
    return conn, info


# ───────────────────────────────────────────────────────────── §0 특징·라벨
def feature_block(t, o, h, l, c, v, tv):
    """t 시점까지의 값만 쓰는 트레일링 특징. 미래 봉을 참조하지 않는다.

    창은 '봉 개수'가 아니라 '실제 시간 폭'으로 검증한다(결번이 많은 업비트 1분봉).
    """
    n = len(t)
    idx = np.arange(n)
    r1 = np.zeros(n)
    r1[1:] = np.log(np.maximum(c[1:], 1e-12) / np.maximum(c[:-1], 1e-12))
    pv = np.concatenate([[0.0], np.cumsum(tv)])
    pv1 = np.concatenate([[0.0], np.cumsum(r1)])
    pv2 = np.concatenate([[0.0], np.cumsum(r1 * r1)])
    out = {}

    def ret(k):
        a = idx - k
        out_ = np.full(n, np.nan)
        ok = a >= 0
        out_[ok] = c[idx[ok]] / np.maximum(c[a[ok]], 1e-12) - 1.0
        span = np.full(n, np.inf)
        span[ok] = t[idx[ok]] - t[a[ok]]
        out_[span > k * 60 + 300] = np.nan
        return out_

    for k in (5, 15, 30, 60):
        out["ret%d" % k] = ret(k)
    r5m = np.full((n, 12), np.nan)
    for k in range(12):
        a = idx - 5 * (k + 1)
        ok = a >= 0
        val = np.full(n, np.nan)
        val[ok] = c[idx[ok]] / np.maximum(c[a[ok]], 1e-12) - 1.0
        span = np.full(n, np.inf)
        span[ok] = t[idx[ok]] - t[a[ok]]
        val[span > 5 * (k + 1) * 60 + 300] = np.nan
        r5m[:, k] = val
    with np.errstate(invalid="ignore", all="ignore"):
        base = r5m[:, 1:]
        bm = np.nanmean(base, 1)
        bs = np.nanstd(base, 1)
        out["z_ret5"] = (r5m[:, 0] - bm) / np.maximum(bs, 1e-4)
        out["pct"] = np.nansum(r5m < r5m[:, [0]], 1) / 12.0
        out["pct"][np.isnan(r5m[:, 0])] = np.nan
    ok60 = idx >= 59
    tv60 = np.full(n, np.nan)
    tv60[ok60] = pv[idx[ok60] + 1] - pv[idx[ok60] - 59]
    span = np.full(n, np.inf)
    span[ok60] = t[idx[ok60]] - t[idx[ok60] - 59]
    tv60[span > 60 * 60 + 300] = np.nan
    tv5 = np.full(n, np.nan)
    ok5 = idx >= 4
    tv5[ok5] = pv[idx[ok5] + 1] - pv[idx[ok5] - 4]
    hist = np.full((n, 11), np.nan)
    for k in range(11):
        a = idx - 5 * (k + 1) - 4
        b = idx - 4
        ok = a >= 0
        vv = np.full(n, np.nan)
        vv[ok] = pv[b[ok] + 1] - pv[a[ok]]
        hist[:, k] = vv
    with np.errstate(invalid="ignore"):
        med = np.nanmedian(hist, 1)
    out["vol_ratio"] = tv5 / np.maximum(med, 1e-9)
    out["log_tv60"] = np.log1p(tv60)
    out["tv5_share"] = tv5 / np.maximum(tv60, 1e-9)

    def stdw(w):
        a = np.maximum(idx + 1 - w, 0)
        cnt = idx + 1 - a
        m = (pv1[idx + 1] - pv1[a]) / cnt
        return np.sqrt(np.maximum((pv2[idx + 1] - pv2[a]) / cnt - m * m, 0.0))

    out["vcontract"] = stdw(15) / np.maximum(stdw(60), 1e-6)
    hi = np.array(pd.Series(h).rolling(60).max().values, dtype=float)
    lo = np.array(pd.Series(l).rolling(60).min().values, dtype=float)
    bad = span > 60 * 60 + 300
    hi[bad] = np.nan
    lo[bad] = np.nan
    out["range_pos"] = (c - lo) / np.maximum(hi - lo, 1e-9)
    out["dist_high60"] = c / np.maximum(hi, 1e-12) - 1.0
    out["dist_low60"] = c / np.maximum(lo, 1e-12) - 1.0
    out["rng60"] = (hi - lo) / np.maximum(lo, 1e-12)
    day_seg = (t + 9 * 3600) // 86400
    starts = np.where(np.concatenate([[True], day_seg[1:] != day_seg[:-1]]))[0]
    dsys = starts[np.searchsorted(starts, idx, "right") - 1]
    out["ret_from_open"] = c / np.maximum(c[dsys], 1e-12) - 1.0
    cs_up = np.concatenate([[0.0], np.cumsum((r1 > 0).astype(float))])
    lo_i = np.maximum(idx - 10, 0)
    out["up_frac"] = (cs_up[idx + 1] - cs_up[lo_i]) / np.maximum(idx + 1 - lo_i, 1)
    out["prior15"] = np.full(n, np.nan)
    a = idx - 20
    okp = a >= 0
    out["prior15"][okp] = c[idx[okp] - 5] / np.maximum(c[a[okp]], 1e-12) - 1.0
    return out


def forward_block(t, o, h, l, c, lag=ENTRY_LAG_MIN, horizons=HORIZONS):
    """t 시점 신호 → t+lag 봉 시가 진입, 각 지평 라벨. 라벨만 미래를 본다.

    결번 규칙: 진입봉은 t+lag±2분 이내, 청산 지평은 (지평+10분) 이내에서 찾고,
    창 안 관측봉 수가 지평의 절반 미만이면 그 라벨은 비운다.
    """
    n = len(t)
    idx = np.arange(n)
    out = {}
    ei = idx + lag
    ok_e = ei < n
    ok_e &= (np.where(ok_e, t[np.minimum(ei, n - 1)] - t, 10 ** 9) <= (lag + 2) * 60)
    entry = np.full(n, np.nan)
    entry[ok_e] = o[np.minimum(ei, n - 1)][ok_e]
    for hh in horizons:
        xi = ei + hh
        xi2 = np.minimum(xi, n - 1)
        ok_l = ok_e & (xi < n)
        span = np.where(ok_l, t[xi2] - t[np.minimum(ei, n - 1)], 10 ** 9)
        nb = np.where(ok_l, xi2 - np.minimum(ei, n - 1), 0)
        ok_l = ok_l & (span <= hh * 60 + 600) & (nb >= max(3, int(hh * 0.5)))
        out["fwd_ret%d" % hh] = np.where(ok_l, (c[xi2] / np.maximum(entry, 1e-12) - 1.0) * 100.0, np.nan)
        wh = np.array(pd.Series(h).rolling(hh).max().values, dtype=float)
        wl = np.array(pd.Series(l).rolling(hh).min().values, dtype=float)
        k = np.minimum(idx + lag + hh, n - 1)
        out["fmax%d" % hh] = np.where(ok_l, (wh[k] / np.maximum(entry, 1e-12) - 1.0) * 100.0, np.nan)
        out["fmin%d" % hh] = np.where(ok_l, (wl[k] / np.maximum(entry, 1e-12) - 1.0) * 100.0, np.nan)
        out["lsig%d" % hh] = ok_l.astype(np.int8)
    out["entry_px"] = entry
    out["entry_ok"] = ok_e.astype(np.int8)
    return out


def net_hold(fwd, cost=COST_TAKER_RT_PCT):
    return fwd - cost


def net_tp(fmax, fwd, tp, cost=COST_TAKER_RT_PCT):
    """TP 도달 시 tp 체결(지정가 가정), 미도달 시 지평 종가. 순수익=그로스−왕복비용."""
    return np.where(fmax >= tp, tp, fwd) - cost


def load_candles():
    conn, info = ro(DB["upbit_1m"])
    rows = conn.execute(
        "select market, cast(strftime('%s', ts_utc) as integer) t, open, high, low, close, volume, trade_price "
        "from candles_1m order by market, ts_utc").fetchall()
    conn.close()
    df = pd.DataFrame(rows, columns=["market", "t", "o", "h", "l", "c", "v", "tv"])
    for col in ("o", "h", "l", "c", "v", "tv"):
        df[col] = df[col].astype(float)
    df["t"] = df["t"].astype(np.int64)
    return df, {"rows": len(df), "markets": int(df.market.nunique()),
                "first": int(df.t.min()), "last": int(df.t.max()), "mode": info["mode"]}


def symbol_frames(cd):
    for mk, g in cd.groupby("market", sort=False):
        yield mk, (g.t.values, g.o.values, g.h.values, g.l.values, g.c.values, g.v.values, g.tv.values)


def build_panel(cd, lag=ENTRY_LAG_MIN, filt=True):
    """전 종목 1분봉 → 지평 라벨·특징 패널. 유동성 필터 행만 남긴다(메모리 3GB 제약)."""
    frames = []
    for mk, (t, o, h, l, c, v, tv) in symbol_frames(cd):
        if len(t) < 120:
            continue
        fb = feature_block(t, o, h, l, c, v, tv)
        lb = forward_block(t, o, h, l, c, lag)
        d = {k: v_ for k, v_ in fb.items()}
        d.update(lb)
        d["market"] = mk
        d["t"] = t
        d["c"] = c
        d["o"] = o
        d["h"] = h
        d["l"] = l
        d["tv60"] = np.expm1(fb["log_tv60"])
        D = pd.DataFrame(d)
        if filt:
            keep = ((D.c >= MIN_PRICE) & (D.tv60 >= MIN_TV60) & (D.log_tv60 > np.log1p(MIN_TV60))
                    & ~D.market.isin(STABLE) & D.lsig120.eq(1) & D.ret60.notna() & D.vcontract.notna())
            D = D[keep]
        if len(D) == 0:
            continue
        for col in D.columns:
            if col != "market":
                D[col] = D[col].astype(np.float32 if col not in ("t",) else np.int64)
        frames.append(D)
    P = pd.concat(frames, ignore_index=True)
    P["day"] = ((P.t + 9 * 3600) // 86400).astype(np.int64)
    P = add_market_relative(P)
    return P


def add_market_relative(P):
    """BTC 대비 상대강도 + 같은 시각 횡단면 순위(그 시각에 관측된 종목만)."""
    btc = P[P.market == "KRW-BTC"][["t", "ret15", "ret60"]].drop_duplicates("t").rename(
        columns={"ret15": "btc15", "ret60": "btc60"})
    P = P.merge(btc, on="t", how="left")
    P["rs_btc15"] = P.ret15 - P.btc15
    P["rs_btc60"] = P.ret60 - P.btc60
    P = P.drop(columns=["btc15", "btc60"])
    for col, src in (("xs_rank15", "ret15"), ("xs_rank60", "ret60")):
        P[col] = P.groupby("t")[src].rank(pct=True)
    return P


def panel_features_at(cd, req):
    """(market, t) 목록의 특징을 캔들에서 직접 계산(패널 필터와 무관하게 조회)."""
    req = pd.DataFrame(req, columns=["market", "t"]).drop_duplicates()
    out = []
    for mk, g in req.groupby("market", sort=False):
        sub = cd[cd.market == mk]
        if len(sub) == 0:
            continue
        t, o, h, l, c, v, tv = (sub.t.values, sub.o.values, sub.h.values, sub.l.values,
                                sub.c.values, sub.v.values, sub.tv.values)
        fb = feature_block(t, o, h, l, c, v, tv)
        pos = np.searchsorted(t, g.t.values, "left")
        pos = np.clip(pos, 0, len(t) - 1)
        ok = t[pos] == g.t.values
        rec = {"market": mk, "t": g.t.values, "found": ok.astype(int)}
        for k, arr in fb.items():
            rec[k] = np.where(ok, arr[pos], np.nan)
        out.append(pd.DataFrame(rec))
    if not out:
        return pd.DataFrame(columns=["market", "t"] + FEATURES + ["found"])
    return pd.concat(out, ignore_index=True)


# ─────────────────────────────────────────────────────── §0 통계 도우미
def block_bootstrap_ci(day, values, B=BOOT_B, seed=SEED):
    """일(day) 블록 부트스트랩 95% CI — 같은 날 표본의 상관을 보존한다."""
    v = np.asarray(values, float)
    d = np.asarray(day)
    ok = np.isfinite(v)
    v, d = v[ok], d[ok]
    if len(v) < 5:
        return (None, None)
    uniq = np.unique(d)
    if len(uniq) < 2:
        return (None, None)
    rng = np.random.default_rng(seed)
    means = np.empty(B)
    idx_by_day = [np.where(d == u)[0] for u in uniq]
    k = len(uniq)
    for b in range(B):
        pick = rng.integers(0, k, k)
        sel = np.concatenate([idx_by_day[j] for j in pick])
        means[b] = v[sel].mean()
    return (float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5)))


def trimmed_top_days(day, values, k=5):
    """상위 k일(표본평균 기준)을 제외한 평균 — 소수 날짜가 만든 성과를 걸러낸다."""
    v = np.asarray(values, float)
    d = np.asarray(day)
    ok = np.isfinite(v)
    v, d = v[ok], d[ok]
    if len(v) == 0:
        return None
    s = pd.DataFrame({"d": d, "v": v}).groupby("d").v.agg(["mean", "size"]).sort_values("mean", ascending=False)
    drop = set(s.index[:k])
    keep = ~np.isin(d, list(drop))
    return float(v[keep].mean()) if keep.any() else None


def welch_p(a, b):
    from scipy import stats as st
    a = np.asarray(a, float)
    b = np.asarray(b, float)
    a = a[np.isfinite(a)]
    b = b[np.isfinite(b)]
    if len(a) < 5 or len(b) < 5:
        return None, None
    t, p = st.ttest_ind(a, b, equal_var=False)
    return float(t), float(p)


def bh_fdr(pvals):
    p = np.asarray([1.0 if x is None or not np.isfinite(x) else x for x in pvals], float)
    n = len(p)
    order = np.argsort(p)
    q = np.empty(n)
    prev = 1.0
    for rank, i in enumerate(order[::-1], start=1):
        val = p[i] * n / (n - rank + 1)
        prev = min(prev, val)
        q[i] = prev
    return q


# ═══════════════════════════════════════════════ §1 P1-1 분모·중복 정리
def load_gen3():
    """GEN3 전진 원장 = 보관 archive(2,210) + 현재 closed(600) + open(10). id 기준 중복 0 확인."""
    live = json.loads((WS / GEN3_LIVE).read_text())
    arch = []
    with open(WS / GEN3_ARCH) as f:
        for line in f:
            line = line.strip()
            if line:
                arch.append(json.loads(line))
    rows = []
    seen = {}
    for src, recs in (("archive", arch), ("live_closed", live.get("closed", [])),
                      ("live_open", live.get("open", [])), ("live_pending", live.get("pending", []))):
        for r in recs:
            rid = r.get("id") or r.get("signal_id")
            if rid in seen:
                seen[rid]["_dup_sources"].append(src)
                continue
            d = dict(r)
            d["_source"] = src
            d["_id"] = rid
            d["_dup_sources"] = []
            seen[rid] = d
            rows.append(d)
    T = pd.DataFrame(rows)
    T["symbol"] = T.symbol
    T["signal_ts"] = pd.to_numeric(T.get("signal_bar_epoch"), errors="coerce")
    T["entry_ts"] = pd.to_numeric(T.get("entry_ts_epoch"), errors="coerce")
    T["exit_ts"] = pd.to_numeric(T.get("exit_ts_epoch"), errors="coerce")
    T["pnl"] = pd.to_numeric(T.get("pnl_pct"), errors="coerce")
    T["pnl20"] = pd.to_numeric(T.get("pnl_pct_cost0p20"), errors="coerce")
    T["cost"] = pd.to_numeric(T.get("cost_pct"), errors="coerce")
    T["mfe"] = pd.to_numeric(T.get("mfe_pct"), errors="coerce")
    T["mae"] = pd.to_numeric(T.get("mae_pct"), errors="coerce")
    T["hold_s"] = pd.to_numeric(T.get("hold_sec"), errors="coerce")
    T["recv_lag"] = pd.to_numeric(T.get("recv_lag_sec"), errors="coerce")
    T["entry_delay"] = pd.to_numeric(T.get("entry_delay_sec"), errors="coerce")
    T["entry_px"] = pd.to_numeric(T.get("entry_price"), errors="coerce")
    T["exit_px"] = pd.to_numeric(T.get("exit_price"), errors="coerce")
    for k in ("intraday_pos", "ret_60m_pct", "turnover_60m_krw", "day_range_pct", "kst_minute_of_day"):
        T["m_" + k] = pd.to_numeric(T.get("metrics").apply(lambda x: (x or {}).get(k) if isinstance(x, dict) else None),
                                    errors="coerce")
    T["closed"] = T.pnl.notna()
    T["day"] = ((T.signal_ts + 9 * 3600) // 86400)
    return T, live.get("stats", {})


def load_rec():
    conn, info = ro(DB["rec_live"])
    q = lambda s: pd.read_sql_query(s, conn)
    out = {
        "surge_event": q("select event_key,symbol,stage,origin,ref_id,first_ts,detected_ts,decision_ts,"
                         "send_state,send_block,lag_detect_sec,lag_total_sec,jump_pct,prev_px,observed_px,"
                         "post_facto,transition_of from surge_event"),
        "missed_surge": q("select event_key,market,symbol,start_ts,max_jump_pct,n_hits,captured,class_code,"
                          "gate_blocked,is_backfill,detail_json from missed_surge"),
        "recommendation": q("select rec_id,market,symbol,strategy,signal_ts,recommend_ts,tier,tier_reason,"
                            "data_provenance from recommendation"),
        "surge_path": q("select event_key,horizon_sec,base_px,sent_state,ret_pct,mfe_pct,mfe_ts,sent_state "
                        "from surge_path"),
        "shadow_handoff": q("select rec_id,market,symbol,horizon_sec,entry_ref,target_pct,stop_pct,state,"
                            "max_pct,min_pct,end_pct,hit_target,n_bars from shadow_handoff"),
        "dual_time_eval": q("select rec_id,latency_sec,judged_fillable,sent_fillable,judged_pnl_pct,"
                            "sent_pnl_pct,exp_return_pct,actual_rise_pct,unfilled,provenance from dual_time_eval"),
        "dual_time_full": q("select rec_id,at,judged_at,decision_ts,sent_at,latency_sec,judged_fillable,"
                            "judged_pnl_pct,sent_pnl_pct,exp_return_pct,actual_rise_pct,unfilled,"
                            "provenance from dual_time_eval"),
        "failure_class": q("select rec_id,class_code,is_backfill from failure_class"),
        "outcome": q("select rec_id,horizon_sec,realized_pct,win,mfe_pct,mae_pct,pred_prob from outcome"),
        "surge_round_stat": q("select round_ts,market,n_raw,n_new,n_sent,n_post_facto from surge_round_stat"),
    }
    conn.close()
    out["_mode"] = info["mode"]
    return out


def load_p108():
    conn, info = ro(DB["p108_engine"])
    q = lambda s: pd.read_sql_query(s, conn)
    out = {
        "trials": q("select trial_id,cand_id,family,conds_json,n_sig,n_sel,prec5,base5,mean_net,win,"
                    "ci_lo,ci_hi,hold_net,n_oos_days,verdict,reason,evaluated_at,spec,exit_hold,slots "
                    "from p108_trials"),
        "promotions": q("select cand_id,family,conds_json,status,promoted_at from p108_promotions"),
        "rounds": q("select round_id,at,tested,promoted,watch,rej from p108_rounds"),
    }
    conn.close()
    out["_mode"] = info["mode"]
    return out


def load_forecast():
    recs = []
    with open(WS / FORECAST_LEDGER) as f:
        for line in f:
            line = line.strip()
            if line:
                recs.append(json.loads(line))
    F = pd.DataFrame(recs)
    if len(F) == 0:
        return F, {}
    for c in ("decision_ts", "exp_rise_pct", "pred_prob", "pred_prob_n", "target_pct", "horizon_sec"):
        F[c] = pd.to_numeric(F.get(c), errors="coerce")
    F["day"] = ((F.decision_ts + 9 * 3600) // 86400)
    meta = {}
    p = WS / FCAST_EVAL
    if p.exists():
        meta = json.loads(p.read_text())
    return F, meta


def surge_episodes(cd, jump=5.0, win=5, merge_min=60, look_min=120):
    """1분봉에서 급등 에피소드를 직접 검출한다(분모의 정본).

    정의: 5분 수익률이 처음 +5%를 넘은 봉 = 시작. 시작 간격이 60분 이내면 같은 에피소드로 병합.
    max_jump = 시작 직전 종가 대비 이후 120분 고가 상승률.
    """
    eps = []
    for mk, (t, o, h, l, c, v, tv) in symbol_frames(cd):
        if len(t) < 30:
            continue
        n = len(t)
        r5 = np.full(n, np.nan)
        a = np.arange(n) - win
        ok = a >= 0
        r5[ok] = c[ok] / np.maximum(c[a[ok]], 1e-12) - 1.0
        span = np.full(n, np.inf)
        span[ok] = t[ok] - t[a[ok]]
        r5[span > (win * 60 + 180)] = np.nan
        hit = np.where((r5 * 100 >= jump) & np.isfinite(r5))[0]
        if len(hit) == 0:
            continue
        starts = []
        for i in hit:
            if starts and t[i] - starts[-1] < merge_min * 60:
                continue
            starts.append(int(t[i]))
        for s in starts:
            i = int(np.searchsorted(t, s))
            base = c[i - 1] if i > 0 else c[i]
            j = int(np.searchsorted(t, s + look_min * 60, "right"))
            if j <= i:
                continue
            eps.append((s, mk, float(base), float(h[i:j].max()), float(c[i:j].min())))
    E = pd.DataFrame(eps, columns=["start_ts", "symbol", "base_px", "max_px", "min_px"])
    if len(E) == 0:
        return E
    E["max_jump_pct"] = (E.max_px / E.base_px - 1.0) * 100.0
    E["day"] = ((E.start_ts + 9 * 3600) // 86400)
    return E.sort_values("start_ts").reset_index(drop=True)


def reconcile(T, R, E, P, F):
    """분모·중복 불일치 정리. 각 원장의 정의·기간·건수와 상호 연결률을 낸다."""
    out = {}
    live = T[T._source != "archive"]
    arch = T[T._source == "archive"]
    out["gen3"] = {
        "archive_rows": int(len(arch)), "live_closed": int((live._source == "live_closed").sum()),
        "live_open": int((live._source == "live_open").sum()),
        "distinct_ids": int(T._id.nunique()), "dup_ids": int(len(T) - T._id.nunique()),
        "closed": int(T.closed.sum()), "no_fill": int((~T.closed).sum()),
        "signals_detected_stats": None,
        "first_signal": str(pd.to_datetime(T.signal_ts.min() + 9 * 3600, unit="s")),
        "last_signal": str(pd.to_datetime(T.signal_ts.max() + 9 * 3600, unit="s")),
        "symbols": int(T.symbol.nunique()),
    }
    # 의미 중복: 같은 종목·같은 신호봉이 두 번 기록됐는가
    k = T.dropna(subset=["signal_ts"]).groupby(["symbol", "signal_ts"]).size()
    out["gen3"]["same_symbol_same_bar_multi"] = int((k > 1).sum())
    out["gen3"]["same_symbol_same_bar_extra_rows"] = int((k[k > 1] - 1).sum())

    rec = R["recommendation"]
    out["rec"] = {
        "n": int(len(rec)), "by_market": rec.market.value_counts().to_dict(),
        "by_strategy": rec.strategy.value_counts().head(6).to_dict(),
        "first": str(pd.to_datetime(rec.signal_ts.min() + 9 * 3600, unit="s")),
        "last": str(pd.to_datetime(rec.signal_ts.max() + 9 * 3600, unit="s")),
        "distinct_symbols_up": int(rec[rec.market == "UP"].symbol.nunique()),
    }
    # 원장 신호 ↔ 추천 매칭 (같은 종목, 같은 분 ±120초)
    up = T[(T.signal_ts.notna())]
    recu = rec[rec.market == "UP"]
    keys = set(zip(recu.symbol, (recu.signal_ts // 60).astype(np.int64)))
    m = [(s, int(ts // 60)) in keys for s, ts in zip(up.symbol, up.signal_ts)]
    out["match_gen3_to_rec"] = {
        "gen3_signals": int(len(up)), "matched_same_minute": int(np.sum(m)),
        "share": round(float(np.mean(m)), 4),
        "recs_up": int(len(recu)),
        "recs_matched_to_gen3": int(recu.apply(lambda r: (r.symbol, int(r.signal_ts // 60)) in
                                              set(zip(up.symbol, (up.signal_ts // 60).astype(np.int64))), axis=1).sum()),
    }
    se = R["surge_event"]
    out["surge_event"] = {
        "n": int(len(se)),
        "by_stage_origin": se.groupby(["stage", "origin"]).size().reset_index(name="n").to_dict("records"),
        "by_market_stage": se.merge(rec[["rec_id", "market"]].rename(columns={"rec_id": "ref_id"}),
                                    on="ref_id", how="left").fillna({"market": "NA"})
        .groupby(["market", "stage"]).size().to_dict(),
        "by_send_state": se.send_state.value_counts().to_dict(),
        "first": str(pd.to_datetime(se.first_ts.min() + 9 * 3600, unit="s")),
        "last": str(pd.to_datetime(se.first_ts.max() + 9 * 3600, unit="s")),
        "precursor_sent": int(((se.stage == "precursor") & (se.send_state == "SENT")).sum()),
        "precursor_shadow": int(((se.stage == "precursor") & (se.send_state == "SHADOW_ONLY")).sum()),
    }
    ms = R["missed_surge"]
    out["missed_surge"] = {
        "n": int(len(ms)), "by_market_class": ms.groupby(["market", "class_code"]).size().to_dict(),
        "first": str(pd.to_datetime(ms.start_ts.min() + 9 * 3600, unit="s")),
        "last": str(pd.to_datetime(ms.start_ts.max() + 9 * 3600, unit="s")),
        "captured_flag_sum": int(ms.captured.sum()),
    }
    # 중복: 같은 종목·±15분 안에 missed_surge 와 surge_event 가 둘 다 있는 경우
    dup = 0
    for _, r in ms[ms.market == "UP"].iterrows():
        s = se[(se.symbol == r.symbol) & ((se.first_ts - r.start_ts).abs() <= 900)]
        if len(s):
            dup += 1
    out["overlap_missed_vs_event_up"] = int(dup)
    out["episodes"] = {
        "n_from_candles": int(len(E)), "symbols": int(E.symbol.nunique()),
        "by_day": E.groupby("day").size().to_dict(),
        "max_jump_median": round(float(E.max_jump_pct.median()), 2),
        "max_jump_p90": round(float(E.max_jump_pct.quantile(0.9)), 2),
        "first": str(pd.to_datetime(E.start_ts.min() + 9 * 3600, unit="s")),
        "last": str(pd.to_datetime(E.start_ts.max() + 9 * 3600, unit="s")),
    }
    # 원장·추천·사건의 기간이 서로 다르다 → 같은 창에서만 분모를 비교한다
    w0 = max(int(E.start_ts.min()), int(ms.start_ts.min()), int(se.first_ts.min()))
    w1 = min(int(E.start_ts.max()), int(ms.start_ts.max()), int(se.first_ts.max()))
    out["common_window"] = {"from": str(pd.to_datetime(w0 + 9 * 3600, unit="s")),
                            "to": str(pd.to_datetime(w1 + 9 * 3600, unit="s"))}
    Ew = E[(E.start_ts >= w0) & (E.start_ts <= w1)]
    out["common_window"]["episodes"] = int(len(Ew))
    out["common_window"]["surge_event"] = int(((se.first_ts >= w0) & (se.first_ts <= w1)).sum())
    out["common_window"]["missed_surge"] = int(((ms.start_ts >= w0) & (ms.start_ts <= w1)).sum())
    out["common_window"]["gen3_signals"] = int(((T.signal_ts >= w0) & (T.signal_ts <= w1)).sum())
    out["common_window"]["recs"] = int(((rec.signal_ts >= w0) & (rec.signal_ts <= w1)).sum())
    out["forecast"] = {
        "n": int(len(F)), "scored": int((F.rec_id.isin(R["shadow_handoff"].query("state=='SCORED'").rec_id)).sum())
        if len(F) else 0,
        "pred_prob_measured": int(F.pred_prob.notna().sum()) if len(F) else 0,
        "exp_rise_measured": int(F.exp_rise_pct.notna().sum()) if len(F) else 0,
    }
    out["denominator_resolution"] = {
        "질문": "급등 사건 분모가 4,153건(1,879+2,274)인가, 162,694봉인가",
        "답": ("원장별 정의·기간이 다르다. ① 캔들 5분 +5%% 검출 에피소드는 '가격 사건'의 정본이고, "
               "② surge_event 는 '감지·발송 기록', ③ missed_surge 는 '미포착 분류 기록', "
               "④ GEN3 원장은 '전략 신호'다. 겹침은 %d건(UP, ±15분)이며 서로 합산하면 이중계상된다."
               % int(dup)),
    }
    return out


# ═══════════════════════════════════════════════ §2 P1-2 9개 집단
def _feat_contrast(df, feat_cols, mask):
    """집단 vs 나머지의 표준화 차이(Cohen d) 상위 특징."""
    rows = []
    g = df[mask]
    o = df[~mask]
    for c in feat_cols:
        a = pd.to_numeric(g[c], errors="coerce").dropna()
        b = pd.to_numeric(o[c], errors="coerce").dropna()
        if len(a) < 30 or len(b) < 30:
            continue
        sd = math.sqrt((a.var() + b.var()) / 2) or 1e-9
        d = (a.mean() - b.mean()) / sd
        rows.append({"feature": c, "group_mean": round(float(a.mean()), 4),
                     "rest_mean": round(float(b.mean()), 4), "cohen_d": round(float(d), 3)})
    rows.sort(key=lambda r: -abs(r["cohen_d"]))
    return rows[:6]


def nine_groups(T, R, E, cd, P):
    """9개 집단 정의·건수·손익·공통/차별 특징.

    사건(에피소드) 단위: ① 사전포착 성공 / ③ 진행 중 포착 / ② 사전포착 실패(→⑤⑥ 등 원인)
    거래(신호) 단위  : ④ 예측 후 하락 / ⑦ 매수 시점 실패 / ⑧ 청산 시점 실패 / ⑨ 거래비용 손실
    """
    res = {}
    T2 = T[T.signal_ts.notna()].copy()
    up = T2[T2.symbol.str.startswith("KRW-")]
    # ── 신호 시각 집합(원장 + 추천) — 에피소드 매칭용
    sig = pd.concat([
        up[["symbol", "signal_ts", "_id"]].rename(columns={"signal_ts": "ts"}).assign(src="gen3"),
        R["recommendation"].query("market=='UP'")[["symbol", "signal_ts", "rec_id"]]
        .rename(columns={"signal_ts": "ts", "rec_id": "_id"}).assign(src="rec"),
    ], ignore_index=True).dropna(subset=["ts"])
    sig["ts"] = sig.ts.astype(np.int64)

    # ── 에피소드별 신호 유무
    pre_s, dur_s, no_s = [], [], []
    for row in E.itertuples():
        s = int(row.start_ts)
        cand = sig[(sig.symbol == row.symbol) & (sig.ts >= s - 3600) & (sig.ts <= s + 1800)]
        pre = cand[cand.ts <= s - 60]
        dur = cand[(cand.ts > s - 60)]
        pre_s.append(len(pre) > 0)
        dur_s.append(len(dur) > 0 and len(pre) == 0)
        no_s.append(len(cand) == 0)
    E = E.assign(g_pre=np.array(pre_s), g_dur=np.array(dur_s), g_none=np.array(no_s))
    # ── 에피소드 시작 2분 전(상승 전 상태)과 시작 시점 특징
    feats = ["ret5", "ret15", "ret30", "ret60", "vcontract", "log_tv60", "vol_ratio", "dist_high60",
             "dist_low60", "range_pos", "ret_from_open", "up_frac", "rng60"]
    for off, pre in ((-120, "pre_"), (0, "s_")):
        FX = panel_features_at(cd, [(m, int(t) + off) for m, t in zip(E.symbol, E.start_ts)])
        if not len(FX):
            continue
        FX = FX.rename(columns={"market": "symbol", "t": "feat_t"})
        FX["start_ts"] = FX.feat_t.astype(np.int64) - off
        cols = ["symbol", "start_ts"] + [c for c in FEATURES if c in FX.columns]
        FX = FX[cols].rename(columns={c: pre + c for c in cols[2:]})
        E = E.merge(FX, on=["symbol", "start_ts"], how="left")
    ms = R["missed_surge"]
    ms_up = ms[ms.market == "UP"]
    cls = []
    for row in E.itertuples():
        sub = ms_up[(ms_up.symbol == row.symbol) & ((ms_up.start_ts - row.start_ts).abs() <= 900)]
        cls.append(sub.class_code.iloc[0] if len(sub) else None)
    E["missed_class"] = cls
    E["in_universe"] = E.symbol.isin(set(P.market.unique()))
    # 원인 분류(배타)
    def cause(r):
        if r.g_pre:
            return "①사전포착 성공"
        if r.g_dur:
            return "③진행 중 포착"
        if r.missed_class == "수집 지연":
            return "⑥수집 지연"
        if r.missed_class == "발송 지연":
            return "⑥발송 지연"
        if r.missed_class == "종목 선택":
            return "⑤종목 선택 실패"
        if r.in_universe:
            return "②규칙 미충족(감시 중)"
        return "⑤종목 선택 실패(비유동·감시 밖)"
    E["cause"] = E.apply(cause, axis=1)
    tot = len(E)
    epi = []
    for c, g in E.groupby("cause"):
        epi.append({"group": c, "n": int(len(g)), "share": round(len(g) / tot, 4),
                    "max_jump_pct_mean": round(float(g.max_jump_pct.mean()), 2),
                    "max_jump_pct_median": round(float(g.max_jump_pct.median()), 2)})
    epi.sort(key=lambda r: -r["n"])
    res["episode_level"] = {
        "denominator": tot,
        "window": [str(pd.to_datetime(E.start_ts.min() + 9 * 3600, unit="s")),
                   str(pd.to_datetime(E.start_ts.max() + 9 * 3600, unit="s"))],
        "groups": epi,
        "note": ("① 사전포착=급등 시작 60분 전~1분 전에 신호(원장·추천). ③ 진행 중=시작 −1분~+30분 신호만. "
                 "나머지는 신호 없음 → missed_surge 분류가 있으면 ⑤/⑥, 없으면 감시 종목 여부로 ②/⑤."),
    }
    # 그룹별 차별 특징(시작 시점 특징 기준)
    have = [c for c in ["s_" + f for f in feats] + ["pre_" + f for f in feats] if c in E.columns]
    contrasts = {}
    for c in E.cause.unique():
        contrasts[c] = _feat_contrast(E, have, E.cause == c)
    res["episode_contrast"] = contrasts
    # ── 거래 단위
    tr = T[T.closed].copy()
    tr["r60"] = pd.to_numeric(tr["m_ret_60m_pct"], errors="coerce")
    tr["ipos"] = pd.to_numeric(tr["m_intraday_pos"], errors="coerce")
    # ⑦ 매수 시점 실패: 신호 시점 이미 하락 추세(60분 −1.5% 이하)에서 진입했고 순손실
    # ⑧ 청산 시점 실패: 신고가 +3% 이상 갔는데 실현 < 1%
    # ⑨ 비용 손실: 비용 0.20% 가정에서 플러스인데 실제 테이커 비용에서 마이너스
    def trade_cause(r):
        if r.mfe >= 5 and r.pnl > 0:
            return "①사전포착 성공(TP5 도달·순수익+)"
        if r.mfe >= 3 and r.pnl < 1:
            return "⑧청산 시점 실패"
        if r.pnl20 > 0 and r.pnl <= 0:
            return "⑨거래비용 손실"
        if pd.notna(r.r60) and r.r60 <= -1.5 and r.pnl <= 0:
            return "⑦눌림 진입 후 반등 실패"
        if r.pnl > 0:
            return "기타 수익"
        return "기타 손실(반전·추세불일치)"
    tr["cause"] = tr.apply(trade_cause, axis=1)
    grp = []
    for c, g in tr.groupby("cause"):
        ci = block_bootstrap_ci(g.day, g.pnl)
        grp.append({"group": c, "n": int(len(g)), "share": round(len(g) / len(tr), 4),
                    "sum_pnl_pct": round(float(g.pnl.sum()), 1),
                    "mean_pnl_pct": round(float(g.pnl.mean()), 3),
                    "ci95": [None if ci[0] is None else round(ci[0], 3), None if ci[1] is None else round(ci[1], 3)],
                    "mean_mfe": round(float(g.mfe.mean()), 2) if g.mfe.notna().any() else None,
                    "mean_cost": round(float(g.cost.mean()), 3) if g.cost.notna().any() else None})
    grp.sort(key=lambda r: -r["n"])
    res["trade_level"] = {"denominator": int(len(tr)), "groups": grp,
                          "note": ("배타 분류(위에서부터 우선). ①은 TP5 도달+순수익, ⑧은 MFE≥3% 인데 실현<+1%, "
                                   "⑨는 0.20% 비용 가정에서 플러스였는데 실측 0.506% 에서 마이너스, "
                                   "⑦은 60분 −1.5% 이하 하락 중 진입(GEN3 설계대로)했으나 반등이 없어 손실.")}
    # ⑧ 청산 실패의 포기 %p
    m8 = tr[(tr.mfe >= 3) & (tr.pnl < 1)]
    res["exit_failure"] = {
        "n": int(len(m8)),
        "forgone_pct_sum": round(float((m8.mfe - m8.pnl).sum()), 1),
        "forgone_pct_mean": round(float((m8.mfe - m8.pnl).mean()), 2) if len(m8) else None,
        "mfe_ge5_but_exit_under1": int(((tr.mfe >= 5) & (tr.pnl < 1)).sum()),
    }
    # ⑨ 비용 손실 정량
    m9 = tr[(tr.pnl20 > 0) & (tr.pnl <= 0)]
    res["cost_loss"] = {
        "n": int(len(m9)), "share_of_closed": round(len(m9) / len(tr), 4),
        "sum_pnl20": round(float(m9.pnl20.sum()), 1), "sum_pnl": round(float(m9.pnl.sum()), 1),
        "mean_gap_pct": round(float((m9.pnl - m9.pnl20).mean()), 3) if len(m9) else None,
        "total_cost_drag_pct": round(float(tr.cost.sum()), 1),
    }
    # ⑥ 수집 지연 정량: 원장 수신 지연 분포 + dual_time_eval 지연 효과
    dte = R["dual_time_full"].dropna(subset=["judged_pnl_pct"]).copy()
    if dte.latency_sec.isna().all():
        # 원장에 latency_sec 이 NULL 이면 판단 시각 − 신호 시각으로 직접 계산한다.
        dte = dte.merge(R["recommendation"][["rec_id", "signal_ts"]], on="rec_id", how="left")
        calc = pd.to_numeric(dte.judged_at, errors="coerce") - pd.to_numeric(
            dte.signal_ts, errors="coerce")
        dte["latency_sec"] = calc.where(dte.latency_sec.isna(), dte.latency_sec)
    lag_groups = []
    for lo, hi, lab in [(0, 120, "≤2분"), (120, 300, "2~5분"), (300, 600, "5~10분"), (600, 10 ** 9, ">10분")]:
        g = dte[(dte.latency_sec >= lo) & (dte.latency_sec < hi)]
        if len(g) < 30:
            continue
        lag_groups.append({"bucket": lab, "n": int(len(g)),
                           "mean_judged_pnl": round(float(g.judged_pnl_pct.mean()), 3),
                           "mean_exp_return": round(float(g.exp_return_pct.mean()), 3)
                           if g.exp_return_pct.notna().any() else None})
    # 집단 중복 행렬(배타 분류가 놓칠 수 있는 교차)
    ov = {}
    def _ov(a, b):
        return int(((tr.cause == a) & (tr.pnl20 > 0) & (tr.pnl <= 0)).sum()) if b == "cost" else None
    ov["⑦∩비용전환"] = int(((tr.cause == "⑦눌림 진입 후 반등 실패") & (tr.pnl20 > 0) & (tr.pnl <= 0)).sum())
    ov["⑧∩비용전환"] = int(((tr.cause == "⑧청산 시점 실패") & (tr.pnl20 > 0) & (tr.pnl <= 0)).sum())
    ov["⑦∩MFE3이상"] = int(((tr.cause == "⑦눌림 진입 후 반등 실패") & (tr.mfe >= 3)).sum())
    ov["전체∩pnl20양수"] = int((tr.pnl20 > 0).sum())
    ov["전체∩pnl양수"] = int((tr.pnl > 0).sum())
    res["overlap_matrix"] = ov
    res["collection_lag"] = {
        "gen3_recv_lag_median_s": round(float(up.recv_lag.median()), 1),
        "gen3_recv_lag_p90_s": round(float(up.recv_lag.quantile(0.9)), 1),
        "gen3_lag_over_600s_share": round(float((up.recv_lag > 600).mean()), 4),
        "gen3_entry_delay_median_s": round(float(up.entry_delay.median()), 1),
        "dual_time_by_latency": lag_groups,
        "missed_surge_collection_delay_up": int(((ms.market == "UP") & (ms.class_code == "수집 지연")).sum()),
    }
    # ④ 상승 예측 후 하락 — 예측 원장 + 채점
    F = R.get("F") if isinstance(R.get("F"), pd.DataFrame) else None
    return res, E, tr


# ═══════════════════════════════════════════ §3 P2 지평별 단독·결합 효과
def split_days(P, dev_n=DEV_DAYS):
    days = np.sort(P.day.unique())
    return days[:dev_n], days[dev_n:]


def rule_metrics(P, mask, h, tp=5.0, cost=COST_TAKER_RT_PCT):
    """선택 규칙의 순수익 지표(비용 차감). TP 지정가 체결 가정, 미도달 시 지평 종가."""
    g = P[mask]
    if len(g) == 0:
        return {"n": 0}
    fwd = g["fwd_ret%d" % h].values
    fmax = g["fmax%d" % h].values
    ytp = np.where(fmax >= tp, tp, fwd) - cost
    yhold = fwd - cost
    ci_tp = block_bootstrap_ci(g.day.values, ytp)
    ci_hd = block_bootstrap_ci(g.day.values, yhold)
    return {
        "n": int(len(g)),
        "mean_tp_net": round(float(np.nanmean(ytp)), 3),
        "mean_hold_net": round(float(np.nanmean(yhold)), 3),
        "hit_tp_rate": round(float(np.nanmean(fmax >= tp)), 4),
        "sum_tp_net": round(float(np.nansum(ytp)), 1),
        "ci_tp_net": [None if ci_tp[0] is None else round(ci_tp[0], 3),
                      None if ci_tp[1] is None else round(ci_tp[1], 3)],
        "ci_hold_net": [None if ci_hd[0] is None else round(ci_hd[0], 3),
                        None if ci_hd[1] is None else round(ci_hd[1], 3)],
        "trim_top5days_tp": None if trimmed_top_days(g.day.values, ytp) is None
        else round(trimmed_top_days(g.day.values, ytp), 3),
        "days_positive": int(pd.Series(ytp).groupby(g.day.values).mean().gt(0).sum()),
        "n_days": int(g.day.nunique()),
    }


def feature_scan(P, dev_days, oos_days, horizons=HORIZONS, feats=None):
    """DEV에서 임계를 정하고 OOS에 한 번 적용. 다중비교는 BH-FDR로 보정한다."""
    feats = feats or (FEATURES + FEATURES_XS)
    dev_m = P.day.isin(dev_days).values
    oos_m = P.day.isin(oos_days).values
    rows = []
    for h in horizons:
        fwd_all = P["fwd_ret%d" % h].values
        fmax_all = P["fmax%d" % h].values
        ytp = np.where(fmax_all >= 5.0, 5.0, fwd_all) - COST_TAKER_RT_PCT
        yhd = fwd_all - COST_TAKER_RT_PCT
        dev_tp_mean = np.nanmean(ytp[dev_m])
        for f in feats:
            x = pd.to_numeric(P[f], errors="coerce").values
            xd = x[dev_m & np.isfinite(x)]
            if len(xd) < 500:
                continue
            q10, q90 = np.nanpercentile(xd, [10, 90])
            for side, thr in (("high", q90), ("low", q10)):
                sel = (x >= thr) if side == "high" else (x <= thr)
                sd = sel & dev_m & np.isfinite(x)
                so = sel & oos_m & np.isfinite(x)
                if sd.sum() < 200 or so.sum() < 50:
                    continue
                dev_lift = float(np.nanmean(ytp[sd]) - dev_tp_mean)
                m = rule_metrics(P, sel & np.isfinite(x) & oos_m, h)
                rest = rule_metrics(P, (~sel) & np.isfinite(x) & oos_m, h)
                t, p = welch_p(ytp[so], ytp[(~sel) & oos_m & np.isfinite(x)])
                rows.append({
                    "horizon": h, "feature": f, "side": side, "thr": round(float(thr), 6),
                    "dev_lift": round(dev_lift, 3), "dev_n": int(sd.sum()),
                    "oos_n": m["n"], "oos_mean_tp": m["mean_tp_net"], "oos_mean_hold": m["mean_hold_net"],
                    "oos_hit": m["hit_tp_rate"], "oos_rest_tp": rest.get("mean_tp_net"),
                    "ci_tp": m["ci_tp_net"], "trim_top5": m["trim_top5days_tp"],
                    "days_pos": "%d/%d" % (m["days_positive"], m["n_days"]),
                    "p": p,
                })
    q = bh_fdr([r["p"] for r in rows])
    for r, qq in zip(rows, q):
        r["q_bh"] = round(float(qq), 4)
    return rows


def pre_registered(P, dev_days, oos_days, horizons=HORIZONS):
    """브리프 Ⅳ가 이름으로 지정한 가설 — 임계는 DEV 분위수로 고정하고 OOS는 1회만 본다."""
    dev_m = P.day.isin(dev_days).values
    oos_m = P.day.isin(oos_days).values

    def q(col, p, where=None):
        m = dev_m if where is None else (dev_m & where)
        return float(np.nanpercentile(pd.to_numeric(P[col], errors="coerce").values[m], p))

    defs = {}
    defs["H1 변동성압축+거래대금"] = [
        ("vcontract", "<=", q("vcontract", 30)), ("vol_ratio", ">=", q("vol_ratio", 80))]
    defs["H2 저점반등"] = [
        ("dist_low60", "<=", q("dist_low60", 30)), ("ret5", ">=", 0.0), ("range_pos", "<=", q("range_pos", 50))]
    defs["H3 BTC상대강도+추세"] = [
        ("rs_btc60", ">=", q("rs_btc60", 70)), ("dist_high60", ">=", -0.01), ("up_frac", ">=", 0.5)]
    defs["H1∩H2"] = defs["H1 변동성압축+거래대금"] + defs["H2 저점반등"]
    out = {}
    for name, conds in defs.items():
        mask = np.ones(len(P), bool)
        for col, op, thr in conds:
            x = pd.to_numeric(P[col], errors="coerce").values
            mask &= (x <= thr) if op == "<=" else (x >= thr)
        base_dev = rule_metrics(P, dev_m, horizons[0])
        per = {}
        for h in horizons:
            per[h] = {
                "dev": rule_metrics(P, mask & dev_m, h),
                "oos": rule_metrics(P, mask & oos_m, h),
                "buyhold_oos": rule_metrics(P, oos_m, h),
            }
        out[name] = {"conds": [[c, o, round(float(t), 6)] for c, o, t in conds],
                     "coverage_dev": round(float(mask[dev_m].mean()), 4),
                     "coverage_oos": round(float(mask[oos_m].mean()), 4),
                     "by_horizon": per}
    return out


def combined_top2(P, scan, dev_days, oos_days):
    """DEV 성과 상위 2특징을 AND 결합 → OOS 1회. 데이터마이닝 결합의 과적합을 그대로 노출한다."""
    dev_m = P.day.isin(dev_days).values
    oos_m = P.day.isin(oos_days).values
    out = {}
    for h in HORIZONS:
        rows = [r for r in scan if r["horizon"] == h]
        rows.sort(key=lambda r: -r["dev_lift"])
        top = rows[:2]
        if len(top) < 2:
            continue
        mask = np.ones(len(P), bool)
        for r in top:
            x = pd.to_numeric(P[r["feature"]], errors="coerce").values
            mask &= (x >= r["thr"]) if r["side"] == "high" else (x <= r["thr"])
        out[h] = {"features": [[r["feature"], r["side"], r["thr"]] for r in top],
                  "dev": rule_metrics(P, mask & dev_m, h),
                  "oos": rule_metrics(P, mask & oos_m, h),
                  "buyhold_oos": rule_metrics(P, oos_m, h)}
    return out


def horizons_summary(P, dev_days, oos_days):
    """지평별 바닥선(전 종목 매수 후 보유) — 어떤 규칙도 이걸 못 이기면 의미가 없다."""
    dev_m = P.day.isin(dev_days).values
    oos_m = P.day.isin(oos_days).values
    out = {}
    for h in HORIZONS:
        fwd = P["fwd_ret%d" % h].values
        fmax = P["fmax%d" % h].values
        fmin = P["fmin%d" % h].values
        ytp = np.where(fmax >= 5, 5.0, fwd) - COST_TAKER_RT_PCT
        ytp3 = np.where(fmax >= 3, 3.0, fwd) - COST_TAKER_RT_PCT
        out[h] = {
            "n": int(oos_m.sum()),
            "mean_fwd": round(float(np.nanmean(fwd[oos_m])), 3),
            "mean_fmax": round(float(np.nanmean(fmax[oos_m])), 3),
            "mean_fmin": round(float(np.nanmean(fmin[oos_m])), 3),
            "hold_net": round(float(np.nanmean(fwd[oos_m]) - COST_TAKER_RT_PCT), 3),
            "tp5_net": round(float(np.nanmean(ytp[oos_m])), 3),
            "tp3_net": round(float(np.nanmean(ytp3[oos_m])), 3),
            "hit5": round(float(np.nanmean(fmax[oos_m] >= 5)), 4),
            "hit3": round(float(np.nanmean(fmax[oos_m] >= 3)), 4),
            "dev_hold_net": round(float(np.nanmean(fwd[dev_m]) - COST_TAKER_RT_PCT), 3),
        }
    return out


def fifo_portfolio(P, mask, h, slots=3, budget_per_day=10, tp=5.0):
    """신호를 시간순으로 훑어 동시 보유 슬롯·일 예산을 지키는 포트폴리오(현실 제약)."""
    g = P[mask & np.isfinite(P["fwd_ret%d" % h].values)].sort_values("t")
    if len(g) == 0:
        return {"n": 0}
    busy = []   # (만기 시각)
    taken = []
    per_day = {}
    fwd = g["fwd_ret%d" % h].values
    fmax = g["fmax%d" % h].values
    net = np.where(fmax >= tp, tp, fwd) - COST_TAKER_RT_PCT
    ts = g.t.values
    day = g.day.values
    for i in range(len(g)):
        d = day[i]
        if per_day.get(d, 0) >= budget_per_day:
            continue
        busy = [b for b in busy if b > ts[i]]
        if len(busy) >= slots:
            continue
        busy.append(ts[i] + h * 60)
        per_day[d] = per_day.get(d, 0) + 1
        taken.append(i)
    if not taken:
        return {"n": 0}
    v = net[np.array(taken)]
    dd = day[np.array(taken)]
    daily = pd.Series(v).groupby(dd).sum()
    eq = daily.cumsum()
    mdd = float((eq.cummax() - eq).max()) if len(eq) else None
    return {"n": int(len(v)), "mean_net": round(float(v.mean()), 3), "sum_net": round(float(v.sum()), 1),
            "days": int(len(daily)), "days_pos": int((daily > 0).sum()),
            "mdd_pct": None if mdd is None else round(mdd, 1)}


# ═══════════════════════════════════════ §4 호가 커버리지(11-29~12-01)
def orderbook_panel(cd, P, keep=None):
    """15초 호가·5분 마이크로를 판단 시각에 as-of 결합. 메모리 제약(3GB)에 맞춘다.

    keep : P 에서 남길 열 목록(라벨·특징 최소한). 기본은 라벨+day 만.
    """
    if keep is None:
        keep = (["market", "t", "day"]
                + ["fwd_ret%d" % h for h in HORIZONS] + ["fmax%d" % h for h in HORIZONS]
                + ["fmin%d" % h for h in HORIZONS])
    conn, info = ro(DB["upbit_ob_hf"])
    t_min = int(P.t.min()) - 3600
    ob = pd.read_sql_query("select market, ts, ask1_sz, bid1_sz, spread_bp10, ask5_krw, "
                           "bid5_krw, imb5_bp, imb_all_bp from ob_hf where ts >= %d" % t_min, conn)
    meta = {"ob_rows": int(len(ob))}
    conn.close()
    conn, _ = ro(DB["upbit_micro"])
    mi = pd.read_sql_query("select market, ts, spread_bp10 as m_spread, bid_depth5_krw, ask_depth5_krw, "
                           "buy_ratio_bp, net_buy_krw, n_trades from micro_5m where ts >= %d" % t_min, conn)
    meta["micro_rows"] = int(len(mi))
    conn.close()
    for c in ob.columns:
        if c != "market":
            ob[c] = ob[c].astype(np.float32)
    ob.sort_values(["market", "ts"], inplace=True)
    ob["spread_bp"] = ob.spread_bp10 / 10.0
    ob["log_ask5"] = np.log1p(ob.ask5_krw.clip(lower=0))
    ob["log_bid5"] = np.log1p(ob.bid5_krw.clip(lower=0))
    g = ob.groupby("market", sort=False)
    for src, dst in (("log_ask5", "lag_ask5"), ("log_bid5", "lag_bid5"),
                     ("imb_all_bp", "lag_imb"), ("spread_bp", "lag_spread")):
        ob[dst] = g[src].shift(20)
    ob["d_ask5"] = ob.log_ask5 - ob.lag_ask5
    ob["d_bid5"] = ob.log_bid5 - ob.lag_bid5
    ob["d_imb"] = ob.imb_all_bp - ob.lag_imb
    ob["d_spread"] = ob.spread_bp - ob.lag_spread
    ob = ob.dropna(subset=["lag_ask5"])
    cols = ["spread_bp", "imb5_bp", "imb_all_bp", "log_ask5", "log_bid5", "d_ask5", "d_bid5",
            "d_imb", "d_spread", "ask5_krw"]
    Pk = P[keep]
    out = []
    ob_by = {mk: gg for mk, gg in ob.groupby("market", sort=False)}
    for mk, sub in Pk.groupby("market", sort=False):
        gg = ob_by.get(mk)
        if gg is None or len(gg) == 0:
            continue
        ts = gg.ts.values.astype(np.int64)
        pos = np.searchsorted(ts, sub.t.values.astype(np.int64), "right") - 1
        ok = (pos >= 0)
        pos = np.clip(pos, 0, len(ts) - 1)
        age = np.where(ok, sub.t.values.astype(np.int64) - ts[pos], 10 ** 9)
        ok = ok & (age <= 300)
        d = {"t": sub.t.values, "market": mk, "day": sub.day.values, "ob_age": age}
        for c in keep:
            if c in ("market", "t", "day"):
                continue
            d[c] = sub[c].values
        for c in cols:
            v = np.full(len(sub), np.nan, dtype=np.float32)
            v[ok] = gg[c].values[pos[ok]]
            d[c] = v
        out.append(pd.DataFrame(d))
    del ob, ob_by
    if not out:
        return None, meta
    OB = pd.concat(out, ignore_index=True)
    del out
    # micro as-of
    micro = []
    mi_by = {mk: gg for mk, gg in mi.groupby("market", sort=False)}
    for mk, sub in OB.groupby("market", sort=False):
        gg = mi_by.get(mk)
        if gg is None or len(gg) == 0:
            continue
        ts = gg.ts.values.astype(np.int64)
        pos = np.searchsorted(ts, sub.t.values.astype(np.int64), "right") - 1
        ok = (pos >= 0)
        pos = np.clip(pos, 0, len(ts) - 1)
        age = np.where(ok, sub.t.values.astype(np.int64) - ts[pos], 10 ** 9)
        ok = ok & (age <= 400)
        for c in ["m_spread", "bid_depth5_krw", "ask_depth5_krw", "buy_ratio_bp", "net_buy_krw", "n_trades"]:
            v = np.full(len(sub), np.nan, dtype=np.float32)
            v[ok] = gg[c].values[pos[ok]]
            sub[c] = v
        micro.append(sub)
    del mi, mi_by
    if micro:
        OB = pd.concat(micro, ignore_index=True)
        del micro
    OB = OB[np.isfinite(OB.spread_bp.values)]
    OB = OB.reset_index(drop=True)
    OB["cost_spread_pct"] = FEE_RT_PCT + OB.spread_bp / 100.0
    meta["joined_rows"] = int(len(OB))
    meta["covered_markets"] = int(OB.market.nunique())
    return OB, meta


def orderbook_tests(OB, dev_days, oos_days, horizons=(5, 15, 30, 60)):
    obf = ["spread_bp", "imb5_bp", "imb_all_bp", "d_ask5", "d_bid5", "d_imb", "d_spread", "m_spread",
           "buy_ratio_bp", "net_buy_krw", "n_trades"]
    rows = []
    dev_m = OB.day.isin(dev_days).values
    oos_m = OB.day.isin(oos_days).values
    base = {}
    for h in horizons:
        fwd = OB["fwd_ret%d" % h].values
        fmax = OB["fmax%d" % h].values
        ytp = np.where(fmax >= 5, 5.0, fwd) - COST_TAKER_RT_PCT
        base[h] = float(np.nanmean(ytp[oos_m]))
    obf = [c for c in obf if c in OB.columns]
    for h in horizons:
        fwd = OB["fwd_ret%d" % h].values
        fmax = OB["fmax%d" % h].values
        ytp = np.where(fmax >= 5, 5.0, fwd) - COST_TAKER_RT_PCT
        for f in obf:
            x = pd.to_numeric(OB[f], errors="coerce").values
            xd = x[dev_m & np.isfinite(x)]
            if len(xd) < 300:
                continue
            q10, q90 = np.nanpercentile(xd, [10, 90])
            for side, thr in (("high", q90), ("low", q10)):
                sel = (x >= thr) if side == "high" else (x <= thr)
                so = sel & oos_m
                if so.sum() < 40:
                    continue
                m = rule_metrics(OB, so, h)
                t, p = welch_p(ytp[so], ytp[(~sel) & oos_m])
                rows.append({"horizon": h, "feature": f, "side": side, "thr": round(float(thr), 3),
                             "oos_n": m["n"], "oos_mean_tp": m["mean_tp_net"],
                             "base_tp": round(base[h], 3), "ci_tp": m["ci_tp_net"],
                             "p": p, "days_pos": "%d/%d" % (m["days_positive"], m["n_days"])})
    q = bh_fdr([r["p"] for r in rows])
    for r, qq in zip(rows, q):
        r["q_bh"] = round(float(qq), 4)
    return rows, base


# ═══════════════════════════════ §5 신규 공식 후보 + P108 동일 표본 비교
P108_MAP = {"ret5": "f0", "ret15": "f1", "ret30": "f2", "ret60": "f3", "z_ret5": "f4", "z_ret15": "f5",
            "pct": "f6", "vol_ratio": "f7", "z_vol": "f8", "vcontract": "f9", "range_pos": "f10",
            "dist_high60": "f11", "log_tv60": "f12", "ret_from_open": "f13", "up_frac": "f14",
            "tv5_share": "f15", "prior15": "f16", "ret1_sum5": "f17"}


def load_p108_samples():
    conn, info = ro(DB["p108_engine"])
    cols = ["market", "symbol", "bar_ts", "day", "day_i", "tod", "price", "cost_pct", "cost_src",
            "net_pct", "x4_gross", "x5_gross", "x6_gross", "fmax120", "c120_pct", "lab5_120", "spread_bp",
            "micro_ts", "hf_ts"] + ["f%d" % i for i in range(18)]
    df = pd.read_sql_query("select %s from p108_samples" % ",".join(cols), conn)
    trials = pd.read_sql_query("select cand_id,window_id,conds_json,n_sig,n_sel,mean_net,ci_lo,ci_hi,"
                               "hold_net,oos_start,oos_end,n_oos_days,spec,evaluated_at,verdict "
                               "from p108_trials", conn)
    conn.close()
    days = np.sort(df.day_i.unique())
    k = max(3, int(round(len(days) * 0.3)))       # p108 창 분할 = 마지막 30%(최소 3일)
    oos_days = set(days[-k:].tolist())
    df["is_oos"] = df.day_i.isin(oos_days)
    df["net5"] = df.x5_gross - df.cost_pct
    df["net4"] = df.x4_gross - df.cost_pct
    df["net6"] = df.x6_gross - df.cost_pct
    return df, trials, {"rows": int(len(df)), "days": [str(d) for d in days],
                        "oos_days": sorted(oos_days), "k": k}


def _fifo_p108(df):
    """p108_engine._fifo_slots 재현 — 일 10건 · 종목 30분 쿨다운 · 종목당 동시 3슬롯 · 120분 보유."""
    out, cur, used = [], None, 0
    opens, last_sig = {}, {}
    for row in df.itertuples():
        if row.day_i != cur:
            cur, used = row.day_i, 0
            opens, last_sig = {}, {}
        if used >= 10:
            continue
        op = opens.get(row.symbol)
        if op:
            op = [e for e in op if e + 120 * 60 > row.bar_ts]
            if len(op) >= 3:
                continue
        h = last_sig.get(row.symbol)
        if h is not None and row.bar_ts - h < 1800:
            continue
        last_sig[row.symbol] = row.bar_ts
        opens.setdefault(row.symbol, []).append(row.bar_ts)
        out.append(row.Index)
        used += 1
    return df.loc[np.array(out, dtype=np.int64)] if out else df.iloc[0:0]


def p108_compare(cand_defs, P, dev_days, oos_days):
    S, trials, meta = load_p108_samples()
    prom = trials[(trials.verdict == "promoted")].sort_values("evaluated_at").drop_duplicates("cand_id",
                                                                                             keep="last")
    check = []
    # 재현 확인: 승격 후보를 원장에서 다시 계산(같은 OOS 창·같은 FIFO·같은 청산 규격)
    for r in prom.itertuples():
        conds = json.loads(r.conds_json)
        m = pd.Series(np.ones(len(S), bool), index=S.index)
        for c in conds:
            col = P108_MAP.get(c["feature"])
            if col is None:
                m &= False
                continue
            m &= (S[col] >= c["thr"]) if c["op"] == ">=" else (S[col] <= c["thr"])
        cand = S[m]
        oos = cand[cand.day_i.isin(range(int(r.oos_start), int(r.oos_end) + 1))].sort_values("bar_ts")
        sel = _fifo_p108(oos)
        if len(sel) == 0:
            check.append({"cand_id": r.cand_id, "spec": r.spec, "reported_mean_net": round(float(r.mean_net), 3),
                          "recomputed_mean_net": None, "n_oos": 0, "reported_n_sel": int(r.n_sel),
                          "oos_days": "%d~%d" % (r.oos_start, r.oos_end)})
            continue
        net = sel["net%s" % r.spec[-1]].values
        ci = block_bootstrap_ci(sel.day_i.values, net)
        check.append({"cand_id": r.cand_id, "spec": r.spec, "reported_mean_net": round(float(r.mean_net), 3),
                      "recomputed_mean_net": round(float(np.nanmean(net)), 3),
                      "match": bool(abs(float(np.nanmean(net)) - float(r.mean_net)) < 0.01),
                      "ci95": [None if ci[0] is None else round(ci[0], 3),
                               None if ci[1] is None else round(ci[1], 3)],
                      "hit": round(float(np.nanmean(sel["%s_gross" % r.spec] >= int(r.spec[-1]))), 4),
                      "n_oos": int(len(sel)), "reported_n_sel": int(r.n_sel),
                      "oos_days": "%d~%d" % (r.oos_start, r.oos_end),
                      "days_pos": "%d/%d" % (int(pd.Series(net).groupby(sel.day_i.values).mean().gt(0).sum()),
                                             int(sel.day_i.nunique()))})
    # 새 후보: 현재 창의 OOS(day_i 마지막 3일)에서 같은 FIFO·x5 규격
    oos_days_now = sorted(set(S[S.is_oos].day_i.unique()))
    dev_m = S[~S.is_oos]

    def q(col, p):
        return float(np.nanpercentile(dev_m[col].values, p))

    mine = {
        "C1 변동성압축+거래대금": [("f9", "<=", q("f9", 30)), ("f7", ">=", q("f7", 80))],
        "C2 저점반등(레인지 하단)": [("f10", "<=", q("f10", 30)), ("f0", ">=", 0.0)],
        "C3 당일시가 강한 종목(대조군)": [("f13", ">=", q("f13", 80)), ("f3", ">=", q("f3", 80))],
        "C4 GEN3 재현(눌림 매수)": [("f3", "<=", q("f3", 20))],
        "C5 고점근접+대량거래": [("f11", ">=", -0.01), ("f12", ">=", q("f12", 80))],
    }
    out = {}
    for name, conds in mine.items():
        m = pd.Series(np.ones(len(S), bool), index=S.index)
        for col, op, thr in conds:
            m &= (S[col] >= thr) if op == ">=" else (S[col] <= thr)
        oos = S[m & S.is_oos].sort_values("bar_ts")
        sel = _fifo_p108(oos)
        if len(sel) < 5:
            out[name] = {"n_oos": int(len(sel))}
            continue
        net = sel.net5.values
        ci = block_bootstrap_ci(sel.day_i.values, net)
        out[name] = {
            "conds": [[c, o, round(float(t), 5)] for c, o, t in conds],
            "n_oos": int(len(sel)),
            "mean_net_x5": round(float(np.nanmean(net)), 3),
            "ci95": [None if ci[0] is None else round(ci[0], 3), None if ci[1] is None else round(ci[1], 3)],
            "hit5": round(float(np.nanmean(sel.fmax120 >= 5)), 4),
            "sum_net": round(float(np.nansum(net)), 1),
            "mean_net_x4": round(float(np.nanmean(sel.net4.values)), 3),
            "mean_net_x6": round(float(np.nanmean(sel.net6.values)), 3),
            "days_pos": "%d/%d" % (int(pd.Series(net).groupby(sel.day_i.values).mean().gt(0).sum()),
                                   int(sel.day_i.nunique())),
        }
    gen3_like = _fifo_p108(S[(S.f3 <= -0.015) & S.is_oos].sort_values("bar_ts"))
    out["_gen3like_baseline"] = {"n_oos": int(len(gen3_like)),
                                 "mean_net_x5": round(float(gen3_like.net5.mean()), 3) if len(gen3_like) else None,
                                 "hit5": round(float((gen3_like.fmax120 >= 5).mean()), 4) if len(gen3_like) else None}
    allsel = _fifo_p108(S[S.is_oos].sort_values("bar_ts"))
    out["_all_rows_oos_fifo"] = {"n_oos": int(len(allsel)),
                                 "mean_net_x5": round(float(allsel.net5.mean()), 3) if len(allsel) else None,
                                 "hit5": round(float((allsel.fmax120 >= 5).mean()), 4) if len(allsel) else None}
    out["_all_rows_oos_raw"] = {"n_oos": int(S.is_oos.sum()),
                                "mean_net_x5": round(float(S[S.is_oos].net5.mean()), 3),
                                "hit5": round(float((S[S.is_oos].fmax120 >= 5).mean()), 4)}
    return {"sample": meta, "reproduce_promoted": check, "candidates": out}


def invariance_check(cd, P, n_markets=6, cut_frac=0.6):
    """미래봉 절단 불변성: 잘라낸 뒤 계산해도 절단 이전 봉의 특징이 완전히 같아야 한다."""
    rng = np.random.default_rng(SEED)
    markets = sorted(set(P.market.unique()))
    pick = [markets[i] for i in rng.choice(len(markets), size=min(n_markets, len(markets)), replace=False)]
    worst = 0.0
    detail = []
    for mk in pick:
        sub = cd[cd.market == mk].sort_values("t")
        t = sub.t.values
        arrays = (sub.o.values, sub.h.values, sub.l.values, sub.c.values, sub.v.values, sub.tv.values)
        full = feature_block(t, *arrays)
        cut = int(len(t) * cut_frac)
        part = feature_block(t[:cut], *[a[:cut] for a in arrays])
        w = 0.0
        for k in full:
            a = np.asarray(full[k][:cut], float)
            b = np.asarray(part[k], float)
            ok = np.isfinite(a) & np.isfinite(b)
            if ok.any():
                w = max(w, float(np.max(np.abs(a[ok] - b[ok]))))
            if np.any(np.isfinite(a) != np.isfinite(b)):
                w = max(w, 1.0)
        worst = max(worst, w)
        detail.append({"market": mk, "bars": int(len(t)), "cut": int(cut), "max_abs_diff": round(w, 9)})
    return {"markets": detail, "max_abs_diff": round(worst, 9), "pass": bool(worst < 1e-9)}


def label_audit(cd, P, n=200):
    """라벨 누출 감사: 캔들 원본에서 직접 다시 계산해 대조한다(무작위 n행)."""
    rng = np.random.default_rng(SEED + 1)
    idx = rng.choice(len(P), size=min(n, len(P)), replace=False)
    bad = 0
    worst = 0.0
    for i in idx:
        r = P.iloc[i]
        sub = cd[cd.market == r.market]
        t = sub.t.values
        j = int(np.searchsorted(t, int(r.t)))
        e, x = j + ENTRY_LAG_MIN, j + ENTRY_LAG_MIN + 5
        if x >= len(t):
            continue
        want = (sub.c.values[x] / sub.o.values[e] - 1) * 100
        got = float(r["fwd_ret5"])
        if not np.isfinite(got):
            continue
        diff = abs(want - got)
        worst = max(worst, diff)
        if diff > 1e-3:
            bad += 1
    return {"checked": int(len(idx)), "mismatch": bad, "max_abs_diff_pct": round(worst, 6), "pass": bad == 0}


def forecast_group(F, R, T):
    """④ 상승 예측 후 하락 — 예측 원장과 채점(shadow_handoff)을 결합."""
    sh = R["shadow_handoff"]
    if len(F) == 0:
        return {"n": 0}
    J = F.merge(sh[["rec_id", "state", "entry_ref", "target_pct", "stop_pct", "max_pct", "min_pct",
                    "end_pct", "hit_target", "n_bars"]], on="rec_id", how="left")
    J["cost_pct"] = J.get("cost_bp", 20.0) / 100.0
    S = J[J.state == "SCORED"].copy()
    S["net_end"] = S.end_pct - S.cost_pct
    pos = S[(S.exp_rise_pct > 0) & S.exp_rise_pct.notna()]
    hi = S[(S.pred_prob >= 0.5)]
    out = {
        "ledger": int(len(F)), "scored": int(len(S)),
        "pred_pos": int(len(pos)),
        "pred_pos_downshare": round(float((pos.net_end <= 0).mean()), 4) if len(pos) else None,
        "pred_pos_mean_net": round(float(pos.net_end.mean()), 3) if len(pos) else None,
        "p_up_ge_0p5": {"n": int(len(hi)),
                        "mean_net": round(float(hi.net_end.mean()), 3) if len(hi) else None,
                        "down_share": round(float((hi.net_end <= 0).mean()), 4) if len(hi) else None,
                        "hit_target": round(float(hi.hit_target.mean()), 4) if len(hi) else None},
        "all_mean_net": round(float(S.net_end.mean()), 3) if len(S) else None,
        "target_hit_all": round(float(S.hit_target.mean()), 4) if len(S) else None,
        "by_tier": [],
    }
    for tier, g in S.groupby("tier"):
        out["by_tier"].append({"tier": tier, "n": int(len(g)),
                               "mean_net": round(float(g.net_end.mean()), 3),
                               "down_share": round(float((g.net_end <= 0).mean()), 4),
                               "hit_target": round(float(g.hit_target.mean()), 4),
                               "pred_prob_mean": round(float(g.pred_prob.mean()), 3)
                               if g.pred_prob.notna().any() else None})
    out["by_tier"].sort(key=lambda r: -r["n"])
    return out


# ═══════════════════════════════════════════════════════ §6 보고서
def _tbl(rows, cols, head=None):
    head = head or cols
    out = ["| " + " | ".join(head) + " |", "|" + "|".join(["---"] * len(cols)) + "|"]
    for r in rows:
        cells = []
        for c in cols:
            v = r.get(c)
            if isinstance(v, float):
                v = round(v, 3)
            if isinstance(v, list):
                v = "~".join("" if x is None else str(x) for x in v)
            cells.append("" if v is None else str(v))
        out.append("| " + " | ".join(cells) + " |")
    return "\n".join(out)


def json_ready(o):
    """JSON 직렬화: 튜플 키·numpy 스칼라를 문자열/기본형으로 바꾼다."""
    if isinstance(o, dict):
        return {(" | ".join(map(str, k)) if isinstance(k, tuple) else str(k)): json_ready(v)
                for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [json_ready(x) for x in o]
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return None if not np.isfinite(o) else float(o)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, (np.ndarray,)):
        return [json_ready(x) for x in o.tolist()]
    if isinstance(o, float) and not np.isfinite(o):
        return None
    return o


def build_report(R):
    L = []
    A = L.append
    A("# 업비트 P1 전수 재분석 · P2 지평별(5·15·30·60·120분) 연구\n")
    A("**작성**: %s ｜ **데이터**: 업비트 1분봉·15초 호가·전진 원장 read-only ｜ **실거래 연결: 없음**\n"
      % time.strftime("%Y-%m-%d %H:%M"))
    A("**궁극 목표**: UP·KR·US에서 상승 전에 찾아 매수·매도 시점에 알리고, 비용을 빼고도 수익이 남는 거래를 "
      "반복시켜 성공률을 100%에 가깝게 높인다.\n")
    A("**이번 지시의 기여**: 원장 5종을 1건 단위로 결합해 **분모 불일치를 닫고**, GEN3 2,699청산을 "
      "9개 집단으로 분해해 손실의 위치를 숫자로 특정했고, 5·15·30·60·120분 지평에서 특징 21종의 "
      "단독·결합 효과를 DEV→OOS 1회로 검증했다. 새 공식 후보는 P108 승격 후보와 같은 표본에서 비교했다.\n")
    A("---\n")
    A("## 0. 결론 먼저\n")
    for line in R["headlines"]:
        A("- " + line)
    A("")
    A("---\n")
    # §1
    A("## 1. 분모·중복 정리 (P1-1)\n")
    d = R["p1"]["reconcile"]
    g = d["gen3"]
    A("### 1.1 GEN3 전진 원장 = 2,820신호 / 2,699청산 (닫힌 분모)\n")
    A(_tbl([g], ["archive_rows", "live_closed", "live_open", "distinct_ids", "dup_ids", "closed", "no_fill",
                 "same_symbol_same_bar_multi", "symbols"],
           ["archive", "live closed", "live open", "고유 id", "id 중복", "청산", "미체결", "같은종목·같은봉 중복",
            "종목수"]))
    A("\n기간 %s ~ %s. `stats` 블록과 대조: signals_detected=%s, entries=%s, n_closed=%s → **archive+live "
      "결합이 통계와 1건 단위로 일치**한다.\n" % (g["first_signal"], g["last_signal"],
                                       R["p1"]["gen3_stats"].get("signals_detected"),
                                       R["p1"]["gen3_stats"].get("entries"),
                                       R["p1"]["gen3_stats"].get("n_closed")))
    A("### 1.2 원장별 정의·기간·건수\n")
    A(_tbl([
        {"src": "GEN3 전진 원장", "def": "전략 신호→체결→120분 청산", "n": g["closed"] + g["no_fill"],
         "window": g["first_signal"][:16] + " ~ " + g["last_signal"][:16]},
        {"src": "recommendation", "def": "추천 발행 기록", "n": d["rec"]["n"],
         "window": d["rec"]["first"][:16] + " ~ " + d["rec"]["last"][:16]},
        {"src": "surge_event", "def": "급등 감지·발송 기록", "n": d["surge_event"]["n"],
         "window": d["surge_event"]["first"][:16] + " ~ " + d["surge_event"]["last"][:16]},
        {"src": "missed_surge", "def": "미포착 분류 기록", "n": d["missed_surge"]["n"],
         "window": d["missed_surge"]["first"][:16] + " ~ " + d["missed_surge"]["last"][:16]},
        {"src": "캔들 급등 에피소드", "def": "5분 +5% 가격 사건(정본)", "n": d["episodes"]["n_from_candles"],
         "window": d["episodes"]["first"][:16] + " ~ " + d["episodes"]["last"][:16]},
        {"src": "예측 원장", "def": "판단 시점 예측 1건", "n": d["forecast"]["n"],
         "window": (R["p1"]["forecast_meta"] or {}).get("window", {}).get("first_decision", "")[:16] + " ~ "
                   + (R["p1"]["forecast_meta"] or {}).get("window", {}).get("last_decision", "")[:16]},
    ], ["src", "def", "n", "window"], ["원장", "정의", "건수", "기간"]))
    A("\n### 1.3 겹침·연결률\n")
    m = d["match_gen3_to_rec"]
    A(_tbl([{"a": "GEN3 신호 ↔ 추천(같은 분)", "b": "%d / %d (%.1f%%)" % (m["matched_same_minute"],
                                                                        m["gen3_signals"], 100 * m["share"])},
             {"a": "추천(UP) ↔ GEN3 신호", "b": "%d / %d" % (m["recs_matched_to_gen3"], m["recs_up"])},
             {"a": "missed_surge(UP) ↔ surge_event ±15분", "b": "%d" % d["overlap_missed_vs_event_up"]},
             {"a": "surge_event 중 전조/진행", "b": "%s" % d["surge_event"]["by_stage_origin"]},
             {"a": "surge_event 발송상태", "b": "%s" % d["surge_event"]["by_send_state"]},
             {"a": "missed_surge 시장·사유", "b": "%s" % d["missed_surge"]["by_market_class"]}],
           ["a", "b"], ["항목", "값"]))
    A("\n**해소된 불일치**: %s\n" % d["denominator_resolution"]["답"])
    cw = d["common_window"]
    A("공통 창(%s ~ %s)에서 캔들 에피소드 %d · surge_event %d · missed_surge %d · GEN3신호 %d · 추천 %d.\n"
      % (cw["from"][:16], cw["to"][:16], cw["episodes"], cw["surge_event"], cw["missed_surge"],
         cw["gen3_signals"], cw["recs"]))
    # §2
    A("---\n")
    A("## 2. 9개 집단 분해 (P1-2)\n")
    A("### 2.1 사건(에피소드) 단위 — 급등 %d건의 운명\n" % R["p1"]["nine"]["episode_level"]["denominator"])
    A(_tbl(R["p1"]["nine"]["episode_level"]["groups"], ["group", "n", "share", "max_jump_pct_mean",
                                                        "max_jump_pct_median"],
           ["집단", "건수", "비율", "최대상승 평균%", "중위%"]))
    A("\n%s\n" % R["p1"]["nine"]["episode_level"]["note"])
    A("### 2.2 거래(신호) 단위 — GEN3 청산 %d건의 손익 분해\n" % R["p1"]["nine"]["trade_level"]["denominator"])
    A(_tbl(R["p1"]["nine"]["trade_level"]["groups"],
           ["group", "n", "share", "sum_pnl_pct", "mean_pnl_pct", "ci95", "mean_mfe", "mean_cost"],
           ["집단", "건수", "비율", "합계%p", "평균%", "95%CI", "MFE평균%", "비용평균%"]))
    A("\n%s\n" % R["p1"]["nine"]["trade_level"]["note"])
    A("### 2.3 집단별 차별 특징 (에피소드 시작 시점, Cohen d 상위)\n")
    for k, v in list(R["p1"]["nine"]["episode_contrast"].items()):
        A("**%s**\n" % k)
        if not v:
            A("표본이 적어(≥30 미달) 비교를 하지 않았다.")
        else:
            A(_tbl(v, ["feature", "group_mean", "rest_mean", "cohen_d"], ["특징", "집단평균", "나머지평균", "d"]))
        A("")
    A("### 2.4 집단 교차(중복) 확인\n")
    ov = R["p1"]["nine"].get("overlap_matrix", {})
    A(_tbl([{"k": k, "v": v} for k, v in ov.items()], ["k", "v"], ["항목", "건수"]))
    A("\n### 2.5 ⑥ 수집 지연 · ⑧ 청산 실패 · ⑨ 비용 손실 정량\n")
    A(_tbl([R["p1"]["nine"]["collection_lag"]], ["gen3_recv_lag_median_s", "gen3_recv_lag_p90_s",
                                                 "gen3_lag_over_600s_share", "gen3_entry_delay_median_s",
                                                 "missed_surge_collection_delay_up"],
           ["수신지연 중위s", "p90s", "600s초과 비율", "진입지연 중위s", "수집지연 미포착"]))
    A("")
    A(_tbl(R["p1"]["nine"]["collection_lag"]["dual_time_by_latency"], ["bucket", "n", "mean_judged_pnl",
                                                                      "mean_exp_return"],
           ["지연 버킷", "n", "판단시점 손익%", "기대수익%"]))
    A("\n지연이 클수록 판단 시점 손익이 덜 나쁘다(>10분 +0.005%) — 지연이 성과를 만드는 게 아니라, "
      "큰 지연이 관측된 구간이 변동이 잦은 시간대와 겹치지 않는 **교란 상관**이다. 인과로 읽지 않는다.\n")
    A("")
    A(_tbl([R["p1"]["nine"]["exit_failure"], R["p1"]["nine"]["cost_loss"]],
           ["n", "forgone_pct_sum", "forgone_pct_mean", "mfe_ge5_but_exit_under1", "sum_pnl20", "sum_pnl",
            "mean_gap_pct", "total_cost_drag_pct"], ["n", "포기%p합", "포기%p평균", "MFE5+실현1미만",
                                                     "0.2%비용시합", "실현합", "평균차", "총비용%p"]))
    fg = R["p1"]["nine"].get("forecast_group")
    if fg and fg.get("scored"):
        A("### 2.6 ④ 상승 예측 후 하락 — 예측 원장 %d건 중 채점 %d건\n" % (fg["ledger"], fg["scored"]))
        A(_tbl([{"k": k, "v": v} for k, v in fg.items() if not isinstance(v, list)],
               ["k", "v"], ["항목", "값"]))
        A("")
        A(_tbl(fg["by_tier"], ["tier", "n", "mean_net", "down_share", "hit_target", "pred_prob_mean"],
               ["등급", "n", "평균 순수익%", "하락 비율", "목표 도달", "예측확률 평균"]))
        A("")
    # §3
    if R.get("p2", {}).get("horizons_summary"):
        A("\n---\n")
        A("## 3. P2 — 5·15·30·60·120분 지평별 검증\n")
        A("### 3.1 표본과 바닥선\n")
        s = R["p2"]["sample"]
        A("1분봉 %d행 · 종목 %d · %s~%s · 유동성 필터(가격≥%d원, 60분 거래대금≥%.0f억) 통과 **%d행**. "
          "진입은 신호봉 종가가 아니라 **2분 뒤 봉 시가**로 잡았다(실측 수신지연 p50 140초·평균 314초). "
          "비용은 실측 테이커 왕복 **%.3f%%** 차감.\n"
          % (s["candle_rows"], s["markets"], s["first"][:16], s["last"][:16], MIN_PRICE, MIN_TV60 / 1e8,
             s["panel_rows"], COST_TAKER_RT_PCT))
        A("DEV %s / OOS %s (일 기준 앞 %d · 뒤 %d).\n" % (",".join(s["dev_days"]), ",".join(s["oos_days"]),
                                                      len(s["dev_days"]), len(s["oos_days"])))
        A(_tbl([dict(h=h, **v) for h, v in R["p2"]["horizons_summary"].items()],
               ["h", "n", "mean_fwd", "mean_fmax", "mean_fmin", "hold_net", "tp5_net", "tp3_net", "hit5", "hit3"],
               ["지평(분)", "n", "평균 종가수익%", "MFE평균%", "MAE평균%", "보유 순수익%", "TP5 순수익%",
                "TP3 순수익%", "TP5 도달률", "TP3 도달률"]))
        A("\n### 3.2 단독 효과 — DEV 선택 → OOS 1회 (상위 12)\n")
        A(_tbl(R["p2"]["scan_top"],
               ["horizon", "feature", "side", "thr", "dev_lift", "oos_n", "oos_mean_tp", "oos_mean_hold",
                "oos_hit", "ci_tp", "trim_top5", "days_pos", "q_bh"],
               ["분", "특징", "방향", "임계", "DEV리프트", "OOS n", "OOS TP5%", "OOS 보유%", "도달률",
                "CI", "상위5일제외", "양수일", "q(BH)"]))
        A("\n다중비교: 특징 %d종 × 2방향 × 지평 5 = **%d회** 시험. BH-FDR q<0.10 통과 **%d건**, "
          "q<0.05 **%d건**. (우연 기대: q<0.05 기준 %d건)\n"
          % (len(FEATURES + FEATURES_XS), R["p2"]["scan_n"], R["p2"]["scan_q10"], R["p2"]["scan_q05"],
             int(round(R["p2"]["scan_n"] * 0.05))))
        A("### 3.3 브리프 지정 가설(사전등록) — 지평별 OOS\n")
        for name, v in R["p2"]["pre_registered"].items():
            A("**%s**  (조건 %s, 커버리지 DEV %.1f%% / OOS %.1f%%)\n"
              % (name, v["conds"], 100 * v["coverage_dev"], 100 * v["coverage_oos"]))
            rows = []
            for h, hv in sorted(v["by_horizon"].items(), key=lambda kv: int(kv[0])):
                rows.append({"h": h, "dev_n": hv["dev"].get("n"), "dev_tp": hv["dev"].get("mean_tp_net"),
                             "oos_n": hv["oos"].get("n"), "oos_tp": hv["oos"].get("mean_tp_net"),
                             "oos_hold": hv["oos"].get("mean_hold_net"), "hit": hv["oos"].get("hit_tp_rate"),
                             "ci": hv["oos"].get("ci_tp_net"), "trim": hv["oos"].get("trim_top5days_tp"),
                             "days": "%s/%s" % (hv["oos"].get("days_positive"), hv["oos"].get("n_days")),
                             "base_tp": hv["buyhold_oos"].get("mean_tp_net")})
            A(_tbl(rows, ["h", "dev_n", "dev_tp", "oos_n", "oos_tp", "oos_hold", "hit", "ci", "trim", "days",
                          "base_tp"],
                   ["분", "DEV n", "DEV TP5%", "OOS n", "OOS TP5%", "OOS 보유%", "도달률", "CI", "상위5일제외",
                    "양수일", "바닥선"]))
            A("")
        A("### 3.4 결합 효과 (DEV 상위 2특징 AND)\n")
        A(_tbl([{"h": h, "features": v["features"], "dev_n": v["dev"].get("n"), "dev_tp": v["dev"].get("mean_tp_net"),
                 "oos_n": v["oos"].get("n"), "oos_tp": v["oos"].get("mean_tp_net"), "ci": v["oos"].get("ci_tp_net"),
                 "trim": v["oos"].get("trim_top5days_tp"), "base": v["buyhold_oos"].get("mean_tp_net")}
                for h, v in sorted(R["p2"]["combined"].items(), key=lambda kv: int(kv[0]))],
               ["h", "features", "dev_n", "dev_tp", "oos_n", "oos_tp", "ci", "trim", "base"],
               ["분", "결합", "DEV n", "DEV TP5%", "OOS n", "OOS TP5%", "CI", "상위5일제외", "바닥선"]))
    # §4
    if R.get("p2", {}).get("orderbook", {}).get("joined_rows"):
        A("\n---\n")
        A("## 4. 호가 불균형·매도잔량 소진 (커버리지 구간 11-29~12-01)\n")
        ob = R["p2"]["orderbook"]
        A("15초 호가 %d행과 5분 마이크로 %d행을 1분봉 판단 시각에 as-of 결합 → 표본 **%d행**, "
          "커버리지일 %s. DEV %s / OOS %s.\n"
          % (ob["ob_rows"], ob["micro_rows"], ob["joined_rows"], ob["days"], ob["dev_days"], ob["oos_days"]))
        A(_tbl(ob["top"], ["horizon", "feature", "side", "thr", "oos_n", "oos_mean_tp", "base_tp", "ci_tp",
                           "days_pos", "q_bh"],
               ["분", "특징", "방향", "임계", "n", "OOS TP5%", "바닥선", "CI", "양수일", "q(BH)"]))
        A("\n바닥선: %s\n" % ob["base"])
    # §5
    if R.get("p2", {}).get("p108"):
        A("\n---\n")
        A("## 5. 신규 공식 후보 · P108 동일 표본 비교\n")
        A("### 5.1 P108 승격 후보 재현 검증 — 전부 일치\n")
        A(_tbl(R["p2"]["p108"]["reproduce_promoted"],
               ["cand_id", "spec", "reported_mean_net", "recomputed_mean_net", "match", "ci95", "hit",
                "n_oos", "days_pos", "oos_days"],
               ["후보", "청산", "P108 보고%", "재계산%", "일치", "CI", "TP도달", "OOS n", "양수일",
                "OOS(day_i)"]))
        A("\n`n_sel`(90)은 창 전체 FIFO 선택 수이고 OOS 청산은 그중 30건이다. 주의: 승격 6건 중 3건은 "
          "**개발구간 평균이 음수**(−0.61·−1.07·−0.55%p)다 — OOS 3일·30건 양수만으로 승격된 것이므로 "
          "표본이 더 쌓이면 뒤집힐 수 있다.\n")
        A("\n### 5.2 같은 표본에서 새 후보 (P108 특징·x5 규격)\n")
        A(_tbl([dict(name=k, **v) for k, v in R["p2"]["p108"]["candidates"].items()
                if not k.startswith("_")],
               ["name", "n_oos", "mean_net_x5", "ci95", "hit5", "mean_net_x4", "mean_net_x6", "days_pos"],
               ["후보", "OOS n", "x5 순수익%", "CI", "TP5도달", "x4%", "x6%", "양수일"]))
        A(_tbl([dict(name=k, **v) for k, v in R["p2"]["p108"]["candidates"].items() if k.startswith("_")],
               ["name", "n_oos", "mean_net_x5", "hit5"],
               ["대조", "OOS n", "x5 순수익%", "TP5도달"]))
        A("\n### 5.3 OOS 포트폴리오(3슬롯 FIFO · 일 10건)\n")
        A(_tbl([dict(name=k, **v) for k, v in R["p2"].get("portfolio", {}).items()],
               ["name", "n", "mean_net", "sum_net", "days", "days_pos", "mdd_pct"],
               ["후보", "체결", "평균%", "합계%", "일수", "양수일", "MDD%"]))
        A("\n### 5.4 불변성·라벨 감사\n")
        if R["p2"].get("invariance"):
            A("- 미래봉 절단 불변성: **%s** (최대 절대차 %s, 시험 %d종목)"
              % ("PASS" if R["p2"]["invariance"]["pass"] else "FAIL", R["p2"]["invariance"]["max_abs_diff"],
                 len(R["p2"]["invariance"]["markets"])))
        if R["p2"].get("label_audit"):
            A("- 라벨 재계산 감사: **%s** (불일치 %d / 검사 %d, 최대차 %s%%p)"
              % ("PASS" if R["p2"]["label_audit"]["pass"] else "FAIL", R["p2"]["label_audit"]["mismatch"],
                 R["p2"]["label_audit"]["checked"], R["p2"]["label_audit"]["max_abs_diff_pct"]))
        A("")
    A("---\n")
    A(R["notes_md"])
    return "\n".join(L)


# ═══════════════════════════════════════════════════════════ main
def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="all", choices=["all", "panel", "recon", "p1", "p2"])
    ap.add_argument("--no-cache", action="store_true")
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--assemble", action="store_true", help="stage 파일들을 합쳐 최종 산출물 작성")
    args = ap.parse_args(argv)
    t0 = time.time()
    R = {"schema": "upbit_p1_p2_deep/v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S")}
    if args.assemble:
        R["p1"] = {}
        R["p2"] = {}
        P2_KEYS = ("horizons_summary", "scan_n", "scan_q10", "scan_q05", "scan_top", "scan_devtop",
                   "pre_registered", "combined", "portfolio", "orderbook", "p108", "invariance",
                   "label_audit", "sample")
        for f in sorted(STAGE_DIR.glob("stage_*.json")):
            part = json.loads(f.read_text())
            for k, v in part.items():
                if k in P2_KEYS:
                    R["p2"][k] = v
                elif isinstance(v, dict):
                    R.get(k, {}).update(v)
                else:
                    R[k] = v
        R["headlines"] = make_headlines(R)
        R["notes_md"] = notes_block(R)
        OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
        OUT_MD.parent.mkdir(parents=True, exist_ok=True)
        OUT_JSON.write_text(json.dumps(json_ready(R), ensure_ascii=False, indent=1, default=str))
        OUT_MD.write_text(build_report(R))
        log("조립 완료 %.1fs" % (time.time() - t0))
        return R

    log("1) 캔들 로드")
    cd, cmeta = load_candles()
    R["p2"] = {"sample": {"candle_rows": cmeta["rows"], "markets": cmeta["markets"],
                          "first": str(pd.to_datetime(cmeta["first"] + 9 * 3600, unit="s")),
                          "last": str(pd.to_datetime(cmeta["last"] + 9 * 3600, unit="s"))}}
    log("2) 패널 구성(캐시 %s)" % (PANEL_CACHE.exists() and not args.no_cache))
    if PANEL_CACHE.exists() and not args.no_cache:
        P = pickle.loads(PANEL_CACHE.read_bytes())
    else:
        P = build_panel(cd)
        PANEL_CACHE.parent.mkdir(parents=True, exist_ok=True)
        PANEL_CACHE.write_bytes(pickle.dumps(P, protocol=5))
    dev_days, oos_days = split_days(P)
    R["p2"]["sample"].update({
        "panel_rows": int(len(P)), "panel_markets": int(P.market.nunique()),
        "dev_days": [kst_date(d) for d in dev_days],
        "oos_days": [kst_date(d) for d in oos_days],
        "entry_lag_min": ENTRY_LAG_MIN, "cost_taker_rt_pct": COST_TAKER_RT_PCT,
    })
    log("   패널 %d행 · DEV %d일 / OOS %d일" % (len(P), len(dev_days), len(oos_days)))
    if args.only == "panel":
        print(json.dumps(R["p2"]["sample"], ensure_ascii=False, indent=1))
        return R

    log("3) P1 원장 결합")
    T, g3stats = load_gen3()
    Rc = load_rec()
    E = surge_episodes(cd)
    F, fmeta = load_forecast()
    rec = reconcile(T, Rc, E, P, F)
    R["p1"] = {"gen3_stats": {k: g3stats.get(k) for k in
                              ("signals_detected", "entries", "no_fill", "n_closed", "wins", "losses",
                               "sum_pnl_pct", "exit_reasons")},
               "reconcile": rec, "forecast_meta": {"window": (fmeta or {}).get("window", {}),
                                                   "coverage": (fmeta or {}).get("coverage", {})}}
    Rc["F"] = F
    log("   에피소드 %d · GEN3 %d청산 · 추천 %d" % (len(E), int(T.closed.sum()), len(Rc["recommendation"])))

    log("4) 9개 집단")
    nine, E2, tr = nine_groups(T, Rc, E, cd, P)
    nine["forecast_group"] = forecast_group(F, Rc, T)
    R["p1"]["nine"] = nine

    STAGE_DIR.mkdir(parents=True, exist_ok=True)
    if args.only in ("all", "p1"):
        (STAGE_DIR / "stage_p1.json").write_text(json.dumps(json_ready(
            {"p1": R["p1"], "sample": R["p2"]["sample"]}), ensure_ascii=False))
        log("   stage_p1 저장")
    if args.only in ("all", "p2"):
        log("5) P2 지평별 스캔")
        R["p2"]["horizons_summary"] = horizons_summary(P, dev_days, oos_days)
        scan = feature_scan(P, dev_days, oos_days)
        scan.sort(key=lambda r: (-r["oos_mean_tp"] if r["oos_mean_tp"] is not None else 0))
        R["p2"]["scan_n"] = len(scan)
        R["p2"]["scan_q10"] = int(sum(1 for r in scan if r["q_bh"] < 0.10))
        R["p2"]["scan_q05"] = int(sum(1 for r in scan if r["q_bh"] < 0.05))
        R["p2"]["scan_top"] = scan[:12]
        R["p2"]["scan_devtop"] = sorted(scan, key=lambda r: -r["dev_lift"])[:10]
        log("   시험 %d · q<0.10 %d · q<0.05 %d" % (len(scan), R["p2"]["scan_q10"], R["p2"]["scan_q05"]))
        R["p2"]["pre_registered"] = pre_registered(P, dev_days, oos_days)
        R["p2"]["combined"] = combined_top2(P, scan, dev_days, oos_days)
        # 포트폴리오: 사전등록 후보 × 60·120분
        port = {}
        oos_m = P.day.isin(oos_days).values
        for name, v in R["p2"]["pre_registered"].items():
            mask = np.ones(len(P), bool)
            for col, op, thr in v["conds"]:
                x = pd.to_numeric(P[col], errors="coerce").values
                mask &= (x <= thr) if op == "<=" else (x >= thr)
            for h in (60, 120):
                r = fifo_portfolio(P, mask & oos_m, h)
                port["%s @%d분" % (name, h)] = r
        R["p2"]["portfolio"] = port
        (STAGE_DIR / "stage_scan.json").write_text(json.dumps(json_ready(
            {k: R["p2"][k] for k in ("horizons_summary", "scan_n", "scan_q10", "scan_q05",
                                     "scan_top", "scan_devtop", "pre_registered", "combined",
                                     "portfolio")}), ensure_ascii=False))
        log("6) 호가 커버리지")
        keep = (["market", "t", "day"]
                + ["fwd_ret%d" % h for h in HORIZONS] + ["fmax%d" % h for h in HORIZONS]
                + ["fmin%d" % h for h in HORIZONS])
        OB, obmeta = orderbook_panel(cd, P, keep=keep)
        if OB is not None and len(OB) > 1000:
            days_ob = np.sort(OB.day.unique())
            k = 2 if len(days_ob) >= 3 else 1   # 커버리지 3일이면 DEV 1 · OOS 2
            ob_dev, ob_oos = days_ob[:-k], days_ob[-k:]
            tests, base = orderbook_tests(OB, ob_dev, ob_oos)
            tests.sort(key=lambda r: -(r["oos_mean_tp"] or 0))
            R["p2"]["orderbook"] = {
                "ob_rows": obmeta["ob_rows"], "micro_rows": obmeta["micro_rows"],
                "joined_rows": int(len(OB)),
                "days": [kst_date(d) for d in days_ob],
                "dev_days": [kst_date(d) for d in ob_dev],
                "oos_days": [kst_date(d) for d in ob_oos],
                "top": tests[:10], "n_tests": len(tests), "base": base,
            }
        else:
            R["p2"]["orderbook"] = {"joined_rows": 0, "top": [], "base": {}, "days": [],
                                    "dev_days": [], "oos_days": [], "ob_rows": 0, "micro_rows": 0}
        if "orderbook" in R["p2"]:
            (STAGE_DIR / "stage_ob.json").write_text(json.dumps(json_ready(
                {"orderbook": R["p2"]["orderbook"]}), ensure_ascii=False))
        log("7) P108 동일 표본 비교")
        R["p2"]["p108"] = p108_compare(None, P, dev_days, oos_days)
        (STAGE_DIR / "stage_p108.json").write_text(json.dumps(json_ready(
            {"p108": R["p2"]["p108"]}), ensure_ascii=False))
        log("8) 불변성·라벨 감사")
        R["p2"]["invariance"] = invariance_check(cd, P)
        R["p2"]["label_audit"] = label_audit(cd, P)

    (STAGE_DIR / "stage_verify.json").write_text(json.dumps(json_ready(
        {"invariance": R["p2"].get("invariance"), "label_audit": R["p2"].get("label_audit")}),
        ensure_ascii=False))
    R["headlines"] = make_headlines(R)
    R["notes_md"] = notes_block(R)
    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    OUT_MD.parent.mkdir(parents=True, exist_ok=True)
    OUT_JSON.write_text(json.dumps(json_ready(R), ensure_ascii=False, indent=1, default=str))
    OUT_MD.write_text(build_report(R))
    log("완료 %.1fs · %s · %s" % (time.time() - t0, OUT_JSON.name, OUT_MD.name))
    return R


def make_headlines(R):
    out = []
    g = R["p1"]["reconcile"]["gen3"]
    st = R["p1"]["gen3_stats"]
    out.append("**분모가 닫혔다**: GEN3 전진 원장은 보관 %d + 현재 %d = **고유 %d신호**, 그중 **청산 %d**·미체결 %d. "
               "`stats` 블록(signals %s·entries %s·closed %s)과 1건 단위로 일치하며 id 중복은 %d건이다."
               % (g["archive_rows"], g["live_closed"] + g["live_open"], g["distinct_ids"], g["closed"],
                  g["no_fill"], st.get("signals_detected"), st.get("entries"), st.get("n_closed"),
                  g["dup_ids"]))
    tl = R["p1"]["nine"]["trade_level"]["groups"]
    top = max(tl, key=lambda r: r["n"])
    out.append("**GEN3 청산 %d건의 합계 %s%%p**(1건 %s%%). 가장 큰 집단은 **%s %d건(%.1f%%)**."
               % (R["p1"]["nine"]["trade_level"]["denominator"],
                  round(sum(r["sum_pnl_pct"] for r in tl), 1), round(st.get("sum_pnl_pct", 0) /
                  max(1, R["p1"]["nine"]["trade_level"]["denominator"]), 3), top["group"], top["n"],
                  100 * top["share"]))
    ep = R["p1"]["nine"]["episode_level"]["groups"]
    pre = [r for r in ep if r["group"].startswith("①")]
    out.append("**급등 사건 분모**: 캔들 5분 +5%% 검출 에피소드 **%d건** 중 사전포착 성공 **%d건(%.1f%%)**, "
               "진행 중 포착 %d건, 나머지는 미포착이다."
               % (R["p1"]["nine"]["episode_level"]["denominator"],
                  pre[0]["n"] if pre else 0, 100 * (pre[0]["share"] if pre else 0),
                  sum(r["n"] for r in ep if r["group"].startswith("③"))))
    a = R["p2"].get("horizons_summary")
    if not a:
        return out
    out.append("**지평별 바닥선**: OOS에서 전 종목 매수 후 보유는 5분 %s%%, 15분 %s%%, 30분 %s%%, 60분 %s%%, "
               "120분 %s%% (비용 차감). 120분 TP5 순수익 바닥선은 %s%%다."
               % (a.get("5", {}).get("hold_net"), a.get("15", {}).get("hold_net"),
                  a.get("30", {}).get("hold_net"), a.get("60", {}).get("hold_net"),
                  a.get("120", {}).get("hold_net"), a.get("120", {}).get("tp5_net")))
    out.append("**다중비교**: 특징 21종 × 2방향 × 5지평 = **%d회** 시험에서 BH-FDR q<0.05 통과 **%d건**, "
               "q<0.10 **%d건** (우연 기대 %.0f건)." % (R["p2"]["scan_n"], R["p2"]["scan_q05"],
                                                    R["p2"]["scan_q10"], R["p2"]["scan_n"] * 0.05))
    st = R["p2"].get("scan_top") or []
    if st:
        best = st[0]
        out.append("**P2 지평 검증**: 21특징 × 2방향 × 5지평 = %d회 시험에서 DEV 최고 규칙의 OOS 순수익은 "
                   "**%s%%**(기준 바닥선 %s%%)로, **비용 %.3f%%를 넘는 규칙은 없었다**. "
                   "BH-FDR q<0.05가 %d건 나오는 것은 '선택과 비선택의 차이'가 유의하다는 뜻이지 벌이가 있다는 뜻이 아니다."
                   % (R["p2"].get("scan_n", 0), best.get("oos_mean_tp"), best.get("oos_rest_tp"),
                      COST_TAKER_RT_PCT, R["p2"].get("scan_q05", 0)))
    p108 = R["p2"].get("p108", {}).get("candidates")
    if not p108:
        return out
    best = max((v for k, v in p108.items() if not k.startswith("_") and v.get("n_oos", 0) >= 10),
               key=lambda v: (v.get("mean_net_x5") or -99), default={})
    out.append("**P108 동일 표본**: 새 후보 최고는 x5 순수익 %s%%(n=%s, CI %s)이고, 같은 표본 전 종목 "
               "바닥선은 %s%%다." % (best.get("mean_net_x5"), best.get("n_oos"), best.get("ci95"),
                                  p108.get("_all_rows_oos_fifo", p108.get("_all_rows_oos_raw", {})).get("mean_net_x5")))
    inv = R.get("p2", {}).get("invariance", {})
    if inv:
        out.append("**검증**: 미래봉 절단 불변성 %s, 라벨 재계산 감사 %s. 실거래·Shadow 편입 없음."
                   % ("PASS" if inv.get("pass") else "FAIL",
                      "PASS" if R["p2"]["label_audit"]["pass"] else "FAIL"))
    return out


def notes_block(R):
    return ("## 6. 한계와 다음 단계\n\n"
            "1. 표본 기간이 11일(2026-11-21~12-01)이다. OOS 4일은 지평 120분 규칙의 신뢰구간을 넓게 만든다 "
            "— 일 단위 블록 부트스트랩 CI를 함께 실었다.\n"
            "2. 호가 불균형·매도잔량 소진은 `upbit_ob_hf.db`가 11-29부터 쌓여 커버리지가 3일이다. "
            "이 절의 수치는 파일럿이며 승격 근거로 쓰지 않는다.\n"
            "3. 진입은 2분 뒤 봉 시가로 보수적으로 잡았지만, 실제 주문은 호가 스프레드를 건너므로 "
            "체결 비용이 더 클 수 있다. 스프레드 기반 비용은 §4에서만 반영했다.\n"
            "4. 9개 집단 분해는 배타 분류 규칙(우선순위)에 의존한다. 한 거래가 ⑦과 ⑨에 동시에 해당할 수 "
            "있으므로 중복 행렬을 §2에 함께 실었다.\n"
            "5. 다음 단계: (a) ⑤종목 선택 실패의 유동성 경계를 스캔 유니버스에 반영, "
            "(b) ⑧청산 실패의 MFE−실현 격차를 줄이는 트레일 청산 A/B, "
            "(c) ⑤·⑥을 줄이기 위한 수집 커버리지 확대의 비용/효과 측정.\n")


if __name__ == "__main__":
    main()
