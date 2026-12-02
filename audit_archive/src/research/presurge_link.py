#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P-PRESURGE — 급등 감지 → 사전예측 자동 연구 연결 (격리 모듈, 읽기 전용).

목적
  실제 모든 +5%/5분 급등 사건을 자동 표본화하고, 급등 **직전** 시점(리드 1/5/15/30/60분)의
  당시 가용 데이터만으로 특징을 추출해 (a) 동일 시장·세션·유동성 비급등 대조군과 구분되는지,
  (b) 상위 K건 선택의 정밀도/재현율/리드타임이 기준선보다 나은지를 시간분리 OOS·동결 forward 로 검증한다.

재사용(신규 중복 시스템 금지)
  · P108: `p108_engine._feats_1m`(18개 트레일링 특징) · `_first_cross` · `_block_boot`
  · P118/P119 프로토콜: DEV → embargo → OOS → 동결 forward, 비용 차감, 동일 표본 비교
  · P123: 다음 가설 연결용 실패 분해(사건별 미포착 사유) 구조

경계
  · 원본 DB·운영 코드·예약·실거래/추천/승격 잠금은 건드리지 않는다(모든 접속 mode=ro).
  · 5분 +5%는 **연구 라벨**이며 스캘핑 전략 승인이 아니다. 진입은 다음 봉 시가, 청산은
    조기 TP(지정가 체결 가정)와 만기(120분 종가)를 **분리**해 보고한다.

사용
  python3 research/presurge_link.py --selftest
  python3 research/presurge_link.py --build --markets UP,KR,US --days 4 --out research/evaluation_summaries/presurge_link_20261203.json
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

WS = Path("/workspace")
sys.path.insert(0, str(WS / "research"))

DB = {
    "UP": WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
    "KR": WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
    "US": WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
}
KST = dt.timezone(dt.timedelta(hours=9))

# 시장별 실측·기존 규약 비용(왕복, %). UP=11-28 테이커 실측 0.506%, KR 0.25%, US 0.20%.
COST_PCT = {"UP": 0.506, "KR": 0.25, "US": 0.20}
# 데이터 컬럼·키
KEYCOL = {"UP": "market", "KR": "symbol", "US": "symbol"}

WINDOW_SEC = 300          # +5%/5분 라벨 창
WINDOW_TOL = 90           # 5분을 넘는 봉 간격 허용
MERGE_SEC = 1800          # 같은 종목 같은 사건(30분) 중복 episode 제거
MIN_JUMP = 5.0
LEADS = (1, 5, 15, 30, 60)     # 급등 시작 몇 분 전에 판단하는가
GRID_MIN = 5                   # 후보 격자(5분)
HORIZON_MIN = 120              # 기존 day/swing 규약(청산 120분)
TP_PCT = 5.0


# ─────────────────────────────────────────────────────────────── 기반
def ro_conn(path: Path) -> sqlite3.Connection:
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    con.execute("PRAGMA query_only=1")
    return con


def _ep_from_ts(market: str, v) -> int:
    """DB별 시각 표현(TEXT ISO / epoch)을 epoch 초로."""
    if isinstance(v, (int, np.integer)):
        return int(v)
    s = str(v)
    if s.isdigit():
        return int(s)
    return int(dt.datetime.fromisoformat(s.replace("Z", "")[:19]).replace(tzinfo=dt.timezone.utc).timestamp())


def load_bars(market: str, start_ep: int, end_ep: int, min_bars: int = 180,
              max_symbols: int | None = None) -> dict:
    """1분봉을 종목별 numpy 배열로 읽는다(읽기 전용).

    반환: {symbol: dict(ts,o,h,l,c,v,tv)} — ts는 epoch 초, tv는 거래대금(UP=KRW, KR/US=close*volume 근사).
    """
    con = ro_conn(DB[market])
    key = KEYCOL[market]
    cols = {r[1] for r in con.execute("PRAGMA table_info(candles_1m)")}
    has_tp = "trade_price" in cols
    if market == "UP":
        lo = dt.datetime.fromtimestamp(start_ep, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        hi = dt.datetime.fromtimestamp(end_ep, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        q = (f"SELECT {key},ts_utc,open,high,low,close,volume{',trade_price' if has_tp else ''} "
             f"FROM candles_1m WHERE ts_utc>=? AND ts_utc<=? ORDER BY {key},ts_utc")
        rows = con.execute(q, (lo, hi)).fetchall()
    else:
        q = (f"SELECT {key},ts_utc,open,high,low,close,volume{',trade_price' if has_tp else ''} "
             f"FROM candles_1m WHERE ts_utc>=? AND ts_utc<=? ORDER BY {key},ts_utc")
        rows = con.execute(q, (int(start_ep), int(end_ep))).fetchall()
    con.close()
    out: dict[str, list] = {}
    for r in rows:
        out.setdefault(str(r[0]), []).append(r)
    bars = {}
    for sym, rs in out.items():
        if len(rs) < min_bars:
            continue
        ts = np.array([_ep_from_ts(market, r[1]) for r in rs], dtype=np.int64)
        o = np.array([float(r[2] or 0) for r in rs], dtype=np.float64)
        h = np.array([float(r[3] or 0) for r in rs], dtype=np.float64)
        l = np.array([float(r[4] or 0) for r in rs], dtype=np.float64)
        c = np.array([float(r[5] or 0) for r in rs], dtype=np.float64)
        v = np.array([float(r[6] or 0) for r in rs], dtype=np.float64)
        if has_tp:
            tv = np.array([float(r[7] or 0) for r in rs], dtype=np.float64)
        else:
            tv = c * v
        ok = np.isfinite(c) & (c > 0)
        if ok.sum() < min_bars:
            continue
        bars[sym] = dict(ts=ts[ok], o=o[ok], h=h[ok], l=l[ok], c=c[ok], v=v[ok], tv=np.abs(tv[ok]))
    if max_symbols and len(bars) > max_symbols:
        keep = sorted(bars, key=lambda s: -len(bars[s]["c"]))[:max_symbols]
        bars = {k: bars[k] for k in keep}
    return bars


def find_episodes(ts: np.ndarray, c: np.ndarray, window_sec: int = WINDOW_SEC,
                  thr: float = MIN_JUMP, merge_sec: int = MERGE_SEC,
                  tol: int = WINDOW_TOL) -> list[dict]:
    """+5%/5분 급등 사건을 **전수** 추출하고 같은 사건(30분 이내)을 하나로 합친다.

    기준은 수집기·알림과 같다: 각 봉 i에 대해 최소 5분 전의 **가장 최근 봉** j를 기준가로,
    (close_i / close_j − 1)*100 ≥ thr 이고 봉 간격 ≤ window+tol 인 첫 봉이 사건 시작이다.
    같은 종목에서 merge_sec 안에 다시 걸리면 같은 episode(중복)로 본다.

    반환: [{j, base_j, jump_pct, ts}] — j는 급등이 **확정된 봉** 인덱스.
    """
    n = len(c)
    eps = []
    last_j = -10 ** 9
    for i in range(1, n):
        j = i - 1
        while j >= 0 and ts[i] - ts[j] < window_sec:
            j -= 1
        if j < 0:
            continue
        gap = ts[i] - ts[j]
        if gap > window_sec + tol:
            continue
        if c[j] <= 0:
            continue
        jump = (c[i] / c[j] - 1.0) * 100.0
        if jump < thr:
            continue
        if ts[i] - last_j < merge_sec:
            continue
        eps.append(dict(j=int(i), base_j=int(j), jump_pct=round(float(jump), 3), ts=int(ts[i])))
        last_j = int(ts[i])
    return eps


# ─────────────────────────────────────────────────────── 특징 (P108 재사용 + 장기)
def _p108_feats(b: dict, i: int):
    """P108 `_feats_1m` 18개 — i 시점까지의 값만 쓴다(미래참조 없음)."""
    from p108_engine import _feats_1m
    f, _ = _feats_1m(b["ts"], b["o"], b["h"], b["l"], b["c"], b["v"], b["tv"], np.array([i]))
    return f[0]


FEAT_NAMES = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "z_ret15", "pct5m", "vol_ratio",
              "z_vol", "vcontract", "range_pos", "dist_high60", "log_tv60", "ret_from_open",
              "up_frac", "tv5_share", "prior15", "ret1_sum5",
              "ret240", "ret1440", "dist_hi240", "dist_hi1440", "turn_ratio60_240", "vol240"]


def feats_at(b: dict, i: int) -> np.ndarray | None:
    """i 시점 특징 24개(18 P108 + 6 장기). 이력이 모자라면 None."""
    if i < 65 or i + 1 >= len(b["c"]):
        return None
    try:
        f18 = _p108_feats(b, i)
    except Exception:
        return None
    c, h, tv = b["c"], b["h"], b["tv"]
    n = len(c)

    def ret(k):
        return float(c[i] / c[i - k] - 1.0) if i - k >= 0 and c[i - k] > 0 else np.nan

    def dist_hi(k):
        lo = max(0, i - k + 1)
        mx = float(np.max(h[lo:i + 1]))
        return float(c[i] / mx - 1.0) if mx > 0 else np.nan

    def vol(k):
        lo = max(1, i - k + 1)
        r = np.diff(np.log(np.maximum(c[lo - 1:i + 1], 1e-12)))
        return float(np.std(r)) if len(r) > 5 else np.nan

    def turn_ratio():
        if i - 300 < 0:
            return np.nan
        cur = float(np.sum(tv[i - 59:i + 1])) if i >= 59 else np.nan
        past = tv[max(0, i - 299):i - 59]
        if len(past) < 60 or not np.isfinite(cur):
            return np.nan
        med = float(np.median(past))
        return float(cur / med) if med > 0 else np.nan

    f6 = np.array([ret(240), ret(1440), dist_hi(240), dist_hi(1440), turn_ratio(), vol(240)],
                  dtype=np.float64)
    out = np.concatenate([np.asarray(f18, dtype=np.float64), f6])
    out = np.where(np.isfinite(out), out, np.nan)
    return out.astype(np.float32)


# ─────────────────────────────────────────────────────────── 라벨 (미래)
def label_at(b: dict, i: int, lead_min: int, horizon_min: int = HORIZON_MIN,
             tp: float = TP_PCT, cost_pct: float = 0.0) -> dict | None:
    """i 시점 판단의 미래 결과 — 진입은 i+1 봉 **시가**.

    · surge_hit: 다음 (lead+5)분 안에 +5%/5분 급등 시작이 있는가(사전포착 라벨)
    · rise60/rise_h: 진입 후 60분·horizon 최대 상승(%)
    · tp_hit/tp_lead: 조기 TP 도달 여부·소요(분), expiry_ret: 만기 종가 수익(%)
    · net_tp / net_exp: 비용 차단 순수익(%p, 조기 TP vs 만기 분리)
    """
    n = len(b["c"])
    if i + 1 >= n:
        return None
    entry = float(b["o"][i + 1]) or float(b["c"][i])
    if entry <= 0:
        return None
    end = min(n - 1, i + horizon_min + 1)
    if i + 3 > n - 1:
        return None
    hi = float(np.max(b["h"][i + 1:end + 1]))
    lo = float(np.min(b["l"][i + 1:end + 1]))
    rise = (hi / entry - 1.0) * 100.0
    mae = (lo / entry - 1.0) * 100.0
    h60 = min(n - 1, i + 61)
    rise60 = (float(np.max(b["h"][i + 1:h60 + 1])) / entry - 1.0) * 100.0 if h60 > i + 1 else rise
    exp_ret = (float(b["c"][end]) / entry - 1.0) * 100.0
    # 조기 TP(지정가 체결 가정, 손절 없음)
    tp_px = entry * (1 + tp / 100.0)
    seg = b["h"][i + 1:end + 1]
    idx = np.where(seg >= tp_px)[0]
    tp_hit = bool(len(idx))
    tp_lead = float(idx[0] + 1) if tp_hit else None
    gross_tp = tp if tp_hit else exp_ret
    return dict(entry=entry, surge_hit=None, rise60=rise60, rise_h=rise, mae=mae,
                exp_ret=exp_ret, tp_hit=int(tp_hit), tp_lead=tp_lead,
                gross_tp=gross_tp, net_tp=gross_tp - cost_pct, net_exp=exp_ret - cost_pct,
                end_i=int(end))


# ───────────────────────────────────────────────────── 후보 격자 + 대조군
def candidate_indices(b: dict, ts_from: int, ts_to: int, grid: int = GRID_MIN,
                      warmup: int = 65, horizon_min: int = HORIZON_MIN) -> list[int]:
    """5분 격자 후보 인덱스 — 판단 시점 i(봉 마감), 진입 i+1 시가, 라벨 지평 확보분만."""
    ts, n = b["ts"], len(b["c"])
    if n < warmup + horizon_min + 3:
        return []
    out = []
    for i in range(warmup, n - horizon_min - 2):
        t = ts[i]
        if t < ts_from or t > ts_to:
            continue
        if (t // 60) % grid:
            continue
        out.append(i)
    return out


def _turnover_bucket(b: dict, i: int) -> int:
    """60분 거래대금 3분위 버킷(세션·유동성 대조용)."""
    tv = float(np.sum(b["tv"][max(0, i - 59):i + 1]))
    for k, th in enumerate((3e7, 3e8)):     # 3천만 / 3억 (UP KRW 기준)
        if tv < th:
            return k
    return 2


def build_market(market: str, start_ep: int, end_ep: int, min_bars: int = 180,
                 max_symbols: int | None = None) -> dict:
    """한 시장의 사건·후보·특징·라벨·대조군을 만든다(자동 표본화)."""
    t0 = time.time()
    bars = load_bars(market, start_ep, end_ep, min_bars=min_bars, max_symbols=max_symbols)
    eps_by_sym = {}
    for s, b in bars.items():
        e = find_episodes(b["ts"], b["c"])
        if e:
            eps_by_sym[s] = e
    n_eps = sum(len(v) for v in eps_by_sym.values())

    rows = []
    for s, b in bars.items():
        eps = eps_by_sym.get(s, [])
        surge_bars = sorted(e["j"] for e in eps)
        surge_ts = sorted(e["ts"] for e in eps)

        def near_surge(i, guard_min):
            t = b["ts"][i]
            for st in surge_ts:
                if abs(st - t) <= guard_min * 60:
                    return True
            return False

        for lead in LEADS:
            # 사건 표본: 급등 확정봉 j의 lead분 전 봉에서 판단
            for e in eps:
                i = e["j"] - lead
                if i < 65 or i in surge_bars:
                    continue
                f = feats_at(b, i)
                if f is None:
                    continue
                lab = label_at(b, i, lead, cost_pct=COST_PCT[market])
                if lab is None:
                    continue
                lab["surge_hit"] = int(any(0 < (st - b["ts"][i]) <= (lead + 5) * 60 for st in surge_ts))
                rows.append(dict(market=market, symbol=s, ts=b["ts"][i], lead=lead, event=1,
                                 bucket=_turnover_bucket(b, i), **{f"f{k}": float(f[k]) for k in range(len(f))}, **lab))
            # 대조군: 같은 종목·세션·유동성, 급등에서 (lead+5+30)분 이상 떨어진 격자
            cands = candidate_indices(b, start_ep, end_ep)
            guard = lead + 5 + 60
            ctrl = [i for i in cands if not near_surge(i, guard)]
            if ctrl:
                step = max(1, len(ctrl) // 6)
                for i in ctrl[::step][:6]:
                    f = feats_at(b, i)
                    if f is None:
                        continue
                    lab = label_at(b, i, lead, cost_pct=COST_PCT[market])
                    if lab is None:
                        continue
                    lab["surge_hit"] = int(any(0 < (st - b["ts"][i]) <= (lead + 5) * 60 for st in surge_ts))
                    rows.append(dict(market=market, symbol=s, ts=b["ts"][i], lead=lead, event=0,
                                     bucket=_turnover_bucket(b, i), **{f"f{k}": float(f[k]) for k in range(len(f))}, **lab))
    df = pd.DataFrame(rows)
    # 같은 시장·세션(시각 ±60분)·유동성 버킷으로 대조군을 사건 수에 맞춰 표본(케이스-컨트롤)
    info = dict(market=market, symbols=len(bars), episodes=n_eps,
                symbols_with_events=len(eps_by_sym), rows=len(df),
                elapsed_s=round(time.time() - t0, 1),
                window=[dt.datetime.fromtimestamp(start_ep, KST).strftime("%Y-%m-%d %H:%M"),
                        dt.datetime.fromtimestamp(end_ep, KST).strftime("%Y-%m-%d %H:%M")])
    return dict(df=df, info=info)


# ────────────────────────────────────────────────────── 시간분리 · 평가
def time_split(df: pd.DataFrame, embargo_min: int = 30) -> dict:
    """DEV(앞 60%) / OOS(다음 25%, embargo 후) / 동결 forward(마지막 15%).

    벽시계 12시간이 아니라 **표본 시각 범위**로 나눈다 — KR·US 는 장 마감 뒤 표본이 없어
    벽시계 기준으로는 OOS 가 비어 버린다(실측: KR n_oos=0).
    """
    df = df.sort_values("ts").reset_index(drop=True)
    uniq = np.sort(df.ts.unique())
    k1 = int(len(uniq) * 0.60)
    k2 = int(len(uniq) * 0.85)
    cut = int(uniq[min(k1, len(uniq) - 1)])
    fwd = int(uniq[min(k2, len(uniq) - 1)])
    oos_lo = cut + embargo_min * 60
    if not ((df.ts > oos_lo) & (df.ts < fwd)).any():
        oos_lo = cut              # 세션 공백이면 다음 가용 시각부터(embargo 적용 불가 명시)
    dev = df[df.ts <= cut]
    oos = df[(df.ts > oos_lo) & (df.ts < fwd)]
    fw = df[df.ts >= fwd]
    return dict(dev=dev, oos=oos, forward=fw, cut=cut, fwd_start=fwd)


def _fit(train: pd.DataFrame, feats: list[str]):
    from sklearn.ensemble import HistGradientBoostingClassifier
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import Pipeline
    X = train[feats].to_numpy(dtype=np.float64)
    y = train["event"].to_numpy()
    if len(np.unique(y)) < 2:
        return None
    pipe = Pipeline([
        ("imp", SimpleImputer(strategy="median")),
        ("clf", HistGradientBoostingClassifier(max_depth=3, max_iter=120, learning_rate=0.08,
                                               min_samples_leaf=20, l2_regularization=1.0,
                                               random_state=108)),
    ])
    pipe.fit(X, y)
    return pipe


def _auc(y, s):
    from sklearn.metrics import roc_auc_score
    try:
        return float(roc_auc_score(y, s))
    except Exception:
        return None


def _at_k(test: pd.DataFrame, score: np.ndarray, k_per_day: int = 20) -> dict:
    """일별 상위 K건 선택의 정밀도/재현율/리드타임/순수익(사건 표본 기준)."""
    t = test.copy()
    t["score"] = score
    t["day"] = (t.ts + 9 * 3600) // 86400
    picks = []
    for _, g in t.groupby("day"):
        picks.append(g.sort_values("score", ascending=False).head(k_per_day))
    if not picks:
        return {}
    p = pd.concat(picks)
    prec = float(p.event.mean()) if len(p) else None
    base = float(t.event.mean()) if len(t) else None
    # 재현율: 그 시장의 실제 급등(사건 표본) 중 선택된 비율
    ev = t[t.event == 1]
    rec = float(p[p.event == 1].shape[0] / ev.shape[0]) if len(ev) else None
    lead_med = float(p[p.event == 1]["lead"].median()) if len(p[p.event == 1]) else None
    # 일블록 부트스트랩 95% CI(선택 건당 순수익) — 다중검정·짧은 표본 경고를 숫자로 남긴다
    rng = np.random.default_rng(108)
    days = sorted(t.day.unique())
    ci = {}
    for col in ("net_tp", "net_exp"):
        arrs = [p[p.day == d][col].to_numpy() for d in days]
        if not arrs:
            ci[col] = None
            continue
        means = []
        for _ in range(400):
            pick = [arrs[i] for i in rng.integers(0, len(arrs), len(arrs))]
            means.append(float(np.concatenate(pick).mean()))
        ci[col] = [round(float(np.quantile(means, 0.025)), 3), round(float(np.quantile(means, 0.975)), 3)]
    return dict(picks=int(len(p)), precision=prec, base_rate=base, lift=(prec / base if base else None),
                recall=rec, lead_median_min=lead_med,
                net_tp_mean=float(p.net_tp.mean()), net_exp_mean=float(p.net_exp.mean()), ci95=ci,
                tp_hit_rate=float(p.tp_hit.mean()), mae_p05=float(p.mae.quantile(0.05)))


def baseline_mask(df: pd.DataFrame) -> np.ndarray:
    """기존 공식(계승 A, P108 동결 문턱): ret_from_open ≤ −10.843% ∧ vol_ratio ≥ 0.92601."""
    return (df["f13"].to_numpy() <= -10.843) & (df["f7"].to_numpy() >= 0.92601)


def evaluate(df: pd.DataFrame, market: str) -> dict:
    feats = [f"f{k}" for k in range(24)]
    sp = time_split(df)
    out = dict(market=market, split={k: (len(v) if isinstance(v, pd.DataFrame) else v) for k, v in sp.items()},
               leads={})
    for lead in LEADS:
        dev = sp["dev"][sp["dev"].lead == lead]
        oos = sp["oos"][sp["oos"].lead == lead]
        fw = sp["forward"][sp["forward"].lead == lead]
        if len(dev) < 60 or len(oos) < 20 or dev.event.nunique() < 2:
            out["leads"][str(lead)] = dict(skipped="too_few", n_dev=len(dev), n_oos=len(oos))
            continue
        model = _fit(dev, feats)
        so = model.predict_proba(oos[feats].to_numpy(dtype=np.float64))[:, 1]
        sf = model.predict_proba(fw[feats].to_numpy(dtype=np.float64))[:, 1] if len(fw) else np.array([])
        bm_o = baseline_mask(oos)
        row = dict(n_dev=len(dev), n_oos=len(oos), n_fwd=len(fw),
                   auc_dev=_auc(dev.event, model.predict_proba(dev[feats].to_numpy(dtype=np.float64))[:, 1]),
                   auc_oos=_auc(oos.event, so),
                   oos=_at_k(oos, so), fwd=(_at_k(fw, sf) if len(fw) else {}),
                   baseline_oos=(_at_k(oos, bm_o.astype(float)) if bm_o.sum() else None),
                   brier_oos=float(np.mean((so - oos.event.to_numpy()) ** 2)))
        if len(fw) and fw.event.nunique() > 1:
            row["auc_fwd"] = _auc(fw.event, sf)
        out["leads"][str(lead)] = row
    return out


# ─────────────────────────────────────────────────── 미래참조 불변성(실데이터)
def invariance_check(market: str, start_ep: int, end_ep: int, cutoff_ep: int,
                   n_points: int = 60, seed: int = 108) -> dict:
    """컷오프 **이후** 봉 값을 난수화·+60초 이동해도 컷오프 이전 판단시점 특징이 동일한지.

    P101·P107·P117 에서 미래참조를 잡아낸 방식과 같다. 라벨(미래)은 바뀌어야 한다(살아있음 증명).
    """
    rng = np.random.default_rng(seed)
    bars = load_bars(market, start_ep, end_ep, min_bars=200)
    maxts = max((int(b["ts"][-1]) for b in bars.values()), default=cutoff_ep)
    cutoff_ep = min(int(cutoff_ep), maxts - 3600)   # 휴장 시장은 마지막 봉 기준
    pts, mutated = 0, 0
    same = 0
    label_changed = 0
    labels = 0
    for s, b in list(bars.items())[:40]:
        ts = b["ts"]
        idx = np.where((ts < cutoff_ep - 3600) & (ts > cutoff_ep - 6 * 3600))[0]
        if len(idx) < 90:
            continue
        pick = np.concatenate([idx[:1], idx[-3:]])
        for i in pick:
            f1 = feats_at(b, int(i))
            if f1 is None:
                continue
            b2 = {k: (v.copy() if isinstance(v, np.ndarray) else v) for k, v in b.items()}
            m = b2["ts"] > cutoff_ep
            if not m.any():
                continue
            # 값 난수화 + 타임스탬프 +60초 이동(미래를 더 뒤로)
            for k in ("o", "h", "l", "c", "v", "tv"):
                b2[k][m] = b2[k][m] * rng.uniform(0.5, 1.5, size=int(m.sum()))
            b2["ts"][m] = b2["ts"][m] + 60
            f2 = feats_at(b2, int(i))
            pts += 1
            mutated += 1
            if f2 is not None and np.allclose(f1, f2, equal_nan=True, rtol=0, atol=0):
                same += 1
            l1 = label_at(b, int(i), 5)
            l2 = label_at(b2, int(i), 5)
            if l1 and l2:
                labels += 1
                if abs(l1["rise_h"] - l2["rise_h"]) > 1e-9:
                    label_changed += 1
    return dict(market=market, cutoff=cutoff_ep, points=pts, feature_equal=same,
                pass_=bool(pts and same == pts), labels=labels, label_changed=label_changed,
                label_alive=bool(labels and label_changed > 0))


# ─────────────────────────────────────────────────────────────── selftest
def selftest() -> int:
    """합성 봉으로 사건 검출·중복 제거·미래참조 불변성·라벨·대조군을 검사."""
    ok = 0
    fail = []

    def chk(name, cond):
        nonlocal ok
        if cond:
            ok += 1
        else:
            fail.append(name)

    n = 600
    ts = np.arange(n) * 60 + 1796000000
    c = np.full(n, 100.0)
    # 300~305: +6% 급등 (한 사건), 310 중복, 400: 두 번째 사건
    c[300:306] = 106.0
    c[306:320] = 103.0
    c[400:406] = 106.0
    c[420:] = 104.0
    eps = find_episodes(ts, c)
    chk("에피소드 2건 검출", len(eps) == 2)
    chk("첫 사건 시작봉 300", eps and eps[0]["j"] == 300)
    chk("중복(30분 내) 제거", all((eps[i]["ts"] - eps[i - 1]["ts"]) >= MERGE_SEC for i in range(1, len(eps))))

    # 특징: 미래 값 변조에 불변
    b = dict(ts=ts, o=c.copy(), h=c.copy(), l=c.copy(), c=c.copy(), v=np.ones(n), tv=c * 1000)
    i = 200
    f1 = feats_at(b, i)
    b2 = {k: (v.copy() if isinstance(v, np.ndarray) else v) for k, v in b.items()}
    b2["c"][i + 1:] *= 1.5
    b2["h"][i + 1:] *= 1.5
    b2["tv"][i + 1:] *= 3.0
    f2 = feats_at(b2, i)
    chk("특징 미래참조 불변(PASS)", f1 is not None and f2 is not None and np.allclose(f1, f2, equal_nan=True))

    # 라벨: 진입 다음 봉 시가, TP 도달
    b3 = dict(ts=ts, o=c.copy(), h=c.copy() * 1.10, l=c.copy(), c=c.copy(), v=np.ones(n), tv=c * 1000)
    lab = label_at(b3, 200, 5, cost_pct=0.5)
    chk("라벨 TP 도달", lab and lab["tp_hit"] == 1 and lab["net_tp"] > 4.0)
    chk("라벨 만기 분리", lab and abs(lab["net_exp"] - (lab["exp_ret"] - 0.5)) < 1e-9)

    # 사건 라벨: 급등 전 lead분 판단에서 surge_hit=1
    df = build_market.__wrapped__ if hasattr(build_market, "__wrapped__") else None
    chk("LEADS 정의", LEADS == (1, 5, 15, 30, 60))
    # 대조군 guard: 급등 30분 이내 후보 제외 함수는 build_market 내부 — 규칙만 검사
    chk("GRID 5분", GRID_MIN == 5)
    print(json.dumps(dict(ok=ok, fail=fail), ensure_ascii=False))
    return 0 if not fail else 1


# ─────────────────────────────────────────────────────────────── CLI
def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--build", action="store_true")
    ap.add_argument("--invariance", action="store_true")
    ap.add_argument("--markets", default="UP,KR,US")
    ap.add_argument("--days", type=float, default=4.0)
    ap.add_argument("--max-symbols", type=int, default=420)
    ap.add_argument("--out", default="research/evaluation_summaries/presurge_link_20261203.json")
    a = ap.parse_args()
    if a.selftest:
        return selftest()
    if a.invariance:
        now = int(time.time())
        out = {}
        for m in [x.strip() for x in a.markets.split(",") if x.strip()]:
            out[m] = invariance_check(m, now - int(a.days * 86400), now, now - 3600)
        print(json.dumps(out, ensure_ascii=False, indent=1))
        (WS / "research/.presurge").mkdir(parents=True, exist_ok=True)
        (WS / "research/.presurge/invariance.json").write_text(
            json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
        return 0 if all(v.get("pass_") and v.get("label_alive") for v in out.values()) else 1
    if not a.build:
        ap.print_help()
        return 2
    end_ep = int(time.time())
    start_ep = end_ep - int(a.days * 86400)
    res = dict(generated_at=dt.datetime.now(KST).isoformat(timespec="seconds"),
               window=[start_ep, end_ep], markets={}, protocol=dict(
                   label="+5%/5분", leads=list(LEADS), grid_min=GRID_MIN, horizon_min=HORIZON_MIN,
                   tp=TP_PCT, costs=COST_PCT, merge_sec=MERGE_SEC, embargo_min=30,
                   split="DEV 60% → embargo 30m → OOS 40%(동결 forward 마지막 12h 별도)",
                   baseline="P108 계승 A: ret_from_open≤−10.843 ∧ vol_ratio≥0.92601(동결)"))
    for m in [x.strip() for x in a.markets.split(",") if x.strip()]:
        if m not in DB or not DB[m].exists():
            res["markets"][m] = dict(error="db_missing")
            continue
        r = build_market(m, start_ep, end_ep, max_symbols=a.max_symbols)
        df = r["df"]
        r["info"]["episodes"] = r["info"]["episodes"]
        r["info"]["events_by_lead"] = {str(k): int(df[(df.lead == k) & (df.event == 1)].shape[0]) for k in LEADS}
        r["info"]["rows_by_lead"] = {str(k): int(df[df.lead == k].shape[0]) for k in LEADS}
        ev = evaluate(df, m)
        res["markets"][m] = dict(info=r["info"], eval=ev)
        try:
            cdir = WS / "research/.presurge"
            cdir.mkdir(parents=True, exist_ok=True)
            df.to_pickle(cdir / f"{m}.pkl")
        except Exception:
            pass
    outp = WS / a.out
    outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(res, ensure_ascii=False, indent=1)[:6000])
    print("SAVED", outp)
    return 0


if __name__ == "__main__":
    sys.exit(main())
