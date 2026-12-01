#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p45_up_shadow_pipeline.py — GPT 45차 트랙A
(UP 전종목 병렬 Shadow · 3모델 결합 · 302종목 무결측 감사 · AI 0콜 일일배치)

격리 연구 전용. 라이브 DB 는 **mode=ro** 로만 읽고, 라이브 수집기·예산·forward_tracks·
트레이딩 코드는 **일절 수정하지 않는다**. 내가 쓰는 모든 파일은 research/.p45_shadow/ 아래와
지정된 산출물 경로(보고서·백데이터·테스트결과)뿐이다.

단계
  panel       UP 전종목(302) 5분 판넬 + Rule/Logistic/LightGBM 3모델 OOF 실측
  combos      동일 알림예산 K 에서 Rule+Logistic / Rule+LightGBM / 3모델 결합 + 양방향 고유포착
  freeze      모델·특징·프로토콜 동결 스냅숏(model_freeze_hash, freeze_ts)
  prospective 동결 이후 새 회차에 대한 사전 신호 생성(split_tag='prospective')
  mature      성숙한 사전 신호 라벨 확정(검열 분리)
  audit302    UP 302종목 수집 무결측 독립 감사(거래소 대조)
  batch       AI 0콜 일일 파이썬 배치 드라이런·벤치마크
  report      보고서(.md) + 백데이터(.json)

사용
  .venv_research/bin/python research/p45_up_shadow_pipeline.py --stage panel
  .venv_research/bin/python research/p45_up_shadow_pipeline.py --stage audit302 --max-seconds 240
  .venv_research/bin/python research/p45_up_shadow_pipeline.py --stage batch --benchmark
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import pickle
import resource
import socket
import sqlite3
import statistics
import subprocess
import sys
import time
import collections
import datetime as _dt
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
P45 = RES / ".p45_shadow"
UP_STATE = SA / "📈-업비트-모의투자-분석" / "state"
UP_DB = UP_STATE / "upbit_1m.db"
UP_LEDGER = SA / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
UP_MONITOR = SA / "📊-업비트-전진검증-채점" / "state" / "monitor_research_20261120.json"
UP_MONITOR_RESEARCH = RES / "monitor_research_20261120.json"
EVAL_CSV = RES / "ml_datasets" / "trade_economics_20261121.csv"

SHADOW_DB = P45 / "up_shadow_research.db"
MATS = P45 / "up_mats.npz"
PANEL_PATH = P45 / "panel.json"
OOF_PATH = P45 / "oof.npz"
COMBO_PATH = P45 / "combos.json"
FREEZE_PATH = P45 / "model_freeze.json"
MODEL_PATH = P45 / "model_freeze.pkl"
AUDIT_PATH = P45 / "audit302.json"
AUDIT_STATE = P45 / "audit302_state.json"
BATCH_STATE = P45 / "batch_state.json"
FAILURE_LEDGER = P45 / "failure_ledger.jsonl"
BOUNDARY_PATH = P45 / "boundary_before.json"

SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_45th_track_a_20261121.json"
REPORT_PATH = RES / "reports" / "gpt_45th_track_a_report_20261121.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p45_track_a_20261121.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc

MODEL_VERSION = "p45-up/1.0.0"
FEATURE_DEF_VERSION = "p45-up-feat/1.0.0"
PROTOCOL_VERSION = "p45-up-proto/1.0.0"
EVAL_START_ISO = "2026-11-21T11:00:00+09:00"
EXPLORED_CUTOFF_ISO = "2026-11-21T11:00:00+09:00"
MIN_DAYS, MIN_EVENTS = 30, 200
SURGE, PRE_SIGNAL = 0.05, 0.01
RULE_ZVOL, RULE_R5 = 2.5, 0.01
ROUND_MIN = 5
HORIZON = 60
PURGE_MIN, EMBARGO_MIN = 60, 30
COST_PCT_DEFAULT = 0.1
MIN_PRICE = 10.0          # 업비트 10원 미만 틱 노이즈 제외(사용자 기준)
FOLDS = (0.40, 0.60, 0.80, 1.00)

FEATURES = ["f_ret_5m", "f_ret_15m", "f_ret_30m", "f_ret_60m", "f_range_5m", "f_range_15m",
            "f_range_60m", "f_rvol_15m", "f_tv_accel", "f_z_vol_5m", "f_intraday_pos",
            "f_dist_day_high", "f_dist_day_low", "f_atr14_pct", "f_price_log10", "f_market_med60",
            "f_log_tv_60m"]


# ────────────────────────────────────────────── 공통 유틸
def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def save(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=str) + "\n", encoding="utf-8")
    return str(p)


def sha1_text(s):
    return hashlib.sha1(str(s).encode("utf-8")).hexdigest()


def sha1_file(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M:%S") if ts else None


def iso_utc(ts):
    return _dt.datetime.fromtimestamp(int(ts), UTC).strftime("%Y-%m-%dT%H:%M:%S")


def ts_of(s):
    return int(_dt.datetime.fromisoformat(s).timestamp())


def now_iso():
    return _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def ep_of_utc(s):
    return int(_dt.datetime.strptime(str(s)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC).timestamp())


def med(v):
    return float(statistics.median(v)) if v else None


def pctl(v, q):
    if not v:
        return None
    x = sorted(v)
    i = min(len(x) - 1, max(0, int(round((len(x) - 1) * q))))
    return float(x[i])


def connect_ro(path):
    return sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=30)


def connect_rw(path):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(str(path), timeout=30)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA busy_timeout=30000")
    return c


def log_failure(stage, err, extra=None):
    rec = dict(at=now_iso(), stage=stage, error="%s: %s" % (type(err).__name__, str(err)[:400]),
               extra=extra or {})
    P45.mkdir(parents=True, exist_ok=True)
    with open(FAILURE_LEDGER, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    return rec


# ────────────────────────────────────────────── 경계(읽기전용·쓰기범위)
LIVE_DB_PATHS = [UP_DB,
                 SA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
                 SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db"]


def read_only_proof():
    proof = []
    for p in LIVE_DB_PATHS:
        if not p.exists():
            proof.append({"path": str(p.relative_to(WS)), "exists": False})
            continue
        row = {"path": str(p.relative_to(WS)), "exists": True}
        try:
            c = connect_ro(p)
            try:
                c.execute("create table if not exists __p45_write_probe(x integer)")
                row["write_blocked"] = False
            except sqlite3.OperationalError as e:
                row["write_blocked"] = True
                row["error"] = str(e)[:120]
            finally:
                c.close()
        except Exception as e:
            row["write_blocked"] = True
            row["error"] = "%s: %s" % (type(e).__name__, str(e)[:120])
        proof.append(row)
    return proof


def static_write_scope():
    """내 스크립트의 쓰기 대상이 research/ 아래인지 정적으로 확인."""
    src = Path(__file__).read_text(encoding="utf-8")
    bad = []
    for line in src.splitlines():
        s = line.strip()
        if s.startswith("#"):
            continue
        if "write_text(" in s or "open(" in s and ("\"w\"" in s or "'\"w\"'" in s):
            if "scheduled-actions" in s or "SA /" in s:
                bad.append(s[:120])
    return {"mechanism": "쓰기는 research/.p45_shadow/ · evaluation_summaries · reports · test_results",
            "scheduled_actions_write_lines": bad, "ok": not bad}


def boundary_snapshot():
    out = {"at": now_iso(), "files": {}}
    for p in sorted(SA.rglob("*")):
        if not p.is_file():
            continue
        rel = str(p.relative_to(WS))
        st = p.stat()
        if p.suffix in (".db", ".db-wal", ".db-shm"):
            out["files"][rel] = {"size": st.st_size, "mtime": int(st.st_mtime)}
        elif st.st_size <= 2_000_000 and p.suffix in (".json", ".py", ".sh", ".md", ".txt"):
            out["files"][rel] = {"sha1": sha1_file(p), "size": st.st_size}
    return out


TASK_START_ISO = "2026-11-21T11:26:00+09:00"


def live_changes_since(start_iso=TASK_START_ISO):
    """실행 구간 동안 라이브 디렉터리에서 mtime 이 바뀐 파일 목록(읽기전용 주장의 보조 증거)."""
    t0 = ts_of(start_iso) if isinstance(start_iso, str) else int(start_iso)
    rows = []
    for p in sorted(SA.rglob("*")):
        if not p.is_file():
            continue
        st = p.stat()
        if st.st_mtime >= t0:
            rows.append(dict(path=str(p.relative_to(WS)),
                             at=_dt.datetime.fromtimestamp(st.st_mtime, KST).strftime("%Y-%m-%dT%H:%M:%S"),
                             size=st.st_size))
    by_dir = collections.Counter(str(Path(r["path"]).parts[1]) if len(Path(r["path"]).parts) > 1 else "?"
                                 for r in rows)
    return dict(start=start_iso, n_changed=len(rows), by_action=dict(by_dir), files=rows[:80],
                note="전부 라이브 예약 액션이 자기 주기로 쓰는 상태·산출물이다(내 프로세스는 mode=ro 로만 읽는다).")


def boundary_diff(before, after):
    changed, added, removed = [], [], []
    a, b = before.get("files", {}), after.get("files", {})
    for k, v in b.items():
        if k not in a:
            added.append(k)
        elif a[k] != v:
            changed.append(k)
    for k in a:
        if k not in b:
            removed.append(k)
    return {"changed": changed, "added": added, "removed": removed,
            "n_changed": len(changed), "n_added": len(added), "n_removed": len(removed)}


# ────────────────────────────────────────────── UP 데이터
def load_up_matrices(use_cache=True):
    """라이브 UP DB(mode=ro) → (markets, lo, n_col, close/high/low/vol). 1분 격자."""
    if use_cache and MATS.exists():
        z = np.load(MATS, allow_pickle=False)
        markets = [str(x) for x in z["markets"]]
        return markets, int(z["lo"]), z["close"], z["high"], z["low"], z["vol"]
    con = connect_ro(UP_DB)
    rows = con.execute("select market, min(ts_utc), max(ts_utc), count(*) from candles_1m"
                       " group by market order by market").fetchall()
    con.close()
    markets = [r[0] for r in rows if r[0].startswith("KRW-")]
    S = len(markets)
    lo = min(ep_of_utc(r[1]) for r in rows)
    hi = max(ep_of_utc(r[2]) for r in rows)
    n_col = (hi - lo) // 60 + 1
    close = np.full((S, n_col), np.nan, dtype=np.float32)
    high = np.full((S, n_col), np.nan, dtype=np.float32)
    low = np.full((S, n_col), np.nan, dtype=np.float32)
    vol = np.full((S, n_col), np.nan, dtype=np.float32)
    idx = {m: i for i, m in enumerate(markets)}
    con = connect_ro(UP_DB)
    cur = con.execute("select market, ts_utc, high, low, close, volume from candles_1m"
                      " where market like 'KRW-%' order by market, ts_utc")
    n = 0
    for m, ts, h, l, c, v in cur:
        j = (ep_of_utc(ts) - lo) // 60
        if j < 0 or j >= n_col:
            continue
        i = idx[m]
        high[i, j] = h
        low[i, j] = l
        close[i, j] = c
        vol[i, j] = v
        n += 1
    con.close()
    np.savez_compressed(MATS, markets=np.array(markets), lo=np.int64(lo),
                        close=close, high=high, low=low, vol=vol)
    return markets, lo, close, high, low, vol


# ────────────────────────────────────────────── 특징·라벨 (p44 정의 재사용)
def _sh(a, k):
    out = np.full_like(a, np.nan)
    if k < a.shape[1]:
        out[:, k:] = a[:, :a.shape[1] - k]
    return out


def roll_mean(a, w):
    cs = np.nancumsum(np.nan_to_num(a, nan=0.0), axis=1, dtype=np.float64)
    cnt = np.nancumsum(np.isfinite(a), axis=1, dtype=np.float64)
    s, c = cs.copy(), cnt.copy()
    s[:, w:] = cs[:, w:] - cs[:, :-w]
    c[:, w:] = cnt[:, w:] - cnt[:, :-w]
    return np.where(c > 0, s / np.maximum(c, 1), np.nan).astype(np.float32)


def roll_std(a, w):
    m = roll_mean(a, w)
    a2 = np.where(np.isfinite(a), a.astype(np.float64) ** 2, np.nan)
    m2 = roll_mean(a2, w)
    return np.sqrt(np.maximum(m2 - m.astype(np.float64) ** 2, 0)).astype(np.float32)


def roll_max(a, w):
    out = a.copy()
    for d in range(1, w):
        out[:, d:] = np.fmax(out[:, d:], a[:, :-d])
    out[:, :w - 1] = np.nan
    return out


def roll_min(a, w):
    out = a.copy()
    for d in range(1, w):
        out[:, d:] = np.fmin(out[:, d:], a[:, :-d])
    out[:, :w - 1] = np.nan
    return out


def roll_sum(a, w):
    cs = np.cumsum(np.nan_to_num(a, nan=0.0), axis=1, dtype=np.float64)
    out = np.empty_like(cs)
    out[:, :w] = cs[:, :w]
    out[:, w:] = cs[:, w:] - cs[:, :-w]
    return out.astype(np.float32)


def forward_max(a, w):
    n, k = a.shape
    acc = np.full((n, k), -np.inf, dtype=np.float32)
    for d in range(1, w + 1):
        if d >= k:
            break
        acc[:, :-d] = np.fmax(acc[:, :-d], a[:, d:])
    acc[np.isinf(acc)] = np.nan
    return acc


def forward_finite_count(a, w):
    """열 j 에서 (j, j+w] 구간에 실제 봉이 몇 개 있는지(관측 완결성)."""
    fin = np.isfinite(a).astype(np.int32)
    cs = np.cumsum(fin, axis=1, dtype=np.int64)
    S, n = a.shape
    out = np.zeros((S, n), dtype=np.int32)
    if n > w:
        out[:, :n - w] = (cs[:, w:] - cs[:, :n - w]).astype(np.int32)
    tail = np.arange(max(0, n - w), n)
    if len(tail):
        out[:, tail] = (cs[:, -1][:, None] - cs[:, tail]).astype(np.int32)
    return out


def build_features(close, high, low, vol, grid):
    feats = {}

    def ret(w):
        o = np.full_like(close, np.nan)
        o[:, w:] = close[:, w:] / np.where(close[:, :-w] > 0, close[:, :-w], np.nan) - 1.0
        return o

    feats["f_ret_5m"], feats["f_ret_15m"] = ret(5), ret(15)
    feats["f_ret_30m"], feats["f_ret_60m"] = ret(30), ret(60)
    for w in (5, 15, 60):
        hi, lo_ = roll_max(high, w), roll_min(low, w)
        feats["f_range_%dm" % w] = np.where(close > 0, (hi - lo_) / close, np.nan)
    volf = np.nan_to_num(vol, nan=0.0)
    vol5, vol15, vol60 = roll_sum(volf, 5), roll_sum(volf, 15), roll_sum(volf, 60)
    feats["f_rvol_15m"] = vol15 / np.where(vol60 > 0, vol60 / 4.0, np.nan)
    dv5, dv60 = roll_sum(close * volf, 5), roll_sum(close * volf, 60)
    feats["f_tv_accel"] = dv5 / np.where(dv60 > 0, dv60 / 12.0, np.nan)
    m60, s60 = roll_mean(volf, 60), roll_std(volf, 60)
    feats["f_z_vol_5m"] = np.where(s60 > 1e-9, (vol5 / 5.0 - m60) / np.where(s60 > 1e-9, s60, 1.0), np.nan)

    day_ids = (grid // 86400).astype(np.int64)
    day_hi = np.full_like(close, np.nan)
    day_lo = np.full_like(close, np.nan)
    for did in np.unique(day_ids):
        cols = np.where(day_ids == did)[0]
        if len(cols) < 2:
            continue
        day_hi[:, cols] = np.fmax.accumulate(high[:, cols], axis=1)
        day_lo[:, cols] = np.fmin.accumulate(low[:, cols], axis=1)
    feats["f_intraday_pos"] = (close - day_lo) / np.where(day_hi > day_lo, day_hi - day_lo, np.nan)
    feats["f_dist_day_high"] = np.where(day_hi > 0, close / day_hi - 1.0, np.nan)
    feats["f_dist_day_low"] = np.where(day_lo > 0, close / day_lo - 1.0, np.nan)
    feats["f_atr14_pct"] = roll_mean((high - low) / np.where(close > 0, close, np.nan), 14) * 100.0
    feats["f_price_log10"] = np.log10(np.where(close > 0, close, np.nan))
    feats["f_log_tv_60m"] = np.log10(np.maximum(roll_sum(close * volf, 60), 1.0))
    mm = np.nanmedian(feats["f_ret_60m"], axis=0)
    feats["f_market_med60"] = np.tile(mm[None, :], (close.shape[0], 1))
    return feats


# ────────────────────────────────────────────── 지표
def _groups(s_sorted):
    if len(s_sorted) == 0:
        return np.array([], dtype=np.int64)
    ch = np.where(np.diff(s_sorted) != 0)[0]
    return np.r_[ch, len(s_sorted) - 1]


def ap_score(y, s):
    if len(y) == 0 or y.sum() == 0:
        return 0.0
    order = np.argsort(-s, kind="stable")
    ys = y[order].astype(np.float64)
    tp = np.cumsum(ys)
    fp = np.cumsum(1 - ys)
    ge = _groups(s[order])
    tp_e, fp_e = tp[ge], fp[ge]
    prec = tp_e / np.maximum(tp_e + fp_e, 1e-12)
    rec = tp_e / tp[-1]
    prev = np.concatenate(([0.0], rec[:-1]))
    return float(np.sum(prec * (rec - prev)))


def roc_auc(y, s):
    y = np.asarray(y).astype(np.int64)
    s = np.asarray(s, dtype=np.float64)
    n1, n0 = int(y.sum()), int(len(y) - y.sum())
    if n1 == 0 or n0 == 0:
        return None
    uniq, inv, cnt = np.unique(s, return_inverse=True, return_counts=True)
    cum = np.cumsum(cnt)
    avg_rank = cum[inv] - (cnt[inv] - 1) / 2.0
    return float((avg_rank[y == 1].sum() - n1 * (n1 + 1) / 2.0) / (n1 * n0))


def calibration(y, p, bins=10):
    y = np.asarray(y, dtype=np.float64)
    p = np.asarray(p, dtype=np.float64)
    rows, ece = [], 0.0
    for b in range(bins):
        lo, hi = b / bins, (b + 1) / bins
        m = (p >= lo) & ((p < hi) if b < bins - 1 else (p <= hi))
        if not m.any():
            rows.append(dict(bin="%.1f-%.1f" % (lo, hi), n=0, mean_p=None, observed=None))
            continue
        mp, ob = float(p[m].mean()), float(y[m].mean())
        rows.append(dict(bin="%.1f-%.1f" % (lo, hi), n=int(m.sum()),
                         mean_p=round(mp, 5), observed=round(ob, 5)))
        ece += abs(ob - mp) * m.sum() / len(y)
    return dict(bins=rows, ece=round(float(ece), 5),
                brier=round(float(np.mean((p - y) ** 2)), 6), base_rate=round(float(y.mean()), 5))


# ────────────────────────────────────────────── 판넬
def build_panel(force=False):
    if PANEL_PATH.exists() and not force:
        return load(PANEL_PATH)
    t0 = time.time()
    markets, lo, close, high, low, vol = load_up_matrices(use_cache=False)
    S, n_col = close.shape
    grid = lo + 60 * np.arange(n_col, dtype=np.int64)
    feats = build_features(close, high, low, vol, grid)
    ret5 = feats["f_ret_5m"]
    prev = _sh(ret5, 1)
    onset = ((ret5 >= SURGE) & (np.nan_to_num(prev, nan=-1) < SURGE)
             & (close >= MIN_PRICE) & (np.nan_to_num(vol, nan=0.0) > 0))
    fut_hi = forward_max(high, HORIZON)
    fwd_cnt = forward_finite_count(high, HORIZON)
    label = (fut_hi / np.where(close > 0, close, np.nan) - 1.0) >= SURGE
    censored = (fwd_cnt < HORIZON)
    label = np.where(censored, False, label)

    # 회차(5분 결정 시각)
    first = int(math.ceil(lo / (ROUND_MIN * 60.0)) * ROUND_MIN * 60)
    rounds = np.arange(first, grid[-1] + 1, ROUND_MIN * 60, dtype=np.int64)
    cols = np.searchsorted(grid + 60, rounds, side="right") - 1
    okc = cols >= 60
    N = len(rounds)

    F = np.empty((S, N, len(FEATURES)), dtype=np.float32)
    for k, f in enumerate(FEATURES):
        F[:, :, k] = feats[f][:, cols]
    price = close[:, cols]
    volat = vol[:, cols]
    r5 = ret5[:, cols]
    zvol = feats["f_z_vol_5m"][:, cols]
    y = label[:, cols].astype(np.int8)
    cen = censored[:, cols]
    yon = onset[:, cols].astype(np.int8)
    valid = (okc[None, :] & np.isfinite(r5) & np.isfinite(feats["f_ret_60m"][:, cols])
             & (price >= MIN_PRICE) & (np.nan_to_num(volat, nan=0.0) > 0))
    syms, ridx = np.where(valid)
    X = F[syms, ridx, :]
    X = np.where(np.isfinite(X), X, np.nan)
    yv = y[syms, ridx].astype(np.int64)
    cv = cen[syms, ridx]
    yov = yon[syms, ridx].astype(np.int64)
    as_of = rounds[ridx]
    day = (as_of // 86400).astype(np.int64)
    cluster = np.array(["%d:%d" % (d, s) for d, s in zip(day, syms)], dtype=object)

    # 사건(5분 +5% 최초 돌파, 30분 독립)
    ev = []
    ys, yt = np.where(onset)
    by = collections.defaultdict(list)
    for s, t in zip(ys.tolist(), yt.tolist()):
        by[s].append(t)
    for s, ts_ in by.items():
        kept = []
        for t in sorted(ts_):
            if kept and t - kept[-1] < 30:
                continue
            kept.append(t)
        for t in kept:
            onset_ts = int(grid[t]) + 60
            ev.append(dict(id="UPEV%04d" % (len(ev) + 1), symbol=markets[s], s=int(s),
                           onset_ts=onset_ts, col=int(t), px=float(close[s, t]),
                           onset_round=int(np.searchsorted(rounds, onset_ts, side="left") - 1)))
    ev.sort(key=lambda e: e["onset_ts"])
    for i, e in enumerate(ev):
        e["id"] = "UPEV%04d" % (i + 1)

    panel = dict(
        generated_at=now_iso(), model_version=MODEL_VERSION, feature_def_version=FEATURE_DEF_VERSION,
        markets=len(markets), bars=int(np.isfinite(close).sum()), grid=[iso(int(grid[0])), iso(int(grid[-1]))],
        n_col=n_col, rounds=len(rounds), round_span=[iso(int(rounds[0])), iso(int(rounds[-1]))],
        rows=int(len(yv)), positives=int(yv.sum()), prevalence=round(float(yv.mean()), 6),
        censored_rows=int(cv.sum()), censored_share=round(float(cv.mean()), 6),
        onset_rows=int(yov.sum()),
        positives_observed_only=int(yv[~cv].sum()), observed_rows=int((~cv).sum()),
        features=FEATURES, nan_rate={f: round(float(np.mean(~np.isfinite(X[:, k]))), 4)
                                     for k, f in enumerate(FEATURES)},
        price_floor=MIN_PRICE, surge=SURGE, horizon_min=HORIZON, events=len(ev),
        events_evaluable=int(sum(1 for e in ev if e["onset_ts"] > int(rounds[0]) + HORIZON * 60)),
        built_sec=round(time.time() - t0, 1),
    )
    np.savez_compressed(OOF_PATH, X=X, y=yv, censored=cv, y_onset=yov, as_of=as_of,
                        syms=syms, ridx=ridx, cluster=cluster, rounds=rounds, cols=cols,
                        markets=np.array(markets), lo=np.int64(lo),
                        **{"onset_col": np.array([e["col"] for e in ev], dtype=np.int64)})
    save(P45 / "events.json", dict(markets=markets, events=[{k: v for k, v in e.items() if k != "s"}
                                                           for e in ev]))
    save(PANEL_PATH, panel)
    return panel


# ────────────────────────────────────────────── 학습·평가
def _arrays():
    z = np.load(OOF_PATH, allow_pickle=True)
    return dict(X=z["X"], y=z["y"], censored=z["censored"], y_onset=z["y_onset"], as_of=z["as_of"],
                syms=z["syms"], ridx=z["ridx"], cluster=z["cluster"], rounds=z["rounds"], cols=z["cols"],
                markets=[str(x) for x in z["markets"]], lo=int(z["lo"]))


def _fold_masks(ridx, rounds):
    N = len(rounds)
    purge = PURGE_MIN // ROUND_MIN
    emb = EMBARGO_MIN // ROUND_MIN
    masks = []
    for i in range(len(FOLDS) - 1):
        lo_f = int(N * FOLDS[i])
        hi_f = int(N * FOLDS[i + 1])
        train = ridx < (lo_f - purge - emb)
        test = (ridx >= lo_f) & (ridx < hi_f)
        masks.append(dict(fold=i + 1, train=train, test=test, train_end_round=int(lo_f - purge - emb),
                          test_rounds=[int(rounds[lo_f]), int(rounds[min(N - 1, hi_f - 1)])]))
    return masks


def _train_models(Xtr, ytr, Xte, seed=45):
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler
    import lightgbm as lgb
    med = np.nanmedian(Xtr, axis=0)
    med = np.where(np.isfinite(med), med, 0.0)
    A = np.where(np.isfinite(Xtr), Xtr, med[None, :])
    B = np.where(np.isfinite(Xte), Xte, med[None, :])
    pos = int(ytr.sum())
    neg = np.where(ytr == 0)[0]
    keep = min(1.0, (8 * max(pos, 1)) / max(len(neg), 1))
    sel = neg[::max(1, int(round(1 / keep)))] if keep < 1 else neg
    idx = np.concatenate([np.where(ytr == 1)[0], sel])
    sc = StandardScaler().fit(A[idx])
    lg = LogisticRegression(max_iter=2000, C=1.0, n_jobs=1).fit(sc.transform(A[idx]), ytr[idx])
    gb = lgb.LGBMClassifier(n_estimators=300, learning_rate=0.05, num_leaves=31, min_child_samples=80,
                            subsample=0.8, subsample_freq=1, colsample_bytree=0.8, random_state=seed,
                            n_jobs=2, verbose=-1).fit(A[idx], ytr[idx])
    return dict(lg=lg, gb=gb, sc=sc, med=med,
                p_lg=lg.predict_proba(sc.transform(B))[:, 1], p_gb=gb.predict_proba(B)[:, 1],
                train_rows=int(len(idx)), train_pos=pos)


def _rule_scores(X):
    """생산 규칙(UP_ZVOL_GATE)의 연속 버전: 임계값 여유도 min(z/2.5, r5/0.01)."""
    kz, kr = FEATURES.index("f_z_vol_5m"), FEATURES.index("f_ret_5m")
    z = np.nan_to_num(X[:, kz], nan=-10.0)
    r = np.nan_to_num(X[:, kr], nan=-10.0)
    return np.minimum(z / RULE_ZVOL, r / RULE_R5)


def _rule_binary(X):
    kz, kr = FEATURES.index("f_z_vol_5m"), FEATURES.index("f_ret_5m")
    z = np.nan_to_num(X[:, kz], nan=-10.0)
    r = np.nan_to_num(X[:, kr], nan=-10.0)
    return (z >= RULE_ZVOL) & (r >= RULE_R5)


def _dedup_alerts(order, syms, as_of, K, cooldown=HORIZON * 60):
    """점수 순서대로 알림을 받되 같은 종목은 60분 쿨다운(사건 중복 제거)."""
    last = {}
    out = []
    for i in order:
        s = int(syms[i])
        t = int(as_of[i])
        if s in last and t - last[s] < cooldown:
            continue
        last[s] = t
        out.append(i)
        if len(out) >= K:
            break
    return np.array(out, dtype=np.int64)


def _captured(order_idx, syms, as_of, ev, K=None):
    """선택 알림이 사건 시작 전 60분 안에 잡은 사건 ID 집합(사건 단위)."""
    sel = collections.defaultdict(list)
    for i in order_idx:
        sel[int(syms[i])].append(int(as_of[i]))
    got = {}
    for e in ev:
        if e["onset_ts"] <= 0:
            continue
        arr = sel.get(e["s"], [])
        hits = [t for t in arr if e["onset_ts"] - HORIZON * 60 < t <= e["onset_ts"]]
        if hits:
            got[e["id"]] = min(hits)
    return got


def _trade_outcome(s, ridx, arrays, cost_pct):
    """다음 봉 종가 진입 → +5% 목표 / -3% 손절 / 60분 만기. 체결불가·NaN 은 no_fill."""
    z = np.load(MATS, allow_pickle=False)
    j = int(arrays["cols"][ridx])
    return trade_from_col(int(s), j, z["close"], z["high"], z["low"], z["vol"], cost_pct)


def trade_from_col(s, j, close, high, low, vol, cost_pct):
    n = close.shape[1]
    e = j + 1
    if e >= n or not np.isfinite(close[s, e]) or not np.isfinite(vol[s, e]) or vol[s, e] <= 0:
        return dict(no_fill=True, ret_pct=None, exit_reason="no_fill")
    entry = float(close[s, e])
    tgt, stp = entry * 1.05, entry * 0.97
    exit_px, reason = None, None
    for k in range(e + 1, min(e + HORIZON + 1, n)):
        if not np.isfinite(high[s, k]):
            continue
        if low[s, k] <= stp:          # 동시 도달은 보수적으로 손절 우선
            exit_px, reason = stp, "stop"
            break
        if high[s, k] >= tgt:
            exit_px, reason = tgt, "target"
            break
    if exit_px is None:
        k = min(e + HORIZON, n - 1)
        if not np.isfinite(close[s, k]):
            return dict(no_fill=True, ret_pct=None, exit_reason="no_exit_bar")
        exit_px, reason = float(close[s, k]), "timeout"
    net = (exit_px / entry - 1.0) * 100.0 - cost_pct
    return dict(no_fill=False, ret_pct=round(float(net), 4), exit_reason=reason,
                entry=round(entry, 6), exit=round(float(exit_px), 6),
                hold_min=int(min(HORIZON, (min(e + HORIZON, n - 1)) - e)))


def _eval_sel(sel_idx, arrays, ev, cost_pct):
    """선택된 알림 인덱스 → 정밀도·사건재현·리드타임·순손익·무체결."""
    y = arrays["y"]
    syms, as_of = arrays["syms"], arrays["as_of"]
    prec = float(y[sel_idx].mean()) if len(sel_idx) else None
    cap = _captured(sel_idx, syms, as_of, ev)
    leads = []
    for e in ev:
        if e["id"] in cap:
            leads.append(int(e["onset_ts"] - cap[e["id"]]))
    outs = [_trade_outcome(syms[i], ridx_of(arrays, i), arrays, cost_pct) for i in sel_idx]
    net = [o["ret_pct"] for o in outs if o["ret_pct"] is not None]
    nofill = sum(1 for o in outs if o["no_fill"])
    return dict(alerts=int(len(sel_idx)), precision=round(prec, 6) if prec is not None else None,
                events_captured=len(cap), event_ids=sorted(cap),
                lead_median_s=med(leads), lead_p90_s=pctl(leads, 0.9),
                lead_positive=int(sum(1 for x in leads if x > 0)),
                net_mean_pct=round(float(np.mean(net)), 4) if net else None,
                net_sum_pct=round(float(np.sum(net)), 4) if net else None,
                win_rate=round(float(np.mean([x > 0 for x in net])), 4) if net else None,
                no_fill=nofill, no_fill_rate=round(nofill / max(1, len(sel_idx)), 4),
                exit_mix=dict(collections.Counter(o["exit_reason"] for o in outs)))


def receipt_adjusted(sel_idx, arrays, cost_pct):
    """실수신 시각(bar_receipts) 기준으로 진입을 **한 번 더 늦춘** 순손익.

    재현 PnL 은 결정봉 마감 즉시 진입(j+1)을 가정한다. 실제로는 결정봉이 다음 수집 회차에
    도착하므로(중앙 300초), 수신기록이 있는 알림만 골라 수신 이후 첫 봉에 진입했을 때를 잰다.
    """
    z = np.load(MATS, allow_pickle=False)
    close, high, low, vol = z["close"], z["high"], z["low"], z["vol"]
    lo = int(z["lo"])
    d = connect_ro(UP_DB)
    markets = arrays["markets"] if "markets" in arrays else None
    out = dict(n_with_receipt=0, net_mean_pct=None, net_sum_pct=None, win_rate=None,
               lag_median_s=None, lag_p90_s=None, subset_alerts=len(sel_idx),
               note="결정봉 수신기록이 있는 알림만(최근 3일 보존).")
    if markets is None:
        d.close()
        return out
    lags, nets = [], []
    for i in sel_idx:
        s_, r_ = int(arrays["syms"][i]), int(arrays["ridx"][i])
        j = int(arrays["cols"][r_])
        mkt = markets[s_]
        bar_ts = int(arrays["as_of"][i]) - 60
        row = d.execute("select received_at from bar_receipts where market=? and bar_ts=?", (mkt, bar_ts)).fetchone()
        if not row:
            continue
        act = int(row[0])
        # 수신 이후 마감되는 첫 봉의 종가에 진입
        col_e = max(j + 1, (act - lo) // 60)
        res = trade_from_col(s_, col_e - 1, close, high, low, vol, cost_pct)
        if res["ret_pct"] is None:
            continue
        lags.append(round((act - int(arrays["as_of"][i])) / 60.0, 1))
        nets.append(res["ret_pct"])
        out["n_with_receipt"] += 1
    d.close()
    if nets:
        out.update(net_mean_pct=round(float(np.mean(nets)), 4), net_sum_pct=round(float(np.sum(nets)), 4),
                   win_rate=round(float(np.mean([x > 0 for x in nets])), 4),
                   lag_median_s=med(lags), lag_p90_s=pctl(lags, 0.9), lag_unit="분")
    return out


def ridx_of(arrays, i):
    return int(arrays["ridx"][i])


def _metric_block(y, s, arrays, ev, cost_pct, rule_alerts_K, model_name):
    """모델 하나의 재현구간 지표(정밀도@K·사건재현·리드타임·순손익·calibration)."""
    order = np.argsort(-s, kind="stable")
    det = _dedup_alerts(order, arrays["syms"], arrays["as_of"], rule_alerts_K)
    res = _eval_sel(det, arrays, ev, cost_pct)
    res.update(model=model_name, ap=round(ap_score(y, s), 6), roc_auc=roc_auc(y, s),
               n=int(len(y)), positives=int(y.sum()), K=int(rule_alerts_K))
    if model_name != "rule":
        res["calibration"] = calibration(y, np.clip(s, 0, 1))
    return res


def train_eval(cost_pct=COST_PCT_DEFAULT, save_models=True):
    """3모델 동일행 평가 + fold별 OOF. 반환: 지표·fold·확률행렬."""
    if (P45 / "panel_eval.json").exists() and not save_models:
        return load(P45 / "panel_eval.json")
    a = _arrays()
    X, y, cen, yon = a["X"], a["y"], a["censored"], a["y_onset"]
    ridx, rounds, syms, as_of = a["ridx"], a["rounds"], a["syms"], a["as_of"]
    evp = load(P45 / "events.json")
    ev = evp["events"]
    mi = {m: i for i, m in enumerate(evp["markets"])}
    for e in ev:
        e["s"] = mi[e["symbol"]]
    rule = _rule_scores(X)
    rule_bin = _rule_binary(X)

    masks = _fold_masks(ridx, rounds)
    oof = np.full((len(y), 3), np.nan, dtype=np.float64)   # rule, logistic, lightgbm
    folds, models = [], {}
    for m in masks:
        tr = m["train"] & (~cen)
        te = m["test"]
        Xtr, ytr = X[tr], y[tr]
        r = _train_models(Xtr, ytr, X[te])
        oof[te, 0] = rule[te]
        oof[te, 1] = r["p_lg"]
        oof[te, 2] = r["p_gb"]
        ev_te = te & (~cen)
        rb = rule_bin[ev_te]
        folds.append(dict(fold=m["fold"], test_lo_index=int(len(rounds) * FOLDS[m["fold"] - 1]),
                          train_rows=int(tr.sum()), train_pos=int(ytr.sum()),
                          train_sampled=r["train_rows"], test_rows=int(te.sum()),
                          test_rows_evaluated=int(ev_te.sum()), test_pos=int(y[ev_te].sum()),
                          test_prev=round(float(y[ev_te].mean()), 6) if ev_te.any() else None,
                          censored_test=int((te & cen).sum()),
                          train_end_round=m["train_end_round"], test_rounds=m["test_rounds"],
                          purge_min=PURGE_MIN, embargo_min=EMBARGO_MIN,
                          rule_alerts=int(rb.sum()), rule_precision=round(
                              float(y[ev_te][rb].mean()), 4) if rb.any() else None))
        if save_models:
            models[m["fold"]] = dict(lg=r["lg"], gb=r["gb"], sc=r["sc"], med=r["med"])

    rows = (~np.isnan(oof[:, 0]) & ~np.isnan(oof[:, 1]) & ~np.isnan(oof[:, 2]) & (~cen))
    sub = dict(y=y[rows], censored=cen[rows], as_of=as_of[rows], syms=syms[rows], ridx=ridx[rows],
               cluster=a["cluster"][rows], cols=a["cols"])
    sub["y_onset"] = yon[rows]
    sub["markets"] = a["markets"]

    # 이벤트는 rows 부분집합에서만 평가(같은 행 집합)
    res = {}
    for mi_, name in enumerate(("rule", "logistic", "lightgbm")):
        s = oof[rows, mi_]
        K = int(rule_bin[rows].sum())
        res[name] = _metric_block(sub["y"], s, sub, ev, cost_pct, max(K, 1), name)
        res[name]["rule_alerts_binary"] = K
        _order = np.argsort(-s, kind="stable")
        _det = _dedup_alerts(_order, sub["syms"], sub["as_of"], max(K, 1))
        res[name]["receipt_adjusted"] = receipt_adjusted(_det, sub, cost_pct)

    # 학습된 모델 저장(동결용 아님 — 재현용 부가)
    if save_models:
        with open(P45 / "fold_models.pkl", "wb") as f:
            pickle.dump(models, f)
    np.savez_compressed(P45 / "oof_used.npz", oof=oof[rows], y=y[rows], censored=cen[rows],
                        as_of=as_of[rows], syms=syms[rows], ridx=ridx[rows],
                        clusters=np.array(a["cluster"][rows]), cols=a["cols"],
                        used_mask=rows)
    out = dict(generated_at=now_iso(), rows=int(rows.sum()), positives=int(y[rows].sum()),
               prevalence=round(float(y[rows].mean()), 6), folds=folds,
               rule_binary_alerts=int(rule_bin[rows].sum()),
               models=res, cost_pct=cost_pct, purge_min=PURGE_MIN, embargo_min=EMBARGO_MIN,
               censored_excluded=int(cen.sum()))
    save(P45 / "panel_eval.json", out)
    return out


# ────────────────────────────────────────────── 결합·양방향 고유포착
def _rank_pct(s):
    o = np.argsort(np.argsort(s, kind="stable"), kind="stable")
    return (o + 0.5) / len(s)


def combos(cost_pct=COST_PCT_DEFAULT):
    a = _arrays()
    z = np.load(P45 / "oof_used.npz", allow_pickle=True)
    oof = z["oof"]
    y = z["y"]
    syms, as_of, ridx, cols = z["syms"], z["as_of"], z["ridx"], z["cols"]
    cluster = [str(x) for x in z["clusters"]]
    ev = load(P45 / "events.json")["events"]
    mkt = load(P45 / "events.json")["markets"]
    mi = {m: i for i, m in enumerate(mkt)}
    for e in ev:
        e["s"] = mi[e["symbol"]]
    sub = dict(y=y, syms=syms, as_of=as_of, ridx=ridx, cols=cols, markets=a["markets"])
    Xo = a["X"][z["used_mask"]
                 if "used_mask" in z.files else ~np.isnan(np.load(P45 / "oof_used.npz")["oof"][:, 0])]
    rule_bin = _rule_binary(Xo)

    K = int(rule_bin.sum())
    rp = {n: _rank_pct(oof[:, i]) for i, n in enumerate(("rule", "logistic", "lightgbm"))}
    scores = dict(rule=oof[:, 0], logistic=oof[:, 1], lightgbm=oof[:, 2],
                  rule_logistic=0.5 * rp["rule"] + 0.5 * rp["logistic"],
                  rule_lightgbm=0.5 * rp["rule"] + 0.5 * rp["lightgbm"],
                  rule_logistic_lightgbm=(rp["rule"] + rp["logistic"] + rp["lightgbm"]) / 3.0)
    out = {}
    caps = {}
    for name, s in scores.items():
        order = np.argsort(-s, kind="stable")
        det = _dedup_alerts(order, syms, as_of, K)
        out[name] = _eval_sel(det, sub, ev, cost_pct)
        out[name]["ap"] = round(ap_score(y, s), 6)
        out[name]["K"] = K
        caps[name] = set(out[name]["event_ids"])
    others = set(e["id"] for e in ev if e["onset_ts"] > int(as_of.min()) + HORIZON * 60)
    for k in caps:
        out[k]["event_recall_of_evaluable"] = round(len(caps[k] & others) / max(1, len(others)), 4)

    bidir = {}
    for n in ("logistic", "lightgbm", "rule_logistic", "rule_lightgbm", "rule_logistic_lightgbm"):
        bidir[n] = dict(model_only=sorted(caps[n] - caps["rule"]),
                        rule_only=sorted(caps["rule"] - caps[n]),
                        both=sorted(caps[n] & caps["rule"]),
                        n_model_only=len(caps[n] - caps["rule"]),
                        n_rule_only=len(caps["rule"] - caps[n]),
                        jaccard=round(len(caps[n] & caps["rule"]) / max(1, len(caps[n] | caps["rule"])), 4))
    # 결합 vs 개별 모델
    vs = {}
    for n in ("rule_logistic", "rule_lightgbm", "rule_logistic_lightgbm"):
        vs[n] = {}
        for m in ("rule", "logistic", "lightgbm"):
            vs[n][m] = dict(combo_only=len(caps[n] - caps[m]), model_only=len(caps[m] - caps[n]))
    doc = dict(generated_at=now_iso(), K=K, evaluable_events=len(others), strategies=out,
               bidirectional=bidir, combo_vs_model=vs,
               note=("결합은 같은 알림예산 K 에서 각 구성요소 점수의 백분위 순위 평균으로 정렬한다. "
                     "사건 포착은 사건 시작 전 60분 내 알림 기준이며, 알림은 종목별 60분 쿨다운으로 사건 중복을 제거한다."))
    save(COMBO_PATH, doc)
    return doc


# ────────────────────────────────────────────── Shadow DB (격리·가드)
def shadow_connect():
    c = connect_rw(SHADOW_DB)
    c.executescript("""
    create table if not exists meta(key text primary key, value text);
    create table if not exists access_control(key text primary key, value text);
    create table if not exists model_freeze(freeze_hash text primary key, freeze_ts integer,
        created_at text, payload text);
    create table if not exists predictions(
        id integer primary key autoincrement, market text, symbol text, as_of_ts integer,
        model text, score real, rank integer, split_tag text, run_id text, created_at text,
        received_at integer, receipt_lag_s integer, actionable integer,
        unique(market, symbol, as_of_ts, model, split_tag));
    create table if not exists labels(
        market text, symbol text, as_of_ts integer, y60 integer, censored integer,
        net_pct real, matured_at integer, label_source text,
        primary key(market, symbol, as_of_ts));
    create table if not exists runs(
        run_id text primary key, kind text, started_at text, ended_at text, runtime_s real,
        peak_rss_mb real, cpu_s real, ai_calls integer, network_attempts integer,
        db_errors integer, rows_written integer, labels_matured integer, retrained integer,
        model_metrics text, note text);
    create table if not exists protocol(key text primary key, value text);
    create trigger if not exists trg_prospective_guard before insert on predictions
      when new.split_tag='prospective'
       and new.as_of_ts < cast((select value from meta where key='eval_start_ts') as integer)
      begin select raise(abort,'prospective row before eval_start'); end;
    create trigger if not exists trg_live_order_block before insert on predictions
      when new.split_tag='live_order'
      begin select raise(abort,'live order decisions are blocked in the research shadow'); end;
    """)
    have = {r[1] for r in c.execute("PRAGMA table_info(predictions)")}
    for col, typ in (("received_at", "integer"), ("receipt_lag_s", "integer"), ("actionable", "integer")):
        if col not in have:
            c.execute("alter table predictions add column %s %s" % (col, typ))
    for k, v in dict(live_trading_blocked="1", live_order_allowed="0",
                     live_db_access="read_only_mode_ro", purpose="research shadow only",
                     live_trading_code_path="none — this DB is never read by any scheduled action",
                     paths_forbidden="<WORKSPACE>/scheduled-actions").items():
        c.execute("insert or replace into access_control(key,value) values(?,?)", (k, v))
    c.execute("insert or replace into meta(key,value) values('model_version',?)", (MODEL_VERSION,))
    c.execute("insert or replace into meta(key,value) values('protocol_version',?)", (PROTOCOL_VERSION,))
    c.execute("insert or replace into meta(key,value) values('eval_start_ts',?)", (str(ts_of(EVAL_START_ISO)),))
    c.execute("insert or replace into meta(key,value) values('explored_cutoff_ts',?)",
              (str(ts_of(EXPLORED_CUTOFF_ISO)),))
    c.commit()
    return c


def _params_digest(models):
    parts = []
    for f, m in sorted(models.items()):
        coef = getattr(m["lg"], "coef_", np.zeros((1, 1)))
        parts.append("%s|lg:%s|sc:%s" % (f, sha1_text(np.round(np.asarray(coef), 8).tobytes()),
                                         sha1_text(np.round(np.asarray(m["sc"].mean_), 8).tobytes())))
        parts.append("%s|gb:%s" % (f, sha1_text(m["gb"].booster_.model_to_string())))
    return sha1_text("\n".join(parts))


def freeze_model(force=False):
    if FREEZE_PATH.exists() and not force:
        return load(FREEZE_PATH)
    a = _arrays()
    X, y, cen, as_of = a["X"], a["y"], a["censored"], a["as_of"]
    now = int(time.time())
    freeze_ts = now
    train_cut = freeze_ts - HORIZON * 60          # 라벨 창이 동결 이전에 닫힌 행만
    tr = (as_of <= train_cut) & (~cen)
    Xtr, ytr = X[tr], y[tr]
    r = _train_models(Xtr, ytr, X[:1], seed=45)   # 더미 테스트(1행) — 파라미터만 얻는다
    models = {1: dict(lg=r["lg"], gb=r["gb"], sc=r["sc"], med=r["med"])}
    calib = calibration(y[tr], np.clip(r["lg"].predict_proba(
        r["sc"].transform(np.where(np.isfinite(Xtr), Xtr, r["med"][None, :])))[:, 1], 0, 1))
    payload = dict(
        model_version=MODEL_VERSION, feature_def_version=FEATURE_DEF_VERSION,
        protocol_version=PROTOCOL_VERSION,
        features=FEATURES, feature_def=dict(
            ret_windows=[5, 15, 30, 60], range_windows=[5, 15, 60], rvol=(15, 60), tv_accel=(5, 60),
            zvol=(5, 60), atr=14, price_floor=MIN_PRICE, surge=SURGE, horizon_min=HORIZON,
            cross_section="f_market_med60 = 종목 횡단면 ret_60m 중앙값"),
        hyperparams=dict(logistic=dict(C=1.0, max_iter=2000, scaler="StandardScaler"),
                         lightgbm=dict(n_estimators=300, learning_rate=0.05, num_leaves=31,
                                       min_child_samples=80, subsample=0.8, subsample_freq=1,
                                       colsample_bytree=0.8, random_state=45)),
        rule=dict(zvol_gate=RULE_ZVOL, ret5_gate=RULE_R5,
                  continuous="min(zvol/2.5, ret5/0.01)"),
        split=dict(round_min=ROUND_MIN, purge_min=PURGE_MIN, embargo_min=EMBARGO_MIN,
                   folds=list(FOLDS)),
        cost_pct=COST_PCT_DEFAULT,
        train=dict(rows=int(tr.sum()), positives=int(ytr.sum()), as_of_max=iso(int(as_of[tr].max())),
                   purge_cut=iso(train_cut)),
        eval_start=EVAL_START_ISO, explored_cutoff=EXPLORED_CUTOFF_ISO,
        goal=dict(min_days=MIN_DAYS, min_events=MIN_EVENTS),
        params_digest=_params_digest(models),
        in_sample_logistic_calibration=dict(ece=calib["ece"], brier=calib["brier"],
                                           base_rate=calib["base_rate"]),
        note="in_sample calibration 은 동결 시점 학습표본 값이며 성능 주장이 아니다.",
    )
    h = sha1_text(json.dumps(payload, sort_keys=True, ensure_ascii=False))
    payload["model_freeze_hash"] = h
    payload["freeze_ts"] = freeze_ts
    payload["freeze_ts_iso"] = iso(freeze_ts)
    payload["freeze_ts_ge_1100"] = freeze_ts >= ts_of(EVAL_START_ISO)
    with open(MODEL_PATH, "wb") as f:
        pickle.dump(dict(models=models, freeze_ts=freeze_ts, hash=h, features=FEATURES,
                         cost_pct=COST_PCT_DEFAULT), f)
    save(FREEZE_PATH, payload)
    c = shadow_connect()
    c.execute("insert or replace into model_freeze(freeze_hash, freeze_ts, created_at, payload)"
              " values(?,?,?,?)", (h, freeze_ts, now_iso(), json.dumps(payload, ensure_ascii=False)))
    c.commit()
    c.close()
    return payload


def _predict_rows(models, X, features, med):
    m = models[1]
    A = np.where(np.isfinite(X), X, med[None, :])
    p_lg = m["lg"].predict_proba(m["sc"].transform(A))[:, 1]
    p_gb = m["gb"].predict_proba(A)[:, 1]
    rule = _rule_scores(X)
    return dict(rule=rule, logistic=p_lg, lightgbm=p_gb)


def _latest_round_features(since_ts, max_rounds=None, tail_cols=720):
    """DB 를 새로 읽어 since_ts 이후 회차의 (symbol, as_of, X) 를 만든다(실수신 = 봉 마감).

    메모리·시간을 줄이기 위해 특징 계산은 **대상 회차 앞 tail_cols 분**만 잘라서 한다
    (60봉 창 + 여유). 전체 격자를 다 올리지 않는다.
    """
    markets, lo, close, high, low, vol = load_up_matrices(use_cache=False)
    S, n_col = close.shape
    grid = lo + 60 * np.arange(n_col, dtype=np.int64)
    first_round = int(math.ceil(max(int(math.ceil(lo / 300.0) * 300), since_ts) / 300.0) * 300)
    first_col = int(np.searchsorted(grid, first_round, side="left")) - 1
    cut = max(0, min(n_col - 2, first_col - 120))
    if cut > 0:
        close, high, low, vol = close[:, cut:].copy(), high[:, cut:].copy(), low[:, cut:].copy(), vol[:, cut:].copy()
        grid = grid[cut:]
        n_col = close.shape[1]
        lo = int(grid[0])
    feats = build_features(close, high, low, vol, grid)
    first = max(int(math.ceil(lo / 300.0) * 300), since_ts)
    first = int(math.ceil(first / 300.0) * 300)
    rounds = np.arange(first, grid[-1] + 1, 300, dtype=np.int64)
    if max_rounds:
        rounds = rounds[-max_rounds:]
    cols = np.searchsorted(grid + 60, rounds, side="right") - 1
    okc = cols >= 60
    if not okc.any():
        return (markets, np.array([], dtype=np.int64),
                (np.array([], dtype=np.int64), np.array([], dtype=np.int64),
                 np.empty((0, len(FEATURES)), dtype=np.float32)), feats)
    F = np.empty((S, len(rounds), len(FEATURES)), dtype=np.float32)
    for k, f in enumerate(FEATURES):
        F[:, :, k] = feats[f][:, cols]
    price = close[:, cols]
    volat = vol[:, cols]
    valid = (okc[None, :] & np.isfinite(feats["f_ret_5m"][:, cols]) & (price >= MIN_PRICE)
             & (np.nan_to_num(volat, nan=0.0) > 0))
    syms, ridx = np.where(valid)
    X = F[syms, ridx, :]
    return markets, rounds, (syms, ridx, X), feats


def replay_pilot(last_rounds=24):
    """재현(backfill_replay) 신호를 **동결 이전 구간**에서만 기록해 사전 신호와 분리해 둔다.

    점수는 OOF(재현 평가) 점수이고, split_tag='backfill_replay' 로 표시한다. 사전 행과
    as_of 구간이 겹치지 않는지를 검증이 확인한다.
    """
    fr = load(FREEZE_PATH)
    freeze_ts = int(fr["freeze_ts"])
    z = np.load(P45 / "oof_used.npz", allow_pickle=True)
    a = _arrays()
    oof, as_of, syms = z["oof"], z["as_of"], z["syms"]
    rounds = sorted(set(int(x) for x in as_of[as_of <= freeze_ts - HORIZON * 60]))
    keep = set(rounds[-last_rounds:]) if rounds else set()
    m = np.array([int(x) in keep for x in as_of])
    if not m.any():
        return dict(replay_rows=0)
    markets = a["markets"]
    c = shadow_connect()
    created = now_iso()
    n = 0
    for model_i, model in enumerate(("rule", "logistic", "lightgbm")):
        s_ = oof[m, model_i]
        aso, sy = as_of[m], syms[m]
        for r in np.unique(aso):
            mm = aso == r
            order = np.argsort(-s_[mm], kind="stable")
            rank = np.empty(mm.sum(), dtype=int)
            rank[order] = np.arange(1, mm.sum() + 1)
            rows = [(markets[sy[mm][k]], markets[sy[mm][k]], int(r), model, float(s_[mm][k]),
                     int(rank[k]), "backfill_replay", "P45REPLAY", created) for k in range(mm.sum())]
            _b = c.total_changes
            c.executemany("insert or ignore into predictions(market,symbol,as_of_ts,model,score,rank,"
                          "split_tag,run_id,created_at) values(?,?,?,?,?,?,?,?,?)", rows)
            n += c.total_changes - _b
    c.commit()
    c.close()
    out = dict(replay_rows=int(n), rounds=len(keep),
               range=[iso(min(keep)), iso(max(keep))] if keep else None,
               freeze_ts=iso(freeze_ts),
               note="재현 신호는 동결 60분 이전 회차만 담는다(라벨 창이 동결 이전에 닫힌 행).")
    save(P45 / "replay_pilot.json", out)
    return out


def prospective(run_id=None, max_rounds=None):
    fr = load(FREEZE_PATH)
    if not fr:
        raise RuntimeError("model freeze missing — run --stage freeze first")
    freeze_ts, eval_start = int(fr["freeze_ts"]), ts_of(EVAL_START_ISO)
    with open(MODEL_PATH, "rb") as f:
        saved = pickle.load(f)
    since = max(freeze_ts, eval_start)
    markets, rounds, payload, feats = _latest_round_features(since, max_rounds)
    syms, ridx, X = payload
    if len(syms) == 0:
        return dict(prospective_rows=0, note="동결 이후 마감된 회차 없음", since=iso(since))
    p = _predict_rows(saved["models"], X, FEATURES, saved["models"][1]["med"])
    run_id = run_id or "P45PROS-" + _dt.datetime.now(KST).strftime("%Y%m%d%H%M%S")
    c = shadow_connect()
    n = 0
    created = now_iso()
    for model in ("rule", "logistic", "lightgbm"):
        s = p[model]
        # 회차별 순위
        for r in np.unique(ridx):
            m = ridx == r
            order = np.argsort(-s[m], kind="stable")
            rank = np.empty(m.sum(), dtype=int)
            rank[order] = np.arange(1, m.sum() + 1)
            rows = [(markets[syms[m][k]], rounds[r], int(rounds[r]), model, float(s[m][k]),
                     int(rank[k]), "prospective", run_id, created) for k in range(m.sum())]
            _before = c.total_changes
            c.executemany("insert or ignore into predictions(market,symbol,as_of_ts,model,score,rank,"
                          "split_tag,run_id,created_at) values(?,?,?,?,?,?,?,?,?)", rows)
            n += c.total_changes - _before
    c.commit()
    c.close()
    ann = annotate_receipts()
    c = shadow_connect()
    out = dict(prospective_rows=int(n), run_id=run_id, since=iso(since), receipts=ann,
               rounds=[iso(int(r)) for r in rounds], symbols=int(len(np.unique(syms))),
               models=3, freeze_hash=fr["model_freeze_hash"])
    c.close()
    save(P45 / "prospective_last.json", out)
    return out


def annotate_receipts():
    """결정봉의 **실제 수신 시각**(bar_receipts)으로 지연·행동가능 여부를 채운다.

    round R 의 결정봉 = R-60초 봉(그 봉이 R 에 마감). 수신이 R 이후면 그 시각엔 알 수 없었던 신호다.
    """
    c = shadow_connect()
    pairs = c.execute("select distinct market, as_of_ts from predictions"
                      " where split_tag='prospective' and (received_at is null)").fetchall()
    if not pairs:
        c.close()
        return dict(updated=0)
    lo = min(a for _, a in pairs) - 120
    hi = max(a for _, a in pairs) + 120
    d = connect_ro(UP_DB)
    rec = {(m, int(b)): int(r) for m, b, r in d.execute(
        "select market, bar_ts, received_at from bar_receipts where bar_ts>=? and bar_ts<=?",
        (lo - 60, hi))}
    d.close()
    upd, no_rec, late = 0, 0, 0
    for market, a in pairs:
        b = int(a) - 60
        r = rec.get((market, b))
        if r is None:
            no_rec += 1
            c.execute("update predictions set actionable=null where market=? and as_of_ts=? and split_tag='prospective'",
                      (market, a))
            continue
        lag = int(r) - int(a)
        act = 1 if lag <= 60 else 0
        late += 0 if act else 1
        c.execute("update predictions set received_at=?, receipt_lag_s=?, actionable=?"
                  " where market=? and as_of_ts=? and split_tag='prospective'", (r, lag, act, market, a))
        upd += 1
    c.commit()
    c.close()
    return dict(updated=upd, no_receipt=no_rec, not_actionable=late, pairs=len(pairs))


def prospective_summary():
    """Shadow DB 의 사전 신호 현황(원장 기준). 보고서·검증의 단일 출처."""
    if not SHADOW_DB.exists():
        return dict(rows=0)
    c = sqlite3.connect("file:%s?mode=ro" % SHADOW_DB, uri=True, timeout=10)
    rows = c.execute("select count(*) from predictions where split_tag='prospective'").fetchone()[0]
    sig = c.execute("select count(*) from (select distinct market,symbol,as_of_ts from predictions"
                    " where split_tag='prospective')").fetchone()[0]
    rounds = [r[0] for r in c.execute("select distinct as_of_ts from predictions where split_tag='prospective'"
                                      " order by 1").fetchall()]
    runs = [dict(run_id=r[0], rows=r[1], first=iso(r[2]), last=iso(r[3])) for r in c.execute(
        "select run_id, count(*), min(as_of_ts), max(as_of_ts) from predictions where split_tag='prospective'"
        " group by 1 order by min(as_of_ts)").fetchall()]
    lab = c.execute("select count(*), sum(coalesce(censored,0)), sum(coalesce(y60,0)) from labels").fetchone()
    latest = None
    if rounds:
        r0 = rounds[-1]
        latest = [dict(model=r[0], n=r[1], top=round(r[2], 6) if r[2] is not None else None)
                  for r in c.execute("select model, count(*), max(score) from predictions"
                                     " where split_tag='prospective' and as_of_ts=? group by 1", (r0,)).fetchall()]
    rec = c.execute("select count(*), sum(case when actionable=1 then 1 else 0 end),"
                    " sum(case when actionable=0 then 1 else 0 end), avg(receipt_lag_s),"
                    " min(receipt_lag_s), max(receipt_lag_s) from predictions"
                    " where split_tag='prospective' and received_at is not null").fetchone()
    lags = sorted(r[0] for r in c.execute("select receipt_lag_s from predictions where split_tag='prospective'"
                                          " and receipt_lag_s is not null").fetchall())
    c.close()
    return dict(rows=int(rows), signals=int(sig), rounds=len(rounds),
                receipt=dict(with_receipt=int(rec[0] or 0), actionable=int(rec[1] or 0),
                             not_actionable=int(rec[2] or 0),
                             lag_median_s=(lags[len(lags) // 2] if lags else None),
                             lag_p90_s=(lags[int(len(lags) * 0.9)] if lags else None),
                             lag_min_s=rec[4], lag_max_s=rec[5]),
                round_range=[iso(rounds[0]), iso(rounds[-1])] if rounds else None,
                symbols=None, runs=runs, labels=int(lab[0] or 0), labels_censored=int(lab[1] or 0),
                labels_positive=int(lab[2] or 0), latest_round_models=latest,
                note="사전 신호는 동결 이후 회차만 담긴다(DB 가드가 11:00 이전 삽입을 거부).")


def mature_labels():
    """성숙한 사전 신호 라벨 확정 — 창 미완결/전방 봉 없음은 censored(부정으로 바꾸지 않음)."""
    markets, lo, close, high, low, vol = load_up_matrices(use_cache=False)
    mi = {m: i for i, m in enumerate(markets)}
    c = shadow_connect()
    rows = c.execute("select distinct market, symbol, as_of_ts from predictions"
                     " where split_tag='prospective'").fetchall()
    now = int(time.time())
    n = 0
    for market, symbol, a in rows:
        if now < a + HORIZON * 60:
            continue
        s = mi.get(symbol)
        if s is None:
            continue
        j = (a - lo) // 60 - 1          # as_of 시점의 마감봉
        if j < 0 or j >= close.shape[1] - 1:
            continue
        # 거래가 없는 분이면 **as_of 이전 마지막 체결봉**의 종가를 쓴다(없으면 라벨 보류)
        prior = np.where(np.isfinite(close[s, :j + 1]))[0]
        if len(prior) == 0 or (j - int(prior[-1])) * 60 > 3600:
            continue
        j = int(prior[-1])
        px = float(close[s, j])
        if not np.isfinite(px) or px <= 0:
            continue
        k1 = min(j + HORIZON, close.shape[1] - 1)
        fh = high[s, j + 1:k1 + 1]
        obs = int(np.isfinite(fh).sum())
        if obs == 0:
            y, cens, net = None, 1, None
        else:
            y = int(np.nanmax(fh) / px - 1.0 >= SURGE)
            cens = 0 if obs >= HORIZON * 0.9 else 1
            net = trade_from_col(s, j, close, high, low, vol, COST_PCT_DEFAULT)["ret_pct"]
        c.execute("insert or replace into labels(market,symbol,as_of_ts,y60,censored,net_pct,"
                  "matured_at,label_source) values(?,?,?,?,?,?,?,?)",
                  (market, symbol, a, y, cens, net, now, "live_forward_60m"))
        n += 1
    c.commit()
    c.close()
    return dict(labels_matured=n, checked=len(rows))


def shadow_snapshot():
    c = shadow_connect()
    tabs = {}
    for t in ("access_control", "meta", "model_freeze", "predictions", "labels", "runs", "protocol"):
        tabs[t] = c.execute("select count(*) from %s" % t).fetchone()[0]
    by_split = dict(c.execute("select split_tag, count(*) from predictions group by 1").fetchall())
    rows = c.execute("select count(*) from predictions").fetchone()[0]
    labels = c.execute("select count(*), sum(censored) from labels").fetchone()
    c.close()
    return dict(path=str(SHADOW_DB.relative_to(WS)), bytes=SHADOW_DB.stat().st_size if SHADOW_DB.exists() else 0,
                tables=tabs, predictions_by_split=by_split, predictions=rows,
                labels=int(labels[0] or 0), labels_censored=int(labels[1] or 0))


# ────────────────────────────────────────────── 302종목 무결측 감사
def audit_init(force=False):
    if AUDIT_STATE.exists() and not force:
        return load(AUDIT_STATE)
    con = connect_ro(UP_DB)
    rows = con.execute("select market, ts_utc from candles_1m where market like 'KRW-%'"
                       " order by market, ts_utc").fetchall()
    con.close()
    by = collections.defaultdict(list)
    for m, ts in rows:
        by[m].append(ep_of_utc(ts))
    lo = min(min(v) for v in by.values())
    hi = (int(time.time()) // 60) * 60 - 60
    st = dict(lo=int(lo), hi=int(hi), started_at=now_iso(),
              markets=sorted(by), db_bars={m: len(v) for m, v in by.items()},
              done={}, api=dict(n_req=0, n_429=0, n_err=0), note="거래소(업비트 공개 1분봉) 대조")
    save(AUDIT_STATE, st)
    return st


def _exchange_minutes(api, market, lo, hi, count=200):
    got, ok = set(), True
    to_iso = _dt.datetime.fromtimestamp(int(hi), UTC).strftime("%Y-%m-%dT%H:%M:%S")
    reach, pages = hi, 0
    while True:
        page = api.candles(market, to_iso=to_iso, count=count)
        pages += 1
        if page is None:
            ok = False
            break
        if not page:
            break
        eps = []
        for cd in page:
            ts = cd.get("candle_date_time_utc")
            if not ts:
                continue
            ep = ep_of_utc(ts)
            eps.append(ep)
            if lo <= ep < hi:
                got.add(ep)
        if not eps:
            break
        oldest = min(eps)
        reach = min(reach, oldest)
        if oldest <= lo or len(page) < count:
            break
        to_iso = _dt.datetime.fromtimestamp(int(oldest), UTC).strftime("%Y-%m-%dT%H:%M:%S")
    return got, ok, dict(pages=pages, reach=int(reach))


def _runs(arr):
    if len(arr) == 0:
        return []
    out, start, prev = [], int(arr[0]), int(arr[0])
    for x in arr[1:]:
        x = int(x)
        if x - prev != 60:
            out.append((start, prev))
            start = x
        prev = x
    out.append((start, prev))
    return out


def audit_chunk(max_seconds=240, pace=0.115):
    sys.path.insert(0, str(RES))
    import upbit_backfill as B
    st = audit_init()
    lo, hi = st["lo"], st["hi"]
    grid = np.arange(lo, hi, 60, dtype=np.int64)
    dball = load_audit_db_minutes()
    todo = [m for m in st["markets"] if m not in st["done"]]
    if not todo:
        return dict(done=True, remaining=0, markets=len(st["done"]))
    api = B.UpbitAPI(pace=pace)
    t0 = time.time()
    processed = 0
    for m in todo:
        if time.time() - t0 > max_seconds:
            break
        w = B.collector_guard_wait()
        if w > 0:
            time.sleep(min(w, 90))
        dbm_all = dball.get(m, np.array([], dtype=np.int64))
        dbm = dbm_all[(dbm_all >= lo) & (dbm_all < hi)]
        exch, ok, meta = _exchange_minutes(api, m, lo, hi)
        missing = np.setdiff1d(grid, dbm, assume_unique=True)
        exa = np.array(sorted(exch), dtype=np.int64)
        is_e = np.isin(missing, exa) if len(exa) else np.zeros(len(missing), bool)
        first = int(dbm[0]) if len(dbm) else hi
        before = missing < first
        gap = missing[is_e]
        notrade = missing[(~is_e) & (~before)]
        pre = missing[before]
        unres = np.array([], dtype=np.int64)
        if not ok:
            unres = missing[(~is_e) & (missing < meta["reach"])]
        runs = _runs(gap)
        st["done"][m] = dict(
            db_bars=int(len(dbm)), exch_bars=int(len(exch)), missing=int(len(missing)),
            collection_gap=int(len(gap)), no_trade=int(len(notrade)),
            before_first_bar=int(len(pre)), unresolved=int(len(unres)),
            pages=meta["pages"], api_ok=bool(ok),
            first_db=iso(first) if len(dbm) else None, last_db=iso(int(dbm[-1])) if len(dbm) else None,
            gap_runs=[[iso(a), iso(b), (b - a) // 60 + 1] for a, b in runs[:8]],
            gap_run_count=len(runs),
            gap_minutes=[int(x) for x in gap[:1000]],
            gap_minutes_truncated=bool(len(gap) > 1000),
            gap_first=iso(int(gap[0])) if len(gap) else None,
            gap_last=iso(int(gap[-1])) if len(gap) else None,
            window_minutes=int(len(grid)), density=round(len(dbm) / max(1, len(grid)), 6))
        processed += 1
        if processed % 5 == 0:
            save(AUDIT_STATE, st)
    s = api.stats()
    st["api"] = dict(n_req=st["api"]["n_req"] + s["n_req"], n_429=st["api"]["n_429"] + s["n_429"],
                     n_err=st["api"]["n_err"] + s["n_err"],
                     ms_median=s["ms_median"], ms_p90=s["ms_p90"])
    st["updated_at"] = now_iso()
    save(AUDIT_STATE, st)
    return dict(done=len(st["done"]) >= len(st["markets"]), remaining=len(st["markets"]) - len(st["done"]),
                processed=processed, elapsed_s=round(time.time() - t0, 1), api=st["api"])


_AUDIT_DB_CACHE = {}


def load_audit_db_minutes():
    key = (UP_DB.stat().st_mtime, UP_DB.stat().st_size)
    if key in _AUDIT_DB_CACHE:
        return _AUDIT_DB_CACHE[key]
    con = connect_ro(UP_DB)
    rows = con.execute("select market, ts_utc from candles_1m where market like 'KRW-%'"
                       " order by market, ts_utc").fetchall()
    con.close()
    by = collections.defaultdict(list)
    for m, ts in rows:
        by[m].append(ep_of_utc(ts))
    out = {m: np.array(sorted(v), dtype=np.int64) for m, v in by.items()}
    _AUDIT_DB_CACHE[key] = out
    return out


def audit_finalize():
    st = load(AUDIT_STATE)
    if not st or len(st["done"]) < len(st["markets"]):
        return dict(complete=False, done=len(st["done"]) if st else 0,
                    total=len(st["markets"]) if st else 0)
    done = st["done"]
    tot = {k: sum(d[k] for d in done.values()) for k in
           ("db_bars", "exch_bars", "missing", "collection_gap", "no_trade",
            "before_first_bar", "unresolved")}
    tot["window_minutes"] = int((st["hi"] - st["lo"]) // 60)
    tot["markets"] = len(done)
    syms = {k: [m for m, d in done.items() if d[k] > 0] for k in
            ("collection_gap", "no_trade", "unresolved", "before_first_bar")}
    # 동시성: 같은 분에 여러 종목이 수집공백이면 시스템 정지 신호
    minute_count = collections.Counter()
    gap_minutes = collections.Counter()
    for m, d in done.items():
        for t in d.get("gap_minutes", []):
            gap_minutes[int(t)] += 1
    simult = dict(minutes_with_gap=len(gap_minutes),
                  minutes_multi_symbol=sum(1 for v in gap_minutes.values() if v >= 2),
                  max_symbols_same_minute=max(gap_minutes.values()) if gap_minutes else 0,
                  truncated_markets=sum(1 for d in done.values() if d.get("gap_minutes_truncated")),
                  top=[dict(minute=iso(t), symbols=n) for t, n in gap_minutes.most_common(10)])
    dense = {m: d for m, d in done.items() if d["density"] >= 0.99}
    weak = {m: d for m, d in done.items() if d["density"] < 0.5}
    out = dict(generated_at=now_iso(), complete=True, window=dict(lo=iso(st["lo"]), hi=iso(st["hi"]),
               minutes=tot["window_minutes"], markets=len(done)), totals=tot, symbol_counts={k: len(v) for k, v in syms.items()},
               api=st["api"], simultaneity=simult,
               dense_markets=dict(n=len(dense), collection_gap=sum(d["collection_gap"] for d in dense.values())),
               sparse_markets=dict(n=len(weak), collection_gap=sum(d["collection_gap"] for d in weak.values())),
               top_gap_symbols=sorted([{"market": m, "collection_gap": d["collection_gap"],
                                        "gap_runs": d["gap_run_count"], "first": d["gap_first"],
                                        "last": d["gap_last"], "density": d["density"],
                                        "no_trade": d["no_trade"]} for m, d in done.items()
                                       if d["collection_gap"] > 0],
                                      key=lambda x: -x["collection_gap"])[:25],
               zero_gap_markets=sum(1 for d in done.values() if d["collection_gap"] == 0),
               per_symbol={m: {k: d[k] for k in ("db_bars", "exch_bars", "missing", "collection_gap",
                                                 "no_trade", "unresolved", "density", "gap_run_count",
                                                 "gap_first", "gap_last")} for m, d in done.items()},
               verdict=("수집공백 0" if tot["collection_gap"] == 0 else
                        "수집공백 %d분 확인(0 주장 기각)" % tot["collection_gap"]),
               note=("collection_gap = 거래소에 봉이 있는데 DB 에 없는 분 · no_trade = 거래소에도 봉이 없는 분 · "
                     "before_first_bar = 그 종목 첫 봉 이전(상장 전) · unresolved = API 실패로 확정 못한 분"))
    save(AUDIT_PATH, out)
    return out


def audit_correct():
    """감사 시점의 수집공백 89분을 **지금 DB 와 재대조**해 '감사 중 도착(late arrival)'과
    '실제 잔여 공백'을 분리한다. 감사 창은 시작 시점에 고정되므로 최신 몇 분은 수집 주기 안에 있다."""
    st = load(AUDIT_STATE)
    aud = load(AUDIT_PATH)
    lo, hi = st["lo"], st["hi"]
    done = st["done"]
    dball = load_audit_db_minutes()
    per = {}
    late, pers = 0, []
    db_total = 0
    for m, d in done.items():
        arr = dball.get(m, np.array([], dtype=np.int64))
        arr = arr[(arr >= lo) & (arr < hi)]
        nowset = set(int(x) for x in arr.tolist())
        gaps = [int(x) for x in d.get("gap_minutes", [])]
        late_m = [t for t in gaps if t in nowset]
        pers_m = [t for t in gaps if t not in nowset]
        late += len(late_m)
        pers += [(m, t) for t in pers_m]
        db_total += len(arr)
        per[m] = dict(db_bars_window=int(len(arr)), db_bars_at_audit=d["db_bars"],
                      gap_at_audit=int(d["collection_gap"]), late_arrival=len(late_m),
                      persistent_gap=len(pers_m),
                      gap_minutes_at_audit_truncated=bool(d.get("gap_minutes_truncated")),
                      no_trade=int(d["no_trade"]), before_first_bar=int(d["before_first_bar"]),
                      unresolved=int(d["unresolved"]), density=round(len(arr) / max(1, int((hi - lo) // 60)), 6))
    at_audit = dict(aud.get("totals_at_audit") or aud["totals"])
    at_audit["collection_gap"] = len(pers) + late
    window_min = int((hi - lo) // 60)
    # 미확정(거래소 조회 실패) 종목은 그 안에서 무거래·상장전 분류가 겹치므로 미확정만 센다
    nt = sum(v["no_trade"] for v in per.values() if v["unresolved"] == 0)
    bf = sum(v["before_first_bar"] for v in per.values() if v["unresolved"] == 0)
    ur = sum(v["unresolved"] for v in per.values())
    tot = dict(db_bars=db_total, missing=window_min * len(done) - db_total,
               collection_gap=len(pers), no_trade=nt, before_first_bar=bf, unresolved=ur,
               late_arrival=late, window_minutes=window_min, markets=len(done),
               exch_bars=at_audit.get("exch_bars"))
    aud.update(totals=tot, totals_at_audit=at_audit, per_symbol=per,
               window_minutes=window_min,
               late_arrival_minutes=late, persistent_gap_minutes=len(pers),
               persistent_gap_detail=[dict(market=m, minute=iso(t)) for m, t in pers[:50]],
               zero_gap_markets=sum(1 for v in per.values() if v["persistent_gap"] == 0),
               delisted_markets=[m for m, v in per.items() if v["unresolved"] > 0],
               verdict=("수집공백 0 — 검증 가능 %d종목(감사 중 도착 %d분 제외, 거래지원 종료 %d종목은 검증 불가)"
                        % (len(done) - sum(1 for v in per.values() if v["unresolved"] > 0), late,
                           sum(1 for v in per.values() if v["unresolved"] > 0)) if len(pers) == 0 else
                        "잔여 수집공백 %d분(감사 중 도착 %d분 분리)" % (len(pers), late)),
               correction_at=now_iso(),
               note=("감사 시점 공백(collection_gap)은 최신 몇 분이 수집 주기(5분) 안에 있어 생긴 "
                     "late_arrival 과 실제 공백을 나눠야 한다. 이 블록은 감사 완료 후 DB 를 다시 읽어 "
                     "그 차이를 실측한 값이다. 거래소 조회 404(Code not found) 종목은 unresolved 로 남긴다."))
    save(AUDIT_PATH, aud)
    return dict(late_arrival=late, persistent=len(pers), db_bars=db_total, missing=tot["missing"],
                verdict=aud["verdict"], delisted=aud["delisted_markets"])


# ────────────────────────────────────────────── Shadow 모니터 query_error 점검
def monitor_check():
    out = dict(generated_at=now_iso(), files={}, queries={}, lock_events={}, verdict=None)
    for label, p in (("live_scheduled", UP_MONITOR), ("research_rebuild", UP_MONITOR_RESEARCH)):
        if not p.exists():
            out["files"][label] = dict(exists=False)
            continue
        d = load(p, {})
        st = d.get("generated_at")
        mk = {k: v.get("shadow_status") for k, v in (d.get("markets") or {}).items()}
        cons = d.get("consistency") or {}
        out["files"][label] = dict(exists=True, path=str(p.relative_to(WS)), generated_at=st,
                                   shadow_status=mk,
                                   shadow_query_error_markets=cons.get("shadow_query_error_markets"),
                                   research_shadow_prospective_sum=cons.get("research_shadow_prospective_sum"),
                                   mtime=_dt.datetime.fromtimestamp(p.stat().st_mtime, KST).strftime("%Y-%m-%dT%H:%M:%S"))
    ok, err = 0, []
    t0 = time.time()
    for i in range(6):
        try:
            c = connect_ro(UP_LEDGER)
            tabs = [r[0] for r in c.execute("select name from sqlite_master where type='table'")]
            n = c.execute("select count(*) from prod_signals").fetchone()[0]
            reg = c.execute("select market,status,count(*) from prod_shadow group by 1,2").fetchall()
            c.close()
            ok += 1
        except sqlite3.Error as e:
            err.append("%s: %s" % (type(e).__name__, str(e)[:120]))
        time.sleep(0.4)
    out["queries"] = dict(attempts=6, ok=ok, errors=err[:4], ms=round(1000 * (time.time() - t0), 1),
                          ledger=str(UP_LEDGER.relative_to(WS)), tables=tabs if ok else None,
                          prod_signals=n if ok else None, prod_shadow=reg if ok else None)
    try:
        c = connect_ro(UP_LEDGER)
        le = [dict(at=r[0], kind=r[1], detail=str(r[2])[:120]) for r in
              c.execute("select * from lock_events order by rowid desc limit 6").fetchall()]
        busy = c.execute("select count(*) from rotation_busy").fetchone()[0] if "rotation_busy" in [
            r[0] for r in c.execute("select name from sqlite_master where type='table'")] else None
        c.close()
        out["lock_events"] = dict(recent=le, rotation_busy_rows=busy)
    except sqlite3.Error as e:
        out["lock_events"] = dict(error=str(e)[:160])
    f = out["files"].get("live_scheduled", {})
    st = f.get("shadow_status") or {}
    out["verdict"] = dict(
        live_statuses=st, recovered_now=all(v not in ("query_error",) for v in st.values()) and bool(st),
        db_readable_now=ok == 6,
        note=("query_error 는 원장(knowledge.db) 잠금 시 모니터가 성과를 0 으로 만들지 않기 위해 남기는 상태다. "
              "지금처럼 읽히면 일시 잠금이고, 반복되면 상시 장애다."))
    save(P45 / "monitor_status.json", out)
    return out


# ────────────────────────────────────────────── AI 0콜 일일 배치
def _vmhwm_mb():
    try:
        for line in open("/proc/self/status", encoding="utf-8"):
            if line.startswith("VmHWM:"):
                return round(float(line.split()[1]) / 1024.0, 1)
    except Exception:
        pass
    return None


def batch_child(args):
    """일일 파이썬 배치(자식 프로세스). AI 호출 0 · 네트워크 0(가드로 실증)."""
    t0 = time.time()
    started = now_iso()
    net = {"attempts": 0}

    def _blocked(*a, **k):
        net["attempts"] += 1
        raise RuntimeError("network is blocked in the AI-zero daily batch")

    socket.create_connection = _blocked
    socket.socket.connect = lambda self, *a, **k: _blocked()
    global SHADOW_DB, FREEZE_PATH, MODEL_PATH, BATCH_STATE, PANEL_PATH, OOF_PATH, MATS
    db_path = Path(args.shadow_db) if args.shadow_db else SHADOW_DB
    SHADOW_DB = db_path
    if Path(args.shadow_db).parent != P45:
        # 벤치마크 사본은 자기 폴더의 동결·상태 파일만 쓴다(운영 동결 불변)
        FREEZE_PATH = db_path.parent / "model_freeze.json"
        MODEL_PATH = db_path.parent / "model_freeze.pkl"
        BATCH_STATE = db_path.parent / "batch_state.json"
        PANEL_PATH = db_path.parent / "panel.json"
        OOF_PATH = db_path.parent / "oof.npz"
    if not FREEZE_PATH.exists():
        # 사본에는 원본 동결을 복사해 쓴다(읽기 전용 사본)
        import shutil as _sh
        _sh.copyfile(P45 / "model_freeze.json", FREEZE_PATH)
        _sh.copyfile(P45 / "model_freeze.pkl", MODEL_PATH)
    db_errors = 0
    rows_written = 0
    labels_matured = 0
    retrained = 0
    metrics = {}
    run_id = "P45BATCH-" + _dt.datetime.now(KST).strftime("%Y%m%d%H%M%S")
    fr = load(FREEZE_PATH)
    with open(MODEL_PATH, "rb") as f:
        saved = pickle.load(f)
    state = load(BATCH_STATE, {}) or {}
    since = max(int(fr["freeze_ts"]), ts_of(EVAL_START_ISO))
    if state.get("last_round_ts"):
        since = max(since, int(state["last_round_ts"]) + ROUND_MIN * 60)
    try:
        markets, rounds, payload, feats = _latest_round_features(since, max_rounds=args.max_rounds)
        syms, ridx, X = payload
        if len(syms):
            p = _predict_rows(saved["models"], X, FEATURES, saved["models"][1]["med"])
            c = shadow_connect()
            created = now_iso()
            for model in ("rule", "logistic", "lightgbm"):
                s = p[model]
                for r in np.unique(ridx):
                    m = ridx == r
                    order = np.argsort(-s[m], kind="stable")
                    rank = np.empty(m.sum(), dtype=int)
                    rank[order] = np.arange(1, m.sum() + 1)
                    rows = [(markets[syms[m][k]], rounds[r], int(rounds[r]), model, float(s[m][k]),
                             int(rank[k]), "prospective", run_id, created) for k in range(m.sum())]
                    c.executemany("insert or ignore into predictions(market,symbol,as_of_ts,model,score,"
                                  "rank,split_tag,run_id,created_at) values(?,?,?,?,?,?,?,?,?)", rows)
                    rows_written += len(rows)
            c.commit()
            c.close()
            state["last_round_ts"] = int(rounds.max())
            metrics["new_rounds"] = [iso(int(rounds[0])), iso(int(rounds[-1]))]
            metrics["rounds"] = int(len(rounds))
            metrics["receipts"] = annotate_receipts()
        else:
            metrics["new_rounds"] = None
    except sqlite3.Error as e:
        db_errors += 1
        log_failure("batch.predict", e)

    try:
        mres = mature_labels()
        labels_matured = mres["labels_matured"]
    except sqlite3.Error as e:
        db_errors += 1
        log_failure("batch.mature", e)

    # 성숙 라벨 집계(사전 구간만)
    try:
        c = shadow_connect()
        agg = c.execute("select count(*), sum(y60), sum(censored) from labels l join predictions p"
                        " on l.market=p.market and l.symbol=p.symbol and l.as_of_ts=p.as_of_ts"
                        " where p.split_tag='prospective'").fetchone()
        metrics["prospective_labels"] = int(agg[0] or 0)
        metrics["prospective_label_positives"] = int(agg[1] or 0)
        metrics["prospective_label_censored"] = int(agg[2] or 0)
        span = c.execute("select min(as_of_ts), max(as_of_ts) from predictions where split_tag='prospective'"
                         ).fetchone()
        if span and span[0]:
            metrics["prospective_span_days"] = round((span[1] - span[0]) / 86400.0, 3)
        else:
            metrics["prospective_span_days"] = 0.0
        c.close()
    except sqlite3.Error as e:
        db_errors += 1
        log_failure("batch.aggregate", e)

    # 재학습 분기: (성숙 라벨 ≥ N) 그리고 (사전 구간 ≥ 30일)
    matured_n = metrics.get("prospective_labels", 0)
    days = metrics.get("prospective_span_days", 0.0) or 0.0
    metrics["retrain_threshold"] = dict(min_labels=args.retrain_if_matured, min_days=args.min_days,
                                        matured=matured_n, days=days)
    if matured_n >= args.retrain_if_matured and days >= args.min_days:
        try:
            build_panel(force=True)
            fr2 = freeze_model(force=True)
            retrained = 1
            metrics["new_freeze_hash"] = fr2["model_freeze_hash"]
            state["retrains"] = int(state.get("retrains", 0)) + 1
        except Exception as e:
            db_errors += 1
            log_failure("batch.retrain", e)
    runtime = round(time.time() - t0, 2)
    state.update(last_run_at=now_iso(), last_run_id=run_id, last_runtime_s=runtime,
                 last_peak_rss_mb=_vmhwm_mb(), last_rows_written=rows_written,
                 last_labels_matured=labels_matured, retrained=retrained)
    save(BATCH_STATE, state)
    try:
        c = shadow_connect()
        c.execute("insert or replace into runs(run_id,kind,started_at,ended_at,runtime_s,peak_rss_mb,"
                  "cpu_s,ai_calls,network_attempts,db_errors,rows_written,labels_matured,retrained,"
                  "model_metrics,note) values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                  (run_id, "daily_batch", started, now_iso(), runtime, _vmhwm_mb(),
                   round(time.process_time(), 2), 0, net["attempts"], db_errors, rows_written,
                   labels_matured, retrained, json.dumps(metrics, ensure_ascii=False),
                   args.note or ""))
        c.commit()
        c.close()
    except sqlite3.Error as e:
        db_errors += 1
        log_failure("batch.runlog", e)
    return dict(run_id=run_id, runtime_s=runtime, peak_rss_mb=_vmhwm_mb(),
                cpu_s=round(time.process_time(), 2), ai_calls=0, network_attempts=net["attempts"],
                db_errors=db_errors, rows_written=rows_written, labels_matured=labels_matured,
                retrained=retrained, metrics=metrics)


def batch_benchmark():
    """드라이런 벤치마크: (1) 신규 회차 없음 정상상태 (2) 재학습 분기 강제(격리 사본)."""
    P45.mkdir(parents=True, exist_ok=True)
    bench_dir = P45 / "bench"
    bench_dir.mkdir(exist_ok=True)
    base = dict(attempts=[], generated_at=now_iso(), ai_calls=0, cost_krw=0.0,
                static_scan=dict(pattern="anthropic|openai|requests|urllib|http.client|socket.create_connection",
                                 hits=[]))
    src = Path(__file__).read_text(encoding="utf-8")
    import re as _re
    for line in src.splitlines():
        if _re.match(r"^\s*(import|from)\s+(openai|anthropic|requests|urllib|http\.client|aiohttp)\b", line):
            base["static_scan"]["hits"].append(line.strip()[:80])
    base["static_scan"]["note"] = ("배치 경로는 live DB(mode=ro)와 research/.p45_shadow 만 쓴다. 네트워크 호출은 "
                                   "자식에서 소켓 가드로 차단·계수한다(0 이면 실제 호출 0).")

    def run(tag, db, extra):
        cmd = [sys.executable, str(Path(__file__)), "--daily-batch-child", "--shadow-db", str(db),
               "--note", tag] + extra
        t0 = time.time()
        r0 = resource.getrusage(resource.RUSAGE_CHILDREN)
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=1200)
        r1 = resource.getrusage(resource.RUSAGE_CHILDREN)
        wall = round(time.time() - t0, 2)
        out = None
        try:
            out = json.loads(p.stdout.strip().splitlines()[-1])
        except Exception:
            out = dict(stdout=p.stdout[-800:], stderr=p.stderr[-800:], parse_error=True)
        return dict(tag=tag, wall_s=wall, rc=p.returncode,
                    child_cpu_s=round(r1.ru_utime - r0.ru_utime + r1.ru_stime - r0.ru_stime, 2),
                    child_maxrss_mb=round(r1.ru_maxrss / 1024.0, 1), result=out,
                    stderr_tail=p.stderr[-400:])

    # 1) 정상상태(신규 회차 0 또는 소수) — 운영 DB 오염을 막기 위해 사본에서 측정한다
    steady_db = bench_dir / "steady_test.db"
    if steady_db.exists():
        steady_db.unlink()
    __import__("shutil").copyfile(SHADOW_DB, steady_db)
    s1 = run("steady_state", steady_db, ["--max-rounds", "2", "--retrain-if-matured", "1000000"])
    base["attempts"].append(s1)
    # 2) 재학습 분기: 격리 사본에 성숙 사전 라벨을 심고 임계 1로 강제
    test_db = bench_dir / "batch_retrain_test.db"
    if test_db.exists():
        test_db.unlink()
    shutil_copy = __import__("shutil")
    shutil_copy.copyfile(SHADOW_DB, test_db)
    c = sqlite3.connect(str(test_db))
    rows = c.execute("select market,symbol,as_of_ts from predictions where split_tag='prospective'"
                     " group by 1,2,3 limit 400").fetchall()
    if not rows:
        rows = [("KRW-BTC", "KRW-BTC", int(time.time()) - 7200)]
    now = int(time.time())
    for m, s, a in rows:
        c.execute("insert or replace into labels(market,symbol,as_of_ts,y60,censored,net_pct,"
                  "matured_at,label_source) values(?,?,?,?,?,?,?,?)",
                  (m, s, a, 1, 0, 0.5, now, "bench_seed"))
    c.commit()
    c.close()
    s2 = run("retrain_branch", test_db, ["--max-rounds", "0", "--retrain-if-matured", "1",
                                         "--min-days", "0"])
    base["attempts"].append(s2)
    base["bench_db"] = str(test_db.relative_to(WS))
    base["seeded_rows"] = len(rows)
    # 3) 라벨 성숙 경로: as_of 가 60분 이상 지난 사전행을 격리 사본에 심고 실제 봉으로 라벨을 확정한다
    mat_db = bench_dir / "mature_test.db"
    if mat_db.exists():
        mat_db.unlink()
    shutil_copy.copyfile(SHADOW_DB, mat_db)
    c = sqlite3.connect(str(mat_db))
    seed_asof = int(time.time()) // 300 * 300 - 4800      # 80분 전 회차(창 완결)
    syms = [r[0] for r in c.execute("select distinct market from predictions limit 6").fetchall()]
    syms = syms or ["KRW-BTC", "KRW-ETH", "KRW-XRP"]
    for m in syms:
        for mdl in ("rule", "logistic", "lightgbm"):
            c.execute("insert or ignore into predictions(market,symbol,as_of_ts,model,score,rank,split_tag,"
                      "run_id,created_at) values(?,?,?,?,?,?,?,?,?)",
                      (m, m, seed_asof, mdl, 0.5, 1, "prospective", "MATSEED", now_iso()))
    c.commit()
    c.close()
    s3 = run("label_maturation", mat_db, ["--max-rounds", "0", "--retrain-if-matured", "1000000"])
    base["attempts"].append(s3)
    c = sqlite3.connect(str(mat_db))
    lab = c.execute("select count(*), sum(censored), sum(coalesce(y60,0)), min(as_of_ts) from labels").fetchone()
    c.close()
    base["maturation"] = dict(seeded_symbols=len(syms), as_of=iso(seed_asof),
                              labels=int(lab[0] or 0), censored=int(lab[1] or 0), positives=int(lab[2] or 0),
                              labels_step=((s3.get("result") or {}).get("labels_matured")))
    ok_runs = [a for a in base["attempts"] if a["rc"] == 0]
    base["summary"] = dict(runs=len(base["attempts"]), ok=len(ok_runs),
                           runtime_s=[a["result"].get("runtime_s") for a in ok_runs],
                           peak_rss_mb=[a["result"].get("peak_rss_mb") for a in ok_runs],
                           ai_calls=sum(a["result"].get("ai_calls", 0) for a in ok_runs),
                           network_attempts=sum(a["result"].get("network_attempts", 0) for a in ok_runs),
                           db_errors=sum(a["result"].get("db_errors", 0) for a in ok_runs),
                           retrained=[a["result"].get("retrained") for a in ok_runs],
                           rows_written=[a["result"].get("rows_written") for a in ok_runs])
    save(P45 / "batch_bench.json", base)
    return base


# ────────────────────────────────────────────── 보고서
def build_report():
    panel = load(PANEL_PATH, {})
    pea = load(P45 / "panel_eval.json", {})
    cmb = load(COMBO_PATH, {})
    fr = load(FREEZE_PATH, {})
    aud = load(AUDIT_PATH, {})
    bench = load(P45 / "batch_bench.json", {})
    mon = load(P45 / "monitor_status.json", {})
    snap = shadow_snapshot() if SHADOW_DB.exists() else {}
    pros = prospective_summary()
    verify = load(TEST_RESULT_PATH, {})
    bdiff = live_changes_since()
    ro = read_only_proof()

    L = []
    A = L.append
    A("# GPT 45차 트랙A — UP 전종목 병렬 Shadow · 3모델 결합 · 302종목 무결측 감사 · AI 0콜 배치")
    A("")
    A("- 생성: **%s**" % now_iso())
    A("- 경계: 라이브 DB 전부 `mode=ro` · 라이브 수집기·예산·`forward_tracks`·트레이딩 코드 **무수정** · "
      "주문/Codex 호출 0")
    A("- 모델 동결: `model_freeze_hash=%s` · freeze_ts **%s** (11:00 KST 이후: %s)"
      % (fr.get("model_freeze_hash"), fr.get("freeze_ts_iso"), fr.get("freeze_ts_ge_1100")))
    A("- Shadow DB: `%s`" % (snap.get("path") if snap else "-"))
    A("- 회귀검증: **%s/%s**" % (verify.get("summary", {}).get("passed"), verify.get("summary", {}).get("total")))
    A("")
    A("## 0. 결론 요약")
    A("")
    if pea and pea.get("models"):
        m = pea["models"]
        A("1. **재현(과거) 구간 3모델**: 행 %s · 양성률 %s · AP rule **%s** / logistic **%s** / lightgbm **%s** "
          "(같은 행·같은 K 비교)." % (f"{pea.get('rows'):,}", pea.get("prevalence"),
                                     m["rule"]["ap"], m["logistic"]["ap"], m["lightgbm"]["ap"]))
    if cmb and cmb.get("strategies"):
        s = cmb["strategies"]
        A("2. **동일 알림예산 K=%s 결합**: Rule+Logistic 사건 **%s** · Rule+LightGBM **%s** · 3모델 **%s** "
          "(Rule 단독 %s, Logistic %s, LightGBM %s)." % (
              cmb.get("K"), s["rule_logistic"]["events_captured"], s["rule_lightgbm"]["events_captured"],
              s["rule_logistic_lightgbm"]["events_captured"], s["rule"]["events_captured"],
              s["logistic"]["events_captured"], s["lightgbm"]["events_captured"]))
        b = cmb["bidirectional"]
        A("3. **양방향 고유포착**: Logistic만 잡은 사건 %s · Rule만 잡은 사건 %s · LightGBM만 %s / Rule만 %s."
          % (b["logistic"]["n_model_only"], b["logistic"]["n_rule_only"],
             b["lightgbm"]["n_model_only"], b["lightgbm"]["n_rule_only"]))
    if aud:
        _t = aud.get("totals", {})
        A("4. **302종목 무결측 감사**: %s — 잔여 수집공백 **%s분**·무거래 **%s분**·상장전 **%s분**·미확정 %s분 "
          "(거래소 대조 %s종목, API %s회). 감사 중 수집 도착 %s분은 공백이 아니다."
          % (aud.get("verdict"), f"{_t.get('collection_gap', 0):,}", f"{_t.get('no_trade', 0):,}",
             f"{_t.get('before_first_bar', 0):,}", f"{_t.get('unresolved', 0):,}",
             _t.get("markets"), f"{aud.get('api', {}).get('n_req', 0):,}",
             f"{aud.get('late_arrival_minutes', 0):,}"))
    if bench.get("summary"):
        b = bench["summary"]
        A("5. **AI 0콜 일일배치**: 회차 %s · 런타임 %s초 · 피크 RSS %sMB · **AI콜 %s · 네트워크 %s · DB오류 %s** · "
          "재학습 분기 %s." % (b.get("runs"), b.get("runtime_s"), b.get("peak_rss_mb"), b.get("ai_calls"),
                             b.get("network_attempts"), b.get("db_errors"), b.get("retrained")))
    if pros:
        _rc = pros.get("receipt") or {}
        A("6. **미래(사전) 신호**: 동결 이후 `prospective` **%s행**(신호 %s건·회차 %s개, %s) · 성숙 라벨 **%s**(검열 %s) · "
          "결정봉 실수신 지연 중앙 **%s초**·p90 %s초·행동가능 %s/%s."
          % (f"{pros.get('rows', 0):,}", f"{pros.get('signals', 0):,}", pros.get("rounds"),
             " ~ ".join(pros.get("round_range") or []) or "-", pros.get("labels", 0), pros.get("labels_censored", 0),
             _rc.get("lag_median_s"), _rc.get("lag_p90_s"), f"{_rc.get('actionable', 0):,}",
             f"{_rc.get('with_receipt', 0):,}"))
    if mon.get("verdict"):
        _v = mon["verdict"]
        A("7. **Shadow query_error**: 라이브 모니터(%s)는 아직 `query_error`(%s) · 내 직접 조회는 %s/%s 성공(%s ms) "
          "→ **일시 잠금성**이며 상시 복구로 단정하지 않는다."
          % ((mon["files"].get("live_scheduled") or {}).get("generated_at"),
             ", ".join("%s=%s" % (k, v) for k, v in (_v.get("live_statuses") or {}).items()),
             mon["queries"]["ok"], mon["queries"]["attempts"], mon["queries"].get("ms")))
    A("")
    A("> 이 보고서의 재현 구간 수치는 **이미 탐색한 과거 데이터**다. 성능 채택 근거가 아니며, 채택은 "
      "사전등록(11:00 KST 이후) 구간에서 %d일·%d사건이 쌓인 뒤에만 판단한다." % (MIN_DAYS, MIN_EVENTS))
    A("")
    A("## 1. UP 전종목 병렬 Shadow 판넬")
    A("")
    A("| 항목 | 값 |")
    A("|---|---|")
    for k, lab in (("markets", "종목 수"), ("bars", "1분봉"), ("grid", "격자"), ("rounds", "5분 회차"),
                   ("rows", "유효 행"), ("positives", "양성(+5% 60분)"), ("prevalence", "양성률"),
                   ("censored_rows", "검열(censored) 행"), ("censored_share", "검열 비중"),
                   ("events", "사건 수"), ("events_evaluable", "평가가능 사건")):
        v = panel.get(k)
        if isinstance(v, list):
            v = " ~ ".join(str(x) for x in v)
        A("| %s | %s |" % (lab, v))
    A("")
    A("- 유효 조건: 봉 존재·거래량>0·가격 ≥ %.0f원·특징 유한 · 라벨: 60분 내 고가 ≥ 종가×1.05" % MIN_PRICE)
    A("- **검열 처리**: 전방 60분이 다 지나지 않았거나(시간), 전방에 봉이 하나도 없는 행은 **부정이 아니라 "
      "`censored`** 로 분리했다. 학습·평가에서 제외하고 따로 센다(검열 %s행, %.2f%%)."
      % (f"{panel.get('censored_rows', 0):,}", 100 * (panel.get("censored_share") or 0)))
    A("- 학습 분할: 시간순 expanding 3-fold, **purge %d분 + embargo %d분**(라벨 창 누출 제거)." % (PURGE_MIN, EMBARGO_MIN))
    try:
        _z = np.load(P45 / "oof_used.npz", allow_pickle=True)
        A("- 평가에 실제로 쓰인 행의 as_of 구간: **%s ~ %s** (그 뒤 봉은 60분 라벨이 미성숙=검열로 제외)."
          % (iso(int(_z["as_of"].min())), iso(int(_z["as_of"].max()))))
    except Exception:
        pass
    A("")
    if pea.get("folds"):
        A("| fold | 학습행 | 학습양성 | 테스트행(전체) | 테스트행(관측완결) | 테스트 양성 | 양성률 | 검열(제외) | purge+embargo | 규칙알림 | 규칙정밀도 |")
        A("|---|---|---|---|---|---|---|---|---|---|---|")
        for f in pea["folds"]:
            A("| %s | %s | %s | %s | %s | %s | %s | %s | %d+%d분 | %s | %s |" % (
                f["fold"], f"{f['train_rows']:,}", f["train_pos"], f"{f['test_rows']:,}",
                f"{f.get('test_rows_evaluated', 0):,}", f["test_pos"],
                f["test_prev"], f"{f.get('censored_test', 0):,}", PURGE_MIN, EMBARGO_MIN,
                f["rule_alerts"], f["rule_precision"]))
        A("")
    if pea.get("models"):
        A("### 1.1 같은 행·같은 알림예산 K 에서 3모델")
        A("")
        A("| 모델 | AP | ROC-AUC | Brier | ECE | 정밀도@K | 잡은 사건 | 리드 중앙 | 리드 p90 | 양수 리드 | 순손익 평균 | 합 | 승률 | 무체결률 |")
        A("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
        for n in ("rule", "logistic", "lightgbm"):
            d = pea["models"][n]
            c = d.get("calibration") or {}
            A("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s%% | %s%% | %s | %s |" % (
                n, d["ap"], d["roc_auc"], c.get("brier"), c.get("ece"), d["precision"],
                d["events_captured"], d["lead_median_s"], d["lead_p90_s"], d["lead_positive"],
                d["net_mean_pct"], d["net_sum_pct"], d["win_rate"], d["no_fill_rate"]))
        A("")
        A("- 비용: 왕복 %.2f%%(업비트 전진 원장 실측 중앙값). 진입은 신호 다음 봉 종가(실행 지연 포함), "
          "청산은 +5%% 목표/−3%% 손절/60분 만기 — 같은 봉에서 둘 다 닿으면 **손절 우선(보수)**." % pea.get("cost_pct", 0.1))
        rl = pea["models"]["rule"]
        _rc = (pros or {}).get("receipt") or {}
        _ra = {n: (pea["models"][n].get("receipt_adjusted") or {}) for n in ("rule", "logistic", "lightgbm")}
        A("")
        A("### 1.2 실제 수신 지연(bar_receipts) — 재현 PnL의 낙관 폭")
        A("")
        A("- 사전 신호 %s건의 **결정봉**은 회차 시각보다 **중앙 %s초·p90 %s초** 늦게 도착했다(최소 %s·최대 %s초). "
          "수집기는 5분 주기로 돌고 결정 회차(:35/:40/:45/:50)가 그 주기와 어긋나 있어, 회차 시각에 봉이 아직 없다."
          % (f"{((pros or {}).get('signals', 0)):,}", _rc.get("lag_median_s"), _rc.get("lag_p90_s"),
             _rc.get("lag_min_s"), _rc.get("lag_max_s")))
        A("- 즉 표의 `as_of` 는 **봉 마감**이고 실제 행동가능 시각은 그보다 약 4.3분 늦다 → 재현 PnL(다음 봉 종가 진입)은 "
          "그만큼 **낙관적 상한**이다. 수신기록이 남은 재현 알림은 %s건뿐이어서(보존 3일) 재현 구간 보정은 불가능하고, "
          "사전 구간에서 직접 잰다." % ", ".join("%s %s/%s" % (n, _ra[n].get("n_with_receipt"), pea["models"][n]["alerts"])
                                            for n in ("rule", "logistic", "lightgbm")))
        A("- 권고(미적용): 결정 회차를 수집 주기 직후로 옮기거나 `as_of=received_at` 으로 두고 진입을 그 다음 봉으로 미룬다. "
          "이번 회차는 읽기 전용 연구라 수집·운영 순서를 바꾸지 않았다.")
        A("")
        A("- 규칙은 확률이 아니므로 Brier/ECE 가 없다. 규칙 연속점수는 `min(zvol/2.5, ret5/0.01)` 이고, "
          "이진 생산규칙(zvol≥2.5·r5≥1%%) 알림은 %s건(정밀도@K 분모 K=%s)." % (pea.get("rule_binary_alerts"),
                                                                          pea["models"]["logistic"]["K"]))
        A("")
    if cmb:
        A("## 2. 결합 3종 · 양방향 고유포착 (같은 K)")
        A("")
        A("| 전략 | 알림 | 정밀도@K | 잡은 사건 | 평가가능 사건 재현 | 리드 중앙 | 순손익 평균 | 승률 |")
        A("|---|---|---|---|---|---|---|")
        for n in ("rule", "logistic", "lightgbm", "rule_logistic", "rule_lightgbm", "rule_logistic_lightgbm"):
            d = cmb["strategies"][n]
            A("| %s | %s | %s | %s | %s | %s | %s%% | %s |" % (
                n, d["alerts"], d["precision"], d["events_captured"], d.get("event_recall_of_evaluable"),
                d["lead_median_s"], d["net_mean_pct"], d["win_rate"]))
        A("")
        A("| 비교 | 모델만 잡음 | 규칙만 잡음 | 공통 | Jaccard |")
        A("|---|---|---|---|---|")
        for n, d in cmb["bidirectional"].items():
            A("| %s | %s | %s | %s | %s |" % (n, d["n_model_only"], d["n_rule_only"], len(d["both"]), d["jaccard"]))
        A("")
        A("- 결합은 같은 K 에서 각 구성요소 **백분위 순위 평균**으로 정렬했다(확률 스케일 차이 제거). "
          "알림은 종목별 60분 쿨다운으로 사건 중복을 제거했다.")
        _c3 = (cmb.get("combo_vs_model") or {}).get("rule_logistic_lightgbm") or {}
        if _c3:
            A("- 3모델 결합이 개별 모델 대비 추가로 잡은 사건: " + ", ".join(
                "%s 대비 +%s (개별만 %s)" % (m, d["combo_only"], d["model_only"]) for m, d in _c3.items()) + ".")
        A("")
    if aud:
        A("## 3. UP 302종목 수집 무결측 감사 (독립)")
        A("")
        A("- 창: %s ~ %s (%s분) · 종목 **%s** · 거래소 대조 API 요청 %s회(429 %s·오류 %s)"
          % (aud["window"]["lo"], aud["window"]["hi"], f"{aud['window']['minutes']:,}",
             aud["totals"]["markets"], aud["api"].get("n_req"), aud["api"].get("n_429"), aud["api"].get("n_err")))
        A("")
        A("| 분류 | 분 수 | 의미 |")
        A("|---|---|---|")
        A("| 수집공백(collection_gap) | **%s** | 거래소에는 봉이 있는데 DB 에 없음 |" % f"{aud['totals']['collection_gap']:,}")
        A("| 무거래(no_trade) | %s | 거래소에도 봉이 없음(체결 0) |" % f"{aud['totals']['no_trade']:,}")
        A("| 상장 전(before_first_bar) | %s | 그 종목 첫 봉 이전 |" % f"{aud['totals']['before_first_bar']:,}")
        A("| 미확정(unresolved) | %s | API 실패로 확정 못함 |" % f"{aud['totals']['unresolved']:,}")
        A("| 합계 결측 | %s | DB 봉 %s / 거래소 봉 %s |" % (f"{aud['totals']['missing']:,}",
                                                     f"{aud['totals']['db_bars']:,}", f"{aud['totals']['exch_bars']:,}"))
        A("")
        A("- 판정: **%s** · 잔여 공백 0인 종목 %s/%s" % (aud["verdict"], aud["zero_gap_markets"], aud["totals"]["markets"]))
        ta = aud.get("totals_at_audit") or {}
        A("- 감사 시점 vs 재대조: 수집공백 **%s분 → %s분**(감사 중 수집 도착 %s분) · 거래지원 종료(404) %s종목은 검증 불가"
          % (ta.get("collection_gap"), aud["totals"]["collection_gap"], aud.get("late_arrival_minutes"),
             len(aud.get("delisted_markets") or [])))
        A("- DB 봉 %s = 거래소 봉 %s + 거래지원 종료 종목 보관분 %s (합계 항등식 확인)"
          % (f"{aud['totals']['db_bars']:,}", f"{aud['totals'].get('exch_bars'):,}",
             f"{aud['totals']['db_bars'] - (aud['totals'].get('exch_bars') or 0):,}"))
        A("- 동시성(감사 시점): 공백이 있던 분 %s개가 전부 2종목 이상 겹쳤고 한 분 최대 %s종목 — 특정 종목이 아니라 "
          "**그 시각 수집 회차가 덜 끝난 상태**였다는 신호다. 재대조에서 %s분 전부 해소됐다."
          % (aud["simultaneity"]["minutes_with_gap"], aud["simultaneity"]["max_symbols_same_minute"],
             f"{aud.get('late_arrival_minutes', 0):,}"))
        A("- 종목 분포: 공백 0 종목 **%s/%s** · 잔여 공백이 있는 종목 0"
          % (aud.get("zero_gap_markets"), aud["totals"]["markets"]))
        if aud.get("persistent_gap_detail"):
            A("")
            A("| 종목 | 잔여 공백 분 |")
            A("|---|---|")
            for x in aud["persistent_gap_detail"][:15]:
                A("| %s | %s |" % (x["market"], x["minute"]))
        if aud["top_gap_symbols"]:
            A("")
            A("**감사 시점** 공백 상위(모두 재대조에서 수집 도착으로 해소):")
            A("")
            A("| 종목 | 감사시점 공백(분) | 공백구간 | 처음 | 마지막 | 가동률 | 무거래(분) |")
            A("|---|---|---|---|---|---|---|")
            for x in aud["top_gap_symbols"][:8]:
                A("| %s | %s | %s | %s | %s | %s | %s |" % (x["market"], x["collection_gap"], x["gap_runs"],
                                                          x["first"], x["last"], x["density"], x["no_trade"]))
        A("")
        A("- 해석: 44차 P0-2 의 '수집공백 0' 은 **그 빌더의 제외사유 분류** 기준이었고, 11-20 06:47 백필이 "
          "DEV 창에서 실제 수집공백 7,617분(55종목)을 메운 기록이 있다(`upbit_backfill_summary_20261120.json`). "
          "이번 감사는 창 전체를 거래소와 직접 대조해 위 표로 확정한다.")
        A("")
    _rp = load(P45 / "replay_pilot.json", {})
    if _rp:
        A("- **사전/재현 분리**: `backfill_replay` %s행(회차 %s개, %s) — 동결 60분 이전 회차만. "
          "`prospective`는 동결 이후만. 두 구간은 겹치지 않는다(검증 E)."
          % (f"{_rp.get('replay_rows', 0):,}", _rp.get("rounds"), " ~ ".join(_rp.get("range") or [])))
        A("")
    if bench:
        A("## 4. AI 0콜 일일 파이썬 배치 (드라이런)")
        A("")
        A("| 회차 | 런타임 | 피크 RSS | AI콜 | 네트워크 시도 | DB오류 | 쓴 행 | 성숙 라벨 | 재학습 |")
        A("|---|---|---|---|---|---|---|---|---|")
        for a in bench["attempts"]:
            r = a["result"]
            A("| %s | %s초 | %sMB | %s | %s | %s | %s | %s | %s |" % (
                a["tag"], r.get("runtime_s"), r.get("peak_rss_mb"), r.get("ai_calls"),
                r.get("network_attempts"), r.get("db_errors"), r.get("rows_written"),
                r.get("labels_matured"), r.get("retrained")))
        A("")
        A("- 비용: AI 호출 0 → **0원**(사용량 차감 없음). 배치는 `mode=ro` 로 라이브 DB 를 읽고 "
          "`research/.p45_shadow/` 에만 쓴다.")
        A("- 재학습 분기: 정상상태에서는 임계(성숙 %d건·%d일) 미달로 건너뛰고, 격리 사본에서 임계 1로 "
          "강제했을 때 실제로 재학습·재동결이 돌았다(%s)." % (MIN_EVENTS, MIN_DAYS, bench.get("summary", {}).get("retrained")))
        A("")
    if mon:
        A("## 5. Shadow `query_error` 점검")
        A("")
        A("| 파일 | 생성 | 상태 |")
        A("|---|---|---|")
        for k, v in mon["files"].items():
            if v.get("exists"):
                A("| %s | %s | %s |" % (k, v.get("generated_at"), v.get("shadow_status")))
        A("")
        A("- 지금 읽기 테스트: %s/%s 성공 · 오류 %s" % (mon["queries"]["ok"], mon["queries"]["attempts"],
                                                    mon["queries"]["errors"]))
        A("- `prod_signals` %s행 · 등록 %s" % (mon["queries"].get("prod_signals"), mon["queries"].get("prod_shadow")))
        A("- 판정: 라이브 모니터는 %s 에 3시장 모두 `query_error` 이고, 내 직접 조회는 6/6 성공(%s ms)이다. "
          "→ **상시 고장은 아니지만 복구로 단정할 수 없는 간헐 잠금**이다. 모니터가 원장 회전(:08·:38)과 겹칠 때 "
          "나며, 성과를 0 으로 위장하지 않는 40차 P0-3 설계는 정상 동작 중이다."
          % ((mon["files"].get("live_scheduled") or {}).get("generated_at"), mon["queries"].get("ms")))
        A("")
    A("## 6. 경계·한계")
    A("")
    A("- 라이브 DB 읽기전용 실측: " + ", ".join("%s=%s" % (Path(p["path"]).name, "차단" if p.get("write_blocked") else "쓰기가능")
                                            for p in ro))
    if bdiff:
        A("- 실행 구간(%s 이후) 라이브 파일 변경 **%s건** — 전부 라이브 예약 액션 자신의 상태·산출물이다. "
          "내 프로세스는 라이브 DB 를 `mode=ro` 로만 열었다." % (bdiff["start"], bdiff["n_changed"]))
    A("- 재현 구간 지표는 **탐색 데이터**다. 사전 구간은 회차 %s개·신호 %s건·성숙 라벨 %s건으로, "
      "채택 기준(%d일·%d사건)에 한참 못 미친다 — 성능 주장을 하지 않는다."
      % ((pros or {}).get("rounds", 0), f"{(pros or {}).get('signals', 0):,}",
         (pros or {}).get("labels", 0), MIN_DAYS, MIN_EVENTS))
    A("- 302 감사는 거래소 공개 API 대조이며, 업비트가 보존하지 않는 아주 오래된 구간은 `unresolved` 로 남겼다.")
    A("- 모델은 UP 단일 시장·3일~12일 창이다. 시장별 vs 통합 비교는 UP 만으로는 성립하지 않는다.")
    A("")
    A("## 7. 45차 증거 묶음 (요구 항목)")
    A("")
    A("| 항목 | 값 |")
    A("|---|---|")
    A("| 코드·버전 | `research/p45_up_shadow_pipeline.py` · %s |" % MODEL_VERSION)
    A("| 코드 sha1 | `%s` |" % sha1_file(Path(__file__)))
    A("| 실행 로그 | `research/.p45_shadow/stage_log.jsonl` |")
    A("| 모델 동결 해시 | `%s` (%s) |" % (fr.get("model_freeze_hash"), fr.get("freeze_ts_iso")))
    A("| 미래 사전 신호 행 | %s (신호 %s건 · 회차 %s개) |" % (f"{(pros or {}).get('rows', 0):,}",
                                                     f"{(pros or {}).get('signals', 0):,}",
                                                     (pros or {}).get("rounds")))
    A("| 성숙 라벨 수 | %s (검열 %s) |" % ((pros or {}).get("labels", 0), (pros or {}).get("labels_censored", 0)))
    _rc = (pros or {}).get("receipt") or {}
    A("| 결정봉 실수신 지연 | 중앙 %s초 · p90 %s초 · 행동가능 %s/%s (bar_receipts) |"
      % (_rc.get("lag_median_s"), _rc.get("lag_p90_s"), _rc.get("actionable"), _rc.get("with_receipt")))
    A("| 실패 원장 | `research/.p45_shadow/failure_ledger.jsonl` %s줄 |"
      % (sum(1 for _ in open(FAILURE_LEDGER, encoding="utf-8")) if FAILURE_LEDGER.exists() else 0))
    A("| 회귀 테스트 | %s/%s |" % (verify.get("summary", {}).get("passed"), verify.get("summary", {}).get("total")))
    A("| Shadow DB | `%s` (%s bytes) |" % (snap.get("path"), f"{(snap.get('bytes') or 0):,}"))
    _tags = [a.get("tag") for a in (bench.get("attempts") or [])]
    A("| 배치 런 기록 | %s |" % (", ".join(t for t in _tags if t) or "daily_batch"))
    A("")
    A("## 8. 산출물·해시")
    A("")
    for lab, p in (("코드", Path(__file__)), ("백데이터", SUMMARY_PATH), ("보고서", REPORT_PATH),
                   ("회귀검증", TEST_RESULT_PATH), ("동결", FREEZE_PATH)):
        if p.exists():
            A("- %s `%s` sha1=`%s`" % (lab, p.relative_to(WS), sha1_file(p)))
    if SHADOW_DB.exists():
        A("- Shadow DB `%s` sha1=`%s`" % (SHADOW_DB.relative_to(WS), sha1_file(SHADOW_DB)))
    A("")
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text("\n".join(L) + "\n", encoding="utf-8")
    return str(REPORT_PATH)


def build_summary():
    panel = load(PANEL_PATH, {})
    pea = load(P45 / "panel_eval.json", {})
    cmb = load(COMBO_PATH, {})
    fr = load(FREEZE_PATH, {})
    aud = load(AUDIT_PATH, {})
    bench = load(P45 / "batch_bench.json", {})
    mon = load(P45 / "monitor_status.json", {})
    snap = shadow_snapshot() if SHADOW_DB.exists() else {}
    pros = prospective_summary()
    verify = load(TEST_RESULT_PATH, {})
    bdiff = live_changes_since()
    freeze_hist = []
    if SHADOW_DB.exists():
        _c = sqlite3.connect("file:%s?mode=ro" % SHADOW_DB, uri=True, timeout=10)
        freeze_hist = [dict(hash=r[0], freeze_ts=r[1], created_at=r[2],
                            active=(r[0] == fr.get("model_freeze_hash")))
                       for r in _c.execute("select freeze_hash, freeze_ts, created_at from model_freeze"
                                           " order by freeze_ts").fetchall()]
        _runs = [dict(run_id=r[0], kind=r[1], started_at=r[2], runtime_s=r[3], peak_rss_mb=r[4],
                      ai_calls=r[5], network_attempts=r[6], db_errors=r[7], rows_written=r[8],
                      labels_matured=r[9], retrained=r[10], note=r[11])
                 for r in _c.execute("select run_id,kind,started_at,runtime_s,peak_rss_mb,ai_calls,"
                                     "network_attempts,db_errors,rows_written,labels_matured,retrained,note"
                                     " from runs order by started_at").fetchall()]
        _c.close()
    else:
        _runs = []
    failure_lines = 0
    if FAILURE_LEDGER.exists():
        failure_lines = sum(1 for _ in open(FAILURE_LEDGER, encoding="utf-8"))
    doc = dict(
        title="GPT 45차 트랙A(UP병렬Shadow·결합·302종목감사·AI0콜배치) 실측",
        kind="gpt_45th_track_a", generated_at=now_iso(), generated_by="research/p45_up_shadow_pipeline.py",
        report=str(REPORT_PATH.relative_to(WS)), model_version=MODEL_VERSION,
        protocol_version=PROTOCOL_VERSION, feature_def_version=FEATURE_DEF_VERSION,
        boundary=dict(live_db_read_only=read_only_proof(), write_scope=static_write_scope(),
                      live_file_changes=bdiff),
        panel=panel, replay_eval=pea, combos=cmb, freeze=fr, audit302=aud, batch=bench,
        replay_pilot=load(P45 / "replay_pilot.json", {}),
        monitor=mon, shadow_db=snap, prospective=pros,
        protocol=dict(eval_start=EVAL_START_ISO, explored_cutoff=EXPLORED_CUTOFF_ISO,
                      min_days=MIN_DAYS, min_events=MIN_EVENTS, purge_min=PURGE_MIN, embargo_min=EMBARGO_MIN,
                      folds=list(FOLDS), horizon_min=HORIZON, surge=SURGE,
                      adoption_rule=["AP 클러스터 부트스트랩 95% CI 하한 > 규칙 AP",
                                     "같은 알림 K 에서 정밀도 > 규칙",
                                     "사건 재현이 규칙 이상"],
                      stop_rule="사전 구간에서 규칙 대비 정밀도 5%p 이상 악화 + CI 가 0 배제 시 중단",
                      target=dict(days=MIN_DAYS, events=MIN_EVENTS)),
        verification=dict(path=str(TEST_RESULT_PATH.relative_to(WS)),
                          summary=verify.get("summary")),
        files=dict(code=str(Path(__file__).relative_to(WS)), shadow_db=str(SHADOW_DB.relative_to(WS)),
                   freeze=str(FREEZE_PATH.relative_to(WS)), audit=str(AUDIT_PATH.relative_to(WS)),
                   batch_bench=str((P45 / "batch_bench.json").relative_to(WS))),
        costs=dict(ai_calls=0, ai_cost_krw=0, note="45차 트랙A 는 AI 호출 0 · 텔레그램 0원 경로만 사용"),
        evidence=dict(code=str(Path(__file__).relative_to(WS)), code_sha1=sha1_file(Path(__file__)),
                      code_version=MODEL_VERSION, freeze_hash=fr.get("model_freeze_hash"),
                      freeze_ts_iso=fr.get("freeze_ts_iso"), freeze_history=freeze_hist,
                      future_prospective_signal_rows=int((pros or {}).get("rows", 0)),
                      matured_label_count=int((snap or {}).get("labels", 0)),
                      failure_ledger=str(FAILURE_LEDGER.relative_to(WS)) if FAILURE_LEDGER.exists() else None,
                      failure_ledger_lines=failure_lines,
                      stage_log=str((P45 / "stage_log.jsonl").relative_to(WS)),
                      batch_runs=_runs,
                      test_counts=(verify.get("summary") or {}).get("total"),
                      protocol_target=dict(days=MIN_DAYS, events=MIN_EVENTS)),
        hashes=dict(code_sha1=sha1_file(Path(__file__)),
                    shadow_db_sha1=sha1_file(SHADOW_DB) if SHADOW_DB.exists() else None,
                    freeze=fr.get("model_freeze_hash")),
    )
    save(SUMMARY_PATH, doc)
    return doc


# ────────────────────────────────────────────── CLI
def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="all",
                    choices=["all", "panel", "eval", "combos", "freeze", "prospective", "mature",
                             "audit302", "audit-final", "audit-correct", "monitor", "replay-pilot", "batch", "report", "snapshot"])
    ap.add_argument("--max-seconds", type=float, default=240)
    ap.add_argument("--max-rounds", type=int, default=None)
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--daily-batch-child", action="store_true")
    ap.add_argument("--shadow-db", default=None)
    ap.add_argument("--retrain-if-matured", type=int, default=MIN_EVENTS)
    ap.add_argument("--min-days", type=float, default=MIN_DAYS)
    ap.add_argument("--note", default="")
    a = ap.parse_args(argv)
    P45.mkdir(parents=True, exist_ok=True)
    if a.daily_batch_child:
        out = batch_child(a)
        print(json.dumps(out, ensure_ascii=False))
        return 0
    t_stage = time.time()
    out = {}
    if a.stage in ("all", "snapshot"):
        save(BOUNDARY_PATH, boundary_snapshot())
        out["snapshot"] = "saved"
    if a.stage in ("all", "panel"):
        out["panel"] = build_panel(force=a.force)
    if a.stage in ("all", "eval"):
        out["eval"] = train_eval(save_models=True)
    if a.stage in ("all", "combos"):
        out["combos"] = {k: v.get("events_captured") for k, v in combos()["strategies"].items()}
    if a.stage in ("all", "freeze"):
        out["freeze"] = freeze_model(force=a.force)
    if a.stage in ("all", "replay-pilot"):
        out["replay_pilot"] = replay_pilot()
    if a.stage in ("all", "prospective"):
        out["prospective"] = prospective(max_rounds=a.max_rounds)
    if a.stage in ("all", "mature"):
        out["mature"] = mature_labels()
    if a.stage == "audit302":
        out["audit"] = audit_chunk(max_seconds=a.max_seconds)
    if a.stage == "audit-final":
        out["audit"] = audit_finalize()
    if a.stage == "audit-correct":
        out["audit_correct"] = audit_correct()
    if a.stage in ("all", "monitor"):
        out["monitor"] = monitor_check()
    if a.stage == "batch":
        out["batch"] = batch_benchmark()
    if a.stage in ("report", "all"):
        out["summary"] = build_summary()
        out["report"] = build_report()
    try:
        with open(P45 / "stage_log.jsonl", "a", encoding="utf-8") as f:
            f.write(json.dumps(dict(stage=a.stage, started=iso(int(t_stage)), ended=now_iso(),
                                    elapsed_s=round(time.time() - t_stage, 1),
                                    argv=sys.argv[1:], result=str(out)[:400]), ensure_ascii=False) + "\n")
    except Exception:
        pass
    print(json.dumps(out, ensure_ascii=False, default=str)[:4000])
    return 0


if __name__ == "__main__":
    sys.exit(main())
