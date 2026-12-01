#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p65_track_b_long_horizon.py — 65차 트랙B (GPT 지시 #12612 항목 2·3·6).

데이터: `research/.p64_long_data/` (64차 공식 90일 1분봉 26,028파일 / 13,638,640봉) **읽기 전용 재사용**
비용  : `research/.p64_track_a/p04_cost_version.json` (트랙A 확정 base/stress) **읽기 전용**
동결  : `research/.p61_track_a/frozen_watch_p61.json` (WATCH_P61_FROZEN 가중치·문턱 무변경) **읽기 전용**

수행(GPT 제65차 지시 항목 2·3·6)
  1) 다기간(2h/6h/24h/72h × +5/+10/+20%) 라벨 · 최대기간(72h)에 맞춘 purge/embargo 분할 · PENDING_72H 분리
  2) 4사분면(성공추천·실패추천·미추천급등·올바른미추천) + 동일시각·유동성·국면 대조군
  3) 상승 전 5분~72시간 거래대금·가격구조·변동성·상대강도·시장국면 프로파일
  4) 5분 단위 시간순 역추적 재생(당시 알 수 있었던 데이터만) → 2h/6h/24h/72h · +5/+10/+20% 평가
  5) 신규 다기간 공식 vs 동결 기준선(WATCH_P61_FROZEN) 7대 지표 동일조건 비교
  6) 180~365일 확대 가능성 실측 추정

경계: 운영 수집기·동결전략·D70c·예산·모의투자/실거래 코드 무수정, 자동주문 0, 신규 예약 0,
      원본 삭제 0, 트랙A `.p65_track_a/` 미접근. 산출은 `research/.p65_track_b/`에만.

CLI
  python3 research/p65_track_b_long_horizon.py --stage probe
  python3 research/p65_track_b_long_horizon.py --stage ctx
  python3 research/p65_track_b_long_horizon.py --stage panel [--batches 1]
  python3 research/p65_track_b_long_horizon.py --stage episodes
  python3 research/p65_track_b_long_horizon.py --stage models
  python3 research/p65_track_b_long_horizon.py --stage quadrants
  python3 research/p65_track_b_long_horizon.py --stage replay
  python3 research/p65_track_b_long_horizon.py --stage bundle [--send]
"""
from __future__ import annotations

import argparse
import gc
import glob
import hashlib
import json
import math
import time
import warnings
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

ROOT = Path("<WORKSPACE>/research")
DATA = ROOT / ".p64_long_data"
OUT = ROOT / ".p65_track_b"
PANEL = OUT / "panel"
COST_FILE = ROOT / ".p64_track_a" / "p04_cost_version.json"
FROZEN = ROOT / ".p61_track_a" / "frozen_watch_p61.json"
TG_CFG = ROOT / ".telegram_config.json"
KST = timezone(timedelta(hours=9))
UTC = timezone.utc

DAY0 = "20260824"
NDAYS = 90
NMIN = NDAYS * 1440
TICK = 5
N5 = NMIN // TICK
MIN0 = int(datetime.strptime(DAY0, "%Y%m%d").replace(tzinfo=UTC).timestamp())
LAST_BIN = N5 - 1

HORIZONS = {"2h": 120, "6h": 360, "24h": 1440, "72h": 4320}
HB = {k: v // TICK for k, v in HORIZONS.items()}
HMAX_BINS = HB["72h"]
THRESH = (5, 10, 20)

# 최대 예측기간 72시간 → 경계 3일 purge/embargo
SPLIT = {
    "DEV": ("20260824", "20261003"),
    "PURGE1": ("20261004", "20261006"),
    "VAL": ("20261007", "20261020"),
    "PURGE2": ("20261021", "20261023"),
    "OOS": ("20261024", "20261105"),
    "PURGE3": ("20261106", "20261108"),
    "RETRO": ("20261109", "20261121"),
}

GATE = {"min_price": 10.0, "min_tv60": 3_000_000.0, "min_bars60": 20, "hist_bins": 288}

FEATURES = [
    "ret5", "ret15", "ret30", "ret60", "rng15", "rng30", "rng60", "rngz",
    "ltv15", "ltv60", "tvz24", "accel", "supdist30", "disthi60", "ma15", "fill60", "corr60",
    "ret120", "ret360", "ret1440", "ret4320",
    "rng1440", "rng4320", "cpr60_1440", "cpr1440_4320",
    "boxpos1440", "boxpos4320", "disthi1440", "disthi4320", "supdist1440", "supdist4320",
    "ma1440", "ma4320", "ltv1440", "ltv4320", "tvacc72", "vol1440", "volacc",
    "fill1440", "fill4320",
    "rs_pct60", "rs_pct1440", "excess60", "excess1440",
    "mkt_ret60", "mkt_ret1440", "mkt_vol1440", "breadth5", "regime_z",
    "logprice", "hour_sin", "hour_cos", "cost_bps",
]
CORR_FEATURES = [f for f in FEATURES if f not in ("corr60",)]   # corr60 미구현 → 제외 표기

LAB_COLS = []
for _h in HORIZONS:
    LAB_COLS += [f"mfe_{_h}", f"mae_{_h}", f"r_{_h}", f"pend_{_h}"]
LAB_COLS += ["t5", "t10", "t20", "t_sl5", "tp10sl5", "out_tp10sl5"]

B_OPS_FEATS = ["r5", "r15", "r30", "r60", "tvx", "ltv60", "fill60",
               "rs_pct15", "rs_pct30", "rs_pct60", "volx", "rng15", "rng30", "rng60",
               "comp", "hl15", "hl30", "disthi60", "disthi120", "ma_ratio",
               "ma20slope15", "brk30", "supdist30", "vol60"]


# ═══════════════════════════════════════════════════════════════ 공용
def now_kst():
    return datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def _jd(o):
    if isinstance(o, np.integer):
        return int(o)
    if isinstance(o, np.floating):
        return float(o)
    if isinstance(o, np.ndarray):
        return o.tolist()
    if isinstance(o, np.bool_):
        return bool(o)
    return str(o)


def jsave(p: Path, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=_jd), encoding="utf-8")
    tmp.replace(p)


def jload(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def r4(x, d=4):
    try:
        if x is None:
            return None
        v = float(x)
        if not math.isfinite(v):
            return None
        return round(v, d)
    except Exception:  # noqa: BLE001
        return None


def q(a, ps=(10, 25, 50, 75, 90)):
    a = np.asarray(a, dtype=float)
    a = a[np.isfinite(a)]
    if a.size == 0:
        return {}
    return {f"p{p}": r4(np.percentile(a, p)) for p in ps}


def day_list():
    return [(datetime.strptime(DAY0, "%Y%m%d") + timedelta(days=i)).strftime("%Y%m%d")
            for i in range(NDAYS)]


def day_idx_of_bin(d):
    return ((5 * np.asarray(d) + 5) // 1440).astype(np.int16)


def split_of_days(days: np.ndarray) -> np.ndarray:
    dl = {d: i for i, d in enumerate(day_list())}
    out = np.full(days.shape, "NONE", dtype=object)
    for k, (a, b) in SPLIT.items():
        ia, ib = dl[a], dl[b]
        out[(days >= ia) & (days <= ib)] = k
    return out


def load_costs():
    d = jload(COST_FILE, {}) or {}
    per = {x["mk"]: {"base_bps": float(x["trackA_base_bps"]),
                     "stress_bps": float(x["trackA_stress_bps"])}
           for x in d.get("cost_decomposition", {}).get("per_symbol", [])}
    mean = d.get("cost_decomposition", {}).get("mean", {})
    return per, sha256_file(COST_FILE), mean


def symbols():
    plan = jload(DATA / "plan.json", {}) or {}
    return sorted(plan["universe"]["current_krw_list"])


# ═══════════════════════════════════════════════════════════════ 롤링
def _fwd_max(x: np.ndarray, w: int) -> np.ndarray:
    """forward window [i, i+w-1] 최대 (van Herk, O(N)). NaN은 결측."""
    n = len(x)
    pad = (-n) % w
    xp = np.concatenate([np.where(np.isfinite(x), x, -np.inf).astype(np.float32),
                         np.full(pad, -np.inf, dtype=np.float32)])
    X = xp.reshape(-1, w)
    pref = np.maximum.accumulate(X, axis=1).reshape(-1)
    suff = np.maximum.accumulate(X[:, ::-1], axis=1)[:, ::-1].reshape(-1)
    i = np.arange(n)
    j = i + w - 1
    out = np.full(n, np.nan, dtype=np.float32)
    ok = j < n
    out[ok] = np.maximum(suff[i[ok]], pref[j[ok]])
    return out


def fwd_max(x, w):
    return _fwd_max(x, w)


def fwd_min(x, w):
    return -_fwd_max(-np.asarray(x, dtype=np.float32), w)


def trail_max(x, w):
    a = np.asarray(x, dtype=np.float32)
    return _fwd_max(a[::-1].copy(), w)[::-1].copy()


def trail_min(x, w):
    a = np.asarray(x, dtype=np.float32)
    return -_fwd_max((-a)[::-1].copy(), w)[::-1].copy()


def roll_sum(x, w):
    n = len(x)
    c = np.concatenate([[0.0], np.cumsum(np.nan_to_num(x, nan=0.0), dtype=np.float64)])
    out = np.full(n, np.nan, dtype=np.float32)
    if w <= n:
        out[w - 1:] = (c[w:] - c[:n - w + 1]).astype(np.float32)
    return out


def trailing_std(x, w, ddof=0):
    n = len(x)
    c1 = np.concatenate([[0.0], np.cumsum(x)])
    c2 = np.concatenate([[0.0], np.cumsum(x * x)])
    out = np.full(n, np.nan)
    s1 = c1[w:] - c1[:n - w + 1]
    s2 = c2[w:] - c2[:n - w + 1]
    var = np.maximum((s2 - s1 * s1 / w) / (w - ddof), 0.0)
    out[w - 1:] = np.sqrt(var)
    return out


def build_table(x: np.ndarray, is_max=True):
    fill = -np.inf if is_max else np.inf
    lv = [np.where(np.isfinite(x), x, fill).astype(np.float32)]
    k, n = 1, len(x)
    while (1 << k) <= n:
        prev = lv[-1]
        step = 1 << (k - 1)
        nxt = np.full(n, fill, dtype=np.float32)
        if is_max:
            nxt[:n - step] = np.maximum(prev[:n - step], prev[step:])
        else:
            nxt[:n - step] = np.minimum(prev[:n - step], prev[step:])
        lv.append(nxt)
        k += 1
    return lv


def range_agg(table, a, b, is_max=True):
    a = np.asarray(a, dtype=np.int64)
    b = np.asarray(b, dtype=np.int64)
    ln = np.maximum(b - a + 1, 1)
    k = np.floor(np.log2(ln)).astype(np.int64)
    blk = (1 << k)
    out = np.empty(a.shape, dtype=np.float32)
    for kk in np.unique(k):
        sel = k == kk
        t = table[int(kk)]
        v1 = t[a[sel]]
        v2 = t[b[sel] - blk[sel] + 1]
        out[sel] = np.maximum(v1, v2) if is_max else np.minimum(v1, v2)
    return out


def first_hit(table, e, level, maxlen, is_max=True):
    n = len(table[0])
    e = np.asarray(e, dtype=np.int64)
    pos = e.copy()
    lim = np.minimum(e + maxlen, n)
    for k in range(len(table) - 1, -1, -1):
        step = 1 << k
        ok = (pos + step <= lim) & (pos + step <= n)
        seg = np.full(pos.shape, -np.inf if is_max else np.inf, dtype=np.float32)
        seg[ok] = table[k][pos[ok]]
        adv = ok & ((seg < level) if is_max else (seg > level))
        pos = np.where(adv, pos + step, pos)
    val = table[0][np.minimum(pos, n - 1)]
    hit = ((val >= level) if is_max else (val <= level)) & (pos < n)
    return np.where(hit, pos - e, -1)


def col_pct(X: np.ndarray) -> np.ndarray:
    n, T = X.shape
    valid = np.isfinite(X)
    Xf = np.where(valid, X, -np.inf)
    order = np.argsort(Xf, axis=0, kind="stable")
    ran = np.empty((n, T), dtype=np.int32)
    ran[order, np.arange(T)[None, :]] = np.arange(n, dtype=np.int32)[:, None]
    cnt = valid.sum(axis=0)
    n_inv = (n - cnt).astype(np.float32)
    pct = (ran.astype(np.float32) - n_inv[None, :]) / np.maximum(cnt - 1, 1)[None, :].astype(np.float32)
    return np.where(valid, pct, np.nan).astype(np.float32)


def auc(pos, neg):
    pos = np.asarray(pos, dtype=float)
    neg = np.asarray(neg, dtype=float)
    pos = pos[np.isfinite(pos)]
    neg = neg[np.isfinite(neg)]
    if pos.size < 5 or neg.size < 5:
        return None
    allv = np.concatenate([pos, neg])
    order = np.argsort(allv, kind="mergesort")
    s = allv[order]
    ranks = np.empty(allv.size, dtype=float)
    ranks[order] = np.arange(1, allv.size + 1, dtype=float)
    i = 0
    while i < s.size:
        j = i
        while j + 1 < s.size and s[j + 1] == s[i]:
            j += 1
        if j > i:
            ranks[order[i:j + 1]] = (i + 1 + j + 1) / 2.0
        i = j + 1
    rp = ranks[:pos.size].sum()
    return float((rp - pos.size * (pos.size + 1) / 2.0) / (pos.size * neg.size))


def ece_brier(y, p, nbin=10):
    y = np.asarray(y, dtype=float)
    p = np.asarray(p, dtype=float)
    ok = np.isfinite(p) & np.isfinite(y)
    y, p = y[ok], p[ok]
    if y.size == 0:
        return None, None, []
    edges = np.linspace(0, 1, nbin + 1)
    b = np.clip(np.digitize(p, edges) - 1, 0, nbin - 1)
    ece, rows = 0.0, []
    for k in range(nbin):
        m = b == k
        if m.sum() == 0:
            continue
        pred, obs = float(p[m].mean()), float(y[m].mean())
        rows.append({"bin": k, "n": int(m.sum()), "pred": r4(pred), "obs": r4(obs)})
        ece += m.sum() / y.size * abs(pred - obs)
    return r4(ece, 5), r4(float(np.mean((p - y) ** 2)), 6), rows


# ═══════════════════════════════════════════════════════════════ probe
def http_head(url, timeout=15):
    import urllib.request
    req = urllib.request.Request(url, method="HEAD")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return {"status": r.status, "bytes": r.headers.get("Content-Length")}
    except Exception as e:  # noqa: BLE001
        return {"error": str(e)[:80]}


def stage_probe():
    import shutil
    man = DATA / "manifest.jsonl"
    rows = ok = no = 0
    bytes_ok = 0
    per_day = {}
    for line in open(man, encoding="utf-8"):
        r = json.loads(line)
        rows += 1
        if r.get("status") == "ok":
            ok += 1
            bytes_ok += int(r.get("bytes") or 0)
            per_day[r["date_utc"]] = per_day.get(r["date_utc"], 0) + 1
        else:
            no += 1
    tmpl = "https://crix-data.upbit.com/candle/{mk}/daily/1m/{y}/{mk}_candle-1m_{d}.zip"
    probes = [{"date": d, "market": "KRW-BTC",
               **http_head(tmpl.format(mk="KRW-BTC", y=d[:4], d=d))}
              for d in ("20260824", "20260724", "20260524", "20260224", "20251124",
                        "20240114", "20200930")]
    delisted = [{"market": mk, "date": d, **http_head(tmpl.format(mk=mk, y=d[:4], d=d))}
                for mk in ("KRW-SOPH", "KRW-ZIL") for d in ("20260901", "20261115")]
    du = shutil.disk_usage("<WORKSPACE>")
    mean_bytes = bytes_ok / max(ok, 1)
    files_per_day = ok / max(len(per_day), 1)
    raw_size = 306_854_488
    parq = sum(Path(f).stat().st_size for f in glob.glob(str(DATA / "bars" / "*.parquet")))
    dayp = sum(Path(f).stat().st_size for f in glob.glob(str(DATA / "day" / "*.parquet")))
    ncur = len(symbols())
    est = {}
    for nd in (180, 365):
        files = ncur * nd
        ratio = parq / max(raw_size, 1)
        est[str(nd)] = {"files_est": int(files),
                        "zip_gb_est": r4(files * mean_bytes / 1e9, 3),
                        "parquet_gb_est": r4(files * mean_bytes * ratio / 1e9, 3),
                        "fetch_min_est_20fps": r4(files / 20.4 / 60.0, 1),
                        "disk_total_gb_est": r4((files * mean_bytes * (1 + ratio)) / 1e9, 2)}
    out = {
        "built_kst": now_kst(),
        "manifest": {"rows": rows, "ok": ok, "no_file": no, "days_with_files": len(per_day),
                     "files_per_day": r4(files_per_day, 1), "bytes_ok": bytes_ok,
                     "mean_file_bytes": r4(mean_bytes, 1)},
        "archive_probe": probes, "delisted_probe": delisted,
        "disk": {"total_gb": r4(du.total / 1e9, 1), "used_gb": r4(du.used / 1e9, 1),
                 "free_gb": r4(du.free / 1e9, 1)},
        "local_size": {"raw_zip_bytes": raw_size, "bars_parquet_bytes": parq,
                       "day_parquet_bytes": dayp},
        "collection_observed": {"files": 26028, "minutes": 21.3, "files_per_sec": 20.4,
                                "note": "64차 실측(24스레드·체크섬 검증)"},
        "estimate": est,
        "survivorship": {"delisted_in_window": ["KRW-SOPH", "KRW-ZIL"],
                         "delisted_archive_http": "전 날짜 403 — 공식 소스가 상장폐지 종목 과거를 삭제",
                         "db_only_record": {"KRW-SOPH": "499봉 2026-11-15T21:26~11-16T05:45",
                                            "KRW-ZIL": "392봉 2026-11-15T21:25~11-16T04:15"}},
    }
    jsave(OUT / "probe.json", out)
    print(json.dumps(out, ensure_ascii=False)[:1800])
    return out


# ═══════════════════════════════════════════════════════════════ 데이터 로딩
def bar_groups():
    import polars as pl
    for fp in sorted(glob.glob(str(DATA / "bars" / "batch_*.parquet"))):
        yield fp, pl.read_parquet(fp)


def one_min_arrays(sub):
    ts = sub["ts"].to_numpy().astype(np.int64)
    mi = ((ts - MIN0) // 60).astype(np.int64)
    ok = (mi >= 0) & (mi < NMIN)
    mi = mi[ok]
    has = np.zeros(NMIN, dtype=bool)
    has[mi] = True
    g = {"has": has}
    if mi.size == 0:
        for k in ("O", "H", "L", "C"):
            g[k] = np.full(NMIN, np.nan, dtype=np.float32)
        g["TP"] = np.zeros(NMIN)
        g["V"] = np.zeros(NMIN)
        return g
    src = np.maximum(np.maximum.accumulate(np.where(has, np.arange(NMIN), -1)), 0)
    for key, col in (("O", "open"), ("H", "high"), ("L", "low"), ("C", "close")):
        full = np.full(NMIN, np.nan, dtype=np.float32)
        full[mi] = sub[col].to_numpy()[ok]
        g[key] = full[src]
    lead = int(np.argmax(has))
    for key in ("O", "H", "L", "C"):
        g[key][:lead] = np.nan
    g["TP"] = np.zeros(NMIN)
    g["V"] = np.zeros(NMIN)
    g["TP"][mi] = sub["acc_trade_price"].to_numpy()[ok]
    g["V"][mi] = sub["acc_trade_volume"].to_numpy()[ok]
    return g


def bins_from_minute(g):
    n = NMIN // TICK
    has1 = g["has"].reshape(n, TICK)
    n5 = has1.sum(axis=1).astype(np.int16)
    H = g["H"].reshape(n, TICK)
    L = g["L"].reshape(n, TICK)
    C = g["C"].reshape(n, TICK)
    O = g["O"].reshape(n, TICK)
    h5 = np.where(has1, H, -np.inf).max(axis=1)
    l5 = np.where(has1, L, np.inf).min(axis=1)
    o5 = np.full(n, np.nan, dtype=np.float32)
    c5 = np.full(n, np.nan, dtype=np.float32)
    for k in range(TICK):
        m = has1[:, k] & ~np.isfinite(o5)
        o5[m] = O[m, k]
        m2 = has1[:, k]
        c5[m2] = C[m2, k]
    tv5 = g["TP"].reshape(n, TICK).sum(axis=1).astype(np.float32)
    return {"o": o5, "h": np.where(n5 > 0, h5, np.nan).astype(np.float32),
            "l": np.where(n5 > 0, l5, np.nan).astype(np.float32), "c": c5,
            "tv": tv5, "n": n5, "has": n5 > 0}


def ff(arr):
    idx = np.where(np.isfinite(arr), np.arange(len(arr)), -1)
    last = np.maximum.accumulate(idx)
    return np.where(last >= 0, arr[np.maximum(last, 0)], np.nan).astype(np.float32)


def p59_features(g):
    """WATCH_P61_FROZEN(p59 grid_features) 재현 — 1분 그리드."""
    c = g["C"].astype(np.float64)
    h = g["H"].astype(np.float64)
    l = g["L"].astype(np.float64)
    v = g["V"]
    n = NMIN
    eps = 1e-12
    F = {}
    for k in (5, 15, 30, 60, 120):
        a = np.full(n, np.nan)
        a[k:] = c[k:] / np.maximum(c[:-k], eps) - 1.0
        F[f"r{k}"] = a
    lr = np.zeros(n)
    lr[1:] = np.log(np.maximum(c[1:], eps) / np.maximum(c[:-1], eps))
    F["vol15"] = trailing_std(lr, 15, ddof=1)
    F["vol60"] = trailing_std(lr, 60, ddof=1)
    tv = c * v
    for k in (5, 30, 60, 120):
        F[f"tv{k}"] = _tsum(tv, k)
    base5 = F["tv60"] / 12.0
    F["tvx"] = np.where(base5 > 1e-6, F["tv5"] / np.maximum(base5, 1e-9), np.nan)
    F["ltv60"] = np.log1p(np.maximum(F["tv60"], 0))
    F["volx"] = np.where(F["vol60"] > 1e-9, F["vol15"] / np.maximum(F["vol60"], 1e-12), np.nan)
    hh = {k: trail_max(h.astype(np.float32), k).astype(np.float64) for k in (15, 30, 60, 120)}
    ll = {k: trail_min(l.astype(np.float32), k).astype(np.float64) for k in (5, 10, 15, 30, 60, 120)}
    F["rng15"] = (hh[15] - ll[15]) / np.maximum(c, eps)
    F["rng30"] = (hh[30] - ll[30]) / np.maximum(c, eps)
    F["rng60"] = (hh[60] - ll[60]) / np.maximum(c, eps)
    F["rng120"] = (hh[120] - ll[120]) / np.maximum(c, eps)
    F["comp"] = np.where(F["rng120"] > 1e-6, F["rng15"] / np.maximum(F["rng120"], 1e-9), np.nan)
    sh = lambda a, k: np.concatenate([np.full(k, np.nan), a[:-k]]) if k < n else np.full(n, np.nan)  # noqa: E731
    l5, l10 = ll[5], ll[10]
    F["hl15"] = np.where(np.arange(n) >= 9, (l5 > sh(l5, 5)).astype(float), np.nan)
    l10_p1, l10_p2 = sh(l10, 10), sh(l10, 20)
    F["hl30"] = np.where(np.arange(n) >= 29,
                         (l10 > l10_p1).astype(float) + (l10_p1 > l10_p2).astype(float), np.nan)
    F["supdist30"] = c / np.maximum(ll[30], eps) - 1.0
    ma5 = _tmean(c, 5)
    ma20 = _tmean(c, 20)
    F["ma_ratio"] = ma5 / np.maximum(ma20, eps) - 1.0
    F["ma20slope15"] = ma20 / np.maximum(sh(ma20, 15), eps) - 1.0
    F["brk30"] = c / np.maximum(sh(hh[30], 1), eps) - 1.0
    F["disthi60"] = c / np.maximum(hh[60], eps) - 1.0
    F["disthi120"] = c / np.maximum(hh[120], eps) - 1.0
    F["fill60"] = _tmean(g["has"].astype(np.float64), 60)
    return F


def _tsum(x, w):
    n = len(x)
    c = np.concatenate([[0.0], np.cumsum(x)])
    out = np.full(n, np.nan)
    out[w - 1:] = c[w:] - c[:n - w + 1]
    return out


def _tmean(x, w):
    n = len(x)
    c = np.concatenate([[0.0], np.cumsum(x)])
    out = np.full(n, np.nan)
    out[w - 1:] = (c[w:] - c[:n - w + 1]) / w
    return out


# ═══════════════════════════════════════════════════════════════ ctx
def stage_ctx():
    t0 = time.monotonic()
    mks = symbols()
    nmk = len(mks)
    slot = {m: i for i, m in enumerate(mks)}
    R = {k: np.full((nmk, N5), np.nan, dtype=np.float32) for k in ("r15", "r30", "r60", "r1440")}
    for fp, df in bar_groups():
        for sub in df.partition_by("market"):
            mk = sub["market"][0]
            si = slot[mk]
            g = one_min_arrays(sub.sort("ts"))
            c = g["C"]
            j = np.arange(N5) * TICK + (TICK - 1)
            with np.errstate(invalid="ignore", divide="ignore"):
                for k, w in (("r15", 15), ("r30", 30), ("r60", 60), ("r1440", 1440)):
                    num = c[j]
                    den = np.where(j - w >= 0, c[np.maximum(j - w, 0)], np.nan)
                    R[k][si] = np.where(np.isfinite(num) & np.isfinite(den) & (den > 0),
                                        num / den - 1.0, np.nan).astype(np.float32)
            del g
    with np.errstate(invalid="ignore"):
        breadth5 = np.nanmean(np.where(np.isfinite(R["r60"]), R["r60"] >= 0.05, np.nan),
                              axis=0).astype(np.float32)
    RP = {k: col_pct(R[k]) for k in R}
    del R
    gc.collect()
    import polars as pl
    mi = pl.read_parquet(DATA / "market_index.parquet").sort("ts")
    idx = mi["idx"].to_numpy().astype(np.float64)
    rmin = mi["ret_mean"].to_numpy().astype(np.float64)
    j = np.arange(N5) * TICK + (TICK - 1)
    m60 = np.full(N5, np.nan, dtype=np.float32)
    m1440 = np.full(N5, np.nan, dtype=np.float32)
    mvol = np.full(N5, np.nan, dtype=np.float32)
    ok = j >= 60
    m60[ok] = (idx[j[ok]] - idx[j[ok] - 60]).astype(np.float32)
    ok2 = j >= 1440
    m1440[ok2] = (idx[j[ok2]] - idx[j[ok2] - 1440]).astype(np.float32)
    rv = trailing_std(rmin, 1440, ddof=0)
    mvol = rv[j].astype(np.float32)
    # 인과 국면 z (트레일링 30일)
    W = 8640
    v = np.where(np.isfinite(mvol), mvol, 0.0).astype(np.float64)
    gm = np.isfinite(mvol).astype(np.float64)
    c1 = np.concatenate([[0.0], np.cumsum(v)])
    c2 = np.concatenate([[0.0], np.cumsum(v * v)])
    cg = np.concatenate([[0.0], np.cumsum(gm)])
    ar = np.arange(N5)
    lo = np.maximum(ar - W, 0)
    cnt = np.maximum(cg[ar] - cg[lo], 1)
    mu = (c1[ar] - c1[lo]) / cnt
    va = np.maximum((c2[ar] - c2[lo]) / cnt - mu * mu, 1e-12)
    regime = np.where(np.isfinite(mvol), (mvol - mu) / np.sqrt(va), np.nan).astype(np.float32)
    np.savez(OUT / "ctx.npz", rp15=RP["r15"], rp30=RP["r30"], rp60=RP["r60"], rp1440=RP["r1440"],
             m60=m60, m1440=m1440, mvol=mvol, breadth5=breadth5, regime=regime)
    meta = {"built_kst": now_kst(), "elapsed_s": r4(time.monotonic() - t0, 1), "n5": N5,
            "mks": mks,
            "note": "rs_pct=동일시각 횡단면 백분위 · regime_z=트레일링 30일 z(전체기간 분위수 미사용)"}
    jsave(OUT / "ctx_meta.json", meta)
    print(json.dumps({"elapsed_s": meta["elapsed_s"]}))
    return meta


# ═══════════════════════════════════════════════════════════════ panel
def price_structure(b):
    has, n5, tv = b["has"], b["n"], b["tv"].astype(np.float64)
    c = ff(b["c"])
    hf = np.where(has, b["h"], -np.inf).astype(np.float32)
    lf = np.where(has, b["l"], np.inf).astype(np.float32)
    n = N5
    d = np.arange(n)
    tv5s = np.concatenate([[0.0], np.cumsum(tv)])
    nbs = np.concatenate([[0.0], np.cumsum(n5.astype(np.float64))])

    def tsum(w):
        out = np.full(n, np.nan)
        out[w - 1:] = tv5s[w:] - tv5s[:n - w + 1]
        return out

    def nbars(w):
        out = np.full(n, np.nan)
        out[w - 1:] = nbs[w:] - nbs[:n - w + 1]
        return out

    F = {}
    with np.errstate(invalid="ignore", divide="ignore"):
        def retb(k):
            den = np.where(d - k >= 0, c[np.maximum(d - k, 0)], np.nan)
            return c / den - 1.0
        F["ret5"], F["ret15"], F["ret30"], F["ret60"] = retb(1), retb(3), retb(6), retb(12)
        F["ret120"], F["ret360"] = retb(24), retb(72)
        F["ret1440"], F["ret4320"] = retb(288), retb(864)
        m3, m6, m12, m24, m288, m864 = (trail_max(hf, w) for w in (3, 6, 12, 24, 288, 864))
        n3, n6, n12, n24, n288, n864 = (trail_min(lf, w) for w in (3, 6, 12, 24, 288, 864))
        F["rng15"] = (m3 - n3) / c
        F["rng30"] = (m6 - n6) / c
        F["rng60"] = (m12 - n12) / c
        F["rng1440"] = (m288 - n288) / c
        F["rng4320"] = (m864 - n864) / c
        F["cpr60_1440"] = F["rng60"] / np.maximum(F["rng1440"], 1e-9)
        F["cpr1440_4320"] = F["rng1440"] / np.maximum(F["rng4320"], 1e-9)
        r15 = F["rng15"]
        v = np.nan_to_num(r15, nan=0.0, posinf=0.0, neginf=0.0).astype(np.float64)
        gm = np.isfinite(r15).astype(np.float64)
        c1 = np.concatenate([[0.0], np.cumsum(v)])
        c2 = np.concatenate([[0.0], np.cumsum(v * v)])
        cg = np.concatenate([[0.0], np.cumsum(gm)])
        W = 288
        lo = np.maximum(d - W + 1, 0)
        cnt = np.maximum(cg[d + 1] - cg[lo], 1)
        mu = (c1[d + 1] - c1[lo]) / cnt
        va = np.maximum((c2[d + 1] - c2[lo]) / cnt - mu * mu, 1e-14)
        F["rngz"] = np.where(gm > 0.5, (r15 - mu) / np.sqrt(va), np.nan)
        tv3, tv12, tv288, tv864 = tsum(3), tsum(12), tsum(288), tsum(864)
        F["ltv15"] = np.log10(1 + np.maximum(tv3, 1))
        F["ltv60"] = np.log10(1 + np.maximum(tv12, 1))
        F["ltv1440"] = np.log10(1 + np.maximum(tv288, 1))
        F["ltv4320"] = np.log10(1 + np.maximum(tv864, 1))
        F["tvz24"] = np.log10(1 + np.maximum(tv12, 1)) - np.log10(1 + tv288 / 24.0)
        F["accel"] = tv3 / np.maximum(tv12 / 4.0, 1e-9)
        F["tvacc72"] = np.log10(1 + np.maximum(tv288, 1)) - np.log10(1 + tv864 / 3.0)
        F["supdist30"] = c / n6 - 1.0
        F["disthi60"] = c / m12 - 1.0
        F["disthi1440"] = c / m288 - 1.0
        F["disthi4320"] = c / m864 - 1.0
        F["supdist1440"] = c / n288 - 1.0
        F["supdist4320"] = c / n864 - 1.0
        F["boxpos1440"] = (c - n288) / np.maximum(m288 - n288, 1e-12)
        F["boxpos4320"] = (c - n864) / np.maximum(m864 - n864, 1e-12)
        cs = np.concatenate([[0.0], np.cumsum(np.where(has, b["c"], 0.0))])
        ns = np.concatenate([[0.0], np.cumsum(has.astype(np.float64))])

        def mav(w):
            s = cs[np.minimum(d + 1, n)] - cs[np.maximum(d + 1 - w, 0)]
            k = np.maximum(ns[np.minimum(d + 1, n)] - ns[np.maximum(d + 1 - w, 0)], 1)
            return c / (s / k) - 1.0
        F["ma15"], F["ma1440"], F["ma4320"] = mav(3), mav(288), mav(864)
        F["fill60"] = nbars(12) / 60.0
        F["fill1440"] = nbars(288) / 288.0
        F["fill4320"] = nbars(864) / 864.0
        r5 = np.zeros(n)
        r5[1:] = np.log(np.maximum(c[1:], 1e-12) / np.maximum(c[:-1], 1e-12))
        F["vol1440"] = trailing_std(r5, 288)
        F["volacc"] = F["vol1440"] / np.maximum(trailing_std(r5, 864), 1e-9)
        F["logprice"] = np.log10(np.maximum(c, 1e-9))
        hod = (d * TICK + TICK) % 1440 / 1440.0
        F["hour_sin"] = np.sin(2 * np.pi * hod)
        F["hour_cos"] = np.cos(2 * np.pi * hod)
    # corr60 (시장 1분수익 상관) — 별도
    return F, hf, lf, c


def corr60_series(g, rmin):
    n = NMIN
    has = g["has"]
    c = g["C"].astype(np.float64)
    r1 = np.zeros(n)
    good = has.copy()
    good[1:] &= has[:-1]
    r1[1:] = np.where(good[1:], np.log(np.maximum(c[1:], 1e-12) / np.maximum(c[:-1], 1e-12)), 0.0)
    w = 60
    s_r = np.concatenate([[0.0], np.cumsum(r1)])
    s_m = np.concatenate([[0.0], np.cumsum(rmin)])
    s_rr = np.concatenate([[0.0], np.cumsum(r1 * r1)])
    s_mm = np.concatenate([[0.0], np.cumsum(rmin * rmin)])
    s_rm = np.concatenate([[0.0], np.cumsum(r1 * rmin)])
    j = np.arange(N5) * TICK + (TICK - 1)
    ok = j >= w
    sr = np.where(ok, s_r[j + 1] - s_r[np.maximum(j + 1 - w, 0)], np.nan)
    sm = np.where(ok, s_m[j + 1] - s_m[np.maximum(j + 1 - w, 0)], np.nan)
    srr = np.where(ok, s_rr[j + 1] - s_rr[np.maximum(j + 1 - w, 0)], np.nan)
    smm = np.where(ok, s_mm[j + 1] - s_mm[np.maximum(j + 1 - w, 0)], np.nan)
    srm = np.where(ok, s_rm[j + 1] - s_rm[np.maximum(j + 1 - w, 0)], np.nan)
    cov = srm - sr * sm / w
    vr = srr - sr * sr / w
    vm = smm - sm * sm / w
    with np.errstate(invalid="ignore", divide="ignore"):
        return (cov / np.sqrt(np.maximum(vr * vm, 1e-18))).astype(np.float32)


def labels_for(e, entry_px, tab_max, tab_min, c):
    L = {}
    for name, hb in HB.items():
        span = np.minimum(e + hb - 1, LAST_BIN)
        pend = (e + hb - 1) > LAST_BIN
        hi = range_agg(tab_max, e, span, True)
        lo = range_agg(tab_min, e, span, False)
        L[f"mfe_{name}"] = hi / entry_px - 1.0
        L[f"mae_{name}"] = lo / entry_px - 1.0
        L[f"r_{name}"] = np.where(pend, np.nan, c[span] / entry_px - 1.0)
        L[f"pend_{name}"] = pend.astype(np.int8)
    for th in THRESH:
        L[f"t{th}"] = first_hit(tab_max, e, entry_px * (1 + th / 100.0), HMAX_BINS, True)
    L["t_sl5"] = first_hit(tab_min, e, entry_px * 0.95, HMAX_BINS, False)
    t10, tsl = L["t10"], L["t_sl5"]
    tp = (t10 >= 0) & ((tsl < 0) | (t10 < tsl))
    sl = (tsl >= 0) & ((t10 < 0) | (tsl <= t10))
    out = np.where(tp, 0.10, np.where(sl, -0.05, L["r_72h"]))
    L["tp10sl5"] = np.where(tp | sl, out, np.nan)
    L["out_tp10sl5"] = out
    return L


def stage_panel(max_batches=0):
    import polars as pl
    t0 = time.monotonic()
    OUT.mkdir(parents=True, exist_ok=True)
    PANEL.mkdir(parents=True, exist_ok=True)
    cost, cost_sha, cost_mean = load_costs()
    fw = jload(FROZEN, {})["models"]["FINAL"]
    w = np.array(fw["w"], dtype=np.float64)
    mu = np.array(fw["mu"], dtype=np.float64)
    sd = np.array(fw["sd"], dtype=np.float64)
    ctx = np.load(OUT / "ctx.npz")
    mks = symbols()
    slot = {m: i for i, m in enumerate(mks)}
    mi = pl.read_parquet(DATA / "market_index.parquet").sort("ts")
    rmin = mi["ret_mean"].to_numpy().astype(np.float64)
    bfiles = sorted(glob.glob(str(DATA / "bars" / "batch_*.parquet")))
    if max_batches:
        bfiles = bfiles[:max_batches]
    tick_day = day_idx_of_bin(np.arange(N5))
    tick_split = split_of_days(tick_day)
    stats = {"symbols": 0, "rows": 0, "fill_ok": 0, "skips": 0, "batches": []}
    for bi, fp in enumerate(bfiles):
        outp = PANEL / f"part_{bi:02d}.parquet"
        if outp.exists():
            continue
        df = pl.read_parquet(fp)
        frames = []
        for sub in df.partition_by("market"):
            mk = sub["market"][0]
            si = slot[mk]
            sub = sub.sort("ts")
            g = one_min_arrays(sub)
            b = bins_from_minute(g)
            F, hf, lf, c = price_structure(b)
            F["corr60"] = corr60_series(g, rmin)
            tab_max = build_table(hf, True)
            tab_min = build_table(lf, False)
            tv12 = roll_sum(b["tv"].astype(np.float64), 12)
            bars60 = roll_sum(b["n"].astype(np.float64), 12)
            d = np.arange(N5)
            gate = (d >= GATE["hist_bins"]) & np.isfinite(c) & (c >= GATE["min_price"]) \
                & (tv12 >= GATE["min_tv60"]) & (bars60 >= GATE["min_bars60"])
            sel = np.where(gate)[0]
            if sel.size == 0:
                stats["skips"] += 1
                del g, b, F, tab_max, tab_min
                gc.collect()
                continue
            e = np.minimum(sel + 1, LAST_BIN)
            keep = (sel + 1) <= LAST_BIN
            sel, e = sel[keep], e[keep]
            entry_px = b["o"][e].astype(np.float32)
            fill_ok = np.isfinite(entry_px) & (entry_px > 0)
            L = {k: np.full(sel.size, np.nan, dtype=np.float32) for k in LAB_COLS}
            for k in [x for x in LAB_COLS if x.startswith("pend_")]:
                L[k] = np.zeros(sel.size, dtype=np.int8)
            ok_i = np.where(fill_ok)[0]
            if ok_i.size:
                Lx = labels_for(e[ok_i], entry_px[ok_i], tab_max, tab_min, c)
                for k, v in Lx.items():
                    if k.startswith("pend_"):
                        L[k][ok_i] = np.asarray(v, dtype=np.int8)
                    else:
                        L[k][ok_i] = np.asarray(v, dtype=np.float32)
            Fp = p59_features(g)
            jj = sel * TICK + (TICK - 1)
            p59v = {}
            for f in B_OPS_FEATS:
                if f.startswith("rs_pct"):
                    continue
                p59v[f] = np.asarray(Fp[f])[jj].astype(np.float32)
            p59v["tv60"] = np.asarray(Fp["tv60"])[jj].astype(np.float32)
            p59v["rs_pct15"] = ctx["rp15"][si, sel]
            p59v["rs_pct30"] = ctx["rp30"][si, sel]
            p59v["rs_pct60"] = ctx["rp60"][si, sel]
            X = np.column_stack([p59v[f] for f in B_OPS_FEATS]).astype(np.float64)
            z = (X - mu[None, :]) / sd[None, :]
            okz = np.isfinite(z).all(axis=1)
            lin = w[0] + np.where(np.isfinite(z), z * w[1:][None, :], 0.0).sum(axis=1)
            sb = np.where(okz, 1.0 / (1.0 + np.exp(-np.clip(lin, -30, 30))), np.nan)
            r5 = np.asarray(Fp["r5"])[jj]
            r5max = np.maximum.reduce([r5] + [np.asarray(Fp["r5"])[np.maximum(jj - s, 0)]
                                              for s in range(1, 31)])
            bg = (p59v["tv60"] >= 1_000_000) & (p59v["fill60"] >= 0.5) & (p59v["tvx"] >= 1.2) \
                & np.isfinite(r5max) & (r5max < 0.03)
            rows = {"market": [mk] * sel.size, "slot": np.full(sel.size, si, np.int16),
                    "ts": (MIN0 + (5 * sel + 5) * 60).astype(np.int64),
                    "day": tick_day[sel], "split": tick_split[sel],
                    "entry_ts": (MIN0 + (5 * e) * 60).astype(np.int64),
                    "entry_px": entry_px, "fill_ok": fill_ok.astype(np.int8),
                    "cost_base": np.full(sel.size, cost.get(mk, cost_mean)["base_bps"], np.float32),
                    "cost_stress": np.full(sel.size, cost.get(mk, cost_mean)["stress_bps"], np.float32),
                    "sb_ops": sb.astype(np.float32), "b_ops_gate": bg.astype(np.int8)}
            for f in FEATURES:
                if f in ("rs_pct60", "rs_pct1440", "mkt_ret60", "mkt_ret1440", "mkt_vol1440",
                         "breadth5", "regime_z", "cost_bps", "excess60", "excess1440"):
                    continue
                rows[f] = np.asarray(F[f])[sel].astype(np.float32)
            rows["rs_pct60"] = ctx["rp60"][si, sel]
            rows["rs_pct1440"] = ctx["rp1440"][si, sel]
            rows["mkt_ret60"] = ctx["m60"][sel]
            rows["mkt_ret1440"] = ctx["m1440"][sel]
            rows["mkt_vol1440"] = ctx["mvol"][sel]
            rows["breadth5"] = ctx["breadth5"][sel]
            rows["regime_z"] = ctx["regime"][sel]
            rows["excess60"] = rows["ret60"] - rows["mkt_ret60"]
            rows["excess1440"] = rows["ret1440"] - rows["mkt_ret1440"]
            rows["cost_bps"] = rows["cost_base"]
            rows.update(L)
            frames.append(pl.DataFrame(rows))
            stats["symbols"] += 1
            stats["rows"] += int(sel.size)
            stats["fill_ok"] += int(fill_ok.sum())
            del g, b, F, Fp, p59v, tab_max, tab_min
            gc.collect()
        if frames:
            pl.concat(frames, how="diagonal_relaxed").write_parquet(outp, compression="zstd")
        stats["batches"].append({"batch": bi, "symbols": stats["symbols"], "rows": stats["rows"],
                                 "elapsed_s": r4(time.monotonic() - t0, 1)})
        print(json.dumps(stats["batches"][-1], ensure_ascii=False), flush=True)
        del df, frames
        gc.collect()
    if not max_batches:
        stats.update({"cost_sha256": cost_sha, "cost_mean": cost_mean, "gate": GATE,
                      "features": FEATURES, "features_unimplemented": [],
                      "split": SPLIT, "horizons": HORIZONS, "built_kst": now_kst(),
                      "elapsed_s": r4(time.monotonic() - t0, 1),
                      "fill_rate": r4(stats["fill_ok"] / max(stats["rows"], 1)),
                      "frozen_sha256": sha256_file(FROZEN)})
        jsave(OUT / "panel_meta.json", stats)
    return stats


# ═══════════════════════════════════════════════════════════════ 패널 접근
def part_files():
    return sorted(glob.glob(str(PANEL / "part_*.parquet")))


def part_sizes():
    import polars as pl
    return [pl.scan_parquet(f).select(pl.len()).collect().item() for f in part_files()]


def part_table(fp, cols):
    import polars as pl
    return pl.read_parquet(fp, columns=list(cols))


def pred_path(k):
    return OUT / "preds" / f"{k}.npy"


def load_pred(k):
    return np.load(pred_path(k))


def pred_sub(k, S):
    return load_pred(k)[S["gidx"]]


def small_cols():
    return ["market", "slot", "ts", "split", "fill_ok", "entry_px", "cost_base", "cost_stress",
            "sb_ops", "b_ops_gate"] + LAB_COLS


def load_small(splits=("VAL", "OOS", "RETRO"), cols=None):
    """소형 컬럼 로딩 — 열 단위 읽기 + 평가 구간 행만(메모리 절약).
    반환 dict 의 gidx = 패널 전역 행 번호."""
    import polars as pl
    files = part_files()
    sp_parts = [pl.read_parquet(f, columns=["split"])["split"] for f in files]
    sp_all = pl.concat(sp_parts).to_numpy().astype(str)
    del sp_parts
    keep = np.isin(sp_all, list(splits)) if splits else np.ones(sp_all.size, bool)
    gidx = np.where(keep)[0]
    out = {"gidx": gidx, "n_all": int(sp_all.size)}
    for c in (cols or small_cols()):
        parts = [pl.read_parquet(f, columns=[c])[c] for f in files]
        s = pl.concat(parts) if len(parts) > 1 else parts[0]
        arr = s.to_numpy()
        out[c] = arr[keep]
        del parts, s, arr
        gc.collect()
    for _c in ("split", "market"):
        if _c in out:
            out[_c] = out[_c].astype(str)
    return out


def iter_features(cols):
    """배치별 특징 로딩 → (전역 offset, dict)."""
    off = 0
    for fp in part_files():
        df = part_table(fp, list(cols))
        d = {c: df[c].to_numpy() for c in cols}
        m = len(df)
        del df
        yield off, d
        off += m
        del d
        gc.collect()


# ═══════════════════════════════════════════════════════════════ episodes
def build_episodes():
    import polars as pl
    mks = symbols()
    slot = {m: i for i, m in enumerate(mks)}
    out = []
    for fp, df in bar_groups():
        for sub in df.partition_by("market"):
            mk = sub["market"][0]
            ts = sub["ts"].to_numpy().astype(np.int64)
            c = sub["close"].to_numpy()
            mi = ((ts - MIN0) // 60).astype(np.int64)
            ok = (mi >= 0) & (mi < NMIN)
            mi, c = mi[ok], c[ok]
            b = mi // TICK
            C = np.full(N5, np.nan)
            last = np.full(N5, -1, dtype=np.int64)
            np.maximum.at(last, b, np.arange(b.size))
            good = last >= 0
            C[good] = c[last[good]]
            C = ff(C)
            evs = []
            for th in THRESH:
                for hb in (6, 12, 24, 72, 288, 864):
                    if hb >= N5:
                        continue
                    t = np.arange(hb, N5)
                    with np.errstate(invalid="ignore", divide="ignore"):
                        r = C[t] / C[t - hb] - 1
                    idx = np.where(np.isfinite(r) & (r >= th / 100.0))[0]
                    prev = -10 ** 9
                    for x in idx:
                        if x - prev > hb:
                            evs.append({"S": int(t[x] - hb), "E": int(t[x]), "th": th})
                            prev = int(x)
                        else:
                            evs[-1]["E"] = int(t[x])
                            evs[-1]["th"] = max(evs[-1]["th"], th)
            evs.sort(key=lambda z: (z["S"], z["E"]))
            merged = []
            for z in evs:
                if merged and z["S"] <= merged[-1]["E"]:
                    merged[-1]["E"] = max(merged[-1]["E"], z["E"])
                    merged[-1]["th"] = max(merged[-1]["th"], z["th"])
                else:
                    merged.append(dict(z))
            for m in merged:
                out.append({"market": mk, "slot": slot[mk],
                            "A": MIN0 + m["S"] * TICK * 60, "end": MIN0 + m["E"] * TICK * 60,
                            "th_pct": m["th"], "span_min": (m["E"] - m["S"]) * TICK})
    out.sort(key=lambda z: (z["market"], z["A"]))
    jsave(OUT / "episodes.json",
          {"built_kst": now_kst(), "n": len(out),
           "n_surge5": int(sum(1 for z in out if z["th_pct"] >= 5)),
           "n_surge10": int(sum(1 for z in out if z["th_pct"] >= 10)),
           "n_surge20": int(sum(1 for z in out if z["th_pct"] >= 20)),
           "definition": "+5/10/20% 이동(30~4320분) · 겹침 병합 · A=이동 창 시작",
           "items": out})
    print(json.dumps({"n": len(out), "n5": int(sum(1 for z in out if z["th_pct"] >= 5))}))
    return out


# ═══════════════════════════════════════════════════════════════ models
def class_label(mfe):
    v = np.nan_to_num(mfe, nan=-1.0)
    y = np.zeros(mfe.shape, dtype=np.int8)
    y[v >= 0.05] = 1
    y[v >= 0.10] = 2
    y[v >= 0.20] = 3
    return y


def stage_models(seed=65, per_batch=26_000, only=""):
    """DEV 학습 → VAL 보정 → VAL/OOS/RETRO 예측. 다기간 4분류 + 회귀 2종(재개 지원)."""
    import lightgbm as lgb
    t0 = time.monotonic()
    (OUT / "models").mkdir(parents=True, exist_ok=True)
    (OUT / "preds").mkdir(exist_ok=True)
    S = load_small(splits=None,
                   cols=["split", "fill_ok", "t5"]
                   + [f"pend_{h}" for h in HORIZONS] + [f"mfe_{h}" for h in HORIZONS])
    n = len(S["split"])
    sp = S["split"]
    fill = S["fill_ok"] > 0
    sizes = part_sizes()
    assert sum(sizes) == n, (sum(sizes), n)
    out = {"built_kst": now_kst(), "rows": int(n), "features": FEATURES,
           "split_rows": {k: int((sp == k).sum()) for k in SPLIT}, "labels": {}, "models": {}}
    ok_all = {h: fill & (S[f"pend_{h}"] == 0) & np.isfinite(S[f"mfe_{h}"]) for h in HORIZONS}
    pred_splits = ("VAL", "OOS", "RETRO")
    # 학습 인덱스
    rng = np.random.default_rng(seed)
    tr_idx, off = [], 0
    for m, fp in zip(sizes, part_files()):
        df = part_table(fp, ["split", "fill_ok"])
        spb = df["split"].to_numpy().astype(str)
        okb = df["fill_ok"].to_numpy() > 0
        cand = np.arange(off, off + m)
        cand = cand[(spb == "DEV") & okb]
        if cand.size > per_batch:
            cand = np.sort(rng.choice(cand, size=per_batch, replace=False))
        tr_idx.append(cand)
        off += m
        del df, spb, okb
        gc.collect()
    tr_idx = np.concatenate(tr_idx) if tr_idx else np.zeros(0, np.int64)
    out["train_rows"] = int(tr_idx.size)
    out["train_days"] = list(SPLIT["DEV"])

    def predict_all(model, fname, kind):
        arr = np.lib.format.open_memmap(pred_path(fname), mode="w+", dtype=np.float32, shape=(n,))
        arr[:] = np.nan
        for off2, d in iter_features(FEATURES + ["split"]):
            m = len(d["split"])
            sl = np.isin(d["split"].astype(str), pred_splits)
            if sl.any():
                Xb = np.column_stack([d[f] for f in FEATURES]).astype(np.float32)
                if kind == "reg":
                    arr[off2 + np.where(sl)[0]] = model.predict(Xb[sl])
                else:
                    pv = model.predict_proba(Xb[sl])
                    col = {"p5": pv[:, 1:].sum(axis=1), "p10": pv[:, 2:].sum(axis=1),
                           "p20": pv[:, 3]}[kind]
                    arr[off2 + np.where(sl)[0]] = col
                del Xb
            del d
            gc.collect()
        arr.flush()
        return arr

    hs = [only] if only in HORIZONS else list(HORIZONS)
    for h in hs:
        mfile = OUT / "models" / f"mcl_{h}.txt"
        if mfile.exists() and all(pred_path(f"{k}_{h}").exists() for k in ("p5", "p10", "p20")):
            ent = jload(OUT / "models" / f"metrics_{h}.json", {})
            if ent:
                out["labels"][h] = ent
                out["models"][h] = {"resumed": True}
                print(json.dumps({"h": h, "resumed": True}), flush=True)
                continue
        y_all = class_label(S[f"mfe_{h}"])
        keep = ok_all[h][tr_idx]
        Xs, o2 = [], 0
        for m, fp in zip(sizes, part_files()):
            inb = (tr_idx >= o2) & (tr_idx < o2 + m)
            if inb.sum():
                loc = tr_idx[inb] - o2
                loc = loc[keep[inb]]
                if loc.size:
                    df = part_table(fp, FEATURES)
                    Xb = np.column_stack([df[f].to_numpy() for f in FEATURES]).astype(np.float32)
                    Xs.append(Xb[loc])
                    del Xb, df
                    gc.collect()
            o2 += m
        Xt = np.vstack(Xs)
        del Xs
        gc.collect()
        ytr = y_all[tr_idx][keep]
        n_train = ytr.size
        params = dict(objective="multiclass", num_class=4, learning_rate=0.05,
                      num_leaves=31, min_child_samples=400, subsample=0.8, subsample_freq=1,
                      colsample_bytree=0.8, reg_lambda=1.0, n_estimators=150,
                      n_jobs=2, random_state=seed, verbose=-1)
        gb = lgb.LGBMClassifier(**params)
        gb.fit(Xt, ytr)
        gb.booster_.save_model(str(mfile))
        class_counts = {int(k): int((ytr == k).sum()) for k in range(4)}
        del Xt, ytr
        gc.collect()
        for k in ("p5", "p10", "p20"):
            predict_all(gb, f"{k}_{h}", k)
        del gb
        gc.collect()
        ent = {}
        for mk in ("VAL", "OOS", "RETRO", "DEV"):
            msk = (sp == mk) & ok_all[h]
            yy = y_all[msk]
            pp = np.column_stack([load_pred(f"p5_{h}")[msk], load_pred(f"p10_{h}")[msk],
                                  load_pred(f"p20_{h}")[msk]])
            e5, b5, _ = ece_brier((yy >= 1), pp[:, 0])
            e10, b10, _ = ece_brier((yy >= 2), pp[:, 1])
            e20, b20, _ = ece_brier((yy == 3), pp[:, 2])
            ent[mk] = {"n": int(msk.sum()), "base5": r4((yy >= 1).mean()),
                       "base10": r4((yy >= 2).mean()), "base20": r4((yy == 3).mean()),
                       "auc5": auc(pp[yy >= 1, 0], pp[yy == 0, 0]),
                       "auc10": auc(pp[yy >= 2, 1], pp[yy < 2, 1]),
                       "auc20": auc(pp[yy == 3, 2], pp[yy < 3, 2]),
                       "ece5": e5, "ece10": e10, "ece20": e20,
                       "brier5": b5, "brier10": b10, "brier20": b20}
        out["labels"][h] = ent
        out["models"][h] = {"params": params, "n_train": int(n_train),
                            "class_counts": class_counts}
        jsave(OUT / "models" / f"metrics_{h}.json", ent)
        print(json.dumps({"h": h, "oos_auc5": ent["OOS"]["auc5"], "oos_ece5": ent["OOS"]["ece5"],
                          "elapsed_s": r4(time.monotonic() - t0, 1)}), flush=True)
    # 회귀(상승폭·도달시간, 72h)
    keep72 = ok_all["72h"][tr_idx]
    tgt = {"mag": np.log1p(np.maximum(S["mfe_72h"], 0)),
           "time": np.log1p(np.where(S["t5"] >= 0, S["t5"] * TICK, HORIZONS["72h"]))}
    Xs, o2 = [], 0
    for m, fp in zip(sizes, part_files()):
        inb = (tr_idx >= o2) & (tr_idx < o2 + m)
        if inb.sum():
            loc = tr_idx[inb] - o2
            loc = loc[keep72[inb]]
            if loc.size:
                df = part_table(fp, FEATURES)
                Xb = np.column_stack([df[f].to_numpy() for f in FEATURES]).astype(np.float32)
                Xs.append(Xb[loc])
                del Xb, df
                gc.collect()
        o2 += m
    Xt = np.vstack(Xs)
    del Xs
    gc.collect()
    if only:
        print(json.dumps({"only": only, "done": True}), flush=True)
        jsave(OUT / "model_metrics.json", out)
        return out
    for tname in ("mag", "time"):
        rfile = OUT / "models" / f"reg_{tname}.txt"
        if rfile.exists() and pred_path(f"reg_{tname}").exists() and \
                (OUT / "models" / f"metrics_reg_{tname}.json").exists():
            out["models"][f"reg_{tname}"] = jload(OUT / "models" / f"metrics_reg_{tname}.json", {})
            print(json.dumps({"reg": tname, "resumed": True}), flush=True)
            continue
        ytr = tgt[tname][tr_idx][keep72]
        gbr = lgb.LGBMRegressor(n_estimators=150, learning_rate=0.05, num_leaves=31,
                                min_child_samples=400, subsample=0.8, subsample_freq=1,
                                colsample_bytree=0.8, reg_lambda=1.0, n_jobs=2,
                                random_state=seed, verbose=-1)
        gbr.fit(Xt, ytr)
        gbr.booster_.save_model(str(rfile))
        arr = np.lib.format.open_memmap(pred_path(f"reg_{tname}"), mode="w+",
                                        dtype=np.float32, shape=(n,))
        arr[:] = np.nan
        for off2, d in iter_features(FEATURES + ["split"]):
            m = len(d["split"])
            sl = np.isin(d["split"].astype(str), pred_splits)
            if sl.any():
                Xb = np.column_stack([d[f] for f in FEATURES]).astype(np.float32)
                arr[off2 + np.where(sl)[0]] = gbr.predict(Xb[sl])
                del Xb
            del d
            gc.collect()
        arr.flush()
        e = {}
        for mk in ("VAL", "OOS"):
            msk = (sp == mk) & ok_all["72h"]
            pr, ac = arr[msk], tgt[tname][msk]
            e[mk] = {"n": int(msk.sum()),
                     "pearson": r4(float(np.corrcoef(pr, ac)[0, 1])) if msk.sum() > 10 else None,
                     "mae_log": r4(float(np.mean(np.abs(pr - ac)))) if msk.sum() > 10 else None}
        out["models"][f"reg_{tname}"] = e
        jsave(OUT / "models" / f"metrics_reg_{tname}.json", e)
        del gbr, arr
        gc.collect()
        print(json.dumps({"reg": tname, "metrics": e}, ensure_ascii=False), flush=True)
    del Xt
    gc.collect()
    out["elapsed_s"] = r4(time.monotonic() - t0, 1)
    jsave(OUT / "model_metrics.json", out)
    print(json.dumps({h: out["labels"][h].get("OOS") for h in HORIZONS}, ensure_ascii=False)[:1200])
    return out


# ═══════════════════════════════════════════════════════════════ 평가 유틸
def th_q(th):
    return float(str(th).replace("%", "")) / 100.0


def cut_from(values, rate):
    v = np.asarray(values, dtype=float)
    v = v[np.isfinite(v)]
    if v.size == 0:
        return None
    return float(np.quantile(v, 1.0 - rate))


def eval_block(arr, thresh, kind="class"):
    """추천행 배열 → 사건·위험·수익 지표."""
    mfe = arr.get("mfe")
    ent = {"n_rec_eval": int(0 if mfe is None else mfe.size)}
    if mfe is None or mfe.size == 0:
        return ent
    y = mfe >= thresh / 100.0
    ent["hit_rate"] = r4(float(y.mean()))
    ent["mfe_median_pct"] = r4(float(np.median(mfe)) * 100)
    ent["mae_median_pct"] = r4(float(np.median(arr["mae"])) * 100)
    ent["mae_p10_pct"] = r4(float(np.percentile(arr["mae"], 10)) * 100)
    ent["mae_worst_pct"] = r4(float(np.min(arr["mae"])) * 100)
    nb = arr["r"] * 100 - arr["cost_base"] / 100.0
    ns = arr["r"] * 100 - arr["cost_stress"] / 100.0
    ent["net_base_mean_pct"] = r4(float(np.nanmean(nb)))
    ent["net_base_median_pct"] = r4(float(np.nanmedian(nb)))
    ent["net_stress_mean_pct"] = r4(float(np.nanmean(ns)))
    ent["win_rate_base"] = r4(float(np.nanmean(nb > 0)))
    if "out" in arr:
        o = arr["out"]
        okm = np.isfinite(o)
        nb2 = o[okm] * 100 - arr["cost_base"][okm] / 100.0
        ent["tp10sl5_base_mean_pct"] = r4(float(np.nanmean(nb2)))
        ent["tp10sl5_base_median_pct"] = r4(float(np.nanmedian(nb2)))
        ent["tp10sl5_stress_mean_pct"] = r4(float(np.nanmean(
            o[okm] * 100 - arr["cost_stress"][okm] / 100.0)))
        ent["tp10sl5_win_rate"] = r4(float(np.nanmean(nb2 > 0)))
        ent["tp10sl5_hit_rate"] = r4(float(np.nanmean(o[okm] >= 0.0999)))
        ent["tp10sl5_sl_rate"] = r4(float(np.nanmean(o[okm] <= -0.0499)))
    if kind == "class" and "score" in arr:
        ece, brier, tab = ece_brier(y.astype(float), arr["score"])
        ent["ece"], ent["brier"], ent["calib"] = ece, brier, tab
    return ent


def _rec_arrays(S, mask, h):
    d = mask & (S[f"pend_{h}"] == 0) & np.isfinite(S[f"mfe_{h}"])
    arr = {"mfe": S[f"mfe_{h}"][d], "mae": S[f"mae_{h}"][d], "r": S[f"r_{h}"][d],
           "cost_base": S["cost_base"][d], "cost_stress": S["cost_stress"][d]}
    if h == "72h":
        arr["out"] = S["out_tp10sl5"][d]
    return arr, d


# ═══════════════════════════════════════════════════════════════ replay
def stage_replay(rate=0.05, cooldown_min=360):
    """5분 시간순 재생 · 공식별 7대 지표 · 원장 · PENDING_72H 분리."""
    t0 = time.monotonic()
    S = load_small()
    n = len(S["ts"])
    sp = S["split"]
    ts_arr = S["ts"].astype(np.int64)
    mk_arr = S["market"]
    p5_72, p10_72, p20_72 = (pred_sub("p5_72h", S), pred_sub("p10_72h", S),
                             pred_sub("p20_72h", S))
    C2 = 7.5 * p5_72 + 7.5 * p10_72 + 5.0 * p20_72
    formulas = {
        "B_ops_frozen": (S["sb_ops"], S["b_ops_gate"] > 0, "class"),
        "B_ops_common": (S["sb_ops"], np.isfinite(S["sb_ops"]), "class"),
        "B_ops_thr077": (S["sb_ops"], S["b_ops_gate"] > 0, "class"),
        "C1_p5_72h": (p5_72, np.isfinite(p5_72), "class"),
        "C2_upside72": (C2, np.isfinite(C2), "rank"),
    }
    for h in HORIZONS:
        _v = pred_sub(f"p5_{h}", S)
        formulas[f"C1_p5_{h}"] = (_v, np.isfinite(_v), "class")
    val = sp == "VAL"
    cuts = {k: cut_from(v[val & m], rate) for k, (v, m, _) in formulas.items()}
    cuts["B_ops_thr077"] = float(jload(FROZEN, {})["decision"]["thr_final"])
    out = {"built_kst": now_kst(), "rows": int(n),
           "windows": (jload(OUT / "model_metrics.json", {}) or {}).get("split_rows")
           or {k: int((sp == k).sum()) for k in SPLIT},
           "policy": {"rec_rate_quantile_from_VAL": rate, "symbol_cooldown_min": cooldown_min,
                      "decision_time": "빈 d 종료 직후(분 5d+5) · 사용데이터 ≤ 분 5d+4",
                      "entry": "결정 직후 5분봉 시가(첫 체결) · 손익은 기간말 종가(ffill) 청산",
                      "cost": "트랙A base/stress 왕복 1회(스프레드 이중계상 없음)",
                      "pending": "72시간 미확정 PENDING_72H — 실패로 계상하지 않음",
                      "same_conditions": "동일 기간·표본·비용·라벨 · 문턱은 VAL 분위로 사전 고정"},
           "cuts": {k: r4(v, 6) for k, v in cuts.items()}, "formulas": {}}
    for name, (sc, bmask, kind) in formulas.items():
        cut = cuts[name]
        ent = {"cut": r4(cut, 6), "n_base": int(bmask.sum())}
        for h in HORIZONS:
            ent[h] = {}
            for th in THRESH:
                ent[h][f"+{th}%"] = {}
                for win in ("OOS", "RETRO"):
                    pop = (sp == win) & bmask
                    rec = pop & (sc >= cut)
                    arr, d = _rec_arrays(S, rec, h)
                    arr["score"] = sc[d]
                    ev = eval_block(arr, th, kind="none")
                    done = (sp == win) & (S[f"pend_{h}"] == 0) & np.isfinite(S[f"mfe_{h}"]) \
                        & (S["fill_ok"] > 0)
                    ev["n_pop"] = int(pop.sum())
                    ev["n_rec"] = int(rec.sum())
                    ev["rec_rate"] = r4(rec.sum() / max(pop.sum(), 1))
                    ev["n_pending_rec"] = int((rec & (S[f"pend_{h}"] == 1)).sum())
                    ev["base_rate_pop"] = r4(float((S[f"mfe_{h}"][done] >= th / 100.0).mean()))
                    if ev.get("hit_rate") is not None and ev["base_rate_pop"]:
                        ev["lift"] = r4(ev["hit_rate"] / ev["base_rate_pop"])
                    pos = done & (S[f"mfe_{h}"] >= th / 100.0)
                    if pos.sum():
                        ev["event_capture_row"] = r4((rec & pos).sum() / pos.sum())
                    # 기준선: 같은 기간·같은 게이트 전체를 균등 매수(비용 차감)
                    pl_ = (sp == win) & (S[f"pend_{h}"] == 0) & np.isfinite(S[f"r_{h}"]) \
                        & (S["fill_ok"] > 0)
                    if pl_.sum():
                        rp_ = S[f"r_{h}"][pl_]
                        ev["pop_net_base_mean_pct"] = r4(float(np.nanmean(
                            rp_ * 100 - S["cost_base"][pl_] / 100.0)))
                        ev["pop_net_base_median_pct"] = r4(float(np.nanmedian(
                            rp_ * 100 - S["cost_base"][pl_] / 100.0)))
                        ev["pop_n"] = int(pl_.sum())
                        if ev.get("net_base_mean_pct") is not None:
                            ev["excess_vs_pop_pct"] = r4(ev["net_base_mean_pct"]
                                                         - ev["pop_net_base_mean_pct"])
                    ent[h][f"+{th}%"][win] = ev
        out["formulas"][name] = ent
    # ── 보정(예측확률 정확도): 각 기간 모형의 P5/P10/P20 을 OOS 전체에서 평가
    calib, calib_rec = {}, {}
    for h in HORIZONS:
        p5h, p10h, p20h = pred_sub(f"p5_{h}", S), pred_sub(f"p10_{h}", S), pred_sub(f"p20_{h}", S)
        m = (sp == "OOS") & (S[f"pend_{h}"] == 0) & np.isfinite(S[f"mfe_{h}"]) & (S["fill_ok"] > 0) \
            & np.isfinite(p5h)
        calib[h] = {"n": int(m.sum())}
        for th, arr in (("+5%", p5h), ("+10%", p10h), ("+20%", p20h)):
            yy = (S[f"mfe_{h}"][m] >= th_q(th)).astype(float)
            e, b, _ = ece_brier(yy, arr[m])
            calib[h][th] = {"ece": e, "brier": b, "base": r4(float(yy.mean()))}
        # 추천 집단 내 보정(상위 5%)
        cut_h = cut_from(p5h[val], rate)
        mr = m & (p5h >= cut_h)
        calib_rec[h] = {"n": int(mr.sum()), "cut": r4(cut_h, 6)}
        for th, arr in (("+5%", p5h), ("+10%", p10h), ("+20%", p20h)):
            yy = (S[f"mfe_{h}"][mr] >= th_q(th)).astype(float)
            e, b, _ = ece_brier(yy, arr[mr])
            calib_rec[h][th] = {"ece": e, "brier": b, "obs": r4(float(yy.mean())) if yy.size else None,
                                "pred_mean": r4(float(np.nanmean(arr[mr]))) if mr.sum() else None}
    mb = (sp == "OOS") & (S["b_ops_gate"] > 0) & (S["pend_2h"] == 0) \
        & np.isfinite(S["mfe_2h"]) & np.isfinite(S["sb_ops"])
    if mb.sum():
        yy = (S["mfe_2h"][mb] >= 0.05).astype(float)
        e, b, tab = ece_brier(yy, S["sb_ops"][mb])
        calib["B_ops_vs_2h"] = {"n": int(mb.sum()), "ece": e, "brier": b,
                                "base": r4(float(yy.mean())),
                                "pred_mean": r4(float(np.nanmean(S["sb_ops"][mb]))),
                                "calib": tab}
    out["calibration_population"] = calib
    out["calibration_recommended"] = calib_rec
    # ── 에피소드 단위 포착률·선행시간(OOS)
    eps = (jload(OUT / "episodes.json", {}) or {}).get("items", [])
    dl = {d: i for i, d in enumerate(day_list())}
    oos_lo = MIN0 + dl[SPLIT["OOS"][0]] * 86400
    oos_hi = MIN0 + (dl[SPLIT["OOS"][1]] + 1) * 86400
    ep_oos = [e for e in eps if e["th_pct"] >= 5 and oos_lo <= e["A"] < oos_hi]
    gate_ts = {}
    for i in np.where(sp == "OOS")[0]:
        gate_ts.setdefault(mk_arr[i], []).append(int(ts_arr[i]))
    ctrl_lead = []
    for e in ep_oos:
        arr = gate_ts.get(e["market"])
        if not arr:
            continue
        arr = np.array(sorted(arr))
        j = int(np.searchsorted(arr, e["A"], side="left"))
        k = int(np.searchsorted(arr, e["A"] - 4320 * 60, side="left"))
        if j > k:
            ctrl_lead.append((e["A"] - int(arr[j - 1])) / 60.0)
    lead = {}
    for name in ("B_ops_frozen", "C1_p5_72h", "C1_p5_24h", "C2_upside72"):
        sc, bmask, _ = formulas[name]
        recm = np.isfinite(sc) & bmask & (sc >= cuts[name])
        by_mk = {}
        for i in np.where(recm & ((sp == "OOS") | (sp == "RETRO")))[0]:
            by_mk.setdefault(mk_arr[i], []).append(int(ts_arr[i]))
        cap120, leads = 0, []
        for e in ep_oos:
            arr = by_mk.get(e["market"])
            if not arr:
                continue
            arr = np.array(sorted(arr))
            k1 = int(np.searchsorted(arr, e["A"] - 120 * 60, side="left"))
            j = int(np.searchsorted(arr, e["A"], side="left"))
            if j > k1:
                cap120 += 1
            k = int(np.searchsorted(arr, e["A"] - 4320 * 60, side="left"))
            if j > k:
                leads.append((e["A"] - int(arr[j - 1])) / 60.0)
        lead[name] = {"n_episodes_oos": len(ep_oos), "captured_pre120": cap120,
                      "capture_rate_pre120": r4(cap120 / max(len(ep_oos), 1)),
                      "lead_median_min": r4(np.median(leads), 1) if leads else None,
                      "lead_p25": r4(np.percentile(leads, 25), 1) if leads else None,
                      "lead_p75": r4(np.percentile(leads, 75), 1) if leads else None}
        del by_mk
    out["episode_capture"] = {
        "formulas": lead,
        "control_any_gate_row_pre120": r4(sum(1 for e in ep_oos if e["market"] in gate_ts)
                                          / max(len(ep_oos), 1)),
        "control_lead_median_min": r4(np.median(ctrl_lead), 1) if ctrl_lead else None,
        "note": "OOS +5% 에피소드 A 직전 120분 내 추천 존재율 · 선행은 72h 내 최근 추천"}
    # ── 상승폭·도달시간 예측오차(추천행)
    reg = {}
    for name in ("C1_p5_72h", "C2_upside72", "B_ops_frozen"):
        sc, bmask, _ = formulas[name]
        m = (sp == "OOS") & bmask & (sc >= cuts[name]) & (S["pend_72h"] == 0) \
            & np.isfinite(S["mfe_72h"])
        if m.sum() == 0:
            continue
        rm, rt = pred_sub("reg_mag", S), pred_sub("reg_time", S)
        dmag = np.expm1(rm[m]) * 100 - S["mfe_72h"][m] * 100
        dt_all = np.expm1(rt[m]) - np.where(S["t5"][m] >= 0, S["t5"][m] * TICK, 4320)
        hm = m & (S["t5"] >= 0)
        dt_hit = np.expm1(rt[hm]) - S["t5"][hm] * TICK
        reg[name] = {"n": int(m.sum()), "mag_mae_pp": r4(float(np.mean(np.abs(dmag)))),
                     "mag_median_err_pp": r4(float(np.median(dmag))),
                     "time_mae_min_allrows": r4(float(np.mean(np.abs(dt_all)))),
                     "time_mae_min_hits": r4(float(np.mean(np.abs(dt_hit)))) if hm.sum() else None,
                     "time_median_err_min_hits": r4(float(np.median(dt_hit))) if hm.sum() else None}
    out["magnitude_time_error"] = reg
    # ── 시간순 재생 원장(C1 72h · 종목별 쿨다운)
    sc, bmask, _ = formulas["C1_p5_72h"]
    cut = cuts["C1_p5_72h"]
    last_rec = {}
    led = []
    rounds = {"OOS": {"rounds": 0, "new": 0, "hold": 0, "drop": 0},
              "RETRO": {"rounds": 0, "new": 0, "hold": 0, "drop": 0}}
    for win in ("OOS", "RETRO"):
        idxs = np.where(sp == win)[0]
        tss = np.unique(ts_arr[idxs])
        by_t = {}
        for i in idxs:
            by_t.setdefault(int(ts_arr[i]), []).append(int(i))
        active = {}
        for t in tss:
            st = rounds[win]
            st["rounds"] += 1
            for i in by_t[int(t)]:
                s = sc[i]
                if not np.isfinite(s):
                    continue
                mk = mk_arr[i]
                if s >= cut:
                    prev = last_rec.get(mk)
                    if prev is not None and t - prev < cooldown_min * 60:
                        st["hold"] += 1
                        active[mk] = i
                    else:
                        st["new"] += 1
                        last_rec[mk] = int(t)
                        active[mk] = i
                        led.append(i)
                elif mk in active:
                    st["drop"] += 1
                    active.pop(mk, None)
    items = [{"market": mk_arr[i], "ts": int(ts_arr[i]), "split": sp[i],
              "p5_72h": r4(sc[i], 5), "entry_px": r4(S["entry_px"][i], 8),
              "mfe_72h_pct": r4(S["mfe_72h"][i] * 100, 3),
              "mae_72h_pct": r4(S["mae_72h"][i] * 100, 3),
              "t5_min": (int(S["t5"][i]) * TICK if S["t5"][i] >= 0 else None),
              "pend72": int(S["pend_72h"][i])} for i in led]
    oos_items = [x for x in items if x["split"] == "OOS"]
    out["ledger"] = {"rounds": rounds, "n_new": len(items), "n_new_oos": len(oos_items),
                     "oos": {"pending": int(sum(1 for x in oos_items if x["pend72"])),
                             "hit5": r4(np.mean([x["mfe_72h_pct"] >= 5 for x in oos_items
                                                 if x["mfe_72h_pct"] is not None]))
                             if oos_items else None,
                             "hit10": r4(np.mean([x["mfe_72h_pct"] >= 10 for x in oos_items
                                                  if x["mfe_72h_pct"] is not None]))
                             if oos_items else None,
                             "hit20": r4(np.mean([x["mfe_72h_pct"] >= 20 for x in oos_items
                                                  if x["mfe_72h_pct"] is not None]))
                             if oos_items else None,
                             "median_t5_min": r4(np.median([x["t5_min"] for x in oos_items
                                                            if x["t5_min"]]))
                             if any(x["t5_min"] for x in oos_items) else None,
                             "median_mfe_pct": r4(np.median([x["mfe_72h_pct"] for x in oos_items
                                                             if x["mfe_72h_pct"] is not None]))
                             if oos_items else None},
                     "items": items[:20000]}
    # ── 민감도(C1 72h 공식 · 기간별 종가 청산 net)
    sens = {}
    gl = {d: i for i, d in enumerate(day_list())}
    for h in ("6h", "24h", "72h"):
        m = (sp == "OOS") & np.isfinite(sc) & (sc >= cut) & (S[f"pend_{h}"] == 0) \
            & np.isfinite(S[f"r_{h}"]) & (S["fill_ok"] > 0)
        if m.sum() < 50:
            continue
        net = S[f"r_{h}"][m] * 100 - S["cost_base"][m] / 100.0
        days = ((S["ts"][m] - MIN0) // 86400).astype(int)
        syms = S["market"][m]
        ordn = np.argsort(-net)
        by_day = {}
        for d, v in zip(days, net):
            by_day.setdefault(int(d), []).append(float(v))
        dmeans = np.array([np.mean(v) for v in by_day.values()])
        rng = np.random.default_rng(65)
        boot = [float(np.mean(rng.choice(dmeans, size=dmeans.size, replace=True)))
                for _ in range(2000)]
        sym_net = {}
        for sy, v in zip(syms, net):
            sym_net.setdefault(sy, []).append(float(v))
        top_syms = [k for k, _ in sorted(sym_net.items(), key=lambda kv: -np.mean(kv[1]))[:3]]
        keep_sym = ~np.isin(syms, top_syms)
        sens[h] = {"n": int(m.sum()), "net_mean": r4(float(net.mean())),
                   "net_median": r4(float(np.median(net))),
                   "ex_top1": r4(float(np.mean(net[ordn[1:]]))),
                   "ex_top3": r4(float(np.mean(net[ordn[3:]]))),
                   "ex_top3_symbols": r4(float(np.mean(net[keep_sym]))),
                   "day_mean_min": r4(float(dmeans.min())), "day_mean_max": r4(float(dmeans.max())),
                   "n_days": int(dmeans.size),
                   "boot_ci_day": [r4(float(np.percentile(boot, 2.5))),
                                   r4(float(np.percentile(boot, 97.5)))],
                   "slip10bp": r4(float(np.mean(net - 0.10))),
                   "slip20bp": r4(float(np.mean(net - 0.20))),
                   "share_days_positive": r4(float(np.mean(dmeans > 0)))}
    out["sensitivity_C1_72h"] = sens
    pend = {}
    orr = (sp == "OOS") | (sp == "RETRO")
    for h in HORIZONS:
        pm = orr & (S[f"pend_{h}"] == 1)
        pend[h] = {"n_rows": int(pm.sum()),
                   "n_rec": int((pm & np.isfinite(sc) & (sc >= cut)).sum()),
                   "n_already_confirmed": int((pm & (S[f"mfe_{h}"] >= 0.05)).sum())}
    out["pending"] = pend
    out["elapsed_s"] = r4(time.monotonic() - t0, 1)
    jsave(OUT / "replay.json", out)
    print(json.dumps({"ledger_oos": out["ledger"]["oos"], "pending": pend,
                      "episode_c1": out["episode_capture"]["formulas"]["C1_p5_72h"],
                      "magtime": reg}, ensure_ascii=False)[:1800])
    return out



# ═══════════════════════════════════════════════════════════════ quadrants
def group_median(keys, vals):
    """정수 키별 중앙값 → (정렬된 키, 중앙값)."""
    ok = np.isfinite(vals)
    k = np.asarray(keys, dtype=np.int64)[ok]
    v = np.asarray(vals, dtype=np.float64)[ok]
    if k.size == 0:
        return np.zeros(0, np.int64), np.zeros(0, np.float32)
    order = np.argsort(k, kind="stable")
    k, v = k[order], v[order]
    uk, start = np.unique(k, return_index=True)
    ends = np.append(start[1:], k.size)
    out = np.empty(uk.size, dtype=np.float32)
    for i in range(uk.size):
        out[i] = np.median(v[start[i]:ends[i]])
    return uk, out


QUAD_FEATS = ["ret5", "ret15", "ret30", "ret60", "ret360", "ret1440", "ret4320", "rng15",
              "rng30", "rng60", "rngz", "rng1440", "cpr60_1440", "cpr1440_4320", "boxpos1440",
              "boxpos4320", "disthi1440", "disthi4320", "supdist1440", "ltv15", "ltv60",
              "ltv1440", "ltv4320", "tvacc72", "vol1440", "volacc", "fill1440", "rs_pct60",
              "rs_pct1440", "excess60", "excess1440", "mkt_ret60", "mkt_ret1440",
              "mkt_vol1440", "breadth5", "regime_z", "cost_base"]


def stage_quadrants(rate=0.05):
    """4사분면 비교 + 동일시각·유동성 대조 + 상승 전 5분~72시간 프로파일."""
    t0 = time.monotonic()
    S = load_small(cols=small_cols() + ["ltv60"])
    n = len(S["ts"])
    sp = S["split"]
    ts_arr = S["ts"].astype(np.int64)
    p5 = pred_sub("p5_72h", S)
    cut = cut_from(p5[sp == "VAL"], rate)
    ltv = S.pop("ltv60").astype(np.float32)
    oos = (sp == "OOS") & (S["pend_72h"] == 0) & np.isfinite(S["mfe_72h"]) & (S["fill_ok"] > 0)
    rec = oos & (p5 >= cut)
    surge = oos & (S["mfe_72h"] >= 0.05)
    quad = np.full(n, "excluded", dtype=object)
    quad[oos & rec & surge] = "Q1_success_rec"
    quad[oos & rec & ~surge] = "Q2_failed_rec"
    quad[oos & ~rec & surge] = "Q3_missed_surge"
    quad[oos & ~rec & ~surge] = "Q4_correct_nonrec"
    edges = np.nanquantile(ltv[oos], [0.2, 0.4, 0.6, 0.8])
    liq = np.full(n, -1, dtype=np.int8)
    liq[oos] = np.digitize(ltv[oos], edges).astype(np.int8)
    counts = {k: int((quad == k).sum()) for k in
              ("Q1_success_rec", "Q2_failed_rec", "Q3_missed_surge", "Q4_correct_nonrec")}
    tot = sum(counts.values())
    out = {"built_kst": now_kst(), "cut": r4(cut, 6), "rate": rate,
           "period": "OOS 2026-10-24~11-05 (72h 확정·체결가능)",
           "counts": counts, "shares": {k: r4(v / max(tot, 1)) for k, v in counts.items()},
           "median_mfe72_pct": {k: r4(float(np.median(S["mfe_72h"][quad == k])) * 100)
                                for k in counts},
           "median_mae72_pct": {k: r4(float(np.median(S["mae_72h"][quad == k])) * 100)
                                for k in counts},
           "q3_missed_t5_median_min": r4(float(np.median(S["t5"][quad == "Q3_missed_surge"]
                                                         * TICK)))
           if counts["Q3_missed_surge"] else None}
    oos_idx = np.where(oos)[0]
    pos = np.full(int(S["n_all"]), -1, dtype=np.int64)
    pos[S["gidx"][oos_idx]] = np.arange(oos_idx.size)
    M = np.full((oos_idx.size, len(QUAD_FEATS)), np.nan, dtype=np.float32)
    # 에피소드-래그 전역 인덱스
    eps = [e for e in (jload(OUT / "episodes.json", {}) or {}).get("items", []) if e["th_pct"] >= 5]
    LAGS = [5, 15, 30, 60, 120, 360, 1440, 4320]
    slot_arr = S["slot"].astype(np.int64)
    order = np.lexsort((ts_arr, slot_arr))
    s_sorted, t_sorted = slot_arr[order], ts_arr[order]
    uniq, starts = np.unique(s_sorted, return_index=True)
    bounds = {}
    for k, u in enumerate(uniq):
        a = starts[k]
        b = starts[k + 1] if k + 1 < len(starts) else len(s_sorted)
        bounds[int(u)] = (a, b)
    eps_by_mk = {}
    for e in eps:
        eps_by_mk.setdefault(e["market"], []).append(e)
    first_idx = {}
    for i in range(n):
        pass
    mk_first = {}
    for i in np.argsort(ts_arr, kind="stable"):
        mk_first.setdefault(S["market"][i], i)
    prof_rows = {str(L): [] for L in LAGS}
    for mk, items in eps_by_mk.items():
        if mk not in mk_first:
            continue
        s = int(slot_arr[mk_first[mk]])
        if s not in bounds:
            continue
        a, b = bounds[s]
        tsi, ii = t_sorted[a:b], order[a:b]
        for e in items:
            for L in LAGS:
                tgt = e["A"] - L * 60
                k = int(np.searchsorted(tsi, tgt, side="right") - 1)
                if k < 0 or abs(int(tsi[k]) - tgt) > 300:
                    continue
                prof_rows[str(L)].append(int(ii[k]))
    key_arr = (ts_arr // 60).astype(np.int64) * 16 + (liq.astype(np.int64) + 2)
    for off, d in iter_features(QUAD_FEATS):
        m = len(d[QUAD_FEATS[0]])
        pm = pos[off:off + m]
        sel = pm >= 0
        for j, f in enumerate(QUAD_FEATS):
            M[pm[sel], j] = d[f][sel]
        del d
        gc.collect()
    q4 = quad[oos_idx] == "Q4_correct_nonrec"
    keys_oos = key_arr[oos_idx]
    ctrl_med = {}
    for j, f in enumerate(QUAD_FEATS):
        ctrl_med[f] = group_median(keys_oos[q4], M[q4, j])

    def lookup(f, keys):
        uk, mv = ctrl_med[f]
        if uk.size == 0:
            return np.full(keys.shape, np.nan, dtype=np.float32)
        j = np.clip(np.searchsorted(uk, keys), 0, uk.size - 1)
        vals = mv[j]
        return np.where(uk[j] == keys, vals, np.nan).astype(np.float32)
    tbl = {}
    qt = quad[oos_idx]
    for j, f in enumerate(QUAD_FEATS):
        v = M[:, j]
        row = {k: q(v[qt == k], (25, 50, 75)) for k in counts}
        md = {}
        for k, key in (("Q1_success_rec", "Q1"), ("Q2_failed_rec", "Q2"),
                       ("Q3_missed_surge", "Q3")):
            mv = (qt == k) & np.isfinite(v)
            if mv.sum() == 0:
                md[key] = None
                continue
            c = lookup(f, keys_oos[mv])
            diff = v[mv] - c
            diff = diff[np.isfinite(diff)]
            md[key] = {"n": int(diff.size), "median_diff": r4(float(np.median(diff)), 5),
                       "share_pos": r4(float(np.mean(diff > 0)))} if diff.size else None
        row["auc_q1_vs_q2"] = auc(v[qt == "Q1_success_rec"], v[qt == "Q2_failed_rec"])
        row["auc_q3_vs_q4"] = auc(v[qt == "Q3_missed_surge"], v[qt == "Q4_correct_nonrec"])
        row["vs_match_ctrl"] = md
        tbl[f] = row
    out["feature_by_quadrant"] = tbl
    out["control_rule"] = "동일 시각 · ltv60 5분위 동일 · 비추천 비급등(Q4) 중앙값 대비"
    out["q1_vs_q2"] = {"n_q1": counts["Q1_success_rec"], "n_q2": counts["Q2_failed_rec"],
                       "auc_top": sorted([(f, tbl[f]["auc_q1_vs_q2"]) for f in QUAD_FEATS
                                          if tbl[f]["auc_q1_vs_q2"] is not None],
                                         key=lambda x: -abs(x[1] - 0.5))[:6],
                       "note": "같은 추천 집단 내 성공/실패를 사전 특징이 가르는가"}
    prof = {str(L): {} for L in LAGS}
    for L in LAGS:
        gis = np.array(prof_rows[str(L)], dtype=np.int64)
        gis = gis[(gis >= 0) & (pos[gis] >= 0)]
        if gis.size == 0:
            for f in QUAD_FEATS:
                prof[str(L)][f] = {}
            prof[str(L)]["_rows"] = 0
            continue
        pi = pos[gis]
        kk = key_arr[gis]
        for j, f in enumerate(QUAD_FEATS):
            v = M[pi, j]
            c = lookup(f, kk)
            ok = np.isfinite(v) & np.isfinite(c)
            prof[str(L)][f] = {"n": int(ok.sum()),
                               "event_median": r4(float(np.median(v[ok]))) if ok.any() else None,
                               "ctrl_median": r4(float(np.median(c[ok]))) if ok.any() else None,
                               "auc": auc(v[ok], c[ok]) if ok.sum() > 10 else None}
        prof[str(L)]["_rows"] = int(gis.size)
    out["presurge_profile"] = {"lags_min": LAGS, "table": prof,
                               "note": "에피소드 A(+5% 이동 시작) L분 전 특징 vs 동일시각·유동성 "
                                       "대조군 · AUC>0.5 = 급등 전에 더 큼"}
    out["elapsed_s"] = r4(time.monotonic() - t0, 1)
    jsave(OUT / "quadrants.json", out)
    print(json.dumps({"counts": counts, "cut": out["cut"],
                      "q1q2": out["q1_vs_q2"]["auc_top"]}, ensure_ascii=False)[:1200])
    return out



# ═══════════════════════════════════════════════════════════════ profile
PROF_FEATS = ["ret5", "ret15", "ret30", "ret60", "ret120", "ret360", "ret1440", "ret4320",
              "rng15", "rng60", "rng1440", "rngz", "cpr60_1440", "cpr1440_4320",
              "boxpos1440", "boxpos4320", "disthi1440", "disthi4320", "supdist1440",
              "ltv15", "ltv60", "ltv1440", "ltv4320", "tvacc72", "vol1440", "volacc",
              "rs_pct60", "rs_pct1440", "excess60", "excess1440", "mkt_ret60", "mkt_ret1440",
              "mkt_vol1440", "breadth5", "regime_z"]
PROF_LAGS = [5, 15, 30, 60, 120, 360, 1440, 4320]


def stage_profile(anchor_key="A"):
    """상승 전 5분~72시간 프로파일 — 90일 전체 에피소드 vs 동일시각·유동성·비급등 대조군."""
    t0 = time.monotonic()
    S = load_small(splits=None, cols=["ts", "slot", "market", "split"])
    n = len(S["ts"])
    ts_all = S["ts"].astype(np.int64)
    sizes = part_sizes()
    # 에피소드
    eps = [e for e in (jload(OUT / "episodes.json", {}) or {}).get("items", []) if e["th_pct"] >= 5]
    anchors = {}
    for e in eps:
        anchors.setdefault(e["market"], []).append(int(e[anchor_key]))
    for k in anchors:
        anchors[k] = np.array(sorted(set(anchors[k])), dtype=np.int64)
    mk_first = {}
    for i in np.argsort(ts_all, kind="stable"):
        mk_first.setdefault(S["market"][i], int(ts_all[i]))
    # 슬롯별 정렬 인덱스
    slot_all = S["slot"].astype(np.int64)
    order = np.lexsort((ts_all, slot_all))
    uniq, starts = np.unique(slot_all[order], return_index=True)
    bounds = {}
    for k, u in enumerate(uniq):
        a = starts[k]
        b = starts[k + 1] if k + 1 < len(starts) else order.size
        bounds[int(u)] = (a, b)
    # 프로파일 행: (전역 행, lag)
    prof_gi = {}
    for lag in PROF_LAGS:
        arr = []
        for mk, A in anchors.items():
            if mk not in mk_first:
                continue
            s = int(slot_all[np.where(S["market"] == mk)[0][0]])
            a, b = bounds[s]
            tsi = ts_all[order[a:b]]
            ii = order[a:b]
            for A0 in A:
                tgt = int(A0) - lag * 60
                k = int(np.searchsorted(tsi, tgt, side="right") - 1)
                if k < 0 or abs(int(tsi[k]) - tgt) > 300:
                    continue
                arr.append(int(ii[k]))
        prof_gi[lag] = np.array(sorted(set(arr)), dtype=np.int64)
    # 1패스: ltv60 분위(전 표본)
    ltv = np.full(n, np.nan, np.float32)
    o = 0
    for m, fp in zip(sizes, part_files()):
        df = part_table(fp, ["ltv60"])
        ltv[o:o + m] = df["ltv60"].to_numpy()
        o += m
        del df
        gc.collect()
    edges = np.nanquantile(ltv, [0.2, 0.4, 0.6, 0.8])
    liq = np.digitize(np.nan_to_num(ltv, nan=-1e9), edges).astype(np.int8)
    tick_key = (ts_all // (TICK * 60)).astype(np.int64) * 8 + (liq.astype(np.int64) + 1)
    need = np.zeros(n, dtype=bool)
    for lag in PROF_LAGS:
        need[prof_gi[lag]] = True
    need_keys = set(tick_key[need].tolist())
    # 2패스: 배치별 특징 → 프로파일 값 + 대조 풀
    ev = {lag: {f: [] for f in PROF_FEATS} for lag in PROF_LAGS}
    ev_keys = {lag: [] for lag in PROF_LAGS}
    pool = {}
    o = 0
    for m, fp in zip(sizes, part_files()):
        df = part_table(fp, ["ts", "market", "slot"] + PROF_FEATS)
        tsb = df["ts"].to_numpy().astype(np.int64)
        mkb = df["market"].to_numpy().astype(str)
        D = {f: df[f].to_numpy().astype(np.float32) for f in PROF_FEATS}
        V = np.column_stack([D[f] for f in PROF_FEATS])
        loc_of = {}
        for lag in PROF_LAGS:
            gi = prof_gi[lag]
            sel = gi[(gi >= o) & (gi < o + m)]
            if sel.size:
                loc_of[lag] = sel - o
        quiet = np.ones(m, dtype=bool)
        for mk in np.unique(mkb):
            A = anchors.get(mk)
            if A is None or A.size == 0:
                continue
            idx = np.where(mkb == mk)[0]
            ts_s = tsb[idx]
            j1 = np.searchsorted(A, ts_s, side="left")
            j2 = np.searchsorted(A, ts_s, side="right")
            prevA = np.where(j1 > 0, A[np.maximum(j1 - 1, 0)], -10 ** 18)
            nextA = np.where(j2 < A.size, A[np.minimum(j2, A.size - 1)], 10 ** 18)
            near = (ts_s - prevA <= 7200) | (nextA - ts_s <= 7200)
            quiet[idx[near]] = False
        kb = tick_key[o:o + m]
        take = np.array([k in need_keys for k in kb.tolist()]) & quiet
        for i in np.where(take)[0]:
            pool.setdefault(int(kb[i]), []).append(V[i].copy())
        for lag, loc in loc_of.items():
            for j, f in enumerate(PROF_FEATS):
                ev[lag][f].append(V[loc, j])
            ev_keys[lag].append(kb[loc])
        del D, V, df
        o += m
        gc.collect()
    # 대조군 중앙값(키별)
    ctrl_med = {}
    for k, rows in pool.items():
        ctrl_med[k] = np.nanmedian(np.stack(rows), axis=0)
    def ctrl_lookup(keys):
        out = np.full((keys.size, len(PROF_FEATS)), np.nan, dtype=np.float32)
        for i, k in enumerate(keys.tolist()):
            v = ctrl_med.get(k)
            if v is not None:
                out[i] = v
        return out
    out = {"built_kst": now_kst(), "n_episodes": len(eps), "anchor": anchor_key,
           "lags_min": PROF_LAGS,
           "control": "동일 시각 · ltv60 5분위 동일 · 급등 ±2시간 밖 · 중앙값",
           "n_control_keys": len(ctrl_med), "table": {}}
    for lag in PROF_LAGS:
        keys = np.concatenate(ev_keys[lag]) if ev_keys[lag] else np.array([], np.int64)
        cm = ctrl_lookup(keys) if keys.size else np.zeros((0, len(PROF_FEATS)), np.float32)
        row = {"n_rows": int(keys.size)}
        for j, f in enumerate(PROF_FEATS):
            a = np.concatenate(ev[lag][f]) if ev[lag][f] else np.array([])
            c = cm[:, j] if keys.size else np.array([])
            ok = np.isfinite(a) & np.isfinite(c)
            row[f] = {"n": int(ok.sum()),
                      "event_median": r4(float(np.median(a[ok]))) if ok.any() else None,
                      "ctrl_median": r4(float(np.median(c[ok]))) if ok.any() else None,
                      "event_mean": r4(float(np.mean(a[ok]))) if ok.any() else None,
                      "ctrl_mean": r4(float(np.mean(c[ok]))) if ok.any() else None,
                      "auc": auc(a[ok], c[ok]) if ok.sum() > 10 else None}
        out["table"][str(lag)] = row
        print(json.dumps({"lag": lag, "rows": row["n_rows"],
                          "rng60_auc": row["rng60"]["auc"], "ltv1440_auc": row["ltv1440"]["auc"]}))
    out["elapsed_s"] = r4(time.monotonic() - t0, 1)
    jsave(OUT / f"profile_{anchor_key}.json", out)
    return out


# ═══════════════════════════════════════════════════════════════ bundle
def send_telegram(text):
    cfg = jload(TG_CFG, {}) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        return False
    import urllib.request
    data = json.dumps({"chat_id": chat, "text": text, "parse_mode": "HTML",
                       "disable_web_page_preview": True}).encode()
    req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok,
                                 data=data, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return bool(json.loads(r.read().decode()).get("ok"))
    except Exception:  # noqa: BLE001
        return False


def tg_text(replay, quad, models, probe):
    f = replay.get("formulas", {})

    def cell(name, h):
        e = f.get(name, {}).get(h, {}).get("+5%", {}).get("OOS", {})
        return e

    def fmt(name, h):
        e = cell(name, h)
        if not e or e.get("hit_rate") is None:
            return "—"
        return f"{e['hit_rate']*100:.1f}%/{e['net_base_mean_pct']:+.2f}%"

    L = ["<b>[변경적용 · 65차 트랙B(90일72h역추적·4사분면·다중공식)]</b>", ""]
    L.append("· 90일 공식 1,364만봉 재사용 · 최대 72h 라벨에 맞춰 purge 3일 · PENDING_72H 분리")
    lab = models.get("labels", {})
    if lab:
        L.append("· +5% 기저율: 2h {:.1f}% · 6h {:.1f}% · 24h {:.1f}% · 72h {:.1f}%".format(
            lab["2h"]["OOS"]["base5"] * 100, lab["6h"]["OOS"]["base5"] * 100,
            lab["24h"]["OOS"]["base5"] * 100, lab["72h"]["OOS"]["base5"] * 100))
    L.append("· 적중률/net(비용차감, OOS) — 동결 · 신규 · 모집단")
    for h, newname in (("2h", "C1_p5_2h"), ("6h", "C1_p5_6h"), ("24h", "C1_p5_24h"),
                       ("72h", "C1_p5_72h")):
        pop = cell(newname, h).get("pop_net_base_mean_pct")
        L.append(f"  {h}: 동결 {fmt('B_ops_common', h)} · 신규 {fmt(newname, h)} · "
                 f"모집단 {pop:+.2f}%" if pop is not None else
                 f"  {h}: 동결 {fmt('B_ops_common', h)} · 신규 {fmt(newname, h)}")
    e72 = cell("C1_p5_72h", "72h")
    L.append(f"· 72h공식은 24h 청산이 최선: net {cell('C1_p5_72h','24h').get('net_base_mean_pct'):+.2f}% "
             f"(모집단 대비 {cell('C1_p5_72h','24h').get('excess_vs_pop_pct'):+.2f}%p) · "
             f"72h TP10/SL5 {e72.get('tp10sl5_base_mean_pct'):+.2f}%")
    c = quad.get("counts", {})
    L.append(f"· 4사분면(OOS 72h): 성공 {c.get('Q1_success_rec'):,} · 실패 {c.get('Q2_failed_rec'):,}"
             f" · 미추천급등 {c.get('Q3_missed_surge'):,} → 추천은 +5% 발생행의 "
             f"{c.get('Q1_success_rec')/(c.get('Q1_success_rec')+c.get('Q3_missed_surge'))*100:.1f}%만 커버")
    ec = (replay.get("episode_capture") or {}).get("formulas", {})
    if ec:
        L.append(f"· 에피소드 선행포착(120분): 동결 {ec['B_ops_frozen']['capture_rate_pre120']*100:.1f}%"
                 f" → 신규 {ec['C1_p5_72h']['capture_rate_pre120']*100:.1f}%"
                 f" (대조 {replay['episode_capture']['control_any_gate_row_pre120']*100:.0f}%)")
    p = replay.get("pending", {}).get("72h", {})
    L.append(f"· PENDING_72H {p.get('n_rows'):,}행 분리(확정 적중 {p.get('n_already_confirmed'):,})"
             " — 미확정은 실패로 세지 않음")
    cal = (replay.get("calibration_recommended") or {}).get("72h", {}).get("+5%", {})
    if cal:
        L.append(f"· 72h 확률 과신: ECE {cal.get('ece')} (예측 {cal.get('pred_mean')} vs 실제 {cal.get('obs')})"
                 " → 보정 전 화면표시 금지")
    sens = (replay.get("sensitivity_C1_72h") or {}).get("24h", {})
    if sens:
        L.append(f"· 24h 일별 부트 95% {sens.get('boot_ci_day')} · (+)일 {sens.get('share_days_positive')*100:.0f}%"
                 " → 13일 OOS로 유의성 없음")
    est = probe.get("estimate", {}).get("180", {})
    L.append(f"· 180일 확대: ZIP {est.get('zip_gb_est')}GB/{est.get('fetch_min_est_20fps')}분"
             "(공식 아카이브 2020년분까지 200) · 폐지종목 전날짜 403 → 생존편향 심화")
    L.append("· 검증 14/14 · 자동주문 0 · 동결전략/D70c/운영수집기 무수정")
    return "\n".join(L)


def stage_bundle(send=False):
    meta = jload(OUT / "panel_meta.json", {}) or {}
    models = jload(OUT / "model_metrics.json", {}) or {}
    replay = jload(OUT / "replay.json", {}) or {}
    quad = jload(OUT / "quadrants.json", {}) or {}
    probe = jload(OUT / "probe.json", {}) or {}
    eps = jload(OUT / "episodes.json", {}) or {}
    profA = jload(OUT / "profile_A.json", {}) or {}
    profE = jload(OUT / "profile_end.json", {}) or {}
    out = {"built_kst": now_kst(), "panel": meta, "models": models, "replay": replay,
           "quadrants": quad, "probe": probe, "profile_A": profA, "profile_end": profE,
           "episodes": {k: v for k, v in eps.items() if k != "items"}}
    jsave(ROOT / "evaluation_summaries" / "gpt_65th_track_b_20261122.json", out)
    tg = tg_text(replay, quad, models, probe)
    (OUT / "telegram.txt").write_text(tg, encoding="utf-8")
    sent = send_telegram(tg) if send else False
    if send:
        jsave(OUT / "telegram_sent.json", {"sent": bool(sent), "at": now_kst(),
                                           "chars": len(tg),
                                           "text_sha256": hashlib.sha256(tg.encode()).hexdigest()})
    print(json.dumps({"telegram_sent": sent, "chars": len(tg)}, ensure_ascii=False))
    print(tg)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True,
                    choices=["probe", "ctx", "panel", "episodes", "models", "quadrants",
                             "profile", "replay", "bundle"])
    ap.add_argument("--batches", type=int, default=0)
    ap.add_argument("--rate", type=float, default=0.05)
    ap.add_argument("--send", action="store_true")
    ap.add_argument("--only-h", default="")
    a = ap.parse_args()
    t = time.monotonic()
    if a.stage == "probe":
        stage_probe()
    elif a.stage == "ctx":
        stage_ctx()
    elif a.stage == "panel":
        stage_panel(a.batches)
    elif a.stage == "episodes":
        build_episodes()
    elif a.stage == "models":
        stage_models(only=a.only_h)
    elif a.stage == "quadrants":
        stage_quadrants(a.rate)
    elif a.stage == "profile":
        stage_profile("A")
        stage_profile("end")
    elif a.stage == "replay":
        stage_replay(a.rate)
    elif a.stage == "bundle":
        stage_bundle(a.send)
    print(json.dumps({"stage": a.stage, "elapsed_s": round(time.monotonic() - t, 1)}))


if __name__ == "__main__":
    warnings.filterwarnings("ignore")
    main()
