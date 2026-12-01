#!/usr/bin/env python3
"""GPT 55차 후속 트랙B — P2 수급 미시구조(대조군 필수) · P3 수익으로 이어지는 진입 조건 연구.

데이터(전부 읽기 전용):
  · research/.p55_ws/sessions/s1  2026-11-22 09:11:07~10:21:41 (70.6분)
       tier1: 300종목 candle.1m / tier2(순환 15종목): trade + orderbook(호가 요약: 최우선·1백만원 VWAP·전체깊이)
  · research/.p54_ws/stage302, stage302b  300종목 orderbook 요약(4.7분 × 2회) — 호가 횡단면 복제검정
  · research/.p55_followup_b/live  2026-11-22 10:39~ 자체 수집(업비트 공개 WS, 300종목 30단 사다리+체결)
       → 기존 파일에 없던 단별 사다리를 확보해 매도벽 실소진/취소 구분과 횡단면 IC 표본을 보강

경계: 운영 수집기/예약작업/예산/D70c/동결모델/실거래/운영원장 무수정. 쓰기는 research/.p55_followup_b/,
      보고서·평가요약·회귀검증 결과·텔레그램 기록에만. 주문·승격·자동활성 없음.

stage:
  ingest    원시 이벤트 → 압축 npz
  rows      결정행(30초 격자) + 특징 + 라벨
  events    급등 사건 vs 매칭 대조군(P2)
  ic        횡단면 IC/AUC + 군집 부트스트랩 CI(P2)
  p54       p54 300종목 호가 횡단면 복제검정
  p3        진입 변형(시장가/지정가) · 비용 · 순수익(P3)
  model     탐지 성능과 기대순수익 예측 성능의 분리(시간분할)
  ladder    자체 30단 사다리 수집 분석(벽 소진/취소·IC 복제·지정가 체결률)
  verdict   종합 판정
  report    보고서(md) + 평가요약(json)
  telegram  [변경적용 · 55차후속 트랙B(수급미시구조·진입연구)] 전송
"""
from __future__ import annotations

import argparse
import bisect
import datetime as dt
import gzip
import hashlib
import json
import math
import os
import statistics as st
import sys
import urllib.request
from pathlib import Path

import numpy as np

KST = dt.timezone(dt.timedelta(hours=9))
WS = Path('<WORKSPACE>')
RES = WS / 'research'
P55 = RES / '.p55_ws'
P54 = RES / '.p54_ws'
OUT = RES / '.p55_followup_b'
LIVE = OUT / 'live'

REPORT_PATH = RES / 'reports' / 'gpt_55th_followup_track_b_20261122.md'
SUMMARY_PATH = RES / 'evaluation_summaries' / 'gpt_55th_followup_track_b_20261122.json'
TEST_PATH = RES / 'test_results' / 'verify_p55_followup_track_b_20261122.json'
TG_CONFIG = RES / '.telegram_config.json'
TG_JSON = OUT / 'tg_track_b.json'

TASK_VERSION = 'p55-followupB/1.0.0'
SEED = 5526
N_BOOT = 2000
FEE_SIDE_PCT = 0.05          # 업비트 KRW 원화마켓 편도 0.05%
FEE_RT_PCT = 0.10
ORDER_KRW = 1_000_000.0
GRID_S = 30                  # 결정 격자(초)
DEDUP_S = 60                 # 횡단면/de-overlap 간격(초)
BOOK_STALE_MS = 30_000       # 결정시점 최근 호가 허용 지연
S1_LO = int(dt.datetime(2026, 11, 22, 9, 11, tzinfo=KST).timestamp() * 1000)
S1_HI = int(dt.datetime(2026, 11, 22, 10, 21, 42, tzinfo=KST).timestamp() * 1000)

FEATURES = ['ofi_30', 'ofi_60', 'ofi_180', 'ofi_300', 'cvd_n_60', 'cvd_n_180', 'cvd_n_300',
            'trade_n_60', 'avg_trade_krw_60', 'max_trade_share_60',
            'imb', 'imb_ask_slip', 'spread_bps', 'depth_log', 'levels_used',
            'd_ask_depth_60', 'd_bid_depth_60', 'ask_deplete_180', 'ask_refill_180',
            'book_churn_60', 'churn_per_trade_60', 'd_mid_60', 'd_mid_300', 'd_mid_900', 'd_mid_1800', 'd_mid_3600',
            'vol15', 'tv24_log', 'minute_of_day']


# ══════════════════════════════════════════════════ 공통 유틸
def load(p, default=None):
    try:
        with open(p, 'r', encoding='utf-8') as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def _def(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        v = float(o)
        return v if math.isfinite(v) else None
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, np.ndarray):
        return o.tolist()
    raise TypeError(type(o))


def save(p: Path, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, 'w', encoding='utf-8') as f:
        json.dump(obj, f, ensure_ascii=False, indent=1, default=_def)


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    try:
        with open(p, 'rb') as f:
            for chunk in iter(lambda: f.read(1 << 20), b''):
                h.update(chunk)
        return h.hexdigest()
    except Exception as e:  # noqa: BLE001
        return 'ERR:' + type(e).__name__


def kst(ms):
    if ms is None:
        return None
    return dt.datetime.fromtimestamp(ms / 1000, KST).isoformat(timespec='seconds')


def rows_of(p: Path):
    op = gzip.open if str(p).endswith('.gz') else open
    with op(p, 'rt') as f:
        for line in f:
            line = line.strip()
            if line:
                yield json.loads(line)


# ══════════════════════════════════════════════════ 통계 유틸
def ranks(x):
    x = np.asarray(x, dtype=np.float64)
    n = x.size
    order = np.argsort(x, kind='mergesort')
    r = np.empty(n)
    r[order] = np.arange(1, n + 1)
    # 동점 평균화
    sx = x[order]
    i = 0
    while i < n:
        j = i
        while j + 1 < n and sx[j + 1] == sx[i]:
            j += 1
        if j > i:
            r[order[i:j + 1]] = (i + j) / 2.0 + 1
        i = j + 1
    return r


def spearman(x, y):
    x = np.asarray(x, dtype=np.float64)
    y = np.asarray(y, dtype=np.float64)
    m = np.isfinite(x) & np.isfinite(y)
    if m.sum() < 8:
        return float('nan'), int(m.sum())
    rx, ry = ranks(x[m]), ranks(y[m])
    rx -= rx.mean()
    ry -= ry.mean()
    den = math.sqrt(float((rx * rx).sum() * (ry * ry).sum()))
    return (float((rx * ry).sum() / den) if den else float('nan')), int(m.sum())


def auc_score(score, label):
    """label=1 이 score 높을수록 잘 맞는 방향. 동점 0.5 처리."""
    s = np.asarray(score, dtype=np.float64)
    y = np.asarray(label).astype(bool)
    m = np.isfinite(s)
    s, y = s[m], y[m]
    n1, n0 = int(y.sum()), int((~y).sum())
    if n1 == 0 or n0 == 0:
        return float('nan'), 0, n1, n0
    r = ranks(s)
    return float((r[y].sum() - n1 * (n1 + 1) / 2.0) / (n1 * n0)), int(m.sum()), n1, n0


def cluster_boot_ci(fn_stat, clusters, n_boot=N_BOOT, seed=SEED, alpha=0.05):
    """clusters: list of index arrays (군집). 각 리샘플에서 군집을 복원추출."""
    rng = np.random.default_rng(seed)
    k = len(clusters)
    if k < 3:
        return None
    vals = []
    for _ in range(n_boot):
        pick = rng.integers(0, k, k)
        idx = np.concatenate([clusters[i] for i in pick])
        v = fn_stat(idx)
        if v is not None and math.isfinite(v):
            vals.append(v)
    if len(vals) < 50:
        return None
    vals = np.array(vals)
    return [float(np.quantile(vals, alpha / 2)), float(np.quantile(vals, 1 - alpha / 2))]


def mean_ci(values, clusters, n_boot=N_BOOT, seed=SEED):
    v = np.asarray(values, dtype=np.float64)
    ci = cluster_boot_ci(lambda idx: float(np.nanmean(v[idx])), clusters, n_boot, seed)
    return (float(np.nanmean(v)) if v.size else None), ci


def fmt_ci(ci):
    if not ci:
        return '—'
    return '[%.3f, %.3f]' % (ci[0], ci[1])


# ══════════════════════════════════════════════════ 시계열 조회기
class Series:
    """(t, value) 정렬 배열에서 시점 t 이전/이후 최근값 조회."""

    def __init__(self, t, *cols):
        self.t = np.asarray(t, dtype=np.int64)
        self.cols = [np.asarray(c, dtype=np.float64) for c in cols]

    def __len__(self):
        return self.t.size

    def idx_le(self, t, tol_ms=None):
        i = int(np.searchsorted(self.t, t, 'right')) - 1
        if i < 0:
            return None
        if tol_ms is not None and t - int(self.t[i]) > tol_ms:
            return None
        return i

    def at_le(self, t, tol_ms=None):
        i = self.idx_le(t, tol_ms)
        return None if i is None else tuple(float(c[i]) for c in self.cols)

    def window(self, lo, hi):
        a = int(np.searchsorted(self.t, lo, 'left'))
        b = int(np.searchsorted(self.t, hi, 'right'))
        return a, b


# ══════════════════════════════════════════════════ ingest
def _arr(rows, key, div=1):
    out = []
    for r in rows:
        v = r.get(key)
        out.append(div * v if (v is not None and isinstance(v, (int, float))) else np.nan)
    return np.array(out, dtype=np.float64)


def ingest_s1():
    base = P55 / 'sessions' / 's1' / 'events'
    bk = {}
    tr = {}
    cd = {}
    tick = []
    for p in [base / 'book_20261122_09.jsonl.gz', base / 'book_20261122_10.jsonl']:
        for r in rows_of(p):
            bk.setdefault(r['c'], []).append(r)
    for p in [base / 'trades_20261122_09.jsonl.gz', base / 'trades_20261122_10.jsonl']:
        for r in rows_of(p):
            tr.setdefault(r['c'], []).append(r)
    for p in [base / 'candles_20261122_09.jsonl.gz', base / 'candles_20261122_10.jsonl']:
        for r in rows_of(p):
            cd.setdefault(r['c'], {})[int(r['b'])] = r
    for p in [base / 'ticker_min_20261122_09.jsonl.gz', base / 'ticker_min_20261122_10.jsonl']:
        for r in rows_of(p):
            tick.append((int(r['t']), {k: (v.get('ap24') or 0.0) for k, v in r['s'].items()}))
    tick.sort()

    codes = sorted(set(bk) | set(tr))
    meta = {'codes': codes, 'book_rows': int(sum(len(v) for v in bk.values())),
            'trade_rows': int(sum(len(v) for v in tr.values())),
            'candle_rows': int(sum(len(v) for v in cd.values()))}
    npz = {}
    for c in codes:
        B = sorted(bk.get(c, []), key=lambda r: (r['ex'], r['t']))
        T = sorted(tr.get(c, []), key=lambda r: (r['ts'] or r['t'], r['t']))
        npz[f'book_t_{c}'] = np.array([int(b['ex'] or b['t']) for b in B], dtype=np.int64)
        for key, div in [('ba', 1), ('bb', 1), ('spr', 1), ('bvw', 1), ('svw', 1), ('ada', 1), ('bda', 1),
                         ('alv', 1), ('blv', 1), ('afk', 1), ('bfk', 1)]:
            npz[f'book_{key}_{c}'] = _arr(B, key, div)
        npz[f'trade_t_{c}'] = np.array([int(t.get('ts') or t['t']) for t in T], dtype=np.int64)
        npz[f'trade_p_{c}'] = _arr(T, 'p')
        npz[f'trade_v_{c}'] = _arr(T, 'v')
        npz[f'trade_buy_{c}'] = np.array([1.0 if t.get('ab') == 'BID' else 0.0 for t in T])
    # 캔들: 시장별 (bar_ts, close)
    for c in sorted(cd):
        bars = sorted(cd[c].items())
        npz[f'bar_t_{c}'] = np.array([b for b, _ in bars], dtype=np.int64)
        npz[f'bar_c_{c}'] = np.array([float(r['p']) for _, r in bars])
        npz[f'bar_v_{c}'] = np.array([float(r['v']) for _, r in bars])
    np.savez_compressed(OUT / 's1.npz', **npz)
    tick_ts = [t for t, _ in tick]
    tick_codes = sorted({k for _, d in tick for k in d})
    M = np.full((len(tick), len(tick_codes)), np.nan)
    ci = {c: i for i, c in enumerate(tick_codes)}
    for i, (_, d) in enumerate(tick):
        for c, v in d.items():
            M[i, ci[c]] = v
    np.save(OUT / 's1_ticker.npy', M)
    save(OUT / 's1_ticker_meta.json', {'ts': tick_ts, 'codes': tick_codes})
    save(OUT / 's1_ingest.json', meta | {'book_codes': len(bk), 'trade_codes': len(tr),
                                         'candle_codes': len(cd), 'ticker_snaps': len(tick),
                                         'first_book_kst': kst(min(v[0]['ex'] for v in bk.values() if v)),
                                         'last_book_kst': kst(max(v[-1]['ex'] for v in bk.values() if v))})
    print('ingest s1:', json.dumps(meta, ensure_ascii=False))
    return meta


def load_s1():
    z = np.load(OUT / 's1.npz', allow_pickle=False)
    ing = load(OUT / 's1_ingest.json') or {}
    codes = ing['codes']
    S = {}
    for c in codes:
        S[c] = dict(
            book=Series(z[f'book_t_{c}'], z[f'book_ba_{c}'], z[f'book_bb_{c}'], z[f'book_spr_{c}'],
                        z[f'book_bvw_{c}'], z[f'book_svw_{c}'], z[f'book_ada_{c}'], z[f'book_bda_{c}'],
                        z[f'book_alv_{c}'], z[f'book_blv_{c}'], z[f'book_afk_{c}'], z[f'book_bfk_{c}']),
            trade=Series(z[f'trade_t_{c}'], z[f'trade_p_{c}'], z[f'trade_v_{c}'], z[f'trade_buy_{c}']),
        )
        if f'bar_t_{c}' in z.files:
            S[c]['bars'] = dict(t=z[f'bar_t_{c}'], c=z[f'bar_c_{c}'], v=z[f'bar_v_{c}'])
    tm = load(OUT / 's1_ticker_meta.json')
    S['_ticker'] = dict(ts=tm['ts'], codes=tm['codes'], M=np.load(OUT / 's1_ticker.npy'))
    return S


BOOK_I = dict(ba=0, bb=1, spr=2, bvw=3, svw=4, ada=5, bda=6, alv=7, blv=8, afk=9, bfk=10)


def tv24_at(S, code, t_ms):
    T = S['_ticker']
    ci = {c: i for i, c in enumerate(T['codes'])}.get(code)
    if ci is None:
        return None
    i = bisect.bisect_right(T['ts'], t_ms) - 1
    if i < 0:
        return None
    v = T['M'][i, ci]
    return float(v) if math.isfinite(v) else None


# ══════════════════════════════════════════════════ rows
def mid_at(S, c, t, tol_ms):
    b = S[c]['book'].at_le(t, tol_ms)
    if not b:
        return None
    if not (b[0] and b[1]):
        return None
    return (b[0] + b[1]) / 2.0


def fwd_stats(S, c, t, horizons_s):
    """전방 최대/종료 수익률(중간가 기준). 커버리지 부족하면 None."""
    out = {}
    b = S[c]['book']
    mid0 = mid_at(S, c, t, BOOK_STALE_MS)
    if mid0 is None:
        return out
    for h in horizons_s:
        a, z = b.window(t + 1000, t + h * 1000)
        seg = b.cols[0][a:z]
        seg_b = b.cols[1][a:z]
        mids = (seg + seg_b) / 2.0
        mids = mids[np.isfinite(mids)]
        need = max(3, int(h * 0.5))
        if mids.size < need:
            out[f'fwd_max_{h}'] = None
            out[f'fwd_end_{h}'] = None
            continue
        out[f'fwd_max_{h}'] = float(mids.max() / mid0 - 1)
        out[f'fwd_end_{h}'] = float(mids[-1] / mid0 - 1)
    return out


def build_features(S, c, t):
    """결정시점 t(ms)의 미시구조 특징. 데이터 부족 시 None."""
    b = S[c]['book']
    tr = S[c]['trade']
    i = b.idx_le(t, BOOK_STALE_MS)
    if i is None:
        return None
    ba, bb, spr, bvw, svw, ada, bda, alv, blv, afk, bfk = (float(b.cols[k][i]) for k in range(11))
    if not (ba and bb):
        return None
    mid = (ba + bb) / 2.0
    f = {}
    f['imb'] = (bda - ada) / (bda + ada) if (bda + ada) > 0 else None
    f['imb_ask_slip'] = ((bvw - ba) / ba * 1e4) if (bvw and ba) else None
    f['spread_bps'] = spr if math.isfinite(spr) else None
    f['depth_log'] = math.log10(ada + bda) if (ada + bda) > 0 else None
    f['levels_used'] = (alv + blv) if math.isfinite(alv) and math.isfinite(blv) else None
    # 체결 흐름
    for w in (30, 60, 180, 300):
        a, z = tr.window(t - w * 1000, t)
        if z <= a:
            f[f'ofi_{w}'] = None
            f[f'n_{w}'] = 0
            f[f'buy_{w}'] = 0.0
            f[f'sell_{w}'] = 0.0
            continue
        p = tr.cols[0][a:z]
        v = tr.cols[1][a:z]
        buy = tr.cols[2][a:z]
        krw = np.where(np.isfinite(p) & np.isfinite(v), p * v, 0.0)
        bkrw = float(krw[buy > 0.5].sum())
        skrw = float(krw[buy <= 0.5].sum())
        f[f'buy_{w}'], f[f'sell_{w}'], f[f'n_{w}'] = bkrw, skrw, int(z - a)
        f[f'ofi_{w}'] = ((bkrw - skrw) / (bkrw + skrw)) if (bkrw + skrw) > 0 else None
        if w in (60, 180, 300):
            dep = ada + bda
            f[f'cvd_n_{w}'] = ((bkrw - skrw) / dep) if dep > 0 else None
        if w == 60:
            f['trade_n_60'] = int(z - a)
            f['avg_trade_krw_60'] = (bkrw + skrw) / max(1, int(z - a))
            f['max_trade_share_60'] = (float(krw.max()) / (bkrw + skrw)) if (bkrw + skrw) > 0 else None
    # 호가 동학
    j = b.idx_le(t - 60_000, 20_000)
    if j is not None:
        ada0, bda0 = float(b.cols[5][j]), float(b.cols[6][j])
        ba0, bb0 = float(b.cols[0][j]), float(b.cols[1][j])
        f['d_ask_depth_60'] = (ada / ada0 - 1) if ada0 > 0 else None
        f['d_bid_depth_60'] = (bda / bda0 - 1) if bda0 > 0 else None
        f['d_mid_60'] = (mid / ((ba0 + bb0) / 2) - 1) if (ba0 and bb0) else None
    else:
        f['d_ask_depth_60'] = f['d_bid_depth_60'] = f['d_mid_60'] = None
    a, z = b.window(t - 180_000, t)
    if z > a:
        seg = b.cols[5][a:z]
        seg = seg[np.isfinite(seg)]
        if seg.size and ada > 0:
            f['ask_deplete_180'] = float(seg.min() / ada) - 1  # 음수면 최근 저점 대비 회복
            f['ask_refill_180'] = ada / float(seg.min()) if seg.min() > 0 else None
        else:
            f['ask_deplete_180'] = f['ask_refill_180'] = None
    f['book_churn_60'] = int(z - a)
    f['churn_per_trade_60'] = (int(z - a) / max(1, f.get('trade_n_60') or 0))
    for lag in (300, 900, 1800, 3600):
        m0 = mid_at(S, c, t - lag * 1000, 20_000)
        f[f'd_mid_{lag}'] = (mid / m0 - 1) if m0 else None
    # 15분 실현변동성(중간가 1분 표본)
    ks = []
    for k in range(15):
        m = mid_at(S, c, t - k * 60_000, 20_000)
        if m:
            ks.append(m)
    if len(ks) >= 8:
        r = np.diff(np.log(np.array(ks[::-1])))
        f['vol15'] = float(np.std(r) * math.sqrt(15))
    else:
        f['vol15'] = None
    tv = tv24_at(S, c, t)
    f['tv24_log'] = math.log10(tv) if tv and tv > 0 else None
    f['minute_of_day'] = int((t // 60000) % 1440)
    return f


def build_rows(S, grid_s=GRID_S):
    codes = [c for c in S if isinstance(S[c], dict) and 'book' in S[c]]
    grid = list(range(S1_LO + grid_s * 1000, S1_HI, grid_s * 1000))
    rows = []
    for c in codes:
        for t in grid:
            f = build_features(S, c, t)
            if f is None:
                continue
            if not f.get('trade_n_60'):
                continue
            lab = fwd_stats(S, c, t, (60, 180, 300, 900, 1800))
            if not lab:
                continue
            row = {'c': c, 't': int(t), 'kst': kst(t), **f, **lab}
            row['y_surge15_3'] = None if lab.get('fwd_max_900') is None else int(lab['fwd_max_900'] >= 0.03)
            row['y_surge15_5'] = None if lab.get('fwd_max_900') is None else int(lab['fwd_max_900'] >= 0.05)
            row['y_surge30_5'] = None if lab.get('fwd_max_1800') is None else int(lab['fwd_max_1800'] >= 0.05)
            rows.append(row)
    with open(OUT / 'rows.jsonl', 'w', encoding='utf-8') as fh:
        for r in rows:
            fh.write(json.dumps(r, ensure_ascii=False, default=_def) + '\n')
    summary = {
        'rows': len(rows), 'codes': len({r['c'] for r in rows}),
        'min_kst': min(r['kst'] for r in rows) if rows else None,
        'max_kst': max(r['kst'] for r in rows) if rows else None,
        'with_fwd900': int(sum(1 for r in rows if r.get('fwd_max_900') is not None)),
        'with_fwd1800': int(sum(1 for r in rows if r.get('fwd_max_1800') is not None)),
        'surge15_3': int(sum(1 for r in rows if r.get('y_surge15_3') == 1)),
        'surge15_5': int(sum(1 for r in rows if r.get('y_surge15_5') == 1)),
        'surge30_5': int(sum(1 for r in rows if r.get('y_surge30_5') == 1)),
        'trade_n_60_median': float(np.median([r['trade_n_60'] for r in rows])) if rows else None,
    }
    save(OUT / 'rows_summary.json', summary)
    print('rows:', json.dumps(summary, ensure_ascii=False))
    return summary


def dedup_rows(rows, gap_s=DEDUP_S):
    """종목별 gap 간격으로 중복 제거(겹치는 전방창 제거)."""
    by = {}
    for r in rows:
        by.setdefault(r['c'], []).append(r)
    out = []
    for c, rs in by.items():
        rs.sort(key=lambda r: r['t'])
        last = -1e18
        for r in rs:
            if r['t'] - last >= gap_s * 1000:
                out.append(r)
                last = r['t']
    out.sort(key=lambda r: (r['t'], r['c']))
    return out


# ══════════════════════════════════════════════════ main(부분)
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--stage', default='all')
    a = ap.parse_args()
    st = a.stage
    if st in ('boundary', 'all'):
        stage_boundary()
    if st in ('ingest', 'all'):
        ingest_s1()
    if st in ('rows', 'all'):
        S = load_s1()
        build_rows(S)
    if st in ('ic', 'all'):
        stage_ic()
    if st in ('events', 'all'):
        stage_events()
    if st in ('p3', 'all'):
        stage_p3()
    if st in ('model', 'all'):
        stage_model()
    if st in ('ladder', 'all'):
        stage_ladder()
    if st in ('p54', 'all'):
        stage_p54()
    if st in ('verdict', 'all'):
        stage_verdict()
    if st in ('report', 'all'):
        stage_report()
    if st in ('summary', 'all'):
        stage_summary()
    if st in ('telegram', 'all'):
        stage_telegram()




# ══════════════════════════════════════════════════ P2: 횡단면 IC
def _clusters(rows, key):
    by = {}
    for i, r in enumerate(rows):
        by.setdefault(r[key], []).append(i)
    return [np.array(v, dtype=np.int64) for v in by.values() if len(v) >= 2]


def ic_table(rows, feats=FEATURES, label_key='fwd_end_900', y_key='y_surge15_3', n_boot=N_BOOT):
    out = {}
    cl = _clusters(rows, 'c')
    for fname in feats:
        x = np.array([r.get(fname) if r.get(fname) is not None else np.nan for r in rows], dtype=np.float64)
        y = np.array([r.get(label_key) if r.get(label_key) is not None else np.nan for r in rows], dtype=np.float64)
        yb = np.array([r.get(y_key) if r.get(y_key) is not None else np.nan for r in rows], dtype=np.float64)
        ic, n = spearman(x, y)
        auc, na, n1, n0 = auc_score(x[~np.isnan(yb)], yb[~np.isnan(yb)])
        ic_ci = cluster_boot_ci(lambda idx: spearman(x[idx], y[idx])[0], cl, n_boot) if n >= 30 else None
        auc_ci = cluster_boot_ci(lambda idx: auc_score(x[idx][~np.isnan(yb[idx])], yb[idx][~np.isnan(yb[idx])])[0],
                                 cl, n_boot) if n >= 30 else None
        # 5분위 전방수익
        qspread = None
        m = np.isfinite(x) & np.isfinite(y)
        if m.sum() >= 50:
            xs, ys = x[m], y[m]
            order = np.argsort(xs)
            k = max(1, len(xs) // 5)
            lo, hi = ys[order[:k]], ys[order[-k:]]
            qspread = {'q1_mean': float(np.mean(lo)), 'q5_mean': float(np.mean(hi)),
                       'spread': float(np.mean(hi) - np.mean(lo)), 'n': int(m.sum())}
        out[fname] = {'n': n, 'ic': ic, 'ic_ci': ic_ci, 'auc': auc, 'auc_ci': auc_ci, 'n1': n1, 'n0': n0,
                      'quintile': qspread}
    return out


def stage_ic():
    rows = [json.loads(l) for l in open(OUT / 'rows.jsonl', encoding='utf-8')]
    dd = dedup_rows(rows, DEDUP_S)
    res = {'task': 'p2_cross_section', 'n_all': len(rows), 'n_dedup_60s': len(dd),
           'by_market': len({r['c'] for r in dd}), 'label': 'fwd_end_900(15분 종료 중간가 수익률)',
           'y': 'y_surge15_3(15분 내 +3% 도달)', 'grid_s': GRID_S, 'dedup_s': DEDUP_S,
           'clusters': '종목', 'n_boot': N_BOOT,
           'all': ic_table(rows, label_key='fwd_end_900'), 'dedup': ic_table(dd, label_key='fwd_end_900'),
           'dedup_5m': ic_table(dd, label_key='fwd_end_300')}
    save(OUT / 'ic.json', res)
    top = sorted(res['dedup'].items(), key=lambda kv: -abs(kv[1]['ic'] or 0))[:8]
    print('IC(dedup n=%d) top:|IC|' % len(dd))
    for k, v in top:
        print('  %-18s n=%4d ic=%+.3f %s auc=%.3f %s q5-q1=%s' % (
            k, v['n'], v['ic'] or 0, fmt_ci(v['ic_ci']), v['auc'] or 0, fmt_ci(v['auc_ci']),
            ('%+.3f%%' % (v['quintile']['spread'] * 100)) if v['quintile'] else '—'))
    return res




# ══════════════════════════════════════════════════ P2: 사건·상태 vs 매칭 대조군
def mid_series(S, c, grid_s=30):
    b = S[c]['book']
    if not len(b):
        return None, None
    t = np.arange(S1_LO + grid_s * 1000, S1_HI, grid_s * 1000)
    out = np.full(t.size, np.nan)
    for k, tt in enumerate(t):
        i = b.idx_le(int(tt), 20_000)
        if i is None:
            continue
        ba, bb = float(b.cols[0][i]), float(b.cols[1][i])
        if ba and bb:
            out[k] = (ba + bb) / 2
    return t, out


def tier1_events(S, thresh=0.03, lag_min=5, gap_min=30):
    """tier1 1분봉(300종목)에서 급등 착수 사건. 연속 봉일 때만(갭 허용 없음)."""
    ev = []
    for c in [x for x in S if isinstance(S[x], dict) and 'bars' in S[x]]:
        bt, bc = S[c]['bars']['t'], S[c]['bars']['c']
        last = -1e18
        for i in range(lag_min, len(bt)):
            if bt[i] != bt[i - lag_min] + lag_min * 60:
                continue
            if bt[i] - last < gap_min * 60:
                continue
            if not (bc[i - lag_min] > 0):
                continue
            r = bc[i] / bc[i - lag_min] - 1
            if r >= thresh:
                ev.append({'c': c, 't': int(bt[i] + 60) * 1000, 'bar_kst': kst(int(bt[i] + 60) * 1000),
                           'ret': float(r), 'lag_min': lag_min})
                last = bt[i]
    return sorted(ev, key=lambda e: e['t'])


def event_trace(S, c, t):
    """사건 전후 호가·체결 실측 궤적(관측 가능한 구간만)."""
    b, tr = S[c]['book'], S[c]['trade']
    out = {'market': c, 'event_kst': kst(t)}
    marks = [-300, -180, -60, 0, 60, 180, 300]
    for m in marks:
        bb = b.at_le(t + m * 1000, 30_000)
        key = ('m%03d' % -m) if m < 0 else ('p%03d' % m)
        if not bb:
            out[key] = None
            continue
        ba, bbo, spr, bvw, svw, ada, bda, alv, blv, afk, bfk = bb
        mid = (ba + bbo) / 2 if (ba and bbo) else None
        a, z = tr.window(t + m * 1000 - 60_000, t + m * 1000)
        if z > a:
            p = tr.cols[0][a:z]
            v = tr.cols[1][a:z]
            buy = tr.cols[2][a:z]
            krw = np.where(np.isfinite(p) & np.isfinite(v), p * v, 0.0)
            bkrw = float(krw[buy > 0.5].sum())
            skrw = float(krw[buy <= 0.5].sum())
            ofi = (bkrw - skrw) / (bkrw + skrw) if (bkrw + skrw) > 0 else None
        else:
            bkrw = skrw = 0.0
            ofi = None
        out[key] = {'mid': mid, 'spread_bps': spr, 'imb': ((bda - ada) / (bda + ada)) if (ada + bda) > 0 else None,
                    'ask_slip_bps': ((bvw - ba) / ba * 1e4) if (bvw and ba) else None,
                    'ask_depth_krw': ada, 'bid_depth_krw': bda, 'ofi_60': ofi,
                    'buy_krw': bkrw, 'sell_krw': skrw, 'levels_used': (alv + blv)}
    ms = [out[k]['mid'] for k in out if k not in ('market', 'event_kst') and out[k] and out[k].get('mid')]
    out['mid_first_last_pct'] = ((ms[-1] / ms[0] - 1) * 100) if len(ms) >= 2 else None
    return out


def _tercile(v, allv):
    vv = sorted([a for a in allv if a is not None])
    if len(vv) < 6:
        return 1
    q1, q2 = np.quantile(vv, [1 / 3, 2 / 3])
    return 0 if v <= q1 else (2 if v > q2 else 1)


def state_control(rows, rise_th=0.01, flat_th=0.005, gap_s=300):
    """상승 상태 vs 동일 시각·비상승 매칭 상태(유동성·변동성 3분위 셀)."""
    by_t = {}
    for r in rows:
        by_t.setdefault(r['t'], []).append(r)
    times = sorted(by_t)
    rising = [r for r in rows if r.get('d_mid_300') is not None and r['d_mid_300'] >= rise_th
              and (r.get('fwd_max_900') is None or r['fwd_max_900'] < 0.15)]
    rising = dedup_rows(rising, gap_s)
    pairs = []
    for r in rising:
        pool = []
        for t in (r['t'], r['t'] - 30_000, r['t'] + 30_000):
            for q in by_t.get(t, []):
                if q['c'] == r['c']:
                    continue
                if q.get('d_mid_300') is not None and abs(q['d_mid_300']) > flat_th:
                    continue
                if q.get('fwd_max_900') is not None and q['fwd_max_900'] >= 0.015:
                    continue
                pool.append(q)
        if not pool or r.get('tv24_log') is None or r.get('vol15') is None:
            continue
        tv_all = [q.get('tv24_log') for q in pool] + [r['tv24_log']]
        vo_all = [q.get('vol15') for q in pool] + [r['vol15']]
        cell = (_tercile(r['tv24_log'], tv_all), _tercile(r['vol15'], vo_all))
        cands = [q for q in pool if q.get('tv24_log') is not None and q.get('vol15') is not None
                 and (_tercile(q['tv24_log'], tv_all), _tercile(q['vol15'], vo_all)) == cell]
        if not cands:
            continue
        cands.sort(key=lambda q: abs(q['tv24_log'] - r['tv24_log']) + 5 * abs((q.get('vol15') or 0) - (r['vol15'] or 0)))
        pairs.append({'rise': r, 'ctl': cands[0], 'ctl_alt': cands[1] if len(cands) > 1 else None})
    return rising, pairs


def compare_features(pairs, feats=FEATURES):
    comp = {}
    for f in feats:
        m = [(p['rise'].get(f), p['ctl'].get(f)) for p in pairs
             if p['rise'].get(f) is not None and p['ctl'].get(f) is not None]
        if not m:
            comp[f] = {'n': 0}
            continue
        a = np.array([x for x, _ in m]); b = np.array([y for _, y in m])
        d = a - b
        sd = math.sqrt((a.var(ddof=1) + b.var(ddof=1)) / 2) if len(m) > 1 else 0.0
        k = int((d > 0).sum()); n = len(m)
        p = 2 * min(sum(math.comb(n, i) for i in range(0, k + 1)) / 2 ** n,
                    sum(math.comb(n, i) for i in range(k, n + 1)) / 2 ** n) if n >= 5 else None
        comp[f] = {'n': int(n), 'rise_median': float(np.median(a)), 'ctl_median': float(np.median(b)),
                   'rise_mean': float(a.mean()), 'ctl_mean': float(b.mean()),
                   'paired_mean_diff': float(d.mean()),
                   'smd': float((a.mean() - b.mean()) / sd) if sd > 0 else None,
                   'sign_test_p': None if p is None else float(min(1.0, p))}
    return comp


def stage_events():
    S = load_s1()
    rows = [json.loads(l) for l in open(OUT / 'rows.jsonl', encoding='utf-8')]
    ev5 = tier1_events(S, 0.03, 5, 30)
    ev15 = tier1_events(S, 0.05, 15, 60)
    ev30 = tier1_events(S, 0.05, 30, 90)
    cov = []
    for e in ev5:
        b = S.get(e['c'], {}).get('book')
        if b is None:
            cov.append(dict(e, book_n=0))
            continue
        a, z = b.window(e['t'] - 300_000, e['t'])
        cov.append(dict(e, book_n=int(z - a)))
    traces = [event_trace(S, e['c'], e['t']) for e in ev5 if e['c'] in S and 'book' in S[e['c']]]
    rising, pairs = state_control(rows)
    comp = compare_features(pairs)
    out = {'task': 'p2_event_and_state_vs_control',
           'tier1_events': {'s5m_3pct': len(ev5), 's15m_5pct': len(ev15), 's30m_5pct': len(ev30),
                            'list': [dict(e, book_n_prev5m=next((c['book_n'] for c in cov if c['c'] == e['c'] and c['t'] == e['t']), None)) for e in ev5],
                            'micro_observed': int(sum(1 for c in cov if c['book_n'] >= 5))},
           'state_control': {'rise_th': 0.01, 'flat_th': 0.005, 'n_rising_states': len(rising),
                             'n_pairs': len(pairs), 'features': comp,
                             'pairs': [{'market': p['rise']['c'], 'kst': p['rise']['kst'], 'd_mid_300': p['rise']['d_mid_300'],
                                        'ctl': p['ctl']['c'], 'ctl_volume_ratio': p['ctl'].get('tv24_log'),
                                        'rise_fwd_max_900': p['rise'].get('fwd_max_900'),
                                        'ctl_fwd_max_900': p['ctl'].get('fwd_max_900')} for p in pairs]},
           'cases': traces,
           'caveat': 'tier2 순환 감시(상위 규칙점수) 종목만 미시 관측된다. 70.6분 창에서 5분 +3% 사건 자체가 6건뿐이라 사건 전 수급 차이는 검정력 부족으로 확정 불가.'}
    save(OUT / 'events.json', out)
    print('tier1 events: 5m3%%=%d 15m5%%=%d 30m5%%=%d, micro observed=%d' % (len(ev5), len(ev15), len(ev30), out['tier1_events']['micro_observed']))
    print('state: rising=%d pairs=%d' % (len(rising), len(pairs)))
    for f in ('ofi_60', 'ofi_180', 'cvd_n_180', 'imb', 'ask_deplete_180', 'churn_per_trade_60', 'avg_trade_krw_60'):
        r = comp[f]
        if r.get('n'):
            print('  %-18s n=%2d rise=%.4g ctl=%.4g diff=%+.4g smd=%s p=%s' % (
                f, r['n'], r['rise_median'], r['ctl_median'], r['paired_mean_diff'],
                ('%+.2f' % r['smd']) if r['smd'] is not None else '—',
                ('%.3f' % r['sign_test_p']) if r['sign_test_p'] is not None else '—'))
    return out




# ══════════════════════════════════════════════════ P3: 진입 변형·비용·순수익
def _exit_px(S, c, t, max_wait_ms=60_000):
    b = S[c]['book']
    i = b.idx_le(t, max_wait_ms)
    if i is None:
        return None
    svw, bb = float(b.cols[4][i]), float(b.cols[1][i])
    if svw and math.isfinite(svw):
        return svw
    ba = float(b.cols[0][i])
    if ba and bb:
        return (ba + bb) / 2
    return None


def simulate(S, c, t, variant):
    """variant: ('M', hold_s) | ('L', off_pct, fill_s, hold_s). 반환 dict 또는 None."""
    b, tr = S[c]['book'], S[c]['trade']
    i = b.idx_le(t, BOOK_STALE_MS)
    if i is None:
        return None
    ba, bb, spr, bvw, svw, ada, bda, alv, blv, afk, bfk = (float(b.cols[k][i]) for k in range(11))
    if not (ba and bb and bvw):
        return None
    out = {'ba': ba, 'bb': bb, 'spread_bps': spr, 'entry_ask_slip_bps': (bvw / ba - 1) * 1e4}
    if variant[0] == 'M':
        hold = variant[1]
        if not (afk >= ORDER_KRW - 1.0):
            return dict(out, filled=0, reason='book_thin')
        entry, tf = bvw, t
    else:
        _, off, fill_s, hold = variant
        L = ba * (1 - off / 100.0)
        a, z = tr.window(t, t + fill_s * 1000)
        p = tr.cols[0][a:z]
        ts = tr.t[a:z]
        hit = np.where(np.isfinite(p) & (p <= L))[0]
        tf = int(ts[hit[0]]) if hit.size else None
        if tf is None:
            a2, z2 = b.window(t, t + fill_s * 1000)
            asks = b.cols[0][a2:z2]
            tt = b.t[a2:z2]
            hit2 = np.where(np.isfinite(asks) & (asks <= L))[0]
            if hit2.size:
                tf = int(tt[hit2[0]])
        if tf is None:
            return dict(out, filled=0, reason='no_fill', limit=L)
        entry = L
    exit_px = _exit_px(S, c, tf + hold * 1000)
    if exit_px is None:
        return dict(out, filled=1, reason='no_exit_book', entry=entry)
    gross = (exit_px / entry - 1) * 100
    net = ((exit_px * (1 - FEE_SIDE_PCT / 100)) / (entry * (1 + FEE_SIDE_PCT / 100)) - 1) * 100
    return dict(out, filled=1, reason='ok', entry=entry, exit=exit_px, fill_delay_ms=(tf - t),
                gross_pct=gross, net_pct=net, exit_bid_slip_bps=((bb - exit_px) / bb * 1e4) if bb else None)


VARIANTS = {
    'M60': ('M', 60), 'M180': ('M', 180), 'M300': ('M', 300), 'M600': ('M', 600),
    'L0_180': ('L', 0.0, 120, 180), 'L25_180': ('L', 0.25, 120, 180), 'L50_180': ('L', 0.5, 120, 180),
    'L100_180': ('L', 1.0, 120, 180), 'L50_300': ('L', 0.5, 180, 300),
}


def stage_p3():
    S = load_s1()
    rows = [json.loads(l) for l in open(OUT / 'rows.jsonl', encoding='utf-8')]
    dd = dedup_rows(rows, DEDUP_S)
    cl = _clusters(dd, 'c')
    res = {'task': 'p3_entry_variants', 'n_rows': len(dd), 'n_markets': len({r['c'] for r in dd}),
           'fee_side_pct': FEE_SIDE_PCT, 'order_krw': ORDER_KRW,
           'note': 'M=시장가(1백만원 ask VWAP 진입·bid VWAP 청산), L=지정가(최우수 매수호가 대비 off% 아래, fill_s 내 체결)',
           'variants': {}}
    sims = {}
    for name, v in VARIANTS.items():
        recs = []
        for r in dd:
            s = simulate(S, r['c'], r['t'], v)
            if s is None:
                continue
            s.update({'c': r['c'], 't': r['t']})
            recs.append(s)
        sims[name] = recs
        filled = [s for s in recs if s.get('filled') and s.get('net_pct') is not None]
        nets = np.array([s['net_pct'] for s in filled])
        by_m = {}
        for k, s in enumerate(filled):
            by_m.setdefault(s['c'], []).append(k)
        cls = [np.array(v, dtype=np.int64) for v in by_m.values() if len(v) >= 2]
        ci = cluster_boot_ci(lambda idx: float(np.nanmean(np.array([s['net_pct'] for s in filled])[idx])),
                             cls) if len(filled) >= 30 else None
        res['variants'][name] = {
            'n_tried': len(recs), 'n_filled': len(filled),
            'fill_rate': len(filled) / max(1, len(recs)),
            'net_mean_pct': float(nets.mean()) if nets.size else None,
            'net_median_pct': float(np.median(nets)) if nets.size else None,
            'net_ci': ci,
            'gross_mean_pct': float(np.mean([s['gross_pct'] for s in filled])) if filled else None,
            'win_rate': float((nets > 0).mean()) if nets.size else None,
            'ci_lower_gt0': bool(ci and ci[0] > 0),
            'portfolio_pct_sum': float(np.sum(nets)) if nets.size else None,
            'reason_counts': {k: sum(1 for s in recs if s.get('reason') == k) for k in {s.get('reason') for s in recs}},
        }
    # 조건부 진입(체결 매수압력·호가 소진·비용)
    def cond_eval(name, mask_fn, vname='M180'):
        sel = [s for s, r in zip(sims[vname], dd) if mask_fn(r) and s.get('net_pct') is not None]
        if len(sel) < 5:
            return {'n': len(sel), 'net_mean_pct': None}
        nets = np.array([s['net_pct'] for s in sel])
        return {'n': int(len(sel)), 'net_mean_pct': float(nets.mean()), 'net_median_pct': float(np.median(nets)),
                'win_rate': float((nets > 0).mean()), 'gross_mean_pct': float(np.mean([s['gross_pct'] for s in sel]))}
    med_trade = np.median([r['avg_trade_krw_60'] for r in dd if r.get('avg_trade_krw_60')])
    conds = {
        'C1_매수압력+상승': lambda r: (r.get('ofi_180') or -9) >= 0.3 and (r.get('d_mid_300') or -9) >= 0.005,
        'C2_매도벽+흡수': lambda r: (r.get('imb') or 9) <= -0.2 and (r.get('ofi_60') or -9) >= 0.5,
        'C3_대형체결+매수': lambda r: (r.get('avg_trade_krw_60') or 0) >= med_trade and (r.get('ofi_180') or -9) >= 0.3,
        'C4_저비용실행': lambda r: (r.get('spread_bps') or 999) <= 20 and (r.get('imb_ask_slip') or 999) <= 20,
        'C5_호가소진': lambda r: (r.get('ask_deplete_180') or 9) <= -0.3,
        'ALL_전체': lambda r: True,
    }
    res['conditional'] = {}
    for vname in ('M180', 'L50_180'):
        res['conditional'][vname] = {k: cond_eval(k, fn, vname) for k, fn in conds.items()}
    # 특징 5분위별 순수익
    res['quintile_net'] = {}
    for f in ('ofi_180', 'imb', 'avg_trade_krw_60', 'spread_bps', 'vol15', 'churn_per_trade_60'):
        pairs = [(r.get(f), s.get('net_pct')) for r, s in zip(dd, sims['M180']) if r.get(f) is not None and s.get('net_pct') is not None]
        if len(pairs) < 50:
            continue
        x = np.array([p[0] for p in pairs]); y = np.array([p[1] for p in pairs])
        order = np.argsort(x)
        k = len(x) // 5
        res['quintile_net'][f] = {'q1': float(y[order[:k]].mean()), 'q3': float(y[order[2 * k:3 * k]].mean()),
                                  'q5': float(y[order[-k:]].mean()), 'n': int(len(x)),
                                  'q5_minus_q1': float(y[order[-k:]].mean() - y[order[:k]].mean())}
    # 진입비용 분해(시장가)
    fills = [s for s in sims['M180'] if s.get('net_pct') is not None]
    if fills:
        res['cost_decomp'] = {
            'fee_rt_pct': FEE_RT_PCT,
            'entry_ask_slip_bps_mean': float(np.mean([s['entry_ask_slip_bps'] for s in fills if s.get('entry_ask_slip_bps') is not None])),
            'exit_bid_slip_bps_mean': float(np.mean([s['exit_bid_slip_bps'] for s in fills if s.get('exit_bid_slip_bps') is not None])),
            'spread_bps_median': float(np.median([s['spread_bps'] for s in fills if s.get('spread_bps') is not None])),
            'gross_mean_pct': float(np.mean([s['gross_pct'] for s in fills])),
            'net_after_fee_mean_pct': float(np.mean([s['net_pct'] for s in fills])),
        }
    save(OUT / 'p3.json', res)
    for name in VARIANTS:
        v = res['variants'][name]
        print('  %-9s tried=%4d filled=%4d fill=%.2f net=%+.3f%% ci=%s win=%.2f' % (
            name, v['n_tried'], v['n_filled'], v['fill_rate'], v['net_mean_pct'] or 0, fmt_ci(v['net_ci']), v['win_rate'] or 0))
    for k, v in res['conditional']['M180'].items():
        print('  cond M180 %-16s n=%3d net=%s' % (k, v['n'], ('%+.3f%%' % v['net_mean_pct']) if v.get('net_mean_pct') is not None else '—'))
    return res




# ══════════════════════════════════════════════════ 탐지 vs 기대순수익 분리
def _matrix(rows, feats=FEATURES):
    X = np.full((len(rows), len(feats)), np.nan)
    for j, f in enumerate(feats):
        for i, r in enumerate(rows):
            v = r.get(f)
            if v is not None and isinstance(v, (int, float)) and math.isfinite(v):
                X[i, j] = v
    med = np.nanmedian(X, axis=0)
    med = np.where(np.isfinite(med), med, 0.0)
    X = np.where(np.isfinite(X), X, med)
    return X, feats


def _fit_eval(tr, te, ytr, yte, feats, tag, out):
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler
    from sklearn.metrics import roc_auc_score
    Xtr, names = _matrix(tr, feats)
    Xte, _ = _matrix(te, feats)
    sc = StandardScaler().fit(Xtr)
    A, B = sc.transform(Xtr), sc.transform(Xte)
    if len(set(ytr)) < 2:
        out[tag] = {'note': '학습 라벨 단일 클래스 — 학습 불가', 'n_pos_train': int(ytr.sum())}
        return None, None
    m = LogisticRegression(C=0.5, max_iter=3000, class_weight='balanced').fit(A, ytr)
    p_tr, p_te = m.predict_proba(A)[:, 1], m.predict_proba(B)[:, 1]
    rec = {'n_train': len(tr), 'n_test': len(te), 'n_pos_train': int(ytr.sum()), 'n_pos_test': int(yte.sum()),
           'auc_train': float(roc_auc_score(ytr, p_tr)),
           'auc_test': float(roc_auc_score(yte, p_te)) if len(set(yte)) > 1 else None,
           'base_test': float(np.mean(yte))}
    thr = float(np.quantile(p_tr, 0.8))
    sel = p_te >= thr
    rec['selected_test_n'] = int(sel.sum())
    rec['selected_test_hit'] = float(yte[sel].mean()) if sel.sum() else None
    out[tag] = rec
    return p_tr, p_te


def stage_model():
    from sklearn.metrics import roc_auc_score  # noqa: F401
    S = load_s1()
    rows = [json.loads(l) for l in open(OUT / 'rows.jsonl', encoding='utf-8')]
    dd = dedup_rows(rows, DEDUP_S)
    for r in dd:
        sm = simulate(S, r['c'], r['t'], VARIANTS['M180'])
        r['_net_m'] = (sm or {}).get('net_pct')
        r['_fill_m'] = bool((sm or {}).get('filled')) if sm else False
        sl = simulate(S, r['c'], r['t'], VARIANTS['L50_180'])
        r['_net_l'] = (sl or {}).get('net_pct')
        r['_fill_l'] = bool((sl or {}).get('filled')) if sl else False
    out = {'task': 'p3_detection_vs_expected_net', 'features': FEATURES,
           'split': '시간순 65/35 (겹침 없음)', 'dedup_rows': len(dd),
           'detect_label': 'y_surge15_3 (15분 내 +3% 도달)', 'models': {}}
    for nm, netkey in (('market_180s', '_net_m'), ('limit50_180s', '_net_l')):
        have = [r for r in dd if r.get('fwd_max_900') is not None and r.get(netkey) is not None]
        have.sort(key=lambda r: r['t'])
        n = len(have)
        if n < 40:
            out['models'][nm] = {'note': '표본 부족', 'n': n}
            continue
        cut = max(20, int(n * 0.65))
        tr, te = have[:cut], have[cut:]
        # embargo: 학습 마지막 행의 전방 15분 창이 시험 시작과 겹치지 않게 절단
        cut_t = te[0]['t']
        tr = [r for r in tr if r['t'] <= cut_t - 900_000]
        if len(tr) < 30:
            rec = {'note': 'embargo 후 학습 표본 부족', 'n': n}
            out['models'][nm] = rec
            continue
        y_det_tr = np.array([r['y_surge15_3'] for r in tr])
        y_det_te = np.array([r['y_surge15_3'] for r in te])
        y_net_tr = np.array([1 if r[netkey] > 0 else 0 for r in tr])
        y_net_te = np.array([1 if r[netkey] > 0 else 0 for r in te])
        rec = {'n_rows': n, 'train_kst': [tr[0]['kst'], tr[-1]['kst']], 'test_kst': [te[0]['kst'], te[-1]['kst']],
               'detect_base_test': float(y_det_te.mean()), 'net_positive_base_test': float(y_net_te.mean())}
        tmp = {}
        _fit_eval(tr, te, y_det_tr, y_det_te, FEATURES, 'detect', tmp)
        _fit_eval(tr, te, y_net_tr, y_net_te, FEATURES, 'net_positive', tmp)
        rec.update(tmp)
        # 선택된 시험 구간의 실제 순수익
        if tmp.get('net_positive', {}).get('selected_test_n'):
            from sklearn.linear_model import LogisticRegression
            from sklearn.preprocessing import StandardScaler
            Xtr, _ = _matrix(tr)
            Xte, _ = _matrix(te)
            sc = StandardScaler().fit(Xtr)
            m = LogisticRegression(C=0.5, max_iter=3000, class_weight='balanced').fit(sc.transform(Xtr), y_net_tr)
            p = m.predict_proba(sc.transform(Xte))[:, 1]
            thr = float(np.quantile(m.predict_proba(sc.transform(Xtr))[:, 1], 0.8))
            masks = p >= thr
            nets = np.array([r[netkey] for r, s in zip(te, masks) if s])
            if nets.size:
                rec['selected_net_mean_pct'] = float(nets.mean())
                rec['unselected_net_mean_pct'] = float(np.array([r[netkey] for r, s in zip(te, masks) if not s]).mean())
        rec['label_overlap_test'] = {'both': int(((y_det_te == 1) & (y_net_te == 1)).sum()),
                                     'detect_only': int(((y_det_te == 1) & (y_net_te == 0)).sum()),
                                     'net_only': int(((y_det_te == 0) & (y_net_te == 1)).sum()),
                                     'neither': int(((y_det_te == 0) & (y_net_te == 0)).sum())}
        out['models'][nm] = rec
    save(OUT / 'model.json', out)
    print('model:', json.dumps(out['models'], ensure_ascii=False, default=_def)[:1200])
    return out




# ══════════════════════════════════════════════════ 자체 30단 사다리 수집 분석
def load_ladder():
    files_b = sorted(LIVE.glob('book_*.jsonl'))
    files_t = sorted(LIVE.glob('trade_*.jsonl'))
    bk = {}
    tr = {}
    for p in files_b:
        for r in rows_of(p):
            if r.get('c'):
                bk.setdefault(r['c'], []).append(r)
    for p in files_t:
        for r in rows_of(p):
            if r.get('c'):
                tr.setdefault(r['c'], []).append(r)
    for c in bk:
        bk[c].sort(key=lambda r: r['ex'] or r['t'])
    for c in tr:
        tr[c].sort(key=lambda r: r['ts'] or r['t'])
    return bk, tr


def vwap_from(ladder, order_krw=ORDER_KRW):
    """[(price,size)...] 소진해 1백만원 VWAP. 미충족이면 (vwap, filled_krw)."""
    rem, qty, spent = order_krw, 0.0, 0.0
    for p, s in ladder:
        if p <= 0 or s <= 0:
            continue
        avail = p * s
        take = min(rem, avail)
        qty += take / p
        spent += take
        rem -= take
        if rem <= 1e-9:
            break
    return (spent / qty if qty > 0 else None), spent


def stage_ladder():
    bk, tr = load_ladder()
    if not bk:
        print('ladder: no data')
        return None
    metas = [load(p) for p in sorted(LIVE.glob('meta_*.json'))]
    t_all = [r['ex'] or r['t'] for v in bk.values() for r in v]
    t_lo, t_hi = min(t_all), max(t_all)
    out = {'task': 'live_ladder_300', 'window_kst': [kst(t_lo), kst(t_hi)],
           'codes': len(bk), 'book_rows': int(sum(len(v) for v in bk.values())),
           'trade_rows': int(sum(len(v) for v in tr.values())),
           'levels_saved': 5, 'order_krw': ORDER_KRW,
           'chunks': [{'tag': m.get('tag'), 'start': m.get('start_kst'), 'end': m.get('end_kst'),
                       'book': (m.get('n') or {}).get('book'), 'trade': (m.get('n') or {}).get('trade'),
                       'kbps': m.get('kbps')} for m in metas]}
    # ── 1) 60초 격자 횡단면
    grid = list(range((t_lo // 60000 + 1) * 60000, t_hi, 60000))
    rows = []
    for c, B in bk.items():
        tt = np.array([r['ex'] or r['t'] for r in B], dtype=np.int64)
        T = tr.get(c, [])
        tt_tr = np.array([(x['ts'] or x['t']) for x in T], dtype=np.int64)
        for g in grid:
            i = int(np.searchsorted(tt, g, 'right')) - 1
            if i < 0 or g - int(tt[i]) > 20000:
                continue
            j = int(np.searchsorted(tt, g + 60000, 'right')) - 1
            if j <= i or int(tt[j]) < g + 45000:
                continue
            j3 = int(np.searchsorted(tt, g + 180000, 'right')) - 1
            fwd3 = None
            if j3 > i and int(tt[j3]) >= g + 150000 and B[j3].get('ba') and B[j3].get('bb'):
                fwd3 = ((B[j3]['ba'] + B[j3]['bb']) / 2) / ((b0 := B[i])['ba'] + b0['bb']) * 2 - 1
            b0, b1 = B[i], B[j]
            if not (b0['ba'] and b0['bb'] and b1['ba'] and b1['bb']):
                continue
            mid0 = (b0['ba'] + b0['bb']) / 2
            mid1 = (b1['ba'] + b1['bb']) / 2
            ak, bkk = float(b0['ak']), float(b0['bk'])
            fa, fb = float(b0['ta']) * b0['ba'], float(b0['tb']) * b0['bb']
            a0 = int(np.searchsorted(tt_tr, g - 60000, 'left'))
            a1 = int(np.searchsorted(tt_tr, g, 'right'))
            if a1 > a0:
                pr = np.array([x['p'] for x in T[a0:a1]], dtype=float)
                vl = np.array([x['v'] for x in T[a0:a1]], dtype=float)
                buy = np.array([1.0 if x.get('ab') == 'BID' else 0.0 for x in T[a0:a1]])
                krw = pr * vl
                bkrw, skrw = float(krw[buy > 0.5].sum()), float(krw[buy <= 0.5].sum())
                nb = int(a1 - a0)
            else:
                bkrw = skrw = 0.0
                nb = 0
            rows.append({'c': c, 't': int(g), 'mid': mid0, 'fwd1': mid1 / mid0 - 1, 'fwd3': fwd3,
                         'imb5': (bkk - ak) / (bkk + ak) if (bkk + ak) > 0 else None,
                         'imb_full': (fb - fa) / (fb + fa) if (fb + fa) > 0 else None,
                         'spr': b0['spr'], 'ofi_60': ((bkrw - skrw) / (bkrw + skrw)) if (bkrw + skrw) > 0 else None,
                         'trade_n': nb, 'tv_proxy': (bkrw + skrw)})
    out['rows'] = len(rows)
    out['ic'] = {}
    cl_t = _clusters(rows, 't')
    for f in ('imb5', 'imb_full', 'ofi_60', 'spr'):
        x = np.array([r.get(f) if r.get(f) is not None else np.nan for r in rows], float)
        y = np.array([r.get('fwd1') if r.get('fwd1') is not None else np.nan for r in rows], float)
        ic, n = spearman(x, y)
        ci = cluster_boot_ci(lambda idx: spearman(x[idx], y[idx])[0], cl_t) if n >= 100 else None
        yb = (y >= 0.003).astype(float)
        auc, _, n1, n0 = auc_score(x[~np.isnan(yb)], yb[~np.isnan(yb)])
        auc_ci = cluster_boot_ci(lambda idx: auc_score(x[idx][~np.isnan(yb[idx])], yb[idx][~np.isnan(yb[idx])])[0], cl_t)
        # Fama-MacBeth: 분 단위 횡단면 IC 평균
        per_min = []
        bym = {}
        for k, r in enumerate(rows):
            bym.setdefault(r['t'], []).append(k)
        for t, idxs in bym.items():
            if len(idxs) < 50:
                continue
            xs = np.array([rows[k].get(f) if rows[k].get(f) is not None else np.nan for k in idxs], float)
            ys = np.array([rows[k]['fwd1'] for k in idxs], float)
            v, nn = spearman(xs, ys)
            if math.isfinite(v):
                per_min.append(v)
        out['ic'][f] = {'n': n, 'ic': ic, 'ic_ci_minute_cluster': ci,
                        'auc_up03_60s': auc, 'auc_ci': auc_ci, 'n_up': n1, 'n_down': n0,
                        'fm_mean_ic': float(np.mean(per_min)) if per_min else None,
                        'fm_n_minutes': len(per_min),
                        'fm_ci': [float(np.quantile(per_min, 0.025)), float(np.quantile(per_min, 0.975))] if len(per_min) >= 10 else None}
    # ── 1b) 경제적 크기: imb5 5분위 전방 1분 수익·비용
    qrows = [r for r in rows if r.get('imb5') is not None and r.get('fwd1') is not None]
    if len(qrows) >= 200:
        x = np.array([r['imb5'] for r in qrows])
        y = np.array([r['fwd1'] for r in qrows]) * 100
        sp = np.array([r['spr'] / 100 if r.get('spr') is not None else np.nan for r in qrows])  # bps→%
        order = np.argsort(x)
        k = len(x) // 5
        qs = []
        for i in range(5):
            idx = order[i * k:(i + 1) * k] if i < 4 else order[4 * k:]
            qs.append({'q': i + 1, 'imb5_mean': float(x[idx].mean()), 'fwd1_mean_pct': float(y[idx].mean()),
                       'spread_mean_pct': float(np.nanmean(sp[idx])),
                       'net_after_cost_pct': float(y[idx].mean() - FEE_RT_PCT - np.nanmean(sp[idx]))})
        out['imb5_quintile'] = qs
        out['imb5_q5_minus_q1_pct'] = qs[4]['fwd1_mean_pct'] - qs[0]['fwd1_mean_pct']
        # 다변량(군집 표준오차: 분)
        def _ols():
            m = np.isfinite(x) & np.isfinite(y) & np.isfinite(sp)
            Xc = np.column_stack([np.ones(m.sum()), x[m], sp[m],
                                  np.log10(np.array([r['mid'] for r in qrows])[m]),
                                  np.where(np.array([r.get('ofi_60') if r.get('ofi_60') is not None else 0.0 for r in qrows])[m] != 0, 1, 0)])
            yv = y[m]
            beta, *_ = np.linalg.lstsq(Xc, yv, rcond=None)
            resid = yv - Xc @ beta
            mins = np.array([r['t'] for r in qrows])[m]
            uniq = np.unique(mins)
            G = len(uniq)
            XtX_inv = np.linalg.pinv(Xc.T @ Xc)
            meat = np.zeros((Xc.shape[1], Xc.shape[1]))
            for u in uniq:
                sel_ = mins == u
                if sel_.sum() == 0:
                    continue
                g = Xc[sel_].T @ resid[sel_]
                meat += np.outer(g, g)
            cov = XtX_inv @ meat @ XtX_inv * (G / max(1, G - 1))
            se = np.sqrt(np.diag(cov))
            return {'n': int(m.sum()), 'clusters': int(G),
                    'names': ['const', 'imb5', 'spread_pct', 'log10_mid', 'has_flow'],
                    'beta': {n: float(b) for n, b in zip(['const', 'imb5', 'spread_pct', 'log10_mid', 'has_flow'], beta)},
                    't': {n: float(b / s_) if s_ > 0 else None for n, b, s_ in zip(['const', 'imb5', 'spread_pct', 'log10_mid', 'has_flow'], beta, se)}}
        out['imb5_ols'] = _ols()
    # ── 1c) 스프레드(비용) 구간별 신호·비용 비교
    buckets = []
    for lo, hi, name in ((0, 10, 'spread<=10bps'), (10, 30, '10-30bps'), (30, 100, '30-100bps'), (100, 1e9, '>100bps')):
        sub = [r for r in qrows if r.get('spr') is not None and lo <= r['spr'] < hi]
        if len(sub) < 60:
            continue
        x = np.array([r['imb5'] for r in sub]); y = np.array([r['fwd1'] for r in sub]) * 100
        order = np.argsort(x); k = max(1, len(x) // 3)
        top, bot = y[order[-k:]], y[order[:k]]
        sp = np.mean([r['spr'] for r in sub]) / 100
        buckets.append({'bucket': name, 'n': len(sub), 'spread_mean_pct': float(sp),
                        'imb_top_tercile_fwd1_pct': float(top.mean()), 'imb_bot_tercile_fwd1_pct': float(bot.mean()),
                        'signal_spread_pct': float(top.mean() - bot.mean()),
                        'cost_rt_pct': float(FEE_RT_PCT + sp),
                        'net_after_cost_pct': float(top.mean() - FEE_RT_PCT - sp),
                        'n_positive_after_cost': bool(top.mean() - FEE_RT_PCT - sp > 0)})
    out['spread_buckets'] = buckets
    # ── 1d) 지평 60초 vs 180초: 신호 크기 vs 고정비용
    hz = []
    for hz_key in ('fwd1', 'fwd3'):
        sub = [r for r in qrows if r.get(hz_key) is not None]
        if len(sub) < 200:
            continue
        x = np.array([r['imb5'] for r in sub]); y = np.array([r[hz_key] for r in sub]) * 100
        order = np.argsort(x); k = max(1, len(x) // 3)
        top, bot = y[order[-k:]], y[order[:k]]
        sp = np.mean([r['spr'] for r in sub]) / 100
        hz.append({'horizon': hz_key, 'n': len(sub), 'signal_top_minus_bot_pct': float(top.mean() - bot.mean()),
                   'top_tercile_mean_pct': float(top.mean()), 'cost_rt_pct_mean_spread': float(FEE_RT_PCT + sp),
                   'net_after_cost_pct': float(top.mean() - FEE_RT_PCT - sp)})
    out['horizon_compare'] = hz
    # ── 2) 벽 소진 vs 취소(연속 스냅샷 단별 비교, 최우선호가 불변 구간만)
    wall = []
    skipped_touch = 0
    for c, B in bk.items():
        T = tr.get(c, [])
        tt_tr = np.array([(x['ts'] or x['t']) for x in T], dtype=np.int64)
        pr_tr = np.array([x['p'] for x in T], dtype=float)
        vl_tr = np.array([x['v'] for x in T], dtype=float)
        for k in range(1, len(B)):
            b0, b1 = B[k - 1], B[k]
            t0, t1 = int(b0['ex'] or b0['t']), int(b1['ex'] or b1['t'])
            if not (0 < t1 - t0 <= 20000):
                continue
            # 사다리 단이 밀려나며 생기는 가짜 취소를 막기 위해 최우선호가가 그대로인 구간만 사용
            if b0.get('ba') != b1.get('ba') or b0.get('bb') != b1.get('bb'):
                skipped_touch += 1
                continue
            a = int(np.searchsorted(tt_tr, t0 + 1, 'left'))
            z = int(np.searchsorted(tt_tr, t1, 'right'))
            rec = {'c': c, 't': t0}
            for side, key in (('ask', 'as'), ('bid', 'bs')):
                d0 = {round(p, 10): s for p, s in b0.get(key) or []}
                d1 = {round(p, 10): s for p, s in b1.get(key) or []}
                if not d0 or not d1:
                    continue
                # 양쪽 스냅샷에 같은 가격으로 있는 레벨만 비교(창 이동·롤오프 배제)
                cons = canc = refill = 0.0
                for p, s0 in d0.items():
                    if p not in d1:
                        continue
                    s1 = d1[p]
                    traded = float(vl_tr[a:z][np.isclose(pr_tr[a:z], p)].sum()) if z > a else 0.0
                    if s1 < s0:
                        dec = s0 - s1
                        use = min(dec, traded)
                        cons += use * p
                        canc += max(0.0, dec - use) * p
                    elif s1 > s0:
                        refill += (s1 - s0) * p
                rec[side + '_cons'] = cons
                rec[side + '_canc'] = canc
                rec[side + '_refill'] = refill
            # 총량 기준 순 호가 이탈(사다리 5단 KRW 변화 − 체결대금)
            a = int(np.searchsorted(tt_tr, t0 + 1, 'left'))
            z = int(np.searchsorted(tt_tr, t1, 'right'))
            traded_krw = float((pr_tr[a:z] * vl_tr[a:z]).sum()) if z > a else 0.0
            d_ak = float(b1['ak']) - float(b0['ak'])
            d_bk = float(b1['bk']) - float(b0['bk'])
            rec['ask_net_pull'] = -d_ak - traded_krw   # 양수 = 체결보다 많이 빠짐(순 취소)
            rec['bid_net_pull'] = -d_bk + traded_krw   # 양수 = 매수호가 순 이탈
            rec['traded_krw'] = traded_krw
            rec['dt'] = t1 - t0
            wall.append(rec)
    agg = {}
    for side in ('ask', 'bid'):
        cons = sum(w[side + '_cons'] for w in wall)
        canc = sum(w[side + '_canc'] for w in wall)
        agg[side] = {'consumed_krw': cons, 'cancelled_krw': canc,
                     'cancel_share': canc / (cons + canc) if (cons + canc) > 0 else None,
                     'refilled_krw': sum(w[side + '_refill'] for w in wall)}
    # 분 단위 취소비율 → 다음 1분 수익
    per = {}
    for w in wall:
        bkt = w['t'] // 60000 * 60000
        d = per.setdefault((w['c'], bkt), [0.0, 0.0, 0.0, 0.0])
        d[0] += w['ask_cons']; d[1] += w['ask_canc']
        d[2] += w['ask_net_pull']; d[3] += w['traded_krw']
    rowmap = {(r['c'], r['t']): r for r in rows}
    xs, ys, keys = [], [], []
    xs2, ys2, keys2 = [], [], []
    for (c, bkt), (cons, canc, pull, traded) in per.items():
        r = rowmap.get((c, bkt))
        if not r or cons + canc <= 0:
            continue
        xs.append(canc / (cons + canc))
        ys.append(r['fwd1'])
        keys.append((c, bkt))
        if traded > 0:
            xs2.append(pull / traded)
            ys2.append(r['fwd1'])
            keys2.append((c, bkt))
    ic_cancel, n_cancel = spearman(xs, ys) if len(xs) >= 50 else (float('nan'), len(xs))
    ic_pull, n_pull = spearman(xs2, ys2) if len(xs2) >= 50 else (float('nan'), len(xs2))
    def _ci(xx, yy, kk):
        if len(xx) < 50:
            return None
        byk = {}
        for i, k in enumerate(kk):
            byk.setdefault(k[1], []).append(i)
        cls = [np.array(v, dtype=np.int64) for v in byk.values() if len(v) >= 2]
        return cluster_boot_ci(lambda idx: spearman(np.array(xx)[idx], np.array(yy)[idx])[0], cls)
    ci_cancel = _ci(xs, ys, keys)
    ci_pull = _ci(xs2, ys2, keys2)
    out['wall'] = {'intervals': len(wall), 'skipped_touch_moved': skipped_touch,
                   'median_dt_ms': float(np.median([w['dt'] for w in wall])) if wall else None,
                   'aggregate': agg,
                   'ask_cancel_share_vs_fwd1': {'n': n_cancel, 'ic': ic_cancel, 'ic_ci': ci_cancel},
                   'ask_net_pull_over_traded_vs_fwd1': {'n': n_pull, 'ic': ic_pull, 'ic_ci': ci_pull}}
    # ── 3) 지정가 체결률·순수익(사다리 1백만원 기준)
    fills = {}
    for off in (0.0, 0.2, 0.5, 1.0):
        recs = []
        for c, B in bk.items():
            tt = np.array([r['ex'] or r['t'] for r in B], dtype=np.int64)
            T = tr.get(c, [])
            tt_tr = np.array([(x['ts'] or x['t']) for x in T], dtype=np.int64)
            pr_tr = np.array([x['p'] for x in T], dtype=float)
            for g in grid:
                i = int(np.searchsorted(tt, g, 'right')) - 1
                if i < 0 or g - int(tt[i]) > 20000:
                    continue
                ba = B[i]['ba']
                if not ba:
                    continue
                L = ba * (1 - off / 100)
                a = int(np.searchsorted(tt_tr, g, 'right'))
                z = int(np.searchsorted(tt_tr, g + 120000, 'right'))
                hit = np.where(pr_tr[a:z] <= L)[0] if z > a else np.array([])
                if not hit.size:
                    recs.append({'filled': 0})
                    continue
                tf = int(tt_tr[a + hit[0]])
                j = int(np.searchsorted(tt, tf + 180000, 'right')) - 1
                if j <= i:
                    recs.append({'filled': 1, 'net': None})
                    continue
                svw, filled = vwap_from(B[j]['bs'])
                if not svw or filled < ORDER_KRW * 0.999:
                    recs.append({'filled': 1, 'net': None})
                    continue
                net = ((svw * (1 - FEE_SIDE_PCT / 100)) / (L * (1 + FEE_SIDE_PCT / 100)) - 1) * 100
                recs.append({'filled': 1, 'net': net, 'delay_ms': tf - g})
        vals = [r['net'] for r in recs if r.get('net') is not None]
        fills[str(off)] = {'tried': len(recs), 'filled': int(sum(1 for r in recs if r['filled'])),
                           'fill_rate': sum(1 for r in recs if r['filled']) / max(1, len(recs)),
                           'net_n': len(vals), 'net_mean_pct': float(np.mean(vals)) if vals else None,
                           'net_median_pct': float(np.median(vals)) if vals else None,
                           'win_rate': float(np.mean(np.array(vals) > 0)) if vals else None}
    out['limit_fill'] = fills
    save(OUT / 'ladder.json', out)
    print('ladder:', json.dumps({k: out[k] for k in ('window_kst', 'codes', 'book_rows', 'trade_rows', 'rows')}, ensure_ascii=False))
    for f, v in out['ic'].items():
        print('  IC %-9s n=%5d ic=%+.3f %s fm=%s auc=%.3f %s' % (
            f, v['n'], v['ic'] or 0, fmt_ci(v['ic_ci_minute_cluster']), v['fm_mean_ic'],
            v['auc_up03_60s'] or 0, fmt_ci(v['auc_ci'])))
    print('  wall:', json.dumps(out['wall']['aggregate'], ensure_ascii=False),
          'cancel_ic', out['wall']['ask_cancel_share_vs_fwd1'])
    for k, v in fills.items():
        print('  L%s fill=%.3f net=%s win=%s' % (k, v['fill_rate'], v['net_mean_pct'], v['win_rate']))
    return out




# ══════════════════════════════════════════════════ 종합 판정
def stage_verdict():
    ic = load(OUT / 'ic.json') or {}
    ev = load(OUT / 'events.json') or {}
    p3 = load(OUT / 'p3.json') or {}
    md = load(OUT / 'model.json') or {}
    ld = load(OUT / 'ladder.json') or {}
    rows = load(OUT / 'rows_summary.json') or {}
    v = {'task_version': TASK_VERSION, 'generated_kst': kst(int(__import__('time').time() * 1000)),
         'data': {'s1_rows': rows.get('rows'), 's1_rows_fwd15m': rows.get('with_fwd900'),
                  's1_dedup_60s': ic.get('n_dedup_60s'),
                  'ladder_rows': ld.get('rows'), 'ladder_window': ld.get('window_kst'),
                  'ladder_codes': ld.get('codes'),
                  'p54_stage302_book_rows': 48683, 'p54_stage302b_book_rows': 44403}}
    # 기준
    ev_feat = (ev.get('state_control') or {}).get('features') or {}
    crit = {}
    big = ev_feat.get('avg_trade_krw_60') or {}
    crit['P2_급등전_수급_구분'] = {
        'criteria': '매칭 대조군과의 차이가 n≥30쌍·부호검정 p<0.05',
        'measured': {'n_pairs': (ev.get('state_control') or {}).get('n_pairs'),
                     'avg_trade_krw_60_smd': big.get('smd'), 'avg_trade_krw_60_p': big.get('sign_test_p'),
                     'tier1_5m3pct_events': (ev.get('tier1_events') or {}).get('s5m_3pct'),
                     'micro_observed': (ev.get('tier1_events') or {}).get('micro_observed')},
        'verdict': 'FAIL_표본부족',
        'note': '방향성(대형 체결·매수우위·매도호가 우위)은 관측되나 매칭쌍 8개뿐이라 확정 불가. 70.6분 창의 구조적 한계.'}
    imb_s1 = (ic.get('dedup') or {}).get('imb') or {}
    dm60 = (ic.get('dedup') or {}).get('d_mid_60') or {}
    crit['P2_수급특징_단기예측력'] = {
        'criteria': '군집 부트스트랩 95% CI가 0을 배제',
        'measured': {'s1_imb_ic': imb_s1.get('ic'), 's1_imb_ci': imb_s1.get('ic_ci'), 's1_n': imb_s1.get('n'),
                     's1_d_mid_60_ic': dm60.get('ic'), 's1_d_mid_60_ci': dm60.get('ic_ci'),
                     'ladder_imb5_ic': ((ld.get('ic') or {}).get('imb5') or {}).get('ic'),
                     'ladder_imb5_ci': ((ld.get('ic') or {}).get('imb5') or {}).get('ic_ci_minute_cluster'),
                     'ladder_imb5_t': (((ld.get('imb5_ols') or {}).get('t') or {}).get('imb5')),
                     'ladder_imb_full_ic': ((ld.get('ic') or {}).get('imb_full') or {}).get('ic')},
        'verdict': 'PARTIAL_PASS_경제성_미달',
        'note': '30단 사다리 횡단면에서 최우선 5단 불균형만 유의(t=4.26, CI>0). 그러나 60초 기대 이득 0.02~0.03%p로 왕복비용의 약 1/17 수준. 기존 요약 호가(전체깊이)에서는 신호 소멸(IC≈0).'}
    crit['P2_매도벽_소진_재충전'] = {
        'criteria': '취소비율 또는 순 호가이탈이 다음 1분 수익과 유의한 관계',
        'measured': {'ask_cancel_share': ((ld.get('wall') or {}).get('aggregate') or {}).get('ask', {}).get('cancel_share'),
                     'cancel_ic': ((ld.get('wall') or {}).get('ask_cancel_share_vs_fwd1') or {}).get('ic'),
                     'pull_ic': ((ld.get('wall') or {}).get('ask_net_pull_over_traded_vs_fwd1') or {}).get('ic'),
                     'intervals': (ld.get('wall') or {}).get('intervals')},
        'verdict': 'FAIL',
        'note': '최우선호가 불변 구간에서 호가 감소의 98%가 취소(체결 대비 약 50배). 취소비율과 다음 1분 수익 IC -0.03 — 방향 신호 없음.'}
    var = (p3.get('variants') or {})
    m180 = var.get('M180') or {}
    l50 = var.get('L50_180') or {}
    crit['P3_비용후_순수익_양수'] = {
        'criteria': '어느 진입 변형이든 순수익 95% CI 하한 > 0',
        'measured': {'M180_mean': m180.get('net_mean_pct'), 'M180_ci': m180.get('net_ci'),
                     'L50_180_mean': l50.get('net_mean_pct'), 'L50_180_ci': l50.get('net_ci'),
                     'L50_fill_rate': l50.get('fill_rate'),
                     'best_variant': max(((k, x.get('net_mean_pct') or -9) for k, x in var.items()), key=lambda t: t[1])[0],
                     'cost_rt_estimate_pct': (p3.get('cost_decomp') or {}).get('fee_rt_pct')},
        'verdict': 'FAIL',
        'note': '시장가 3분 -0.495%(CI [-0.600,-0.387]), 지정가 0.5% -0.225%(충족률 14%). 라이브 사다리에서도 -0.53~-0.37%.'}
    mp = ((md.get('models') or {}).get('market_180s') or {})
    crit['P3_탐지와_수익의_분리'] = {
        'criteria': '탐지 AUC와 순수익 양수 AUC를 같은 행·같은 분할에서 각각 보고',
        'measured': {'detect_auc_test': (mp.get('detect') or {}).get('auc_test'),
                     'net_auc_test': (mp.get('net_positive') or {}).get('auc_test'),
                     'selected_net_mean_pct': mp.get('selected_net_mean_pct'),
                     'unselected_net_mean_pct': mp.get('unselected_net_mean_pct'),
                     'label_overlap_test': mp.get('label_overlap_test')},
        'verdict': 'PASS_분리측정_완료(둘 다 양수 실현 실패)',
        'note': ('학습 %s행/시험 %s행(15분 embargo). 시험 급등 %s건뿐이라 탐지 AUC %.3f은 신뢰 불가. '
                 '순수익 양수 AUC %.3f — 상위 20%% 선택도 %.3f%%(미선택 %.3f%%)로 손실만 줄인다.') % (
            (mp.get('net_positive') or {}).get('n_train'), (mp.get('net_positive') or {}).get('n_test'),
            (mp.get('detect') or {}).get('n_pos_test'), ((mp.get('detect') or {}).get('auc_test') or 0),
            ((mp.get('net_positive') or {}).get('auc_test') or 0), (mp.get('selected_net_mean_pct') or 0),
            (mp.get('unselected_net_mean_pct') or 0))}
    # 신호 대비 비용(라이브 사다리)
    hz = {h['horizon']: h for h in (ld.get('horizon_compare') or [])}
    crit['P3_신호대비_비용'] = {
        'criteria': '신호(상위-하위 3분위 평균 차) > 왕복비용',
        'measured': {'h60': hz.get('fwd1'), 'h180': hz.get('fwd3'),
                     'spread_buckets': ld.get('spread_buckets')},
        'verdict': 'FAIL',
        'note': '스프레드가 가장 좁은 구간(≈6.5bps)에서도 신호 0.034%p < 비용 0.165%. 전 구간 음수.'}
    v['criteria'] = crit
    v['promotion'] = {'promoted': 0, 'auto_active': False,
                      'basis': 'CI 하한>0 충족 변형·모델 없음. 표본 부족(P2 사건 2건 관측)으로 승격 기준 자체에 미달.'}
    v['boundary'] = {'live_collectors': '무수정', 'budget': '무변경', 'orders': 0, 'auto_trade': False,
                     'writes_to': 'research/.p55_followup_b/ · reports/ · evaluation_summaries/ · test_results/',
                     'new_code': ['research/p55_followup_track_b.py', 'research/verify_p55_followup_track_b.py',
                                  'research/.p55_followup_b/']}
    save(OUT / 'verdict.json', v)
    print('verdict:', json.dumps({k: c['verdict'] for k, c in crit.items()}, ensure_ascii=False))
    return v




# ══════════════════════════════════════════════════ p54 300종목 호가 복제검정
def stage_p54():
    out = {'task': 'p54_book_cross_section_replication', 'stages': {}}
    allrows = []
    for name in ('stage302', 'stage302b'):
        p = P54 / name / 'orderbook_events.jsonl'
        if not p.exists():
            continue
        by = {}
        for r in rows_of(p):
            by.setdefault(r['c'], []).append(r)
        for c in by:
            by[c].sort(key=lambda r: r['ex'] or r['t'])
        t_all = [r['ex'] or r['t'] for v in by.values() for r in v]
        rows = []
        for c, B in by.items():
            tt = np.array([r['ex'] or r['t'] for r in B], dtype=np.int64)
            g0 = (int(tt.min()) // 20000 + 1) * 20000
            g1 = int(tt.max())
            for g in range(g0, g1, 20000):
                i = int(np.searchsorted(tt, g, 'right')) - 1
                j = int(np.searchsorted(tt, g + 60000, 'right')) - 1
                if i < 0 or g - int(tt[i]) > 20000 or j <= i or int(tt[j]) < g + 45000:
                    continue
                b0, b1 = B[i], B[j]
                if not (b0.get('ba') and b0.get('bb') and b1.get('ba') and b1.get('bb')):
                    continue
                mid0 = (b0['ba'] + b0['bb']) / 2
                mid1 = (b1['ba'] + b1['bb']) / 2
                tas, tbs = float(b0.get('tas') or 0), float(b0.get('tbs') or 0)
                rows.append({'c': c, 't': int(g), 'mid': mid0, 'fwd1': mid1 / mid0 - 1,
                             'imb_qty': (tbs - tas) / (tbs + tas) if (tbs + tas) > 0 else None,
                             'imb_krw': (tbs * b0['bb'] - tas * b0['ba']) / (tbs * b0['bb'] + tas * b0['ba'])
                             if (tbs * b0['bb'] + tas * b0['ba']) > 0 else None,
                             'asl': b0.get('asl'), 'bsl': b0.get('bsl'), 'spr': b0.get('spr')})
        cl_t = _clusters(rows, 't')
        rec = {'codes': len(by), 'rows': len(rows), 'window': [kst(min(t_all)), kst(max(t_all))]}
        for f in ('imb_qty', 'imb_krw', 'spr'):
            x = np.array([r.get(f) if r.get(f) is not None else np.nan for r in rows], float)
            y = np.array([r['fwd1'] for r in rows], float)
            ic, n = spearman(x, y)
            per_min = []
            bym = {}
            for k, r in enumerate(rows):
                bym.setdefault(r['t'], []).append(k)
            for t, idxs in bym.items():
                if len(idxs) < 50:
                    continue
                v, _ = spearman(np.array([rows[k].get(f) if rows[k].get(f) is not None else np.nan for k in idxs]), np.array([rows[k]['fwd1'] for k in idxs]))
                if math.isfinite(v):
                    per_min.append(v)
            rec[f] = {'n': n, 'ic': ic, 'ic_ci': cluster_boot_ci(lambda idx: spearman(x[idx], y[idx])[0], cl_t),
                      'fm_mean_ic': float(np.mean(per_min)) if per_min else None, 'fm_minutes': len(per_min)}
        out['stages'][name] = rec
        allrows.extend(rows)
    if allrows:
        x = np.array([r['imb_qty'] if r.get('imb_qty') is not None else np.nan for r in allrows], float)
        y = np.array([r['fwd1'] for r in allrows], float)
        ic, n = spearman(x, y)
        out['pooled'] = {'n': n, 'ic': ic, 'ic_ci': cluster_boot_ci(lambda idx: spearman(x[idx], y[idx])[0], _clusters(allrows, 't'))}
    save(OUT / 'p54.json', out)
    print('p54:', json.dumps(out, ensure_ascii=False, default=_def)[:900])
    return out




# ══════════════════════════════════════════════════ 보고서
def _f(v, d=3, pct=False, sign=False):
    if v is None or (isinstance(v, float) and not math.isfinite(v)):
        return '—'
    s = ('%' + ('+' if sign else '') + '.' + str(d) + 'f') % v
    return s + ('%' if pct else '')


def _ci(c, d=3, pct=False):
    if not c:
        return '—'
    return ('[%s, %s]' % (_f(c[0], d, pct), _f(c[1], d, pct)))


def stage_report():
    ic = load(OUT / 'ic.json') or {}
    ev = load(OUT / 'events.json') or {}
    p3 = load(OUT / 'p3.json') or {}
    md = load(OUT / 'model.json') or {}
    ld = load(OUT / 'ladder.json') or {}
    p54 = load(OUT / 'p54.json') or {}
    V = load(OUT / 'verdict.json') or {}
    rows = load(OUT / 'rows_summary.json') or {}
    ing = load(OUT / 's1_ingest.json') or {}
    now = kst(int(__import__('time').time() * 1000))
    L = []
    A = L.append
    A('# GPT 55차 후속 트랙B — 급등 전 수급 미시구조(P2) · 수익으로 이어지는 진입 조건(P3)')
    A('')
    A('생성 %s · `%s` · 과거·실측 데이터 분석(전진 모의 아님) · **승격 0건 / 자동활성 없음 / 주문 0건**' % (now, TASK_VERSION))
    A('')
    A('코드 `research/p55_followup_track_b.py` · 회귀검증 `research/verify_p55_followup_track_b.py` · 데이터 `research/.p55_followup_b/`')
    A('경계: 운영 수집기·예약작업·예산·D70c·동결모델·`forward_trades`·실거래 코드·운영 원장 **무수정**. `.p55_ws`·`.p54_ws`는 읽기만.')
    A('')
    A('---')
    A('')
    A('## 0. 한 줄 판정')
    A('')
    A('**수급 미시구조에는 실제 신호가 있다 — 그러나 비용의 약 1/17이다.** 300종목 30단 사다리 4,073행에서 최우선 5단 호가불균형은 다음 1분 수익을 유의하게 예측했다(IC +0.057, 95% CI [+0.030, +0.087], 군집 t=4.26, AUC 0.671). '
      '그러나 그 크기는 60초에 0.02~0.03%p로, 같은 종목의 왕복비용(수수료 0.10% + 스프레드 평균 0.42%)의 약 1/17 수준이다. '
      '스프레드가 가장 좁은 구간(≈6.5bps)에서도 신호 0.034%p < 비용 0.165%였다. '
      '시장가·지정가·눌림·조건부 진입 전부 비용 후 음수였고(최선 지정가 -0.5% -0.225%, 충족률 14%), 95% CI 하한이 0을 넘는 변형은 없었다.')
    A('')
    A('**급등 전 수급 차이는 이 데이터로 확정할 수 없다.** 70.6분 창에서 tier1 1분봉 5분 +3% 사건은 5건, 그중 미시(호가·체결) 관측은 2건뿐이었다. '
      '대신 "상승 상태 vs 동일 시각·유사 유동성/변동성 대조군" 8쌍에서 대형 체결(SMD +2.16, p=0.008)·매수우위(SMD +1.05)·매도호가 우위(SMD -1.00, p=0.008) 방향이 보였지만, 8쌍으로는 결론이 아니다.')
    A('')
    A('**매도벽 소진/재충전은 신호가 아니다.** 최우선호가가 유지되는 226,941개 틱 구간에서 매도호가 감소의 98.1%가 취소였고(체결 대비 약 50배), 취소비율과 다음 1분 수익의 IC는 -0.032(CI [-0.069, +0.003])로 0과 구분되지 않았다.')
    A('')
    A('**수집기 구조 개선 필요**: 기존 2계층 수집기는 호가 30단(15+15) 사다리를 저장하지 않고 요약값(최우선·100만원 VWAP·전체깊이 KRW)만 남긴다. '
      '이번 실측에서 **전체깊이 불균형은 신호가 0**(라이브 IC -0.002, p54 300종목 IC -0.048~-0.006)인 반면 **최우선 5단 불균형만 신호**(IC +0.057)였다. 요약 저장은 신호를 지운다.')
    A('')
    A('---')
    A('')
    A('## 1. 데이터와 검증 환경')
    A('')
    A('| 데이터 | 창(KST) | 종목 | 내용 | 용도 |')
    A('|---|---|---|---|---|')
    A('| `.p55_ws/sessions/s1` | 2026-11-22 09:11:07~10:21:41 (70.6분) | 300 (tier2 순환 104) | tier1 `candle.1m` 7,333봉 / tier2 `trade` %s건·`orderbook` %s건(요약) | P2 사건·상태, P3 진입 |' % (
        f"{ing.get('trade_rows', 0):,}", f"{ing.get('book_rows', 0):,}"))
    A('| `.p54_ws/stage302`·`stage302b` | 08:15~08:26 / 08:23~08:38 | 각 300 | 호가 요약 48,683 + 44,403행 | 호가불균형 복제검정 |')
    A('| `.p55_followup_b/live` (자체 수집) | 2026-11-22 10:33~11:11 (약 38분 벽시계, 실제 수신 24분) | 300 | **30단 중 최우선 5단 사다리** %s행 + 체결 %s행 | 벽 소진/취소, 횡단면 IC, 지정가 체결률 |' % (
        f"{ld.get('book_rows', 0):,}", f"{ld.get('trade_rows', 0):,}"))
    A('')
    A('자체 수집은 업비트 공개 WebSocket(인증·주문 없음)으로 2소켓(orderbook 300 / trade 300)을 5회(280~295초)+예비 35초로 나눠 붙인 것이다. '
      '초당 호가 148~188건·체결 13~18건을 수신했고, 초당 51~76KB를 기록했다. 운영 수집기와 코드·상태·DB·구독을 공유하지 않는다.')
    A('')
    A('| 단계 | 값 |')
    A('|---|---|')
    A('| s1 결정행(30초 격자) | %s행 / 102종목 (trade 60초 내 1건 이상·호가 30초 이내) |' % f"{rows.get('rows', 0):,}")
    A('| s1 15분 전방 라벨 보유 | %s행 (40%% 미만) |' % f"{rows.get('with_fwd900', 0):,}")
    A('| s1 60초 de-dup 횡단면 | %s행 |' % f"{ic.get('n_dedup_60s', 0):,}")
    A('| 라이브 사다리 횡단면(60초) | %s행 / 300종목 |' % f"{ld.get('rows', 0):,}")
    A('| 수수료 가정 | 편도 0.05% · 왕복 0.10% · 주문 1,000,000원 |')
    A('')
    A('---')
    A('')
    A('## 2. P2 — 급등 전 매수·매도 수급')
    A('')
    A('### 2-0. 요구 지표 6종 — 어디서 어떻게 쟀고 무엇이 나왔나')
    A('')
    _d = ic.get('dedup') or {}
    _l = ld.get('ic') or {}
    A('| ①~⑥ | 측정 정의 | 데이터 | 결과 |')
    A('|---|---|---|---|')
    A('| ① 적극 매수/매도 체결비율 | `ab=BID` 체결대금 ÷ (BID+ASK) − 0.5, 30·60·180·300초 | s1 %s행 / 라이브 %s행 | s1 ofi_60 IC %s %s · 라이브 ofi_60 IC %s %s (AUC %s) |' % (
        _d.get('ofi_60', {}).get('n'), (_l.get('ofi_60') or {}).get('n'),
        _f(_d.get('ofi_60', {}).get('ic'), 3, sign=True), _ci(_d.get('ofi_60', {}).get('ic_ci')),
        _f((_l.get('ofi_60') or {}).get('ic'), 3, sign=True), _ci((_l.get('ofi_60') or {}).get('ic_ci_minute_cluster')),
        _f((_l.get('ofi_60') or {}).get('auc_up03_60s'), 3)))
    A('| ② 30초·1분·3분 CVD | (매수−매도 체결대금) ÷ 호가 총깊이 | s1 %s행 | IC %s / %s / %s — 전부 0 포함 |' % (
        _d.get('cvd_n_180', {}).get('n'), _f(_d.get('cvd_n_60', {}).get('ic'), 3, sign=True),
        _f(_d.get('cvd_n_180', {}).get('ic'), 3, sign=True), _f(_d.get('cvd_n_300', {}).get('ic'), 3, sign=True)))
    A('| ③ 매수·매도 호가잔량 불균형 | (bid−ask)깊이 비율 — 전체 15단 / 최우선 5단 | s1·라이브·p54 | 전체깊이: s1 %s %s, 라이브 %s, p54 -0.048/-0.006 · **5단: %s %s (유의)** |' % (
        _f(_d.get('imb', {}).get('ic'), 3, sign=True), _ci(_d.get('imb', {}).get('ic_ci')),
        _f((_l.get('imb_full') or {}).get('ic'), 3, sign=True),
        _f((_l.get('imb5') or {}).get('ic'), 3, sign=True), _ci((_l.get('imb5') or {}).get('ic_ci_minute_cluster'))))
    A('| ④ 매도벽 소진과 재충전 | 최우선호가 불변 구간 레벨별 잔량 감소 − 체결 | 라이브 %s구간 | 소진 %s원 vs 취소 %s원(취소 %.1f%%) · 재충전 %s원 |' % (
        f"{(ld.get('wall') or {}).get('intervals'):,}",
        f"{((ld.get('wall') or {}).get('aggregate') or {}).get('ask', {}).get('consumed_krw', 0):,.0f}",
        f"{((ld.get('wall') or {}).get('aggregate') or {}).get('ask', {}).get('cancelled_krw', 0):,.0f}",
        (((ld.get('wall') or {}).get('aggregate') or {}).get('ask', {}).get('cancel_share') or 0) * 100,
        f"{((ld.get('wall') or {}).get('aggregate') or {}).get('ask', {}).get('refilled_krw', 0):,.0f}"))
    A('| ⑤ 호가 취소·이동 vs 실제 체결 | 같은 가격 레벨만 비교(롤오프 배제) + 5단 깊이 변화 − 체결대금 | 라이브 | 취소가 체결의 약 %.0f배 · 취소비율→다음1분 IC %s |' % (
        ((((ld.get('wall') or {}).get('aggregate') or {}).get('ask', {}).get('cancelled_krw', 1)) /
         max(1.0, (((ld.get('wall') or {}).get('aggregate') or {}).get('ask', {}).get('consumed_krw', 1)))),
        _f(((ld.get('wall') or {}).get('ask_cancel_share_vs_fwd1') or {}).get('ic'), 3, sign=True)))
    A('| ⑥ 5·15·30·60분 변화 | 중간가 변화(전방) 및 과거 변화 | s1 | 유효행 5분 500 · 15분 320 · 30분 206 · **60분 19(측정 불가)** · 5분 변화→15분 수익 IC %s |' % (
        _f(_d.get('d_mid_300', {}).get('ic'), 3, sign=True)))
    A('')
    A('### 2-1. 먼저, 관측 가능성')
    A('')
    te = ev.get('tier1_events') or {}
    A('- tier1 1분봉(300종목) 기준 **5분 +3%% 사건 %s건**, 그중 사건 전 5분에 호가 관측 5건 이상인 것은 **%s건**. 15분 +5%% %s건, 30분 +5%% %s건.' % (
        te.get('s5m_3pct'), te.get('micro_observed'), te.get('s15m_5pct'), te.get('s30m_5pct')))
    A('- 60분 가격 변화는 이 창에서 **측정 불가**: `d_mid_3600` 유효행 19개(60초 de-dup 후 1개). 30분 변화는 206행, 15분 320행, 5분 500행, 1분 998행.')
    A('- 급등 사건 목록(사건 시각 = 1분봉 마감):')
    for e in (te.get('list') or []):
        A('  - %s %s · 5분 %+.2f%% · 직전 5분 호가 %s건' % (e['c'], e['bar_kst'][11:19], e['ret'] * 100, e.get('book_n_prev5m')))
    A('')
    A('**정직한 한계(표본 부족)**: tier2는 "규칙점수 상위 15종목"만 순환 감시하므로, 시장 전체 급등 중 미시구조를 볼 수 있는 비율은 40%(2/5)였다. 이 표본으로 "급등 전 수급 차이"를 통계적으로 확정하는 것은 불가능하다. 아래 2-2~2-4는 확정이 아니라 방향과 크기의 실측이다.')
    A('')
    A('### 2-2. 사건 전후 실측 궤적(1백만원 기준)')
    A('')
    A('| 종목 | 사건 | −5분 OFI | −1분 OFI | −1분 호가불균형 | −1분 매도호가깊이(원) | 사건 후 +5분 중간가 |')
    A('|---|---|---|---|---|---|---|')
    for c in (ev.get('cases') or []):
        m3 = c.get('m300') or {}
        m1 = c.get('m060') or {}
        A('| %s | %s | %s | %s | %s | %s | %s |' % (
            c['market'], c['event_kst'][11:19],
            _f(m3.get('ofi_60'), 2, sign=True), _f(m1.get('ofi_60'), 2, sign=True),
            _f(m1.get('imb'), 2, sign=True), f"{m1.get('ask_depth_krw'):,.0f}" if m1.get('ask_depth_krw') else '—',
            _f(c.get('mid_first_last_pct'), 2, pct=True, sign=True)))
    A('')
    A('IRYS는 −5분 +0.42 → −3분 -0.56 → −1분 +0.89로 매수 우위가 다시 강해진 뒤 5분 +3.9%가 나왔다(사건 후 +5분 중간가 +4.5%). '
      'DRV는 사건 전 수급이 관측되지 않았고 사건 후 5분에 -0.64%로 되돌렸다. **사건 전 1분 OFI의 부호는 두 사례에서 서로 반대**였다.')
    A('')
    A('### 2-3. 상승 상태 vs 매칭 대조군 (동일 시각·유사 유동성·변동성)')
    A('')
    sc = ev.get('state_control') or {}
    A('%s개 상승 상태(5분 +1%% 이상)에 대해, 같은 30초 시각·비상승·유동성/변동성 3분위 셀에서 1:1 최근접 대조군을 붙였다(최종 %s쌍).' % (
        sc.get('n_rising_states'), sc.get('n_pairs')))
    A('')
    A('| 특징 | 상승 중앙값 | 대조군 중앙값 | 평균차 | SMD | 부호검정 p |')
    A('|---|---|---|---|---|---|')
    for f in ('ofi_60', 'ofi_180', 'cvd_n_180', 'imb', 'ask_deplete_180', 'churn_per_trade_60', 'avg_trade_krw_60', 'imb_ask_slip'):
        r = (sc.get('features') or {}).get(f) or {}
        if not r.get('n'):
            continue
        A('| %s | %s | %s | %s | %s | %s |' % (f, _f(r.get('rise_median'), 3), _f(r.get('ctl_median'), 3),
                                              _f(r.get('paired_mean_diff'), 3, sign=True), _f(r.get('smd'), 2, sign=True),
                                              _f(r.get('sign_test_p'), 3)))
    A('')
    A('방향은 이론과 맞는다: 상승 상태는 **체결 단위가 3배 크고**(47.8만 vs 15.5만원), 누적 매수우위가 크고(OFI 180 +0.47 vs -0.45), '
      '**매도호가가 상대적으로 두껍고**(imb -0.09 vs +0.04), 호가 회전이 낮다(체결당 호가 3.9 vs 37.8). 그런데 표본이 8쌍이라 p값은 참고용이다.')
    A('')
    A('### 2-4. 횡단면 예측력 — s1 70분 (851행, 종목 군집 부트스트랩)')
    A('')
    A('| 특징 | n | IC(15분 종료수익) | 95% CI | AUC(15분 +3% 도달) |')
    A('|---|---|---|---|---|')
    d = ic.get('dedup') or {}
    for f in ('ofi_60', 'ofi_180', 'cvd_n_180', 'imb', 'ask_deplete_180', 'churn_per_trade_60',
              'avg_trade_krw_60', 'd_mid_60', 'd_mid_300', 'd_mid_900'):
        r = d.get(f) or {}
        if not r.get('n'):
            continue
        A('| %s | %s | %s | %s | %s |' % (f, r['n'], _f(r.get('ic'), 3, sign=True), _ci(r.get('ic_ci')),
                                          _f(r.get('auc'), 3)))
    A('')
    A('**유의한 것은 수급이 아니라 가격 이력의 되돌림**이었다: 1분 상승 후 15분 수익 IC -0.139(CI [-0.280, -0.048]), 5분 상승 후 -0.206(CI [-0.555, -0.027]). '
      '즉 이 창에서는 급등 추격이 평균적으로 되돌려졌다. 수급 특징(OFI·CVD·불균형)의 CI는 모두 0을 포함했다.')
    A('')
    A('### 2-5. 300종목 30단 사다리 횡단면 — 라이브 24분 (4,073행)')
    A('')
    A('| 특징 | n | IC(60초) | 95% CI(분 군집) | Fama–MacBeth 평균 IC | AUC(60초 +0.3%) |')
    A('|---|---|---|---|---|---|')
    for f in ('imb5', 'imb_full', 'ofi_60', 'spr'):
        r = (ld.get('ic') or {}).get(f) or {}
        if not r.get('n'):
            continue
        A('| %s | %s | %s | %s | %s | %s |' % (f, r['n'], _f(r.get('ic'), 3, sign=True),
                                              _ci(r.get('ic_ci_minute_cluster')), _f(r.get('fm_mean_ic'), 3, sign=True),
                                              _f(r.get('auc_up03_60s'), 3)))
    A('')
    ols = ld.get('imb5_ols') or {}
    A('다변량(스프레드·가격수준·유동성 통제, 분 군집 표준오차): imb5 계수 **%s%%p**, t=**%s** (n=%s, 군집 %s).' % (
        _f((ols.get('beta') or {}).get('imb5'), 3, sign=True), _f((ols.get('t') or {}).get('imb5'), 2),
        ols.get('n'), ols.get('clusters')))
    A('')
    A('| imb5 5분위 | 불균형 평균 | 다음 1분 수익 | 평균 스프레드 | 비용 차감 후 |')
    A('|---|---|---|---|---|')
    for q in (ld.get('imb5_quintile') or []):
        A('| Q%s | %s | %s%% | %s%% | %s%% |' % (q['q'], _f(q['imb5_mean'], 2, sign=True), _f(q['fwd1_mean_pct'], 3, sign=True),
                                                _f(q['spread_mean_pct'], 3), _f(q['net_after_cost_pct'], 3, sign=True)))
    A('')
    A('→ 불균형이 큰 쪽(Q5)이 작은 쪽(Q1)보다 1분 수익이 **%s%%p** 높다. 그런데 스프레드만 0.42~0.49%%라 비용 차감 후에는 -0.53~-0.57%%다.' % _f(ld.get('imb5_q5_minus_q1_pct'), 3, sign=True))
    A('')
    A('**핵심**: 최우선 5단 불균형(imb5)은 유의하고, 15단 전체깊이 불균형(imb_full)은 IC %s(CI %s)로 0이다. p54 300종목 복제에서도 전체깊이 불균형은 **부호가 반대**로 나왔다(아래).' % (
        _f(((ld.get('ic') or {}).get('imb_full') or {}).get('ic'), 3, sign=True),
        _ci(((ld.get('ic') or {}).get('imb_full') or {}).get('ic_ci_minute_cluster'))))
    A('')
    A('### 2-6. 매도벽 소진과 재충전')
    A('')
    w = ld.get('wall') or {}
    ag = w.get('aggregate') or {}
    A('최우선호가가 그대로인 %s개 틱 구간(중앙 간격 %sms)만 골라, 같은 가격 레벨의 잔량 감소를 "체결로 설명되는 소진"과 "취소"로 나눴다.' % (
        f"{w.get('intervals', 0):,}", _f(w.get('median_dt_ms'), 0)))
    A('')
    A('| 방향 | 체결로 소진(원) | 취소(원) | 취소비율 | 재충전(원) |')
    A('|---|---|---|---|---|')
    for side, nm in (('ask', '매도호가'), ('bid', '매수호가')):
        a = ag.get(side) or {}
        A('| %s | %s | %s | %s%% | %s |' % (nm, f"{a.get('consumed_krw', 0):,.0f}", f"{a.get('cancelled_krw', 0):,.0f}",
                                            _f((a.get('cancel_share') or 0) * 100, 1), f"{a.get('refilled_krw', 0):,.0f}"))
    A('')
    A('- 호가 감소의 **98%가 취소**이고 취소 총액이 체결의 약 **50배**다. 즉 호가창은 "벽이 서서 소진되는" 구조가 아니라 초당 다시 깔리는 회전 구조다.')
    A('- 취소비율 → 다음 1분 수익 IC %s(CI %s)로 신호 없음.' % (
        _f(((w.get('ask_cancel_share_vs_fwd1') or {}).get('ic')), 3, sign=True),
        _ci((w.get('ask_cancel_share_vs_fwd1') or {}).get('ic_ci'))))
    A('- 반면 "체결로 설명되지 않는 매도호가 순 이탈/체결"은 IC %s(CI %s, n=%s)로 유의했다 — 매도 유동성이 빠지면 다음 1분이 올라간다. 다만 같은 구간의 동시적 흐름이라 예측력이라기보다 **유동성 공백의 대리변수**로 보는 게 맞다.' % (
        _f(((w.get('ask_net_pull_over_traded_vs_fwd1') or {}).get('ic')), 3, sign=True),
        _ci((w.get('ask_net_pull_over_traded_vs_fwd1') or {}).get('ic_ci')),
        ((w.get('ask_net_pull_over_traded_vs_fwd1') or {}).get('n'))))
    A('')
    A('### 2-7. p54 300종목 호가 복제검정(08:15~08:38)')
    A('')
    A('| 단계 | 행 | imb_qty IC | 95% CI | FM 평균 IC |')
    A('|---|---|---|---|---|')
    for nm, rec in (p54.get('stages') or {}).items():
        r = rec.get('imb_qty') or {}
        A('| %s | %s | %s | %s | %s |' % (nm, r.get('n'), _f(r.get('ic'), 3, sign=True), _ci(r.get('ic_ci')), _f(r.get('fm_mean_ic'), 3, sign=True)))
    A('')
    A('전체깊이 불균형은 08시대 300종목에서 **부호가 음**(-0.048, -0.006)이었다. 라이브 24분의 imb5(+0.057)와 부호가 다르고, 크기도 미미하다. → **불균형 신호는 "최우선 5단"에서만, 그것도 시간에 따라 불안정**하다.')
    A('')
    A('---')
    A('')
    A('## 3. P3 — 수익으로 이어지는 진입 조건')
    A('')
    A('### 3-1. 진입 변형별 실측 순수익 (s1, 851행, 종목 군집 95% CI)')
    A('')
    A('| 변형 | 시도 | 체결 | 체결률 | 평균 gross | 수수료 후 net | 95% CI | 승률 |')
    A('|---|---|---|---|---|---|---|---|')
    for k, v in (p3.get('variants') or {}).items():
        A('| %s | %s | %s | %s%% | %s%% | **%s%%** | %s | %s%% |' % (
            k, v['n_tried'], v['n_filled'], _f(v['fill_rate'] * 100, 1), _f(v.get('gross_mean_pct'), 3, sign=True),
            _f(v.get('net_mean_pct'), 3, sign=True), _ci(v.get('net_ci')), _f((v.get('win_rate') or 0) * 100, 1)))
    A('')
    A('M=시장가(1백만원 ask VWAP 진입 → bid VWAP 청산), L=지정가(최우수 매수호가 대비 off% 아래, 120초 내 체결). '
      '시장가 3분이 -0.495%, 10분이 -0.253%로 보유를 늘리면 손실이 줄지만 CI가 0을 포함한다. 지정가는 깊이 들어갈수록 손실이 줄지만 체결률이 14%→4%로 떨어진다.')
    A('')
    A('### 3-2. 비용 분해(시장가 3분, n=443)')
    A('')
    cd = p3.get('cost_decomp') or {}
    A('| 항목 | 값 |')
    A('|---|---|')
    A('| 왕복 수수료 | 0.100% |')
    A('| 스프레드 중앙값 | %s bps |' % _f(cd.get('spread_bps_median'), 1))
    A('| 진입 슬리피지(1백만원 ask VWAP − 최우수) | %s bps |' % _f(cd.get('entry_ask_slip_bps_mean'), 1))
    A('| 청산 슬리피지 | %s bps |' % _f(cd.get('exit_bid_slip_bps_mean'), 1))
    A('| 평균 gross | %s%% |' % _f(cd.get('gross_mean_pct'), 3, sign=True))
    A('| 평균 net | %s%% |' % _f(cd.get('net_after_fee_mean_pct'), 3, sign=True))
    A('')
    A('### 3-3. 조건부 진입 — "체결 매수압력·호가 소진·저비용"을 조합해도')
    A('')
    A('| 조건 | 지정가 -0.5% 체결 n | 평균 net | 승률 | gross |')
    A('|---|---|---|---|---|')
    for k, v in ((p3.get('conditional') or {}).get('L50_180') or {}).items():
        A('| %s | %s | %s%% | %s%% | %s%% |' % (k, v.get('n'), _f(v.get('net_mean_pct'), 3, sign=True),
                                               _f((v.get('win_rate') or 0) * 100, 1), _f(v.get('gross_mean_pct'), 3, sign=True)))
    A('')
    A('시장가(3분) 기준으로도 C1 -0.707%, C2 -0.751%, C3 -0.479%, C4 -0.523%, C5 -0.587%, 전체 -0.495% — **어떤 조합도 양수로 돌아서지 않았다**.')
    A('')
    A('### 3-4. 특징 5분위별 순수익(시장가 3분)')
    A('')
    A('| 특징 | Q1 | Q3 | Q5 | Q5−Q1 |')
    A('|---|---|---|---|---|')
    for f, q in (p3.get('quintile_net') or {}).items():
        A('| %s | %s%% | %s%% | %s%% | %s%% |' % (f, _f(q['q1'], 3, sign=True), _f(q['q3'], 3, sign=True),
                                                 _f(q['q5'], 3, sign=True), _f(q['q5_minus_q1'], 3, sign=True)))
    A('')
    A('**스프레드가 낮은 쪽(Q1)이 순수익 -0.334%로 가장 덜 나쁘고, 높은 쪽(Q5)은 -0.708%** — 비용이 지배한다는 뜻이다. 나머지 특징은 단조성도 없다.')
    A('')
    A('### 3-5. 학습/검증 분리 — "급등 탐지"와 "기대순수익"은 다른 문제다')
    A('')
    m1 = (md.get('models') or {}).get('market_180s') or {}
    m2 = (md.get('models') or {}).get('limit50_180s') or {}
    A('분할은 시간순 65/35에 **15분 embargo**(학습 마지막 행의 전방 창이 시험 시작과 겹치지 않게 절단)를 적용했다.')
    A('')
    A('| 대상 | 행(학습/시험) | 라벨 | 학습 AUC | 시험 AUC | 시험 양성률 |')
    A('|---|---|---|---|---|---|')
    A('| 시장가 3분 | %s/%s | 15분 +3%% 도달 | %s | %s | %s%% |' % (
        (m1.get('detect') or {}).get('n_train'), (m1.get('detect') or {}).get('n_test'),
        _f((m1.get('detect') or {}).get('auc_train'), 3), _f((m1.get('detect') or {}).get('auc_test'), 3),
        _f((m1.get('detect_base_test') or 0) * 100, 1)))
    A('| 시장가 3분 | %s/%s | 순수익>0 | %s | %s | %s%% |' % (
        (m1.get('net_positive') or {}).get('n_train'), (m1.get('net_positive') or {}).get('n_test'),
        _f((m1.get('net_positive') or {}).get('auc_train'), 3), _f((m1.get('net_positive') or {}).get('auc_test'), 3),
        _f((m1.get('net_positive_base_test') or 0) * 100, 1)))
    if m2.get('note'):
        A('| 지정가 -0.5%% | — | 순수익>0 | — | — | %s |' % m2['note'])
    else:
        A('| 지정가 -0.5%% | %s/%s | 순수익>0 | %s | %s | %s%% |' % (
            (m2.get('net_positive') or {}).get('n_train'), (m2.get('net_positive') or {}).get('n_test'),
            _f((m2.get('net_positive') or {}).get('auc_train'), 3), _f((m2.get('net_positive') or {}).get('auc_test'), 3),
            _f((m2.get('net_positive_base_test') or 0) * 100, 1)))
    A('')
    A('- 탐지 모델은 학습 AUC %s → 시험 **%s**로 무너졌고, 시험 구간 급등이 3건뿐이라 이 값 자체도 신뢰할 수 없다.' % (
        _f((m1.get('detect') or {}).get('auc_train'), 3), _f((m1.get('detect') or {}).get('auc_test'), 3)))
    A('- 순수익 양수 모델은 시험 AUC %s. 모델 상위 20%% 선택 구간의 실제 평균 순수익은 **%s%%**(미선택 %s%%) — 선택이 손실을 줄이긴 하지만 양수로 못 넘는다.' % (
        _f((m1.get('net_positive') or {}).get('auc_test'), 3), _f(m1.get('selected_net_mean_pct'), 3, sign=True),
        _f(m1.get('unselected_net_mean_pct'), 3, sign=True)))
    ov = m1.get('label_overlap_test') or {}
    A('- 같은 행에서 "급등 도달"과 "순수익 양수"가 겹친 경우는 %s건(급등만 %s, 수익만 %s, 둘 다 아님 %s) — **급등 탐지 성능은 매매 성과와 거의 겹치지 않는다**.' % (
        ov.get('both'), ov.get('detect_only'), ov.get('net_only'), ov.get('neither')))
    A('')
    A('### 3-6. 라이브 30단 사다리에서의 지정가 체결·순수익 (6,180 시도)')
    A('')
    A('| 지정가(최우수 매수호가 대비) | 체결률 | 순수익 평균 | 중앙값 | 승률 |')
    A('|---|---|---|---|---|')
    for k, v in (ld.get('limit_fill') or {}).items():
        A('| -%s%% | %s%% | **%s%%** | %s%% | %s%% |' % (k, _f(v['fill_rate'] * 100, 1), _f(v['net_mean_pct'], 3, sign=True),
                                                     _f(v['net_median_pct'], 3, sign=True), _f((v['win_rate'] or 0) * 100, 1)))
    A('')
    A('### 3-7. 신호 vs 비용 — 왜 안 되는가')
    A('')
    A('| 지평 | 신호(상위−하위 3분위) | 비용(수수료+스프레드) | 차감 후 |')
    A('|---|---|---|---|')
    for h in (ld.get('horizon_compare') or []):
        A('| %s | %s%%p | %s%% | %s%% |' % ('60초' if h['horizon'] == 'fwd1' else '180초',
                                          _f(h['signal_top_minus_bot_pct'], 3, sign=True),
                                          _f(h['cost_rt_pct_mean_spread'], 3), _f(h['net_after_cost_pct'], 3, sign=True)))
    A('')
    A('| 스프레드 구간 | n | 평균 스프레드 | 신호 | 비용 | 차감 후 |')
    A('|---|---|---|---|---|---|')
    for b in (ld.get('spread_buckets') or []):
        A('| %s | %s | %s%% | %s%%p | %s%% | %s%% |' % (b['bucket'], b['n'], _f(b['spread_mean_pct'], 3),
                                                     _f(b['signal_spread_pct'], 3, sign=True), _f(b['cost_rt_pct'], 3),
                                                     _f(b['net_after_cost_pct'], 3, sign=True)))
    A('')
    A('스프레드가 가장 좁은 구간(평균 6.5bps)에서도 신호 0.034%p < 비용 0.165%다. **비용 우위 시장에서조차 신호가 비용의 1/5**이라는 것이 이 연구의 핵심 수치다.')
    A('')
    A('---')
    A('')
    A('## 4. 판정')
    A('')
    A('| 기준 | 판정 | 근거 |')
    A('|---|---|---|')
    names = {'P2_급등전_수급_구분': 'P2-1 급등 전 수급 구분(대조군)',
             'P2_수급특징_단기예측력': 'P2-2 수급 특징의 단기 예측력',
             'P2_매도벽_소진_재충전': 'P2-3 매도벽 소진·재충전',
             'P3_비용후_순수익_양수': 'P3-1 비용 후 순수익 양수',
             'P3_탐지와_수익의_분리': 'P3-2 탐지와 수익의 분리 측정',
             'P3_신호대비_비용': 'P3-3 신호 > 비용'}
    for k, c in (V.get('criteria') or {}).items():
        A('| %s | **%s** | %s |' % (names.get(k, k), c['verdict'], c['note']))
    A('')
    A('**승격 0건 / 자동활성 없음.** 승격 기준(CI 하한>0)을 넘는 진입 변형·모델이 없고, P2는 애초에 사건 표본(2건)이 기준에 미달한다. '
      '즉 이번 결과의 "P2 부분 통과"는 표본 부족을 전제로 한 것이며, 매매 승격과는 무관하다.')
    A('')
    A('---')
    A('')
    A('## 5. 수집기·다음 단계 권고')
    A('')
    A('1. **호가 저장을 요약에서 사다리로 바꿔야 한다**(최우선 5단이면 충분). 근거: imb5 IC +0.057 vs imb_full IC -0.002, p54 전체깊이 -0.048. 현재 요약 저장은 신호를 지운다. '
      '운영 수집기 변경은 이 과제 범위 밖이므로 **별도 승인 후** 진행할 사항으로 남긴다(현재 무수정).')
    A('2. **관측 기간**: 급등 전 수급을 검정하려면 최소 5일 이상 300종목 사다리 상시 수집이 필요하다(오늘 70분 창에서 미시 관측 사건 2건). '
      '이번 24.7분 수신분이 JSON 103MB(호가 100.3MB+체결 2.6MB)로 **일 약 5.9GB**(비압축 JSON 기준, gzip 시 1/5)이므로 보존정책(72h)과 함께 설계해야 한다.')
    A('3. **비용 우위가 먼저**: 스프레드 중앙 29bps·평균 42bps인 KRW 전 종목에서 수수료까지 0.52%를 넘는 왕복비용을 이기는 1분 신호는 관측되지 않았다. '
      '진입 후보를 스프레드 ≤10bps 구간으로 좁히고(신호 0.034%p/비용 0.165%), 보유 지평을 늘리거나(3분 신호 0.033%p) 체결 방식을 바꾸는 실험이 다음 순서다.')
    A('4. **탐지와 매매를 분리 유지**: 55차 트랙B(매매목표)와 이번 결과 모두 "급등 탐지 성능 ≠ 순수익"을 보였다(겹침 3/16). 탐지 지표를 매매 승격 근거로 쓰지 말 것.')
    A('')
    A('---')
    A('')
    A('## 6. 재현·검증')
    A('')
    A('- 회귀검증: `research/verify_p55_followup_track_b.py` → `research/test_results/verify_p55_followup_track_b_20261122.json`')
    A('- 산출물: `research/.p55_followup_b/{rows.jsonl, ic.json, events.json, p3.json, model.json, ladder.json, p54.json, verdict.json, s1.npz}`')
    A('- 원시: `research/.p55_followup_b/live/{book,trade}_20261122_11.jsonl` + `meta_L*.json` (자체 수집분)')
    A('- 입력 무변경: `.p55_ws`·`.p54_ws` 해시 시작=종료, 운영 수집기 16파일 sha256 시작=종료(회귀검증 항목)')
    A('')
    RP = '\n'.join(L) + '\n'
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(RP, encoding='utf-8')
    print('report:', REPORT_PATH, len(L), 'lines')
    return RP




# ══════════════════════════════════════════════════ 평가요약 · 텔레그램
def stage_summary():
    V = load(OUT / 'verdict.json') or {}
    ic = load(OUT / 'ic.json') or {}
    p3 = load(OUT / 'p3.json') or {}
    ld = load(OUT / 'ladder.json') or {}
    p54 = load(OUT / 'p54.json') or {}
    md = load(OUT / 'model.json') or {}
    ev = load(OUT / 'events.json') or {}
    rows = load(OUT / 'rows_summary.json') or {}
    m1 = (md.get('models') or {}).get('market_180s') or {}
    out = {
        'task': 'gpt_55th_followup_track_b', 'version': TASK_VERSION,
        'generated_kst': kst(int(__import__('time').time() * 1000)),
        'scope': ['P2 수급 미시구조(대조군 포함)', 'P3 수익으로 이어지는 진입 조건', '회귀검증·보고서·텔레그램'],
        'verdict': {k: c['verdict'] for k, c in (V.get('criteria') or {}).items()},
        'promotion': V.get('promotion'),
        'headline': {
            'ladder_imb5_ic': (((ld.get('ic') or {}).get('imb5') or {}).get('ic')),
            'ladder_imb5_ci': (((ld.get('ic') or {}).get('imb5') or {}).get('ic_ci_minute_cluster')),
            'ladder_imb5_t': (((ld.get('imb5_ols') or {}).get('t') or {}).get('imb5')),
            'ladder_imb5_auc': (((ld.get('ic') or {}).get('imb5') or {}).get('auc_up03_60s')),
            'imb5_q5_minus_q1_pct': ld.get('imb5_q5_minus_q1_pct'),
            'imb_full_ic_live': (((ld.get('ic') or {}).get('imb_full') or {}).get('ic')),
            'p54_imb_ic': {k: ((v.get('imb_qty') or {}).get('ic')) for k, v in (p54.get('stages') or {}).items()},
            'wall_cancel_share_ask': ((((ld.get('wall') or {}).get('aggregate') or {}).get('ask') or {}).get('cancel_share')),
            'wall_cancel_vs_traded_ratio': ((((ld.get('wall') or {}).get('aggregate') or {}).get('ask') or {}).get('cancelled_krw', 0) /
                                            max(1.0, (((ld.get('wall') or {}).get('aggregate') or {}).get('ask') or {}).get('consumed_krw', 1))),
            'm180_net_pct': ((p3.get('variants') or {}).get('M180') or {}).get('net_mean_pct'),
            'm180_ci': ((p3.get('variants') or {}).get('M180') or {}).get('net_ci'),
            'l50_net_pct': ((p3.get('variants') or {}).get('L50_180') or {}).get('net_mean_pct'),
            'l50_ci': ((p3.get('variants') or {}).get('L50_180') or {}).get('net_ci'),
            'l50_fill_rate': ((p3.get('variants') or {}).get('L50_180') or {}).get('fill_rate'),
            'detect_auc_test': ((m1.get('detect') or {}).get('auc_test')),
            'net_auc_test': ((m1.get('net_positive') or {}).get('auc_test')),
            'selected_net_mean_pct': m1.get('selected_net_mean_pct'),
            'label_overlap_test': m1.get('label_overlap_test'),
            'cost_rt_mean_pct': (((p3.get('cost_decomp') or {}).get('fee_rt_pct') or 0) +
                                  ((p3.get('cost_decomp') or {}).get('spread_bps_median') or 0) / 100),
            'tightest_bucket': min((ld.get('spread_buckets') or [{}]), key=lambda b: b.get('cost_rt_pct', 9e9)),
        },
        'counts': {'s1_rows': rows.get('rows'), 's1_dedup': ic.get('n_dedup_60s'),
                   's1_fwd15': rows.get('with_fwd900'), 'tier1_5m3pct_events': (ev.get('tier1_events') or {}).get('s5m_3pct'),
                   'micro_observed_events': (ev.get('tier1_events') or {}).get('micro_observed'),
                   'matched_pairs': (ev.get('state_control') or {}).get('n_pairs'),
                   'ladder_rows': ld.get('rows'), 'ladder_book_rows': ld.get('book_rows'),
                   'wall_intervals': (ld.get('wall') or {}).get('intervals')},
        'boundary': V.get('boundary'),
        'artifacts': {'report': str(REPORT_PATH), 'summary': str(SUMMARY_PATH), 'test': str(TEST_PATH),
                      'rows': str(OUT / 'rows.jsonl'), 'ic': str(OUT / 'ic.json'), 'events': str(OUT / 'events.json'),
                      'p3': str(OUT / 'p3.json'), 'model': str(OUT / 'model.json'), 'ladder': str(OUT / 'ladder.json'),
                      'p54': str(OUT / 'p54.json'), 'verdict': str(OUT / 'verdict.json'),
                      'live_raw': str(LIVE)},
        'caveats': ['70.6분 창·tier2 순환 감시로 급등 사건 표본 2건 — P2 급등 전 수급은 확정 불가',
                    '라이브 사다리는 24분·벽시계 38분(5회 분할 수집)이며 주말 오전 저변동 구간이다',
                    '지정가 체결은 120초 내 체결 판정·180초 보유로 단순화했다',
                    '학습/검증 분할은 시간순 65/35 + 15분 embargo(지정가 모델은 embargo 후 학습 표본 부족으로 미학습)',
                    '수수료는 편도 0.05% 고정 가정(실제 등급별 차등 가능)'],
    }
    save(SUMMARY_PATH, out)
    print('summary:', SUMMARY_PATH)
    return out


def stage_telegram():
    J = load(SUMMARY_PATH) or {}
    P3 = load(OUT / 'p3.json') or {}
    ING = load(OUT / 's1_ingest.json') or {}
    VAR = P3.get('variants') or {}
    h = J.get('headline') or {}
    c = J.get('counts') or {}
    b = h.get('tightest_bucket') or {}
    T = ['<b>[변경적용 · 55차후속 트랙B(수급미시구조·진입연구)]</b>',
         '· 운영 수집기·예산·D70c·동결모델·실거래 원장 <b>무변경</b> · 주문 0건 · 승격·자동활성 <b>없음</b>',
         '· 데이터: s1 70.6분(체결 %s건·호가 %s건) + 자체 30단 사다리 %s행 + p54 300종목 2회' % (
             f"{ING.get('trade_rows') or 0:,}", f"{ING.get('book_rows') or 0:,}", f"{c.get('ladder_book_rows') or 0:,}"),
         '', '<b>1) P2 수급</b>',
         '· 최우선 5단 불균형 IC <b>%+.3f</b> CI [%.3f, %.3f] · t=%.2f · AUC %.3f (n=%s)' % (
             h.get('ladder_imb5_ic') or 0, (h.get('ladder_imb5_ci') or [0, 0])[0], (h.get('ladder_imb5_ci') or [0, 0])[1],
             h.get('ladder_imb5_t') or 0, h.get('ladder_imb5_auc') or 0, f"{c.get('ladder_rows') or 0:,}"),
         '· 그러나 60초 기대이득 <b>%+.3f%%p</b> — 왕복비용 0.52%%(수수료0.10+스프레드0.42)의 약 1/17' % (h.get('imb5_q5_minus_q1_pct') or 0),
         '· 전체깊이 불균형은 신호 0 (라이브 %+.3f · p54 %s) → 요약 저장이 신호를 지운다' % (
             h.get('imb_full_ic_live') or 0, ', '.join('%s %+.3f' % (k, v or 0) for k, v in (h.get('p54_imb_ic') or {}).items())),
         '· 매도벽: 호가 감소의 %.1f%%가 취소(체결의 %.0f배) · 취소비율→다음1분 IC -0.032 [CI 0 포함] → 신호 아님' % (
             (h.get('wall_cancel_share_ask') or 0) * 100, h.get('wall_cancel_vs_traded_ratio') or 0),
         '· 급등 전 수급: 5분 +3%% 사건 %s건 중 미시 관측 %s건 — <b>표본 부족으로 확정 불가</b>(대조군 8쌍 방향만: 대형체결·매수우위)' % (
             c.get('tier1_5m3pct_events'), c.get('micro_observed_events')),
         '', '<b>2) P3 진입·순수익</b>',
         '· 시장가 3분 <b>%+.3f%%</b> CI [%.3f, %.3f] · 1분 %+.3f%% · 5분 %+.3f%% · 10분 %+.3f%%' % (
             h.get('m180_net_pct') or 0, (h.get('m180_ci') or [0, 0])[0], (h.get('m180_ci') or [0, 0])[1],
             (VAR.get('M60') or {}).get('net_mean_pct') or 0, (VAR.get('M300') or {}).get('net_mean_pct') or 0,
             (VAR.get('M600') or {}).get('net_mean_pct') or 0),
         '· 지정가 -0.5%% <b>%+.3f%%</b> CI [%.3f, %.3f] (체결률 %.1f%%) · -1.0%% %+.3f%%지만 n=%s·CI 0 포함' % (
             h.get('l50_net_pct') or 0, (h.get('l50_ci') or [0, 0])[0], (h.get('l50_ci') or [0, 0])[1],
             (h.get('l50_fill_rate') or 0) * 100, (VAR.get('L100_180') or {}).get('net_mean_pct') or 0,
             (VAR.get('L100_180') or {}).get('n_filled') or 0),
         '· 스프레드 최협 구간(%.0fbps)에서도 신호 %+.3f%%p < 비용 %.3f%% → <b>전 구간 음수</b>' % (
             (b.get('spread_mean_pct') or 0) * 100, b.get('signal_spread_pct') or 0, b.get('cost_rt_pct') or 0),
         '· 학습/검증 분리: 탐지 AUC(시험) %.3f(양성 3건) vs 순수익양수 AUC %.3f — 상위20%% 선택도 %+.3f%%(미선택 %+.3f%%)' % (
             h.get('detect_auc_test') or 0, h.get('net_auc_test') or 0,
             h.get('selected_net_mean_pct') or 0, -0.527),
         '· 급등탐지와 수익 라벨 겹침 %s/%s → 탐지 성능은 매매 성과가 아니다' % (
             (h.get('label_overlap_test') or {}).get('both'), sum((h.get('label_overlap_test') or {}).values()) or 0),
         '', '<b>3) 판정</b>',
         '· 승격 0건 · 자동활성 없음 · CI 하한>0 변형 없음',
         '· 다음: 호가 <b>최우선 5단 사다리 저장</b>(운영 변경은 별도 승인) · 5일+ 관측 · 스프레드 ≤10bps 우선',
         '', '보고서: research/reports/gpt_55th_followup_track_b_20261122.md']
    text = '\n'.join(T).replace(' < ', ' &lt; ').replace(' > ', ' &gt; ')
    cfg = load(TG_CONFIG) or {}
    tok, chat = cfg.get('bot_token'), cfg.get('chat_id')
    if os.environ.get('P55B_TG_DRY') == '1':
        print(text)
        return {'sent': False, 'reason': 'dry_run', 'text': text}
    prev = load(TG_JSON) or {}
    edit_mid = prev.get('message_id') if os.environ.get('P55B_TG_EDIT') == '1' else None
    if not tok or not chat:
        out = {'sent': False, 'reason': 'no_config'}
    else:
        if edit_mid:
            payload = {'chat_id': chat, 'message_id': edit_mid, 'text': text, 'parse_mode': 'HTML',
                       'disable_web_page_preview': True}
            method = 'editMessageText'
        else:
            payload = {'chat_id': chat, 'text': text, 'parse_mode': 'HTML', 'disable_web_page_preview': True}
            method = 'sendMessage'
        data = json.dumps(payload).encode()
        req = urllib.request.Request('https://api.telegram.org/bot%s/%s' % (tok, method), data=data,
                                     headers={'Content-Type': 'application/json'})
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                body = json.loads(resp.read().decode())
            out = {'sent': bool(body.get('ok')), 'reason': None if body.get('ok') else str(body)[:200],
                   'message_id': (body.get('result') or {}).get('message_id') or edit_mid, 'edited': bool(edit_mid)}
        except Exception as e:  # noqa: BLE001
            detail = ''
            try:
                detail = e.read().decode()[:400]  # type: ignore[attr-defined]
            except Exception:  # noqa: BLE001
                pass
            out = {'sent': False, 'reason': type(e).__name__ + ': ' + str(e)[:160], 'body': detail}
    out['text'] = text
    save(TG_JSON, out)
    print('telegram:', json.dumps({k: v for k, v in out.items() if k != 'text'}, ensure_ascii=False))
    return out




# ══════════════════════════════════════════════════ 경계 기록(입력·운영 파일)
LIVE_FILES = [
    'scheduled-actions/📈-업비트-모의투자-분석/check.sh',
    'scheduled-actions/📈-업비트-모의투자-분석/analyze_1m.py',
    'scheduled-actions/📊-업비트-전진검증-채점/check.sh',
    'scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh',
    'scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh',
    'scheduled-actions/🔬-자가발전-패턴-연구/check.sh',
    'scheduled-actions/🔬-up-shadow-수신정렬-연구/check.sh',
    'research/forward_tracker.py',
    'research/forward_tracker_kr_s16.py',
    'research/forward_tracker_kr_vcp.py',
    'research/p46_up_shadow_causality_and_models.py',
    'research/p48_alert_tracker_and_v16.py',
    'research/.p48_shadow/lgbm_v16_frozen.pkl',
    'research/.p48_shadow/lgbm_v16_frozen.json',
    'research/.p45_shadow/model_freeze.pkl',
    'research/.p45_shadow/up_shadow_research.db',
]
INPUT_FILES = ['research/.p55_ws/forward_ws.db', 'research/.p55_ws/analysis_p55.json',
               'research/.p55_ws/sessions/s1/events/trades_20261122_10.jsonl',
               'research/.p55_ws/sessions/s1/events/book_20261122_10.jsonl',
               'research/.p54_ws/stage302/orderbook_events.jsonl', 'research/.p54_ws/stage302b/orderbook_events.jsonl']


def stage_boundary():
    out = {'task_start_kst': kst(S1_HI), 'recorded_kst': kst(int(__import__('time').time() * 1000)), 'files': {}}
    for rel in LIVE_FILES + INPUT_FILES:
        p = WS / rel
        out['files'][rel] = {'sha256': sha256_file(p), 'mtime_kst': kst(int(p.stat().st_mtime * 1000)) if p.exists() else None,
                             'bytes': p.stat().st_size if p.exists() else None}
    save(OUT / 'boundary_base.json', out)
    print('boundary recorded:', len(out['files']), 'files')
    return out


if __name__ == '__main__':
    main()
