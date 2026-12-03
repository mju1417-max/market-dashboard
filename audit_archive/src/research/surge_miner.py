#!/usr/bin/env python3
"""
surge_miner.py — 2세대: 실제 급등 역추적 + 자가발전 규칙 탐색 엔진 (업비트 / 한국주식 / 미국주식)

1세대(generation 15)에서 숫자로 확인된 병목 3개를 정면으로 다룬다.
 ① 시장 급락일 무차별 롱 진입 → 시장 방향(regime) 피처: 전체 유동 종목의 30/60분 상승비율·중앙수익률
 ② 고베타 단일 필터의 큰 MAE   → 2단 구조: Train A 급등 지문 점수 상위 1~5% 후보군 → 2차 정밀 트리거
 ③ 고정 +5%/-3% 청산의 비효율   → 청산 정책 9종(고정/TP·SL/트레일링) 동시 채점 후 OOS 비교

설계 원칙은 1세대와 같다.
 - 교과서 공식을 먼저 정하지 않는다. 1분봉 DB에서 실제로 +5%/+10%/+20% 폭발한 구간을 전수 추출하고,
   폭발 직전(=신호 시점까지 관측 가능한 정보) 수치를 '터지지 않은 대조군'과 비교해 특징을 역발견한다.
 - 규칙은 Train A(발굴)/B(검증) 이중 시간분할로 만들고, 한 번도 쓰지 않은 Test(최근)에서
   '5분 지연 진입 + 왕복비용 차감'으로 최종 채점한다.
 - 실행할 때마다 다시 발굴해 evolved_rules.json 을 갱신한다(자가발전).

미래 정보 누수 차단
 - 종목 피처: 신호봉(t)까지의 값만 사용.
 - 시장 방향 피처: 같은 시각 t의 '시장 전체 유동 종목' 횡단면 값만 사용(30/60분 후행 수익률).
   시장의 전방 수익률(R["fwd*"])은 오직 '시장 대비 초과수익' 채점용이며 피처로 쓰지 않는다.
 - 2단 후보군 점수 문턱값은 Train A 분포에서만 계산해 B/Test에 적용한다(Test 분포 percentile 사용 금지).

읽기 전용: 시장 1분봉 DB는 mode=ro. 새로 쓰는 파일은 research/surge_miner.py,
research/evolved_rules.json, research/.tmp_surge/(임시) 뿐.
"""
from __future__ import annotations

import gc
import json
import math
import os
import sqlite3
import sys
import time
import warnings
from pathlib import Path

import numpy as np

import safe_ro  # research/ 안전 읽기 도우미 — WAL 1분봉 DB 를 읽기전용 샌드박스에서도 읽는다

ROOT = Path(__file__).resolve().parent.parent
OUT_JSON = Path(os.environ.get("SURGE_OUT", str(ROOT / "research" / "evolved_rules.json")))
TMPDIR = Path(os.environ.get("SURGE_TMP") or (ROOT / "research" / ".tmp_surge"))

ENGINE_VERSION = "2.0 (2세대: 시장필터 + 2단 진입 + 청산 정책 탐색)"

MARKETS = {
    "upbit": dict(label="업비트",
                  db="scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
                  key="market", fee=0.30, min_turnover=10_000_000, unit="원", min_trades=40),
    "kr": dict(label="한국주식",
               db="scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
               key="symbol", fee=0.41, min_turnover=100_000_000, unit="원", min_trades=80),
    "us": dict(label="미국주식",
               db="scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
               key="symbol", fee=0.20, min_turnover=1_000_000, unit="달러", min_trades=80),
}

W_SURGE = 30      # 급등 판정 창(분)
H_TRADE = 60      # 보유 한도(분)
DELAY = 5         # 진입 지연(분) — 신호 확인 후 5분 뒤 진입
TP, SL = 5.0, -3.0
MAXFILL = 3600
TRAIN_FRAC = 0.60
CTRL_STRIDE = 20

# 시장 방향(regime) 계산 설정
REG_CHUNK = 360          # 분 단위 집계 청크
REG_MIN_SYMS = 20        # breadth를 인정하는 최소 유동 종목 수
REG_TURN_FRAC = 0.10     # breadth 모집단 유동성 기준 = min_turnover × 이 값

FEATURES = [
    ("ret_3", "3분 수익률(%)"),
    ("ret_5", "5분 수익률(%)"),
    ("ret_15", "15분 수익률(%)"),
    ("ret_30", "30분 수익률(%)"),
    ("ret_60", "60분 수익률(%)"),
    ("ret_60_prev", "직전 60~30분 수익률(%)"),
    ("accel_5", "5분 수익률 가속도(%p)"),
    ("dd_hi60", "60분 고점 대비 위치(%)"),
    ("up_lo60", "60분 저점 대비 상승폭(%)"),
    ("atr_ratio_5_60", "ATR5/ATR60 (변동성 수축·확장)"),
    ("atr_pct_60", "ATR60/가격(%) 절대 변동성"),
    ("vol_acc_5_60", "5분 거래량/60분 평균(배)"),
    ("vol_acc_15_60", "15분 거래량/60분 평균(배)"),
    ("turnover_acc_60v120", "최근 60분 거래대금/직전 60분(배)"),
    ("bull_ratio_15", "15분 양봉 비율"),
    ("upper_wick_5", "5분 윗꼬리 비율(%)"),
    ("lower_wick_5", "5분 아랫꼬리 비율(%)"),
    ("close_pos_5", "5분 레인지 내 종가 위치"),
    ("range_comp_5_60", "5분 레인지/60분 레인지"),
    ("consec_up", "연속 양봉 수"),
    ("vov_15_60", "단기 변동성/중기 변동성"),
    ("vwap_dev_60", "60분 VWAP 괴리(%)"),
    ("big_bar_15", "15분 내 1% 이상 봉 비율"),
    ("quiet_ratio_60", "60분 내 무거래·결측 봉 비율"),
    ("last_vol_ratio", "직전 봉 거래량/60분 평균(배)"),
    ("intraday_pos", "당일 레인지 내 위치"),
    ("log_turnover_60", "log10(60분 환산 거래대금)"),
    ("hour_kst", "시각(KST 시)"),
    ("is_open30", "장 시작 30분"),
    ("is_close30", "장 마감 30분"),
    ("is_pre", "프리마켓"),
    ("is_after", "애프터마켓"),
    # ── 2세대: 시장 방향(regime) 피처, 모두 시점 t까지의 값만 사용 ──
    ("mkt_breadth30", "시장 상승종목 비율(30분)"),
    ("mkt_breadth60", "시장 상승종목 비율(60분)"),
    ("mkt_medret30", "시장 중앙 수익률(30분,%)"),
    ("mkt_medret60", "시장 중앙 수익률(60분,%)"),
    ("mkt_breadth_delta", "시장 폭 확산도(30분-60분)"),
    ("mkt_rel_str30", "시장 대비 상대강도(종목 30분-시장 중앙,%)"),
]
NF = len(FEATURES)
FKEYS = [f[0] for f in FEATURES]
FLABEL = {f[0]: f[1] for f in FEATURES}
FIDX = {f[0]: i for i, f in enumerate(FEATURES)}
SEARCH_SKIP = set()   # 모든 피처를 데이터가 판단하게 둔다(고정 틀 없음)
EV_SKIP = {"hour_kst", "is_pre", "is_after"}  # 순환·구간 더미는 회귀에서 제외

# ── 2세대: 청산 정책 9종 ───────────────────────────────────────────────────────
# kind: time=고정 시각 청산 / tpsl=고정 익절·손절 / trail=트레일링 스톱
POLICIES = [
    dict(key="fix30", kind="time", minutes=30,
         label="30분 고정 청산(1세대 기준)"),
    dict(key="fix60", kind="time", minutes=60,
         label="60분 고정 청산"),
    dict(key="tp5_sl3_60", kind="tpsl", tp=5.0, sl=-3.0, minutes=60,
         label="+5% 익절/-3% 손절/60분(모의투자 규칙)"),
    dict(key="tp2_sl1_60", kind="tpsl", tp=2.0, sl=-1.0, minutes=60,
         label="+2% 익절/-1% 손절/60분(스캘프)"),
    dict(key="tp3_sl15_45", kind="tpsl", tp=3.0, sl=-1.5, minutes=45,
         label="+3% 익절/-1.5% 손절/45분(단기·추세 혼합)"),
    dict(key="tp4_sl2_60", kind="tpsl", tp=4.0, sl=-2.0, minutes=60,
         label="+4% 익절/-2% 손절/60분(단기·추세 혼합)"),
    dict(key="trail15_05_10", kind="trail", act=1.5, floor=0.5, dist=1.0, sl=-3.0, minutes=60,
         label="+1.5% 도달시 +0.5% 보호 후 고점-1.0% 트레일/-3% 손절/60분"),
    dict(key="trail20_10_12", kind="trail", act=2.0, floor=1.0, dist=1.2, sl=-3.0, minutes=60,
         label="+2.0% 도달시 +1.0% 보호 후 고점-1.2% 트레일/-3% 손절/60분"),
    dict(key="trail10_be_08", kind="trail", act=1.0, floor=0.0, dist=0.8, sl=-2.0, minutes=60,
         label="+1.0% 도달시 본전 보호 후 고점-0.8% 트레일/-2% 손절/60분"),
]
PKEYS = [p["key"] for p in POLICIES]
POL = {p["key"]: p for p in POLICIES}
PHOR = {p["key"]: int(p["minutes"]) for p in POLICIES}


# ── rolling (min_periods 지원) ───────────────────────────────────────────────
def rsum_min(a, k, minp):
    L = len(a)
    cs = np.r_[0.0, np.cumsum(a)]
    idx = np.arange(L)
    kk = np.minimum(k, idx + 1)
    out = cs[idx + 1] - cs[idx + 1 - kk]
    out[kk < minp] = np.nan
    return out


def rmean_min(a, k, minp):
    L = len(a)
    out = rsum_min(a, k, minp)
    kk = np.minimum(k, np.arange(L) + 1)
    return out / kk


def rmax_min(a, k, minp):
    L = len(a)
    out = np.full(L, np.nan)
    if L >= k:
        out[k - 1:] = np.max(np.lib.stride_tricks.sliding_window_view(a, k), axis=1)
    if L >= 2:
        early = np.maximum.accumulate(a)
        m = np.arange(L) < k - 1
        out[m] = np.where(np.arange(L)[m] >= minp - 1, early[m], np.nan)
    return out


def rmin_min(a, k, minp):
    L = len(a)
    out = np.full(L, np.nan)
    if L >= k:
        out[k - 1:] = np.min(np.lib.stride_tricks.sliding_window_view(a, k), axis=1)
    if L >= 2:
        early = np.minimum.accumulate(a)
        m = np.arange(L) < k - 1
        out[m] = np.where(np.arange(L)[m] >= minp - 1, early[m], np.nan)
    return out


def rstd(a, k):
    L = len(a)
    out = np.full(L, np.nan)
    if L >= k:
        out[k - 1:] = np.std(np.lib.stride_tricks.sliding_window_view(a, k), axis=1)
    return out


def shift_right(a, k):
    out = np.full(len(a), np.nan)
    if len(a) > k:
        out[k:] = a[:-k]
    return out


def consec_true(b):
    n = len(b)
    if n == 0:
        return np.zeros(0)
    last_false = np.maximum.accumulate(np.where(b, -1, np.arange(n)))
    run = np.arange(n) - last_false
    run[~b] = 0
    return run.astype(float)


def safe_div(a, b):
    with np.errstate(divide="ignore", invalid="ignore"):
        out = np.asarray(a, dtype=float) / np.asarray(b, dtype=float)
    out[~np.isfinite(out)] = np.nan
    return out


# ── 블록 피처 ────────────────────────────────────────────────────────────────
def block_features(o, h, l, c, v, mod, day):
    L = len(c)
    F = np.full((L, NF), np.nan, np.float32)
    prev_c = np.r_[np.nan, c[:-1]]
    tr = np.maximum(h - l, np.maximum(np.abs(h - prev_c), np.abs(l - prev_c)))
    if L:
        tr[0] = h[0] - l[0]

    def ret(k):
        out = np.full(L, np.nan)
        if L > k:
            out[k:] = (c[k:] / c[:-k] - 1.0) * 100.0
        return out

    F[:, FIDX["ret_3"]] = ret(3)
    F[:, FIDX["ret_5"]] = ret(5)
    F[:, FIDX["ret_15"]] = ret(15)
    F[:, FIDX["ret_30"]] = ret(30)
    F[:, FIDX["ret_60"]] = ret(60)
    o60p = np.full(L, np.nan)
    if L > 60:
        o60p[60:] = (c[30:-30] / c[:-60] - 1.0) * 100.0
    F[:, FIDX["ret_60_prev"]] = o60p
    r5 = ret(5)
    acc = np.full(L, np.nan)
    if L > 5:
        acc[5:] = r5[5:] - r5[:-5]
    F[:, FIDX["accel_5"]] = acc

    mx60 = rmax_min(h, 60, 15)
    mn60 = rmin_min(l, 60, 15)
    F[:, FIDX["dd_hi60"]] = (safe_div(c, mx60) - 1.0) * 100.0
    F[:, FIDX["up_lo60"]] = (safe_div(c, mn60) - 1.0) * 100.0

    atr5 = rmean_min(tr, 5, 3)
    atr60 = rmean_min(tr, 60, 15)
    F[:, FIDX["atr_ratio_5_60"]] = safe_div(atr5, atr60)
    F[:, FIDX["atr_pct_60"]] = safe_div(atr60, c) * 100.0

    v60 = rmean_min(v, 60, 15)
    F[:, FIDX["vol_acc_5_60"]] = safe_div(rmean_min(v, 5, 3), v60)
    F[:, FIDX["vol_acc_15_60"]] = safe_div(rmean_min(v, 15, 10), v60)

    tv = v * c
    to60 = rsum_min(tv, 60, 10)
    kk = np.minimum(60, np.arange(L) + 1)
    to60eq = to60 * (60.0 / kk)
    F[:, FIDX["turnover_acc_60v120"]] = safe_div(to60, shift_right(to60, 60))

    F[:, FIDX["bull_ratio_15"]] = rmean_min((c > o).astype(float), 15, 10)
    F[:, FIDX["upper_wick_5"]] = rmean_min(safe_div(h - np.maximum(o, c), c), 5, 3) * 100.0
    F[:, FIDX["lower_wick_5"]] = rmean_min(safe_div(np.minimum(o, c) - l, c), 5, 3) * 100.0

    l5, h5 = rmin_min(l, 5, 3), rmax_min(h, 5, 3)
    F[:, FIDX["close_pos_5"]] = safe_div(c - l5, h5 - l5)
    F[:, FIDX["range_comp_5_60"]] = safe_div(h5 - l5, mx60 - mn60)
    F[:, FIDX["consec_up"]] = np.minimum(consec_true(c > o), 10.0)

    rc = np.full(L, np.nan)
    rc[:-1] = (c[1:] / c[:-1] - 1.0) * 100.0
    F[:, FIDX["vov_15_60"]] = safe_div(rstd(rc, 15), rstd(rc, 60))
    vwap60 = safe_div(rsum_min(c * v, 60, 10), rsum_min(v, 60, 10))
    F[:, FIDX["vwap_dev_60"]] = (safe_div(c, vwap60) - 1.0) * 100.0
    F[:, FIDX["big_bar_15"]] = rmean_min((np.abs(rc) > 1.0).astype(float), 15, 10)
    F[:, FIDX["quiet_ratio_60"]] = rmean_min((v == 0).astype(float), 60, 10)
    F[:, FIDX["last_vol_ratio"]] = safe_div(v, v60)

    dh = np.empty(L); dl = np.empty(L)
    ch, cl_, pd_ = -np.inf, np.inf, None
    for i in range(L):
        if day[i] != pd_:
            ch, cl_, pd_ = -np.inf, np.inf, day[i]
        if h[i] > ch:
            ch = h[i]
        if l[i] < cl_:
            cl_ = l[i]
        dh[i], dl[i] = ch, cl_
    F[:, FIDX["intraday_pos"]] = safe_div(c - dl, dh - dl)

    F[:, FIDX["log_turnover_60"]] = np.log10(to60eq + 1.0)
    F[:, FIDX["hour_kst"]] = (mod // 60).astype(float)
    F[:, FIDX["is_open30"]] = ((mod >= 540) & (mod < 570)).astype(float)
    F[:, FIDX["is_close30"]] = ((mod >= 900) & (mod < 930)).astype(float)
    F[:, FIDX["is_pre"]] = ((mod >= 1080) & (mod < 1350)).astype(float)
    F[:, FIDX["is_after"]] = ((mod >= 300) & (mod < 480)).astype(float)
    return F, to60eq


def read_symbol(conn, key, sym, is_upbit):
    ts_expr = "CAST(strftime('%s', ts_utc) AS INTEGER)" if is_upbit else "ts_utc"
    rows = conn.execute(
        f"SELECT {ts_expr}, open, high, low, close, volume FROM candles_1m "
        f"WHERE {key}=? ORDER BY ts_utc", (sym,)).fetchall()
    if len(rows) < 40:
        return None
    a = np.array(rows, dtype=np.float64)
    return dict(ts=a[:, 0].astype(np.int64), o=a[:, 1], h=a[:, 2], l=a[:, 3],
                c=a[:, 4], v=a[:, 5])


def read_symbol_light(conn, key, sym, is_upbit):
    ts_expr = "CAST(strftime('%s', ts_utc) AS INTEGER)" if is_upbit else "ts_utc"
    rows = conn.execute(
        f"SELECT {ts_expr}, close, volume FROM candles_1m WHERE {key}=? ORDER BY ts_utc",
        (sym,)).fetchall()
    if len(rows) < 2:
        return None
    a = np.array(rows, dtype=np.float64)
    return a[:, 0].astype(np.int64), a[:, 1], a[:, 2]


def blocks_of(ts):
    brk = np.where(np.diff(ts) > MAXFILL)[0]
    return list(zip(np.r_[0, brk + 1].tolist(), np.r_[brk, len(ts) - 1].tolist()))


def dedupe_idx(ts, sym, idx, cooldown):
    keep, ls, lt = [], -1, -10 ** 18
    for i in idx:
        s = sym[i]
        if s != ls or ts[i] - lt >= cooldown:
            keep.append(int(i))
            ls, lt = s, ts[i]
    return np.array(keep, dtype=int) if keep else np.zeros(0, int)


def dedupe_fast(ts, sym, idx, cooldown):
    """dedupe_idx와 완전히 같은 결과(종목별 30분 쿨다운, greedy)를 벡터화해 구한다.

    dedupe_idx를 파이썬 루프로 돌리면 Test 60만 행에서 느리므로,
    종목별로 정렬한 뒤 '마지막으로 채택한 시각 + cooldown'을 searchsorted로 건너뛴다.
    """
    if len(idx) == 0:
        return np.zeros(0, dtype=int)
    t = ts[idx]; s = sym[idx]
    order = np.lexsort((t, s))
    idx_s = idx[order]; t_s = t[order]; s_s = s[order]
    brk = np.r_[0, np.where(np.diff(s_s) != 0)[0] + 1, len(s_s)]
    keep = []
    for a, b in zip(brk[:-1], brk[1:]):
        tg = t_s[a:b]; ig = idx_s[a:b]
        pos = 0
        while pos < len(tg):
            keep.append(int(ig[pos]))
            pos = int(np.searchsorted(tg, tg[pos] + cooldown, side="left"))
    return np.sort(np.array(keep, dtype=int))


# ── 2세대: 시장 방향(regime) 1패스 ────────────────────────────────────────────
def market_db(code, cfg):
    """시장 1분봉 DB 경로. 테스트·재현을 위해 SURGE_DB_<MARKET> 로 바꿀 수 있다."""
    env = os.environ.get("SURGE_DB_%s" % code.upper())
    return Path(env) if env else ROOT / cfg["db"]


def market_regime(code, cfg, log=print):
    """시장 전체 유동 종목의 분 단위 횡단면(breadth·중앙수익률)을 만든다.

    저장은 (종목 × 분) 행렬(memmap) — 종목별 시계열이 연속 메모리에 놓이도록.
    반환 배열은 모두 '분 인덱스'로 색인한다: idx = ts_utc // 60 - mn.
    피처로 쓰는 b30/b60/med30/med60은 시점 t까지의 후행 정보만 사용한다.
    fwd30/fwd45/fwd60은 오직 '시장 대비 초과수익' 채점용이며 절대 피처가 아니다.
    """
    dbp = market_db(code, cfg)
    if not dbp.exists():
        return dict(error=f"DB 없음: {cfg['db']}")
    conn = safe_ro.open_ro_simple(dbp)            # WAL 전환 대비(깨끗한 WAL 에서만 immutable 폴백)
    conn.execute("PRAGMA cache_size=-30000")
    key, is_upbit = cfg["key"], code == "upbit"
    tsx = "CAST(strftime('%s', ts_utc) AS INTEGER)" if is_upbit else "ts_utc"
    syms = [r[0] for r in conn.execute(f"SELECT DISTINCT {key} FROM candles_1m ORDER BY {key}")]
    mn = int(conn.execute(f"SELECT min({tsx}) FROM candles_1m").fetchone()[0]) // 60
    mx = int(conn.execute(f"SELECT max({tsx}) FROM candles_1m").fetchone()[0]) // 60
    nm = mx - mn + 1
    ns = len(syms)
    TMPDIR.mkdir(parents=True, exist_ok=True)
    t0 = time.time()

    P = np.memmap(TMPDIR / f"{code}_rp.npy", dtype=np.float32, mode="w+", shape=(ns, nm + 61))
    T = np.memmap(TMPDIR / f"{code}_rt.npy", dtype=np.float32, mode="w+", shape=(ns, nm + 61))
    P[:] = np.nan
    T[:] = 0.0

    for si, sym in enumerate(syms):
        d = read_symbol_light(conn, key, sym, is_upbit)
        if d is None:
            continue
        ts, c, v = d
        for a, b in blocks_of(ts):
            tss = ts[a:b + 1]
            if len(tss) < 2:
                continue
            ii = (int(tss[0] // 60) - mn) + ((tss - tss[0]) // 60).astype(np.int64)
            m = (ii >= 0) & (ii < nm)
            if not m.any():
                continue
            P[si, ii[m]] = c[a:b + 1][m].astype(np.float32)
            T[si, ii[m]] = (c[a:b + 1][m] * v[a:b + 1][m]).astype(np.float32)
        if si % 800 == 0:
            print(f"      regime ..{code} {si}/{ns} {time.time()-t0:.0f}s", flush=True)
    conn.close()
    log(f"    regime 원자료 {nm:,}분 × {ns:,}종목 ({time.time()-t0:.0f}s)")

    thr = cfg["min_turnover"] * REG_TURN_FRAC
    out = {k: np.full(nm, np.nan) for k in ("b30", "b60", "med30", "med60", "fwd30", "fwd45", "fwd60")}
    nval = np.zeros(nm)
    warnings.simplefilter("ignore", RuntimeWarning)
    pos = np.arange(nm + 61)
    for a in range(0, nm, REG_CHUNK):
        b = min(a + REG_CHUNK, nm)
        w0 = max(0, a - 60)
        w1 = b + 61
        p = np.asarray(P[:, w0:w1], dtype=np.float64)          # (ns, R0)
        t = np.asarray(T[:, w0:w1], dtype=np.float32)
        R0 = p.shape[1]
        obs = np.isfinite(p)
        lastobs = np.maximum.accumulate(np.where(obs, pos[None, :R0], -1), axis=1)
        filled = np.take_along_axis(p, np.maximum(lastobs, 0), axis=1)
        filled[lastobs < 0] = np.nan
        cs = np.concatenate([np.zeros((ns, 1)), np.cumsum(t, axis=1, dtype=np.float64)], axis=1)
        rows = np.arange(a - w0, b - w0)
        to60 = cs[:, rows + 1] - cs[:, np.maximum(rows + 1 - 60, 0)]
        cur = filled[:, rows]
        ago = rows[None, :] - lastobs[:, rows]
        liq = to60 >= thr
        for h, kb, km in ((30, "b30", "med30"), (60, "b60", "med60")):
            r = (cur / filled[:, rows - h] - 1.0) * 100.0
            valid = np.isfinite(r) & (ago <= h) & liq
            cnt = valid.sum(0)
            up = ((r > 0) & valid).sum(0)
            rr = np.where(valid, r, np.nan)
            med = np.nanmedian(rr, axis=0)
            out[kb][a:b] = np.where(cnt >= REG_MIN_SYMS, up / np.maximum(cnt, 1), np.nan)
            out[km][a:b] = np.where(cnt >= REG_MIN_SYMS, med, np.nan)
            del r, valid, rr
        for h, kf in ((30, "fwd30"), (45, "fwd45"), (60, "fwd60")):
            fwd = (filled[:, rows + h] / cur - 1.0) * 100.0
            valid = np.isfinite(fwd) & (ago <= 30) & liq
            cnt = valid.sum(0)
            ff = np.where(valid, fwd, np.nan)
            med = np.nanmedian(ff, axis=0)
            out[kf][a:b] = np.where(cnt >= REG_MIN_SYMS, med, np.nan)
            nval[a:b] = cnt
            del fwd, valid, ff
        del p, t, obs, lastobs, filled, cs, cur, liq, ago
        gc.collect()
    del P, T
    gc.collect()
    for f in (TMPDIR / f"{code}_rp.npy", TMPDIR / f"{code}_rt.npy"):
        f.unlink(missing_ok=True)

    ok = np.isfinite(out["b30"])
    res = dict(mn=int(mn), nm=int(nm), ns=ns, min_syms=REG_MIN_SYMS,
               turn_thr=float(thr), coverage=round(float(ok.mean()), 3),
               breadth_p50=round(float(np.nanmedian(out["b30"])), 3) if ok.any() else None,
               medret30_p50=round(float(np.nanmedian(out["med30"])), 3) if ok.any() else None,
               n_syms_med=float(np.nanmedian(nval[ok])) if ok.any() else None,
               elapsed=round(time.time() - t0, 1),
               **{k: v for k, v in out.items()})
    log(f"    regime 완성: 유효 {ok.mean()*100:.1f}% / breadth30 중앙 {res['breadth_p50']} "
        f"/ 시장중앙30분 {res['medret30_p50']}% / 유동종목수 중앙 {res['n_syms_med']} ({res['elapsed']}s)")
    return res


# ── 2세대: 청산 정책 시뮬레이터 ────────────────────────────────────────────────
def _last_close(fc2, m):
    n = fc2.shape[0]
    cnt = np.isfinite(fc2[:, :m]).sum(1)
    j = np.maximum(cnt - 1, 0)
    val = fc2[np.arange(n), j] if n else np.zeros(0)
    return np.where(cnt > 0, val, np.nan)


def exit_net(pol, fh2, fl2, fc2, E, fee):
    """5분 지연 진입 후 정책별 '비용 차감 순손익(%)'.

    봉 내부에서 고가/저가가 동시에 닿으면 손절을 먼저 체결한 것으로 본다(보수적).
    갭으로 손절선을 관통해도 손절선 가격에 체결된 것으로 계산한다(약간 낙관적, 전 정책 공통).
    """
    n, nk = fh2.shape
    if n == 0:
        return np.zeros(0)
    m = min(int(pol["minutes"]), nk)
    kind = pol["kind"]
    if kind == "time":
        lc = _last_close(fc2, m)
        out = (lc / E - 1.0) * 100.0 - fee
    elif kind == "tpsl":
        tp = E * (1.0 + pol["tp"] / 100.0)
        sl = E * (1.0 + pol["sl"] / 100.0)
        h = fh2[:, :m]; l = fl2[:, :m]
        th = h >= tp[:, None]
        sh = l <= sl[:, None]
        BIG = 10 ** 9
        kt = np.where(th.any(1), th.argmax(1), BIG)
        ks = np.where(sh.any(1), sh.argmax(1), BIG)
        lc = _last_close(fc2, m)
        gross = np.where(kt < ks, pol["tp"],
                         np.where(ks < BIG, pol["sl"], (lc / E - 1.0) * 100.0))
        out = gross - fee
    else:  # trail
        sl0 = (E * (1.0 + pol["sl"] / 100.0)).astype(np.float64)
        act = E * (1.0 + pol["act"] / 100.0)
        flr = E * (1.0 + pol["floor"] / 100.0)
        dist = pol["dist"] / 100.0
        stop = sl0.copy()
        peak = E.astype(np.float64).copy()
        ret = np.full(n, np.nan)
        done = np.zeros(n, bool)
        for k in range(m):
            hi = fh2[:, k]; lo = fl2[:, k]
            okb = np.isfinite(lo) & np.isfinite(hi)
            hit = (~done) & okb & (lo <= stop)
            if hit.any():
                ret[hit] = (stop[hit] / E[hit] - 1.0) * 100.0
                done |= hit
            upd = (~done) & okb
            if upd.any():
                peak = np.where(upd, np.maximum(peak, hi), peak)
                armed = peak >= act
                ns_ = np.where(armed, np.maximum(flr, peak * (1.0 - dist)), sl0)
                stop = np.where(upd, np.maximum(stop, ns_), stop)
        rem = ~done
        if rem.any():
            lc = _last_close(fc2, m)
            ret[rem] = (lc[rem] / E[rem] - 1.0) * 100.0
        out = ret - fee
    out = np.asarray(out, dtype=np.float64)
    out[~np.isfinite(out)] = np.nan
    return out


# ── 시장 1패스 ───────────────────────────────────────────────────────────────
def process_market(code, cfg, cut_day, R, cap=None, log=print,
                   sym_start=0, deadline=None, tdir=None):
    """시장 전체(또는 sym_start 이후 일부) 종목의 후보 행을 만든다.

    단계 실행(--stage)은 이 함수를 **종목 배치**로 나눠 부른다.
      sym_start : 이어서 처리할 종목 인덱스(유니버스 정렬 순서 그대로)
      deadline  : time.monotonic() 기준 마감 — 종목 경계에서만 멈춘다(종목 중간 절단 없음)
      tdir      : 이번 호출의 memmap 디렉터리(배치별 독립 파일)
    종목 i 의 행은 그 종목 안에서만 계산되므로, 어디서 끊어도 결과 행은 일괄 실행과 같다.
    """
    dbp = market_db(code, cfg)
    if not dbp.exists():
        return dict(error=f"DB 없음: {cfg['db']}")
    conn = safe_ro.open_ro_simple(dbp)            # WAL 전환 대비(깨끗한 WAL 에서만 immutable 폴백)
    conn.execute("PRAGMA cache_size=-30000")
    key, is_upbit = cfg["key"], code == "upbit"
    syms = [r[0] for r in conn.execute(f"SELECT DISTINCT {key} FROM candles_1m")]
    total_rows = int(conn.execute("SELECT count(*) FROM candles_1m").fetchone()[0])

    bindir = Path(tdir) if tdir else TMPDIR
    bindir.mkdir(parents=True, exist_ok=True)
    # 후보 memmap 용량: 원래 '전체 봉' 기준(total_rows)이라 시장이 커지면 단일 파일이
    # 커진다. Test 행만 담으므로 직전 실행의 kept_rows 기반 추정치를 우선 쓰고,
    # total_rows 를 넘지 않게 한다(SURGE_CAP 환경변수로 직접 지정 가능).
    cap_full = total_rows + 1000
    if cap:
        cap = min(cap_full, int(cap))
    else:
        cap = cap_full
    spec = dict(F=(np.float32, (cap, NF)), mfe=(np.float32, (cap,)),
                mae=(np.float32, (cap,)),
                ev5=(np.bool_, (cap,)), ev10=(np.bool_, (cap,)), ev20=(np.bool_, (cap,)),
                ts=(np.int64, (cap,)), sym=(np.int32, (cap,)), turn=(np.float32, (cap,)),
                f5=(np.float32, (cap,)), f15=(np.float32, (cap,)), f30=(np.float32, (cap,)),
                bench30=(np.float32, (cap,)), bench45=(np.float32, (cap,)),
                bench60=(np.float32, (cap,)))
    for pk in PKEYS:
        spec[pk] = (np.float32, (cap,))
    mem = {k: np.memmap(bindir / f"{code}_{k}.npy", dtype=dt, mode="w+", shape=sh)
           for k, (dt, sh) in spec.items()}

    tkeys = ["F", "mfe", "mae", "ev5", "ev10", "ev20", "ts", "sym", "w"] + PKEYS
    tr = {k: [] for k in tkeys}
    pos = 0
    st = dict(symbols=0, bars=0, cand=0, train_rows=0, test_rows=0, kept_rows=0)
    t0 = time.time()
    mn_reg, nm_reg = R["mn"], R["nm"]
    reg_cols = (("mkt_breadth30", R["b30"]), ("mkt_breadth60", R["b60"]),
                ("mkt_medret30", R["med30"]), ("mkt_medret60", R["med60"]))
    bench_cols = (("bench30", R["fwd30"]), ("bench45", R["fwd45"]), ("bench60", R["fwd60"]))

    si_stop = sym_start
    for si in range(sym_start, len(syms)):
        if deadline is not None and si > sym_start and time.monotonic() > deadline:
            break
        si_stop = si + 1
        sym = syms[si]
        d = read_symbol(conn, key, sym, is_upbit)
        if d is None:
            continue
        st["symbols"] += 1
        ts, o, h, l, c, v = d["ts"], d["o"], d["h"], d["l"], d["c"], d["v"]
        st["bars"] += len(ts)
        for a, b in blocks_of(ts):
            tss = ts[a:b + 1]
            if len(tss) < 40:
                continue
            L = int((tss[-1] - tss[0]) // 60) + 1
            if L > 25000 or L < 40:
                continue
            off = ((tss - tss[0]) // 60).astype(int)
            go = np.full(L, np.nan); gh = np.full(L, np.nan)
            gl = np.full(L, np.nan); gc = np.full(L, np.nan); gv = np.zeros(L)
            go[off] = o[a:b + 1]; gh[off] = h[a:b + 1]; gl[off] = l[a:b + 1]
            gc[off] = c[a:b + 1]; gv[off] = v[a:b + 1]
            obs = np.zeros(L, bool); obs[off] = True
            last = np.maximum.accumulate(np.where(obs, np.arange(L), -1))
            first = int(np.argmax(obs))
            good = last >= 0
            for arr in (go, gh, gl, gc):
                arr[good] = arr[last[good]]
                arr[~good] = arr[first]

            base_ts = int(tss[0])
            kst_arr = base_ts + 32400 + np.arange(L) * 60
            mod = (kst_arr // 60) % 1440
            day = kst_arr // 86400
            F, to60 = block_features(go, gh, gl, gc, gv, mod, day)

            fh = np.full((L, H_TRADE), -np.inf)
            fl = np.full((L, H_TRADE), np.inf)
            for k in range(1, H_TRADE + 1):
                if k < L:
                    fh[:L - k, k - 1] = gh[k:]
                    fl[:L - k, k - 1] = gl[k:]

            i_arr = np.arange(L)
            gain30 = np.full(L, -np.inf)
            okg = i_arr <= L - W_SURGE - 1
            if okg.any():
                gain30[okg] = np.max(fh[okg][:, :W_SURGE] / gc[okg, None], axis=1) - 1.0

            entryB = np.full(L, np.nan)
            entryB[:L - DELAY] = gc[DELAY:]
            base_ok = (obs & np.isfinite(to60) & (to60 >= cfg["min_turnover"])
                       & np.isfinite(entryB) & (gc > 0) & (i_arr >= 5)
                       & (i_arr + DELAY + 15 <= L - 1))
            if not base_ok.any():
                continue
            ci = np.where(base_ok)[0]
            st["cand"] += len(ci)
            E = entryB[ci]

            # ── 시장 방향 피처(<= t) ──
            mmin = (base_ts // 60) + ci - mn_reg
            okr = (mmin >= 0) & (mmin < nm_reg)
            regv = {}
            for nmf, arr in reg_cols:
                col = np.full(len(ci), np.nan, np.float32)
                col[okr] = arr[mmin[okr]]
                F[ci, FIDX[nmf]] = col
                regv[nmf] = col
            F[ci, FIDX["mkt_breadth_delta"]] = regv["mkt_breadth30"] - regv["mkt_breadth60"]
            F[ci, FIDX["mkt_rel_str30"]] = F[ci, FIDX["ret_30"]] - regv["mkt_medret30"]
            bench_ci = {}
            for nmb, arr in bench_cols:
                col = np.full(len(ci), np.nan, np.float32)
                col[okr] = arr[mmin[okr]]
                bench_ci[nmb] = col

            nk = H_TRADE - DELAY
            fh2 = np.full((len(ci), nk), -np.inf)
            fl2 = np.full((len(ci), nk), np.inf)
            fc2 = np.full((len(ci), nk), np.nan)
            for k in range(nk):
                src = ci + DELAY + 1 + k
                m = src < L
                fh2[m, k] = gh[src[m]]
                fl2[m, k] = gl[src[m]]
                fc2[m, k] = gc[src[m]]

            net30_all = ((gc[np.minimum(ci + DELAY + 30, L - 1)] / E) - 1.0) * 100.0 - cfg["fee"]
            g5 = gain30[ci]
            is5, is10, is20 = g5 >= 0.05, g5 >= 0.10, g5 >= 0.20
            in_train = day[ci] < cut_day
            sel = in_train & (is5 | ((np.arange(len(ci)) % CTRL_STRIDE) == 0))
            te = ~in_train
            keep = sel | te
            if not keep.any():
                continue
            kpos = np.where(keep)[0]

            polk = {}
            for p in POLICIES:
                polk[p["key"]] = exit_net(p, fh2[kpos], fl2[kpos], fc2[kpos], E[kpos], cfg["fee"])
            okv = np.ones(len(kpos), bool)
            for pk in PKEYS:
                okv &= np.isfinite(polk[pk])
            if not okv.any():
                continue
            ksel = kpos[okv]
            st["kept_rows"] += len(ksel)
            ci_k = ci[ksel]
            mfe_k = np.where(np.isfinite(fh2[ksel]).any(1),
                             (np.max(fh2[ksel], 1) / E[ksel] - 1.0) * 100.0, np.nan)
            mae_k = np.where(np.isfinite(fl2[ksel]).any(1),
                             (np.min(fl2[ksel], 1) / E[ksel] - 1.0) * 100.0, np.nan)
            fpos = np.where(okv)[0]          # polk 안에서의 위치

            def write_rows(sel_pos, is_train):
                if not sel_pos.any():
                    return
                pp = np.where(sel_pos)[0]      # ksel 안 위치
                fpp = fpos[pp]                 # polk 위치
                ii = ksel[pp]
                if is_train:
                    w = np.where(is5[ii], 1.0, float(CTRL_STRIDE)).astype(np.float32)
                    tr["F"].append(F[ci[ii]])
                    tr["mfe"].append(mfe_k[pp].astype(np.float32))
                    tr["mae"].append(mae_k[pp].astype(np.float32))
                    tr["ev5"].append(is5[ii])
                    tr["ev10"].append(is10[ii])
                    tr["ev20"].append(is20[ii])
                    tr["ts"].append(base_ts + ci[ii] * 60)
                    tr["sym"].append(np.full(len(ii), si, np.int32))
                    tr["w"].append(w)
                    for pk in PKEYS:
                        tr[pk].append(polk[pk][fpp].astype(np.float32))
                    st["train_rows"] += len(ii)
                else:
                    nonlocal pos
                    if pos + len(ii) > cap:
                        # 조용히 잘라내면 지표가 왜곡된다 — 잘라냈다는 사실을 남긴다.
                        print(f"  [경고] 후보 memmap 상한 도달({cap:,}) — Test 행 "
                              f"{len(ii) - max(cap - pos, 0):,}개 버림. SURGE_CAP 를 올려 재실행 필요",
                              flush=True)
                        st["cap_hit"] = True
                        ii = ii[:max(cap - pos, 0)]; pp = pp[:max(cap - pos, 0)]; fpp = fpp[:max(cap - pos, 0)]
                    sl_ = slice(pos, pos + len(ii))
                    mem["F"][sl_] = F[ci[ii]]
                    mem["mfe"][sl_] = mfe_k[pp]
                    mem["mae"][sl_] = mae_k[pp]
                    mem["ev5"][sl_] = is5[ii]
                    mem["ev10"][sl_] = is10[ii]
                    mem["ev20"][sl_] = is20[ii]
                    mem["ts"][sl_] = base_ts + ci[ii] * 60
                    mem["sym"][sl_] = si
                    mem["turn"][sl_] = to60[ci[ii]]
                    for nm, kk2 in (("f5", 5), ("f15", 15), ("f30", 30)):
                        j = ci[ii] + kk2
                        outv = np.full(len(ii), np.nan)
                        mm = j < L
                        outv[mm] = (gc[j[mm]] / gc[ci[ii][mm]] - 1.0) * 100.0
                        mem[nm][sl_] = outv
                    for nmb in ("bench30", "bench45", "bench60"):
                        mem[nmb][sl_] = bench_ci[nmb][ii]
                    for pk in PKEYS:
                        mem[pk][sl_] = polk[pk][fpp]
                    pos += len(ii)
                    st["test_rows"] += len(ii)

            sel_k = sel[ksel]
            te_k = te[ksel]
            write_rows(sel_k, True)
            write_rows(te_k, False)
        if si % 600 == 0:
            print(f"    ..{code} {si}/{len(syms)} 후보 {st['cand']:,} {time.time()-t0:.0f}s", flush=True)

    conn.close()
    train = {k: np.concatenate(v) for k, v in tr.items()} if tr["F"] else None
    return dict(st=st, train=train, mem=mem, upto=pos, elapsed=time.time() - t0,
                nsyms=len(syms), next_index=si_stop, stopped=si_stop < len(syms))


# ── 평가 ─────────────────────────────────────────────────────────────────────
def cond_mask(F, conds):
    m = np.ones(F.shape[0], bool)
    for f, op, thr in conds:
        col = F[:, f]
        ok = (col >= thr) if op == ">=" else (col <= thr)
        ok &= ~np.isnan(col)
        m &= ok
        if not m.any():
            break
    return m


def evaluate(mask, net, w):
    if not mask.any():
        return None
    ww, nn = w[mask], net[mask]
    sw = float(ww.sum())
    if sw <= 0:
        return None
    if not np.isfinite(nn).all():
        fin = np.isfinite(nn)
        if not fin.any():
            return None
        ww, nn = ww[fin], nn[fin]
        sw = float(ww.sum())
    mean = float((ww * nn).sum() / sw)
    var = float((ww * (nn - mean) ** 2).sum() / sw)
    neff = sw * sw / float((ww * ww).sum())
    se = math.sqrt(max(var, 1e-9) / max(neff, 1e-9))
    return dict(n=int(mask.sum()), n_eff=round(neff, 1), ev=round(mean, 4),
                lcb=round(mean - 1.0 * se, 4),
                win=round(float((ww * (nn > 0)).sum() / sw), 4))


def discover(A, B, min_trades, log=print, netkey="fix30", mask_a=None, mask_b=None, tag=""):
    """Train A에서 조건을 발굴하고 Train B로 1차 차단한다. mask_*가 주어지면 그 부분집합(2단 후보군) 안에서만 탐색."""
    def sub(D, m):
        return D if m is None else {k: D[k][m] for k in D}
    AA, BB = sub(A, mask_a), sub(B, mask_b)
    if AA["F"].shape[0] < 50 or BB["F"].shape[0] < 50:
        log(f"    {tag}표본 부족(A {AA['F'].shape[0]}, B {BB['F'].shape[0]}) — 탐색 생략")
        return [], dict(tested=0, a_passed=0, b_passed=0, base_A=None, base_B=None, note="표본 부족")
    FA, nA, wA, eA = AA["F"], AA[netkey], AA["w"], AA["ev5"]
    FB, nB, wB = BB["F"], BB[netkey], BB["w"]
    feats = [i for i, k in enumerate(FKEYS)
             if k not in SEARCH_SKIP and np.nanstd(FA[:, i]) > 0 and np.nanstd(FB[:, i]) > 0]
    pool, seen = [], set()
    for f in feats:
        vals = FA[eA, f]
        vals = vals[np.isfinite(vals)]
        if len(vals) < 20:
            continue
        for t in np.unique(np.percentile(vals, [10, 25, 50, 75, 90])):
            for op in (">=", "<="):
                c = (f, op, float(t))
                if c not in seen:
                    seen.add(c)
                    pool.append(c)
    log(f"    {tag}후보 조건 {len(pool)}개 / 탐색 피처 {len(feats)}개")

    def add(rule, c):
        return tuple(sorted(rule + (c,)))

    best = {}
    baseA_ev = (evaluate(np.ones(len(nA), bool), nA, wA) or {}).get("ev", 0.0)
    for c in pool:
        best[(c,)] = evaluate(cond_mask(FA, (c,)), nA, wA)
    scored = [(v["lcb"], k) for k, v in best.items() if v and v["n_eff"] >= min_trades]
    if not scored:
        log("    A구간 조건 없음")
        return [], dict(tested=len(best), a_passed=0, b_passed=0, base_A=baseA_ev, base_B=None)
    scored.sort(key=lambda x: -x[0])
    beam = [k for _, k in scored[:14]]
    log(f"    {tag}A구간 1차 상위 {scored[0][1]} lcbA={scored[0][0]:.2f} n_eff={best[scored[0][1]]['n_eff']}")

    for depth in (2, 3):
        nxt = []
        for rule in beam:
            used = {c[0] for c in rule}
            for c in pool:
                if c[0] in used:
                    continue
                nr = add(rule, c)
                if nr in best:
                    continue
                v = evaluate(cond_mask(FA, nr), nA, wA)
                best[nr] = v
                if v and v["n_eff"] >= min_trades:
                    nxt.append((v["lcb"], nr))
        nxt.sort(key=lambda x: -x[0])
        beam = [k for _, k in nxt[:14]]
        log(f"    {tag}depth{depth}: A통과 {len(nxt)}개" + (f", 최고 lcbA {nxt[0][0]:.2f}" if nxt else ""))
        if not nxt:
            break

    cands = sorted(((best[k]["lcb"], k) for k in best
                    if best[k] and best[k]["n_eff"] >= min_trades), key=lambda x: -x[0])
    baseB = evaluate(np.ones(len(BB[netkey]), bool), BB[netkey], BB["w"])
    baseB_ev = baseB["ev"] if baseB else 0.0
    checked = []
    for lcbA, rule in cands[:400]:
        vb = evaluate(cond_mask(FB, rule), nB, wB)
        if not vb or vb["n_eff"] < 30:
            continue
        seB = max(vb["ev"] - vb["lcb"], 1e-6)
        if vb["ev"] - baseB_ev < max(0.10, 1.5 * seB):
            continue
        checked.append((min(lcbA, vb["lcb"]), lcbA, vb, rule))
    checked.sort(key=lambda x: -x[0])
    log(f"    {tag}B검증 통과 {len(checked)}개 (B 기준선 EV {baseB_ev:+.2f})")
    return ([(best[r], vb, r) for _, _, vb, r in checked],
            dict(tested=len(best), a_passed=len(cands), b_passed=len(checked),
                 base_A=baseA_ev, base_B=baseB_ev))


def sim_core(mem, mask, upto, cooldown=W_SURGE * 60):
    idx = np.where(mask[:upto])[0]
    if len(idx) == 0:
        return np.zeros(0, int)
    sym = np.asarray(mem["sym"][:upto]); ts = np.asarray(mem["ts"][:upto])
    return dedupe_fast(ts, sym, idx, cooldown)


def stats_of(net, k, mem, upto, day_base=None, bench_key=None, with_path=False):
    if len(k) == 0:
        return dict(n=0)
    net = np.asarray(net, dtype=np.float64)
    gains = net[net > 0].sum(); losses = -net[net < 0].sum()
    se = float(net.std(ddof=1) / math.sqrt(len(net))) if len(net) > 1 else float("nan")
    out = dict(n=int(len(k)), win=round(float((net > 0).mean()), 4),
               ev=round(float(net.mean()), 4), med=round(float(np.median(net)), 4),
               se=round(se, 4) if np.isfinite(se) else None,
               t=round(float(net.mean() / se), 2) if np.isfinite(se) and se > 0 else None,
               pf=round(float(gains / losses), 3) if losses > 0 else None)
    ts = np.asarray(mem["ts"][:upto])[k]
    dd = (ts + 32400) // 86400
    by_day = {}
    for d in np.unique(dd):
        mm = dd == d
        by_day[str(int(d))] = dict(n=int(mm.sum()), ev=round(float(net[mm].mean()), 3),
                                   win=round(float((net[mm] > 0).mean()), 3))
    out["by_day"] = by_day
    out["pos_days"] = int(sum(1 for v in by_day.values() if v["ev"] > 0))
    out["days"] = len(by_day)
    if day_base:
        base_arr = np.array([day_base.get(str(int(d)), 0.0) for d in dd])
        out["excess_ev"] = round(float((net - base_arr).mean()), 4)
        out["pos_ex_days"] = int(sum(1 for d in np.unique(dd)
                                     if float((net[dd == d] - day_base.get(str(int(d)), 0.0)).mean()) > 0))
    if bench_key is not None:
        b = np.asarray(mem[bench_key][:upto], dtype=np.float64)[k]
        okb = np.isfinite(b)
        out["excess_mkt"] = round(float((net[okb] - b[okb]).mean()), 4) if okb.sum() > 0 else None
        out["bench_ev"] = round(float(np.nanmean(b)), 3) if okb.any() else None
    if with_path:
        mfe = np.asarray(mem["mfe"][:upto], dtype=np.float64)[k]
        mae = np.asarray(mem["mae"][:upto], dtype=np.float64)[k]
        out.update(mfe_p50=round(float(np.nanmedian(mfe)), 2),
                   mfe_p75=round(float(np.nanpercentile(mfe, 75)), 2),
                   mfe_p90=round(float(np.nanpercentile(mfe, 90)), 2),
                   mfe_max=round(float(np.nanmax(mfe)), 2),
                   mae_p50=round(float(np.nanmedian(mae)), 2),
                   mae_p10=round(float(np.nanpercentile(mae, 10)), 2),
                   big5=round(float((net >= TP).mean()), 4),
                   big10=round(float((mfe >= 10).mean()), 4))
    return out


def simulate(mem, mask, upto, netkey="fix30", cooldown=W_SURGE * 60, days=None,
             day_base=None, bench_key=None, with_path=True):
    k = sim_core(mem, mask, upto, cooldown)
    if len(k) == 0:
        return dict(n=0)
    net = np.asarray(mem[netkey][:upto], dtype=np.float64)[k]
    return stats_of(net, k, mem, upto, day_base=day_base, bench_key=bench_key, with_path=with_path)


def simulate_multi(mem, mask, upto, pkeys=None, day_bases=None, with_path=True):
    """같은 마스크에 대해 정책 9종을 한 번의 중복제거로 채점한다."""
    pkeys = pkeys or PKEYS
    k = sim_core(mem, mask, upto)
    out = {}
    if len(k) == 0:
        return {pk: dict(n=0) for pk in pkeys}
    for pk in pkeys:
        net = np.asarray(mem[pk][:upto], dtype=np.float64)[k]
        out[pk] = stats_of(net, k, mem, upto,
                           day_base=(day_bases or {}).get(pk),
                           bench_key=f"bench{PHOR[pk]}", with_path=with_path)
    return out


def pick_exit(B, maskB, min_eff, pkeys=None):
    """Train B에서 청산 정책을 고른다(Test는 보지 않는다)."""
    pkeys = pkeys or PKEYS
    table = {}
    best = None
    for pk in pkeys:
        v = evaluate(maskB, B[pk], B["w"])
        table[pk] = v
        if v and v["n_eff"] >= min_eff:
            if best is None or v["ev"] > best[1]["ev"]:
                best = (pk, v)
    return best, table


def build_score_model(A, log=print, key="ev5"):
    """Train A에서만 피처별 효과크기(중앙값 차이/대조군 표준편차)를 구해 가중 z-score 모델 생성."""
    FA = A["F"]
    ev, ctrl = A[key].astype(bool), ~A[key].astype(bool)
    model = []
    for i, k in enumerate(FKEYS):
        a = FA[ev, i]; b = FA[ctrl, i]
        a = a[np.isfinite(a)]; b = b[np.isfinite(b)]
        if len(a) < 20 or len(b) < 200 or np.nanstd(FA[:, i]) == 0:
            continue
        mu, sd = float(np.mean(b)), float(np.std(b))
        if sd <= 1e-9:
            continue
        d = (float(np.median(a)) - float(np.median(b))) / sd
        if abs(d) < 0.05:
            continue
        model.append([k, i, mu, sd, float(np.clip(d, -2.0, 2.0))])
    tot = sum(abs(m[4]) for m in model) or 1.0
    for m in model:
        m[4] = m[4] / tot
    log(f"    점수모델 피처 {len(model)}개")
    return model


def build_ev_model(A, log=print, key="fix30", lam=2.0):
    """Train A에서 가중 리지회귀로 '기대수익' 모델을 적합한다(상승 방향까지 학습)."""
    feats = [i for i, k in enumerate(FKEYS) if k not in EV_SKIP and np.nanstd(A["F"][:, i]) > 0]
    FA = A["F"][:, feats].astype(np.float64)
    mu = np.array([np.nanmean(FA[:, j]) if np.isfinite(FA[:, j]).any() else 0.0
                   for j in range(FA.shape[1])])
    sd = np.array([np.nanstd(FA[:, j]) if np.isfinite(FA[:, j]).any() else 1.0
                   for j in range(FA.shape[1])])
    sd[sd <= 1e-9] = 1.0
    Z = (FA - mu) / sd
    Z = np.nan_to_num(Z, nan=0.0, posinf=0.0, neginf=0.0)
    y = np.asarray(A[key], dtype=np.float64)
    w = np.asarray(A["w"], dtype=np.float64)
    ok = np.isfinite(y)
    Z, y, w = Z[ok], y[ok], w[ok]
    ybar = float((w * y).sum() / w.sum())
    Xw = Z * w[:, None]
    A_ = Xw.T @ Z + lam * np.eye(Z.shape[1])
    b_ = Xw.T @ (y - ybar)
    beta = np.linalg.solve(A_, b_)
    log(f"    EV모델 β 상위: " + ", ".join(
        f"{FKEYS[feats[j]]}{beta[j]:+.2f}" for j in np.argsort(-np.abs(beta))[:6]))
    return dict(feats=feats, mu=mu, sd=sd, beta=beta)


def ev_score(F, m):
    Z = (F[:, m["feats"]].astype(np.float64) - m["mu"]) / m["sd"]
    Z = np.nan_to_num(Z, nan=0.0, posinf=0.0, neginf=0.0)
    return Z @ m["beta"]


def score_of(F, model):
    s = np.zeros(F.shape[0], np.float32)
    for k, i, mu, sd, w in model:
        z = np.clip((F[:, i] - mu) / sd, -3, 3)
        s += np.where(np.isnan(z), 0.0, z).astype(np.float32) * w
    return s


def _vs_gen1(g1_best, g16_pick, g16_robust=None):
    """1세대(gen15) 최고 규칙 vs 2세대(gen16) 최고 조합의 OOS 비교.

    gen16_best = Train B로 고른 최고 조합(주 판정), gen16_robust = 그중 Test 표본 100건 이상(참고).
    """
    out = dict(gen15_best_rule=(g1_best or {}).get("conditions"),
               gen15_test30=(g1_best or {}).get("test30"),
               gen15_test_tpsl=(g1_best or {}).get("test_tpsl"),
               gen16_best=None, gen16_robust=None, delta=None)

    def brief(c):
        t = (c or {}).get("test") or {}
        if not t:
            return None
        return dict(name=c["name"], exit=c["exit"], n=t.get("n"), win=t.get("win"),
                    ev=t.get("ev"), pf=t.get("pf"), t=t.get("t"),
                    excess_mkt=t.get("excess_mkt"))

    out["gen16_best"] = brief(g16_pick)
    out["gen16_robust"] = brief(g16_robust)
    g1 = None
    if g1_best:
        cands = [v for v in (g1_best.get("test30"), g1_best.get("test_tpsl")) if v]
        g1 = max(cands, key=lambda v: v.get("ev", -99)) if cands else None
    if g1:
        out["gen15_best_ev"] = g1.get("ev")
        out["gen15_best_win"] = g1.get("win")
        b = out["gen16_best"]
        if b:
            out["delta"] = dict(ev=round(float((b.get("ev") or 0) - g1.get("ev", 0)), 3),
                                win=round(float((b.get("win") or 0) - g1.get("win", 0)), 3),
                                basis="gen16_best − gen15_best")
    return out


def _n(x, p=2):
    return "n/a" if x is None else f"{x:+.{p}f}"


def cond_list(rule):
    return [dict(feature=FKEYS[f], label=FLABEL[FKEYS[f]], op=op, thr=round(thr, 4))
            for f, op, thr in rule]


def today_base(sim_by_day):
    return {d: v["ev"] for d, v in sim_by_day.get("by_day", {}).items()}


def mask_from_rule(F, rule):
    return cond_mask(F, rule)


# ── 메인 ─────────────────────────────────────────────────────────────────────
def main(argv):
    t_start = time.time()
    args = argv[1:]
    if "--stage" in args:
        # 단계 실행기(제30차 P0-A): PENDING→…→PUBLISHED 상태머신으로 40초 단위 분할 실행
        import surge_stage
        return surge_stage.run(argv)
    regime_only = "--regime-only" in args
    markets = [a for a in args if not a.startswith("-")] or ["upbit", "kr", "us"]
    prev = {}
    if OUT_JSON.exists():
        try:
            prev = json.loads(OUT_JSON.read_text())
        except Exception:
            prev = {}
    old_markets = prev.get("markets", {})
    results = {k: v for k, v in old_markets.items()}   # 부분 재실행 시 다른 시장 결과 보존

    for code in markets:
        cfg = MARKETS[code]
        print(f"\n=== {cfg['label']}({code})", flush=True)
        dbp = market_db(code, cfg)
        conn = safe_ro.open_ro_simple(dbp)        # WAL 전환 대비(깨끗한 WAL 에서만 immutable 폴백)
        tsx = "CAST(strftime('%s', ts_utc) AS INTEGER)" if code == "upbit" else "ts_utc"
        dd = [(int(r[0]), int(r[1])) for r in conn.execute(
            f"SELECT ({tsx}+32400)/86400 AS d, count(*) FROM candles_1m GROUP BY d ORDER BY d")]
        conn.close()
        tot = sum(c for _, c in dd)
        acc, cut_day = 0, dd[-1][0] + 1
        for d_, c_ in dd:
            acc += c_
            if acc >= tot * TRAIN_FRAC:
                cut_day = d_ + 1
                break
        print(f"  일자 {dd[0][0]}~{dd[-1][0]} / Train|Test 분할일 {cut_day}", flush=True)

        R = market_regime(code, cfg)
        if "error" in R:
            results[code] = R
            continue
        if regime_only:
            print("  [regime-only] " + json.dumps(
                {k: v for k, v in R.items() if not isinstance(v, np.ndarray)}, ensure_ascii=False), flush=True)
            continue

        # 후보 memmap 상한: SURGE_CAP 우선, 없으면 직전 결과의 kept_rows × 1.6
        cap = None
        _envc = os.environ.get("SURGE_CAP")
        if _envc:
            try:
                cap = int(_envc)
            except ValueError:
                cap = None
        if cap is None:
            _kept = (((old_markets.get(code) or {}).get("data") or {}).get("kept_rows"))
            if _kept:
                cap = int(_kept * 1.6) + 5000
        res = process_market(code, cfg, cut_day, R, cap=cap)
        if "error" in res:
            results[code] = res
            continue
        st, train, mem, upto = res["st"], res["train"], res["mem"], res["upto"]
        Fte = np.asarray(mem["F"][:upto])          # Test 피처(한 번만 복사해 재사용)
        print(f"  봉 {st['bars']:,} / 후보봉 {st['cand']:,} / Train표본 {st['train_rows']:,}"
              f" / Test {st['test_rows']:,} ({res['elapsed']:.0f}s)", flush=True)
        if train is None:
            results[code] = dict(error="Train 표본 없음")
            del res; gc.collect(); continue

        te5 = np.asarray(mem["ev5"][:upto]).astype(bool)
        te10 = np.asarray(mem["ev10"][:upto]).astype(bool)
        te20 = np.asarray(mem["ev20"][:upto]).astype(bool)
        te_ts = np.asarray(mem["ts"][:upto]); te_sym = np.asarray(mem["sym"][:upto])
        ev_stats = dict(
            train_5=len(dedupe_fast(train["ts"], train["sym"], np.where(train["ev5"])[0], W_SURGE * 60)),
            train_10=len(dedupe_fast(train["ts"], train["sym"], np.where(train["ev10"])[0], W_SURGE * 60)),
            train_20=len(dedupe_fast(train["ts"], train["sym"], np.where(train["ev20"])[0], W_SURGE * 60)),
            test_5=len(dedupe_fast(te_ts, te_sym, np.where(te5)[0], W_SURGE * 60)),
            test_10=len(dedupe_fast(te_ts, te_sym, np.where(te10)[0], W_SURGE * 60)),
            test_20=len(dedupe_fast(te_ts, te_sym, np.where(te20)[0], W_SURGE * 60)),
            test_5_bars=int(te5.sum()), test_10_bars=int(te10.sum()))
        print(f"  급등 이벤트(중복제거) Train +5% {ev_stats['train_5']:,} / +10% {ev_stats['train_10']:,}"
              f" | Test +5% {ev_stats['test_5']:,} / +10% {ev_stats['test_10']:,}", flush=True)

        # ── 기준선: 모든 후보 진입 × 청산 정책 9종 ──
        allmask = np.ones(upto, bool)
        k_all = sim_core(mem, allmask, upto)
        base_by_pol = {}
        for pk in PKEYS:
            net = np.asarray(mem[pk][:upto], dtype=np.float64)[k_all]
            base_by_pol[pk] = stats_of(net, k_all, mem, upto, bench_key=f"bench{PHOR[pk]}", with_path=True)
            # 일별 기준선(초과수익용)
            base_by_pol[pk]["_day"] = {d: v["ev"] for d, v in base_by_pol[pk]["by_day"].items()}
        day_bases = {pk: base_by_pol[pk]["_day"] for pk in PKEYS}
        base_clean = {pk: {k: v for k, v in base_by_pol[pk].items() if k != "_day"} for pk in PKEYS}
        b_test = base_clean["fix30"]
        print("  기준선(전 후보 진입, 정책별): " + " | ".join(
            f"{pk} {_n(base_by_pol[pk].get('ev'))}(승{(base_by_pol[pk].get('win') or 0)*100:.0f}%)"
            for pk in PKEYS), flush=True)

        # 특징 역추적
        Ftr = train["F"]; ev_m = train["ev5"]; ctrl_m = ~train["ev5"]
        tops = []
        for i, k in enumerate(FKEYS):
            a = Ftr[ev_m, i]; b = Ftr[ctrl_m, i]
            a = a[np.isfinite(a)]; b = b[np.isfinite(b)]
            if len(a) < 15 or len(b) < 100:
                continue
            if np.nanstd(a) == 0 and np.nanstd(b) == 0:
                continue
            allv = np.concatenate([a, b])
            uniq, inv, cnts = np.unique(allv, return_inverse=True, return_counts=True)
            cum = np.cumsum(cnts)
            avg = cum - (cnts - 1) / 2.0
            ranks = avg[inv]
            auc = (ranks[:len(a)].sum() - len(a) * (len(a) + 1) / 2) / (len(a) * len(b))
            tops.append(dict(key=k, label=FLABEL[k], auc=round(float(auc), 3),
                             eff=round(float(2 * auc - 1), 3),
                             med_ev=round(float(np.median(a)), 3),
                             med_ctrl=round(float(np.median(b)), 3)))
        tops.sort(key=lambda d: -abs(d["eff"]))
        print("  특징: " + ", ".join(f"{t['key']}{t['eff']:+.2f}" for t in tops[:10]), flush=True)

        baseA = evaluate(np.ones(len(train["fix30"]), bool), train["fix30"], train["w"])
        base_ctrl = evaluate(ctrl_m, train["fix30"], train["w"])
        base_ev = evaluate(ev_m, train["fix30"], train["w"])

        # Train A/B 시간분할
        order = np.argsort(train["ts"], kind="mergesort")
        cutpos = int(len(order) * 0.6)
        A = {k: train[k][order[:cutpos]] for k in train}
        B = {k: train[k][order[cutpos:]] for k in train}
        print(f"  Train A {len(A['ts']):,} / B {len(B['ts']):,}", flush=True)

        # Train A에서 청산 정책 선택(Test 미열람) → 규칙 탐색 목적함수
        polA = {pk: evaluate(np.ones(len(A["ts"]), bool), A[pk], A["w"]) for pk in PKEYS}
        disc_pk = max([pk for pk in PKEYS if polA[pk]], key=lambda pk: polA[pk]["ev"])
        print(f"  Train A 청산 정책 최고: {disc_pk} {polA[disc_pk]['ev']:+.2f}"
              f" (다른 정책 대비) → 규칙 탐색 목적함수로 사용", flush=True)

        # ── 규칙 탐색(1단) ──
        print("  [1단] 규칙 탐색..(A발굴→B검증)", flush=True)
        cands, search_stats = discover(A, B, cfg["min_trades"], netkey=disc_pk, tag="1단 ")
        print(f"  1단 B검증 통과 규칙 {len(cands)}개", flush=True)

        def eval_combo_test(mask_te, src):
            """Test 채점: 정책 9종 전부 + Train B에서 고른 정책."""
            mb = mask_from_rule(B["F"], src) if src is not None else np.ones(len(B["ts"]), bool)
            best, table = pick_exit(B, mb, max(8, cfg["min_trades"] // 3))
            mt = mask_te
            sims = simulate_multi(mem, mt, upto, day_bases=day_bases)
            chosen = best[0] if best else None
            table_t = {pk: (None if table[pk] is None else
                            dict(n=table[pk]["n"], n_eff=table[pk]["n_eff"],
                                 ev=table[pk]["ev"], win=table[pk]["win"],
                                 lcb=table[pk]["lcb"]))
                       for pk in PKEYS}
            return dict(chosen_exit=chosen, trainB_exit_table=table_t,
                        chosen_trainB=(table_t.get(chosen) if chosen else None),
                        test_by_policy=sims,
                        test=(sims.get(chosen) if chosen else None))

        stage1 = []
        seen = []
        for rA, rB, rule in cands:
            if len(stage1) >= 4:
                break
            fset = frozenset(f for f, _, _ in rule)
            if any(len(fset & s) >= max(2, len(fset) - 1) for s in seen):
                continue
            mt = mask_from_rule(Fte, rule)
            if mt.sum() < 30:
                continue
            ev = eval_combo_test(mt, rule)
            if not ev["test"] or ev["test"]["n"] < 20:
                continue
            cap5 = float((mt & te5).sum()) / max(int(te5.sum()), 1)
            stage1.append(dict(
                stage=1, rank=len(stage1) + 1, conditions=cond_list(rule),
                trainA=dict(n=rA["n"], n_eff=rA["n_eff"], ev=rA["ev"], win=rA["win"]),
                trainB=dict(n=rB["n"], n_eff=rB["n_eff"], ev=rB["ev"], win=rB["win"], lcb=rB["lcb"]),
                chosen_exit=ev["chosen_exit"],
                trainB_chosen_ev=(ev["chosen_trainB"] or {}).get("ev"),
                trainB_exit_ev={pk: (v or {}).get("ev") for pk, v in ev["trainB_exit_table"].items()},
                test=ev["test"], test_by_policy=ev["test_by_policy"],
                test30=ev["test_by_policy"].get("fix30"),
                test_tpsl=ev["test_by_policy"].get("tp5_sl3_60"),
                test_capture5=round(cap5, 3)))
            seen.append(fset)

        # ── 2세대 1: 급등 지문 점수 후보군(2단 구조 1단계) ──
        model = build_score_model(A)
        scA = score_of(A["F"], model); scB = score_of(B["F"], model)
        scT = score_of(Fte, model)
        pool_info = []
        for pct in (1, 2, 5):
            thr = float(np.percentile(scA, 100 - pct))
            mA, mB, mT = scA >= thr, scB >= thr, scT >= thr
            sM = simulate_multi(mem, mT, upto, day_bases=day_bases)
            pool_info.append(dict(
                pct=pct, thresh=round(thr, 4),
                test_rows=int(mT.sum()), test_trades=sM["fix30"]["n"],
                surge_rate=round(float((mT & te5).sum() / max(mT.sum(), 1)), 4),
                capture5=round(float((mT & te5).sum() / max(int(te5.sum()), 1)), 3),
                fix30=dict(n=sM["fix30"]["n"], ev=sM["fix30"]["ev"], win=sM["fix30"]["win"],
                           excess_mkt=sM["fix30"].get("excess_mkt")),
                tp5_sl3_60=dict(n=sM["tp5_sl3_60"]["n"], ev=sM["tp5_sl3_60"]["ev"],
                                win=sM["tp5_sl3_60"]["win"],
                                excess_mkt=sM["tp5_sl3_60"].get("excess_mkt")),
                trainA_rows=int(mA.sum()), trainB_rows=int(mB.sum()),
                trainB_base_ev=(evaluate(mB, B[disc_pk], B["w"]) or {}).get("ev")))
        print("  2단 후보군(Test): " + " | ".join(
            f"상위{p['pct']}% 급등률{p['surge_rate']*100:.1f}% 포착{p['capture5']*100:.0f}%"
            f" fix30 {_n(p['fix30']['ev'])}" for p in pool_info), flush=True)

        # ── 2단: 후보군 안에서만 2차 트리거 탐색 ──
        stage2 = []
        pool_min = max(12, cfg["min_trades"] // 3)
        for pct in (2, 5):
            thr = float(np.percentile(scA, 100 - pct))
            mA, mB = scA >= thr, scB >= thr
            print(f"  [2단] 상위 {pct}% 후보군 안 2차 트리거 탐색(A {int(mA.sum()):,} / B {int(mB.sum()):,})", flush=True)
            c2, s2 = discover(A, B, pool_min, netkey=disc_pk, mask_a=mA, mask_b=mB, tag=f"2단{pct}% ")
            for rA, rB, rule in c2[:3]:
                mt = mask_from_rule(Fte, rule) & (scT >= thr)
                if mt.sum() < 10:
                    continue
                ev = eval_combo_test(mt, rule)
                if not ev["test"] or ev["test"]["n"] < 8:
                    continue
                stage2.append(dict(
                    stage=2, pool_pct=pct, pool_thr=round(thr, 4), rank=len(stage2) + 1,
                    conditions=cond_list(rule),
                    trainA=dict(n=rA["n"], n_eff=rA["n_eff"], ev=rA["ev"], win=rA["win"]),
                    trainB=dict(n=rB["n"], n_eff=rB["n_eff"], ev=rB["ev"], win=rB["win"], lcb=rB["lcb"]),
                    chosen_exit=ev["chosen_exit"],
                    trainB_chosen_ev=(ev["chosen_trainB"] or {}).get("ev"),
                    trainB_exit_ev={pk: (v or {}).get("ev") for pk, v in ev["trainB_exit_table"].items()},
                    test=ev["test"], test_by_policy=ev["test_by_policy"],
                    test30=ev["test_by_policy"].get("fix30"),
                    test_tpsl=ev["test_by_policy"].get("tp5_sl3_60"),
                    search=dict(tested=s2.get("tested"), a_passed=s2.get("a_passed"),
                                b_passed=s2.get("b_passed"), base_B=s2.get("base_B"))))

        # ── 2세대 2: 시장 방향 필터 진단 + 최고 규칙 위 오버레이 ──
        regime_diag = []
        for feat, buckets in (("mkt_breadth30", [(0.0, 0.30), (0.30, 0.45), (0.45, 0.60), (0.60, 1.01)]),
                              ("mkt_medret30", [(-100.0, -1.0), (-1.0, -0.3), (-0.3, 0.0),
                                                (0.0, 0.3), (0.3, 100.0)])):
            col = np.asarray(Fte[:, FIDX[feat]], dtype=np.float32)
            for lo, hi in buckets:
                m = (col >= lo) & (col < hi)
                if m.sum() < 50:
                    continue
                s30 = simulate(mem, m, upto, "fix30", day_base=day_bases["fix30"], bench_key="bench30")
                s5 = simulate(mem, m, upto, "tp5_sl3_60", day_base=day_bases["tp5_sl3_60"],
                              bench_key="bench60")
                regime_diag.append(dict(feature=feat, lo=lo, hi=hi, rows=int(m.sum()),
                                        fix30=dict(n=s30.get("n"), ev=s30.get("ev"),
                                                   win=s30.get("win"), t=s30.get("t"),
                                                   excess_mkt=s30.get("excess_mkt")),
                                        tp5_sl3_60=dict(n=s5.get("n"), ev=s5.get("ev"),
                                                        win=s5.get("win"), t=s5.get("t"),
                                                        excess_mkt=s5.get("excess_mkt"))))
        print("  시장방향 진단: " + " | ".join(
            f"{d['feature'][:9]}[{d['lo']},{d['hi']}) ev30 {_n(d['fix30']['ev'])}"
            f"(초과{_n(d['fix30']['excess_mkt'])})" for d in regime_diag
            if d["fix30"].get("ev") is not None), flush=True)

        # 최고 규칙(1단/2단) 위에 시장 필터를 얹어보는 오버레이 검증 (문턱은 Train B에서 선택)
        overlay = []
        best_rules = [("1단#" + str(r["rank"]), r) for r in stage1[:2]] + \
                     [("2단" + str(r["pool_pct"]) + "%#" + str(r["rank"]), r) for r in stage2[:2]]
        for nm, r in best_rules:
            rule = tuple((FIDX[c["feature"]], c["op"], float(c["thr"])) for c in r["conditions"])
            base_mt = mask_from_rule(Fte, rule)
            mB0 = mask_from_rule(B["F"], rule)
            base_sim = simulate(mem, base_mt, upto, r["chosen_exit"],
                                day_base=day_bases[r["chosen_exit"]],
                                bench_key=f"bench{PHOR[r['chosen_exit']]}")
            best_ov = None
            colB = B["F"][:, FIDX["mkt_breadth30"]]
            colT = np.asarray(Fte[:, FIDX["mkt_breadth30"]], dtype=np.float32)
            for q in (30, 50, 70):
                t_ = float(np.nanpercentile(A["F"][:, FIDX["mkt_breadth30"]], q))
                mB = mB0 & (colB >= t_)
                if mB.sum() < 10:
                    continue
                v = evaluate(mB, B[r["chosen_exit"]], B["w"])
                if v and v["n_eff"] >= 8 and (best_ov is None or v["ev"] > best_ov[1]["ev"]):
                    best_ov = ((q, t_), v)
            if best_ov is None:
                continue
            (q, t_), vB = best_ov
            mt = base_mt & (colT >= t_)
            s = simulate(mem, mt, upto, r["chosen_exit"], day_base=day_bases[r["chosen_exit"]],
                         bench_key=f"bench{PHOR[r['chosen_exit']]}")
            overlay.append(dict(rule=nm, exit=r["chosen_exit"], breadth_q=q, breadth_thr=round(t_, 4),
                                trainB=dict(n=vB["n"], n_eff=vB["n_eff"], ev=vB["ev"]),
                                test_no_filter=base_sim, test_with_filter=s))
        print("  시장필터 오버레이: " + " | ".join(
            f"{o['rule']} 필터없음 {_n(o['test_no_filter'].get('ev'))}→필터 {_n(o['test_with_filter'].get('ev'))}"
            f"(n {o['test_no_filter'].get('n')}→{o['test_with_filter'].get('n')})" for o in overlay),
            flush=True)

        # ── EV 리지모델(참고: 돈의 방향까지 학습) ──
        evm = build_ev_model(A, key=disc_pk)
        scB_ev = ev_score(B["F"], evm)
        scT_ev = ev_score(np.asarray(mem["F"][:upto]), evm)
        ev_dec = []
        for lbl, pct in (("상위1%", 99), ("상위5%", 95), ("상위10%", 90), ("상위20%", 80), ("하위20%", 20)):
            if lbl.startswith("하위"):
                m = scT_ev <= np.percentile(scT_ev, pct)
            else:
                m = scT_ev >= np.percentile(scT_ev, pct)
            sM = simulate_multi(mem, m, upto, pkeys=["fix30", "tp5_sl3_60"], day_bases=day_bases,
                                with_path=False)
            ev_dec.append(dict(bucket=lbl, trades=sM["fix30"]["n"], ev30=sM["fix30"]["ev"],
                               win30=sM["fix30"]["win"], excess_mkt30=sM["fix30"].get("excess_mkt"),
                               ev_tpsl=sM["tp5_sl3_60"]["ev"],
                               surge_rate=round(float((m & te5).sum() / max(m.sum(), 1)), 4),
                               capture=round(float((m & te5).sum() / max(int(te5.sum()), 1)), 3)))
        print("  EV모델 분위(Test): " + " | ".join(
            f"{d['bucket']} EV30{_n(d['ev30'])}(초과{_n(d['excess_mkt30'])})" for d in ev_dec), flush=True)

        # ── 직전 세대 규칙 재평가(자가발전 연속성) ──
        old_eval = []
        for om in old_markets.get(code, {}).get("rules", []):
            try:
                rule = tuple((FIDX[c["feature"]], c["op"], float(c["thr"])) for c in om["conditions"])
            except Exception:
                continue
            tm = mask_from_rule(Fte, rule)
            s_now = simulate_multi(mem, tm, upto, day_bases=day_bases)

            def _sn(pk):
                # 규칙이 아무 후보도 맞히지 못하면 simulate_multi 가 dict(n=0) 만 돌려준다
                return s_now.get(pk) or {}
            mB_r = mask_from_rule(B["F"], rule)
            bestB, tabB = pick_exit(B, mB_r, max(8, cfg["min_trades"] // 3))
            best_g16 = bestB[0] if bestB else None
            old_eval.append(dict(conditions=om["conditions"],
                                 gen15_test30=om.get("test30"), gen15_test_tpsl=om.get("test_tpsl"),
                                 gen16_by_policy={pk: dict(n=_sn(pk).get("n"), ev=_sn(pk).get("ev"),
                                                           win=_sn(pk).get("win"),
                                                           excess_mkt=_sn(pk).get("excess_mkt"),
                                                           t=_sn(pk).get("t")) for pk in PKEYS},
                                 gen16_best_exit_on_trainB=best_g16,
                                 gen16_best=dict(n=_sn(best_g16).get("n"), ev=_sn(best_g16).get("ev"),
                                                 win=_sn(best_g16).get("win"),
                                                 excess_mkt=_sn(best_g16).get("excess_mkt"),
                                                 t=_sn(best_g16).get("t")) if best_g16 else None))

        # ── 세대 내 최종 후보 비교 & 선택 (Train B 기준, Test는 보고용) ──
        cand_rows = []
        for r in stage1:
            cand_rows.append(dict(kind="1단", name=f"1단#{r['rank']}", conditions=r["conditions"],
                                  exit=r["chosen_exit"],
                                  trainB_ev=r.get("trainB_chosen_ev"), trainB_n_eff=r["trainB"]["n_eff"],
                                  test=r["test"]))
        for r in stage2:
            cand_rows.append(dict(kind="2단", name=f"2단{r['pool_pct']}%#{r['rank']}",
                                  conditions=r["conditions"], exit=r["chosen_exit"],
                                  trainB_ev=r.get("trainB_chosen_ev"), trainB_n_eff=r["trainB"]["n_eff"],
                                  test=r["test"]))
        for pk in PKEYS:
            cand_rows.append(dict(kind="정책만", name=f"필터없음·{pk}", conditions=[], exit=pk,
                                  trainB_ev=None, trainB_n_eff=None, test=base_clean[pk]))
        for o in overlay:
            cand_rows.append(dict(kind="시장필터", name=f"{o['rule']}+시장폭>={o['breadth_thr']}",
                                  conditions=[], exit=o["exit"],
                                  trainB_ev=o["trainB"]["ev"], trainB_n_eff=o["trainB"]["n_eff"],
                                  test=o["test_with_filter"]))
        # 선택: Train B 기대값 최고(단, Train B 유효표본 최소선 통과) → Test 수치를 그대로 보고
        sel_min_eff = max(20, cfg["min_trades"] // 2)
        eligible = [c for c in cand_rows if c["trainB_ev"] is not None and c["test"]
                    and (c["trainB_n_eff"] or 0) >= sel_min_eff]
        eligible.sort(key=lambda c: -c["trainB_ev"])
        best_pick = eligible[0] if eligible else None
        robust = [c for c in eligible if (c["test"].get("n") or 0) >= 100]
        best_robust = robust[0] if robust else None
        best_test_pick = None
        tt = [c for c in cand_rows if c["test"] and c["test"].get("t") is not None]
        if tt:
            best_test_pick = max(tt, key=lambda c: c["test"]["ev"])

        # 1세대 기록(이전 JSON) 스냅샷
        g1 = old_markets.get(code, {})
        g1_rules = g1.get("rules", [])
        g1_best = None
        if g1_rules:
            g1_best = dict(conditions=g1_rules[0]["conditions"],
                           test30=g1_rules[0].get("test30"),
                           test_tpsl=g1_rules[0].get("test_tpsl"))
        v2 = dict(
            engine=ENGINE_VERSION,
            regime={k: v for k, v in R.items() if not isinstance(v, np.ndarray)},
            baseline_by_policy=base_clean,
            regime_diag=regime_diag,
            score_pool=pool_info,
            stage1=stage1,
            stage2=stage2,
            regime_overlay=overlay,
            candidates=cand_rows,
            best_by_trainB=best_pick,
            best_by_trainB_robust=best_robust,
            selection_rule=dict(min_trainB_eff=sel_min_eff,
                                note="Train B 기대값 최고를 고른다(Test 미열람). robust는 Test 표본 100건 이상 후보 중 최고."),
            best_by_test=dict(name=best_test_pick["name"], exit=best_test_pick["exit"],
                              test=best_test_pick["test"]) if best_test_pick else None,
            vs_gen1=_vs_gen1(g1_best, best_pick, best_robust),
            search_stats_1st=search_stats,
            disc_policy=dict(key=disc_pk, trainA_ev=polA[disc_pk]["ev"],
                             table={pk: (polA[pk] or {}).get("ev") for pk in PKEYS}),
            combos_evaluated_on_test=len(cand_rows),
        )
        results[code] = dict(
            label=cfg["label"], fee=cfg["fee"], min_turnover=cfg["min_turnover"],
            unit=cfg["unit"], cut_day=cut_day,
            data=dict(bars=st["bars"], symbols=st["symbols"], candidates=st["cand"],
                      train_rows=st["train_rows"], test_rows=st["test_rows"],
                      kept_rows=st["kept_rows"]),
            events=ev_stats, base_surge_rate=round(float(te5.mean()), 5),
            base_surge10_rate=round(float(te10.mean()), 5), top_features=tops[:16],
            baseline=dict(train_all=baseA, train_control=base_ctrl, train_event=base_ev,
                          test_all=b_test, by_policy=base_by_pol["fix30"]),
            post_event_path=dict(
                f5=round(float(np.nanmedian(np.asarray(mem["f5"][:upto])[te10])), 2),
                f15=round(float(np.nanmedian(np.asarray(mem["f15"][:upto])[te10])), 2),
                f30=round(float(np.nanmedian(np.asarray(mem["f30"][:upto])[te10])), 2)),
            rules=stage1, prev_generation_eval=old_eval,
            search_stats=search_stats,
            score_model=[dict(feature=m[0], label=FLABEL[m[0]], weight=round(m[4], 4),
                              mean=round(m[2], 4), sd=round(m[3], 4)) for m in model],
            ev_model=dict(
                beta={FKEYS[f]: round(float(b), 4) for f, b in zip(evm["feats"], evm["beta"])},
                deciles=ev_dec),
            gen15_snapshot=dict(best_rule=g1_best,
                                test_all=g1.get("baseline", {}).get("test_all")),
            v2=v2)
        print("  선택(Train B 최고): " + (f"{best_pick['name']} / {best_pick['exit']}"
              f" → Test n={best_pick['test']['n']} 승{best_pick['test']['win']*100:.1f}%"
              f" ev={best_pick['test']['ev']:+.2f} 초과={best_pick['test'].get('excess_mkt')}"
              f" t={best_pick['test'].get('t')}" if best_pick else "없음"), flush=True)
        del res, train, mem, A, B
        gc.collect()

    if regime_only:
        return 0
    gen = int(prev.get("generation", 0)) + 1
    out = dict(generated_at=time.strftime("%Y-%m-%d %H:%M:%S"), generation=gen,
               engine=ENGINE_VERSION,
               config=dict(W_SURGE=W_SURGE, H_TRADE=H_TRADE, DELAY=DELAY, TP=TP, SL=SL,
                           TRAIN_FRAC=TRAIN_FRAC, CTRL_STRIDE=CTRL_STRIDE,
                           entry="신호봉 종가 확인 → 5분 뒤 진입",
                           exit_policies=[dict(key=p["key"], label=p["label"]) for p in POLICIES],
                           regime=dict(breadth=REG_TURN_FRAC, min_syms=REG_MIN_SYMS)),
               features={k: FLABEL[k] for k in FKEYS}, markets=results,
               previous_generation=prev.get("generation"))
    OUT_JSON.write_text(json.dumps(out, ensure_ascii=False, indent=2))
    import shutil
    shutil.rmtree(TMPDIR, ignore_errors=True)
    print(f"\n저장 {OUT_JSON} (generation {gen}, 총 {time.time()-t_start:.0f}s)", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
