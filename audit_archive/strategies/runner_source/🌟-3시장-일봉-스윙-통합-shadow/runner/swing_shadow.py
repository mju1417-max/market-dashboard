#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""🌟 3시장 일봉 스윙 통합 Shadow — P118 4공식 전진 관측 엔진 (비거래 · AI 호출 0).

고정 규칙 (research/.p118/finalists.json 과 동일 · 이 파일에서 바꾸지 않는다)
  KR_M  r5 <= -7.5%  & rs5 >= -3.0%  & gap1 >= +1.0%   → 10거래일 · +5% 지정가 · 비용 0.25%
  KR_S  r5 <= -5.0%  & rs5 >= -5.0%  & gap1 >= +0.5%   → 10거래일 · +5% · 0.25%
  US    r5 <= -5.0%  & rs5 >= -5.0%  & gap1 >= +2.0%   → 10거래일 · +5% · 0.15%
  UP    hh60 >= -3.0% & vratio5 >= 1.6 & c_ma20 > 0 & idx_ma60 > 0 → 5거래일 · +5% · 0.45%
  US_HGB_E  P120 HGB분류 예측확률 **일별 횡단면 상위 2%**   → 10거래일 · +10% 지정가 · 0.15%   [P120 E · 전진검증]
            (research/.p120/models/p120_usd_hgb_clf.joblib · 피처 34개 ↔ lib118.compute_features 동일)

정의 (P118 lib118.py 와 동일)
  r5      = c[i]/c[i-5] - 1
  rs5     = r5 - (지수 5일 수익률)      지수: UP=KRW-BTC, KR=^KS11, US=^GSPC
  gap1    = o[i]/c[i-1] - 1
  hh60    = c[i]/max(h[i-59..i]) - 1
  vratio5 = mean(v[i-4..i]) / mean(v[i-19..i])
  c_ma20  = c[i]/mean(c[i-19..i]) - 1
  idx_ma60 = 지수/지수 60일선 - 1
진입 = 신호일 t 의 **다음 거래일 시가**. 청산 = 목표가(당일 고가 도달 시 max(시가, 목표)) 또는 H번째 봉 종가.
손절 없음(원 연구 결론). 손익은 왕복 비용 차감 후 = 순손익. 동시 5슬롯 · 종목당 자본 1/5.

R70 3팔 (2026-12-11 부착 · 기록 전용 · 승격 없음)
  KR_G1_TP11 / KR_G1_TP12 / KR_G1_TP14 — KR_G1 과 **같은 거래**를 청산 tp 만 0.11/0.12/0.14 로 바꿔 기록한다.
  진입·게이트·비용·보유는 KR_G1 과 동일하고 슬롯 대표도 KR_G1(rank 2)이라 이 3팔은 dup_symbol 이다
  (계좌·포트폴리오 영향 0, 실주문·발송 0). 팔 원장은 `_g1_sync_arms` 가 멱등 복제한다.

미래참조 금지: 신호는 t일 종가까지, t+1 봉은 확정된 시각 이후에만 쓴다(시장별 CONFIRM 상수).

P-US-PARITY-RECEIPT-02 (2026-12-12) — as-of 정직 로더/수신 게이트
  · load_series 는 as-of(기본 now) 날짜 상한을 강제하고, overlay 봉은 fetched_at <= as-of 인 것만 채택한다
    (수신시각 미상·as-of 이후 수신은 거부하고 검증된 base 원본을 남긴다).
  · _bar_complete 는 확정시각 <= cutoff, overlay 는 확정 <= 수신 <= cutoff, base 는 봉인 원본만 fallback.
  · cmd_selftest 의 parity 는 fixed(봉인 원본 창·고정 분할 → PASS/FAIL)와
    rolling drift(현재 데이터·롤링 창 → 관측 경보) 두 잣대로 나눠 판정한다.
"""
import argparse
import json
import math
import os
import sqlite3
import sys
import time
import traceback
from datetime import date, datetime, time as dtime, timedelta, timezone
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
ROOT = Path("/workspace")
P118 = ROOT / "research" / ".p118"
BASE_DB = P118 / "daily_bars.db"
FINALISTS = P118 / "finalists.json"
P118_FEAT = P118 / "feat_US.npz"          # 셀프테스트 피처 대조용(읽기 전용)
P120 = ROOT / "research" / ".p120"
P120_MODELS = P120 / "models"

VERSION = "swing_daily_shadow/v1"
TIER = "전진검증 중 · 비거래"

MARKETS = ("UP", "KR", "US")
IDX_TICKER = {"UP": "KRW-BTC", "KR": "^KS11", "US": "^GSPC"}
REF_KR = ("^KS11", "^KQ11")
REF_US = ("^GSPC", "^IXIC")

# 봉 날짜 D 의 데이터가 완전해지는 KST 시각
#  UP: 업비트 일봉 = D 09:00 ~ D+1 09:00 → D+1 09:10
#  KR: 정규장 D 15:30 마감 → D 15:50
#  US: 정규장 D 16:00 ET = D+1 05~06시 KST → D+1 07:10
CONFIRM = {"UP": ("next", 9 * 60 + 10), "KR": ("same", 15 * 60 + 50), "US": ("next", 7 * 60 + 10)}
# 증분 갱신 창(그 안에서만 네트워크). 신호 다음 거래일 시가 진입이므로 하루 여유가 있다.
WINDOW = {"UP": (9 * 60 + 15, 22 * 60 + 30), "KR": (15 * 60 + 50, 23 * 60 + 55), "US": (7 * 60 + 10, 15 * 60)}
CHUNK = {"UP": 100, "KR": 100, "US": 100}
YF_MAP = {"BRK.B": "BRK-B", "BF.B": "BF-B"}

RULES = {
    "KR_M": dict(market="KR", label="KR 급락반등 정밀", H=10, tp=0.05, cost=0.0025, rank=0,
                 conds=[("r5", "<=", -0.075), ("rs5", ">=", -0.03), ("gap1", ">=", 0.01)]),
    "KR_S": dict(market="KR", label="KR 급락반등 완화", H=10, tp=0.05, cost=0.0025, rank=1,
                 conds=[("r5", "<=", -0.05), ("rs5", ">=", -0.05), ("gap1", ">=", 0.005)]),
    "US": dict(market="US", label="US 급락반등", H=10, tp=0.05, cost=0.0015, rank=0,
               conds=[("r5", "<=", -0.05), ("rs5", ">=", -0.05), ("gap1", ">=", 0.02)]),
    "UP": dict(market="UP", label="UP 신고가 돌파", H=5, tp=0.05, cost=0.0045, rank=0,
               conds=[("hh60", ">=", -0.03), ("vratio5", ">=", 1.6), ("c_ma20", ">", 0.0),
                      ("idx_ma60", ">", 0.0)]),
    # P120 방안 E — US 일봉 확정 봉 HGB 분류 확률의 **일별 횡단면 상위 2%**(절대확률 문턱 금지).
    # 진입은 다음 거래일 시가, 청산은 P120 과 같은 10거래일·TP+10%·무손절. 체결 필터(갭>5%·락·진입봉 몸통≥25%)는
    # P120 fill_ok_daily 와 같다(filters="daily").
    "US_HGB_E": dict(market="US", label="US HGB분류 상위2%", H=10, tp=0.10, cost=0.0015, rank=1,
                     conds=[], filters="daily",
                     model=dict(key="p120_usd_hgb_clf", kind="clf", pct=2.0, lookback_bars=320,
                                target="hit_flag", label=dict(H=10, TP=0.05)),
                     p120="research/reports/p120_long_horizon_mlp_swing_20261129.md §7 E · §10",
                     p120_oos="+2.03%/건 (CI +0.71~+3.24, 470건/221일, 승률 65.1%, 상위5일 제외 +1.62%, 5슬롯 +93% MDD −30.6%)"),
    # R42 G1 — KR Vh75(WF-EXP 확장 75%p) + 코스피 종가 > 코스피 200일선 · H20 · TP+10% · 비용 0.25% · 무손절.
    # 2026-12-09 정욱님 승인(#42653)으로 전진 Shadow 등록. 규칙·문턱은 R34/R42 고정값이며 이 파일에서 바꾸지 않는다.
    "KR_G1": dict(market="KR", label="KR Vh75+KS11>MA200 (R42 G1)", H=20, tp=0.10, cost=0.0025, rank=2,
                  conds=[], custom="g1",
                  src="R42 G1(IDX_MA200) · R34 Vh75 WF-EXP — 대표일 t 종가까지 정보, t+1 시가 진입, 실주문 0",
                  oos="R42 판정창 3,194건 +1.983%/건·승률 65.25%·d +0.959%p CI[+0.440,+1.669]·10슬롯 +278.2%/MDD 11.1% "
                      "(2017~2026 · 사후 설계·승률 여유 0.25%p 취약점 병기)"),
    # R70 후속(2026-12-11 정욱님 승인) — KR G1 익절 문턱 3팔 **병기**. 신호·게이트·진입·비용·보유는 KR_G1 과
    # 같고 **청산 목표가(tp)만** 다르다. R70 10년 판정이 TP 가족 PASS 0 / CONDITIONAL 4 라 운영은 TP10 유지이고,
    # 이 3팔은 앞으로의 **순수 미래 전진 구간만** 축적하는 비거래·0원 기록 전용이다(실주문·텔레그램 0).
    # rank 를 KR_G1(2) 보다 크게 두어 슬롯 대표는 항상 KR_G1 이고, 이 3팔은 dup_symbol 로만 남는다
    # → 계좌·포트폴리오·기존 KR_G1 신호에 영향 0.
    "KR_G1_TP11": dict(market="KR", label="KR G1 R70 TP11", H=20, tp=0.11, cost=0.0025, rank=3,
                       conds=[], custom="g1", arm_of="KR_G1",
                       src="R70 §3·§4 — 짝 Δnet +0.202%p CI[+0.098,+0.298] · maxT 0.030(TP 가족 유일 유의)",
                       oos="R70 0.25% 비용 건당 +2.185%·승률 63.71%·PF 1.4941·10칸 +292.05%·엄격 MTM 17.45"),
    "KR_G1_TP12": dict(market="KR", label="KR G1 R70 TP12", H=20, tp=0.12, cost=0.0025, rank=4,
                       conds=[], custom="g1", arm_of="KR_G1",
                       src="R70 §3·§5 — 짝 Δnet +0.185%p CI[+0.013,+0.350] · maxT 0.573·argmax 0.05%(사후 선택 위험 최대)",
                       oos="R70 0.25% 비용 건당 +2.169%·승률 61.65%·PF 1.4638·10칸 +330.48%(최대)·엄격 MTM 16.20"),
    "KR_G1_TP14": dict(market="KR", label="KR G1 R70 TP14", H=20, tp=0.14, cost=0.0025, rank=5,
                       conds=[], custom="g1", arm_of="KR_G1",
                       src="R70 §3·§8 — 짝 Δnet +0.454%p CI[+0.210,+0.692] · maxT 0.066·argmax 98.65%(가장 견고한 방향)",
                       oos="R70 0.25% 비용 건당 +2.437%·승률 58.86%·PF 1.4925·10칸 +296.59%·엄격 MTM 14.79·캘마 12.53"),
}
MODEL_RULES = tuple(k for k, v in RULES.items() if v.get("model"))
G1_ARMS = tuple(k for k, v in RULES.items() if v.get("arm_of") == "KR_G1")   # R70 TP11·TP12·TP14(기록 전용)
P120_MAX_DAYS = 10         # 한 회차에 채점하는 일자 상한(밀린 경우 최근 10일부터)
P120_LOOKBACK_BARS_D = 320 # 일봉 피처 최장 창 252봉 + 여유
MAXGAP_D = 0.05            # P120 fill_ok_daily 와 같은 값
MAXBAR_D = 0.25
SLOTS = 5
WEIGHT = 1.0 / SLOTS
LOOKBACK_DAYS = 900
BASE_SEALED_TS = -1.0    # base(봉인 스냅샷) 봉의 수신시각 표식 — 원본이라 실제 수신시각이 없다(ts<0)
MATURITY_CLOSED = 25
MATURITY_DAYS = 21
COVERAGE_MIN = 0.90      # 신호일 확정 커버리지(유니버스 대비) — 미달이면 커서를 넘기지 않는다


# ------------------------------------------------------------------ 시간
def now_kst():
    return datetime.now(KST)


def confirm_time(market, dstr):
    d = date.fromisoformat(str(dstr)[:10])
    mode, mins = CONFIRM[market]
    if mode == "next":
        d = d + timedelta(days=1)
    return datetime.combine(d, dtime(mins // 60, mins % 60), KST)


def is_confirmed(market, dstr, now=None):
    return (now or now_kst()) >= confirm_time(market, dstr)


def in_window(market, now):
    lo, hi = WINDOW[market]
    m = now.hour * 60 + now.minute
    return lo <= m <= hi


def state_paths(state_dir):
    s = Path(state_dir)
    return dict(dir=s, ledger=s / "swing_shadow.json", overlay=s / "overlay.db", log=s / "tick.log",
                err=s / "runner.err", verdict=s / "verdict_pending.json",
                archive=s / "closed_archive.jsonl", selftest=s / "selftest.json",
                lock=s / "tick.lock")


def atomic_json(path, obj):
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    os.replace(tmp, p)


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
      market TEXT NOT NULL, symbol TEXT NOT NULL, date TEXT NOT NULL,
      open REAL, high REAL, low REAL, close REAL, volume REAL, value REAL,
      fetched_at TEXT, PRIMARY KEY(market, symbol, date));
    CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
    """)
    con.commit()
    return con


def _base_con():
    return sqlite3.connect("file:%s?mode=ro" % BASE_DB, uri=True, timeout=10)


def base_meta():
    con = _base_con()
    try:
        syms = {}
        mx = {}
        for mk in MARKETS:
            syms[mk] = [(r[0], r[1] or "") for r in
                        con.execute("select symbol,name from symbols where market=? order by symbol", (mk,))]
            mx[mk] = con.execute("select max(date) from bars where market=?", (mk,)).fetchone()[0]
    finally:
        con.close()
    return syms, mx


def base_through(market, mx_date, now=None):
    now = now or now_kst()
    d = date.fromisoformat(mx_date)
    for _ in range(20):
        if is_confirmed(market, d.isoformat(), now):
            return d.isoformat()
        d -= timedelta(days=1)
    return d.isoformat()


def load_series(market, overlay_con, now=None, lookback_days=LOOKBACK_DAYS, as_of=None, diag=None):
    """기준 DB + overlay 병합 → {symbol: dict(d, o,h,l,c,v,val, ts)}. overlay 가 덮는다.

    P-US-PARITY-RECEIPT-02 — as-of 정직 로더(읽기 전용):
      · **as-of 날짜 상한**: `date <= as_of`(기본 now) 밖의 봉은 싣지 않는다 → 과거 재생에 미래 봉 유입 0
      · **overlay 수신 게이트**: `fetched_at <= as_of` 인 overlay 봉만 채택한다. 수신시각 미상(ts=0)이거나
        as-of 이후 수신(미래 개정)이면 그 행은 버리고, 같은 날짜의 **검증된 base 원본**을 남긴다
        (거부된 overlay 가 base 를 가려 봉이 사라지는 일이 없다).
      · base 봉의 ts = BASE_SEALED_TS(-1) — `_bar_complete` 가 '봉인 원본'으로 판별한다.
    """
    now = now or now_kst()
    cut = as_of or now
    cut_e = cut.timestamp()
    hi = cut.date().isoformat()
    lo = (cut.date() - timedelta(days=lookback_days)).isoformat()
    rows = {}
    con = _base_con()
    try:
        for sym, ds, o, h, l, c, v, val in con.execute(
                "select symbol,date,open,high,low,close,volume,value from bars "
                "where market=? and date>=? and date<=? order by symbol,date", (market, lo, hi)):
            rows.setdefault(sym, {})[ds] = (o, h, l, c, v, val, BASE_SEALED_TS)
    finally:
        con.close()
    n_ok = n_late = n_unk = 0
    for sym, ds, o, h, l, c, v, val, fa in overlay_con.execute(
            "select symbol,date,open,high,low,close,volume,value,fetched_at from bars "
            "where market=? and date>=? and date<=? order by symbol,date", (market, lo, hi)):
        t = _epoch(fa)
        if not t:
            n_unk += 1
            continue                                   # 수신시각 미상 → 승인 금지(base 유지)
        if t > cut_e:
            n_late += 1
            continue                                   # as-of 이후 수신(미래 개정) → 거부(base 유지)
        rows.setdefault(sym, {})[ds] = (o, h, l, c, v, val, t)
        n_ok += 1
    if diag is not None:
        diag.update(as_of=cut.isoformat(timespec="seconds"), date_hi=hi, date_lo=lo,
                    base_bars=sum(len(m) for m in rows.values()), overlay_accepted=n_ok,
                    overlay_rejected_late=n_late, overlay_rejected_unknown=n_unk)
    out = {}
    for sym, mp in rows.items():
        ds = sorted(mp)
        if len(ds) < 3:
            continue
        arr = np.array([mp[d] for d in ds], dtype=float)
        out[sym] = dict(d=ds, o=arr[:, 0], h=arr[:, 1], l=arr[:, 2], c=arr[:, 3],
                        v=arr[:, 4], val=arr[:, 5], ts=arr[:, 6])
    return out


def _epoch(s):
    try:
        return datetime.fromisoformat(s).timestamp()
    except Exception:
        return 0.0


def _bar_complete(market, dstr, ts, base_last, now):
    """봉이 **as-of 시점에 실제로 확정·수신돼 있던** 데이터인가 — P-US-PARITY-RECEIPT-02 정직 게이트.

    eligible(b, cutoff):
      · 확정시각(confirm_time) > cutoff            → False  (아직 완성되지 않은 봉)
      · base 봉(ts = BASE_SEALED_TS < 0)           → dstr <= base_last 일 때만 True
                                                     (검증된 base 원본에만 fallback 허용)
      · overlay 봉 — 수신시각 미상(ts = 0/None)     → False  (언제 받았는지 모르는 봉은 승인하지 않는다)
                    — 확정 전 수신(ts < 확정시각)  → False  (미완성 봉을 받은 것)
                    — as-of 이후 수신(ts > cutoff) → False  (미래 개정)
                    — 그 외                       → True
    """
    now = now or now_kst()
    ct = confirm_time(market, dstr).timestamp()
    cut = now.timestamp()
    if ct > cut:
        return False
    if ts is not None and ts < 0:
        return base_last is not None and dstr <= base_last
    if not ts:
        return False
    return ct <= ts <= cut


# ------------------------------------------------------------------ 특징
def roll_mean(a, n):
    out = np.full(len(a), np.nan)
    if len(a) >= n:
        out[n - 1:] = np.mean(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def roll_max(a, n):
    out = np.full(len(a), np.nan)
    if len(a) >= n:
        out[n - 1:] = np.max(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def _idx_asof(idx_dates, idx_vals, dates):
    if not idx_dates:
        return np.full(len(dates), np.nan)
    arr = np.asarray(idx_vals, float)
    pos = np.searchsorted(np.asarray(idx_dates), dates, side="right") - 1
    out = np.full(len(dates), np.nan)
    ok = pos >= 0
    out[ok] = arr[pos[ok]]
    return out


def calc_feats(s, ref, idx_ticker, idx_ma=None):
    """종목 1개 특징. 모든 값은 i번째 봉(그날 종가)까지의 정보만."""
    c, o, h, v, val, ds = s["c"], s["o"], s["h"], s["v"], s["val"], s["d"]
    n = len(c)
    f = {}
    r5 = np.full(n, np.nan)
    if n > 5:
        r5[5:] = c[5:] / c[:-5] - 1
    gap = np.full(n, np.nan)
    if n > 1:
        gap[1:] = o[1:] / c[:-1] - 1
    f["r5"] = r5
    f["gap1"] = gap
    f["hh60"] = c / roll_max(h, 60) - 1
    with np.errstate(divide="ignore", invalid="ignore"):
        f["vratio5"] = roll_mean(v, 5) / roll_mean(v, 20)
    f["c_ma20"] = c / roll_mean(c, 20) - 1
    f["liq20"] = np.log10(roll_mean(val, 20) + 1.0)
    ir5 = np.full(n, np.nan)
    if ref and idx_ticker in ref:
        r = ref[idx_ticker]
        iv = _idx_asof(r["d"], r["c"], ds)
        iv5 = np.full(n, np.nan)
        if n > 5:
            with np.errstate(divide="ignore", invalid="ignore"):
                iv5[5:] = iv[5:] / iv[:-5] - 1
        ir5 = iv5
    f["rs5"] = r5 - ir5
    f["idx_ma60"] = (_idx_asof(idx_ma[0], idx_ma[1], ds) if idx_ma else np.full(n, np.nan))
    return f


def idx_regime(ref, ticker):
    if not ref or ticker not in ref:
        return None
    r = ref[ticker]
    with np.errstate(divide="ignore", invalid="ignore"):
        v = r["c"] / roll_mean(r["c"], 60) - 1
    return (r["d"], v)


OPS = {"<=": np.less_equal, ">=": np.greater_equal, ">": np.greater, "<": np.less}


def sig_mask(feats, conds, n):
    m = np.ones(n, bool)
    for name, op, th in conds:
        col = feats.get(name)
        if col is None:
            return np.zeros(n, bool)
        m &= np.isfinite(col) & OPS[op](col, th)
    return m


def trade_at(s, i, H, tp):
    """백테스트용: 신호일 i → i+1 시가 진입, i+1..i+H 봉 청산."""
    n = len(s["c"])
    if i + 1 >= n:
        return None
    entry = float(s["o"][i + 1])
    if not np.isfinite(entry) or entry <= 0:
        return None
    tgt = entry * (1.0 + tp)
    for k in range(1, H + 1):
        j = i + k
        if j >= n:
            return None
        hi, op, cl = float(s["h"][j]), float(s["o"][j]), float(s["c"][j])
        if np.isfinite(hi) and hi >= tgt:
            px = op if (np.isfinite(op) and op > tgt) else tgt
            return dict(entry_idx=i + 1, entry=entry, exit_idx=j, exit=px, days=k, reason="tp", hit=True)
        if k == H:
            if not np.isfinite(cl):
                return None
            return dict(entry_idx=i + 1, entry=entry, exit_idx=j, exit=cl, days=k, reason="timeout", hit=False)
    return None


# ------------------------------------------------------------------ P120 (HGB 분류) 재현
# research/.p118/lib118.py 의 compute_features 종목 1개 블록·시장 국면과 **같은 식·같은 float32** 다
# (셀프테스트 `p120_feat_parity` 가 feat_US.npz 원행렬과 오차 0 을 확인한다).
def _fit_nan(a):
    a = np.asarray(a, float).copy()
    bad = np.isnan(a)
    if bad.any():
        a[:int(np.argmax(~bad))] = 0.0
    return a


def dmean(a, n):
    a = _fit_nan(a)
    ok = ~np.isnan(a)
    x = np.where(ok, a, 0.0)
    out = np.full(len(a), np.nan, np.float64)
    if len(a) < n:
        return out
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cc = np.concatenate([[0.0], np.cumsum(ok.astype(float))])
    s = cs[n:] - cs[:-n]
    k = cc[n:] - cc[:-n]
    out[n - 1:] = np.where(k >= max(2, n // 2), s / np.maximum(k, 1), np.nan)
    return out


def dstd(a, n):
    a = _fit_nan(a)
    ok = ~np.isnan(a)
    x = np.where(ok, a, 0.0)
    out = np.full(len(a), np.nan, np.float64)
    if len(a) < n:
        return out
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cs2 = np.concatenate([[0.0], np.cumsum(x * x)])
    cc = np.concatenate([[0.0], np.cumsum(ok.astype(float))])
    s = cs[n:] - cs[:-n]
    s2 = cs2[n:] - cs2[:-n]
    k = cc[n:] - cc[:-n]
    kk = np.maximum(k, 1)
    mean = s / kk
    var = s2 / kk - mean * mean
    out[n - 1:] = np.where(k >= max(3, n // 2), np.sqrt(np.maximum(var, 0)), np.nan)
    return out


def dmax(a, n):
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    out[n - 1:] = np.max(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def dmin(a, n):
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    out[n - 1:] = np.min(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def p120_idx_rows(uds, idx_map):
    """lib118.compute_features 의 시장 국면(F[:,31..33]) — uds(시장 전체 거래일) 기준."""
    if not idx_map or not uds:
        return {}
    ic = np.array([idx_map.get(d, np.nan) for d in uds], np.float64)
    if (~np.isnan(ic)).sum() <= 80:
        return {}
    icf = ic.copy()
    lastv = np.nan
    for i in range(len(icf)):
        if np.isnan(icf[i]):
            icf[i] = lastv
        else:
            lastv = icf[i]
    ma20 = np.full(len(icf), np.nan)
    ma60 = np.full(len(icf), np.nan)
    for i in range(len(icf)):
        if i >= 19:
            ma20[i] = icf[i - 19:i + 1].mean()
        if i >= 59:
            ma60[i] = icf[i - 59:i + 1].mean()
    with np.errstate(divide="ignore", invalid="ignore"):
        f60 = icf / ma60 - 1
        f2060 = ma20 / ma60 - 1
    r20 = np.full(len(icf), np.nan)
    r20[20:] = icf[20:] / icf[:-20] - 1
    return {d: (f60[i], f2060[i], r20[i]) for i, d in enumerate(uds)}


def p120_feats_daily(ds, o, h, l, c, v, val, idx_map, idx_rows):
    """lib118.compute_features 의 종목 1개 블록과 **같은 식·같은 float32**."""
    m = len(c)
    F = np.full((m, 34), np.nan, np.float32)
    if m < 40:
        return F
    r1 = np.full(m, np.nan)
    r1[1:] = c[1:] / c[:-1] - 1
    r1[0] = 0.0
    F[:, 0] = r1
    for k, col in ((3, 1), (5, 2), (10, 3), (20, 4), (60, 5)):
        x = np.full(m, np.nan)
        x[k:] = c[k:] / c[:-k] - 1
        F[:, col] = x
    vol5, vol20, vol60 = dstd(r1, 5), dstd(r1, 20), dstd(r1, 60)
    F[:, 6] = vol5
    F[:, 7] = vol20
    F[:, 8] = vol60
    with np.errstate(divide="ignore", invalid="ignore"):
        F[:, 9] = vol5 / vol20
    tr = np.full(m, np.nan)
    tr[1:] = np.maximum(h[1:] - l[1:], np.maximum(np.abs(h[1:] - c[:-1]), np.abs(l[1:] - c[:-1])))
    tr[0] = h[0] - l[0]
    F[:, 10] = dmean(tr, 14) / c
    rmax20, rmin20 = dmax(h, 20), dmin(l, 20)
    rng20 = (rmax20 - rmin20) / c
    rmax5, rmin5 = dmax(h, 5), dmin(l, 5)
    F[:, 11] = rng20
    with np.errstate(divide="ignore", invalid="ignore"):
        F[:, 12] = (rmax5 - rmin5) / c / rng20
        F[:, 13] = c / dmax(h, 60) - 1
        F[:, 14] = c / dmax(h, 252) - 1
    ma20, ma60, ma120 = dmean(c, 20), dmean(c, 60), dmean(c, 120)
    with np.errstate(divide="ignore", invalid="ignore"):
        F[:, 15] = c / ma20 - 1
        F[:, 16] = c / ma60 - 1
        F[:, 17] = ma20 / ma60 - 1
        F[:, 18] = c / ma120 - 1
    vm5, vm20, vm60 = dmean(v, 5), dmean(v, 20), dmean(v, 60)
    with np.errstate(divide="ignore", invalid="ignore"):
        F[:, 19] = vm5 / vm20
        F[:, 20] = vm20 / vm60
        F[:, 21] = (c - rmin20) / (rmax20 - rmin20)
        rmax60, rmin60 = dmax(h, 60), dmin(l, 60)
        F[:, 22] = (c - rmin60) / (rmax60 - rmin60)
    up = (r1 > 0).astype(np.float64)
    up[0] = 0.0
    F[:, 23] = dmean(up, 10)
    with np.errstate(divide="ignore", invalid="ignore"):
        F[:, 24] = c / dmax(c, 60) - 1
        F[:, 25] = c / dmax(c, 252) - 1
    if idx_map:
        iv = np.array([idx_map.get(x, np.nan) for x in ds], np.float64)
        last = np.nan
        for i in range(m):
            if np.isnan(iv[i]):
                iv[i] = last
            else:
                last = iv[i]
        ir = np.full(m, np.nan)
        ir[20:] = iv[20:] / iv[:-20] - 1
        ir5 = np.full(m, np.nan)
        ir5[5:] = iv[5:] / iv[:-5] - 1
        F[:, 26] = F[:, 4] - ir
        F[:, 27] = F[:, 2] - ir5
    F[:, 28] = np.log10(dmean(val, 20) + 1)
    g = np.full(m, np.nan)
    g[1:] = o[1:] / c[:-1] - 1
    F[:, 29] = g
    with np.errstate(divide="ignore", invalid="ignore"):
        F[:, 30] = (c - o) / np.maximum(h - l, 1e-12)
    if idx_rows:
        for i in range(m):
            rr = idx_rows.get(ds[i])
            if rr is not None:
                F[i, 31], F[i, 32], F[i, 33] = rr
    return F


_MODELS = {}


def p120_model(key):
    m = _MODELS.get(key)
    if m is None:
        import warnings
        os.environ.setdefault("LOKY_MAX_CPU_COUNT", "1")
        with warnings.catch_warnings():      # loky 의 'physical cores' 경고가 runner.err 를 더럽히지 않게
            warnings.simplefilter("ignore")
            import joblib
            m = joblib.load(str(P120_MODELS / (key + ".joblib")))
        _MODELS[key] = m
    return m


def p120_score(key, F):
    """deploy.py 와 같은 전처리(x=(f−median)/iqr, clip[−8,8], NaN→0) → 분류확률 [:,1]."""
    m = p120_model(key)
    X = F.astype(np.float32) - m["med"]
    X = X / m["iqr"].astype(np.float32)
    X = np.clip(np.nan_to_num(X, nan=0.0, posinf=8, neginf=-8), -8, 8)
    return m["model"].predict_proba(X)[:, 1]


def p120_rank_pct(sc, keys):
    """같은 날 안에서 유효 점수만 백분위 0~1 — eval120.rank_pct 와 같은 규칙(최소 5종목, pct=r/(N−1))."""
    sc = np.asarray(sc, float)
    keys = np.asarray(keys, np.int64)
    out = np.full(len(sc), np.nan, np.float32)
    o = np.argsort(keys, kind="stable")
    ks = keys[o]
    bnd = np.r_[0, np.flatnonzero(np.diff(ks)) + 1, len(ks)]
    sub = sc[o]
    for a, b in zip(bnd[:-1], bnd[1:]):
        v = sub[a:b]
        v = v[np.isfinite(v)]
        if len(v) < 5:
            continue
        r = np.argsort(np.argsort(v, kind="stable"), kind="stable").astype(np.float32)
        fin = np.isfinite(sub[a:b])
        tmp = np.full(b - a, np.nan, np.float32)
        tmp[np.flatnonzero(fin)] = r / max(len(v) - 1, 1)
        out[o[a:b]] = tmp
    return out


def _daily_anchor(ds, d, bars):
    """채점일 d 에 앵커한 창 — d 까지의 마지막 N봉(미래 봉이 붙어도 같다)."""
    i1 = int(np.searchsorted(ds, d, side="right"))
    return max(0, i1 - int(bars)), i1


def _detect_model_e(led, series, ref, now, notes, base_last, dth, latest):
    """P120 방안 E — US 일봉 확정 봉 HGB 분류확률의 **일별 횡단면 상위 2%**.

    절대 확률 문턱을 쓰지 않는다(P120 §2.2 선택방식 ①). 진입·청산·체결 필터·슬롯은 기존 경로
    (process_market (b)·_resolve_trade·_assign_slots)를 그대로 쓴다.
    """
    rk = "US_HGB_E"
    rv = RULES[rk]
    mdl = rv["model"]
    bars = int(mdl.get("lookback_bars") or P120_LOOKBACK_BARS_D)
    days = set()
    for sym, s in series.items():
        ds = s["d"]
        i0 = int(np.searchsorted(ds, dth, side="right"))
        i1 = int(np.searchsorted(ds, latest, side="right"))
        for i in range(i0, i1):
            if _bar_complete("US", ds[i], s["ts"][i], base_last, now):
                days.add(ds[i])
    days = sorted(days)
    if not days:
        return 0
    if len(days) > P120_MAX_DAYS:
        led["p120_skip"] = int(led.get("p120_skip") or 0) + len(days) - P120_MAX_DAYS
        days = days[-P120_MAX_DAYS:]
    idx_map = {}
    idx_src = (ref or {}).get(IDX_TICKER["US"])
    if idx_src is not None:
        idx_map = {d: float(c) for d, c in zip(idx_src["d"], idx_src["c"])}
    uds = sorted({d for s in series.values() for d in s["d"]})
    idx_rows = p120_idx_rows(uds, idx_map)
    rows = []                      # (day, sym, i_global, Frow)
    for sym, s in series.items():
        ds = s["d"]
        have = set(ds)
        mine = [d for d in days if d in have]
        for d in mine:
            i0, i1 = _daily_anchor(ds, d, bars)
            if i1 - i0 < 60:
                continue
            j = i0 + int(np.searchsorted(ds[i0:i1], d, side="left"))
            if j >= len(ds) or ds[j] != d:
                continue
            F = p120_feats_daily(ds[i0:i1], s["o"][i0:i1], s["h"][i0:i1], s["l"][i0:i1],
                                 s["c"][i0:i1], s["v"][i0:i1], s["val"][i0:i1], idx_map, idx_rows)
            rows.append((d, sym, j, F[j - i0]))
    if not rows:
        return 0
    base = np.array([np.isfinite(r[3]).sum() >= int(0.6 * 34) for r in rows], bool)
    sc = np.full(len(rows), np.nan, float)
    if base.any():
        sc[base] = p120_score(mdl["key"], np.vstack([r[3] for r in rows])[base])
    keys = np.array([date.fromisoformat(r[0]).toordinal() for r in rows], np.int64)
    rp = p120_rank_pct(sc, keys)
    n_by_d = {}
    for k in range(len(rows)):
        if np.isfinite(sc[k]):
            n_by_d[rows[k][0]] = n_by_d.get(rows[k][0], 0) + 1
    known = {(x["rule"], x["symbol"], x["sig_date"]) for x in led["signals"]}
    open_syms = {x["symbol"] for x in led["signals"]
                 if x.get("market") == "US" and x.get("status") in ("entered", "pending")}
    hits = 0
    for k, (d, sym, i, Frow) in enumerate(rows):
        if not base[k] or not np.isfinite(rp[k]) or not (rp[k] >= 1 - mdl["pct"] / 100.0):
            continue
        if (rk, sym, d) in known or sym in open_syms:
            continue
        if (now.date() - date.fromisoformat(d)).days > 20:
            continue
        led["signals"].append(dict(
            id="%s|%s|%s" % (rk, sym, d), market="US", rule=rk, symbol=sym,
            name=(led["names"].get("US") or {}).get(sym, ""), sig_date=d, status="pending",
            liq20=round(float(Frow[28]), 3) if np.isfinite(Frow[28]) else None,
            model=dict(key=mdl["key"], score=round(float(sc[k]), 6), rank_pct=round(float(rp[k]), 5),
                       n_rank=n_by_d.get(d, 0), pct=mdl["pct"]),
            feat={nm: round(float(Frow[idx]), 5) for nm, idx in
                  (("r5", 2), ("rs5", 27), ("hh60", 13), ("vratio5", 19), ("gap1", 29))
                  if np.isfinite(Frow[idx])}))
        known.add((rk, sym, d))
        open_syms.add(sym)
        hits += 1
    return hits


# ------------------------------------------------------------------ R42 G1 (KR Vh75 + KS11 > MA200)
G1_MIN_EVENTS = 100      # WF-EXP 임계: t 이전 돌파 이벤트가 100건 미만이면 신호 없음(R34 고정)
G1_PCT = 75.0            # WF-EXP 75백분위(R34 고정)
G1_LIQ_MIN = 5e8         # 20일 평균 거래대금(당일 포함) ≥ 5억원
G1_PRICE_MIN = 1000.0    # 종가 ≥ 1,000원
G1_CRASH = -0.04         # ^KS11 또는 ^KQ11 5거래일 수익률 ≤ −4% 인 날은 신호 폐기
G1_CAP = 5               # 하루 신호 상한(volx20 내림차순)


def _g1_symbol_events(s, idx_ks, idx_kq, ds_from=None):
    """종목 1개의 R34 Vh75 특징 — 반환 (dates, base_mask, volx20, mean20_value).

    · brk55(t)  : 종가 > 직전 55거래일 고가 최댓값(t−55 … t−1, 당일 제외)
    · volx20(t) : 거래대금(t) ÷ mean(거래대금(t−20 … t−1)) — 분모에서 당일 제외
    · elig(t)   : 60봉 이상 · 종가 ≥ 1,000원 · 20일 평균 거래대금(당일 포함) ≥ 5억원
    · crash(t)  : ^KS11 또는 ^KQ11 5일 수익률 ≤ −4%
    """
    c, h, val, ds = s["c"], s["h"], s["val"], s["d"]
    n = len(c)
    out = np.zeros(n, bool)
    if n < 61:
        return ds, out, np.full(n, np.nan), np.full(n, np.nan)
    rmax55_prev = np.full(n, np.nan)
    rmax55_prev[1:] = roll_max(h, 55)[:-1]                 # [i-55, i) 의 최댓값
    mean20_prev = np.full(n, np.nan)
    mean20_prev[1:] = roll_mean(val, 20)[:-1]             # [i-20, i)
    mean20_incl = roll_mean(val, 20)                      # [i-19, i]
    with np.errstate(divide="ignore", invalid="ignore"):
        volx = val / mean20_prev
    brk = np.isfinite(rmax55_prev) & (c > rmax55_prev)
    elig = (c >= G1_PRICE_MIN) & (mean20_incl >= G1_LIQ_MIN)
    idx5 = np.full(n, np.nan)
    idx5[:] = np.nan
    crash = np.zeros(n, bool)
    for iv in (idx_ks, idx_kq):
        if not iv:
            continue
        ic = _idx_asof(iv[0], iv[1], ds)
        r5 = np.full(n, np.nan)
        if n > 5:
            r5[5:] = ic[5:] / ic[:-5] - 1
        crash |= np.isfinite(r5) & (r5 <= G1_CRASH)
    base = brk & elig & ~crash
    return ds, base, volx, mean20_incl


def _g1_index(ref, ticker):
    s = (ref or {}).get(ticker)
    if not s or len(s["d"]) < 60:
        return None
    return (s["d"], s["c"])


def _g1_gate(ref, days):
    """G1 게이트 `KS(t) > MA200_KS(t)` — 날짜별 bool. 200봉이 없는 날은 False."""
    s = (ref or {}).get(IDX_TICKER["KR"])
    if not s or len(s["d"]) < 201:
        return {}
    c = s["c"]
    ma200 = roll_mean(c, 200)
    with np.errstate(invalid="ignore"):
        above = np.isfinite(ma200) & (c > ma200)
    return {d: bool(above[i]) for i, d in enumerate(s["d"])}


def _g1_scan(series, ref, day_from, day_to, now=None, base_last=None, market="KR", complete=None):
    """R34/R42 G1 신호 스캔 — 반환 {day: [dict(sym, volx20, liq20, T), ...]} (하루 5종목 상한 적용).

    T(t) = t **이전** 모든 돌파 이벤트(elig·비급락·brk55, 상한 전)의 volx20 75백분위(R34 WF-EXP).
    신호 = brk55 & elig & ~crash & volx20 ≥ T(t) & KS(t) > MA200(t).
    """
    idx_ks = _g1_index(ref, "^KS11")
    idx_kq = _g1_index(ref, "^KQ11")
    gate = _g1_gate(ref, None)
    ev = []                       # (day, volx20) — WF-EXP 임계의 원천
    cand = []                     # (day, sym, volx20, liq20)
    for sym, s in series.items():
        ds, base, volx, liq = _g1_symbol_events(s, idx_ks, idx_kq)
        if not base.any():
            continue
        for i in np.flatnonzero(base):
            v = float(volx[i])
            if not np.isfinite(v):
                continue
            d = ds[int(i)]
            ev.append((d, v))
            if day_from < d <= day_to:
                if complete is not None and not complete(sym, s, int(i)):
                    continue
                if not gate.get(d):
                    continue
                cand.append((d, sym, v, float(liq[int(i)])))
    if not cand:
        return {}
    ev.sort(key=lambda x: x[0])
    ev_days = np.array([x[0] for x in ev])
    ev_vals = np.array([x[1] for x in ev], float)
    out = {}
    for d in sorted({c[0] for c in cand}):
        prior = ev_vals[ev_days < d]
        if len(prior) < G1_MIN_EVENTS:
            continue
        T = float(np.percentile(prior, G1_PCT))
        hits = [c for c in cand if c[0] == d and c[2] >= T]
        if not hits:
            continue
        hits.sort(key=lambda x: (-x[2], -x[3], x[1]))
        out[d] = [dict(sym=h[1], volx20=h[2], liq20=h[3], T=T, n_prior=int(len(prior))) for h in hits[:G1_CAP]]
    return out


def _g1_open_syms(led):
    """KR 시장에서 보유·대기 중인 종목 — **3팔(TP11·TP12·TP14)은 제외**한다.

    팔은 KR_G1 과 같은 거래를 기록만 하므로, 팔의 청산일이 tp 때문에 다르더라도 KR_G1
    새 신호 탐지에 영향을 주면 안 된다(기존 KR_G1 동작 불변).
    """
    return {x["symbol"] for x in led["signals"]
            if x.get("market") == "KR" and x.get("status") in ("entered", "pending")
            and not RULES[x["rule"]].get("arm_of")}


def _g1_arm_records(sym, sig_date, name, liq20, feat):
    """KR G1 거래 1건 → 3팔 신호 기록(값은 KR_G1 과 같고 rule·청산 tp 만 다르다).

    status=pending 으로 넣고 기존 (b) 진입·청산 경로가 각 팔의 tp 로 다시 계산한다.
    진입일·진입가·체결필터는 KR_G1 과 동일하고 청산만 다르다.
    """
    out = []
    for ak in G1_ARMS:
        out.append(dict(id="%s|%s|%s" % (ak, sym, sig_date), market="KR", rule=ak, symbol=sym,
                        name=name or "", sig_date=sig_date, status="pending",
                        liq20=liq20, arm_of="KR_G1", arm_tp=RULES[ak]["tp"],
                        feat=dict(feat or {})))
    return out


def _g1_sync_arms(led):
    """원장의 KR_G1 신호마다 3팔 기록이 없으면 같은 거래로 채운다(멱등).

    부착 전에 잡혔던 KR_G1 신호(대기·보유·청산)도 팔 비교에 포함되어, 3팔 원장이
    KR_G1 원장과 항상 같은 거래집합을 갖게 된다. 이미 있는 기록은 건근리지 않는다.
    """
    if not G1_ARMS:
        return 0
    known = {(x["rule"], x["symbol"], x["sig_date"]) for x in led["signals"]}
    base = [x for x in led["signals"] if x.get("rule") == "KR_G1"]
    n = 0
    for x in sorted(base, key=lambda r: (r["sig_date"], r["symbol"])):
        for rec in _g1_arm_records(x["symbol"], x["sig_date"], x.get("name"),
                                   x.get("liq20"), x.get("feat")):
            key = (rec["rule"], rec["symbol"], rec["sig_date"])
            if key in known:
                continue
            led["signals"].append(rec)
            known.add(key)
            n += 1
    return n


def _detect_g1(led, series, ref, now, notes, base_last, dth, latest):
    """R42 G1 전진 Shadow — KR 확정 일봉에서 신호를 찾아 원장에 남긴다(진입·청산은 기존 경로)."""
    rk = "KR_G1"

    def complete(sym, s, i):
        return _bar_complete("KR", s["d"][i], s["ts"][i], base_last, now)

    scan = _g1_scan(series, ref, dth, latest, now=now, base_last=base_last, complete=complete)
    known = {(x["rule"], x["symbol"], x["sig_date"]) for x in led["signals"]}
    # 3팔(R70 TP11·12·14)은 KR_G1 과 같은 거래를 기록만 하므로 보유·대기 집합에서 제외한다.
    open_syms = _g1_open_syms(led)
    hits = 0
    for d in sorted(scan):
        for h in scan[d]:
            sym = h["sym"]
            if (rk, sym, d) in known or sym in open_syms:
                continue
            if (now.date() - date.fromisoformat(d)).days > 40:
                continue
            led["signals"].append(dict(
                id="%s|%s|%s" % (rk, sym, d), market="KR", rule=rk, symbol=sym,
                name=(led["names"].get("KR") or {}).get(sym, ""), sig_date=d, status="pending",
                liq20=round(math.log10(h["liq20"] + 1.0), 3) if h.get("liq20") else None,
                feat=dict(volx20=round(h["volx20"], 4), T=round(h["T"], 4),
                          n_prior=h["n_prior"], gate="KS11>MA200")))
            known.add((rk, sym, d))
            open_syms.add(sym)
            hits += 1
    return hits


# ------------------------------------------------------------------ 통계
def boot_ci(x, days, n_boot=1200, seed=7):
    x = np.asarray(x, float)
    if len(x) < 5:
        return (float(np.mean(x)) if len(x) else math.nan, math.nan, math.nan)
    uniq, inv = np.unique(np.asarray(days), return_inverse=True)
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


def summarize(rows, top_k=5):
    if not rows:
        return dict(n=0)
    net = np.array([r["net"] for r in rows], float)
    days = np.array([r["sig_date"] for r in rows])
    mean, lo, hi = boot_ci(net, days)
    uniq, inv = np.unique(days, return_inverse=True)
    contrib = np.zeros(len(uniq))
    np.add.at(contrib, inv, net)
    if len(uniq) > top_k:
        drop = set(np.argsort(contrib)[-top_k:].tolist())
        keep = ~np.isin(inv, list(drop))
        ex5 = float(np.mean(net[keep])) if keep.sum() else float(np.mean(net))
    else:
        ex5 = float(np.mean(net))
    gains = float(net[net > 0].sum())
    losses = float(-net[net < 0].sum())
    return dict(n=int(len(net)), mean=mean, median=float(np.median(net)), win=float((net > 0).mean()),
                ci_lo=lo, ci_hi=hi, sum=float(net.sum()), mean_ex_top5=ex5,
                pf=(float(gains / losses) if losses > 0 else None),
                tp_hit=float(np.mean([bool(r.get("hit")) for r in rows])),
                avg_days=float(np.mean([r["days"] for r in rows])),
                worst=float(net.min()), best=float(net.max()), days=int(len(uniq)),
                trades_per_day=float(len(net) / max(len(uniq), 1)),
                first_sig=min(days), last_sig=max(days))


# ------------------------------------------------------------------ 수집
class Limiter:
    def __init__(self, rate=8.0):
        import threading
        self.rate, self.lock, self.next = rate, threading.Lock(), time.time()

    def wait(self):
        with self.lock:
            t = time.time()
            self.next = max(self.next, t)
            self.next += 1.0 / self.rate
            d = self.next - t
        if d > 0:
            time.sleep(d)


def fetch_up(symbols, count=6, budget_s=35.0):
    import urllib.request
    from concurrent.futures import ThreadPoolExecutor
    lim = Limiter(8.0)
    t0 = time.time()

    def one(sym):
        if time.time() - t0 > budget_s:
            return sym, None
        lim.wait()
        url = "https://api.upbit.com/v1/candles/days?market=%s&count=%d" % (sym, count)
        for attempt in range(3):
            try:
                req = urllib.request.Request(url, headers={"Accept": "application/json",
                                                           "User-Agent": "PickleSwingShadow/1.0"})
                with urllib.request.urlopen(req, timeout=10) as resp:
                    js = json.loads(resp.read().decode("utf-8"))
                rows = [(x["candle_date_time_kst"][:10], float(x["opening_price"]), float(x["high_price"]),
                         float(x["low_price"]), float(x["trade_price"]),
                         float(x["candle_acc_trade_volume"]), float(x["candle_acc_trade_price"])) for x in js]
                return sym, rows
            except Exception:
                if attempt == 2:
                    return sym, None
                time.sleep(0.5 * (attempt + 1))

    out = {}
    with ThreadPoolExecutor(max_workers=4) as ex:
        for sym, rows in ex.map(one, symbols):
            if rows:
                out[sym] = rows
    return out


def fetch_yf(symbols, period="6mo", budget_s=40.0):
    import yfinance as yf
    out = {}
    if not symbols:
        return out
    yf_syms = [YF_MAP.get(s, s) for s in symbols]
    back = {YF_MAP.get(s, s): s for s in symbols}
    t0 = time.time()
    B = 60
    for j in range(0, len(yf_syms), B):
        if time.time() - t0 > budget_s:
            break
        batch = yf_syms[j:j + B]
        try:
            df = yf.download(tickers=batch, period=period, interval="1d", auto_adjust=True,
                             threads=8, progress=False, group_by="column", actions=False)
        except Exception:
            continue
        if df is None or len(df) == 0:
            continue
        for ys in batch:
            try:
                sub = df.xs(ys, axis=1, level=1) if getattr(df.columns, "nlevels", 1) > 1 else df
                sub = sub.dropna(how="all")
                rows = []
                for idx, r in sub.iterrows():
                    o, h, l, c, v = (float(r["Open"]), float(r["High"]), float(r["Low"]),
                                     float(r["Close"]), float(r.get("Volume", 0) or 0))
                    if not all(np.isfinite(x) for x in (o, h, l, c)) or c <= 0 or o <= 0:
                        continue
                    rows.append((idx.strftime("%Y-%m-%d"), o, h, l, c, v, c * v))
                if rows:
                    out[back[ys]] = rows
            except Exception:
                continue
    return out


def write_rows(overlay_con, market, data, fetched_at):
    rows = [(market, sym, d, o, h, l, c, v, val, fetched_at)
            for sym, bars in data.items() for (d, o, h, l, c, v, val) in bars]
    if rows:
        overlay_con.executemany(
            "insert or replace into bars(market,symbol,date,open,high,low,close,volume,value,fetched_at) "
            "values(?,?,?,?,?,?,?,?,?,?)", rows)
        overlay_con.commit()
    return len(rows)


# ------------------------------------------------------------------ 원장
def _rule_spec(v):
    return dict(market=v["market"], label=v["label"], H=v["H"], tp=v["tp"], cost=v["cost"],
                conds=[list(c) for c in v["conds"]], filters=v.get("filters"),
                p120=v.get("p120"), p120_oos=v.get("p120_oos"),
                custom=v.get("custom"), src=v.get("src"), oos=v.get("oos"),
                arm_of=v.get("arm_of"),
                model=(dict(v["model"]) if v.get("model") else None))


def sync_spec(led):
    """룰 사양을 원장에 반영 — 기존 항목·신호·커서는 건드리지 않고 빠진 항목만 더한다."""
    sp = led.get("spec")
    if not isinstance(sp, dict):
        sp = led["spec"] = {}
    for rk, v in RULES.items():
        if rk not in sp:
            sp[rk] = _rule_spec(v)
        elif v.get("model"):
            sp[rk].update(model=dict(v["model"]), p120=v.get("p120"), p120_oos=v.get("p120_oos"),
                          filters=v.get("filters"))
        elif v.get("custom"):
            sp[rk].update(custom=v.get("custom"), src=v.get("src"), oos=v.get("oos"))
    led["spec_synced_at"] = now_kst().isoformat(timespec="seconds")


def new_ledger(now):
    syms, mx = base_meta()
    bt = {mk: base_through(mk, mx[mk], now) for mk in MARKETS}
    return dict(
        version=VERSION, created_at=now.isoformat(timespec="seconds"), tier=TIER,
        spec={k: _rule_spec(v) for k, v in RULES.items()},
        slots=SLOTS, weight=round(WEIGHT, 6),
        universe={mk: [s for s, _ in syms[mk]] for mk in MARKETS},
        names={mk: {s: nm for s, nm in syms[mk]} for mk in MARKETS},
        base_last=mx, base_through=bt, detected_through=dict(bt),
        refresh={mk: dict(day=None, next_idx=0, fetched=0, errors=0, complete_day=None, last_error=None)
                 for mk in MARKETS},
        signals=[], latest_confirmed={}, verdict_marker={}, verdict_created_at=None,
        last_tick_at=None, last_status={"code": 1, "note": "init"})


def universe_for(led, market):
    return list(led["universe"].get(market) or [])


# ------------------------------------------------------------------ tick
def cmd_tick(state_dir, verbose=False):
    s = state_paths(state_dir)
    now = now_kst()
    led = jload(s["ledger"], None)
    if not isinstance(led, dict) or led.get("version") != VERSION:
        led = new_ledger(now)
    sync_spec(led)
    lock = s["lock"]
    try:
        if lock.exists() and time.time() - lock.stat().st_mtime < 120:
            return 1
    except Exception:
        pass
    try:
        lock.write_text(str(os.getpid()), encoding="utf-8")
    except Exception:
        pass
    overlay = open_overlay(state_dir)
    notes = []
    t_start = time.time()

    for mk in MARKETS:
        if not in_window(mk, now):
            continue
        budget = max(5.0, 36.0 - (time.time() - t_start))
        try:
            got = refresh_chunk(led, overlay, mk, now, verbose, budget)
            if got:
                notes.append("%s+%d" % (mk, got))
        except Exception as exc:
            led["refresh"][mk]["last_error"] = "%s:%s" % (type(exc).__name__, str(exc)[:160])
            notes.append("%s_err" % mk)

    proc_err = 0
    led.pop("p120_fail", None)
    for mk in MARKETS:
        try:
            process_market(led, overlay, mk, now, notes)
        except Exception:
            proc_err += 1
            tb = traceback.format_exc().strip().splitlines()[-1]
            led.setdefault("errors", []).append({"at": now.isoformat(timespec="seconds"),
                                                 "market": mk, "error": tb[:300]})
            led["errors"] = led["errors"][-15:]
            notes.append("%s_proc_err" % mk)

    st = compute_stats(led, now)
    led["stats"] = st["stats"]
    led["portfolio"] = st["portfolio"]
    overlay.close()

    rc = 1
    verdict = maybe_verdict(led, now)
    if verdict:
        atomic_json(s["verdict"], verdict)
        rc = 0
    stale = {mk: v for mk, v in (st["stats"].get("stale_days") or {}).items() if v is not None and v > 2}
    if stale:
        notes.append("stale:" + ",".join("%s=%s" % kv for kv in stale.items()))
        if not verdict:
            rc = 2
    if proc_err:
        notes.append("proc_err=%d" % proc_err)
        if not verdict:
            rc = 2
    if led.pop("p120_fail", None):        # 신경망 규칙(E) 채점 실패 = 수리 턴
        notes.append("p120_e_err")
        if not verdict:
            rc = 2
    if led.pop("g1_fail", None):          # G1 검출기 예외 = 수리 턴(규칙·문턱은 건드리지 않는다)
        notes.append("KR_G1_err")
        if not verdict:
            rc = 2

    led["last_tick_at"] = now.isoformat(timespec="seconds")
    led["last_status"] = {"code": rc, "note": " ".join(notes)[:400]}
    atomic_json(s["ledger"], led)
    _trim(s)
    with open(s["log"], "a", encoding="utf-8") as fh:
        fh.write("%s rc=%d %s | %s\n" % (now.strftime("%Y-%m-%dT%H:%M"), rc,
                                         _short(led), " ".join(notes)[:180]))
    if rc == 0 and verdict:
        print(json.dumps(dict(kind="verdict", at=verdict["at"], fired_for=verdict["fired_for"],
                              maturity=verdict["maturity"],
                              rules={k: {kk: v.get(kk) for kk in
                                         ("n_closed", "mean", "win", "ci_lo", "ci_hi", "mean_ex_top5")}
                                     for k, v in (st["stats"].get("rules") or {}).items()},
                              portfolio=st["portfolio"]), ensure_ascii=False))
    elif rc == 2:
        print("problem: " + " ".join(notes)[:400], file=sys.stderr)
    return rc


def _short(led):
    rs = (led.get("stats") or {}).get("rules") or {}
    bits = ["%s:%d" % (k, v.get("n_closed", 0)) for k, v in rs.items()]
    return "closed[" + " ".join(bits) + "]"


def _trim(s):
    try:
        p = s["err"]
        if p.exists() and p.stat().st_size > 1_000_000:
            lines = p.read_text(encoding="utf-8", errors="replace").splitlines()[-400:]
            p.write_text("\n".join(lines) + "\n", encoding="utf-8")
    except Exception:
        pass


def refresh_chunk(led, overlay, market, now, verbose=False, budget=35.0):
    rg = led["refresh"][market]
    today = now.date().isoformat()
    if market == "UP" and rg.get("uniq_day") != today:
        try:
            import urllib.request
            req = urllib.request.Request("https://api.upbit.com/v1/market/all?isDetails=false",
                                         headers={"Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=10) as resp:
                mkts = json.loads(resp.read().decode("utf-8"))
            cur = [m for m in mkts if m["market"].startswith("KRW-")]
            cur_set = {m["market"] for m in cur}
            new = cur_set - set(led["universe"]["UP"])
            if new:
                led["universe"]["UP"] = sorted(set(led["universe"]["UP"]) | new)
                for m in cur:
                    if m["market"] in new:
                        led["names"]["UP"][m["market"]] = m.get("korean_name", "")
            rg["uniq_day"] = today
        except Exception:
            pass

    syms = universe_for(led, market)
    if not syms:
        return 0
    if rg.get("complete_day") == today:
        return 0
    if rg.get("day") != today:
        rg.update(day=today, next_idx=0, fetched=0, errors=0, passes=1)
    i0 = int(rg.get("next_idx") or 0)
    if i0 >= len(syms):
        rg["complete_day"] = today
        rg["next_idx"] = 0
        return 0
    chunk = syms[i0:i0 + CHUNK[market]]
    fetched_at = now.isoformat(timespec="seconds")
    t0 = time.time()
    data = fetch_up(chunk, budget_s=budget) if market == "UP" else fetch_yf(chunk, budget_s=budget)
    got = write_rows(overlay, market, data, fetched_at)
    miss = [x for x in chunk if x not in data]
    rg["next_idx"] = i0 + len(chunk)
    rg["fetched"] = int(rg.get("fetched") or 0) + len(data)
    rg["errors"] = int(rg.get("errors") or 0) + len(miss)
    if rg["next_idx"] >= len(syms):
        rg["complete_day"] = today
        rg["next_idx"] = 0
    # 지수 갱신(같은 창에서 시장당 1회)
    idx = REF_KR if market == "KR" else (REF_US if market == "US" else ())
    if idx and rg.get("ref_day") != today:
        try:
            write_rows(overlay, "REF", fetch_yf(list(idx), budget_s=min(15.0, budget)), fetched_at)
            rg["ref_day"] = today
        except Exception:
            pass
    if verbose:
        print("%s chunk %d..%d got=%d miss=%d %.1fs" % (market, i0, i0 + len(chunk), len(data),
                                                        len(miss), time.time() - t0))
    return len(data)


def process_market(led, overlay, market, now, notes):
    series = load_series(market, overlay, now=now)
    if not series:
        return
    ref = load_series("REF", overlay, now=now)
    base_last = led["base_through"].get(market)
    idx_src = series if market == "UP" else ref          # UP 지수 = KRW-BTC(같은 시장 봉)
    idx_ma = idx_regime(idx_src, IDX_TICKER[market])
    rules = {k: v for k, v in RULES.items() if v["market"] == market}
    dth = led["detected_through"].get(market) or "0000-00-00"

    # 확정된 마지막 봉과 커버리지
    latest, n_ver = None, 0
    for sym, s in series.items():
        for j in range(len(s["d"]) - 1, -1, -1):
            if _bar_complete(market, s["d"][j], s["ts"][j], base_last, now):
                if latest is None or s["d"][j] > latest:
                    latest = s["d"][j]
                break
    if latest is None:
        return
    n_syms = max(1, len(universe_for(led, market)))
    for sym, s in series.items():
        last_complete = None
        for j in range(len(s["d"]) - 1, -1, -1):
            if _bar_complete(market, s["d"][j], s["ts"][j], base_last, now):
                last_complete = s["d"][j]
                break
        if last_complete == latest:
            n_ver += 1
    led["latest_confirmed"][market] = latest
    led["coverage"] = led.get("coverage") or {}
    led["coverage"][market] = dict(date=latest, verified=n_ver, universe=n_syms,
                                   ratio=round(n_ver / n_syms, 4))
    # 커버리지 미달 + 오늘 수집을 마쳤다면 한 번 더 전체를 훑는다(데이터 지연 대비, 하루 2패스)
    _rg = led["refresh"][market]
    if (n_ver / n_syms) < COVERAGE_MIN and _rg.get("complete_day") == now.date().isoformat() \
            and int(_rg.get("passes") or 1) < 2:
        _rg.update(complete_day=None, next_idx=0, passes=int(_rg.get("passes") or 1) + 1)
        notes.append("%s_repasse" % market)

    # (a) 신호 탐지 — 커버리지가 충분할 때만 커서를 넘긴다(멱등: 중복 방지)
    if latest > dth:
        known = {(s["rule"], s["symbol"], s["sig_date"]) for s in led["signals"]}
        open_by_rule = {}
        for sg in led["signals"]:
            if sg["market"] == market and sg.get("status") in ("entered", "pending"):
                open_by_rule.setdefault(sg["rule"], set()).add(sg["symbol"])
        new_n = 0
        for sym, s in series.items():
            i_from = _first_idx_after(s["d"], dth)
            if i_from >= len(s["d"]):
                continue
            feats = calc_feats(s, idx_src, IDX_TICKER[market], idx_ma)
            for rk, rv in rules.items():
                if rv.get("model") or rv.get("custom"):   # 신경망(E)·G1 은 전용 검출기가 따로 처리한다
                    continue
                m = sig_mask(feats, rv["conds"], len(s["c"]))
                for i in np.flatnonzero(m):
                    d = s["d"][int(i)]
                    if d <= dth or d > latest:
                        continue
                    if not _bar_complete(market, d, s["ts"][int(i)], base_last, now):
                        continue
                    if (rk, sym, d) in known:
                        continue
                    if sym in open_by_rule.get(rk, set()):
                        continue
                    led["signals"].append(dict(
                        id="%s|%s|%s" % (rk, sym, d), market=market, rule=rk, symbol=sym,
                        name=(led["names"].get(market) or {}).get(sym, ""), sig_date=d,
                        status="pending", liq20=round(float(feats["liq20"][int(i)]), 3),
                        feat={k: round(float(feats[k][int(i)]), 5) for k in
                              ("r5", "rs5", "gap1", "hh60", "vratio5", "c_ma20", "idx_ma60")
                              if np.isfinite(feats[k][int(i)])}))
                    known.add((rk, sym, d))
                    open_by_rule.setdefault(rk, set()).add(sym)
                    new_n += 1
        ratio = n_ver / n_syms
        if new_n:
            notes.append("%s_sig+%d" % (market, new_n))
        if market == "US" and "US_HGB_E" in RULES:
            try:
                n_e = _detect_model_e(led, series, ref, now, notes, base_last, dth, latest)
                if n_e:
                    notes.append("US_E_sig+%d" % n_e)
                led["p120"] = dict(led.get("p120") or {},
                                   last_ok_at=now.isoformat(timespec="seconds"), last_error=None)
                led.pop("p120_fail", None)
            except Exception as exc:
                led["p120"] = dict(led.get("p120") or {},
                                   last_error="%s:%s" % (type(exc).__name__, str(exc)[:160]),
                                   last_error_at=now.isoformat(timespec="seconds"))
                led["p120_fail"] = True
                notes.append("US_E_err")
            if led.get("p120_skip"):
                notes.append("US_E_skip=%d" % led.pop("p120_skip"))
        if market == "KR" and RULES.get("KR_G1"):
            # 2026-12-09 등록 — R42 G1(KR Vh75 + KS11>MA200) 전진 Shadow. 진입·청산·슬롯은 기존 경로 그대로.
            try:
                n_g = _detect_g1(led, series, ref, now, notes, base_last, dth, latest)
                if n_g:
                    notes.append("KR_G1_sig+%d" % n_g)
                led["g1"] = dict(last_ok_at=now.isoformat(timespec="seconds"), last_error=None,
                                 last_detected_through=latest)
                led.pop("g1_fail", None)
            except Exception as exc:
                led["g1"] = dict(led.get("g1") or {},
                                 last_error="%s:%s" % (type(exc).__name__, str(exc)[:160]),
                                 last_error_at=now.isoformat(timespec="seconds"))
                led["g1_fail"] = True
                notes.append("KR_G1_err")
        if ratio >= COVERAGE_MIN or (now.date() - date.fromisoformat(latest)).days > 3:
            led["detected_through"][market] = latest
        else:
            notes.append("%s_cov=%.2f" % (market, ratio))

    # (a2) R70 3팔 동기화 — KR_G1 거래집합을 TP11·TP12·TP14 원장에 그대로 복제(멱등 · 기록 전용).
    #      진입·청산은 바로 아래 (b) 가 각 팔의 tp 로 계산한다. 별도 신호·게시·알림은 없다.
    if market == "KR" and G1_ARMS:
        n_a = _g1_sync_arms(led)
        if n_a:
            notes.append("KR_G1_arms+%d" % n_a)

    # (b) 진입·청산 (확정 봉만, 멱등 재계산)
    for sg in led["signals"]:
        if sg["market"] != market or sg.get("status") not in ("pending", "entered"):
            continue
        s = series.get(sg["symbol"])
        if s is None:
            continue
        rv = RULES[sg["rule"]]
        tr = _resolve_trade(market, s, sg["sig_date"], rv, base_last, now)
        if tr is None:
            if (now.date() - date.fromisoformat(sg["sig_date"])).days > 20:
                sg["status"] = "no_entry"
                sg["closed_at"] = now.date().isoformat()
            continue
        if tr.get("void"):
            sg.update(status="no_fill_" + tr["void"], closed_at=now.date().isoformat(),
                      note="P120 체결 필터 %s" % tr["void"])
            sg.pop("mtm", None)
            continue
        sg.update(entry_date=tr["entry_date"], entry=round(tr["entry"], 6),
                  tgt=round(tr["tgt"], 6), days_held=tr["days"])
        if tr.get("exit_date"):
            sg.update(status="closed", exit_date=tr["exit_date"], exit_px=round(tr["exit"], 6),
                      reason=tr["reason"], hit=bool(tr["hit"]), days=tr["days"],
                      gross=round(tr["gross"], 6),
                      net=round(tr["gross"] - RULES[sg["rule"]]["cost"], 6),
                      closed_at=now.date().isoformat())
            sg.pop("mtm", None)
        elif tr.get("last_date") and (now.date() - date.fromisoformat(tr["last_date"])).days > 10:
            sg.update(status="closed", exit_date=tr["last_date"],
                      exit_px=round(tr["last_close"], 6), reason="stale_exit", hit=False,
                      days=tr["days"], gross=round(tr["last_close"] / tr["entry"] - 1.0, 6),
                      net=round(tr["last_close"] / tr["entry"] - 1.0 - RULES[sg["rule"]]["cost"], 6),
                      closed_at=now.date().isoformat())
            sg.pop("mtm", None)
        else:
            sg["status"] = "entered"
            sg["mtm"] = (round(tr["last_close"] / tr["entry"] - 1.0, 6)
                         if tr.get("last_close") else 0.0)

    # (c) 5슬롯 (결정은 최초 1회 고정 — 과거 판정이 나중에 뒤집히지 않는다)
    _assign_slots(led, market)


def _first_idx_after(dates, dth):
    for i, d in enumerate(dates):
        if d > dth:
            return i
    return len(dates)


def _resolve_trade(market, s, sig_date, rv, base_last, now):
    ds = s["d"]
    pos = int(np.searchsorted(ds, sig_date))
    if pos >= len(ds) or ds[pos] != sig_date:
        return None
    H, tp = rv["H"], rv["tp"]
    j0 = pos + 1
    if j0 >= len(ds) or not _bar_complete(market, ds[j0], s["ts"][j0], base_last, now):
        return None
    entry = float(s["o"][j0])
    if not np.isfinite(entry) or entry <= 0:
        return None
    # P120 fill_ok_daily — 신호봉 종가 대비 진입(시가) 갭 +5% 초과 · 진입봉 가격고정(상한가·정지 락) ·
    # 진입봉 몸통 +25% 이상은 그 신호를 '미체결'로 확정한다(진입봉은 이미 마감돼 있으므로 미래참조가 아니다).
    if rv.get("filters") == "daily":
        c_sig = float(s["c"][pos])
        if np.isfinite(c_sig) and c_sig > 0 and entry / c_sig - 1 > MAXGAP_D:
            return dict(void="gap_gt_5pct")
        if float(s["o"][j0]) == float(s["h"][j0]) == float(s["l"][j0]):
            return dict(void="locked_price")
        if float(s["c"][j0]) / entry - 1 >= MAXBAR_D:
            return dict(void="entry_body_ge_25pct")
    tgt = entry * (1.0 + tp)
    out = dict(entry_date=ds[j0], entry=entry, tgt=tgt, days=0, exit_date=None,
               last_date=ds[j0], last_close=float(s["c"][j0]) if np.isfinite(s["c"][j0]) else None)
    for k in range(1, H + 1):
        j = pos + k
        if j >= len(ds) or not _bar_complete(market, ds[j], s["ts"][j], base_last, now):
            break
        hi, op, cl = float(s["h"][j]), float(s["o"][j]), float(s["c"][j])
        out["days"] = k
        if np.isfinite(cl):
            out["last_close"] = cl
            out["last_date"] = ds[j]
        if np.isfinite(hi) and hi >= tgt:
            px = op if (np.isfinite(op) and op > tgt) else tgt
            out.update(exit_date=ds[j], exit=px, reason="tp", hit=True, gross=px / entry - 1.0)
            return out
        if k == H:
            if not np.isfinite(cl):
                break
            out.update(exit_date=ds[j], exit=cl, reason="timeout", hit=False, gross=cl / entry - 1.0)
            return out
    return out


def _assign_slots(led, market):
    """시장당 5슬롯 · 종목당 1포지션 · 진입일 거래대금 상위 우선. 결정은 최초 1회 고정."""
    rows = [s for s in led["signals"] if s["market"] == market and s.get("entry_date")
            and s.get("status") in ("entered", "closed")]
    reps = {}
    for s in rows:
        key = (s["symbol"], s["entry_date"])
        prev = reps.get(key)
        if prev is None or RULES[s["rule"]]["rank"] < RULES[prev["rule"]]["rank"]:
            reps[key] = s
    decided = {id(s) for s in rows if s.get("slot_status")}
    open_pos = [(s["symbol"], s.get("exit_date") or s.get("hold_until") or "9999-12-31")
                for s in rows if s.get("slot_status") == "filled"]
    todo = sorted((s for k, s in reps.items() if not s.get("slot_status")),
                  key=lambda r: (r["entry_date"], -float(r.get("liq20") or 0), r["symbol"]))
    # 같은 진입일의 비대표(규칙 중복)는 dup_symbol 로 표시
    for s in rows:
        if not s.get("slot_status") and reps.get((s["symbol"], s["entry_date"])) is not s:
            s["slot_status"] = "dup_symbol"
    for s in todo:
        d = s["entry_date"]
        open_pos = [(sym, xd) for (sym, xd) in open_pos if xd >= d]
        occupied = {sym for sym, _ in open_pos}
        if s["symbol"] in occupied:
            s["slot_status"] = "dup_symbol"
            continue
        if len(open_pos) >= SLOTS:
            s["slot_status"] = "skipped_slot"
            continue
        s["slot_status"] = "filled"
        s["hold_until"] = s.get("exit_date") or (
            date.fromisoformat(d) + timedelta(days=2 * RULES[s["rule"]]["H"])).isoformat()
        open_pos.append((s["symbol"], s.get("exit_date") or s["hold_until"]))


# ------------------------------------------------------------------ 통계
def compute_stats(led, now):
    rules_out = {}
    for rk in RULES:
        sigs = [s for s in led["signals"] if s["rule"] == rk]
        closed = [s for s in sigs if s.get("status") == "closed"]
        entries = [s for s in sigs if s.get("entry_date")]
        opened = [s for s in sigs if s.get("status") == "entered"]
        st = summarize(closed) if closed else dict(n=0)
        st.update(n_sig=len(sigs), n_entries=len(entries), n_open=len(opened), n_closed=len(closed),
                  n_filled=len([s for s in entries if s.get("slot_status") == "filled"]),
                  n_skip_slot=len([s for s in entries if s.get("slot_status") == "skipped_slot"]),
                  n_void=len([s for s in sigs if str(s.get("status", "")).startswith("no_fill")]))
        if closed:
            fc = [s for s in closed if s.get("slot_status") == "filled"]
            f = summarize(fc) if fc else dict(n=0)
            st["slot5"] = {k: f.get(k) for k in ("n", "mean", "win", "ci_lo", "ci_hi", "sum", "mean_ex_top5")}
        rules_out[rk] = st

    port = {}
    for mk in MARKETS:
        filled = [s for s in led["signals"] if s["market"] == mk and s.get("slot_status") == "filled"
                  and s.get("entry_date")]
        skipped = [s for s in led["signals"] if s["market"] == mk and s.get("slot_status") == "skipped_slot"]
        if not filled:
            port[mk] = dict(slots=SLOTS, n_filled=0, n_skip=len(skipped), max_concurrent=0,
                            return_pct=0.0, mdd_pct=0.0, n_closed=0, trades_per_day=None, days=0)
            continue
        days_sorted = sorted({s["entry_date"] for s in filled} |
                             {(s.get("exit_date") or s["entry_date"]) for s in filled})
        maxc = 0
        for d in days_sorted:
            live = [s for s in filled if s["entry_date"] <= d and (s.get("exit_date") or "9999") >= d]
            maxc = max(maxc, len(live))
        curve = []
        for d in days_sorted:
            eq = 100.0
            for s in filled:
                if s["entry_date"] > d:
                    continue
                if s.get("exit_date") and s["exit_date"] <= d:
                    eq += 100.0 * WEIGHT * float(s["net"])
                else:
                    eq += 100.0 * WEIGHT * float(s.get("mtm") or 0.0)
            curve.append((d, eq))
        peak, mdd = -1e18, 0.0
        for _, eq in curve:
            peak = max(peak, eq)
            mdd = max(mdd, (peak - eq) / peak) if peak > 0 else mdd
        closed = [s for s in filled if s.get("status") == "closed"]
        realized = sum(float(s["net"]) for s in closed)
        span = _days(min(s["entry_date"] for s in filled),
                     max((s.get("exit_date") or s["entry_date"]) for s in filled))
        port[mk] = dict(slots=SLOTS, n_filled=len(filled), n_skip=len(skipped), n_closed=len(closed),
                        max_concurrent=maxc, return_pct=round(100.0 * WEIGHT * realized, 3),
                        mdd_pct=round(100.0 * mdd, 3),
                        trades_per_day=(round(len(closed) / span, 3) if span else None), days=span,
                        capital_model="초기자본 100 · 슬롯5 · 종목당 20% · 비복리 · 실현+보유평가")

    stale = {}
    for mk in MARKETS:
        last = (led.get("latest_confirmed") or {}).get(mk)
        stale[mk] = _stale(market=mk, last=last, today=now.date())
    closed_all = [s for s in led["signals"] if s.get("status") == "closed"]
    return dict(stats=dict(rules=rules_out,
                           total=dict(n_closed=len(closed_all),
                                      mean=(float(np.mean([s["net"] for s in closed_all]))
                                            if closed_all else None)),
                           maturity=maturity_state(led, rules_out, now), stale_days=stale,
                           coverage=led.get("coverage") or {},
                           started_at=led["created_at"],
                           forward_days=(now.date() - date.fromisoformat(led["created_at"][:10])).days,
                           detected_through=led["detected_through"],
                           latest_confirmed=led.get("latest_confirmed")),
                portfolio=port)


def _stale(market, last, today):
    """마지막 확정 봉이 얼마나 낡았는가. UP 은 24시간 시장이라 달력일, KR·US 는 평일 수."""
    if not last:
        return None
    d0 = date.fromisoformat(last)
    if today <= d0:
        return 0
    if market == "UP":
        return (today - d0).days
    n, d = 0, d0
    while d < today:
        d += timedelta(days=1)
        if d.weekday() < 5:
            n += 1
    return n


def _days(a, b):
    try:
        return max(1, (date.fromisoformat(b) - date.fromisoformat(a)).days)
    except Exception:
        return 1


def maturity_state(led, rules_out, now):
    days = (now.date() - date.fromisoformat(led["created_at"][:10])).days
    need = "청산 %d건 · %d일" % (MATURITY_CLOSED, MATURITY_DAYS)
    ready = [rk for rk, v in rules_out.items() if v.get("n_closed", 0) >= MATURITY_CLOSED]
    per = {rk: v.get("n_closed", 0) for rk, v in rules_out.items()}
    if days < MATURITY_DAYS or not ready:
        return dict(state="미성숙", need=need, days=days, per_rule=per)
    return dict(state="판정 가능", need=need, days=days, ready_rules=ready, per_rule=per)


def maybe_verdict(led, now):
    mat = (led.get("stats") or {}).get("maturity") or {}
    if mat.get("state") != "판정 가능":
        return None
    marker = led.setdefault("verdict_marker", {})
    fired = []
    for rk in mat.get("ready_rules") or []:
        n = (led["stats"]["rules"].get(rk) or {}).get("n_closed", 0)
        prev = marker.get(rk)
        if prev is None or n >= int(prev) + 25:
            fired.append(rk)
    last_at = led.get("verdict_created_at")
    if not fired and last_at:
        try:
            if (now - datetime.fromisoformat(last_at)).days >= 30:
                fired = ["정기"]
        except Exception:
            pass
    if not fired:
        return None
    for rk in mat.get("ready_rules") or []:
        marker[rk] = (led["stats"]["rules"].get(rk) or {}).get("n_closed", 0)
    led["verdict_created_at"] = now.isoformat(timespec="seconds")
    return dict(kind="verdict", at=now.isoformat(timespec="seconds"), fired_for=fired, maturity=mat,
                stats=led["stats"], portfolio=led["portfolio"],
                note="전진 표본 성숙 — 규칙별 성과를 04시 보고 형식으로 정리한다(승격·실거래 없음).")


# ------------------------------------------------------------------ 자체 검증
# P-US-PARITY — 셀프테스트 parity 를 두 잣대로 나눈다(2026-12-12 · 규칙·문턱·비용 변경 0).
#   fixed : 원본 P118 봉인 스냅샷(고정 창·고정 분할·base 전용) → PASS/FAIL 판정
#   drift : 지금 데이터(overlay·롤링 창·65% 재계산) → 관측 경보(판정에 넣지 않는다)
FIXED_PARITY = {
    "US": dict(end="2026-11-27", as_of="2026-11-27T23:59:59+09:00", split="2025-11-10", n_days=753,
               ref=dict(n=142, mean=0.027730842315984407, win=0.8169014084507042),
               tol=dict(mean=5e-7, win=1e-6),
               src="research/.p118/finalists.json US_DROPGAP H10_tp5 oos(2026-11-29) · "
                   "2023-11-28~2026-11-27 753거래일 · 65% 분할 인덱스 489"),
}
PARITY_TOL = dict(n=0.02, n_abs=3, mean=0.006, win=0.02)


def _parity_fixed(rk, rv, fin, overlay, now):
    """① Fixed parity — 봉인 원본 창·고정 분할·base 전용 재계산 ↔ finalists.json.

    US 는 원본 753거래일·고정 분할(2025-11-10)·142건을 **정확 일치**(n 동일, 평균 5e-7)로 요구한다.
    그 밖의 규칙은 base 스냅샷(무변경 DB)의 확정 마지막 봉을 창 끝, 65% 인덱스를 고정 분할로 쓴다.
    봉인 base 스냅샷만 읽으므로(overlay 는 as-of 수신 게이트가 전부 거부) 매일 같은 값이 나온다.
    """
    mk = rv["market"]
    spec = FIXED_PARITY.get(rk)
    if spec:
        end, split_fix = spec["end"], spec["split"]
        as_of = datetime.fromisoformat(spec["as_of"])
    else:
        _syms, mx = base_meta()
        end = base_through(mk, mx[mk], now)
        split_fix = None
        as_of = datetime.combine(date.fromisoformat(end), dtime(23, 59, 59), KST)
    diag = {}
    ser = load_series(mk, overlay, now=now, lookback_days=1400, as_of=as_of, diag=diag)
    ref = load_series("REF", overlay, now=now, lookback_days=1400, as_of=as_of)
    idx_ma = idx_regime(ser if mk == "UP" else ref, IDX_TICKER[mk])
    rows, info = _backtest(mk, ser, ref, idx_ma, rv, split=split_fix)
    got = summarize(rows) if rows else dict(n=0)
    days = sorted({d for s in ser.values() for d in s["d"]})
    design = "H%d_tp%d" % (rv["H"], round(rv["tp"] * 100))
    fk = next((k for k in fin if fin[k].get("market") == mk and fin[k].get("name") == _fin_name(rk)), None)
    refstat = ((fin.get(fk) or {}).get("designs") or {}).get(design, {}).get("oos", {}) if fk else {}
    ref_v = (spec["ref"] if spec else
             dict(n=refstat.get("n"), mean=refstat.get("mean"), win=refstat.get("win_rate")))
    tol = spec["tol"] if spec else dict(mean=PARITY_TOL["mean"], win=PARITY_TOL["win"])
    n_tol = 0 if spec else max(PARITY_TOL["n_abs"], PARITY_TOL["n"] * (ref_v.get("n") or 0))
    ok = bool(got.get("n") and ref_v.get("n")
              and abs(got["n"] - ref_v["n"]) <= n_tol
              and abs(got["mean"] - ref_v["mean"]) <= tol["mean"]
              and abs(got["win"] - ref_v["win"]) <= tol["win"])
    note = None
    if spec and spec.get("n_days") and len(days) != spec["n_days"]:
        ok, note = False, "base 스냅샷 거래일 %d≠%d(봉인 원본이 바뀌었다)" % (len(days), spec["n_days"])
    rec = dict(design=design, window="%s~%s" % (days[0] if days else "-", end), n_days=len(days),
               split=info["split"], n_raw=info["n_raw"],
               got={k: got.get(k) for k in ("n", "mean", "win", "median", "ci_lo", "ci_hi",
                                            "mean_ex_top5", "pf")},
               ref=dict(n=ref_v.get("n"), mean=ref_v.get("mean"), win=ref_v.get("win")),
               tol=dict(n=n_tol, mean=tol["mean"], win=tol["win"]), loader=diag,
               src=(spec.get("src") if spec else "base 봉인 스냅샷 · 65% 인덱스 고정"),
               pass_=ok)
    if note:
        rec["note"] = note
    return rec, {"%s|%s" % (r["symbol"], r["sig_date"]) for r in rows}


def _parity_checks(overlay, now, fin):
    """(fixed, drift) — fixed 만 PASS/FAIL 로 판정하고 drift 는 경보로만 남긴다."""
    fixed, drift = {}, {}
    for rk, rv in RULES.items():
        if rv.get("model") or rv.get("custom"):   # 신경망(E)·G1 은 전용 검사에서 따로 본다
            continue
        mk = rv["market"]
        frec, fids = _parity_fixed(rk, rv, fin, overlay, now)
        ser = load_series(mk, overlay, now=now, lookback_days=1400)
        ref = load_series("REF", overlay, now=now, lookback_days=1400)
        idx_ma = idx_regime(ser if mk == "UP" else ref, IDX_TICKER[mk])
        rows, info = _backtest(mk, ser, ref, idx_ma, rv)
        got = summarize(rows) if rows else dict(n=0)
        dids = {"%s|%s" % (r["symbol"], r["sig_date"]) for r in rows}
        added, removed = sorted(dids - fids), sorted(fids - dids)
        dn = (got.get("n") or 0) - frec["got"]["n"]
        fixed[rk] = frec
        drift[rk] = dict(split=info["split"], n_raw=info["n_raw"],
                         got={k: got.get(k) for k in ("n", "mean", "win")},
                         vs_fixed=dict(n=dn, mean=(got.get("mean") or 0.0) - (frec["got"]["mean"] or 0.0),
                                       added=len(added), removed=len(removed),
                                       added_sample=added[:5], removed_sample=removed[:5]),
                         warning=bool(added or removed or dn),
                         note="현재 overlay·롤링 창·65% 재계산 — 데이터가 늘면 OOS 경계가 움직이는 것이 정상"
                              "(판정에 넣지 않는다)")
    return fixed, drift


def cmd_selftest(state_dir):
    now = now_kst()
    overlay = open_overlay(state_dir)
    fin = jload(FINALISTS, {}) or {}
    res = dict(at=now.isoformat(timespec="seconds"), checks={})

    fixed, drift = _parity_checks(overlay, now, fin)
    par_pass = all(v["pass_"] for v in fixed.values())
    res["checks"]["parity"] = dict(
        basis="fixed=봉인 원본 창·고정 분할·base 전용(PASS/FAIL) | "
              "drift=현재 데이터·롤링 창·65% 재계산(관측 경보 · 판정 제외)",
        fixed=fixed, drift=drift, pass_=par_pass)

    causal = {}
    rng = np.random.default_rng(11)
    for rk, rv in RULES.items():
        if rv.get("model") or rv.get("custom"):   # 신경망·G1 은 점수/스캔 불변성으로 따로 본다
            continue
        mk = rv["market"]
        series = load_series(mk, overlay, now=now, lookback_days=700)
        ref = load_series("REF", overlay, now=now, lookback_days=700)
        idx_ma = idx_regime(series if mk == "UP" else ref, IDX_TICKER[mk])
        diffs = checked = 0
        syms = [x for x in sorted(series) if len(series[x]["d"]) > 120]
        pick = list(rng.choice(syms, size=min(4, len(syms)), replace=False)) if syms else []
        for sym in pick:
            s = series[sym]
            n = len(s["d"])
            full = sig_mask(calc_feats(s, ref, IDX_TICKER[mk], idx_ma), rv["conds"], n)
            for cut in rng.integers(80, n - 2, size=3):
                cut = int(cut)
                sub = {k: s[k][:cut + 1] for k in ("o", "h", "l", "c", "v", "val", "ts")}
                sub["d"] = s["d"][:cut + 1]
                tr = sig_mask(calc_feats(sub, ref, IDX_TICKER[mk], idx_ma), rv["conds"], cut + 1)
                checked += 1
                if not np.array_equal(full[:cut + 1], tr):
                    diffs += 1
        causal[rk] = dict(checked=checked, diffs=int(diffs), pass_=diffs == 0)
    res["checks"]["causality"] = causal
    res["checks"]["slots"] = _slot_selftest()
    res["checks"]["g1"] = _g1_selftest(overlay, now)
    res["checks"]["g1_arms"] = _g1_arms_slot_selftest()
    res["checks"]["p120"] = _p120_selftest()
    res["checks"]["p120_rank"] = _rank_selftest()
    res["pass"] = (par_pass and all(v["pass_"] for v in causal.values())
                   and res["checks"]["slots"]["pass_"] and res["checks"]["g1"]["pass_"]
                   and res["checks"]["g1_arms"]["pass_"]
                   and res["checks"]["p120"]["pass_"] and res["checks"]["p120_rank"]["pass_"])
    atomic_json(state_paths(state_dir)["selftest"], res)
    overlay.close()

    def _pct(x, d=4):
        return (("%%.%df%%%%" % d) % (100.0 * x)) if isinstance(x, (int, float)) else "-"

    fl = ["%s %s n=%s/%s mean=%s/%s win=%s/%s" % (
              rk, "PASS" if v["pass_"] else "FAIL", v["got"]["n"], v["ref"]["n"],
              _pct(v["got"]["mean"]), _pct(v["ref"]["mean"]),
              _pct(v["got"]["win"], 2), _pct(v["ref"]["win"], 2))
          for rk, v in fixed.items()]
    dl = ["%s %s n=%s(%+d) mean=%s added=%d removed=%d split=%s" % (
              rk, "WARN" if v["warning"] else "flat", v["got"]["n"], v["vs_fixed"]["n"],
              _pct(v["got"]["mean"]), v["vs_fixed"]["added"], v["vs_fixed"]["removed"], v["split"])
          for rk, v in drift.items()]
    line_fixed = "FIXED parity  : %s | %s" % ("PASS" if par_pass else "FAIL", " | ".join(fl))
    line_drift = "ROLLING drift : %s | %s" % ("WARN" if any(v["warning"] for v in drift.values()) else "flat",
                                              " | ".join(dl))
    brief = dict(parity=dict(fixed=fixed, drift=drift, pass_=par_pass,
                             fixed_line=line_fixed, drift_line=line_drift),
                 causality=causal, slots=res["checks"]["slots"], p120=res["checks"]["p120"],
                 g1=res["checks"]["g1"], g1_arms=res["checks"]["g1_arms"],
                 p120_rank=res["checks"]["p120_rank"], pass_=res["pass"])
    print(json.dumps(brief, ensure_ascii=False, indent=1))
    print(line_fixed)
    print(line_drift)
    return 0 if res["pass"] else 3


def _g1_selftest(overlay, now=None):
    """KR_G1 검사 — ① 절단 불변(미래참조 0) ② 역사 재생(진단).

    R42 G1 의 원 판정(3,194건 +1.983%·승률 65.25%, 2017~2026·281종목)은 다른 유니버스·기간이라
    여기서는 재생 수치를 진단으로만 싣고, pass 는 절단 불변과 재생 성립(신호>0)으로 본다.
    """
    rv = RULES["KR_G1"]
    out = dict(rule="KR_G1", H=rv["H"], tp=rv["tp"], cost=rv["cost"],
               min_events=G1_MIN_EVENTS, pct=G1_PCT, cap=G1_CAP)
    series = load_series("KR", overlay, now=now, lookback_days=1400)
    ref = load_series("REF", overlay, now=now, lookback_days=1400)
    if not series:
        out.update(pass_=False, error="no KR series")
        return out
    latest = max(s["d"][-1] for s in series.values())
    first = min(s["d"][0] for s in series.values())
    scan = _g1_scan(series, ref, "0000-00-00", latest, complete=None)
    n_sig = sum(len(v) for v in scan.values())
    out["hist"] = dict(days=len(scan), signals=n_sig, first_day=first, last_day=latest)

    trades = []
    for d, hs in scan.items():
        for h in hs:
            s = series.get(h["sym"])
            if not s:
                continue
            pos = int(np.searchsorted(s["d"], d))
            if pos >= len(s["d"]) or s["d"][pos] != d:
                continue
            trades.append((d, h["sym"], s, pos))

    def _replay(rv_x):
        rows_x = []
        for d, sym, s, pos in trades:
            tr = trade_at(s, pos, rv_x["H"], rv_x["tp"])
            if tr:
                rows_x.append(dict(sym=sym, d=d, net=tr["exit"] / tr["entry"] - 1.0 - rv_x["cost"],
                                   hit=bool(tr["hit"]), exit_idx=int(tr["exit_idx"])))
        return rows_x

    base_rows = _replay(rv)
    if base_rows:
        arr = np.array([r["net"] for r in base_rows], float)
        out["replay"] = dict(n=int(len(arr)), mean=round(float(arr.mean()), 6),
                             win=round(float((arr > 0).mean()), 4),
                             tp_hit=round(float(np.mean([r["hit"] for r in base_rows])), 4),
                             median=round(float(np.median(arr)), 6))
    else:
        out["replay"] = dict(n=0)

    # R70 3팔 — 같은 거래집합·같은 진입에서 청산 tp 만 달라졌을 때의 기계적 성질(진단 · 미래참조 0).
    #  기대: 거래 수 동일 · 청산일이 빨라지지 않음 · TP 적중률 TP11 ≥ TP12 ≥ TP14 · 평균수익은 tp 와 함께 오름.
    arms = {}
    if G1_ARMS and base_rows:
        base_by = {(r["d"], r["sym"]): r for r in base_rows}
        for ak in G1_ARMS:
            rs = _replay(RULES[ak])
            nets = np.array([r["net"] for r in rs], float)
            later = sum(1 for r in rs if (r["d"], r["sym"]) in base_by
                        and r["exit_idx"] >= base_by[(r["d"], r["sym"])]["exit_idx"])
            arms[ak] = dict(tp=RULES[ak]["tp"], n=int(len(rs)),
                            mean=(round(float(nets.mean()), 6) if len(nets) else None),
                            win=(round(float((nets > 0).mean()), 4) if len(nets) else None),
                            tp_hit=(round(float(np.mean([r["hit"] for r in rs])), 4) if rs else None),
                            exit_not_earlier=int(later))
        tol = 0.002      # 0.2%p — 표본 잠음 허용(기계적 단조성만 본다)
        ok_n = all(v["n"] == out["replay"].get("n") for v in arms.values())
        ok_hit = all(arms[a]["tp_hit"] >= arms[b]["tp_hit"] for a, b in zip(G1_ARMS, G1_ARMS[1:]))
        ok_exit = all(v["exit_not_earlier"] == v["n"] for v in arms.values())
        ok_mean = (arms[G1_ARMS[0]]["mean"] >= out["replay"]["mean"] - tol
                   and arms[G1_ARMS[-1]]["mean"] >= arms[G1_ARMS[0]]["mean"] - tol)
        out["arms"] = dict(per_arm=arms, same_trades=bool(ok_n), tp_hit_ordered=bool(ok_hit),
                          exit_not_earlier=bool(ok_exit), mean_ordered=bool(ok_mean),
                          pass_=bool(ok_n and ok_hit and ok_exit and ok_mean))
    else:
        out["arms"] = dict(per_arm=arms, pass_=False, note="no replay trades")

    days = sorted(scan)
    if len(days) >= 3:
        pick = [days[int(len(days) * k / 4)] for k in (1, 2, 3)]
    else:
        pick = days
    diffs = []
    for t in pick:
        tr_series = {}
        for sym, s in series.items():
            i = int(np.searchsorted(s["d"], t, side="right"))
            if i <= 0:
                continue
            tr_series[sym] = dict(d=s["d"][:i], o=s["o"][:i], h=s["h"][:i], l=s["l"][:i],
                                  c=s["c"][:i], v=s["v"][:i], val=s["val"][:i], ts=s["ts"][:i])
        tr_ref = {}
        for k, s in (ref or {}).items():
            i = int(np.searchsorted(s["d"], t, side="right"))
            if i <= 0:
                continue
            tr_ref[k] = dict(d=s["d"][:i], o=s["o"][:i], h=s["h"][:i], l=s["l"][:i],
                             c=s["c"][:i], v=s["v"][:i], val=s["val"][:i], ts=s["ts"][:i])
        a = sorted(h["sym"] for h in scan.get(t, []))
        b_scan = _g1_scan(tr_series, tr_ref, "0000-00-00", t, complete=None)
        b = sorted(h["sym"] for h in b_scan.get(t, []))
        if a != b:
            diffs.append(dict(day=t, full=a[:5], truncated=b[:5]))
    out["causal"] = dict(checked=len(pick), diffs=len(diffs), detail=diffs[:3])
    out["pass_"] = bool(len(diffs) == 0 and n_sig > 0 and (out.get("arms") or {}).get("pass_"))
    return out


def _g1_arms_slot_selftest():
    """R70 3팔의 기록 규칙 검사 — ① 부착 복제는 멱등 ② 슬롯 대표는 항상 KR_G1 ③ 팔은 기록만.

    데이터 없이 구조만 본다: 같은 종목·진입일이면 KR_G1(rank 2)이 대표로 남고
    TP11·TP12·TP14 는 dup_symbol 이 되어 계좌·포트폴리오를 바꾸지 않는다.
    """
    led = dict(signals=[dict(id="KR_G1|X|2026-11-02", market="KR", rule="KR_G1", symbol="X",
                             name="X", sig_date="2026-11-02", status="closed",
                             entry_date="2026-11-03", exit_date="2026-11-20", liq20=8.1,
                             feat={"volx20": 3.2, "T": 2.9, "n_prior": 412}, net=0.10, slot_status=None)])
    n1 = _g1_sync_arms(led)
    n2 = _g1_sync_arms(led)
    arms = [x for x in led["signals"] if x.get("arm_of")]
    base_rec = led["signals"][0]
    # 실제 순서대로: 팔도 진입·청산이 끝난 뒤 슬롯을 배정한다(같은 종목·진입일).
    for x in arms:
        x.update(status="closed", entry_date="2026-11-03", exit_date="2026-11-20",
                 net=0.10 + (x["arm_tp"] - 0.10), slot_status=None)
    _assign_slots(led, "KR")
    ok_sync = (n1 == len(G1_ARMS) and n2 == 0 and len(arms) == len(G1_ARMS))
    ok_ids = len({x["id"] for x in led["signals"]}) == len(led["signals"])
    ok_slot = (base_rec.get("slot_status") == "filled"
               and all(x.get("slot_status") == "dup_symbol" for x in arms))
    ok_tp = all(abs(x["arm_tp"] - RULES[x["rule"]]["tp"]) < 1e-12 for x in arms)
    ok_same = all((x["symbol"], x["sig_date"], x["feat"]) ==
                  (base_rec["symbol"], base_rec["sig_date"], base_rec["feat"]) for x in arms)
    return dict(added=n1, again=n2, n_arms=len(arms), base_slot=base_rec.get("slot_status"),
                arm_slots=sorted({x.get("slot_status") for x in arms}),
                sync=bool(ok_sync), ids=bool(ok_ids), slot=bool(ok_slot), tp=bool(ok_tp),
                same_trade=bool(ok_same),
                pass_=bool(ok_sync and ok_ids and ok_slot and ok_tp and ok_same))


def _p120_selftest():
    """방안 E 의 피처 34개·전처리·HGB 추론을 P120 원 계산(feat_US.npz + 직렬화 모델)과 대조한다.

    · 피처: base DB 에서 다시 계산한 마지막 봉 행 ↔ feat_US.npz 원행렬 (오차 0 요구, 상한 1e-6)
    · 추론: 같은 모델·전처리로 npz 행과 재계산 행의 확률이 비트 동일한가
    · 절단 불변성: 같은 날의 미래 봉을 붙였을 때 확률이 비트 동일한가
    """
    rv = RULES["US_HGB_E"]
    mdl = rv["model"]
    out = dict(key=mdl["key"], pct=mdl["pct"], lookback_bars=mdl.get("lookback_bars"))
    mp = P120_MODELS / (mdl["key"] + ".joblib")
    miss = [str(p) for p in (P118_FEAT, mp) if not p.exists()]
    if miss:
        out.update(pass_=False, missing=miss)
        return out
    z = np.load(P118_FEAT, allow_pickle=True)
    Fref, dayref, symref, names = z["F"], z["day"], z["sym"], z["names"]
    st = np.flatnonzero(np.r_[True, symref[1:] != symref[:-1]])
    en = np.r_[st[1:], len(symref)]
    rng_of = {str(names[symref[a]]): (int(a), int(b)) for a, b in zip(st, en)}
    bars = int(mdl.get("lookback_bars") or P120_LOOKBACK_BARS_D)
    con = _base_con()
    try:
        idx_map = dict(con.execute("select date,close from bars where market='REF' and symbol=?",
                                   (IDX_TICKER["US"],)).fetchall())
        rng = np.random.default_rng(19)
        syms = sorted(rng_of)
        pick = [syms[i] for i in rng.permutation(len(syms))[:10]]
        feat_max, nan_mis, sc_max = 0.0, 0, 0.0
        worst = None
        n_feat = n_sc = 0
        caus = dict(checked=0, diffs=0)
        for sym in pick:
            a, b = rng_of[sym]
            rows = con.execute("select date,open,high,low,close,volume,value from bars "
                               "where market='US' and symbol=? order by date", (sym,)).fetchall()
            if len(rows) < 300:
                continue
            ds = [r[0] for r in rows]
            arr = np.array([(r[1], r[2], r[3], r[4], r[5],
                             (r[6] if r[6] is not None else r[4] * r[5])) for r in rows], float)
            d_last = str(np.datetime64(int(dayref[b - 1]), "D"))
            if ds[-1] != d_last:
                continue
            i0, i1 = _daily_anchor(ds, d_last, bars)
            uds = sorted(set(ds))
            ir = p120_idx_rows(uds, idx_map)
            F = p120_feats_daily(ds[i0:i1], arr[i0:i1, 0], arr[i0:i1, 1], arr[i0:i1, 2],
                                 arr[i0:i1, 3], arr[i0:i1, 4], arr[i0:i1, 5], idx_map, ir)
            got, want = F[-1], Fref[b - 1]
            dd = float(np.abs(np.nan_to_num(got - want, nan=0.0)).max())
            nan_mis += int((np.isnan(got) != np.isnan(want)).sum())
            if dd > feat_max:
                feat_max = dd
                worst = (sym, int(np.argmax(np.abs(np.nan_to_num(got - want, nan=0.0)))))
            n_feat += 1
            sl = float(p120_score(mdl["key"], got[None, :])[0])
            sr = float(p120_score(mdl["key"], want[None, :])[0])
            sc_max = max(sc_max, abs(sl - sr))
            n_sc += 1
            # 절단 불변상 — 같은 날 d_mid 에서 끝낸 창 vs 미래 봉 포함
            k_mid = int(len(ds) * 0.8)
            d_mid = ds[k_mid]
            j0, j1 = _daily_anchor(ds, d_mid, bars)
            if j1 - j0 < 100:
                continue
            Fa = p120_feats_daily(ds[j0:j1], arr[j0:j1, 0], arr[j0:j1, 1], arr[j0:j1, 2],
                                  arr[j0:j1, 3], arr[j0:j1, 4], arr[j0:j1, 5], idx_map, ir)
            Fb = p120_feats_daily(ds[j0:i1], arr[j0:i1, 0], arr[j0:i1, 1], arr[j0:i1, 2],
                                  arr[j0:i1, 3], arr[j0:i1, 4], arr[j0:i1, 5], idx_map, ir)
            pos = int(np.searchsorted(ds[j0:i1], d_mid))
            sa = float(p120_score(mdl["key"], Fa[-1][None, :])[0])
            sb = float(p120_score(mdl["key"], Fb[pos][None, :])[0])
            caus["checked"] += 1
            if not (sa == sb and np.array_equal(np.nan_to_num(Fa[-1], nan=-9),
                                                np.nan_to_num(Fb[pos], nan=-9))):
                caus["diffs"] += 1
    finally:
        con.close()
    out.update(feat_max_abs_diff=feat_max, feat_nan_mismatch=nan_mis, feat_rows=n_feat,
               feature_worst=worst, score_max_abs_diff=sc_max, score_rows=n_sc, causality=caus)
    out["pass_"] = bool(n_feat >= 5 and feat_max <= 1e-6 and nan_mis == 0 and sc_max <= 1e-6
                        and caus["checked"] >= 3 and caus["diffs"] == 0)
    return out


def _rank_selftest():
    """순위 규칙 — pct=r/(N−1)·최소 5종목·절대확률 문턱 없음(점수를 10배 해도 선택 동일)."""
    sc = np.array([0.1, 0.2, 0.3, 0.4, 0.5, 0.6], float)
    keys = np.zeros(6, np.int64)
    rp = p120_rank_pct(sc, keys)
    ok_form = bool(np.allclose(rp, np.arange(6) / 5.0, atol=1e-6))
    ok_sel = bool(np.flatnonzero(rp >= 0.98).tolist() == [5])
    ok_min = bool(np.all(~np.isfinite(p120_rank_pct(sc[:4], keys[:4]))))
    ok_scale = bool(np.array_equal(p120_rank_pct(sc * 10.0, keys) >= 0.98, rp >= 0.98))
    sc2 = np.array([0.1, 0.2, 0.3, 0.4, 0.5, 0.9], float)
    k2 = np.array([0, 0, 0, 0, 0, 1], np.int64)
    rp2 = p120_rank_pct(sc2, k2)
    ok_key = bool(np.isnan(rp2[5]) and np.isfinite(rp2[4]))
    return dict(formula=ok_form, select=ok_sel, min5=ok_min, scale_free=ok_scale,
                per_day=ok_key, pass_=bool(ok_form and ok_sel and ok_min and ok_scale and ok_key))


def _fin_name(rk):
    return {"KR_M": "KR_DROPGAP_M", "KR_S": "KR_DROPGAP_S", "US": "US_DROPGAP", "UP": "UP_BREAK60"}[rk]


def _backtest(market, series, ref, idx_ma, rv, split=None):
    """전체 이력 → P118 과 같은 65% 분할 OOS 구간 신호 (규칙 내 종목 중복 진입 제거).

    split 을 주면 그 날짜를 고정 분할로 쓴다(fixed parity). None 이면 로드된 날짜의 65% 인덱스(원본 동작).
    """
    sigs = []
    for sym, s in series.items():
        if len(s["d"]) < 70:
            continue
        feats = calc_feats(s, ref, IDX_TICKER[market], idx_ma)
        m = sig_mask(feats, rv["conds"], len(s["c"]))
        for i in np.flatnonzero(m):
            tr = trade_at(s, int(i), rv["H"], rv["tp"])
            if not tr:
                continue
            sigs.append(dict(symbol=sym, sig_date=s["d"][int(i)], exit_date=s["d"][tr["exit_idx"]],
                             days=tr["days"], hit=tr["hit"],
                             net=tr["exit"] / tr["entry"] - 1.0 - rv["cost"]))
    all_days = sorted({d for sym in series for d in series[sym]["d"]})
    split = split or (all_days[int(len(all_days) * 0.65)] if all_days else None)
    n_raw = len(sigs)
    if split:
        sigs = [r for r in sigs if r["sig_date"] >= split]
    out, free = [], {}
    for r in sorted(sigs, key=lambda x: (x["sig_date"], x["symbol"])):
        if free.get(r["symbol"]) and r["sig_date"] < free[r["symbol"]]:
            continue
        out.append(r)
        free[r["symbol"]] = r["exit_date"]
    return out, dict(split=split, n_raw=n_raw)


def _slot_selftest():
    led = dict(signals=[])
    d1 = "2026-01-05"
    for i in range(7):
        led["signals"].append(dict(market="KR", rule="KR_M", symbol="S%02d" % i, sig_date=d1,
                                   entry_date=d1, exit_date=d1, liq20=2.0 + i * 0.01,
                                   status="closed", net=0.01 * (i + 1), slot_status=None))
    led["signals"].append(dict(market="KR", rule="KR_S", symbol="S06", sig_date=d1, entry_date=d1,
                               exit_date=d1, liq20=1.0, status="closed", net=0.02, slot_status=None))
    _assign_slots(led, "KR")
    filled = [s for s in led["signals"] if s.get("slot_status") == "filled"]
    skipped = [s for s in led["signals"] if s.get("slot_status") == "skipped_slot"]
    ok_n = len(filled) == SLOTS and len(skipped) == 2
    ok_rank = {s["symbol"] for s in filled} == {"S06", "S05", "S04", "S03", "S02"}
    realized = sum(float(s["net"]) for s in filled)
    ok_pnl = abs(100 * WEIGHT * realized - 20.0 * realized) < 1e-9
    # 고정성: 재계산해도 같은 결과
    before = {s["symbol"]: s["slot_status"] for s in led["signals"]}
    _assign_slots(led, "KR")
    ok_stable = before == {s["symbol"]: s["slot_status"] for s in led["signals"]}
    return dict(filled=len(filled), skipped=len(skipped), symbols=sorted(s["symbol"] for s in filled),
                pass_=bool(ok_n and ok_rank and ok_pnl and ok_stable))


# ------------------------------------------------------------------ 기타
def cmd_summary(state_dir):
    led = jload(state_paths(state_dir)["ledger"], {}) or {}
    print(json.dumps(dict(last_tick_at=led.get("last_tick_at"), tier=led.get("tier"),
                          stats=led.get("stats"), portfolio=led.get("portfolio"),
                          refresh=led.get("refresh"), last_status=led.get("last_status")),
                     ensure_ascii=False, indent=1))
    return 0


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
    led = new_ledger(now_kst())
    atomic_json(state_paths(state_dir)["ledger"], led)
    print(json.dumps({k: led[k] for k in ("version", "base_through", "detected_through")},
                     ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
