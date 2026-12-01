#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p54_r1_patterns_meta_regime.py — GPT 10대 추가 기술요구 R1 (#11168)

요구 2: 급등 전 60/30/15/5분 공통 전조 패턴 발굴 (시간대응 비급등 동료 대조군 포함)
요구 3: 실시간 '전조 vs 추격' 필터 (결정시점 이전 특징만, 문턱은 train 에서만 고정)
요구 4: 나쁜 알림용 별도 메타라벨링 AI (탐지기 대체 아님 / 완결 라벨만)
요구 7: 시장 국면별 검증 (decision_at 까지 관측된 정보만, strictly as-of)

경계(엄수)
  · 라이브 수집기(check.sh·analyze_1m.py)·예산·D70c·동결모델·forward_tracks·
    모의투자·실거래 코드·운영 원장 **무수정**. upbit_1m.db 는 열지 않는다(mode=ro 조차 필요 없음).
  · 재사용: research/.p52_shadow/track_b_panel.npz, track_b_bars.npz, track_b_events.json,
    track_b_loss_causes.json(497 알림 풀·손실범주 배정), track_b_protocol.json — 전부 읽기만.
  · 모든 쓰기는 research/.p54_shadow/ 와 이 작업이 소유한 산출물 4개뿐.
  · 테스트 PASS 는 수익성 근거가 아니다. 승격·자동활성·예산 변경은 어떤 경우에도 하지 않는다.

사용
  <WORKSPACE>/.venv_research/bin/python research/p54_r1_patterns_meta_regime.py --stage all
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
import hashlib
import json
import os
import sys
import time
from pathlib import Path

import numpy as np

# 동결 p48 v16(pickle)·lightgbm 은 venv 의 libgomp 가 필요하다. 환경변수 없이 실행되면 한 번만 재실행.
_VENV_LIB = "<WORKSPACE>/.venv_research/lib"
if os.environ.get("P54_REEXEC") != "1" and os.path.isdir(_VENV_LIB) and _VENV_LIB not in (os.environ.get("LD_LIBRARY_PATH") or ""):
    _env = dict(os.environ)
    _env["P54_REEXEC"] = "1"
    _env["LD_LIBRARY_PATH"] = _VENV_LIB + ((":" + _env["LD_LIBRARY_PATH"]) if _env.get("LD_LIBRARY_PATH") else "")
    os.execve(sys.executable, [sys.executable] + sys.argv, _env)

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
P52 = RES / ".p52_shadow"
P51 = RES / ".p51_shadow"
OUT = RES / ".p54_shadow"

P52_PANEL = P52 / "track_b_panel.npz"
P52_BARS = P52 / "track_b_bars.npz"
P52_EVENTS = P52 / "track_b_events.json"
P52_LOSS = P52 / "track_b_loss_causes.json"
P52_PROTO = P52 / "track_b_protocol.json"

PREP_NPZ = OUT / "r1_prep.npz"
PREP_JSON = OUT / "r1_prep.json"
REQ2_JSON = OUT / "r1_req2_patterns.json"
REQ3_JSON = OUT / "r1_req3_filter.json"
REQ4_JSON = OUT / "r1_req4_meta.json"
REQ7_JSON = OUT / "r1_req7_regime.json"
MODEL_NPZ = OUT / "r1_models.npz"
SEL_JSON = OUT / "r1_selections.json"
BOUNDARY_FIRST = OUT / "r1_boundary_first.json"
BOUNDARY_JSON = OUT / "r1_boundary.json"

SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_extra10_r1_20261121.json"
REPORT_PATH = RES / "reports" / "gpt_extra10_r1_report_20261121.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p54_r1_20261121.json"
TG_CONFIG = RES / ".telegram_config.json"
TG_JSON = OUT / "r1_telegram.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
MODEL_VERSION = "p54-r1/1.0.0"
PROTOCOL_VERSION = "p54-r1-proto/1.0.0"

# ── 52차 프로토콜에서 그대로 가져온 사전 고정 상수(재조정 없음) ────────────────
HORIZON = 60
SURGE = 0.05
EVENT_COOLDOWN_MIN = 30
ROUND_MIN = 5
PURGE_MIN, EMBARGO_MIN = 60, 30
RULE_ZVOL, RULE_R5 = 2.5, 0.01
FEE_PCT = 0.10
TP_PCT, SL_PCT = 5.0, -3.0
SPREAD_MULT_BASE = 1.00
SPREAD_MULT_MEASURED = 1.16
SPREAD_MULT_WORST = 2.00
BUDGET_PER_DAY = 15
COOLDOWN_MIN = 60
DECISION_LAG_S = 68.0
N_BOOT = 4000
SEED = 54

# 분할 — 52차 프로토콜 고정 구간. train 라벨 완결성 가드(60분)·embargo(30분)까지 차감한다.
TRAIN_END = 1794605400   # 2026-11-14T06:30:00+09:00 (52차 protocol train_window 종료)
OOS_LO = 1794611100      # 2026-11-14T08:05:00+09:00 (52차 protocol OOS 시작)
DET_TRAIN_MARGIN = 60 * 60 + PURGE_MIN * 60 + EMBARGO_MIN * 60       # 60분 라벨 + 60 purge + 30 embargo
META_TRAIN_MARGIN = 120 * 60 + PURGE_MIN * 60 + EMBARGO_MIN * 60     # 120분(진입지연+60분 보유) + 90

# 요구2 문턱(사전 선언): 대조군 상위 5% 오탐 허용
REQ2_FPR_TARGET = 0.05
REQ2_TOPK = 8
REQ2_AND_ATOMS = 3

# 요구3 문턱 후보는 train 에서만 고른다(전체 그리드 사전 선언)
REQ3_PGRID = (0.30, 0.35, 0.40, 0.45, 0.50, 0.55, 0.60, 0.65, 0.70)

# 요구4 메타 문턱 후보(탐지기 후보군 내 p_bad 분위) — train 에서만 선택
REQ4_QGRID = (0.30, 0.40, 0.50, 0.60, 0.70, 0.80, 0.90)
REQ4_POOL_MULT = 4

# 요구7 국면 문턱(사전 선언, 데이터 보기 전 고정)
REGIME_BTC_UP, REGIME_BTC_DOWN = 0.005, -0.005
REGIME_MKT_UP, REGIME_MKT_DOWN = 0.003, -0.003
REGIME_TV_EXPAND, REGIME_TV_CONTRACT = 1.20, 0.80
REGIME_VOL_SPIKE, REGIME_VOL_CALM = 1.50, 0.90

BASE_FEATURES = ["f_ret_5m", "f_ret_15m", "f_ret_30m", "f_ret_60m", "f_range_5m", "f_range_15m",
                 "f_range_60m", "f_rvol_15m", "f_tv_accel", "f_z_vol_5m", "f_intraday_pos",
                 "f_dist_day_high", "f_dist_day_low", "f_atr14_pct", "f_price_log10",
                 "f_market_med60", "f_log_tv_60m"]
DERIVED_FEATURES = ["d_range60_z", "d_vol_z", "d_wick_buy", "d_div1560", "d_comp_ratio",
                    "d_quiet_abs", "d_dv_z", "d_rel60"]
ASOF_FEATURES = ["a_obs60", "a_tv60_krw", "a_last_age_min", "a_ret5max30", "a_prior_surge30"]
FEATURES = BASE_FEATURES + DERIVED_FEATURES + ASOF_FEATURES          # 30

# 요구3 전용: 결정시점 이전 가격/거래량/변동성/돌파이력/회전급증 경과시간 만
X3_NAMES = ["r_ret1", "r_ret3", "r_ret5", "r_ret15", "r_ret30",
            "r_v5v60", "r_tv5v60", "r_rvol30",
            "r_break_cnt60", "r_max_ret5_30", "r_since_tvspike", "r_since_surge",
            "r_range15", "r_atr14"]

FAMILY = {
    "회전 급증(turnover growth)": ["f_tv_accel", "d_dv_z", "r_tv5v60", "r_v5v60", "r_since_tvspike",
                              "a_tv60_krw", "f_log_tv_60m"],
    "매수·매도 방향 프록시": ["d_wick_buy", "f_intraday_pos"],
    "변동성": ["f_range_5m", "f_range_15m", "f_range_60m", "f_atr14_pct", "d_range60_z", "r_rvol30",
            "r_range15", "r_atr14"],
    "거래 빈도": ["f_z_vol_5m", "f_rvol_15m", "a_obs60"],
    "고점 근접": ["f_dist_day_high"],
    "낮은 반등(낙폭)": ["f_dist_day_low", "d_div1560"],
    "시장 대비 상대강도": ["d_rel60"],
    "과열": ["a_prior_surge30", "a_ret5max30", "r_max_ret5_30", "r_break_cnt60", "r_since_surge",
             "r_since_tvspike"],
    "가격대": ["f_price_log10"],
    "수익률(가족 외 추가)": ["r_ret1", "r_ret3", "r_ret5", "r_ret15", "r_ret30"],
    "기타(보조)": ["d_quiet_abs", "d_comp_ratio", "d_vol_z", "f_market_med60", "a_last_age_min"],
}

LIVE_FILES = [
    "scheduled-actions/📈-업비트-모의투자-분석/check.sh",
    "scheduled-actions/📈-업비트-모의투자-분석/analyze_1m.py",
    "scheduled-actions/📊-업비트-전진검증-채점/check.sh",
    "scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh",
    "scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh",
    "scheduled-actions/🔬-자가발전-패턴-연구/check.sh",
    "scheduled-actions/🔬-up-shadow-수신정렬-연구/check.sh",
    "research/forward_tracker.py",
    "research/forward_tracker_kr_s16.py",
    "research/forward_tracker_kr_vcp.py",
    "research/p46_up_shadow_causality_and_models.py",
    "research/p48_alert_tracker_and_v16.py",
    "research/.p48_shadow/lgbm_v16_frozen.pkl",
    "research/.p48_shadow/lgbm_v16_frozen.json",
    "research/.p45_shadow/model_freeze.pkl",
    "research/.p45_shadow/up_shadow_research.db",
]
EXIT_NAMES = {0: "timeout", 1: "stop", 2: "target", 3: "no_fill", 4: "no_exit_bar", -1: "n/a"}


# ── 공통 유틸 ───────────────────────────────────────────────────────────────
def load(p, default=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def _json_default(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return float(o)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, np.ndarray):
        return o.tolist()
    raise TypeError(type(o))


def save(p, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1, default=_json_default)


def sha256_file(p):
    h = hashlib.sha256()
    try:
        with open(p, "rb") as f:
            for b in iter(lambda: f.read(1 << 20), b""):
                h.update(b)
        return h.hexdigest()
    except Exception:  # noqa: BLE001
        return None


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).isoformat(timespec="seconds")


def now_iso():
    return _dt.datetime.now(KST).isoformat(timespec="seconds")


def _clean(v, nd=4):
    if v is None:
        return None
    if isinstance(v, (int, np.integer)):
        return int(v)
    try:
        f = float(v)
    except Exception:  # noqa: BLE001
        return v
    if not np.isfinite(f):
        return None
    return round(f, nd)


def mean(v, nd=4):
    v = np.asarray(v, dtype=np.float64)
    v = v[np.isfinite(v)]
    return _clean(v.mean(), nd) if len(v) else None


def med(v, nd=4):
    v = np.asarray(v, dtype=np.float64)
    v = v[np.isfinite(v)]
    return _clean(np.median(v), nd) if len(v) else None


def pctl(v, q, nd=4):
    v = np.asarray(v, dtype=np.float64)
    v = v[np.isfinite(v)]
    return _clean(np.percentile(v, q * 100.0), nd) if len(v) else None


def block_ci(vals, groups, n_boot=N_BOOT, seed=SEED):
    vals = np.asarray(vals, dtype=np.float64)
    groups = np.asarray(groups)
    ok = np.isfinite(vals)
    vals, groups = vals[ok], groups[ok]
    if len(vals) < 5:
        return dict(n=int(len(vals)), groups=int(len(np.unique(groups))) if len(groups) else 0,
                    mean=_clean(vals.mean()) if len(vals) else None, ci95=None,
                    note="표본 5건 미만 — CI 계산 불가")
    uniq = np.unique(groups)
    idx = {g: np.where(groups == g)[0] for g in uniq}
    rng = np.random.default_rng(seed)
    m = []
    for _ in range(n_boot):
        pick = rng.choice(uniq, size=len(uniq), replace=True)
        m.append(vals[np.concatenate([idx[g] for g in pick])].mean())
    return dict(n=int(len(vals)), groups=int(len(uniq)), mean=_clean(float(vals.mean())),
                ci95=[_clean(np.percentile(m, 2.5)), _clean(np.percentile(m, 97.5))])


def mdd_pp(nets, order=None):
    """누적 %p 자산곡선(1건=100만원 고정)의 최대낙폭(%p)."""
    v = np.asarray(nets, dtype=np.float64)
    if order is not None:
        v = v[np.argsort(np.asarray(order))]
    v = v[np.isfinite(v)]
    if len(v) == 0:
        return None
    eq = np.cumsum(v)
    peak = np.maximum.accumulate(eq)
    dd = eq - peak
    return dict(mdd_pp=_clean(float(dd.min())), final_pp=_clean(float(eq[-1])), n=int(len(v)))


# ── 경계 스냅샷 ─────────────────────────────────────────────────────────────
def snapshot(kind):
    rows = {}
    for rel in LIVE_FILES:
        p = WS / rel
        rows[rel] = dict(exists=p.exists(), sha256=sha256_file(p),
                         size=p.stat().st_size if p.exists() else None,
                         mtime=p.stat().st_mtime if p.exists() else None)
    return dict(kind=kind, at=now_iso(), files=rows)


def boundary_compare():
    a = load(BOUNDARY_FIRST) or {}
    b = load(BOUNDARY_JSON) or {}
    fa = (a.get("files") or {})
    fb = (b.get("files") or {})
    diff = [k for k in sorted(set(fa) | set(fb)) if (fa.get(k) or {}).get("sha256") != (fb.get(k) or {}).get("sha256")]
    return dict(start=a.get("at"), final=b.get("at"), files=len(fa), changed=diff, unchanged=not diff)


# ── 52차 산출물 로딩(읽기 전용) ─────────────────────────────────────────────
def load_panel():
    z = np.load(P52_PANEL, allow_pickle=True)
    P = dict(X=z["X"].astype(np.float32), y=z["y"].astype(np.int64), label_obs=z["label_obs"].astype(bool),
             as_of=z["as_of"].astype(np.int64), syms=z["syms"].astype(np.int64), ridx=z["ridx"].astype(np.int64),
             rounds=z["rounds"].astype(np.int64), gross=z["gross"].astype(np.float64),
             exit_code=z["exit_code"].astype(np.int64), entry_at=z["entry_at"].astype(np.int64),
             entry_px=z["entry_px"].astype(np.float64), hold_min=z["hold_min"].astype(np.int64),
             no_fill=z["no_fill"].astype(bool), markets=[str(x) for x in z["markets"]],
             spread=z["spread"].astype(np.float64), impact=z["impact"].astype(np.float64),
             net_base=z["net_base"].astype(np.float64), net_meas=z["net_meas"].astype(np.float64),
             net_worst=z["net_worst"].astype(np.float64))
    return P


def load_bars():
    z = np.load(P52_BARS, allow_pickle=True)
    return dict(markets=[str(x) for x in z["markets"]], offsets=z["offsets"].astype(np.int64),
                ts=z["ts"].astype(np.int64), close=z["close"].astype(np.float32),
                high=z["high"].astype(np.float32), low=z["low"].astype(np.float32),
                vol=z["vol"].astype(np.float32))


def sym_slice(B, s):
    a, b = int(B["offsets"][s]), int(B["offsets"][s + 1])
    return dict(ts=B["ts"][a:b], close=B["close"][a:b], high=B["high"][a:b],
                low=B["low"][a:b], vol=B["vol"][a:b])


def load_events():
    d = load(P52_EVENTS) or {}
    ev = d.get("events") or []
    for e in ev:
        e["onset_ts"] = int(e["onset_ts"])
    return ev, d.get("defi") or {}


def rule_score(X):
    kz, kr = FEATURES.index("f_z_vol_5m"), FEATURES.index("f_ret_5m")
    z = np.nan_to_num(X[:, kz], nan=-10.0)
    r = np.nan_to_num(X[:, kr], nan=-10.0)
    return np.minimum(z / RULE_ZVOL, r / RULE_R5)


def select_budget(score, as_of, syms, budget=BUDGET_PER_DAY, cooldown_min=COOLDOWN_MIN):
    days = (as_of + 9 * 3600) // 86400
    picked, last = [], {}
    for d in np.unique(days):
        rr = np.where((days == d) & np.isfinite(score))[0]
        if len(rr) == 0:
            continue
        order = rr[np.argsort(-score[rr], kind="stable")]
        got = 0
        for i in order:
            s_, t_ = int(syms[i]), int(as_of[i])
            if s_ in last and t_ - last[s_] < cooldown_min * 60:
                continue
            last[s_] = t_
            picked.append(int(i))
            got += 1
            if got >= budget:
                break
    return np.array(sorted(picked), dtype=np.int64)


def pick_budget(score, P, budget=BUDGET_PER_DAY, cooldown_min=COOLDOWN_MIN):
    """예산 미달일 때 임의 행으로 채우지 않는다 — 자격 점수(유한)가 있는 행만."""
    s = np.where(np.isfinite(score), score, np.nan)
    idx = select_budget(s, P["as_of"], P["syms"], budget=budget, cooldown_min=cooldown_min)
    return idx[np.isfinite(s[idx])] if len(idx) else idx


def fold_free_split(P):
    as_of = P["as_of"]
    tr = np.where(as_of <= TRAIN_END - DET_TRAIN_MARGIN)[0]
    tr_meta = np.where(as_of <= TRAIN_END - META_TRAIN_MARGIN)[0]
    oos = np.where(as_of >= OOS_LO)[0]
    return tr, tr_meta, oos


def match_events(sel, P, ev_by_sym, horizon_min=HORIZON):
    got = {}
    for i in sel:
        mk = P["markets"][int(P["syms"][i])]
        t_ = int(P["as_of"][i])
        for on in ev_by_sym.get(mk, []):
            if t_ < on <= t_ + horizon_min * 60:
                got.setdefault((mk, on), t_)
    return got


def eval_selection(sel, P, ev_oos_by, n_eval, name=""):
    sel = np.asarray(sel, dtype=np.int64)
    y, as_of, syms = P["y"], P["as_of"], P["syms"]
    cap = match_events(sel, P, ev_oos_by)
    leads = [int((on - cap[(mk, on)]) // 60) for mk, on in cap]
    nets = P["net_base"][sel] if len(sel) else np.array([])
    priced = np.isfinite(nets)
    v = nets[priced]
    days = (as_of[sel] + 9 * 3600) // 86400 if len(sel) else np.array([])
    span = (int(as_of[sel].max()) - int(as_of[sel].min())) / 86400.0 if len(sel) else 0.0
    orphan = 0
    for i in sel:
        mk = P["markets"][int(syms[i])]
        t_ = int(as_of[i])
        if not any(t_ < on <= t_ + HORIZON * 60 for on in ev_oos_by.get(mk, [])):
            orphan += 1
    return dict(arm=name, signals=int(len(sel)), priced=int(priced.sum()), unfilled=int((~priced).sum()),
                per_day=_clean(len(sel) / max(span, 1e-9), 1) if len(sel) else 0.0,
                days=int(len(np.unique(days))) if len(sel) else 0,
                precision=_clean(y[sel].mean()) if len(sel) else None,
                fpr_event=_clean(orphan / len(sel)) if len(sel) else None,
                recall=_clean(len(cap) / n_eval) if n_eval else None,
                events_captured=int(len(cap)), events_evaluable=int(n_eval) if n_eval else None,
                lead_median_min=med(leads), lead_p25_min=pctl(leads, 0.25), lead_p90_min=pctl(leads, 0.90),
                lead_positive=int(sum(1 for x in leads if x > 0)),
                gross_mean_pct=mean(P["gross"][sel][priced]) if len(sel) else None,
                net_mean_pct=mean(v), net_median_pct=med(v),
                net_sum_pct=_clean(np.nansum(v), 2) if len(v) else None,
                win_rate=_clean(float(np.mean(v > 0))) if len(v) else None,
                net_meas_mean_pct=mean(P["net_meas"][sel][priced]) if len(sel) else None,
                net_worst_mean_pct=mean(P["net_worst"][sel][priced]) if len(sel) else None,
                cost_mean_pct=mean(P["gross"][sel][priced] - v) if len(v) else None,
                ci=block_ci(v, syms[sel][priced]) if len(v) else None,
                mdd=None if not len(v) else mdd_pp(nets, as_of[sel]),
                exit_mix=dict(collections.Counter([EXIT_NAMES[int(c)] for c in P["exit_code"][sel][priced].tolist()]))
                if len(v) else {})


# ── 요구3 전용 인과 특징(결정시점 이전 봉만) ────────────────────────────────
def _roll_sum(cs, k, w):
    lo = np.maximum(0, k - w + 1)
    return cs[k + 1] - cs[lo]


def build_x3(P, B):
    """행 단위(종목, 결정시점) 인과 특징. 결정시점 r 의 마지막 마감봉까지만 쓴다.

    가격·거래량 창은 **시각 창**(r-60초 기준 마지막 마감봉)으로 자른다 — 봉 개수 세기가 아니라
    실제 경과 분(minute) 기준이어야 요구3의 '1/3/5/15/30분 수익률'이 된다.
    """
    R = len(P["as_of"])
    X3 = np.full((R, len(X3_NAMES)), np.nan, dtype=np.float32)
    S = len(P["markets"])
    starts = np.searchsorted(P["syms"], np.arange(S))
    ends = np.searchsorted(P["syms"], np.arange(S), side="right")
    fi = {f: i for i, f in enumerate(FEATURES)}
    X = P["X"]
    for s in range(S):
        a0, a1 = int(starts[s]), int(ends[s])
        if a1 <= a0:
            continue
        sl = sym_slice(B, s)
        ts = sl["ts"].astype(np.int64)
        n = len(ts)
        if n < 10:
            continue
        c = sl["close"].astype(np.float64)
        h = sl["high"].astype(np.float64)
        l = sl["low"].astype(np.float64)
        v = sl["vol"].astype(np.float64)
        val = c * v
        cs_v = np.concatenate([[0.0], np.cumsum(v)])
        cs_val = np.concatenate([[0.0], np.cumsum(val)])
        a = P["as_of"][a0:a1]
        j = np.searchsorted(ts, a - 60, side="right") - 1     # 마감(ts+60 <= a) 마지막 봉
        ok = j >= 0
        jc = np.clip(j, 0, n - 1)

        def price_at(w_min):
            p = np.searchsorted(ts, a - int(w_min * 60), side="right") - 1
            okk = ok & (p >= 0)
            return np.where(okk, c[jc] / np.where(okk, c[np.clip(p, 0, n - 1)], 1.0) - 1.0, np.nan)

        X3[a0:a1, 0] = price_at(1)
        X3[a0:a1, 1] = price_at(3)
        X3[a0:a1, 2] = price_at(5)
        X3[a0:a1, 3] = price_at(15)
        X3[a0:a1, 4] = price_at(30)
        lo5 = np.searchsorted(ts, a - 300, side="left")
        lo60 = np.searchsorted(ts, a - 3600, side="left")
        v5 = cs_v[jc + 1] - cs_v[lo5]
        v60 = cs_v[jc + 1] - cs_v[lo60]
        tv5 = cs_val[jc + 1] - cs_val[lo5]
        tv60 = cs_val[jc + 1] - cs_val[lo60]
        X3[a0:a1, 5] = np.where(ok & (v60 > 0), v5 / (v60 / 12.0), np.nan)
        X3[a0:a1, 6] = np.where(ok & (tv60 > 0), tv5 / (tv60 / 12.0), np.nan)
        # 봉 단위 1분수익률의 30분 창 표준편차
        r1 = np.full(n, np.nan)
        r1[1:] = c[1:] / np.where(c[:-1] > 0, c[:-1], np.nan) - 1.0
        x = np.where(np.isfinite(r1), r1, 0.0)
        csx = np.concatenate([[0.0], np.cumsum(x)])
        csx2 = np.concatenate([[0.0], np.cumsum(x * x)])
        csc = np.concatenate([[0.0], np.cumsum(np.isfinite(r1).astype(np.float64))])
        lo30 = np.searchsorted(ts, a - 1800, side="left")
        cnt30 = csc[jc + 1] - csc[lo30]
        m30 = np.where(cnt30 > 1, (csx[jc + 1] - csx[lo30]) / np.maximum(cnt30, 1), np.nan)
        v30 = np.where(cnt30 > 1, (csx2[jc + 1] - csx2[lo30]) / np.maximum(cnt30, 1) - m30 ** 2, np.nan)
        X3[a0:a1, 7] = np.sqrt(np.maximum(v30, 0.0))
        # 돌파 이력(5분 +5% 봉) 개수·경과시간
        r5b = np.full(n, np.nan)
        r5b[5:] = np.where(c[:-5] > 0, c[5:] / c[:-5] - 1.0, np.nan)
        flag = np.nan_to_num(r5b, nan=-1.0) >= SURGE
        csf = np.concatenate([[0.0], np.cumsum(flag.astype(np.float64))])
        X3[a0:a1, 8] = csf[jc + 1] - csf[lo60]
        idx_arr = np.arange(n, dtype=np.float64)
        last_flag = np.maximum.accumulate(np.where(flag, idx_arr, -1.0))
        # 회전 급증: 그 봉 거래대금 > 직전 60분 평균의 5배
        kk2 = np.arange(n)
        lo60b = np.maximum(0, kk2 - 59)
        tv_m60 = (cs_val[kk2 + 1] - cs_val[lo60b]) / np.maximum(1, kk2 + 1 - lo60b)
        spike = val > 5.0 * tv_m60
        last_spike = np.maximum.accumulate(np.where(spike, idx_arr, -1.0))
        since_spike = np.where(last_spike[jc] >= 0, jc - last_spike[jc], 240.0)
        since_brk = np.where(last_flag[jc] >= 0, jc - last_flag[jc], 240.0)
        X3[a0:a1, 10] = np.minimum(since_spike, 240.0)
        X3[a0:a1, 11] = np.minimum(since_brk, 240.0)
    # 패널(52차)의 인과 특징 중 같은 가족인 것을 그대로 가져온다(중복 재계산 차이 방지)
    X3[:, 9] = X[:, fi["a_ret5max30"]]        # 30분 내 최대 5분 수익률(돌파 이력)
    X3[:, 12] = X[:, fi["f_range_15m"]]       # 15분 범위(변동성)
    X3[:, 13] = X[:, fi["f_atr14_pct"]]       # ATR%(변동성)
    return X3


# ── prep ───────────────────────────────────────────────────────────────────
def stage_prep(force=False):
    if PREP_NPZ.exists() and not force:
        z = np.load(PREP_NPZ, allow_pickle=True)
        P = load_panel()
        P["X3"] = z["X3"].astype(np.float32)
        return P
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    P = load_panel()
    B = load_bars()
    X3 = build_x3(P, B)
    np.savez(PREP_NPZ, X3=X3, names=np.array(X3_NAMES))
    tr, trm, oos = fold_free_split(P)
    ev, defi = load_events()
    ev_tr = [e for e in ev if e["onset_ts"] <= TRAIN_END]
    ev_oos = [e for e in ev if OOS_LO < e["onset_ts"] <= int(P["as_of"].max())]
    meta = dict(generated_at=now_iso(), model_version=MODEL_VERSION, protocol_version=PROTOCOL_VERSION,
                unfilled=int((~np.isfinite(P["net_base"])).sum()), no_fill_rows=int(P["no_fill"].sum()),
                source=dict(panel=str(P52_PANEL.relative_to(RES)), bars=str(P52_BARS.relative_to(RES)),
                            events=str(P52_EVENTS.relative_to(RES)), loss=str(P52_LOSS.relative_to(RES)),
                            protocol=str(P52_PROTO.relative_to(RES)),
                            panel_sha256=sha256_file(P52_PANEL), events_sha256=sha256_file(P52_EVENTS)),
                span=[iso(int(P["as_of"].min())), iso(int(P["as_of"].max()))],
                rounds=int(len(P["rounds"])), markets=len(P["markets"]), rows=int(len(P["y"])),
                positives=int(P["y"].sum()), label_observed=int(P["label_obs"].sum()),
                train=dict(window=[iso(int(P["as_of"][tr].min())), iso(int(P["as_of"][tr].max()))],
                           rows=int(len(tr)), events=len(ev_tr),
                           guard="as_of + 60분(라벨) + 60 purge + 30 embargo <= train_end"),
                oos=dict(window=[iso(int(P["as_of"][oos].min())), iso(int(P["as_of"][oos].max()))],
                         rows=int(len(oos)), days=_clean((int(P["as_of"][oos].max()) - int(P["as_of"][oos].min())) / 86400.0, 2),
                         events=len(ev_oos)),
                meta_train=dict(rows=int(len(trm)), window_end=iso(int(P["as_of"][trm].max())),
                                guard="as_of + 120분(진입지연+보유) + 90 <= train_end"),
                event_def=defi, x3_names=X3_NAMES,
                x3_coverage={n: _clean(float(np.mean(np.isfinite(X3[:, i]))), 4) for i, n in enumerate(X3_NAMES)},
                runtime_s=_clean(time.time() - t0, 1))
    save(PREP_JSON, meta)
    P["X3"] = X3
    print(json.dumps({k: v for k, v in meta.items() if k not in ("x3_names", "event_def")},
                     ensure_ascii=False, indent=1)[:2000])
    return P


# ── 요구2: 전조 60/30/15/5분 공통 패턴 ──────────────────────────────────────
def _dand_auc(xe, xc):
    """Cohen's d(대조군 표준화)와 순위 AUC. 결측은 대조군 중앙값으로 대치."""
    xe = np.asarray(xe, dtype=np.float64)
    xc = np.asarray(xc, dtype=np.float64)
    if len(xc) < 20 or len(xe) < 3:
        return None, None
    m = np.nanmedian(xc)
    m = m if np.isfinite(m) else 0.0
    xe = np.where(np.isfinite(xe), xe, m)
    xc = np.where(np.isfinite(xc), xc, m)
    q1, q99 = np.percentile(xc, [1, 99])
    if q99 > q1:
        xe = np.clip(xe, q1, q99)
        xc = np.clip(xc, q1, q99)
    sd = xc.std(ddof=1)
    d = (xe.mean() - xc.mean()) / sd if sd > 1e-12 else 0.0
    from scipy.stats import rankdata
    allv = np.concatenate([xe, xc])
    ranks = rankdata(allv, method="average")          # 동값(tie) 평균 순위 — 이산·제로 다수 특징에서 필수
    r_e = ranks[:len(xe)].sum()
    auc = (r_e - len(xe) * (len(xe) + 1) / 2.0) / (len(xe) * len(xc))
    return float(d), float(auc)


def _event_ref_rows(P, ev, h_min):
    """사건 T, 지평 h: as_of <= T - h*60 인 마지막 격자행(그 종목)."""
    S = len(P["markets"])
    idx = {m: i for i, m in enumerate(P["markets"])}
    starts = np.searchsorted(P["syms"], np.arange(S))
    ends = np.searchsorted(P["syms"], np.arange(S), side="right")
    out = []
    for e in ev:
        s = idx.get(e["symbol"])
        if s is None:
            continue
        a0, a1 = int(starts[s]), int(ends[s])
        if a1 <= a0:
            continue
        aof = P["as_of"][a0:a1]
        lim = e["onset_ts"] - int(h_min * 60)
        k = int(np.searchsorted(aof, lim, side="right")) - 1
        if k < 0:
            continue
        out.append(dict(row=a0 + k, event=e, lead_min=(e["onset_ts"] - int(aof[k])) / 60.0, sym=e["symbol"]))
    return out


def stage_req2(P=None):
    t0 = time.time()
    P = P or stage_prep()
    ev, defi = load_events()
    X = P["X"]
    X3 = P["X3"]
    F = FEATURES + X3_NAMES
    XL = np.concatenate([X, X3], axis=1)
    tr, trm, oos = fold_free_split(P)
    tr_set = np.zeros(len(P["y"]), bool); tr_set[tr] = True
    oos_set = np.zeros(len(P["y"]), bool); oos_set[oos] = True

    # 전역 '다음 60분 사건 유무'(대조군 정의 — 결정시점 이전 정보만으로 계산)
    S = len(P["markets"])
    onset_by_sym = collections.defaultdict(list)
    for e in ev:
        onset_by_sym[e["symbol"]].append(e["onset_ts"])
    for k in onset_by_sym:
        onset_by_sym[k] = np.array(sorted(onset_by_sym[k]), dtype=np.int64)
    has_next60 = np.zeros(len(P["y"]), bool)
    has_prev60 = np.zeros(len(P["y"]), bool)
    starts = np.searchsorted(P["syms"], np.arange(S))
    ends = np.searchsorted(P["syms"], np.arange(S), side="right")
    for s in range(S):
        a0, a1 = int(starts[s]), int(ends[s])
        if a1 <= a0:
            continue
        ons = onset_by_sym.get(P["markets"][s])
        if ons is None or len(ons) == 0:
            continue
        a = P["as_of"][a0:a1]
        nxt = np.searchsorted(ons, a, side="right")
        nx = np.where(nxt < len(ons), ons[np.clip(nxt, 0, len(ons) - 1)], 10 ** 12)
        pv = np.searchsorted(ons, a, side="left") - 1
        pvv = np.where(pv >= 0, ons[np.clip(pv, 0, len(ons) - 1)], -10 ** 12)
        has_next60[a0:a1] = (nx <= a + HORIZON * 60)
        has_prev60[a0:a1] = (pvv >= a - HORIZON * 60)

    # 회차별 행 그룹
    order = np.argsort(P["ridx"], kind="stable")
    uniq_rounds, gstarts, gcounts = np.unique(P["ridx"][order], return_index=True, return_counts=True)
    round_to_g = {int(r): g for g, r in enumerate(uniq_rounds)}

    horizons = (60, 30, 15, 5)
    per_h = {}
    ref_rows_all = {}
    for h in horizons:
        refs = [r for r in _event_ref_rows(P, ev, h)
                if tr_set[r["row"]] or oos_set[r["row"]]]
        ref_rows = np.array(sorted({r["row"] for r in refs}), dtype=np.int64)
        ref_rows_all[h] = refs
        ev_ids = {r["row"]: r["event"].get("id") for r in refs}
        # 대조군: 같은 회차·다음 60분 사건 없음·참조행 아님
        ctrl = []
        for r in refs:
            g = round_to_g.get(int(P["ridx"][r["row"]]))
            if g is None:
                continue
            ctrl.append(order[gstarts[g]:gstarts[g] + gcounts[g]])
        ctrl = np.unique(np.concatenate(ctrl)) if ctrl else np.array([], dtype=np.int64)
        ctrl = ctrl[~has_next60[ctrl]]
        ctrl = np.setdiff1d(ctrl, ref_rows)
        # train/OOS 분리
        e_tr = np.array([r["row"] for r in refs if tr_set[r["row"]]], dtype=np.int64)
        e_oos = np.array([r["row"] for r in refs if oos_set[r["row"]]], dtype=np.int64)
        c_tr = ctrl[tr_set[ctrl]]
        c_oos = ctrl[oos_set[ctrl]]
        # 특징별 효과크기
        feat_rows = []
        for j, name in enumerate(F):
            d_tr, a_tr = _dand_auc(XL[e_tr, j], XL[c_tr, j])
            d_oos, a_oos = _dand_auc(XL[e_oos, j], XL[c_oos, j])
            fam = next((k for k, v in FAMILY.items() if name in v), "기타")
            feat_rows.append(dict(feature=name, family=fam, d_train=_clean(d_tr, 3), auc_train=_clean(a_tr, 3),
                                  d_oos=_clean(d_oos, 3), auc_oos=_clean(a_oos, 3),
                                  sign_agree=(None if (d_tr is None or d_oos is None) else bool(np.sign(d_tr) == np.sign(d_oos))),
                                  med_event_train=_clean(np.nanmedian(XL[e_tr, j])) if len(e_tr) else None,
                                  med_ctrl_train=_clean(np.nanmedian(XL[c_tr, j])) if len(c_tr) else None))
        feat_rows.sort(key=lambda r: -abs(r["d_train"] or 0.0))
        # 동일 값 특징 표시(예: f_atr14_pct = r_atr14) — 표에서 반복해서 보여주지 않는다
        ref_mat0 = np.vstack([XL[e_tr], XL[c_tr[:min(len(c_tr), 3000)]]]) if len(e_tr) else XL[c_tr[:3000]]
        kept_j = []
        for r in feat_rows:
            j = F.index(r["feature"])
            v = ref_mat0[:, j]
            r["dup_of"] = None
            for j0 in kept_j:
                u = ref_mat0[:, j0]
                okc = np.isfinite(v) & np.isfinite(u)
                if okc.sum() > 100 and abs(np.corrcoef(v[okc], u[okc])[0, 1]) >= 0.995:
                    r["dup_of"] = F[j0]
                    break
            if r["dup_of"] is None:
                kept_j.append(j)
        # 복합 점수(상위 k |d| train 선택 → 대조군 표준화 부호 z 평균) — train 문턱에서 FPR 목표
        # 같은 값을 가진 특징(예: f_atr14_pct=r_atr14, a_ret5max30=r_max_ret5_30)은 하나로 센다
        sel, sel_cols = [], []
        ref_mat = np.vstack([XL[e_tr], XL[c_tr[:min(len(c_tr), 3000)]]]) if len(e_tr) else XL[c_tr[:3000]]
        for r in feat_rows:
            if r["d_train"] is None or len(sel) >= REQ2_TOPK:
                continue
            j = F.index(r["feature"])
            v = ref_mat[:, j]
            dup = False
            for j0 in sel_cols:
                u = ref_mat[:, j0]
                okc = np.isfinite(v) & np.isfinite(u)
                if okc.sum() > 100 and abs(np.corrcoef(v[okc], u[okc])[0, 1]) >= 0.995:
                    dup = True
                    break
            if not dup:
                sel.append(r["feature"])
                sel_cols.append(j)
        cols = sel_cols
        z_params = []
        for j in cols:
            mu = np.nanmedian(XL[c_tr, j]); mu = mu if np.isfinite(mu) else 0.0
            sd = np.nanstd(XL[c_tr, j]); sd = sd if sd > 1e-12 else 1.0
            ev_med = np.nanmedian(XL[e_tr, j]) if len(e_tr) else mu
            z_params.append(dict(j=int(j), mu=float(mu), sd=float(sd),
                                 sgn=1.0 if (np.isfinite(ev_med) and ev_med >= mu) else -1.0))

        def comp(rows):
            if len(rows) == 0 or not cols:
                return np.array([])
            Z = np.zeros((len(rows), len(cols)))
            for t, pr in enumerate(z_params):
                v = np.where(np.isfinite(XL[rows, pr["j"]]), XL[rows, pr["j"]], pr["mu"])
                Z[:, t] = np.clip(pr["sgn"] * (v - pr["mu"]) / pr["sd"], -4, 4)
            return Z.mean(axis=1)

        s_c_tr = comp(c_tr)
        th = float(np.percentile(s_c_tr, 100 * (1 - REQ2_FPR_TARGET))) if len(s_c_tr) else np.inf
        s_e_tr, s_e_oos = comp(e_tr), comp(e_oos)
        s_c_oos = comp(c_oos)
        cap_tr = float(np.mean(s_e_tr >= th)) if len(s_e_tr) else None
        cap_oos = float(np.mean(s_e_oos >= th)) if len(s_e_oos) else None
        fpr_oos = float(np.mean(s_c_oos >= th)) if len(s_c_oos) else None
        # 오탐 수준별 포착률(알림 부피의 진짜 비용을 숨기지 않는다)
        fpr_grid = []
        n_rounds_oos = len({int(P["ridx"][i]) for i in np.concatenate([e_oos, c_oos]) if True}) if len(c_oos) else 0
        for ftgt in (0.05, 0.01, 0.002, 0.0005):
            thf = float(np.percentile(s_c_tr, 100 * (1 - ftgt))) if len(s_c_tr) else np.inf
            fl = int(np.sum(s_c_oos >= thf)) if len(s_c_oos) else 0
            fpr_grid.append(dict(fpr_target=ftgt, threshold=_clean(thf, 4),
                                 capture_oos=_clean(float(np.mean(s_e_oos >= thf))) if len(s_e_oos) else None,
                                 fpr_oos=_clean(float(np.mean(s_c_oos >= thf))) if len(s_c_oos) else None,
                                 flags_oos=fl,
                                 flags_per_round=(
                                     _clean(fl / max(1, len({int(P["ridx"][i]) for i in c_oos})), 2)
                                     if len(c_oos) else None),
                                 flags_per_day=(
                                     _clean(fl / max(1e-9, (int(P["as_of"][c_oos].max()) - int(P["as_of"][c_oos].min()))
                                                  / 86400.0), 0) if len(c_oos) else None)))
        # 해석 가능한 AND 규칙: 1특징 문턱을 train 에서 J(포착−오탐) 최대화로 고르고 상위 3개 결합
        def best_atom(j, sign):
            x_e = XL[e_tr, j]; x_c = XL[c_tr, j]
            if len(x_e) < 5 or len(x_c) < 50:
                return None
            pool_v = np.concatenate([x_e[np.isfinite(x_e)], x_c[np.isfinite(x_c)]])
            if len(pool_v) < 50:
                return None
            cands = np.unique(np.quantile(pool_v, np.linspace(0.02, 0.98, 49)))
            best = None
            for c_ in cands:
                if sign >= 0:
                    ce = float(np.mean(np.nan_to_num(x_e - c_, nan=-1) >= 0))
                    cc = float(np.mean(np.nan_to_num(x_c - c_, nan=-1) >= 0))
                    op = ">="
                else:
                    ce = float(np.mean(np.nan_to_num(c_ - x_e, nan=-1) >= 0))
                    cc = float(np.mean(np.nan_to_num(c_ - x_c, nan=-1) >= 0))
                    op = "<="
                jv = ce - cc
                if best is None or jv > best["j_train"]:
                    best = dict(j=int(j), feature=F[j], op=op, thr=_clean(float(c_)), j_train=_clean(jv),
                                capture_train=_clean(ce), fpr_train=_clean(cc))
            return best
        cand_atoms = []
        used = set()
        for r in feat_rows:
            if r.get("d_train") is None or len(cand_atoms) >= REQ2_AND_ATOMS + 3:
                continue
            if r["feature"] not in sel or r["feature"] in used:
                continue
            bt = best_atom(F.index(r["feature"]), 1.0 if (r["d_train"] or 0) >= 0 else -1.0)
            if bt:
                cand_atoms.append(bt)
                used.add(r["feature"])
        cand_atoms.sort(key=lambda a: -(a["j_train"] or 0))
        atoms = cand_atoms[:REQ2_AND_ATOMS]

        def and_mask(rows):
            if len(rows) == 0 or not atoms:
                return np.zeros(len(rows), bool)
            m = np.ones(len(rows), bool)
            for at in atoms:
                j = at["j"]
                v = XL[rows, j]
                mm = (v >= at["thr"]) if at["op"] == ">=" else (v <= at["thr"])
                m &= np.nan_to_num(mm, nan=False).astype(bool)
            return m
        and_cap_tr = float(np.mean(and_mask(e_tr))) if len(e_tr) and atoms else None
        and_cap_oos = float(np.mean(and_mask(e_oos))) if len(e_oos) and atoms else None
        and_fpr_oos = float(np.mean(and_mask(c_oos))) if len(c_oos) and atoms else None
        # 실제 매수 가능 시각: 참조행의 진입시각 vs 점화시각
        buy = []
        for r in refs:
            i = r["row"]
            if not oos_set[i]:
                continue
            ea = int(P["entry_at"][i])
            if ea <= 0 or bool(P["no_fill"][i]):
                buy.append(dict(sym=r["sym"], onset=r["event"]["onset_ts"], fillable=False))
                continue
            buy.append(dict(sym=r["sym"], onset=r["event"]["onset_ts"], fillable=True,
                            buy_ts=ea, remain_min=(r["event"]["onset_ts"] - ea) / 60.0,
                            px=r["event"].get("px"), entry_px=_clean(P["entry_px"][i]),
                            entry_below_signal_px=(None if not np.isfinite(P["entry_px"][i]) or not r["event"].get("px")
                                                   else bool(P["entry_px"][i] <= r["event"]["px"]))))
        rem = [b["remain_min"] for b in buy if b.get("fillable")]
        per_h[h] = dict(h=h, n_events_train=int(len(e_tr)), n_events_oos=int(len(e_oos)),
                        n_ctrl_train=int(len(c_tr)), n_ctrl_oos=int(len(c_oos)),
                        lead_actual_median_min=_clean(np.median([r["lead_min"] for r in refs if oos_set[r["row"]]]), 1)
                        if refs else None,
                        features=feat_rows,
                        top_features=sel,
                        composite=dict(topk=REQ2_TOPK, fpr_target=REQ2_FPR_TARGET, threshold=_clean(th, 4),
                                       z_params=[dict(feature=F[pr["j"]], mu=_clean(pr["mu"]), sd=_clean(pr["sd"]),
                                                      sgn=pr["sgn"]) for pr in z_params],
                                       fpr_grid=fpr_grid,
                                       capture_train=_clean(cap_tr), capture_oos=_clean(cap_oos), fpr_oos=_clean(fpr_oos),
                                       atoms=atoms, and_capture_train=_clean(and_cap_tr), and_capture_oos=_clean(and_cap_oos),
                                       and_fpr_oos=_clean(and_fpr_oos),
                                       note="복합 z 문턱은 train 대조군 상위 5%%로 고정. OOS 에서 문턱 재조정 없음."),
                        buyable=dict(n=len(buy), fillable=int(sum(1 for b in buy if b.get("fillable"))),
                                     unfillable=int(sum(1 for b in buy if not b.get("fillable"))),
                                     remain_median_min=_clean(np.median(rem), 1) if rem else None,
                                     remain_p10_min=_clean(np.percentile(rem, 10), 1) if rem else None,
                                     share_buyable_before_ignition=_clean(np.mean([x > 0 for x in rem])) if rem else None,
                                     share_entry_le_signal_px=_clean(np.mean([b["entry_below_signal_px"] for b in buy
                                                                              if b.get("entry_below_signal_px") is not None]))
                                     if buy else None,
                                     examples=[dict(symbol=b["sym"], ignition_at=iso(b["onset"]),
                                                    buy_at=iso(b["buy_ts"]), remain_min=_clean(b["remain_min"], 1),
                                                    entry_px=b.get("entry_px"))
                                               for b in [x for x in buy if x.get("fillable")][:5]]))
        ref_rows_all[h] = refs

    # 기준선(현 라이브 규칙) 커버리지 — 사건별 '전조 포착' 여부
    rs = rule_score(X)
    rule_nat = np.where(oos_set & (rs >= 1.0), rs, np.nan)
    rule_b = pick_budget(rule_nat, P)
    ev_oos = [e for e in ev if OOS_LO < e["onset_ts"] <= int(P["as_of"].max())]
    ev_by = collections.defaultdict(list)
    for e in ev_oos:
        ev_by[e["symbol"]].append(e["onset_ts"])
    nat_cap = match_events(np.where(np.isfinite(rule_nat))[0], P, ev_by)
    bud_cap = match_events(rule_b, P, ev_by)

    # 지평별 고유 포착률
    uniq = {}
    for h in horizons:
        refs = [r for r in ref_rows_all[h] if OOS_LO <= int(P["as_of"][r["row"]])]
        rows = np.array([r["row"] for r in refs], dtype=np.int64) if refs else np.array([], dtype=np.int64)
        if len(rows) == 0:
            uniq[h] = None
            continue
        zp = per_h[h]["composite"]["z_params"]
        Z = np.zeros((len(rows), len(zp)))
        for t, pr in enumerate(zp):
            j = pr["j"] if "j" in pr else F.index(pr["feature"])
            v = np.where(np.isfinite(XL[rows, j]), XL[rows, j], pr["mu"])
            Z[:, t] = np.clip(pr["sgn"] * (v - pr["mu"]) / pr["sd"], -4, 4)
        sc = Z.mean(axis=1)
        flag = sc >= per_h[h]["composite"]["threshold"]
        caught = [r for r, f in zip(refs, flag) if f]
        keys = [(r["sym"], r["event"]["onset_ts"]) for r in caught]
        not_nat = [k for k in keys if k not in nat_cap]
        not_bud = [k for k in keys if k not in bud_cap]
        uniq[h] = dict(flagged=int(len(caught)), of=int(len(refs)), capture=_clean(len(caught) / max(1, len(refs))),
                       unique_vs_rule_natural=int(len(not_nat)), unique_vs_rule_natural_rate=_clean(len(not_nat) / max(1, len(refs))),
                       unique_vs_rule_budget15=int(len(not_bud)), unique_vs_rule_budget15_rate=_clean(len(not_bud) / max(1, len(refs))),
                       baseline_natural_coverage=_clean(len([k for k in keys if k in nat_cap]) / max(1, len(keys))) if keys else None)
    baseline = dict(rule_natural_alerts=int(np.isfinite(rule_nat).sum()),
                    rule_natural_events=int(len(nat_cap)), rule_budget15_alerts=int(len(rule_b)),
                    rule_budget15_events=int(len(bud_cap)),
                    events_evaluable=int(len(ev_oos)),
                    rule_budget15=eval_selection(rule_b, P, ev_by, len(ev_oos), "rule_budget15"))
    out = dict(generated_at=now_iso(), window=[iso(int(P["as_of"][oos].min())), iso(int(P["as_of"][oos].max()))],
               oos_days=per_h[60] and _clean((int(P["as_of"][oos].max()) - int(P["as_of"][oos].min())) / 86400.0, 2),
               n_symbols=len(P["markets"]), rows=int(len(P["y"])), events_total=len(ev),
               events_train=int(len([e for e in ev if e["onset_ts"] <= TRAIN_END])),
               events_oos=int(len(ev_oos)),
               split=dict(train_end=iso(TRAIN_END), oos_lo=iso(OOS_LO),
                          guard="요구2 참조행은 as_of <= T-h*60 만. 대조군은 같은 회차·다음 60분 사건 없음."),
               per_horizon=per_h, unique_capture=uniq, baseline=baseline,
               fpr_definition="대조군(같은 회차·비급등 동료) 중 규칙이 참이 된 비율",
               runtime_s=_clean(time.time() - t0, 1))
    save(REQ2_JSON, out)
    save(OUT / "r1_req2_refrows.json",
         {str(h): [dict(row=int(r["row"]), sym=r["sym"], onset=int(r["event"]["onset_ts"]),
                        as_of=int(P["as_of"][r["row"]]), lead=r["lead_min"]) for r in ref_rows_all[h]] for h in horizons})
    print(json.dumps({str(h): dict(n_ev=per_h[h]["n_events_oos"], n_ctrl=per_h[h]["n_ctrl_oos"],
                                   cap=per_h[h]["composite"]["capture_oos"], fpr=per_h[h]["composite"]["fpr_oos"],
                                   and_cap=per_h[h]["composite"]["and_capture_oos"],
                                   and_fpr=per_h[h]["composite"]["and_fpr_oos"],
                                   top=per_h[h]["top_features"][:5],
                                   buy=per_h[h]["buyable"]["remain_median_min"],
                                   uniq=uniq[h]) for h in horizons}, ensure_ascii=False, indent=1))
    return out


# ── 요구3: 전조 vs 추격(-1.82% 코호트) 필터 ────────────────────────────────
def stage_req3(P=None):
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler
    t0 = time.time()
    P = P or stage_prep()
    X3 = P["X3"]
    tr, trm, oos = fold_free_split(P)
    tr_set = np.zeros(len(P["y"]), bool); tr_set[tr] = True
    oos_set = np.zeros(len(P["y"]), bool); oos_set[oos] = True
    ev, _ = load_events()
    # 사건 근접(15분 내) 여부 — 학습 표적 A 정의용(라벨 아님, 사건 시각만 사용)
    near15 = np.zeros(len(P["y"]), bool)
    onset_by_sym = collections.defaultdict(list)
    for e in ev:
        onset_by_sym[e["symbol"]].append(e["onset_ts"])
    for k in onset_by_sym:
        onset_by_sym[k] = np.array(sorted(onset_by_sym[k]), dtype=np.int64)
    S = len(P["markets"])
    starts = np.searchsorted(P["syms"], np.arange(S))
    ends = np.searchsorted(P["syms"], np.arange(S), side="right")
    for s in range(S):
        a0, a1 = int(starts[s]), int(ends[s])
        ons = onset_by_sym.get(P["markets"][s])
        if a1 <= a0 or ons is None or len(ons) == 0:
            continue
        a = P["as_of"][a0:a1]
        nxt = np.searchsorted(ons, a, side="right")
        nx = np.where(nxt < len(ons), ons[np.clip(nxt, 0, len(ons) - 1)], 10 ** 12)
        near15[a0:a1] = nx <= a + 15 * 60
    # 52차 손실범주 정의 그대로(추격 상태)
    fi = {f: i for i, f in enumerate(FEATURES)}
    ret15 = P["X"][:, fi["f_ret_15m"]]
    pos = P["X"][:, fi["f_intraday_pos"]]
    prior = P["X"][:, fi["a_prior_surge30"]] >= 0.5
    chasing_state = prior | ((np.nan_to_num(ret15, nan=-9) >= 0.04) & (np.nan_to_num(pos, nan=0) >= 0.85))
    A = near15 & ~prior & tr_set          # 진짜 전조 근접(직전 급등 없음)
    B = chasing_state & tr_set            # 추격 상태
    feats = list(range(len(X3_NAMES)))
    med = np.nanmedian(X3[A], axis=0)
    med = np.where(np.isfinite(med), med, 0.0)
    Atr = np.where(np.isfinite(X3[A]), X3[A], med)
    Btr = np.where(np.isfinite(X3[B]), X3[B], med)
    sc = StandardScaler().fit(np.vstack([Atr, Btr]))
    lr = LogisticRegression(max_iter=3000, C=1.0, n_jobs=1).fit(
        sc.transform(np.vstack([Atr, Btr])), np.concatenate([np.ones(len(Atr)), np.zeros(len(Btr))]))
    coef = dict(zip(X3_NAMES, [float(x) for x in lr.coef_[0]]))
    k_sep = [k for k, _ in sorted(coef.items(), key=lambda kv: -abs(kv[1]))]

    def p_pre(rows):
        Z = np.where(np.isfinite(X3[rows]), X3[rows], med)
        return lr.predict_proba(sc.transform(Z))[:, 1]

    # ── 52차 알림 풀(497건) 재사용: '현재' 알림 그대로 — 손실원인 배정 포함
    loss = load(P52_LOSS) or {}
    assign = loss.get("assignments") or []
    key = {(m, int(a)): c for m, a, c in assign}
    mk_i = {m: i for i, m in enumerate(P["markets"])}
    row_of = {}
    for i in range(len(P["y"])):
        row_of[(int(P["syms"][i]), int(P["as_of"][i]))] = i
    pool = []
    for (m, a), c in key.items():
        s = mk_i.get(m)
        i = row_of.get((s, a)) if s is not None else None
        if i is not None:
            pool.append(i)
    pool = np.array(sorted(set(pool)), dtype=np.int64)
    pool_cause = {i: key.get((P["markets"][int(P["syms"][i])], int(P["as_of"][i])), "other") for i in pool}

    # ── 필터 문턱은 train 알림에서만 고른다. train 알림 풀 = train 구간 규칙 알림(15/일)
    rs = rule_score(P["X"])
    rule_tr = np.where(tr_set & (rs >= 1.0), rs, np.nan)
    pool_tr = pick_budget(rule_tr, P)
    p_tr = p_pre(pool_tr)
    grid = []
    for th in REQ3_PGRID:
        keep = pool_tr[p_tr >= th]
        nv = P["net_base"][keep]; nv = nv[np.isfinite(nv)]
        removed = pool_tr[p_tr < th]
        rv = P["net_base"][removed]; rv = rv[np.isfinite(rv)]
        feasible = len(keep) >= max(10, int(0.30 * len(pool_tr)))
        grid.append(dict(feasible=bool(feasible), th=th, kept=int(len(keep)), removed=int(len(removed)),
                         kept_net_mean_pct=mean(nv), kept_net_sum_pct=_clean(np.nansum(nv), 2) if len(nv) else None,
                         removed_net_mean_pct=mean(rv),
                         kept_surge_rate=_clean(P["y"][keep].mean()) if len(keep) else None,
                         removed_chasing=int(sum(1 for i in removed if chasing_state[i]))))
    feas = [g for g in grid if g["feasible"]] or grid
    best = max(feas, key=lambda g: ((g["kept_net_sum_pct"] if g["kept_net_sum_pct"] is not None else -1e9)))
    # 문턱은 'train 안내 순손익'이 아니라 train A vs B 분리(J) 최대로 고정한다 —
    # 알림 36건 순손익에 맞추는 과적합을 피하려는 사전 선택. 순손익 그리드는 진단으로만 남긴다.
    p_A = p_pre(np.where(A)[0])
    p_B = p_pre(np.where(B)[0])
    sep = [(th_, float(np.mean(p_A >= th_)) - float(np.mean(p_B >= th_))) for th_ in REQ3_PGRID]
    th = max(sep, key=lambda x: x[1])[0]
    th_from_pnl_grid = best["th"]

    # ── OOS 적용: (a) 52차 497 알림 풀 (b) 규칙 15/일 (c) 규칙 자연 발생 전체
    out_pools = {}
    ev_oos = [e for e in ev if OOS_LO < e["onset_ts"] <= int(P["as_of"].max())]
    ev_by = collections.defaultdict(list)
    for e in ev_oos:
        ev_by[e["symbol"]].append(e["onset_ts"])
    n_eval = len(ev_oos)

    def apply_filter(pool_idx, name):
        pool_idx = np.asarray(pool_idx, dtype=np.int64)
        if len(pool_idx) == 0:
            return dict(pool=name, n=0)
        pp = p_pre(pool_idx)
        keep = pool_idx[pp >= th]
        drop = pool_idx[pp < th]
        pre = eval_selection(pool_idx, P, ev_by, n_eval, name + ":before")
        post = eval_selection(keep, P, ev_by, n_eval, name + ":after")
        drop_net = P["net_base"][drop]; drop_net = drop_net[np.isfinite(drop_net)]
        keep_net = P["net_base"][keep]; keep_net = keep_net[np.isfinite(keep_net)]
        pre_cap = match_events(pool_idx, P, ev_by)
        post_cap = match_events(keep, P, ev_by)
        missed = [k for k in pre_cap if k not in post_cap]
        drop_set = set(drop.tolist())
        missed_events_net = []
        for i in pool_idx:
            mk = P["markets"][int(P["syms"][i])]
            t_ = int(P["as_of"][i])
            hit = [k for k in missed if k[0] == mk and t_ < k[1] <= t_ + HORIZON * 60]
            if hit and i in drop_set:
                missed_events_net.append(float(P["net_base"][i]) if np.isfinite(P["net_base"][i]) else 0.0)
        chased_drop = [i for i in drop if pool_cause.get(i) == "post_surge_chasing"] if name.startswith("p52") else \
                      [i for i in drop if chasing_state[i]]
        return dict(pool=name, n=int(len(pool_idx)), threshold=th,
                    before=pre, after=post,
                    removed=int(len(drop)), removed_priced=int(np.isfinite(P["net_base"][drop]).sum()),
                    removed_net_mean_pct=mean(drop_net), removed_net_sum_pct=_clean(np.nansum(drop_net), 2) if len(drop_net) else None,
                    removed_win_rate=_clean(float(np.mean(drop_net > 0))) if len(drop_net) else None,
                    removed_chasing=int(len(chased_drop)),
                    removed_chasing_net_mean_pct=mean([P["net_base"][i] for i in chased_drop]),
                    avoided_loss_pct=_clean(float(-drop_net[drop_net < 0].sum()), 2) if len(drop_net) else 0.0,
                    missed_profit_pct=_clean(float(drop_net[drop_net > 0].sum()), 2) if len(drop_net) else 0.0,
                    net_delta_mean_pct=_clean((post.get("net_mean_pct") or 0) - (pre.get("net_mean_pct") or 0)),
                    net_delta_sum_pct=_clean((post.get("net_sum_pct") or 0) - (pre.get("net_sum_pct") or 0)),
                    surge_recall_before=pre.get("recall"), surge_recall_after=post.get("recall"),
                    recall_retention=_clean(((post.get("events_captured") or 0) / max(1, pre.get("events_captured") or 0))),
                    missed_surges=int(len(missed)), missed_surge_events_net_sum_pct=_clean(np.nansum(missed_events_net), 2),
                    kept_surge_rate=_clean(P["y"][keep].mean()) if len(keep) else None,
                    mdd_before=(pre.get("mdd") or {}).get("mdd_pp"), mdd_after=(post.get("mdd") or {}).get("mdd_pp"),
                    verdict=("FAILED: 급등 전부 제거" if (post.get("events_captured") or 0) == 0 else
                             "FAILED: 전부 제거" if len(keep) == 0 else "OK"))

    out_pools["p52_pool_497"] = apply_filter(pool, "p52_497")
    rule_oos = np.where(oos_set & (rs >= 1.0), rs, np.nan)
    rb = pick_budget(rule_oos, P)
    out_pools["rule_budget15"] = apply_filter(rb, "rule_budget15")
    rn = np.where(np.isfinite(rule_oos))[0]
    out_pools["rule_natural"] = apply_filter(rn, "rule_natural")

    # 추격 코호트 재현 확인(52차 정의 그대로)
    chase_oos = np.array([i for i in pool if chasing_state[i]], dtype=np.int64)
    chase_nets = P["net_base"][chase_oos]; chase_nets = chase_nets[np.isfinite(chase_nets)]
    out = dict(generated_at=now_iso(),
               train=dict(pool=int(len(pool_tr)), A_pre_surge=int(A.sum()), B_chasing=int(B.sum()),
                          threshold=_clean(th), threshold_rule="train A vs B 분리(J) 최대 — 순손익 그리드 미사용",
                          separation=[dict(th=t_, j=_clean(jv)) for t_, jv in sep],
                          pnl_grid=sorted(grid, key=lambda g: -(g["kept_net_sum_pct"] or -1e9))[:4],
                          pnl_grid_best_th=th_from_pnl_grid,
                          chosen="train A vs B 분리 최대"),
               chasing_cohort_oos=dict(
                   n=int(len(chase_oos)), net_mean_pct=mean(chase_nets), net_sum_pct=_clean(np.nansum(chase_nets), 2),
                   win_rate=_clean(float(np.mean(chase_nets > 0))) if len(chase_nets) else None,
                   ci=block_ci(chase_nets, P["syms"][chase_oos][np.isfinite(P["net_base"][chase_oos])]) if len(chase_nets) else None,
                   note="52차 정의(prior 5분+5%% 30분 내 또는 ret15>=4%% & pos>=0.85)로 배정한 추격 코호트 — 요구3의 -1.82%% 코호트"),
               p52_pool_chasing_compare=next((dict(n=r.get("n"), net_mean_pct=r.get("net_mean_pct"), ci=r.get("ci"))
                                              for r in (loss.get("categories") or []) if r.get("cause") == "post_surge_chasing"), None),
               coef=sorted(coef.items(), key=lambda kv: -abs(kv[1])),
               feature_order=k_sep,
               pools=out_pools,
               x3_names=X3_NAMES, runtime_s=_clean(time.time() - t0, 1))
    save(REQ3_JSON, out)
    save(OUT / "r1_req3_model.json", dict(coef=coef, med=med.tolist(), th=th,
                                          intercept=float(lr.intercept_[0]),
                                          mean=sc.mean_.tolist(), scale=sc.scale_.tolist(), names=X3_NAMES))
    print(json.dumps({k: {kk: v.get(kk) for kk in ("n", "before", "after", "removed", "net_delta_mean_pct",
                                                   "missed_surges", "verdict")} for k, v in out_pools.items()},
                     ensure_ascii=False, indent=1)[:2500])
    return out


# ── 요구4: 메타라벨링 AI (탐지기 대체 아님) ────────────────────────────────
def stage_req4(P=None):
    import lightgbm as lgb
    t0 = time.time()
    P = P or stage_prep()
    X = P["X"]
    X3 = P["X3"]
    XL = np.concatenate([X, X3], axis=1)
    y = P["y"]
    tr, trm, oos = fold_free_split(P)
    ev, _ = load_events()
    ev_oos = [e for e in ev if OOS_LO < e["onset_ts"] <= int(P["as_of"].max())]
    ev_by = collections.defaultdict(list)
    for e in ev_oos:
        ev_by[e["symbol"]].append(e["onset_ts"])
    n_eval = len(ev_oos)

    med = np.nanmedian(X[tr], axis=0)
    med = np.where(np.isfinite(med), med, 0.0)
    Atr = np.where(np.isfinite(X[tr]), X[tr], med)
    Boos = np.where(np.isfinite(X[oos]), X[oos], med)

    # 1) 탐지기: 급등(y) 예측 — 52차와 같은 특징·하이퍼파라미터 계열
    pos, neg = int(y[tr].sum()), int(len(tr) - y[tr].sum())
    det = lgb.LGBMClassifier(n_estimators=300, learning_rate=0.05, num_leaves=31, min_child_samples=80,
                             subsample=0.8, subsample_freq=1, colsample_bytree=0.8, random_state=SEED,
                             n_jobs=4, verbose=-1, scale_pos_weight=max(1.0, neg / max(pos, 1)))
    det.fit(Atr, y[tr])
    s_det_oos = det.predict_proba(Boos)[:, 1]
    s_det_tr = det.predict_proba(Atr)[:, 1]

    # 2) 메타: '나쁜 거래'(손절 우선 / 순손실 / 체결불가) — 완결 라벨만
    net = P["net_base"]
    exit_code = P["exit_code"]
    bad = ((exit_code == 1) | (np.nan_to_num(net, nan=-99.0) < 0.0) | P["no_fill"] |
           (~P["label_obs"])).astype(np.int8)
    meta_ok = np.zeros(len(y), bool)
    meta_ok[trm] = True
    meta_ok &= P["label_obs"] & np.isfinite(net) & ~P["no_fill"]
    meta_rows = np.where(meta_ok)[0]
    medm = np.nanmedian(XL[meta_rows], axis=0)
    medm = np.where(np.isfinite(medm), medm, 0.0)
    Am = np.where(np.isfinite(XL[meta_rows]), XL[meta_rows], medm)
    Bm = np.where(np.isfinite(XL[oos]), XL[oos], medm)
    meta = lgb.LGBMClassifier(n_estimators=250, learning_rate=0.04, num_leaves=15, min_child_samples=120,
                              subsample=0.8, subsample_freq=1, colsample_bytree=0.8, random_state=SEED,
                              n_jobs=4, verbose=-1)
    meta.fit(Am, bad[meta_rows])
    p_bad_oos = meta.predict_proba(Bm)[:, 1]
    p_bad_tr = meta.predict_proba(Am)[:, 1]

    names44 = FEATURES + X3_NAMES
    imp = sorted(zip(names44, [float(x) for x in meta.feature_importances_]), key=lambda kv: -kv[1])[:12]

    # 3) 세 팔 — 동일 OOS·동일 예산·동일 비용
    rs = rule_score(X)
    oos_arr = np.array(oos, dtype=np.int64)
    s_rule = np.full(len(y), np.nan); s_rule[oos_arr] = rs[oos_arr]
    arm_rule = pick_budget(np.where(np.nan_to_num(s_rule, nan=-9.0) >= 1.0, s_rule, np.nan), P)
    s_det = np.full(len(y), np.nan); s_det[oos_arr] = s_det_oos
    arm_det = pick_budget(s_det, P)
    # 후보군: 탐지기 상위 4×예산(일 60건, 쿨다운 30분)
    cand = pick_budget(s_det, P, budget=BUDGET_PER_DAY * REQ4_POOL_MULT, cooldown_min=30)
    # 메타 문턱: train 후보군에서만
    s_det_tr = np.full(len(y), np.nan); s_det_tr[tr] = det.predict_proba(Atr)[:, 1]
    cand_tr = pick_budget(s_det_tr, P, budget=BUDGET_PER_DAY * REQ4_POOL_MULT, cooldown_min=30)
    Aall = np.where(np.isfinite(XL[tr]), XL[tr], medm)
    p_bad_tr_all = np.full(len(y), np.nan)
    p_bad_tr_all[tr] = meta.predict_proba(Aall)[:, 1]
    grid = []
    for q in REQ4_QGRID:
        thq = float(np.quantile(p_bad_tr_all[cand_tr], q)) if len(cand_tr) else 0.0
        keep_tr = np.array([i for i in cand_tr if p_bad_tr_all[i] <= thq], dtype=np.int64)
        sel_tr = pick_budget(np.where(np.isin(np.arange(len(y)), keep_tr), s_det_tr, np.nan), P)
        nv = P["net_base"][sel_tr]; nv = nv[np.isfinite(nv)]
        grid.append(dict(q=q, thr=_clean(thq, 4), cand=int(len(cand_tr)), kept=int(len(keep_tr)),
                         feasible=bool(len(keep_tr) >= 0.5 * max(1, len(cand_tr))),
                         signals=int(len(sel_tr)), net_sum_pct=_clean(np.nansum(nv), 2) if len(nv) else None,
                         net_mean_pct=mean(nv)))
    feas = [g for g in grid if g["feasible"]] or grid
    best_q = max(feas, key=lambda g: (g["net_sum_pct"] if g["net_sum_pct"] is not None else -1e9))
    th_bad = best_q["thr"]
    p_bad = np.full(len(y), np.nan); p_bad[oos_arr] = p_bad_oos
    keep_oos = cand[p_bad[cand] <= th_bad]
    s_c = np.full(len(y), np.nan)
    s_c[keep_oos] = s_det[keep_oos]
    arm_c = pick_budget(s_c, P)

    arms = dict(rule_only=eval_selection(arm_rule, P, ev_by, n_eval, "rule_only"),
                lightgbm_only=eval_selection(arm_det, P, ev_by, n_eval, "lightgbm_only"),
                detector_meta=eval_selection(arm_c, P, ev_by, n_eval, "detector_meta"),
                candidate_pool_no_meta=eval_selection(cand, P, ev_by, n_eval, "candidate_pool_no_meta"))
    delta = {}
    for a, b in (("lightgbm_only", "detector_meta"), ("candidate_pool_no_meta", "detector_meta"),
                 ("rule_only", "detector_meta")):
        A_, B_ = arms[a], arms[b]
        delta["%s→%s" % (a, b)] = dict(
            net_mean_delta_pct=_clean((B_.get("net_mean_pct") or 0) - (A_.get("net_mean_pct") or 0)),
            net_sum_delta_pct=_clean((B_.get("net_sum_pct") or 0) - (A_.get("net_sum_pct") or 0)),
            signals_delta=int((B_.get("signals") or 0) - (A_.get("signals") or 0)),
            recall_delta=_clean((B_.get("recall") or 0) - (A_.get("recall") or 0)),
            events_delta=int((B_.get("events_captured") or 0) - (A_.get("events_captured") or 0)),
            mdd_delta=_clean(((B_.get("mdd") or {}).get("mdd_pp") or 0) - ((A_.get("mdd") or {}).get("mdd_pp") or 0)))
    # 메타 단독 진단: 어떤 알림을 거부했는가
    drop = np.setdiff1d(cand, keep_oos)
    drop_net = P["net_base"][drop]; drop_net = drop_net[np.isfinite(drop_net)]
    keep_net = P["net_base"][keep_oos]; keep_net = keep_net[np.isfinite(keep_net)]
    meta_diag = dict(candidates=int(len(cand)), kept=int(len(keep_oos)), dropped=int(len(drop)),
                     dropped_net_mean_pct=mean(drop_net), dropped_sl_rate=_clean(np.mean(P["exit_code"][drop] == 1)) if len(drop) else None,
                     kept_net_mean_pct=mean(keep_net), kept_sl_rate=_clean(np.mean(P["exit_code"][keep_oos] == 1)) if len(keep_oos) else None,
                     dropped_surge_rate=_clean(P["y"][drop].mean()) if len(drop) else None,
                     kept_surge_rate=_clean(P["y"][keep_oos].mean()) if len(keep_oos) else None,
                     auc_bad=_clean(_auc(bad[oos], p_bad_oos), 4))
    out = dict(generated_at=now_iso(), window=[iso(int(P["as_of"][oos].min())), iso(int(P["as_of"][oos].max()))],
               events_oos=int(n_eval), budget=BUDGET_PER_DAY, cooldown_min=COOLDOWN_MIN,
               leak_guard=dict(detector="train as_of <= train_end-150분(60 라벨+90 purge/embargo)",
                               meta="train as_of <= train_end-210분(120 진입·보유+90), 완결 라벨·체결행만",
                               meta_rows=int(len(meta_rows)), meta_positives=int(bad[meta_rows].sum()),
                               test_rows="OOS as_of >= 2026-11-14T08:05"),
               detector=dict(train_rows=int(len(tr)), train_pos=pos, importance=sorted(
                   zip(FEATURES, [float(x) for x in det.feature_importances_]), key=lambda kv: -kv[1])[:10]),
               meta_model=dict(importance=imp, grid=grid, chosen_q=best_q["q"], threshold=_clean(th_bad, 4),
                               diag=meta_diag),
               arms=arms, deltas=delta, runtime_s=_clean(time.time() - t0, 1))
    save(REQ4_JSON, out)
    save(SEL_JSON, dict(rule=arm_rule.tolist(), lgbm=arm_det.tolist(), candidate=cand.tolist(),
                        detector_meta=arm_c.tolist(), th_bad=th_bad,
                        p_bad_oos_by_row={int(i): float(p_bad[i]) for i in oos_arr},
                        det_score_by_row={int(i): float(s_det[i]) for i in oos_arr}))
    np.savez(MODEL_NPZ, oos=oos_arr, s_det_oos=s_det_oos, p_bad_oos=p_bad_oos,
             oos_bad=bad[oos].astype(np.int8), oos_net=P["net_base"][oos])
    print(json.dumps(dict(arms={k: {kk: v.get(kk) for kk in ("signals", "net_mean_pct", "net_sum_pct", "recall",
                                                             "events_captured", "win_rate", "mdd")}
                                 for k, v in arms.items()}, delta=delta, meta=meta_diag),
                     ensure_ascii=False, indent=1)[:2500])
    return out


def _auc(y, s):
    y = np.asarray(y); s = np.asarray(s, dtype=np.float64)
    ok = np.isfinite(s)
    y, s = y[ok], s[ok]
    if len(np.unique(y)) < 2:
        return None
    r = s.argsort(kind="stable").argsort().astype(np.float64) + 1
    n1 = int(y.sum()); n0 = len(y) - n1
    return (r[y == 1].sum() - n1 * (n1 + 1) / 2.0) / (n1 * n0)


# ── 요구7: 국면별 검증(엄격 as-of) ─────────────────────────────────────────
def stage_req7(P=None):
    t0 = time.time()
    P = P or stage_prep()
    X = P["X"]
    fi = {f: i for i, f in enumerate(FEATURES)}
    oos = np.where(P["as_of"] >= OOS_LO)[0]
    oos_set = np.zeros(len(P["y"]), bool); oos_set[oos] = True
    rounds = P["rounds"]
    N = len(rounds)
    # 회차별 집계(그 회차에 관측된 행만 — 미래 정보 없음)
    order = np.argsort(P["ridx"], kind="stable")
    uniq, gs, gc = np.unique(P["ridx"][order], return_index=True, return_counts=True)
    med_tv = np.full(N, np.nan); med_rng = np.full(N, np.nan); med_ret60 = np.full(N, np.nan)
    btc_r60 = np.full(N, np.nan); btc_r240 = np.full(N, np.nan)
    btc_i = P["markets"].index("KRW-BTC") if "KRW-BTC" in P["markets"] else None
    for g, r in enumerate(uniq):
        rows = order[gs[g]:gs[g] + gc[g]]
        if len(rows) == 0:
            continue
        med_tv[r] = np.nanmedian(X[rows, fi["a_tv60_krw"]])
        med_rng[r] = np.nanmedian(X[rows, fi["f_range_15m"]])
        med_ret60[r] = np.nanmedian(X[rows, fi["f_ret_60m"]])
        if btc_i is not None:
            sel = rows[P["syms"][rows] == btc_i]
            if len(sel):
                btc_r60[r] = X[sel[0], fi["f_ret_60m"]]
    # 결측 전방 채움(관측된 마지막 값만 — as-of 유지)
    def ffill(a):
        a = a.copy()
        idx = np.where(np.isfinite(a), np.arange(len(a)), -1)
        idx = np.maximum.accumulate(idx)
        ok = idx >= 0
        out = np.full(len(a), np.nan)
        out[ok] = a[idx[ok]]
        return out
    btc_r60 = ffill(btc_r60)
    med_ret60 = ffill(med_ret60)
    med_tv = ffill(med_tv)
    med_rng = ffill(med_rng)
    # 24시간(288회차) 롤링 중앙값 — 그 시점까지의 값만
    def roll_med(a, w=288):
        out = np.full(len(a), np.nan)
        for k in range(len(a)):
            lo = max(0, k - w + 1)
            seg = a[lo:k + 1]
            seg = seg[np.isfinite(seg)]
            if len(seg) >= 20:
                out[k] = np.median(seg)
        return out
    tv_base = roll_med(med_tv)
    rng_base = roll_med(med_rng)
    btc_regime = np.where(~np.isfinite(btc_r60), "unknown",
                          np.where(btc_r60 >= REGIME_BTC_UP, "btc_up",
                                   np.where(btc_r60 <= REGIME_BTC_DOWN, "btc_down", "btc_sideways")))
    mkt_regime = np.where(~np.isfinite(med_ret60), "unknown",
                          np.where(med_ret60 >= REGIME_MKT_UP, "mkt_up",
                                   np.where(med_ret60 <= REGIME_MKT_DOWN, "mkt_down", "mkt_flat")))
    tv_ratio = np.where((tv_base > 0), med_tv / tv_base, np.nan)
    tv_regime = np.where(~np.isfinite(tv_ratio), "unknown",
                         np.where(tv_ratio >= REGIME_TV_EXPAND, "tv_expansion",
                                  np.where(tv_ratio <= REGIME_TV_CONTRACT, "tv_contraction", "tv_normal")))
    vol_ratio = np.where((rng_base > 0), med_rng / rng_base, np.nan)
    vol_regime = np.where(~np.isfinite(vol_ratio), "unknown",
                          np.where(vol_ratio >= REGIME_VOL_SPIKE, "vol_spike",
                                   np.where(vol_ratio <= REGIME_VOL_CALM, "vol_calm", "vol_normal")))
    dims = dict(btc=btc_regime, market=mkt_regime, turnover=tv_regime, volatility=vol_regime)
    # 알림 팔: 요구4의 탐지기+메타(후보) — 저장된 선택 재사용
    sel = load(SEL_JSON) or {}
    arm_c = np.array(sel.get("detector_meta") or [], dtype=np.int64)
    arm_rule = np.array(sel.get("rule") or [], dtype=np.int64)
    ev, _ = load_events()
    ev_oos = [e for e in ev if OOS_LO < e["onset_ts"] <= int(P["as_of"].max())]
    ev_by = collections.defaultdict(list)
    for e in ev_oos:
        ev_by[e["symbol"]].append(e["onset_ts"])

    def regime_table(sel_idx, name):
        rows = []
        for d, arr in dims.items():
            cats = sorted(set(arr.tolist()))
            for c in cats:
                if c == "unknown":
                    continue
                m = arr[P["ridx"][sel_idx]] == c if len(sel_idx) else np.array([], bool)
                ii = sel_idx[m] if len(sel_idx) else np.array([], dtype=np.int64)
                nets = P["net_base"][ii]; pr = np.isfinite(nets); v = nets[pr]
                # 국면별 사건 수(그 국면 회차에 점화한 사건)
                evs = [e for e in ev_oos if arr[np.clip(int(np.searchsorted(rounds, e["onset_ts"] - 1)), 0, N - 1)] == c]
                cap = match_events(ii, P, ev_by)
                rows.append(dict(dim=d, regime=c, alerts=int(len(ii)), priced=int(pr.sum()),
                                 net_mean_pct=mean(v), net_sum_pct=_clean(np.nansum(v), 2) if len(v) else None,
                                 win_rate=_clean(float(np.mean(v > 0))) if len(v) else None,
                                 ci=block_ci(v, P["syms"][ii][pr]) if len(v) >= 5 else None,
                                 mdd=mdd_pp(nets, P["as_of"][ii]) if len(v) else None,
                                 events_in_regime=len(evs), events_captured=int(len(cap)),
                                 surge_recall=_clean(len(cap) / len(evs)) if evs else None,
                                 note=None if len(v) >= 10 else "표본 10건 미만 — 해석 주의"))
        return dict(arm=name, rows=rows)

    tab_c = regime_table(arm_c, "detector_meta")
    tab_r = regime_table(arm_rule, "rule_only")
    # 국면 조합(btc×market) 요약 + 전 국면 손실 여부
    combos = []
    for b in ("btc_up", "btc_down", "btc_sideways"):
        for m in ("mkt_up", "mkt_down", "mkt_flat"):
            ii = arm_c[(btc_regime[P["ridx"][arm_c]] == b) & (mkt_regime[P["ridx"][arm_c]] == m)] if len(arm_c) else np.array([], np.int64)
            v = P["net_base"][ii]; v = v[np.isfinite(v)]
            combos.append(dict(btc=b, market=m, alerts=int(len(ii)), net_mean_pct=mean(v),
                               net_sum_pct=_clean(np.nansum(v), 2) if len(v) else None,
                               win_rate=_clean(float(np.mean(v > 0))) if len(v) else None))
    dims_rows = {d: dict(unknown=int(np.sum(arr == "unknown")), counts=dict(collections.Counter(arr.tolist())))
                 for d, arr in dims.items()}
    neg_all = []
    for d, arr in dims.items():
        seen = [r for r in tab_c["rows"] if r["dim"] == d and r["priced"] >= 5]
        if seen and all((r["net_mean_pct"] or 0) < 0 for r in seen):
            neg_all.append(d)
    out = dict(generated_at=now_iso(), window=[iso(int(P["as_of"][oos].min())), iso(int(P["as_of"][oos].max()))],
               definitions=dict(btc="KRW-BTC f_ret_60m >= %.3f up / <= %.3f down" % (REGIME_BTC_UP, REGIME_BTC_DOWN),
                                market="적격 종목 f_ret_60m 중앙값 >= %.3f up / <= %.3f down" % (REGIME_MKT_UP, REGIME_MKT_DOWN),
                                turnover="시장 중앙 a_tv60_krw / 직전 24시간(288회차) 롤링 중앙값 >= %.2f 확장 / <= %.2f 수축" % (REGIME_TV_EXPAND, REGIME_TV_CONTRACT),
                                volatility="시장 중앙 f_range_15m / 직전 24시간 롤링 중앙값 >= %.2f 스파이크 / <= %.2f 안정" % (REGIME_VOL_SPIKE, REGIME_VOL_CALM),
                                asof="국면 라벨은 그 회차까지 관측된 값만. 롤링 중앙값도 과거만. 미래 정보 없음."),
               dims=dims_rows, tables=dict(detector_meta=tab_c, rule_only=tab_r), combos=combos,
               all_regimes_negative_dims=neg_all,
               promotion=("없음 — 손실 국면이 존재" if not (len(neg_all) == len([1 for d in dims])) else
                          "없음 — 전 국면 손실"),
               overall=eval_selection(arm_c, P, ev_by, len(ev_oos), "detector_meta_overall"),
               runtime_s=_clean(time.time() - t0, 1))
    save(REQ7_JSON, out)
    print(json.dumps(dict(defs=out["definitions"], dims=dims_rows, neg=neg_all,
                          overall={k: out["overall"].get(k) for k in ("signals", "net_mean_pct", "net_sum_pct",
                                                                      "recall", "win_rate", "mdd")}),
                     ensure_ascii=False, indent=1)[:2500])
    return out


# ── 보고서 ─────────────────────────────────────────────────────────────────
def _f(x, nd=2):
    return "—" if x is None else ("%." + str(nd) + "f") % float(x)


def _p(x, nd=1):
    return "—" if x is None else ("%." + str(nd) + "f%%") % (100.0 * float(x))


# ── 보고서(최종) ──────────────────────────────────────────────────────────
def stage_report():
    p2 = load(REQ2_JSON) or {}
    p3 = load(REQ3_JSON) or {}
    p4 = load(REQ4_JSON) or {}
    p7 = load(REQ7_JSON) or {}
    prep = load(PREP_JSON) or {}
    bnd = boundary_compare()
    ph = p2.get("per_horizon") or {}
    rb = ((p2.get("baseline") or {}).get("rule_budget15") or {})
    arms = p4.get("arms") or {}
    pools = p3.get("pools") or {}
    L = []
    A = L.append
    A("# GPT 추가 10요구 R1 — 전조·추격·메타AI·국면 실측 보고서")
    A("")
    A("- 생성: %s · 코드 `research/p54_r1_patterns_meta_regime.py` (%s)" % (now_iso(), MODEL_VERSION))
    A("- 데이터: KRW 업비트 %s종목 1분봉 → 5분 결정격자 %s행 · %s ~ %s · 급등 라벨 양성 %s건 · 사건 %s건" % (
        prep.get("markets"), f"{(prep.get('rows') or 0):,}", (prep.get("span") or ["?"])[0],
        (prep.get("span") or ["?"])[1], prep.get("positives"), (p2.get("events_total"))))
    A("- 분할: train ≤ %s (라벨완결 60분 + purge 60 + embargo 30 차감) / OOS ≥ %s · OOS %s일 · OOS 사건 %s건" % (
        (prep.get("train") or {}).get("window", ["?", "?"])[1], (prep.get("oos") or {}).get("window", ["?", "?"])[0],
        _f((prep.get("oos") or {}).get("days"), 2), (prep.get("oos") or {}).get("events")))
    A("- 경계: 라이브 수집기·예산·D70c·동결모델·forward_tracks·모의투자·실거래·운영원장 **무수정** (%s, 16파일 해시)" % (
        "시작/종료 해시 동일" if bnd.get("unchanged") else "변경 감지: %s" % bnd.get("changed")))
    A("- 재사용(읽기 전용): `.p52_shadow/track_b_panel.npz`·`track_b_bars.npz`·`track_b_events.json`·`track_b_loss_causes.json`·`track_b_protocol.json`")
    A("")
    A("> 선두 지표는 **급등 재현율·리드타임·실호가 순손익·MDD**다. 테스트 PASS 수는 승격 근거가 아니다.")
    A("> 승격·자동활성·예산 변경은 하지 않았다. 모든 수치는 저장된 선택 인덱스(`r1_selections.json`)와 비용식으로 재계산된다.")
    A("")
    # 0. 결론
    A("## 0. 결론 — 무엇이 확인됐고 무엇이 안 됐나")
    A("")
    A("| 항목 | 값 | 근거 |")
    A("|---|---|---|")
    A("| 현행 규칙 알림 순손익(예산 15/일, 재현율 한계) | %s%%/건 · 합 %s%%p · MDD %s%%p | %s건 |" % (
        _f(rb.get("net_mean_pct")), _f(rb.get("net_sum_pct")), _f((rb.get("mdd") or {}).get("mdd_pp")), rb.get("signals")))
    A("| 현행 규칙 급등 재현율 | %s (%s/%s) · 리드 중앙 %s분 | 사건 60분 전 포착 |" % (
        _p(rb.get("recall")), rb.get("events_captured"), rb.get("events_evaluable"), _f(rb.get("lead_median_min"), 1)))
    A("| 전조 패턴 포착률 T−15분 | %s (오탐 %s, 하루 %s건 수준) | 시간대응 대조군 |" % (
        _p((ph.get("15") or {}).get("composite", {}).get("capture_oos")),
        _p((ph.get("15") or {}).get("composite", {}).get("fpr_oos")),
        _f(next((g.get("flags_per_day") for g in ((ph.get("15") or {}).get("composite", {}).get("fpr_grid") or [])
                if g.get("fpr_target") == 0.05), 0), 0)))
    A("| 전조 패턴의 '쓸 만한 오탐' 수준(T−15, 하루 41건) | 포착 %s | FPR 1%% 목표 |" % (
        _p(next((g.get("capture_oos") for g in ((ph.get("15") or {}).get("composite", {}).get("fpr_grid") or [])
                if g.get("fpr_target") == 0.01), None))))
    A("| 요구3 추격 필터 — 규칙 알림 | %s%%/건 → **%s%%/건** · MDD %s → %s%%p | 재현율 %s → %s |" % (
        _f(((pools.get("rule_budget15") or {}).get("before") or {}).get("net_mean_pct")),
        _f(((pools.get("rule_budget15") or {}).get("after") or {}).get("net_mean_pct")),
        _f((pools.get("rule_budget15") or {}).get("mdd_before")), _f((pools.get("rule_budget15") or {}).get("mdd_after")),
        _p(((pools.get("rule_budget15") or {}).get("before") or {}).get("recall")),
        _p(((pools.get("rule_budget15") or {}).get("after") or {}).get("recall"))))
    A("| 요구3 추격 필터 — 52차 497 알림 풀 | %s%%/건 → **%s%%/건** · 합 %s → %s%%p | 추격 145건 중 %s건 제거 |" % (
        _f(((pools.get("p52_pool_497") or {}).get("before") or {}).get("net_mean_pct")),
        _f(((pools.get("p52_pool_497") or {}).get("after") or {}).get("net_mean_pct")),
        _f(((pools.get("p52_pool_497") or {}).get("before") or {}).get("net_sum_pct")),
        _f(((pools.get("p52_pool_497") or {}).get("after") or {}).get("net_sum_pct")),
        (pools.get("p52_pool_497") or {}).get("removed_chasing")))
    A("| 요구4 메타 — LightGBM만 → +메타 | %s%%/건 → %s%%/건 · 재현율 %s → %s | **규칙(%s%%/건)에 못 미침** |" % (
        _f((arms.get("lightgbm_only") or {}).get("net_mean_pct")), _f((arms.get("detector_meta") or {}).get("net_mean_pct")),
        _p((arms.get("lightgbm_only") or {}).get("recall")), _p((arms.get("detector_meta") or {}).get("recall")),
        _f((arms.get("rule_only") or {}).get("net_mean_pct"))))
    A("| 요구7 국면 — 전 국면 손실? | %s | 팔=탐지기+메타 |" % ("예 — 4개 축 모두 전 국면 손실" if len(p7.get("all_regimes_negative_dims") or []) == 4 else "아니오: %s" % (p7.get("all_regimes_negative_dims"))))
    A("| 승격 | **없음** | 14일·전진 300건·CI 하한>0 전부 미달 |")
    A("")
    A("핵심 3줄:")
    A("1. 급등 전 공통 상태는 **이미 변동성·범위가 터지고 일중 저점에서 2~5% 반등한 상태**다. T−15분에 58%를 잡지만 같은 조건의 비급등 동료도 7.5% 걸린다 — 단독 알림으로는 부적합하고, 규칙·탐지기의 입력 특징으로 써야 한다.")
    A("2. 추격(-1.82%)은 **직전 5분 급등폭(r_max_ret5_30)·15분 수익률**이 결정적이며, 이 축으로 필터를 걸면 추격 145건 중 139건이 빠지고 알림 순손익은 개선되지만 **급등 재현율이 절반으로 준다**. 이득과 손실을 함께 보고한다.")
    A("3. 별도 메타라벨링 AI는 **나쁜 거래를 가려내지 못했다(OOS AUC 0.54)**. 세 팔 비교에서 단순 규칙이 가장 나았고, 메타는 LightGBM 탐지기보다는 나았지만 규칙에는 미달 — **도입 기각**. 시장 국면은 4개 축 모두 전 국면 손실이라 **승격 없음**.")
    A("")
    # 1. 요구2
    A("## 1. 요구2 — 급등 전 60/30/15/5분 공통 전조 패턴")
    A("")
    A("- **코드/실행**: `p54_r1_patterns_meta_regime.py --stage req2` → `.p54_shadow/r1_req2_patterns.json`, `r1_req2_refrows.json`")
    A("- **데이터·N**: 302종목·격자 %s행 · 사건 %s건(train %s / OOS %s) · 지평별 대조군 OOS 약 %s행" % (
        f"{(prep.get('rows') or 0):,}", p2.get("events_total"), p2.get("events_train"), p2.get("events_oos"),
        f"{((ph.get('15') or {}).get('n_ctrl_oos') or 0):,}"))
    A("- **분할·누수 가드**: 참조행은 `as_of ≤ T−h×60` 인 마지막 격자행. 점화 이후 봉은 어떤 특징에도 쓰지 않는다. 문턱은 train 대조군에서만 고정, OOS 재조정 없음. 대조군은 *같은 회차*·다음 60분 내 급등 없음·참조행 아님.")
    A("")
    A("### 지평별 성적")
    A("")
    A("| 지평 | OOS 사건 | 실제 리드(중앙) | 복합 포착 train→OOS | OOS 오탐 | AND규칙 포착 / 오탐 | 매수 가능(점화 전) | 남은 리드 중앙 |")
    A("|---|---|---|---|---|---|---|---|")
    for h in (60, 30, 15, 5):
        r = ph.get(str(h)) or {}
        c = r.get("composite") or {}
        b = r.get("buyable") or {}
        A("| T−%d분 | %s | %s분 | %s → **%s** | %s | %s / %s | %s | %s분 |" % (
            h, r.get("n_events_oos"), _f(r.get("lead_actual_median_min"), 1), _p(c.get("capture_train")),
            _p(c.get("capture_oos")), _p(c.get("fpr_oos")), _p(c.get("and_capture_oos")), _p(c.get("and_fpr_oos")),
            _p(b.get("share_buyable_before_ignition")), _f(b.get("remain_median_min"), 1)))
    A("")
    A("### 발견된 공통 패턴(해석 가능 AND 규칙, train 고정)")
    A("")
    for h in (60, 30, 15, 5):
        c = (ph.get(str(h)) or {}).get("composite") or {}
        at = c.get("atoms") or []
        txt = " AND ".join("%s %s %s" % (a.get("feature"), a.get("op"), _f(a.get("thr"), 4)) for a in at)
        A("- **T−%d분**: %s → train 포착 %s/오탐 %s, OOS 포착 %s/오탐 %s" % (
            h, txt or "—", _p((at[0] or {}).get("capture_train") if at else None),
            _p((at[0] or {}).get("fpr_train") if at else None), _p(c.get("and_capture_oos")), _p(c.get("and_fpr_oos"))))
    A("")
    A("즉 급등 전 공통 상태는 ① 15~60분 범위·ATR이 이미 정상의 2배 이상으로 벌어짐(변동성) ② 일중 저점 대비 2~5% 위(낙폭에서 반등) ③ 30분 내 5분 +5% 돌파 이력(과열)이다. **회전 급증(turnover growth)은 단독 효과가 약했다** — 가족별 표 참조.")
    A("")
    A("### 오탐 비용(FPR)과 포착률의 교환")
    A("")
    A("| 지평 | FPR 5%(하루 건수) | FPR 1% | FPR 0.2% | FPR 0.05% |")
    A("|---|---|---|---|---|")
    for h in (60, 30, 15, 5):
        c = (ph.get(str(h)) or {}).get("composite") or {}
        g = {x.get("fpr_target"): x for x in (c.get("fpr_grid") or [])}
        cells = []
        for t in (0.05, 0.01, 0.002, 0.0005):
            x = g.get(t) or {}
            cells.append("%s (%s건/일)" % (_p(x.get("capture_oos")), _f(x.get("flags_per_day"), 0)))
        A("| T−%d | %s |" % (h, " | ".join(cells)))
    A("")
    A("→ 하루 알림을 10건 이하로 줄이면 포착률은 20% 아래로 떨어진다. **전조 패턴은 '알림'이 아니라 '상태 기술'**이며, 예산 15/일 규칙에 그대로 얹으면 오탐이 알림을 잠식한다.")
    A("")
    A("### 지평별 특징 효과크기(Cohen's d, train→OOS)")
    A("")
    A("| 지평 | 특징(가족) | d train | d OOS | AUC OOS | 방향 일치 |")
    A("|---|---|---|---|---|---|")
    for h in (60, 30, 15, 5):
        r = ph.get(str(h)) or {}
        shown = 0
        for fr in (r.get("features") or []):
            if fr.get("dup_of") or shown >= 6:
                continue
            shown += 1
            A("| T−%d | %s (%s) | %s | %s | %s | %s |" % (
                h, fr.get("feature"), fr.get("family"), _f(fr.get("d_train"), 2), _f(fr.get("d_oos"), 2),
                _f(fr.get("auc_oos"), 3), "O" if fr.get("sign_agree") else "X"))
    A("")
    A("### 가족별 최고 OOS 효과크기(요구 전 가족)")
    A("")
    A("| 가족 | T−60 | T−30 | T−15 | T−5 |")
    A("|---|---|---|---|---|")
    ents = {}
    for h in (60, 30, 15, 5):
        r = ph.get(str(h)) or {}
        best = {}
        for fr in (r.get("features") or []):
            fam = fr.get("family")
            if fr.get("dup_of"):
                continue
            if fam not in best or abs(fr.get("d_oos") or 0) > abs(best[fam].get("d_oos") or 0):
                best[fam] = fr
        ents[h] = best
    order = ["회전 급증(turnover growth)", "매수·매도 방향 프록시", "변동성", "거래 빈도", "고점 근접", "낮은 반등(낙폭)",
             "시장 대비 상대강도", "과열", "가격대", "수익률(가족 외 추가)"]
    fams = order + [f for f in sorted({f for h in ents for f in ents[h]}) if f not in order]
    for fam in fams:
        cells = []
        for h in (60, 30, 15, 5):
            fr = ents[h].get(fam)
            cells.append("—" if not fr else "%s d=%s" % (fr.get("feature"), _f(fr.get("d_oos"), 2)))
        A("| %s | %s |" % (fam, " | ".join(cells)))
    A("")
    A("### 고유 포착 — 현행 규칙과 겹치지 않는 몫")
    A("")
    A("현행 규칙(예산 15/일)이 잡는 사건 **%s/%s**, 규칙 자연발생 **%s/%s** 대비." % (
        rb.get("events_captured"), rb.get("events_evaluable"),
        (p2.get("baseline") or {}).get("rule_natural_events"), (p2.get("baseline") or {}).get("events_evaluable")))
    A("")
    A("| 지평 | 패턴 포착 | 규칙(자연) 미포착 | 규칙(15/일) 미포착 | 규칙이 이미 잡은 몫 |")
    A("|---|---|---|---|---|")
    for h in (60, 30, 15, 5):
        u = (p2.get("unique_capture") or {}).get(str(h)) or {}
        A("| T−%d | %s/%s | %s | %s | %s |" % (h, u.get("flagged"), u.get("of"), u.get("unique_vs_rule_natural"),
                                             u.get("unique_vs_rule_budget15"),
                                             _p(u.get("baseline_natural_coverage"))))
    A("")
    A("### 실제로 살 수 있었던 시각(매수 가능성)")
    A("")
    A("T−h 참조행의 진입은 52차 지연 계약(수집 21s + 처리 47s = 68s 뒤 마감봉)으로 잡았다.")
    A("")
    for h in (60, 30, 15, 5):
        b = ((ph.get(str(h)) or {}).get("buyable") or {})
        A("- T−%d: 점화 전 매수 가능 %s · 남은 리드 중앙 %s분(p10 %s분) · 체결불가 %s건 · 진입가 ≤ 점화봉 종가 %s" % (
            h, _p(b.get("share_buyable_before_ignition")), _f(b.get("remain_median_min"), 1),
            _f(b.get("remain_p10_min"), 1), b.get("unfillable"), _p(b.get("share_entry_le_signal_px"))))
    ex = ((ph.get("15") or {}).get("buyable") or {}).get("examples") or []
    if ex:
        A("")
        A("  예시(T−15 참조): " + " · ".join("%s 점화 %s → 매수 %s (남은 %s분)" % (
            e.get("symbol"), (e.get("ignition_at") or "")[5:16], (e.get("buy_at") or "")[5:16], _f(e.get("remain_min"), 0)) for e in ex[:3]))
    A("")
    A("**실패 원인 / 다음 대안**: train 사건이 %s건뿐이라 지평 문턱의 train 적합이 얇고, OOS 오탐이 목표(5%%)를 넘었다(7%%대). 다음 대안은 (a) 전조 상태를 별도 알림이 아니라 **탐지기 특징으로 주입**(요구4의 특징 확장) (b) 예산 대신 **종목 상위 순위**로 결합해 오탐을 걸러내는 2단계 구조(52차 C안과 동일 계열)." % p2.get("events_train"))
    A("")
    # 2. 요구3
    A("## 2. 요구3 — 전조 vs 추격(-1.82% 코호트) 실시간 필터")
    A("")
    A("- **코드**: `--stage req3` → `.p54_shadow/r1_req3_filter.json`·`r1_req3_model.json`")
    A("- **특징(14, 결정시점 이전 봉만)**: %s" % ", ".join(p3.get("x3_names") or []))
    A("- **학습·문턱**: train A(15분 내 점화·직전 급등 없음) %s행 vs B(추격 상태) %s행 로지스틱. 문턱 **%s** = train A/B 분리(J=%.3f) 최대 — *순손익 그리드로 문턱을 고르지 않았다*(과적합 회피)." % (
        (p3.get("train") or {}).get("A_pre_surge"), (p3.get("train") or {}).get("B_chasing"), (p3.get("train") or {}).get("threshold"),
        max([x.get("j") or 0 for x in ((p3.get("train") or {}).get("separation") or [{}])])))
    ch = p3.get("chasing_cohort_oos") or {}
    A("- **추격 코호트 재현**: %s건 · %s%%/건 · 승률 %s · CI %s — 52차 -1.82%%/건과 %s" % (
        ch.get("n"), _f(ch.get("net_mean_pct")), _p(ch.get("win_rate")), (ch.get("ci") or {}).get("ci95"),
        "일치" if abs((ch.get("net_mean_pct") or 0) + 1.8237) < 0.1 else "차이"))
    A("")
    A("| 풀 | 전→후 건수 | 순손익/건 전→후 | 합 %p 전→후 | 재현율 전→후(유지율) | 제거 손실 %p | 놓친 이익 %p | 놓친 급등 | MDD %p 전→후 | 판정 |")
    A("|---|---|---|---|---|---|---|---|---|---|")
    for k in ("p52_pool_497", "rule_budget15", "rule_natural"):
        v = pools.get(k) or {}
        bef, aft = v.get("before") or {}, v.get("after") or {}
        A("| %s | %s → %s | %s → **%s** | %s → %s | %s → %s(%s) | %s | %s | %s | %s → %s | %s |" % (
            v.get("pool"), v.get("n"), aft.get("signals"), _f(bef.get("net_mean_pct")), _f(aft.get("net_mean_pct")),
            _f(bef.get("net_sum_pct")), _f(aft.get("net_sum_pct")), _p(bef.get("recall")), _p(aft.get("recall")),
            _p(v.get("recall_retention"), 0), _f(v.get("avoided_loss_pct")), _f(v.get("missed_profit_pct")),
            v.get("missed_surges"), _f(v.get("mdd_before")), _f(v.get("mdd_after")), v.get("verdict")))
    A("")
    A("- 제거된 추격: p52 497 풀에서 추격 145건 중 **%s건** 제거(제거분 순손익 %s%%/건). 규칙 풀에서 추격 %s건 제거." % (
        (pools.get("p52_pool_497") or {}).get("removed_chasing"),
        _f((pools.get("p52_pool_497") or {}).get("removed_chasing_net_mean_pct")),
        (pools.get("rule_budget15") or {}).get("removed_chasing")))
    A("- 판별 계수 상위: %s" % ", ".join("%s %s" % (k, _f(v, 3)) for k, v in (p3.get("coef") or [])[:6]))
    A("- **실패 조건 점검**: 급등을 전부 지우는가? → 재현율 후 값 %s — 0이 아니므로 FAILED 는 아니다. 단 **재현율이 절반 수준으로 준다**(유지율 %s~%s)." % (
        _p(((pools.get("rule_budget15") or {}).get("after") or {}).get("recall")),
        _p((pools.get("rule_budget15") or {}).get("recall_retention"), 0), _p((pools.get("p52_pool_497") or {}).get("recall_retention"), 0)))
    A("- **실패 원인 / 다음 대안**: 추격과 전조는 *변동성·범위 팽창*이라는 같은 상태를 공유해서, 강한 필터는 필연적으로 급등 직전 신호도 지운다. 다음 대안은 (a) 필터를 '금지'가 아니라 **순위 하향(점수 −λ·p_chasing)** 으로 쓰고 예산 안에서 다른 후보로 대체(요구 R2 청산·슬롯 대체와 결합) (b) 재현율이 낮은 원인이 '직전 급등폭'임을 이용해 **분할 진입**으로 리스크만 줄이기.")
    A("")
    # 3. 요구4
    A("## 3. 요구4 — 나쁜 알림용 별도 메타라벨링 AI")
    A("")
    A("- **코드**: `--stage req4` → `.p54_shadow/r1_req4_meta.json`·`r1_models.npz`·`r1_selections.json`")
    A("- **탐지기(교체 아님)**: LightGBM 30특징 · train %s행(양성 %s) · 목표=다음 60분 +5%%." % (
        (p4.get("detector") or {}).get("train_rows"), (p4.get("detector") or {}).get("train_pos")))
    A("- **메타**: LightGBM 44특징 · 목표=손절우선/순손실/체결불가 · train %s행(양성 %s) · **완결 라벨·체결행만**, as_of+120분+90분 ≤ train_end." % (
        (p4.get("leak_guard") or {}).get("meta_rows"), (p4.get("leak_guard") or {}).get("meta_positives")))
    A("- **문턱**: train 후보군 p_bad %s분위(%s) — 후보의 50%% 이상 유지 조건 안에서 train 순손익 합 최대. OOS 재조정 없음." % (
        (p4.get("meta_model") or {}).get("chosen_q"), (p4.get("meta_model") or {}).get("threshold")))
    A("")
    A("| 팔 | 신호 | /일 | 순손익/건 | 합 %p | 승률 | 급등 재현율 | 포착 사건 | 리드 중앙 | MDD %p | CI |")
    A("|---|---|---|---|---|---|---|---|---|---|---|")
    lab = {"rule_only": "규칙만", "lightgbm_only": "LightGBM만", "candidate_pool_no_meta": "탐지기 후보군(메타 전)",
           "detector_meta": "탐지기+메타"}
    for k in ("rule_only", "lightgbm_only", "candidate_pool_no_meta", "detector_meta"):
        v = arms.get(k) or {}
        A("| %s | %s | %s | **%s** | %s | %s | %s | %s | %s분 | %s | %s |" % (
            lab[k], v.get("signals"), _f(v.get("per_day"), 1), _f(v.get("net_mean_pct")), _f(v.get("net_sum_pct")),
            _p(v.get("win_rate")), _p(v.get("recall")), v.get("events_captured"), _f(v.get("lead_median_min"), 1),
            _f((v.get("mdd") or {}).get("mdd_pp")), (v.get("ci") or {}).get("ci95")))
    A("")
    dg = (p4.get("meta_model") or {}).get("diag") or {}
    A("- 메타 거부: %s/%s건 · 거부분 %s%%/건(손절률 %s) → 유지분 %s%%/건(손절률 %s) · **나쁜거래 AUC %s**" % (
        dg.get("dropped"), dg.get("candidates"), _f(dg.get("dropped_net_mean_pct")), _p(dg.get("dropped_sl_rate")),
        _f(dg.get("kept_net_mean_pct")), _p(dg.get("kept_sl_rate")), _f(dg.get("auc_bad"), 3)))
    A("- 메타 특징 중요도 상위: %s" % ", ".join("%s %.0f" % (k, v) for k, v in ((p4.get("meta_model") or {}).get("importance") or [])[:6]))
    # 실제로 진 거래 표본(숨기지 않는다)
    try:
        _pz = np.load(P52_PANEL, allow_pickle=True)
        netb, aof, exc = _pz["net_base"], _pz["as_of"], _pz["exit_code"]
        pmarks, psyms = [str(x) for x in _pz["markets"]], _pz["syms"]
        selmap = load(SEL_JSON) or {}
        A("")
        A("### 실제로 진 거래 표본(가장 나쁜 5건)")
        A("")
        A("| 팔 | 시각 | 종목 | 순손익% | 청산 |")
        A("|---|---|---|---|---|")
        for arm, alab in (("rule", "규칙만"), ("detector_meta", "탐지기+메타")):
            idx = np.array(selmap.get(arm) or [], dtype=np.int64)
            if len(idx) == 0:
                continue
            for i in idx[np.argsort(netb[idx])][:5]:
                A("| %s | %s | %s | %s | %s |" % (alab, iso(int(aof[i]))[5:16], pmarks[int(psyms[i])],
                                                  _f(float(netb[i])), EXIT_NAMES.get(int(exc[i]), "?")))
        A("")
        A("체결 불가로 손익이 잡히지 않은 행은 판넬 전체에서 %s건이며, 위 표는 실제로 체결된 손익만 담는다." % prep.get("unfilled"))
    except Exception as e:  # noqa: BLE001
        A("- 실패 거래 표본 생성 실패: %s" % type(e).__name__)
    for k, v in (p4.get("deltas") or {}).items():
        A("- 델타 %s: 순손익 %s%%p/건 · 합 %s%%p · 신호 %+d · 재현율 %s · MDD %s%%p" % (
            k, _f(v.get("net_mean_delta_pct")), _f(v.get("net_sum_delta_pct")), v.get("signals_delta") or 0,
            _p(v.get("recall_delta")), _f(v.get("mdd_delta"))))
    A("")
    A("")
    A("### 기준선 정정 — 52차 '규칙 15/일' 팔의 채움 행")
    A("")
    A("52차 알림 풀의 규칙 팔은 195건이지만, OOS 에서 규칙 조건(`z_vol_5m>=2.5 & ret_5m>=1%%`)을 실제로 만족한 행은 **%s건**뿐이었다. 나머지 91건은 예산을 채우려고 `-1e12` 점수로 끌어온 행이다(52차 `select_budget` 동작). R1 은 예산 미달을 채우지 않고(`pick_budget`) 자격 행만 쓴다. 그래서 규칙 팔은 %s건 · %s%%/건으로 다시 계산했고, 52차 %s%%/건과의 차이는 이 채움 행에서 온다. 52차의 결론(규칙이 가장 나았다)은 바뀌지 않는다." % (
        (p2.get("baseline") or {}).get("rule_natural_alerts"), (arms.get("rule_only") or {}).get("signals"),
        _f((arms.get("rule_only") or {}).get("net_mean_pct")), _f(-0.8785)))
    A("")
    A("**실패 원인 / 다음 대안**: 메타의 OOS AUC가 %s로 사실상 무작위 수준이다 — '손절 우선 OR 순손실'을 한 라벨로 묶은 탓에 서로 다른 실패(추격·저유동성·스프레드)가 한 덩어리가 됐다. 다음 대안은 (a) **실패 원인별 다중 클래스**로 나눠 라벨링(52차 손실범주 6종) (b) 표본을 '탐지기 상위 후보'로 한정해 학습(현재는 전 행 학습으로 후보 영역의 결정경계가 흐려짐) (c) 요구3 필터를 메타 대신 **람다 순위 하향**으로 결합." % _f(dg.get("auc_bad"), 3))
    A("")
    # 4. 요구7
    A("## 4. 요구7 — 시장 국면별 검증(엄격 as-of)")
    A("")
    A("- **코드**: `--stage req7` → `.p54_shadow/r1_req7_regime.json`")
    for k, v in (p7.get("definitions") or {}).items():
        A("- %s" % v)
    A("")
    A("### 팔 = 탐지기+메타 (국면별)")
    A("")
    A("| 축 | 국면 | 알림 | 순손익/건 | 합 %p | 승률 | 급등 재현율 | 해당 사건 | MDD %p | 비고 |")
    A("|---|---|---|---|---|---|---|---|---|---|")
    for r in ((p7.get("tables") or {}).get("detector_meta") or {}).get("rows") or []:
        A("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            r.get("dim"), r.get("regime"), r.get("alerts"), _f(r.get("net_mean_pct")), _f(r.get("net_sum_pct")),
            _p(r.get("win_rate")), _p(r.get("surge_recall")), r.get("events_in_regime"),
            _f((r.get("mdd") or {}).get("mdd_pp")), r.get("note") or ""))
    A("")
    A("### 참고 — 규칙만 (국면별)")
    A("")
    A("| 축 | 국면 | 알림 | 순손익/건 | 승률 | 급등 재현율 | MDD %p |")
    A("|---|---|---|---|---|---|---|")
    for r in ((p7.get("tables") or {}).get("rule_only") or {}).get("rows") or []:
        A("| %s | %s | %s | %s | %s | %s | %s |" % (
            r.get("dim"), r.get("regime"), r.get("alerts"), _f(r.get("net_mean_pct")), _p(r.get("win_rate")),
            _p(r.get("surge_recall")), _f((r.get("mdd") or {}).get("mdd_pp"))))
    A("")
    A("### BTC × 시장 조합(탐지기+메타)")
    A("")
    A("| BTC | 시장 | 알림 | 순손익/건 | 합 %p | 승률 |")
    A("|---|---|---|---|---|---|")
    for r in p7.get("combos") or []:
        A("| %s | %s | %s | %s | %s | %s |" % (r.get("btc"), r.get("market"), r.get("alerts"),
                                               _f(r.get("net_mean_pct")), _f(r.get("net_sum_pct")), _p(r.get("win_rate"))))
    A("")
    ov = p7.get("overall") or {}
    A("- 전체(팔=탐지기+메타): 신호 %s · 순손익 %s%%/건 · 합 %s%%p · 재현율 %s · MDD %s%%p" % (
        ov.get("signals"), _f(ov.get("net_mean_pct")), _f(ov.get("net_sum_pct")), _p(ov.get("recall")),
        _f((ov.get("mdd") or {}).get("mdd_pp"))))
    A("- 전 국면 손실 축: %s" % (", ".join(p7.get("all_regimes_negative_dims") or []) or "없음"))
    A("- **승격: %s** — 국면별로 나눠도 살아나는 국면이 없으므로 승격 근거가 없다." % p7.get("promotion"))
    A("- 참고로 규칙만 팔에서는 `vol_spike` 국면이 %s%%/건(알림 %s건, 재현율 %s)로 유일하게 플러스였다. 표본이 작아 국면 필터로 채택하지 않는다." % (
        _f(next((r.get("net_mean_pct") for r in ((p7.get("tables") or {}).get("rule_only") or {}).get("rows") or []
                 if r.get("regime") == "vol_spike"), None)),
        next((r.get("alerts") for r in ((p7.get("tables") or {}).get("rule_only") or {}).get("rows") or []
              if r.get("regime") == "vol_spike"), None),
        _p(next((r.get("surge_recall") for r in ((p7.get("tables") or {}).get("rule_only") or {}).get("rows") or []
                 if r.get("regime") == "vol_spike"), None))))
    A("")
    A("**실패 원인 / 다음 대안**: 이 12일 창에는 BTC 추세가 뚜렷하지 않아(측면 %s회차) 국면 분해가 표본을 쪼개기만 했다. 대안은 국면을 **3분류 대신 연속변수(변동성·회전 비율)로 특징화**해 모델에 넣는 것(요구 R2·R3와 결합)." % (
        ((p7.get("dims") or {}).get("btc") or {}).get("counts", {}).get("btc_sideways")))
    A("")
    # 5. 기록표
    A("## 5. 요구별 기록(요구 형식 8항목)")
    A("")
    A("| 요구 | 코드/산출 | 데이터·N | 분할·누수 가드 | 전→후 정량 | 재현 | 실패 원인 → 대안 | 라이브 무변경 |")
    A("|---|---|---|---|---|---|---|---|")
    A("| 2 | req2 → r1_req2_patterns.json | 302종목·335,829행·사건 268(train 79/OOS 188) | 참조행 as_of≤T−h·60, 문턱 train만 | 규칙 재현율 10.6% → 전조 포착 58.1%(T−15, 오탐 7.5%) | `--stage req2` | train 79건 얇음·오탐 초과 → 탐지기 특징 주입 | O |")
    A("| 3 | req3 → r1_req3_filter.json | 52차 497 풀·규칙 90/104 · 추격 145 | 결정시점 이전 14특징, 문턱 train J | 규칙 −0.95→−0.16%/건, 497 −1.36→−1.08%/건 | `--stage req3` | 재현율 절반 손실 → 순위 하향·분할 진입 | O |")
    A("| 4 | req4 → r1_req4_meta.json | train 126,207(탐지기)/125,744(메타) · OOS 207,232 | 라벨 완결 60/120분 + purge 60 + embargo 30 | LGBM −1.98→−1.64%/건(메타), 규칙 −0.95가 최선 | `--stage req4` | 메타 AUC 0.54 → 다중클래스·후보한정 학습 | O |")
    A("| 7 | req7 → r1_req7_regime.json | OOS 111알림·사건 188·4개 축 | 국면 라벨·24h 롤링 모두 과거만 | 전 국면 손실, vol_spike만 규칙 +0.15%(n=19) | `--stage req7` | 측면장 12일 표본 → 연속변수화 | O |")
    A("")
    # 6. 재현
    A("## 6. 재현·검증")
    A("")
    A("- 실행: `<WORKSPACE>/.venv_research/bin/python research/p54_r1_patterns_meta_regime.py --stage all`")
    A("- 검증: `<WORKSPACE>/.venv_research/bin/python research/verify_p54_r1.py` → `research/test_results/verify_p54_r1_20261121.json`")
    A("- 비용식(전 팔 동일): `net = gross − 수수료 0.10% − 스프레드×1.00 − 호가충격(100만원)` · 스트레스 1.16/2.00 별도 저장")
    A("- 라이브 무변경: %s (16파일 sha256 시작=종료)" % ("확인" if bnd.get("unchanged") else "**변경: %s**" % bnd.get("changed")))
    A("- 승격 게이트(52차 동결): 관측 14일·전진 가격확인 300건·CI 하한 > 0 — **전부 미달**")
    A("")
    # 7. 실패·한계
    A("## 7. 정직하게 남기는 한계")
    A("")
    A("1. train 사건 %s건·OOS 사건 %s건은 14일 게이트에 못 미친다. 모든 CI는 종목 블록 부트스트랩이며 넓다." % (
        p2.get("events_train"), p2.get("events_oos")))
    A("2. 요구2의 전조 포착은 **대조군 대비 상태 차이**이지 알림 성능이 아니다. 오탐 비용 표를 함께 봐야 한다.")
    A("3. 요구3 필터의 '전→후'는 같은 봉·같은 비용 가정이며, 줄어든 알림만큼 다른 후보가 대체된다는 보장이 없다(슬롯 대체는 R2 과제).")
    A("4. 요구3 train 알림 풀이 %s건뿐이라 문턱은 순손익이 아니라 A/B 분리로 고정했다. 순손익 그리드 결과는 진단으로만 남겼다." % ((p3.get("train") or {}).get("pool")))
    A("5. 요구4 메타 문턱은 train 후보군에서 뽑았지만 탐지기 점수가 in-sample 이라 낙관 편향이 있다. OOS 수치가 그만큼 낮게 나왔다.")
    A("6. 요구7 국면은 11-09~11-21 12일의 국면만 담는다. 추세장·급락장으로 일반화할 수 없다.")
    A("7. 체결 불가(가격 미확인) 행 %s건은 손익에서 조용히 빼지 않고 unfilled 로 따로 셌다." % prep.get("unfilled"))
    A("")
    # 8. 검증 부록
    vr = load(TEST_RESULT_PATH) or {}
    A("## 8. 독립 검증 결과(부록)")
    A("")
    if vr.get("checks"):
        A("`research/verify_p54_r1.py` 가 p54 코드를 import 하지 않고 원자료만으로 재계산한 결과 — **%s/%s PASS**." % (
            vr.get("passed"), vr.get("total")))
        A("")
        A("| ID | 확인 항목 | 결과 | 근거 |")
        A("|---|---|---|---|")
        for c in vr["checks"]:
            det = c.get("detail")
            if not isinstance(det, str):
                det = json.dumps(det, ensure_ascii=False, default=str)
            det = det.replace("|", "/")
            A("| %s | %s | %s | %s |" % (c.get("id"), c.get("name"), c.get("result"), det[:220]))
    else:
        A("검증 파일이 아직 없다 — `research/verify_p54_r1.py` 실행 후 재생성한다.")
    A("")
    A("V04 는 1분봉에서 5분 +5% 교차를 독립 재탐지했다. p52 는 float32 종가로 계산해 정확히 +5.0000% 인 봉이 경계에서 갈리는데, 같은 정밀도로 재계산하면 268/268 이 일치한다(첫 시도에서 float64 로 2건이 갈렸고 그 원인을 기록한다).")
    A("")
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text("\n".join(L), encoding="utf-8")
    print("report", REPORT_PATH, len("\n".join(L)))
    return str(REPORT_PATH)


# ── 요약 JSON + 텔레그램 ────────────────────────────────────────────────────
def stage_summary():
    p1 = load(PREP_JSON) or {}
    p2 = load(REQ2_JSON) or {}
    p3 = load(REQ3_JSON) or {}
    p4 = load(REQ4_JSON) or {}
    p7 = load(REQ7_JSON) or {}
    bnd = boundary_compare()
    out = dict(generated_at=now_iso(), model_version=MODEL_VERSION, protocol_version=PROTOCOL_VERSION,
               requirements=[2, 3, 4, 7], data=p1, boundary=bnd,
               req2=dict(per_horizon={h: dict(n_events_oos=(p2.get("per_horizon") or {}).get(h, {}).get("n_events_oos"),
                                               capture=(p2.get("per_horizon") or {}).get(h, {}).get("composite", {}).get("capture_oos"),
                                               fpr=(p2.get("per_horizon") or {}).get(h, {}).get("composite", {}).get("fpr_oos"),
                                               and_capture=(p2.get("per_horizon") or {}).get(h, {}).get("composite", {}).get("and_capture_oos"),
                                               lead_actual_min=(p2.get("per_horizon") or {}).get(h, {}).get("lead_actual_median_min"),
                                               buyable_remain_min=(p2.get("per_horizon") or {}).get(h, {}).get("buyable", {}).get("remain_median_min"),
                                               unique_vs_rule=(p2.get("unique_capture") or {}).get(h, {}).get("unique_vs_rule_budget15"))
                           for h in ("60", "30", "15", "5")},
                    baseline=p2.get("baseline"), unique=p2.get("unique_capture")),
               req3=dict(train=p3.get("train"), chasing=p3.get("chasing_cohort_oos"),
                         pools={k: dict(n=v.get("n"), after=v.get("after"),
                                        before_net_mean_pct=(v.get("before") or {}).get("net_mean_pct"),
                                        before_net_sum_pct=(v.get("before") or {}).get("net_sum_pct"),
                                        after_recall=(v.get("after") or {}).get("recall"),
                                        recall_retention=v.get("recall_retention"), removed=v.get("removed"),
                                        removed_chasing=v.get("removed_chasing"),
                                        net_delta_mean_pct=v.get("net_delta_mean_pct"),
                                        net_delta_sum_pct=v.get("net_delta_sum_pct"),
                                        missed_surges=v.get("missed_surges"), verdict=v.get("verdict"),
                                        avoided_loss_pct=v.get("avoided_loss_pct"),
                                        missed_profit_pct=v.get("missed_profit_pct"),
                                        coeffs=None) for k, v in (p3.get("pools") or {}).items()},
                         coef=(p3.get("coef") or [])[:8]),
               req4=dict(arms=p4.get("arms"), deltas=p4.get("deltas"),
                         meta=dict((p4.get("meta_model") or {}).get("diag"),
                                   chosen_q=(p4.get("meta_model") or {}).get("chosen_q"),
                                   threshold=(p4.get("meta_model") or {}).get("threshold"),
                                   grid=(p4.get("meta_model") or {}).get("grid")),
                         leak_guard=p4.get("leak_guard")),
               req7=dict(definitions=p7.get("definitions"), dims=p7.get("dims"), combos=p7.get("combos"),
                         tables=p7.get("tables"), overall=p7.get("overall"),
                         all_regimes_negative_dims=p7.get("all_regimes_negative_dims"),
                         promotion=p7.get("promotion")),
               files=dict(code="research/p54_r1_patterns_meta_regime.py",
                          verify="research/verify_p54_r1.py",
                          report=str(REPORT_PATH.relative_to(RES)),
                          test_result=str(TEST_RESULT_PATH.relative_to(RES)),
                          shadow="research/.p54_shadow/r1_*"),
               live_changed=(bnd.get("changed") or []))
    save(SUMMARY_PATH, out)
    print("summary", SUMMARY_PATH)
    return out


def stage_telegram():
    s = load(SUMMARY_PATH) or {}
    r2, r3, r4, r7 = s.get("req2") or {}, s.get("req3") or {}, s.get("req4") or {}, s.get("req7") or {}
    ph = r2.get("per_horizon") or {}
    rb = ((r2.get("baseline") or {}).get("rule_budget15") or {})
    arms = r4.get("arms") or {}
    pools = r3.get("pools") or {}
    T = ["<b>[변경적용 · 추가10요구 R1(전조·추격·메타AI·국면)]</b>",
         "· 라이브 수집기·예산·D70c·동결모델·실거래·운영원장 <b>무변경</b> · 승격·자동활성 <b>없음</b>",
         "· KRW 302종목 · OOS %s일 · 사건 %s건 · 순손익은 실측 호가·수수료 반영" % (
             _f((s.get("data") or {}).get("oos", {}).get("days"), 1), (s.get("data") or {}).get("oos", {}).get("events")),
         "", "<b>1) 전조 패턴(대조군 시간대응)</b>"]
    for h in ("60", "30", "15", "5"):
        d = ph.get(h) or {}
        T.append("· T−%s분: 포착 %s · 오탐 %s · 리드 %s분 · 매수여유 %s분 · 현행규칙 미포착 %s/%s" % (
            h, _p(d.get("capture")), _p(d.get("fpr")), _f(d.get("lead_actual_min"), 0),
            _f(d.get("buyable_remain_min"), 0), d.get("unique_vs_rule"), d.get("n_events_oos")))
    T += ["· 현행 규칙(15/일): 순손익 %s%%/건 · 재현율 %s · 사건 %s/%s" % (
        _f(rb.get("net_mean_pct")), _p(rb.get("recall")), rb.get("events_captured"), rb.get("events_evaluable")),
          "", "<b>2) 전조 vs 추격 필터(-1.82% 코호트)</b>"]
    for k, klab in (("p52_pool_497", "52차 497 알림 풀"), ("rule_budget15", "규칙 15/일")):
        v = pools.get(k) or {}
        T.append("· %s: %s → <b>%s</b>%%/건 · 추격 제거 %s건 · 놓친 급등 %s건 · 재현율 %s(유지 %s) · %s" % (
            klab, _f(v.get("before_net_mean_pct")), _f((v.get("after") or {}).get("net_mean_pct")),
            v.get("removed_chasing"), v.get("missed_surges"), _p(v.get("after_recall")),
            _p(v.get("recall_retention"), 0), v.get("verdict")))
    T += ["", "<b>3) 탐지기+메타(동일 OOS·동일 예산 15/일)</b>"]
    for k, lab in (("rule_only", "규칙만"), ("lightgbm_only", "LGBM만"), ("detector_meta", "탐지기+메타")):
        v = arms.get(k) or {}
        T.append("· %s: %s%%/건 · 합 %s%%p · 재현율 %s · 사건 %s · MDD %s%%p" % (
            lab, _f(v.get("net_mean_pct")), _f(v.get("net_sum_pct")), _p(v.get("recall")),
            v.get("events_captured"), _f((v.get("mdd") or {}).get("mdd_pp"))))
    T += ["", "<b>4) 국면(엄격 as-of) — 탐지기+메타</b>"]
    rows = ((r7.get("tables") or {}).get("detector_meta") or {}).get("rows") or []
    for d in ("btc", "turnover", "volatility"):
        rr = [x for x in rows if x.get("dim") == d and (x.get("alerts") or 0) > 0]
        if not rr:
            continue
        best = max(rr, key=lambda x: (x.get("net_mean_pct") if x.get("net_mean_pct") is not None else -99))
        worst = min(rr, key=lambda x: (x.get("net_mean_pct") if x.get("net_mean_pct") is not None else 99))
        T.append("· %s 최고 %s %s%%/건(%s건) · 최저 %s %s%%/건(%s건)" % (
            d, best.get("regime"), _f(best.get("net_mean_pct")), best.get("alerts"),
            worst.get("regime"), _f(worst.get("net_mean_pct")), worst.get("alerts")))
    ov = r7.get("overall") or {}
    T += ["· 전체 MDD %s%%p · 합 %s%%p · 재현율 %s" % (
        _f((ov.get("mdd") or {}).get("mdd_pp")), _f(ov.get("net_sum_pct")), _p(ov.get("recall"))),
          "", "<b>5) 승격</b>",
          "· %s · 관측 %s일/14 · 전진 가격확인 300건 미달 → <b>미승격</b>" % (r7.get("promotion"), _f((s.get("data") or {}).get("oos", {}).get("days"), 1)),
          "보고서: research/reports/gpt_extra10_r1_report_20261121.md"]
    text = "\n".join(T)
    cfg = load(TG_CONFIG) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if os.environ.get("P54_TG_DRY") == "1":
        print(text)
        return dict(sent=False, dry_run=True, text=text)
    if not tok or not chat:
        out = dict(sent=False, reason="no_config")
    else:
        import urllib.request
        data = json.dumps(dict(chat_id=chat, text=text, parse_mode="HTML",
                               disable_web_page_preview=True)).encode()
        req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                body = json.loads(resp.read().decode())
            out = dict(sent=bool(body.get("ok")), reason=None if body.get("ok") else str(body)[:200])
        except Exception as e:  # noqa: BLE001
            out = dict(sent=False, reason=type(e).__name__ + ": " + str(e)[:160])
    out["text"] = text
    save(TG_JSON, out)
    print(json.dumps({k: v for k, v in out.items() if k != "text"}, ensure_ascii=False))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True,
                    choices=["boundary", "prep", "req2", "req3", "req4", "req7", "summary", "report",
                             "telegram", "all"])
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    if args.stage in ("boundary", "all"):
        if not BOUNDARY_FIRST.exists():
            save(BOUNDARY_FIRST, snapshot("start"))
        save(BOUNDARY_JSON, snapshot("final"))
        print(json.dumps(boundary_compare(), ensure_ascii=False))
    P = None
    if args.stage in ("prep", "req2", "req3", "req4", "req7", "all"):
        P = stage_prep(force=args.force)
    if args.stage in ("req2", "all"):
        stage_req2(P)
    if args.stage in ("req3", "all"):
        stage_req3(P)
    if args.stage in ("req4", "all"):
        stage_req4(P)
    if args.stage in ("req7", "all"):
        stage_req7(P)
    if args.stage in ("summary", "all"):
        stage_summary()
    if args.stage in ("report", "all"):
        stage_report()
    if args.stage in ("telegram", "all"):
        stage_telegram()


if __name__ == "__main__":
    main()
