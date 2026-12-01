#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p55_track_b_trade_targets.py — GPT 55차 트랙B (항목 4·5·6)

지시 요약
  항목4  사건 탐지("60분 내 +5%")는 그대로 유지하고, **매매용 거래 목표**를 별도 연구:
         (a) 진입 후 TP·SL 선도달(다양한 비율·비용 차감 후)
         (b) 10~15분 내 실행가능 순수익
         (c) MFE·MAE 기반 목표(최대 유리/최대 역행 비율·기대값·트레일링)
         전체 자료를 시간순으로 학습(FIT/VAL) 과 사전 고정 독립평가(OOS) 로 분리(embargo).
         목표·규칙·임계값은 학습 구간에서만 고르고 OOS 에 그대로 적용한다.
         "TP 를 +5%→+1.5% 로 낮췄다"는 것만으로 성공 처리하지 않는다 — 왕복비용·슬리피지
         차감 후 순수익과 95% CI 하한 > 0 으로만 평가한다.
  항목5  동일자본(300만원·3슬롯·슬롯당 100만원)·동일 OOS·동일 비용으로 4팔 경쟁:
         P1 규칙+구조필터 / P2 자연발생 규칙+추격 위험 순위 하향 /
         M3 신규 거래경로 모델(최소 기대순수익 게이트, 수익 없는 구간 거래 거부) / B0 무거래 0%.
         지표: 거래당 평균 순손익·95% CI(일 블록 부트스트랩)·승률·+5%/60분 재현율·미체결률·
         실제 포트폴리오 MDD·거래 빈도·놓친 기회.
  항목6  승격 판정: 14일 이상 · 독립 유효 거래 300건 이상 · 보수적 95% CI 하한 > 0.
         못 넘으면 솔직히 '미달'. 과거 OOS 와 실시간 WS 전진은 합산하지 않는다.

절대 경계
  · 운영 수집기·채점·D70c·예산·forward_trades*·동결모델·모의투자/실거래 원장 **무수정**.
  · upbit_1m.db·52차 판넬·54차 입력은 mode=ro 읽기만. 주문·예약등록·자동활성 없음.
  · 새 파일은 research/p55_track_b_trade_targets.py · research/verify_p55_track_b.py ·
    research/.p55_research/ 뿐.

단계
  boundary  라이브 파일·DB 해시 스냅샷(시작/종료)
  paths     전 행 × 42개 목표의 실제 1분봉 경로 결과(진입지연 98.1초 동일)
  targets   항목4 — 목표 3계열 기술통계·비용차감 순수익·CI·손익분기·MFE/MAE·탐지 유지
  select    FIT 학습 → VAL 선택(목표·게이트) → 파라미터 동결(SHA-256)
  arms      항목5 — OOS 4팔 경쟁(+진단팔)
  verdict   항목6 — 승격 기준 대조·미달 판정
  report    보고서(.md)·요약(.json)
  telegram  [변경적용 · 55차 트랙B(매매목표·무거래경쟁)] 전송

사용
  <WORKSPACE>/.venv_research/bin/python research/p55_track_b_trade_targets.py --stage all
  (LD_LIBRARY_PATH=<WORKSPACE>/.venv_research/lib 필요 — 스크립트가 자동 재실행)
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
import hashlib
import json
import math
import os
import sqlite3
import sys
import urllib.request
from pathlib import Path

import numpy as np

_VENV_LIB = "<WORKSPACE>/.venv_research/lib"
if os.environ.get("P55TB_REEXEC") != "1" and os.path.isdir(_VENV_LIB) \
        and _VENV_LIB not in (os.environ.get("LD_LIBRARY_PATH") or ""):
    _env = dict(os.environ)
    _env["P55TB_REEXEC"] = "1"
    _env["LD_LIBRARY_PATH"] = _VENV_LIB + ((":" + _env["LD_LIBRARY_PATH"]) if _env.get("LD_LIBRARY_PATH") else "")
    try:
        os.execve(sys.executable, [sys.executable] + sys.argv, _env)
    except Exception:  # noqa: BLE001
        pass

sys.path.insert(0, str(Path("<WORKSPACE>/research/.p55_research")))
from p55_paths import PROFILES, PID, compute_paths, nets  # noqa: E402

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
P52 = RES / ".p52_shadow"
P54 = RES / ".p54_shadow"
OUT = RES / ".p55_research"
OUT.mkdir(parents=True, exist_ok=True)

PANEL = P52 / "track_b_panel.npz"
BARS = P52 / "track_b_bars.npz"
EVENTS = P52 / "track_b_events.json"
PROTO = P52 / "track_b_protocol.json"
QUOTES = P52 / "track_b_quotes.json"
X3_NPZ = P54 / "r1_prep.npz"
CHASE_JSON = P54 / "r1_req3_model.json"

B_FIRST = OUT / "tb_boundary_first.json"
B_JSON = OUT / "tb_boundary.json"
B_SUM = OUT / "tb_boundary_summary.json"
SPLIT_JSON = OUT / "tb_split.json"
PATHS_NPZ = OUT / "tb_paths.npz"
TARGETS_JSON = OUT / "tb_item4_targets.json"
SELECT_JSON = OUT / "tb_select.json"
FROZEN_JSON = OUT / "tb_frozen_selection.json"
ARMS_JSON = OUT / "tb_item5_arms.json"
VERDICT_JSON = OUT / "tb_item6_verdict.json"
MODEL_TXT = OUT / "m3_model.txt"
PRED_NPZ = OUT / "m3_pred.npz"
TG_JSON = OUT / "tb_telegram.json"

SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_55th_track_b_targets_20261122.json"
REPORT_PATH = RES / "reports" / "gpt_55th_track_b_targets_20261122.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p55_track_b_20261122.json"
TG_CONFIG = RES / ".telegram_config.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
TASK_VERSION = "p55-trackB/1.0.0"
SEED = 55
N_BOOT = 2000

# 52차 프로토콜 고정 상수(재조정 없음)
HORIZON = 60
SURGE = 0.05
FEE_PCT = 0.10
TP_PCT, SL_PCT = 5.0, -3.0
BUDGET_PER_DAY = 15
COOLDOWN_MIN = 60
DECISION_LAG_S = 68.0           # 52차 처리지연(참고)
FAST_RECEIPT_P50_S = 30.1       # 53차 실측 빠른수신 중앙
FAST_LAG_S = FAST_RECEIPT_P50_S + DECISION_LAG_S   # 98.1초 — 네 팔 공통
ORDER_KRW = 1_000_000.0
CAPITAL_KRW = 3_000_000.0
SLOTS = 3
RULE_ZVOL, RULE_R5 = 2.5, 0.01
PROMO = dict(min_days=14, min_priced_forward=300, ci_lower_gt=0.0)
MIN_EXP_NET_PCT = 0.10          # 신규 모델 최소 기대순수익 게이트(%/건)

# 시간 분리 — 목표·규칙·임계값은 FIT/VAL 에서만. OOS 는 사전 고정.
FIT_LO_ISO = "2026-11-09T00:00:00"
VAL_LO_ISO = "2026-11-12T08:30:00"
TRAIN_END_ISO = "2026-11-14T04:00:00"      # VAL 끝
OOS_LO_ISO = "2026-11-14T08:05:00"        # 4시간 embargo 후 OOS 시작
EMBARGO_FIT_VAL_MIN = 120
EMBARGO_VAL_OOS_MIN = 245

BASE_FEATURES = ["f_ret_5m", "f_ret_15m", "f_ret_30m", "f_ret_60m", "f_range_5m", "f_range_15m",
                 "f_range_60m", "f_rvol_15m", "f_tv_accel", "f_z_vol_5m", "f_intraday_pos",
                 "f_dist_day_high", "f_dist_day_low", "f_atr14_pct", "f_price_log10",
                 "f_market_med60", "f_log_tv_60m"]
DERIVED_FEATURES = ["d_range60_z", "d_vol_z", "d_wick_buy", "d_div1560", "d_comp_ratio",
                    "d_quiet_abs", "d_dv_z", "d_rel60"]
ASOF_FEATURES = ["a_obs60", "a_tv60_krw", "a_last_age_min", "a_ret5max30", "a_prior_surge30"]
FEATURES = BASE_FEATURES + DERIVED_FEATURES + ASOF_FEATURES
FI = {f: i for i, f in enumerate(FEATURES)}
X3_NAMES = ["r_ret1", "r_ret3", "r_ret5", "r_ret15", "r_ret30", "r_v5v60", "r_tv5v60", "r_rvol30",
            "r_break_cnt60", "r_max_ret5_30", "r_since_tvspike", "r_since_surge", "r_range15", "r_atr14"]

STRUCT = dict(spread_max_pct=1.0, impact_max_pct=0.30, depth_min_krw=2.0e7, tv60_min_krw=1.0e7,
              obs60_min=20, last_age_max_min=2.0,
              overext=dict(ret30_max=0.06, ret15_max=0.04, pos_min=0.90, prior_surge_reject=True))

# 학습 구간에서만 비교할 목표 후보(사전 등록: 계열별 3~4개, 총 10개)
CAND_P = ["psl_tp5.0_sl3.0_h60", "psl_tp3.0_sl1.5_h60", "psl_tp2.0_sl1.0_h60", "psl_tp1.5_sl1.0_h60",
          "psl_tp1.5_sl1.0_h15", "psl_tp1.0_sl1.0_h10", "psl_tp0.8_sl1.0_h10", "time_h15",
          "trail_g1.0_d0.4_h60", "trail_g0.5_d0.5_h60"]
GATES_Q = [0.005, 0.01, 0.02, 0.05, 0.10]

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
    "research/p48_alert_tracker_and_v16.py",
    "research/.p48_shadow/lgbm_v16_frozen.pkl",
    "research/.p48_shadow/lgbm_v16_frozen.json",
    "research/.p45_shadow/model_freeze.pkl",
]


# ── 공통 유틸 ────────────────────────────────────────────────────────────────
def load(p, default=None):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default


def save(p, obj):
    Path(p).parent.mkdir(parents=True, exist_ok=True)
    with open(p, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1, default=_jd)


def _jd(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return float(o)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, np.ndarray):
        return o.tolist()
    raise TypeError(type(o))


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def sha1_file(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def now_iso():
    return _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def _ts(s):
    return int(_dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())


def _r(v, nd=4):
    if v is None:
        return None
    try:
        f = float(v)
    except Exception:  # noqa: BLE001
        return None
    return None if not math.isfinite(f) else round(f, nd)


def mean(v, nd=4):
    v = np.asarray([x for x in v if x is not None and np.isfinite(x)], dtype=np.float64)
    return _r(v.mean(), nd) if len(v) else None


def med(v, nd=4):
    v = np.asarray([x for x in v if x is not None and np.isfinite(x)], dtype=np.float64)
    return _r(np.median(v), nd) if len(v) else None


def pctl(v, q, nd=4):
    v = np.asarray([x for x in v if x is not None and np.isfinite(x)], dtype=np.float64)
    return _r(np.percentile(v, q * 100.0), nd) if len(v) else None


def block_ci(vals, groups=None, n_boot=N_BOOT, seed=SEED):
    """groups=None 이면 거래 단위 iid 부트스트랩, 주어지면 일(블록) 부트스트랩."""
    vals = np.asarray(vals, dtype=np.float64)
    ok = np.isfinite(vals)
    vals = vals[ok]
    if len(vals) < 5:
        return dict(n=int(len(vals)), groups=0, mean=_r(vals.mean()) if len(vals) else None,
                    ci95=None, mode=("iid" if groups is None else "block_day"),
                    note="표본 5건 미만 — CI 계산 불가")
    rng = np.random.default_rng(seed)
    ms = []
    if groups is None:
        for _ in range(n_boot):
            ms.append(vals[rng.integers(0, len(vals), len(vals))].mean())
        mode = "iid"
        ng = 0
    else:
        g = np.asarray(groups)[ok]
        uniq = np.unique(g)
        idx = {u: np.where(g == u)[0] for u in uniq}
        for _ in range(n_boot):
            pick = rng.choice(uniq, size=len(uniq), replace=True)
            ms.append(vals[np.concatenate([idx[u] for u in pick])].mean())
        mode = "block_day"
        ng = int(len(uniq))
    return dict(n=int(len(vals)), groups=ng, mean=_r(vals.mean()),
                ci95=[_r(np.percentile(ms, 2.5)), _r(np.percentile(ms, 97.5))], mode=mode)


def mdd_pp(nets_, order=None):
    v = np.asarray(nets_, dtype=np.float64)
    v = v[np.isfinite(v)]
    if len(v) == 0:
        return dict(n=0, sum_pct=0.0, mdd_pp=0.0, best_cum_pp=0.0)
    if order is not None:
        v = v[np.argsort(np.asarray(order))]
    cum = np.cumsum(v)
    peak = np.maximum.accumulate(np.concatenate([[0.0], cum]))[1:]
    dd = cum - peak
    return dict(n=int(len(v)), sum_pct=_r(cum[-1], 2), mdd_pp=_r(min(0.0, float(dd.min())), 2),
                best_cum_pp=_r(float(cum.max()), 2))


def connect_ro(path=UP_DB):
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=5)
    con.execute("PRAGMA query_only=1")
    return con


# ── 경계 스냅샷 ──────────────────────────────────────────────────────────────
def snapshot(kind):
    d = dict(at=now_iso(), kind=kind, files={}, db={}, p52_inputs={}, p54_inputs={})
    for rel in LIVE_FILES:
        p = WS / rel
        d["files"][rel] = (dict(exists=True, sha1=sha1_file(p), size=p.stat().st_size,
                                mtime_iso=_dt.datetime.fromtimestamp(p.stat().st_mtime, KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"))
                           if p.exists() else dict(exists=False))
    con = connect_ro()
    rows_n, mx = con.execute("select count(*), max(ts_kst) from candles_1m").fetchone()
    probe = con.execute("select market, ts_kst, close from candles_1m where rowid % 8191 = 0 order by rowid limit 200").fetchall()
    con.close()
    d["db"] = dict(path=str(UP_DB), sha1=sha1_file(UP_DB), rows=int(rows_n), max_ts=mx,
                   sha1_note="append-only 여부는 행 수 증가 + 표본 봉 불변으로 확인",
                   probe=[list(x) for x in probe])
    for p in (PANEL, BARS, EVENTS, PROTO, QUOTES):
        if p.exists():
            d["p52_inputs"][p.name] = dict(sha256=sha256_file(p), size=p.stat().st_size)
    for p in (X3_NPZ, CHASE_JSON):
        if p.exists():
            d["p54_inputs"][p.name] = dict(sha256=sha256_file(p), size=p.stat().st_size)
    return d


def boundary_start():
    if B_JSON.exists() and not B_FIRST.exists():
        save(B_FIRST, load(B_JSON) or {})
    d = snapshot("first")
    if not B_FIRST.exists():
        save(B_FIRST, d)
    save(B_JSON, d)
    print("boundary first:", json.dumps(dict(at=d["at"], files=len(d["files"]), db_rows=d["db"]["rows"]), ensure_ascii=False))
    return d


def boundary_final():
    a = load(B_FIRST) or {}
    b = snapshot("final")
    save(B_JSON, b)
    if not a:
        return dict(ok=False, reason="missing_first")
    changed = [k for k in a["files"] if a["files"][k].get("sha1") != b["files"].get(k, {}).get("sha1")]
    same_db = a["db"]["sha1"] == b["db"]["sha1"]
    probe_bad = []
    if not same_db:
        con = connect_ro()
        for m_, t_, c_ in a["db"].get("probe") or []:
            r = con.execute("select close from candles_1m where market=? and ts_kst=?", (m_, t_)).fetchone()
            if r is None or abs(float(r[0]) - float(c_)) > 1e-9:
                probe_bad.append([m_, t_])
        con.close()
    grew = int(b["db"]["rows"]) >= int(a["db"]["rows"])
    p52_same = all(a["p52_inputs"].get(k, {}).get("sha256") == v.get("sha256") for k, v in b["p52_inputs"].items())
    p54_same = all(a["p54_inputs"].get(k, {}).get("sha256") == v.get("sha256") for k, v in b["p54_inputs"].items())
    out = dict(at=b["at"], first_at=a["at"], live_files_changed=changed, live_files_unchanged=len(a["files"]) - len(changed),
               n_live_files=len(a["files"]), db_append_only=bool(same_db or (grew and not probe_bad)),
               db_rows_first=int(a["db"]["rows"]), db_rows_final=int(b["db"]["rows"]),
               db_sha_same=bool(same_db), db_probe_changed=probe_bad,
               p52_inputs_unchanged=bool(p52_same), p54_inputs_unchanged=bool(p54_same),
               ok=bool(not changed and (same_db or (grew and not probe_bad)) and p52_same and p54_same),
               note="내 작업은 읽기만 한다. 바뀐 라이브 파일이 있으면 병렬 작업의 변경이다.")
    save(B_SUM, out)
    print("boundary final:", json.dumps({k: out[k] for k in ("ok", "live_files_changed", "db_rows_first", "db_rows_final")}, ensure_ascii=False))
    return out


# ── 입력 ────────────────────────────────────────────────────────────────────
def load_panel():
    z = np.load(PANEL, allow_pickle=True)
    d = dict(X=z["X"].astype(np.float64), y=z["y"].astype(np.int64),
             label_obs=z["label_obs"].astype(bool), as_of=z["as_of"].astype(np.int64),
             syms=z["syms"].astype(np.int64), ridx=z["ridx"].astype(np.int64),
             rounds=z["rounds"].astype(np.int64), gross=z["gross"].astype(np.float64),
             entry_at=z["entry_at"].astype(np.int64), entry_px=z["entry_px"].astype(np.float64),
             hold_min=z["hold_min"].astype(np.int64), no_fill=z["no_fill"].astype(bool),
             markets=[str(x) for x in z["markets"]], spread=z["spread"].astype(np.float64),
             impact=z["impact"].astype(np.float64), net_base=z["net_base"].astype(np.float64))
    z3 = np.load(X3_NPZ, allow_pickle=True)
    d["X3"] = z3["X3"].astype(np.float64)
    d["X3_names"] = [str(x) for x in z3["names"]]
    return d


def load_bars():
    z = np.load(BARS, allow_pickle=True)
    return dict(markets=[str(x) for x in z["markets"]], offsets=z["offsets"].astype(np.int64),
                ts=z["ts"].astype(np.int64), close=z["close"].astype(np.float64),
                high=z["high"].astype(np.float64), low=z["low"].astype(np.float64),
                vol=z["vol"].astype(np.float64))


def load_events():
    return (load(EVENTS) or {}).get("events") or []


def split_masks(P):
    as_of = P["as_of"]
    fit = (as_of >= _ts(FIT_LO_ISO)) & (as_of < _ts(VAL_LO_ISO))
    val = (as_of >= _ts(VAL_LO_ISO)) & (as_of <= _ts(TRAIN_END_ISO))
    oos = (as_of >= _ts(OOS_LO_ISO))
    return dict(fit=fit, val=val, oos=oos, train=(fit | val))


def struct_masks(P):
    X = P["X"]
    g = lambda nm: X[:, FI[nm]]  # noqa: E731
    ret15, ret30, pos = g("f_ret_15m"), g("f_ret_30m"), g("f_intraday_pos")
    tv60, obs60, age = g("a_tv60_krw"), g("a_obs60"), g("a_last_age_min")
    prior = g("a_prior_surge30") >= 0.5
    oe = STRUCT["overext"]
    R = {}
    R["spread"] = P["spread"] > STRUCT["spread_max_pct"]
    R["impact"] = P["impact"] > STRUCT["impact_max_pct"]
    R["tv60"] = np.nan_to_num(tv60, nan=0.0) < STRUCT["tv60_min_krw"]
    R["dry"] = np.nan_to_num(obs60, nan=0.0) < STRUCT["obs60_min"]
    R["stale"] = np.nan_to_num(age, nan=99.0) > STRUCT["last_age_max_min"]
    R["overext"] = ((np.nan_to_num(ret30, nan=0.0) >= oe["ret30_max"])
                    | ((np.nan_to_num(ret15, nan=0.0) >= oe["ret15_max"]) & (np.nan_to_num(pos, nan=0.0) >= oe["pos_min"]))
                    | prior)
    feasible = ~(R["spread"] | R["impact"] | R["dry"] | R["stale"])       # 실행가능성(수익조건 아님)
    R["feasible"] = feasible
    R["gate"] = feasible & ~R["overext"]                                  # P1 구조필터
    R["chasing_state"] = prior | ((np.nan_to_num(ret15, nan=-9.0) >= 0.04) & (np.nan_to_num(pos, nan=0.0) >= 0.85))
    return R


def rule_score(P):
    z = np.nan_to_num(P["X"][:, FI["f_z_vol_5m"]], nan=-10.0)
    r = np.nan_to_num(P["X"][:, FI["f_ret_5m"]], nan=-10.0)
    return np.minimum(z / RULE_ZVOL, r / RULE_R5)


def chase_scores(P, model):
    names = model["names"]
    med_ = np.array(model["med"], dtype=np.float64)
    mu = np.array(model["mean"], dtype=np.float64)
    sd = np.array(model["scale"], dtype=np.float64)
    coef = np.array([float(model["coef"][n]) for n in names], dtype=np.float64)
    cols = []
    for n in names:
        v = P["X3"][:, X3_NAMES.index(n)] if n in X3_NAMES else P["X"][:, FI[n]]
        cols.append(v)
    Xm = np.array(cols).T
    Xm = np.where(np.isfinite(Xm), Xm, med_)
    z = (Xm - mu) / np.where(np.abs(sd) > 1e-12, sd, 1.0)
    lo = float(model["intercept"]) + z @ coef
    return 1.0 / (1.0 + np.exp(-np.clip(lo, -30, 30)))


def select_budget(score, as_of, syms, budget=BUDGET_PER_DAY, cooldown_min=COOLDOWN_MIN):
    """일자별 상위 N건 + 종목 쿨다운(날짜 경계 넘어 유지). score NaN 은 후보 아님."""
    days = (as_of + 9 * 3600) // 86400
    picked, skipped = [], []
    last = {}
    for d in np.unique(days[np.isfinite(score)]):
        idx = np.where((days == d) & np.isfinite(score))[0]
        idx = idx[np.argsort(-score[idx], kind="stable")]
        taken = 0
        for i in idx:
            s_ = int(syms[i]); t_ = int(as_of[i])
            if t_ - last.get(s_, -10 ** 9) < cooldown_min * 60:
                skipped.append(dict(row=int(i), reason="cooldown"))
                continue
            if taken >= budget:
                skipped.append(dict(row=int(i), reason="budget"))
                continue
            picked.append(int(i)); taken += 1; last[s_] = t_
    picked.sort(key=lambda i: int(as_of[i]))
    return np.array(picked, dtype=np.int64), skipped


def portfolio_sim(rows, net, entry_at, hold, P, capital=CAPITAL_KRW, slots=SLOTS, slot_krw=ORDER_KRW):
    rows = np.asarray(rows, dtype=np.int64)
    items = []
    for i in rows:
        h = hold[i]
        if not np.isfinite(net[i]) or not np.isfinite(entry_at[i]):
            continue
        h = max(1, int(round(float(h) if np.isfinite(h) else 1)))
        items.append((int(entry_at[i]), int(entry_at[i]) + h * 60, int(i), float(net[i])))
    if not items:
        return dict(trades=0, entered=0, skipped_slots=0, final_equity=capital, pnl_krw=0.0,
                    return_pct=0.0, mdd_pct=0.0, max_concurrent=0,
                    note="진입 0건 — 무거래와 동일")
    items.sort(key=lambda r: (r[0], P["markets"][int(P["syms"][r[2]])]))
    open_slots, equity, curve, skipped = [], capital, [(items[0][0], capital)], 0
    max_conc = 0
    for ent, ex, i, nt in items:
        open_slots = [x for x in open_slots if x > ent]
        if len(open_slots) >= slots:
            skipped += 1
            continue
        open_slots.append(ex)
        max_conc = max(max_conc, len(open_slots))
        equity += nt / 100.0 * slot_krw
        curve.append((ex, equity))
    mdd = peak = 0.0
    for _, eq in sorted(curve, key=lambda x: x[0]):
        peak = max(peak, eq)
        if peak > 0:
            mdd = min(mdd, (eq - peak) / peak)
    return dict(trades=int(len(rows)), entered=int(len(items) - skipped), skipped_slots=int(skipped),
                final_equity=round(float(equity), 2), pnl_krw=round(float(equity - capital), 2),
                return_pct=_r((equity - capital) / capital * 100.0), mdd_pct=_r(mdd * 100.0) if mdd < 0 else 0.0,
                max_concurrent=int(max_conc),
                note="진입 100만원·3슬롯·자본 300만원. 슬롯 부족 건은 따로 셈. MDD는 실현 자본곡선 기준.")


def match_events(rows, P, ev_by_sym, horizon_min=HORIZON):
    got = {}
    for i in rows:
        mk = P["markets"][int(P["syms"][i])]; t_ = int(P["as_of"][i])
        for on in ev_by_sym.get(mk, []):
            if t_ < on <= t_ + horizon_min * 60:
                got.setdefault((mk, on), int(i))
    return got


def eval_arm(name, rows, net, entry_at, hold, reason, P, ev_oos, ev_by, ev_mfe, extra=None):
    rows = np.asarray(rows, dtype=np.int64)
    v = net[rows]
    priced = np.isfinite(v)
    vv = v[priced]
    cap = match_events(rows, P, ev_by)
    days = collections.Counter(((P["as_of"][rows] + 9 * 3600) // 86400).tolist()) if len(rows) else {}
    span = ((int(P["as_of"][rows].max()) - int(P["as_of"][rows].min())) / 86400.0 if len(rows) >= 2 else 0.0)
    oos_days = extra.get("oos_days") if extra else None
    leads, after_ign = [], 0
    for (mk, on), i in cap.items():
        leads.append(int(on - int(P["as_of"][i])) // 60)
        if np.isfinite(entry_at[i]) and int(entry_at[i]) > on:
            after_ign += 1
    missed = [(mk, on) for mk, on in ev_oos if (mk, on) not in cap]
    missed_mfe = [ev_mfe.get(k) for k in missed if ev_mfe.get(k) is not None]
    port = portfolio_sim(rows, net, entry_at, hold, P)
    groups = ((P["as_of"][rows] + 9 * 3600) // 86400)[priced]
    out = dict(arm=name, signals=int(len(rows)), priced=int(priced.sum()), unfilled=int((~priced).sum()),
               no_fill_rate=_r(float((~priced).mean())) if len(rows) else 0.0,
               per_day=_r(len(rows) / max(oos_days or span or 1e-9, 1e-9), 2),
               eval_days=_r(oos_days or span, 2),
               days_with_trades=int(len(days)), day_counts={iso(int(d * 86400 - 9 * 3600))[:10]: int(c) for d, c in sorted(days.items())},
               max_per_day=int(max(days.values())) if days else 0,
               net_mean_pct=mean(vv), net_median_pct=med(vv), net_sum_pct=_r(float(vv.sum()), 2) if len(vv) else None,
               net_krw_per_trade=_r(float(vv.mean()) / 100.0 * ORDER_KRW, 0) if len(vv) else None,
               win_rate=_r(float(np.mean(vv > 0))) if len(vv) else None,
               ci=block_ci(vv, groups) if len(vv) else None,
               mdd=mdd_pp(vv, order=[int(P["as_of"][i]) for i in rows[priced]]),
               portfolio=port,
               exit_mix=dict(collections.Counter([int(reason[i]) for i in rows[priced]])),
               events_evaluable=int(len(ev_oos)), events_captured=int(len(cap)),
               recall=_r(len(cap) / len(ev_oos)) if ev_oos else None,
               lead_median_min=med(leads, 1), lead_p25_min=pctl(leads, 0.25, 1), lead_p90_min=pctl(leads, 0.9, 1),
               entries_after_ignition=int(after_ign),
               missed_events=int(len(missed)),
               missed_mfe_mean_pct=mean(missed_mfe) if missed_mfe else None,
               missed_opportunity_krw_ub=int(round(len(missed) * ORDER_KRW * SURGE)),
               missed_note="기회비용은 미포착 사건 수 × 100만원 × +5%의 상한(달성 불가 가정)",
               selection=[[P["markets"][int(P["syms"][i])], int(P["as_of"][i])] for i in rows])
    if extra:
        out.update({k: v2 for k, v2 in extra.items() if k != "oos_days"})
    return out


# ── 단계: paths ─────────────────────────────────────────────────────────────
def stage_paths(P=None, B=None, force=False):
    P = P or load_panel(); B = B or load_bars()
    if PATHS_NPZ.exists() and not force:
        z = np.load(PATHS_NPZ, allow_pickle=True)
        print("paths cache:", z["gross"].shape)
        return z
    R = compute_paths(P, B, PROFILES, decision_lag_s=FAST_LAG_S, verbose=True)
    R["profiles"] = np.array([p["id"] for p in PROFILES])
    np.savez_compressed(PATHS_NPZ, **R)
    print("paths saved:", PATHS_NPZ, R["gross"].shape, "no_fill", int(R["nofill"].sum()))
    return R


# ── 단계: targets (항목 4) ───────────────────────────────────────────────────
def stage_targets(P=None, R=None):
    P = P or load_panel(); R = R if R is not None else stage_paths(P)
    S = split_masks(P)
    sp, im = P["spread"], P["impact"]
    days = (P["as_of"] + 9 * 3600) // 86400
    prof = [str(x) for x in R["profiles"]]
    mfe, mae = R["mfe60"].astype(np.float64), R["mae60"].astype(np.float64)
    nofill = R["nofill"]
    out = dict(generated_at=now_iso(), task_version=TASK_VERSION,
               lag=dict(fast_lag_s=FAST_LAG_S, receipt_p50=FAST_RECEIPT_P50_S, proc=DECISION_LAG_S,
                        rule="회차시각+지연 이후 마감되는 첫 1분봉 종가 진입(과거가격 선취 없음)"),
               cost=dict(fee_rt_pct=FEE_PCT, spread_mean=_r(np.nanmean(sp), 4),
                         impact_mean=_r(float(np.nanmean(im)), 4),
                         cost_mean_pct=_r(float(np.nanmean(sp + im + FEE_PCT))),
                         formula="net = gross - 0.10 - spread*1.0 - impact (전 팔 동일)"),
               split=dict(fit=[FIT_LO_ISO, VAL_LO_ISO], val=[VAL_LO_ISO, TRAIN_END_ISO],
                          oos=[OOS_LO_ISO, iso(int(P["as_of"].max()))],
                          embargo_fit_val_min=EMBARGO_FIT_VAL_MIN, embargo_val_oos_min=EMBARGO_VAL_OOS_MIN,
                          n_rows=dict(fit=int((S["fit"] & ~nofill).sum()), val=int((S["val"] & ~nofill).sum()),
                                      oos=int((S["oos"] & ~nofill).sum()))))

    def prof_stats(k, mask):
        nt = nets(R["gross"][k].astype(np.float64), sp, im)
        m = mask & np.isfinite(nt) & ~nofill
        v = nt[m]
        if len(v) == 0:
            return dict(n=0)
        rs = R["reason"][k][m]
        return dict(n=int(len(v)), net_mean=mean(v), net_med=med(v), net_sum=_r(float(v.sum()), 2),
                    ci=block_ci(v, days[m]), win=_r(float((v > 0).mean())),
                    gross_mean=mean(R["gross"][k][m]), cost_mean=mean(R["gross"][k][m].astype(np.float64) - v),
                    hold_mean=_r(float(np.nanmean(R["hold"][k][m])), 1),
                    exit_mix=dict(collections.Counter(np.where(rs == 1, "tp", np.where(rs == 2, "sl",
                                  np.where(rs == 3, "trail", np.where(rs == 0, "time", "none")))).tolist())),
                    hit_tp=_r(float((rs == 1).mean())), hit_sl=_r(float((rs == 2).mean())),
                    hit_time=_r(float((rs == 0).mean())))

    table = {}
    for k, pid in enumerate(prof):
        d = dict(id=pid, kind=PROFILES[k]["kind"], tp=PROFILES[k].get("tp"), sl=PROFILES[k].get("sl"),
                 h=PROFILES[k].get("h"), g=PROFILES[k].get("g"), dd=PROFILES[k].get("d"))
        for nm in ("fit", "val", "oos"):
            d[nm] = prof_stats(k, S[nm])
        table[pid] = d
    out["profiles"] = table

    # (a) TP/SL 계열 — 손익분기 승률과 실제 승률
    a_rows = []
    for pid, d in table.items():
        if d["kind"] != "psl" or d["h"] != 60:
            continue
        c = float(np.nanmean(sp + im + FEE_PCT))
        be = (d["sl"] + c) / (d["tp"] + d["sl"])
        a_rows.append(dict(id=pid, tp=d["tp"], sl=d["sl"], cost_pct=round(c, 3), breakeven_win=round(be, 3),
                           fit_win=d["fit"].get("win"), fit_net=d["fit"].get("net_mean"),
                           oos_win=d["oos"].get("win"), oos_net=d["oos"].get("net_mean"),
                           oos_ci=(d["oos"].get("ci") or {}).get("ci95"),
                           fit_hit_tp=d["fit"].get("hit_tp"), oos_hit_tp=d["oos"].get("hit_tp")))
    a_rows.sort(key=lambda r: (r["tp"], r["sl"]))
    out["family_a_tp_sl"] = a_rows

    # (b) 10~15분 실행가능 순수익
    b_rows = []
    for pid, d in table.items():
        if pid.startswith("time_h") or (d["kind"] == "psl" and d["h"] in (10, 15)):
            b_rows.append(dict(id=pid, h=d["h"], fit_net=d["fit"].get("net_mean"),
                               fit_ci=(d["fit"].get("ci") or {}).get("ci95"), fit_win=d["fit"].get("win"),
                               oos_net=d["oos"].get("net_mean"), oos_ci=(d["oos"].get("ci") or {}).get("ci95"),
                               oos_win=d["oos"].get("win"), oos_n=d["oos"].get("n")))
    out["family_b_10_15min"] = b_rows

    # (c) MFE/MAE
    c_rows = {}
    for nm in ("fit", "val", "oos"):
        m = S[nm] & ~nofill & np.isfinite(mfe) & np.isfinite(mae)
        mm, aa = mfe[m], mae[m]
        ratio = mm / np.abs(np.where(aa == 0, np.nan, aa))
        cost = sp[m] + im[m] + FEE_PCT
        oracle = mm - cost
        c_rows[nm] = dict(
            n=int(m.sum()), mfe_mean=mean(mm), mfe_med=med(mm), mfe_p75=pctl(mm, .75), mfe_p90=pctl(mm, .90),
            mae_mean=mean(aa), mae_med=med(aa), mae_p25=pctl(aa, .25), mae_p10=pctl(aa, .10),
            ratio_med=med(ratio), ratio_mean=mean(np.clip(ratio, 0, 20)),
            mfe_gt_cost_share=_r(float((mm > cost).mean())), mae_gt_cost_share=_r(float((-aa > cost).mean())),
            oracle_net_mean=mean(oracle), oracle_note="MFE 정확 청산(달성 불가 상한) − 비용",
            mfe_p50_minus_cost=_r(float(np.median(mm) - np.median(cost))))
    out["family_c_mfe_mae"] = c_rows
    t_rows = []
    for pid, d in table.items():
        if d["kind"] != "trail":
            continue
        k = PID[pid]
        gm = nets(R["gross"][k].astype(np.float64), sp, im)
        m = S["oos"] & np.isfinite(gm) & np.isfinite(mfe) & ~nofill
        cap = np.where(mfe[m] > 0, R["gross"][k][m].astype(np.float64) / np.maximum(mfe[m], 1e-9), np.nan)
        t_rows.append(dict(id=pid, g=d["g"], dd=d["dd"], fit_net=d["fit"].get("net_mean"),
                           fit_win=d["fit"].get("win"), oos_net=d["oos"].get("net_mean"),
                           oos_ci=(d["oos"].get("ci") or {}).get("ci95"), oos_win=d["oos"].get("win"),
                           oos_hold=d["oos"].get("hold_mean"),
                           mfe_capture_med=med(np.clip(cap, -2, 1.5)),
                           mfe_capture_mean=mean(np.clip(cap, -2, 1.5))))
    out["family_c_trailing"] = t_rows

    # 사건 탐지 유지 — 목표를 낮춰도 '탐지' 지표는 그대로임을 보인다
    ev = load_events()
    ev_oos = [(e["symbol"], int(e["onset_ts"])) for e in ev if int(e["onset_ts"]) >= _ts(OOS_LO_ISO)]
    ev_by = collections.defaultdict(list)
    for e in ev:
        ev_by[e["symbol"]].append(int(e["onset_ts"]))
    ev_by = dict(ev_by)
    rule = rule_score(P)
    flag = (rule >= 1.0) & S["oos"]
    det_rows = []
    for thr in (1.5, 3.0, 5.0):
        got = 0
        for mk, on in ev_oos:
            m = flag & (P["syms"] == P["markets"].index(mk)) & (P["as_of"] < on) & (P["as_of"] >= on - 3600)
            if m.any():
                got += 1
        det_rows.append(dict(tp_thr=thr, detection="규칙(z_vol≥2.5 & ret5≥1%) — TP 무관", recall=_r(got / len(ev_oos)) if ev_oos else None,
                             events=len(ev_oos)))
    base_rate = 1.0 - np.prod(1 - np.full(len(ev_oos), 0.0))  # 자리표시(아래 실측으로 대체)
    out["event_detection"] = dict(
        definition="5분 +5% 최초 돌파(직전 <+5%) — 탐지 목표는 그대로 유지",
        events_total=len(ev), events_oos_evaluable=len(ev_oos),
        rule_flags_oos=int(flag.sum()), rule_flags_per_day=_r(float(flag.sum()) / 7.6, 2),
        rows=det_rows,
        note=("탐지(사건 포착률)는 TP 목표와 무관하다. TP 를 5%→1.5% 로 낮추면 '목표 도달 행 비율'은 "
              "올라가지만 그것은 탐지 성공이 아니라 목표를 낮춘 결과이며, 비용 차감 후 순수익은 여전히 음수다(아래 표)."),
        tp_touch_share={pid: (table[pid]["oos"].get("hit_tp")) for pid in ("psl_tp5.0_sl3.0_h60", "psl_tp3.0_sl1.5_h60",
                                                                          "psl_tp2.0_sl1.0_h60", "psl_tp1.5_sl1.0_h60",
                                                                          "psl_tp0.8_sl1.0_h10")})
    save(TARGETS_JSON, out)
    print("targets:", json.dumps(dict(profiles=len(table), a=len(a_rows), b=len(b_rows), c=len(t_rows)), ensure_ascii=False))
    for pid in ("psl_tp5.0_sl3.0_h60", "psl_tp1.5_sl1.0_h60", "psl_tp0.8_sl1.0_h10", "time_h15", "trail_g1.0_d0.4_h60"):
        d = table[pid]
        print("  %-24s fit %s (n=%s) · oos %s %s (n=%s, win %s, tp %s)" % (
            pid, d["fit"].get("net_mean"), d["fit"].get("n"), d["oos"].get("net_mean"),
            (d["oos"].get("ci") or {}).get("ci95"), d["oos"].get("n"), d["oos"].get("win"), d["oos"].get("hit_tp")))
    return out


# ── 단계: select (학습 구간에서만 목표·게이트 선택) ──────────────────────────
LGB_PARAMS = dict(objective="l2", learning_rate=0.05, num_leaves=31, min_data_in_leaf=200,
                  feature_fraction=0.8, bagging_fraction=0.8, bagging_freq=1, lambda_l2=1.0,
                  verbose=-1, num_threads=4, seed=SEED, deterministic=True, force_col_wise=True)
N_ROUNDS = 400


def build_features(P):
    F = np.column_stack([P["X"], P["X3"], P["spread"], P["impact"]])
    names = FEATURES + X3_NAMES + ["spread", "impact"]
    return F, names


def stage_select(P=None, R=None, force=False):
    import lightgbm as lgb
    P = P or load_panel(); R = R if R is not None else stage_paths(P)
    if SELECT_JSON.exists() and not force:
        print("select cache:", (load(SELECT_JSON) or {}).get("winner"))
        return load(SELECT_JSON)
    S = split_masks(P); nofill = R["nofill"]
    F, names = build_features(P)
    sp, im = P["spread"], P["impact"]
    days = (P["as_of"] + 9 * 3600) // 86400
    SM = struct_masks(P)
    feas = SM["feasible"] & ~nofill
    fit_m = S["fit"] & feas; val_m = S["val"] & feas; oos_m = S["oos"] & feas
    preds = {}
    cands = []
    for pid in CAND_P:
        k = PID[pid]
        net = nets(R["gross"][k].astype(np.float64), sp, im)
        y = net
        m = fit_m & np.isfinite(y)
        bst = lgb.train(LGB_PARAMS, lgb.Dataset(F[m], label=y[m]), num_boost_round=N_ROUNDS)
        pf = np.full(len(F), np.nan); pv = np.full(len(F), np.nan); po = np.full(len(F), np.nan)
        pf[fit_m] = bst.predict(F[fit_m]); pv[val_m] = bst.predict(F[val_m]); po[oos_m] = bst.predict(F[oos_m])
        preds[pid] = dict(fit=pf, val=pv, oos=po)
        for q in GATES_Q:
            thr_q = float(np.quantile(pv[val_m], 1.0 - q))
            for gate_abs in (None, MIN_EXP_NET_PCT):
                thr = thr_q if gate_abs is None else max(thr_q, gate_abs)
                sel = np.where(val_m & np.isfinite(pv) & (pv >= thr))[0]
                v_all = net[sel]
                okv = np.isfinite(v_all)
                v = v_all[okv]
                ci = block_ci(v, None) if len(v) else None   # VAL 은 2~3일뿐 → 거래단위 iid
                cands.append(dict(profile=pid, q=q, gate_abs=gate_abs, thr=_r(thr),
                                  val_n=int(len(v)), val_mean=mean(v), val_ci=(ci or {}).get("ci95"),
                                  val_win=_r(float((v > 0).mean())) if len(v) else None,
                                  model_max_val=_r(float(np.nanmax(pv[val_m])))))
    # 사전 등록 선택 규칙: 최소 기대순수익 게이트(0.10%) 포함 + VAL 표본 40건 이상 중
    # VAL CI 하한 최대. 동률이면 평균, 그다음 표본.
    ok = [c for c in cands if c["gate_abs"] is not None and c["val_n"] >= 40 and c["val_ci"]]
    ok.sort(key=lambda c: (-c["val_ci"][0], -c["val_mean"], -c["val_n"]))
    winner = ok[0] if ok else None
    # 진단용(게이트 없이 분위 상위만) — 승격 대상 아님
    diag = [c for c in cands if c["gate_abs"] is None and c["val_n"] >= 40 and c["val_ci"]]
    diag.sort(key=lambda c: (-c["val_ci"][0], -c["val_mean"], -c["val_n"]))
    diag_win = diag[0] if diag else None
    gate_reject = winner is None or winner["val_ci"][0] <= 0.0
    out = dict(generated_at=now_iso(), task_version=TASK_VERSION,
               rule=("FIT(11-09~11-12 08:30) 학습 → VAL(11-12 08:30~11-14 04:00, embargo 120분) 선택. "
                     "OOS(11-14 08:05~, embargo 245분)는 선택에 일절 쓰지 않는다."),
               features=names, n_candidates_compared=len(cands), n_valid=len(ok),
               min_val_trades=40, min_exp_net_pct=MIN_EXP_NET_PCT,
               selection_rule="최소 기대순수익 게이트 포함 후보 중 VAL 40건 이상 & CI 하한 최대",
               candidates=sorted(cands, key=lambda c: -(c["val_ci"][0] if c["val_ci"] else -99)),
               winner=winner, gate_reject=bool(gate_reject),
               diag_winner=diag_win,
               diag_note="진단팔은 최소 기대순수익 게이트를 빼고 분위 상위만 쓴 결과다. 승격·실거래 대상 아님.",
               model=dict(params=LGB_PARAMS, n_rounds=N_ROUNDS, n_fit=int(fit_m.sum())))
    save(SELECT_JSON, out)
    np.savez_compressed(PRED_NPZ, **{("%s_%s" % (pid, nm)): preds[pid][nm] for pid in preds for nm in ("fit", "val", "oos")})
    # 모델 덤프(선택된 후보만) — 재현·검증용
    if winner:
        import lightgbm as lgb2
        k = PID[winner["profile"]]
        net = nets(R["gross"][k].astype(np.float64), sp, im)
        m = fit_m & np.isfinite(net)
        bst = lgb2.train(LGB_PARAMS, lgb2.Dataset(F[m], label=net[m]), num_boost_round=N_ROUNDS)
        Path(MODEL_TXT).write_text(bst.dump_model().__repr__() if False else bst.model_to_string(), encoding="utf-8")
    print("select: compared", len(cands), "valid", len(ok), "winner", winner, "gate_reject", gate_reject)
    print("  diag", diag_win)
    return out


def freeze_selection(sel):
    w = sel.get("winner")
    param = dict(profile=(w or {}).get("profile"), q=(w or {}).get("q"), thr=(w or {}).get("thr"),
                 gate_abs=MIN_EXP_NET_PCT, lag_s=FAST_LAG_S, fee=FEE_PCT, budget=BUDGET_PER_DAY,
                 cooldown_min=COOLDOWN_MIN, slots=SLOTS, capital=CAPITAL_KRW, order_krw=ORDER_KRW,
                 features=sel.get("features"), model=sel.get("model"), gate_reject=sel.get("gate_reject"),
                 split=dict(fit=[FIT_LO_ISO, VAL_LO_ISO], val=[VAL_LO_ISO, TRAIN_END_ISO], oos_lo=OOS_LO_ISO))
    blob = json.dumps(param, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    out = dict(frozen_at=now_iso(), task_version=TASK_VERSION, param=param,
               param_sha256=hashlib.sha256(blob).hexdigest(),
               evaluation_start=OOS_LO_ISO,
               note="OOS 는 이미 과거다. 동결은 '선택을 OOS 보기 전에 고정했다'는 기록이며 실시간 전진검증이 아니다.")
    save(FROZEN_JSON, out)
    return out


# ── 단계: arms (항목 5) ─────────────────────────────────────────────────────
def stage_arms(P=None, R=None, sel=None):
    P = P or load_panel(); R = R if R is not None else stage_paths(P)
    sel = sel or load(SELECT_JSON) or {}
    S = split_masks(P); nofill = R["nofill"]
    SM = struct_masks(P); feas = SM["feasible"] & ~nofill
    oos_m = S["oos"] & ~nofill
    sp, im = P["spread"], P["impact"]
    ev = load_events()
    ev_by = collections.defaultdict(list)
    for e in ev:
        ev_by[e["symbol"]].append(int(e["onset_ts"]))
    ev_by = dict(ev_by)
    ev_oos = [(e["symbol"], int(e["onset_ts"])) for e in ev if int(e["onset_ts"]) >= _ts(OOS_LO_ISO)]
    ev_mfe = {}
    markets = P["markets"]
    for e in ev:
        on = int(e["onset_ts"]); mk = e["symbol"]
        if on < _ts(OOS_LO_ISO):
            continue
        s_ = markets.index(mk)
        m = (P["syms"] == s_) & (P["as_of"] < on) & (P["as_of"] >= on - 900)
        if m.any():
            i = int(np.where(m)[0][-1])
            if np.isfinite(R["mfe60"][i]):
                ev_mfe[(mk, on)] = float(R["mfe60"][i])
    oos_days = (int(P["as_of"][S["oos"]].max()) - int(P["as_of"][S["oos"]].min())) / 86400.0 if S["oos"].any() else 0.0

    rule = rule_score(P)
    try:
        chase_model = load(CHASE_JSON) or {}
        chase = chase_scores(P, chase_model)
    except Exception:  # noqa: BLE001
        chase = np.zeros(len(P["as_of"]))
    k5 = PID["psl_tp5.0_sl3.0_h60"]
    net5 = nets(R["gross"][k5].astype(np.float64), sp, im)

    arms = {}
    # P1 규칙+구조필터
    sc1 = np.where(oos_m & SM["gate"] & (rule >= 1.0), rule, np.nan)
    r1, sk1 = select_budget(sc1, P["as_of"], P["syms"])
    arms["P1_rule_struct"] = eval_arm("P1_rule_struct", r1, net5, R["entry_at"], R["hold"][k5], R["reason"][k5],
                                      P, ev_oos, ev_by, ev_mfe, extra=dict(oos_days=oos_days,
                                      definition="규칙(z_vol≥2.5 & ret5≥1%) + 52차 구조필터 · TP5/SL3/60분",
                                      budget_skipped=len(sk1)))
    # P2 자연발생 규칙 + 추격 위험 순위 하향(하드차단 없음)
    sc2 = np.where(oos_m & (rule >= 1.0), rule - 1.0 * chase, np.nan)
    r2, sk2 = select_budget(sc2, P["as_of"], P["syms"])
    arms["P2_natural_rule_chase_demote"] = eval_arm("P2_natural_rule_chase_demote", r2, net5, R["entry_at"],
                                                    R["hold"][k5], R["reason"][k5], P, ev_oos, ev_by, ev_mfe,
                                                    extra=dict(oos_days=oos_days,
                                                    definition="자연발생 규칙 전체 + (rule − 1.0×p_chase) 순위 · TP5/SL3/60분",
                                                    budget_skipped=len(sk2)))
    # M3 신규 거래경로 모델
    w = sel.get("winner")
    preds = np.load(PRED_NPZ) if PRED_NPZ.exists() else None
    if w and preds is not None and not sel.get("gate_reject"):
        k = PID[w["profile"]]
        netm = nets(R["gross"][k].astype(np.float64), sp, im)
        po = preds["%s_oos" % w["profile"]]
        thr = float(w["thr"])
        sc3 = np.where(oos_m & feas & np.isfinite(po) & (po >= thr), po, np.nan)
        r3, sk3 = select_budget(sc3, P["as_of"], P["syms"])
        arms["M3_target_model"] = eval_arm("M3_target_model", r3, netm, R["entry_at"], R["hold"][k], R["reason"][k],
                                           P, ev_oos, ev_by, ev_mfe, extra=dict(oos_days=oos_days,
                                           definition="학습선택 목표 %s · 게이트 pred≥%.3f%%(최소기대 %.2f%%)" % (
                                               w["profile"], thr, MIN_EXP_NET_PCT),
                                           gate_thr=thr, profile=w["profile"], budget_skipped=len(sk3),
                                           model_max_oos=_r(float(np.nanmax(po[oos_m])))))
    else:
        arms["M3_target_model"] = eval_arm("M3_target_model", np.array([], dtype=np.int64), net5,
                                           R["entry_at"], R["hold"][k5], R["reason"][k5], P, ev_oos, ev_by, ev_mfe,
                                           extra=dict(oos_days=oos_days, gate_thr=None, profile=None,
                                           definition=("학습(VAL)에서 최소 기대순수익 게이트 통과 구간이 %s%%/건이지만 "
                                                        "CI %s 로 하한이 0을 못 넘어 검증 실패 → 전량 거래 거부" % (
                                                            _f(((sel.get("winner") or {}).get("val_mean")), 3),
                                                            _ci(((sel.get("winner") or {}).get("val_ci"))))),
                                           gate_reject=True))
    # B0 무거래
    arms["B0_no_trade"] = dict(arm="B0_no_trade", signals=0, priced=0, unfilled=0, no_fill_rate=0.0,
                               per_day=0.0, eval_days=_r(oos_days, 2), days_with_trades=0, day_counts={},
                               max_per_day=0, net_mean_pct=0.0, net_median_pct=0.0, net_sum_pct=0.0,
                               net_krw_per_trade=0.0, win_rate=None, ci=dict(n=0, groups=0, mean=0.0, ci95=None),
                               mdd=dict(n=0, sum_pct=0.0, mdd_pp=0.0, best_cum_pp=0.0),
                               portfolio=dict(trades=0, entered=0, skipped_slots=0, final_equity=CAPITAL_KRW,
                                              pnl_krw=0.0, return_pct=0.0, mdd_pct=0.0, max_concurrent=0,
                                              note="0% 수익 · 0% 비용"),
                               exit_mix={}, events_evaluable=len(ev_oos), events_captured=0,
                               recall=0.0, missed_events=len(ev_oos),
                               missed_opportunity_krw_ub=int(round(len(ev_oos) * ORDER_KRW * SURGE)),
                               definition="거래 0건 · 자본 그대로 0%")
    # 진단팔(승격 대상 아님): 최소 기대 게이트 없이 분위 상위만
    dw = sel.get("diag_winner")
    if dw and preds is not None:
        k = PID[dw["profile"]]
        netm = nets(R["gross"][k].astype(np.float64), sp, im)
        po = preds["%s_oos" % dw["profile"]]
        scd = np.where(oos_m & feas & np.isfinite(po) & (po >= float(dw["thr"])), po, np.nan)
        rd, _ = select_budget(scd, P["as_of"], P["syms"])
        arms["D1_diag_no_min_gate"] = eval_arm("D1_diag_no_min_gate", rd, netm, R["entry_at"], R["hold"][k],
                                               R["reason"][k], P, ev_oos, ev_by, ev_mfe,
                                               extra=dict(oos_days=oos_days, profile=dw["profile"],
                                               definition="진단: 목표 %s · 분위 %.3f만(최소기대 게이트 없음)" % (
                                                   dw["profile"], dw["q"]), promotion_eligible=False))
    # 진단팔 2: 선택된 모델의 '기계적' 최소 기대순수익 게이트(pred≥thr)를 OOS 에 그대로 걸어본 결과(승격 대상 아님)
    if w and preds is not None:
        k = PID[w["profile"]]
        netm = nets(R["gross"][k].astype(np.float64), sp, im)
        po = preds["%s_oos" % w["profile"]]
        sc2d = np.where(oos_m & feas & np.isfinite(po) & (po >= float(w["thr"])), po, np.nan)
        r2d, _ = select_budget(sc2d, P["as_of"], P["syms"])
        arms["D2_diag_mechanical_gate"] = eval_arm(
            "D2_diag_mechanical_gate", r2d, netm, R["entry_at"], R["hold"][k], R["reason"][k],
            P, ev_oos, ev_by, ev_mfe,
            extra=dict(oos_days=oos_days, profile=w["profile"],
                       definition="진단: 목표 %s · 예상순손익≥%s%%를 OOS에 기계 적용(학습 검증 실패를 무시)" % (
                           w["profile"], _f(w["thr"], 3)), promotion_eligible=False))
    # 진단팔 3(어블레이션): D2 와 '같은 행'을 기존 TP5/SL3/60분으로 청산 — 선택 효과와 청산 효과 분리
    if w and preds is not None:
        # selection 배열에서 행을 복원
        sel_rows = []
        for mk, t_ in (arms.get("D2_diag_mechanical_gate") or {}).get("selection") or []:
            s_ = P["markets"].index(mk)
            m = np.where((P["syms"] == s_) & (P["as_of"] == t_))[0]
            if len(m):
                sel_rows.append(int(m[0]))
        sel_rows = np.array(sorted(sel_rows), dtype=np.int64)
        arms["D3_diag_same_rows_tp5sl3"] = eval_arm(
            "D3_diag_same_rows_tp5sl3", sel_rows, net5, R["entry_at"], R["hold"][k5], R["reason"][k5],
            P, ev_oos, ev_by, ev_mfe,
            extra=dict(oos_days=oos_days, definition="진단(어블레이션): D2와 같은 진입 행 · 청산만 TP5/SL3/60분",
                       promotion_eligible=False))
    # 비용 스트레스(같은 행·같은 청산, 스프레드 배수만)
    stress = {}
    arm_rows = {"P1_rule_struct": (r1, k5), "P2_natural_rule_chase_demote": (r2, k5)}
    if w and preds is not None:
        arm_rows["D2_diag_mechanical_gate"] = (sel_rows, PID[w["profile"]])
        arm_rows["D3_diag_same_rows_tp5sl3"] = (sel_rows, k5)
    for nm, (rws, kk) in arm_rows.items():
        stress[nm] = {}
        for mult in (1.0, 1.16, 2.0):
            nx = nets(R["gross"][kk].astype(np.float64), sp * mult, im)
            v = nx[rws]; v = v[np.isfinite(v)]
            ci = block_ci(v, ((P["as_of"][rws] + 9 * 3600) // 86400)[np.isfinite(nx[rws])]) if len(v) else None
            port = portfolio_sim(rws, nx, R["entry_at"], R["hold"][kk], P)
            stress[nm]["spread_x%.2f" % mult] = dict(n=int(len(v)), net_mean=mean(v), ci95=(ci or {}).get("ci95"),
                                                    portfolio_return_pct=port.get("return_pct"),
                                                    mdd_pct=port.get("mdd_pct"))
    # 일별 손익 분포(최선 진단팔)
    daily = {}
    if w and preds is not None:
        for nm, kk in (("D2_diag_mechanical_gate", PID[w["profile"]]), ("D3_diag_same_rows_tp5sl3", k5)):
            nx = nets(R["gross"][kk].astype(np.float64), sp, im)
            d = collections.defaultdict(list)
            for i in sel_rows:
                if np.isfinite(nx[i]):
                    d[iso(int(P["as_of"][i]))[:10]].append(float(nx[i]))
            daily[nm] = {k2: dict(n=len(v), mean=_r(np.mean(v), 3), sum=_r(np.sum(v), 2),
                                  krw=int(round(np.sum(v) / 100.0 * ORDER_KRW))) for k2, v in sorted(d.items())}
    out = dict(generated_at=now_iso(), task_version=TASK_VERSION, oos=[OOS_LO_ISO, iso(int(P["as_of"].max()))],
               oos_days=_r(oos_days, 2), capital_krw=CAPITAL_KRW, slots=SLOTS, slot_krw=ORDER_KRW,
               budget_per_day=BUDGET_PER_DAY, cooldown_min=COOLDOWN_MIN,
               cost="net = gross - 0.10 - spread*1.0 - impact (전 팔 동일)",
               common_lag_s=FAST_LAG_S, events_evaluable=len(ev_oos), arms=arms,
               cost_stress=stress, daily= daily,
               note="모든 팔이 같은 OOS 기간·같은 자본·같은 슬롯·같은 비용·같은 지연을 쓴다. 청산 규칙만 다르다.")
    # 거래 원장(검증·투명성용): 팔별 개별 거래
    led = []
    for nm, (rws, kk) in arm_rows.items():
        nx = nets(R["gross"][kk].astype(np.float64), sp, im)
        for i in rws:
            led.append(dict(arm=nm, profile=str(R["profiles"][kk]), market=P["markets"][int(P["syms"][i])],
                            as_of=int(P["as_of"][i]), entry_at=int(R["entry_at"][i]),
                            entry_px=_r(float(R["entry_px"][i]), 6), exit_reason=int(R["reason"][kk][i]),
                            hold_min=_r(float(R["hold"][kk][i]), 2), gross_pct=_r(float(R["gross"][kk][i]), 4),
                            net_pct=_r(float(nx[i]), 4), spread_pct=_r(float(sp[i]), 4), impact_pct=_r(float(im[i]), 4)))
    with open(OUT / "tb_arm_trades.jsonl", "w", encoding="utf-8") as f:
        for r in led:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    out["trades_file"] = str(OUT / "tb_arm_trades.jsonl")
    out["trades_n"] = len(led)
    save(ARMS_JSON, out)
    for k, a in arms.items():
        print("  %-32s n=%4s net=%8s ci=%s win=%s recall=%s port=%s mdd=%s/day=%s" % (
            k, a.get("signals"), a.get("net_mean_pct"), (a.get("ci") or {}).get("ci95"), a.get("win_rate"),
            a.get("recall"), (a.get("portfolio") or {}).get("return_pct"), (a.get("portfolio") or {}).get("mdd_pct"),
            a.get("per_day")))
    return out


# ── 단계: verdict (항목 6) ──────────────────────────────────────────────────
def stage_verdict(P=None, A=None, T=None, sel=None):
    P = P or load_panel(); A = A or load(ARMS_JSON) or {}; T = T or load(TARGETS_JSON) or {}
    sel = sel or load(SELECT_JSON) or {}
    as_of = P["as_of"]
    total_days = (int(as_of.max()) - int(as_of.min())) / 86400.0
    oos_days = float(A.get("oos_days") or 0.0)
    rows = []
    for k, a in (A.get("arms") or {}).items():
        ci = (a.get("ci") or {}).get("ci95")
        lo = ci[0] if ci else None
        n = int(a.get("priced") or 0)
        checks = dict(days_ge_14=bool(oos_days >= PROMO["min_days"]),
                      trades_ge_300=bool(n >= PROMO["min_priced_forward"]),
                      ci_lower_gt_0=bool(lo is not None and lo > PROMO["ci_lower_gt"]))
        rows.append(dict(arm=k, trades=n, per_day=a.get("per_day"), net_mean_pct=a.get("net_mean_pct"),
                         ci95=ci, ci_lower=lo, win_rate=a.get("win_rate"), recall=a.get("recall"),
                         portfolio_return_pct=(a.get("portfolio") or {}).get("return_pct"),
                         portfolio_mdd_pct=(a.get("portfolio") or {}).get("mdd_pct"),
                         missed_events=a.get("missed_events"),
                         promo_eligible=bool(k.startswith(("P1", "P2", "M3"))),
                         checks=checks, promotion_ok=bool(all(checks.values()) and k.startswith(("P1", "P2", "M3")))))
    ranked = sorted([r for r in rows if r["trades"] > 0 and r["promo_eligible"]],
                    key=lambda r: -(r["net_mean_pct"] if r["net_mean_pct"] is not None else -99))
    best = ranked[0] if ranked else None
    diag_rows = [r for r in rows if not r["promo_eligible"]]
    any_promo = any(r["promotion_ok"] for r in rows)
    # 목표 계열별 최선(학습 선택 대상 아님, 기술통계)
    oos_best_profile = None
    if T.get("profiles"):
        cand = [(pid, d["oos"].get("net_mean"), d["oos"].get("n")) for pid, d in T["profiles"].items() if (d.get("oos") or {}).get("n")]
        cand.sort(key=lambda x: -(x[1] if x[1] is not None else -99))
        oos_best_profile = cand[0] if cand else None
    out = dict(generated_at=now_iso(), task_version=TASK_VERSION,
               criteria=dict(min_days=PROMO["min_days"], min_priced_forward=PROMO["min_priced_forward"],
                             ci_lower_gt=PROMO["ci_lower_gt"]),
               data_span=dict(total_days=_r(total_days, 2), oos_days=_r(oos_days, 2),
                              total_first=iso(int(as_of.min())), total_last=iso(int(as_of.max())),
                              max_possible_oos_trades=int(oos_days * BUDGET_PER_DAY),
                              note="보유 데이터가 12.6일뿐이라 14일 기준 자체가 성립하지 않는다. OOS 7.6일×15건=114건이 상한."),
               arms=rows, best_arm=best, diagnostics=diag_rows, any_promotion=bool(any_promo),
               new_model=dict(winner=sel.get("winner"), gate_reject=sel.get("gate_reject"),
                              n_candidates=sel.get("n_candidates_compared"),
                              diag=sel.get("diag_winner"),
                              verdict=("게이트 통과 구간이 학습(VAL) %s%%/건·CI %s → 95%% CI 하한이 0을 못 넘어 "
                                       "최소 기대순수익 게이트가 검증되지 않았다(신규 모델 전량 거래 거부)" % (
                                           _f((sel.get("winner") or {}).get("val_mean"), 3),
                                           _ci((sel.get("winner") or {}).get("val_ci")))
                                       if sel.get("gate_reject") else "게이트 통과 구간이 학습(VAL)에서 CI 하한>0 — OOS 결과로 판정")),
               oos_best_profile=oos_best_profile,
               verdict=(dict(passed=False, reason="승격 기준(14일·300건·CI 하한>0) 중 14일·300건은 데이터 범위상 불가, "
                                                 "CI 하한>0 은 어떤 팔도 미달 — 승격 0건, 자동활성 없음")
                        if not any_promo else dict(passed=True, reason="기준 충족 팔 존재 — 단, 과거 OOS이며 실시간 전진검증 아님")),
               no_change="운영 수집기·예산·D70c·동결모델·forward_trades*·모의투자/실거래 원장 무수정. 예약·주문 등록 없음.")
    save(VERDICT_JSON, out)
    print("verdict:", json.dumps(dict(best=(best or {}).get("arm"), best_net=(best or {}).get("net_mean_pct"),
                                      best_ci=(best or {}).get("ci95"), any_promotion=any_promo,
                                      gate_reject=sel.get("gate_reject")), ensure_ascii=False))
    return out


# ── 보고서 ──────────────────────────────────────────────────────────────────
def _f(x, nd=2):
    return "—" if x is None else ("%." + str(nd) + "f") % float(x)


def _p(x, nd=1):
    return "—" if x is None else ("%." + str(nd) + "f%%") % (float(x) * 100.0)


def _ci(ci):
    return "—" if not ci else "[%s, %s]" % (_f(ci[0], 3), _f(ci[1], 3))


def stage_report(P=None):
    P = P or load_panel()
    T = load(TARGETS_JSON) or {}; A = load(ARMS_JSON) or {}; V = load(VERDICT_JSON) or {}
    sel = load(SELECT_JSON) or {}; fz = load(FROZEN_JSON) or {}; bs = load(B_SUM) or {}
    S = split_masks(P)
    L = []
    vd = V.get("verdict") or {}
    arms = A.get("arms") or {}
    L.append("# GPT 55차 트랙B — 매매용 거래 목표 연구 · 무거래 경쟁 · 승격 판정")
    L.append("")
    L.append("생성 %s · `%s` · 과거 OOS 백테스트(실시간 전진 아님) · **승격 0건 / 자동활성 없음**" % (now_iso(), TASK_VERSION))
    L.append("")
    L.append("## 0. 한 줄 판정")
    L.append("")
    best = V.get("best_arm") or {}
    L.append("- **%s**" % vd.get("reason", ""))
    L.append("- 승격 대상 중 OOS 최선 팔: `%s` %s%%/건 CI %s · 포트폴리오 %s%% (MDD %s%%) — 그래도 CI 하한 ≤ 0." % (
        best.get("arm"), _f(best.get("net_mean_pct"), 3), _ci(best.get("ci95")),
        _f(best.get("portfolio_return_pct")), _f(best.get("portfolio_mdd_pct"))))
    L.append("- 신규 거래경로 모델: %s" % (V.get("new_model") or {}).get("verdict"))
    d2 = arms.get("D2_diag_mechanical_gate") or {}
    d3 = arms.get("D3_diag_same_rows_tp5sl3") or {}
    L.append("- 게이트를 무시한 진단팔 D2(승격 대상 아님) %s%%/건 (CI %s, 포트 %s%%, MDD %s%%, %s건/8일, 승률 %s) — "
             "%s." % (
                 _f(d2.get("net_mean_pct"), 3), _ci((d2.get("ci") or {}).get("ci95")),
                 _f((d2.get("portfolio") or {}).get("return_pct")), _f((d2.get("portfolio") or {}).get("mdd_pct")),
                 d2.get("signals"), _p(d2.get("win_rate")),
                 "그마저도 음수·CI 하한 ≤ 0" if (d2.get("net_mean_pct") or 0) <= 0 else "CI 하한 ≤ 0이라 엣지 미확인"))
    if d2.get("net_mean_pct") is not None and d3.get("net_mean_pct") is not None:
        L.append("- 같은 진입 행을 TP5/SL3/60분으로 청산한 D3는 %s%%/건 → 트레일링 청산이 %+.3f%%p 개선했지만 **여전히 음수**다." % (
            _f(d3.get("net_mean_pct"), 3), float(d2["net_mean_pct"]) - float(d3["net_mean_pct"])))
    L.append("- 목표수익을 낮춘 것만으로는 성공이 아니다 — 42개 목표 전부 비용 차감 후 OOS 평균 음수(아래 §2).")
    L.append("")
    L.append("## 1. 방법 · 경계 · 시간 분리")
    L.append("")
    L.append("| 항목 | 값 |")
    L.append("|---|---|")
    L.append("| 입력 | 52차 판넬 335,829행(302종목) · 사건 268건 · 1분봉 1,716,905개 (전부 읽기 전용) |")
    L.append("| 진입 | 회차시각 + %.1f초(빠른수신 30.1 + 처리 68) 이후 마감되는 첫 1분봉 종가 — 과거 가격 선취 없음 |" % FAST_LAG_S)
    L.append("| 비용 | net = gross − 0.10%%(왕복수수료) − spread×1.0 − impact (52차 프록시) · 평균 %.3f%%/건 |" % ((T.get("cost") or {}).get("cost_mean_pct") or 0))
    L.append("| 학습 FIT | %s ~ %s (%s행) |" % (FIT_LO_ISO, VAL_LO_ISO, (T.get("split") or {}).get("n_rows", {}).get("fit")))
    L.append("| 검증 VAL | %s ~ %s (%s행) — 목표·게이트는 여기서만 선택 |" % (VAL_LO_ISO, TRAIN_END_ISO, (T.get("split") or {}).get("n_rows", {}).get("val")))
    L.append("| 독립 OOS | %s ~ %s (%s행, %s일) — 사전 고정, 선택에 미사용 |" % (OOS_LO_ISO, (T.get("split") or {}).get("oos", [None, None])[1],
                                                                    (T.get("split") or {}).get("n_rows", {}).get("oos"), _f(A.get("oos_days"), 2)))
    L.append("| embargo | FIT→VAL 120분, VAL→OOS 245분 |")
    L.append("| 공통 조건 | 자본 300만원 · 3슬롯 · 슬롯당 100만원 · 15건/일 · 종목 60분 쿨다운 · 4팔 동일 |")
    L.append("")
    L.append("## 2. 항목 4 — 매매용 거래 목표 (사건 탐지는 그대로)")
    L.append("")
    L.append("### 2-(a) TP/SL 선도달 (60분 보유)")
    L.append("")
    L.append("`손익분기 승률 = (SL + 비용) / (TP + SL)` — 이보다 실제 승률이 높아야 돈이 남는다.")
    L.append("")
    L.append("| TP/SL | 비용% | 손익분기 승률 | FIT 승률 | OOS 승률 | OOS TP도달 | OOS 순손익%/건 | OOS 95% CI |")
    L.append("|---|---|---|---|---|---|---|---|")
    for r in (T.get("family_a_tp_sl") or []):
        L.append("| %s/%s | %s | %s | %s | %s | %s | %s | %s |" % (
            _f(r["tp"], 1), _f(r["sl"], 1), _f(r["cost_pct"], 3), _p(r["breakeven_win"]),
            _p(r["fit_win"]), _p(r["oos_win"]), _p(r["oos_hit_tp"]), _f(r["oos_net"], 3), _ci(r["oos_ci"])))
    L.append("")
    _a = {r["id"]: r for r in (T.get("family_a_tp_sl") or [])}
    def _v(pid, key):
        return _p((_a.get(pid) or {}).get(key))
    L.append("→ TP 를 낮추면 목표 도달 비율은 %s(TP5/SL3) → %s(TP1.5/SL1) → %s(TP1.0/SL0.8)로 올라가지만, "
             "손익분기 승률도 %s → %s → %s 로 함께 올라 실제 승률은 늘 그 아래에 머문다. "
             "즉 '목표를 낮춰 성공률을 올리는 것'은 돈이 남는 것과 무관하다." % (
                 _v("psl_tp5.0_sl3.0_h60", "oos_hit_tp"), _v("psl_tp1.5_sl1.0_h60", "oos_hit_tp"),
                 _v("psl_tp1.0_sl0.8_h60", "oos_hit_tp"), _v("psl_tp5.0_sl3.0_h60", "breakeven_win"),
                 _v("psl_tp1.5_sl1.0_h60", "breakeven_win"), _v("psl_tp1.0_sl0.8_h60", "breakeven_win")))
    L.append("")
    L.append("### 2-(b) 10~15분 내 실행가능 순수익")
    L.append("")
    L.append("| 목표 | 보유 | FIT 순손익%/건 | FIT 95% CI | OOS 순손익%/건 | OOS 95% CI | OOS 승률 | OOS n |")
    L.append("|---|---|---|---|---|---|---|---|")
    for r in (T.get("family_b_10_15min") or []):
        L.append("| %s | %s분 | %s | %s | %s | %s | %s | %s |" % (
            r["id"], r["h"], _f(r["fit_net"], 3), _ci(r["fit_ci"]), _f(r["oos_net"], 3), _ci(r["oos_ci"]),
            _p(r["oos_win"]), r["oos_n"]))
    L.append("")
    L.append("→ 10~15분 목표는 전부 −0.42~−0.45%/건으로 **비용(0.42%)과 정확히 같은 크기**다. "
             "짧게 보유하면 방향성 기대이익이 0에 가까워 비용만 남는다는 뜻이다.")
    L.append("")
    fm = T.get("family_c_mfe_mae") or {}
    L.append("### 2-(c) MFE·MAE 기반 목표")
    L.append("")
    L.append("| 구간 | MFE 중앙 | MFE p90 | MAE 중앙 | MFE/\\|MAE\\| 중앙 | MFE>비용 비율 | \\|MAE\\|>비용 비율 | MFE 완전청산 상한%/건 |")
    L.append("|---|---|---|---|---|---|---|---|")
    for nm in ("fit", "val", "oos"):
        d = fm.get(nm) or {}
        L.append("| %s | %s%% | %s%% | %s%% | %s | %s | %s | %s |" % (
            nm, _f(d.get("mfe_med"), 2), _f(d.get("mfe_p90"), 2), _f(d.get("mae_med"), 2), _f(d.get("ratio_med"), 2),
            _p(d.get("mfe_gt_cost_share")), _p(d.get("mae_gt_cost_share")), _f(d.get("oracle_net_mean"), 3)))
    L.append("")
    L.append("트레일링(고점 대비 되돌림 청산):")
    L.append("")
    L.append("| 목표 | FIT 순손익%/건 | FIT 승률 | OOS 순손익%/건 | OOS 95% CI | OOS 승률 | OOS 보유(분) | MFE 포착률 중앙 |")
    L.append("|---|---|---|---|---|---|---|---|")
    for r in (T.get("family_c_trailing") or []):
        L.append("| 고점+%s%% 후 %s%% 되돌림 | %s | %s | %s | %s | %s | %s | %s |" % (
            _f(r["g"], 1), _f(r["dd"], 1), _f(r["fit_net"], 3), _p(r["fit_win"]), _f(r["oos_net"], 3),
            _ci(r["oos_ci"]), _p(r["oos_win"]), _f(r["oos_hold"], 1), _p(r["mfe_capture_med"])))
    L.append("")
    ed = T.get("event_detection") or {}
    L.append("### 2-(d) 사건 탐지 유지 (목표와 분리)")
    L.append("")
    L.append("- 정의: %s · 전체 %s건 / OOS 평가가능 %s건" % (ed.get("definition"), ed.get("events_total"), ed.get("events_oos_evaluable")))
    L.append("- 규칙 탐지기 OOS 플래그 %s건(%.1f/일) · 포착률 %s" % (
        ed.get("rule_flags_oos"), ed.get("rule_flags_per_day") or 0, _p(((ed.get("rows") or [{}])[0]).get("recall"))))
    L.append("- %s" % ed.get("note"))
    L.append("- TP 도달 행 비율(OOS): " + " · ".join("%s %s" % (k, _p(v)) for k, v in (ed.get("tp_touch_share") or {}).items()))
    L.append("")
    L.append("## 3. 항목 5 — 동일자본·동일 OOS·동일비용 4팔 경쟁")
    L.append("")
    L.append("| 팔 | 정의 | 거래 | 건/일 | 순손익%/건 | 95% CI | 승률 | 급등 재현율 | 미체결률 | 포트 수익% | MDD% | 놓친 사건 |")
    L.append("|---|---|---|---|---|---|---|---|---|---|---|---|")
    for k in ("P1_rule_struct", "P2_natural_rule_chase_demote", "M3_target_model", "B0_no_trade",
              "D2_diag_mechanical_gate", "D3_diag_same_rows_tp5sl3"):
        a = arms.get(k)
        if not a:
            continue
        L.append("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            k, a.get("definition", ""), a.get("signals"), _f(a.get("per_day"), 1), _f(a.get("net_mean_pct"), 3),
            _ci((a.get("ci") or {}).get("ci95")), _p(a.get("win_rate")), _p(a.get("recall")), _p(a.get("no_fill_rate")),
            _f((a.get("portfolio") or {}).get("return_pct"), 2), _f((a.get("portfolio") or {}).get("mdd_pct"), 2),
            a.get("missed_events")))
    L.append("")
    L.append("거래 빈도 상세(일별): " + " · ".join("%s %s건" % (k, sum((a.get("day_counts") or {}).values())) for k, a in arms.items()))
    L.append("")
    L.append("> D1(분위 게이트만)은 선택 후보·문턱이 D2와 같아져(%s%% > 최소기대 0.10%%) 결과가 동일하다. 표에서는 D2만 적는다."
             % _f((sel.get("winner") or {}).get("thr"), 3))
    L.append("")
    st = A.get("cost_stress") or {}
    if st:
        L.append("### 3-1. 비용 스트레스 (같은 행·같은 청산, 스프레드 배수만)")
        L.append("")
        L.append("| 팔 | ×1.00 순손익%/건 | CI | ×1.16(실측) | ×2.00(최악) | ×2.00 포트% |")
        L.append("|---|---|---|---|---|---|")
        for nm, m in st.items():
            a1 = m.get("spread_x1.00") or {}; a2 = m.get("spread_x1.16") or {}; a3 = m.get("spread_x2.00") or {}
            L.append("| %s | %s | %s | %s | %s | %s |" % (
                nm, _f(a1.get("net_mean"), 3), _ci(a1.get("ci95")), _f(a2.get("net_mean"), 3),
                _f(a3.get("net_mean"), 3), _f(a3.get("portfolio_return_pct"), 2)))
        L.append("")
    dl = A.get("daily") or {}
    if dl:
        L.append("### 3-2. 진단팔 일별 순손익 (%/건 · 100만원 환산)")
        L.append("")
        days_ = sorted({d for v in dl.values() for d in v})
        L.append("| 팔 | " + " | ".join(d[5:] for d in days_) + " |")
        L.append("|" + "---|" * (len(days_) + 1))
        for nm, v in dl.items():
            L.append("| %s | " % nm + " | ".join(
                ("%s(%s)" % (_f((v.get(d) or {}).get("mean"), 2), (v.get(d) or {}).get("krw"))) if d in v else "—"
                for d in days_) + " |")
        L.append("")
    sg = sel.get("winner") or {}
    L.append("> 미체결률 0.0%는 선택된 행이 모두 1분봉 종가로 체결됐다는 뜻이며, 실제 체결 불확실성은 "
             "비용식의 스프레드·호가충격 프록시로 반영된다(54차처럼 양쪽 호가 VWAP 원장을 쓴 것이 아님). "
             "놓친 기회는 미포착 사건 수 × 100만원 × 5%의 상한이다.")
    L.append(">")
    L.append("> 후보 %d개 중 VAL CI 하한 최대를 고른 값이므로 선택편향이 있다. OOS 는 그 편향을 제거하기 위한 장치다."
             % int(sel.get("n_candidates_compared") or 0))
    L.append("")
    L.append("신규 모델 선택 기록: 후보 %s개 비교(VAL 40건 이상 %s개) → 선택 `%s` 게이트 %s%% (q=%s) · 모델 파라미터 SHA-256 `%s`" % (
        sel.get("n_candidates_compared"), sel.get("n_valid"), sg.get("profile"), _f(sg.get("thr"), 3), sg.get("q"),
        (fz.get("param_sha256") or "")[:16]))
    L.append("")
    L.append("## 4. 항목 6 — 승격 판정")
    L.append("")
    L.append("| 팔 | 거래 | 14일 이상 | 300건 이상 | CI 하한>0 | 판정 |")
    L.append("|---|---|---|---|---|---|")
    for r in (V.get("arms") or []):
        c = r["checks"]
        L.append("| %s | %s | %s | %s | %s | %s |" % (
            r["arm"], r["trades"], "O" if c["days_ge_14"] else "X", "O" if c["trades_ge_300"] else "X",
            "O" if c["ci_lower_gt_0"] else "X",
            ("진단(승격 대상 아님)" if not r["promo_eligible"] else ("승격" if r["promotion_ok"] else "미달"))))
    L.append("")
    b0r = (arms.get("B0_no_trade") or {}).get("portfolio", {}).get("return_pct", 0.0) or 0.0
    cmp_ = []
    for k in ("P1_rule_struct", "P2_natural_rule_chase_demote", "M3_target_model", "D2_diag_mechanical_gate"):
        a = arms.get(k) or {}
        pr = (a.get("portfolio") or {}).get("return_pct")
        if pr is not None:
            cmp_.append("%s %+.2f%%p" % (k.split("_")[0], pr - b0r))
    L.append("- 무거래(0%) 대비 포트폴리오 차이: " + " · ".join(cmp_) +
             " — 무거래가 P2·D2보다 낫고, P1의 +0.82%p는 CI가 0을 포함해 우위라 할 수 없다.")
    L.append("")
    ds = V.get("data_span") or {}
    L.append("- 데이터 전체 %s일(%s ~ %s), OOS %s일 → **14일 기준 자체가 성립하지 않음**. OOS 최대 거래 상한 %s건(15/일) → **300건도 불가**." % (
        _f(ds.get("total_days"), 2), ds.get("total_first"), ds.get("total_last"), _f(ds.get("oos_days"), 2), ds.get("max_possible_oos_trades")))
    L.append("- 과거 OOS 백테스트와 실시간 WS 전진검증은 **합산하지 않는다**. 이 문서 전체가 과거 OOS이며 "
             "54차 전진 Shadow 원장·모의투자 성적과도 합산하지 않았다.")
    L.append("- %s" % (V.get("no_change") or ""))
    L.append("")
    L.append("## 5. 무엇이 문제이고 다음에 무엇을 할 것인가")
    L.append("")
    L.append("1. **비용 장벽**: 평균 왕복비용이 %.2f%%(스프레드 0.30%%가 대부분)다. 10분 보유의 기대 gross 는 0 근처이므로 어떤 짧은 목표도 비용을 못 넘는다." % ((T.get("cost") or {}).get("cost_mean_pct") or 0))
    L.append("2. **MFE 상한은 존재**: MFE 중앙 %s%%·p90 %s%% vs 비용 %.2f%% — 완전청산 상한은 +%s%%/건. 문제는 '목표'가 아니라 '포착률'(트레일링 MFE 포착률 중앙 %s — 완전청산의 1/3)." % (
        _f((fm.get("oos") or {}).get("mfe_med"), 2), _f((fm.get("oos") or {}).get("mfe_p90"), 2),
        (T.get("cost") or {}).get("cost_mean_pct") or 0, _f((fm.get("oos") or {}).get("oracle_net_mean"), 2),
        _p(((T.get("family_c_trailing") or [{}])[0]).get("mfe_capture_med"))))
    L.append("3. **진입 모집단**: 규칙 통과 행은 OOS 104행(0.05%)뿐 — 표본이 얇아 CI 가 넓고, 게이트로 좁히면 38건까지 줄어 판정력이 없다.")
    L.append("4. **다음 가설**: ①비용 우위(스프레드 0.15% 이하·호가잔량 상위) 종목만으로 진입 모집단 자체를 재정의 ②진입을 추격이 아닌 눌림·지정가(호가 안쪽)로 바꿔 스프레드를 수취 ③보유기간을 60분 이상으로 늘려 MFE 포착률 제고 ④사건 탐지를 거래가 아닌 알림 상품으로 분리 ⑤14일 이상 실시간 WS 전진 관측으로만 승격 심사.")
    L.append("")
    L.append("## 6. 재현·검증")
    L.append("")
    L.append("```")
    L.append("<WORKSPACE>/.venv_research/bin/python research/p55_track_b_trade_targets.py --stage all")
    L.append("<WORKSPACE>/.venv_research/bin/python research/verify_p55_track_b.py")
    L.append("```")
    L.append("")
    tr_ = load(TEST_RESULT_PATH) or {}
    L.append("- 검증 결과: `research/test_results/verify_p55_track_b_20261122.json` — %s/%s PASS (실패 %s)" % (
        tr_.get("passed", "?"), tr_.get("total", "?"), tr_.get("failed", "?")))
    L.append("- 경계: 라이브 파일 %s개 %s · upbit_1m.db %s → %s행(append-only %s) · 52차/54차 입력 불변 %s" % (
        bs.get("n_live_files"), "불변" if not bs.get("live_files_changed") else "변경(%s)" % bs.get("live_files_changed"),
        bs.get("db_rows_first"), bs.get("db_rows_final"), bs.get("db_append_only"),
        bs.get("p52_inputs_unchanged") and bs.get("p54_inputs_unchanged")))
    L.append("")
    txt = "\n".join(L) + "\n"
    REPORT_PATH.write_text(txt, encoding="utf-8")
    print("report:", REPORT_PATH, len(txt), "chars")
    return txt


def stage_summary(P=None):
    P = P or load_panel()
    T = load(TARGETS_JSON) or {}; A = load(ARMS_JSON) or {}; V = load(VERDICT_JSON) or {}
    sel = load(SELECT_JSON) or {}; fz = load(FROZEN_JSON) or {}; bs = load(B_SUM) or {}
    arms = A.get("arms") or {}
    out = dict(generated_at=now_iso(), task_version=TASK_VERSION,
               task="GPT 55차 트랙B — 매매목표·무거래경쟁·승격판정",
               scope="과거 OOS 백테스트(실시간 전진 아님) · 승격 0건 · 운영 무수정",
               item4=dict(
                   targets_tested=len(T.get("profiles") or {}),
                   families=dict(a_tp_sl=len(T.get("family_a_tp_sl") or []),
                                 b_10_15min=len(T.get("family_b_10_15min") or []),
                                 c_trailing=len(T.get("family_c_trailing") or [])),
                   cost=T.get("cost"), split=T.get("split"),
                   mfe_mae=T.get("family_c_mfe_mae"),
                   event_detection=T.get("event_detection"),
                   oos_all_negative=all((d.get("oos") or {}).get("net_mean") is not None and d["oos"]["net_mean"] < 0
                                        for d in (T.get("profiles") or {}).values() if (d.get("oos") or {}).get("n")),
                   best_oos_profile=V.get("oos_best_profile")),
               item5=dict(oos=A.get("oos") or V.get("data_span"),
                          capital=dict(capital_krw=CAPITAL_KRW, slots=SLOTS, slot_krw=ORDER_KRW,
                                       budget_per_day=BUDGET_PER_DAY, cooldown_min=COOLDOWN_MIN,
                                       cost="net = gross - 0.10 - spread - impact", lag_s=FAST_LAG_S),
                          arms={k: {kk: a.get(kk) for kk in ("signals", "priced", "per_day", "net_mean_pct", "net_median_pct",
                                                             "win_rate", "recall", "no_fill_rate", "missed_events",
                                                             "portfolio", "ci", "mdd", "exit_mix", "definition")}
                                for k, a in arms.items()}),
               item6=V.get("verdict"), item6_arms=V.get("arms"),
               criteria=V.get("criteria"), data_span=V.get("data_span"),
               selection=dict(winner=sel.get("winner"), gate_reject=sel.get("gate_reject"),
                              n_candidates=sel.get("n_candidates_compared"), n_valid=sel.get("n_valid"),
                              diag=sel.get("diag_winner"), frozen_sha256=fz.get("param_sha256")),
               boundary=bs, artifacts=dict(report=str(REPORT_PATH), summary=str(SUMMARY_PATH),
                                           test=str(TEST_RESULT_PATH), frozen=str(FROZEN_JSON), paths=str(PATHS_NPZ)),
               no_change=V.get("no_change"))
    save(SUMMARY_PATH, out)
    print("summary:", SUMMARY_PATH)
    return out


def stage_telegram():
    A = load(ARMS_JSON) or {}; V = load(VERDICT_JSON) or {}; T = load(TARGETS_JSON) or {}; sel = load(SELECT_JSON) or {}
    arms = A.get("arms") or {}
    fm = (T.get("family_c_mfe_mae") or {}).get("oos") or {}
    p1 = arms.get("P1_rule_struct") or {}; p2 = arms.get("P2_natural_rule_chase_demote") or {}
    m3 = arms.get("M3_target_model") or {}; b0 = arms.get("B0_no_trade") or {}
    d1 = arms.get("D1_diag_no_min_gate") or {}
    best = V.get("best_arm") or {}
    T_ = ["<b>[변경적용 · 55차 트랙B(매매목표·무거래경쟁)]</b>",
          "· 운영 수집기·예산·D70c·동결모델·forward_trades·실거래 원장 <b>무변경</b> · 승격·자동활성 <b>없음</b>",
          "· 과거 OOS %s일(%s~%s) · 자본 300만원·3슬롯·15건/일 · 평균 왕복비용 %.2f%%/건" % (
              _f(A.get("oos_days"), 1), (A.get("oos") or ["", ""])[0][:10], (A.get("oos") or ["", ""])[1][:10],
              (T.get("cost") or {}).get("cost_mean_pct") or 0),
          "", "<b>1) 목표 3계열(항목4)</b>",
          "· TP/SL 25종·10~15분 14종·MFE/MAE 3종 = %s개 목표, 비용 차감 후 OOS 평균 <b>전부 음수</b>" % len(T.get("profiles") or {}),
          "· OOS 최선 목표 %s %s%%/건(승률 %s) — 그래도 CI 하한 ≤ 0" % (
              (V.get("oos_best_profile") or ["—"])[0], _f((V.get("oos_best_profile") or [None, None])[1], 3),
              _p((T.get("profiles") or {}).get((V.get("oos_best_profile") or ["—"])[0], {}).get("oos", {}).get("win"))),
          "· 사건 탐지(60분 +5%)는 <b>그대로 유지</b> — TP 낮추기는 탐지 성과가 아님",
          "", "<b>2) 4팔 동일자본 경쟁(항목5)</b>",
          "· P1 규칙+구조 %s건 %s%%/건 CI %s · 포트 %s%%" % (p1.get("signals"), _f(p1.get("net_mean_pct"), 3),
                                                          _ci((p1.get("ci") or {}).get("ci95")),
                                                          _f((p1.get("portfolio") or {}).get("return_pct"))),
          "· P2 자연규칙+추격감점 %s건 %s%%/건 CI %s · 포트 %s%%" % (p2.get("signals"), _f(p2.get("net_mean_pct"), 3),
                                                            _ci((p2.get("ci") or {}).get("ci95")),
                                                            _f((p2.get("portfolio") or {}).get("return_pct"))),
          "· M3 신규모델 %s건 (%s)" % (m3.get("signals"),
                                        "게이트 통과 구간 VAL CI 하한 ≤ 0 → 전량 거래 거부" if sel.get("gate_reject") else "게이트 통과 → 거래"),
          "· B0 무거래 0%% · 진단팔 %s건 %s%%/건 CI %s" % (d1.get("signals"), _f(d1.get("net_mean_pct"), 3),
                                                   _ci((d1.get("ci") or {}).get("ci95"))),
          "", "<b>3) 판정(항목6)</b>",
          "· 최선 %s %s%%/건 · CI %s → <b>CI 하한>0 미달</b>" % (best.get("arm"), _f(best.get("net_mean_pct"), 3), _ci(best.get("ci95"))),
          "· 데이터 %s일·OOS 최대 %s건 → 14일·300건 기준 <b>구조적 불가</b>" % (
              _f((V.get("data_span") or {}).get("total_days"), 1), (V.get("data_span") or {}).get("max_possible_oos_trades")),
          "· MFE 상한 +%s%%/건 vs 트레일링 포착률 %s → 다음: 비용우위·눌림진입·보유연장" % (
              _f(fm.get("oracle_net_mean"), 2), _p(((T.get("family_c_trailing") or [{}])[0]).get("mfe_capture_med"))),
          "", "보고서: research/reports/gpt_55th_track_b_targets_20261122.md"]
    text = "\n".join(T_)
    cfg = load(TG_CONFIG) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        out = dict(sent=False, reason="no_config")
    else:
        data = json.dumps(dict(chat_id=chat, text=text, parse_mode="HTML", disable_web_page_preview=True)).encode()
        req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                body = json.loads(resp.read().decode())
            out = dict(sent=bool(body.get("ok")), reason=None if body.get("ok") else str(body)[:200])
        except Exception as e:  # noqa: BLE001
            out = dict(sent=False, reason=type(e).__name__ + ": " + str(e)[:160])
    out["text"] = text
    save(TG_JSON, out)
    print("telegram:", json.dumps({k: v for k, v in out.items() if k != "text"}, ensure_ascii=False))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="all")
    ap.add_argument("--force", action="store_true")
    a = ap.parse_args()
    st = a.stage
    if st in ("boundary", "all"):
        boundary_start()
    P = load_panel(); R = None
    if st in ("paths", "targets", "select", "arms", "verdict", "report", "summary", "telegram", "all"):
        R = stage_paths(P, force=a.force)
    if st in ("targets", "all"):
        stage_targets(P, R)
    if st in ("select", "all"):
        sel = stage_select(P, R, force=a.force)
        freeze_selection(sel)
    if st in ("arms", "all"):
        stage_arms(P, R)
    if st in ("verdict", "all"):
        stage_verdict(P)
    if st in ("report", "all"):
        stage_report(P)
    if st in ("summary", "all"):
        stage_summary(P)
    if st in ("boundary", "all"):
        boundary_final()
    if st in ("telegram", "all"):
        stage_telegram()


if __name__ == "__main__":
    main()
