#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p54_track_b_precursor_chasing.py — GPT 54차 트랙B (전조302·추격경쟁·2원형 전진)

지시(54차 트랙B, 항목 3~8)
  3  빠른 수신 vs 5분 수집의 **수익 효과**: 같은 종목·같은 규칙·같은 기간에 실행 지연만 바꾼다.
     5분 수집 = 봉 마감 후 실측 수신지연(bar_receipts) + 처리 68초 뒤 결정.
     빠른 수신 = 봉 마감 직후 가용(실측 30.1초) + 68초. 어떤 팔도 recv_ts 이전 가격을 쓰지 않는다
     (결정시각 이후 마감되는 첫 1분봉 종가 진입 — 과거 가격 선취 금지).
  4  T-15 전조를 **실시간 탐지기**로 전환: 302종목 전 행을 매 시점 평가하고, 거래하지 않은 종목도
     카운트·로그에 남긴다. 동일 15/일 예산으로 `단독 전조` vs `기존 규칙` vs `전조+기존 규칙` 3자 비교
     (순손익/건·승률·급등 재현율·95% CI·MDD). 58.1% 는 **사건 중심 포착률**이며 실시간 성과가 아니다.
  5  동일한 추격 위험 점수를 (a) 하드 매수금지 (b) 순위 하향(소프트 감점)으로 경쟁. 놓친 급등 건수·목록과
     대체 진입 종목의 순손익을 전부 기록.
  6·7 2개 원형 동결 + 독립 전진 Shadow: `규칙+구조필터`(고정) / `자연발생 규칙+추격 위험 순위 하향`(탐색).
     과거 OOS 기간 재사용 금지. 평가 시작시각·파라미터 SHA-256 을 `frozen_prototypes.json` 에 동결하고,
     신규 전진 신호에 대해 **진입·청산 양쪽 호가(100만원 체결가능 VWAP·잔량·수수료·미체결)** 기준
     손익 원장 `forward_shadow.db` 를 구축·초기화한다(14일/300건 승격 기준 미달 명시).
  8  빠른 수신 + 전조 + 순위 하향을 결합해도 +5%/60분 독립 손익이 개선되지 않으면 거래 우위 부족을
     솔직히 판정하고 차기 연구 가설(예측 목표·진입 구조·보유기간 재설계)을 제시.

경계(엄수)
  · 운영 수집기(check.sh·analyze_1m.py)·전진검증 채점·D70c·예산·forward_trades*·동결모델(fold_models.pkl·v16)·
    자동 실거래 **무수정**. upbit_1m.db 와 .p52_shadow/ 산출물은 `mode=ro` 읽기만.
  · 새 파일은 `research/p54_*` 코드와 `research/.p54_shadow/tb_*` · `research/.p54_shadow/forward_shadow.db` 뿐.
  · 테스트 PASS 는 수익성 근거가 아니다. 승격·자동활성·예산 변경·주문은 어떤 경우에도 하지 않는다.

단계
  boundary   라이브 파일·DB 해시 스냅샷(시작/종료)
  prep       52차 판넬 + R1 전조·추격 파라미터(읽기 전용) → 전 행 점수(규칙·전조·추격·구조)
  recv       항목3 실행 지연 비교(5분 수집 vs 빠른 수신 vs 즉시) + 실측 수신 분포
  precursor  항목4 전조 실시간 탐지기 3팔(+진단팔) 동일예산 비교·미거래 로그
  chasing    항목5 하드 차단 vs 순위 하향 경쟁(2개 기반 × 2방식)
  freeze     항목6·7 원형 2개 동결 + 전진 Shadow 원장 구축·초기화 + 신선 특징 검증
  verdict    항목8 결합 팔 판정 + 차기 가설
  report     보고서(.md)·요약(.json)
  telegram   [변경적용 · 54차 트랙B(전조·추격경쟁·2원형)] 전송

사용
  <WORKSPACE>/.venv_research/bin/python research/p54_track_b_precursor_chasing.py --stage all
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
import time
import urllib.request
from pathlib import Path

import numpy as np

# lightgbm/pickle 은 venv 의 libgomp 가 필요하다(여기서는 모델 재학습 없음). 환경에 없으면 한 번 재실행.
_VENV_LIB = "<WORKSPACE>/.venv_research/lib"
if os.environ.get("P54TB_REEXEC") != "1" and os.path.isdir(_VENV_LIB) \
        and _VENV_LIB not in (os.environ.get("LD_LIBRARY_PATH") or ""):
    _env = dict(os.environ)
    _env["P54TB_REEXEC"] = "1"
    _env["LD_LIBRARY_PATH"] = _VENV_LIB + ((":" + _env["LD_LIBRARY_PATH"]) if _env.get("LD_LIBRARY_PATH") else "")
    try:
        os.execve(sys.executable, [sys.executable] + sys.argv, _env)
    except Exception:  # noqa: BLE001
        pass

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"

P52 = RES / ".p52_shadow"
P52_PANEL = P52 / "track_b_panel.npz"
P52_PANEL_JSON = P52 / "track_b_panel.json"
P52_BARS = P52 / "track_b_bars.npz"
P52_EVENTS = P52 / "track_b_events.json"
P52_PROTO = P52 / "track_b_protocol.json"
P52_QUOTES = P52 / "track_b_quotes.json"

P54R1 = RES / ".p54_shadow"
R1_PREP = P54R1 / "r1_prep.npz"
R1_REQ2 = P54R1 / "r1_req2_patterns.json"
R1_REQ3_MODEL = P54R1 / "r1_req3_model.json"

OUT = RES / ".p54_shadow"
B_FIRST = OUT / "tb_boundary_first.json"
B_JSON = OUT / "tb_boundary.json"
PREP_JSON = OUT / "tb_prep.json"
SCORES_NPZ = OUT / "tb_scores.npz"
RECV_JSON = OUT / "tb_item3_recv.json"
PREC_JSON = OUT / "tb_item4_precursor.json"
CHASE_JSON = OUT / "tb_item5_chasing.json"
FROZEN_JSON = OUT / "frozen_prototypes.json"
FRESH_JSON = OUT / "tb_fresh_build.json"
VERDICT_JSON = OUT / "tb_item8_verdict.json"
LEDGER_DB = OUT / "forward_shadow.db"
TG_JSON = OUT / "tb_telegram.json"

SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_54th_track_b_strategy_20261122.json"
REPORT_PATH = RES / "reports" / "gpt_54th_track_b_strategy_20261122.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p54_track_b_20261122.json"
TG_CONFIG = RES / ".telegram_config.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
TASK_VERSION = "p54-trackB/1.0.0"

# ── 52차 프로토콜에서 그대로 가져온 상수(재조정 없음) ──────────────────────────
HORIZON = 60
SURGE = 0.05
MIN_PRICE = 10.0
MIN_OBS_PAST = 20
RULE_ZVOL, RULE_R5 = 2.5, 0.01
FEE_PCT = 0.10
TP_PCT, SL_PCT = 5.0, -3.0
BUDGET_PER_DAY = 15
COOLDOWN_MIN = 60
DECISION_LAG_S = 68.0
ROUND_MIN = 5
ORDER_KRW = 1_000_000.0
CAPITAL_KRW = 3_000_000.0
SLOTS = 3
EVENT_COOLDOWN_MIN = 30
SPREAD_MULT_BASE, SPREAD_MULT_MEASURED, SPREAD_MULT_WORST = 1.00, 1.16, 2.00

# 실행 지연(항목3)
FAST_RECEIPT_P50_S = 30.1          # 53차 트랙A 실측: 빠른수신 캔들 경로 중앙 30.1초(72종목)
FAST_RECEIPT_P90_S = 33.3
SLOW_RECEIPT_FALLBACK_S = 263.0    # bar_receipts 전역 중앙(이 작업 실측, 아래에서 갱신)
PROC_LAG_S = DECISION_LAG_S        # 처리 68초(52차 고정)

# 구조 필터(52차 stage2 그대로 — p53 후보1과 동일 정의)
STRUCT = dict(spread_max_pct=1.0, impact_max_pct=0.30, depth_min_krw=2.0e7, tv60_min_krw=1.0e7,
              obs60_min=20, last_age_max_min=2.0, quote_budget_s=120.0,
              overext=dict(ret30_max=0.06, ret15_max=0.04, pos_min=0.90, prior_surge_reject=True))

# 승격 게이트(52차 프로토콜)
PROMO = dict(min_days=14, min_priced_forward=300, ci_lower_gt=0.0)

N_BOOT = 3000
SEED = 54

# 52차 산출물 고정 해시(출처 확인 — 다르면 멈춘다)
P52_EXPECT = {
    "track_b_panel.npz": "c6b48d0a70866f65fe6de36a319bbba5c148b9d9b46871b023635df5b6983429",
    "track_b_protocol.json": "330860f0ed37ef2fbc45a813b2a38e9989b57ec59c2a261b2f32a5d232983636",
}
R1_EXPECT = {
    "r1_prep.npz": None,          # 해시는 prep 단계에서 기록(값 비교는 길이·정합으로)
    "r1_req2_patterns.json": None,
    "r1_req3_model.json": None,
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
READONLY_DBS = [str(P52 / "p48_shadow.db"), str(RES / ".p48_shadow" / "p48_shadow.db")]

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
EXIT_NAMES = {0: "timeout", 1: "stop", 2: "target", 3: "no_fill", 4: "no_exit_bar", -1: "n/a"}


# ── 공통 유틸 ───────────────────────────────────────────────────────────────
def load(p, default=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def save(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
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
    if isinstance(o, _dt.datetime):
        return o.isoformat()
    return str(o)


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for ch in iter(lambda: f.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def sha1_file(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for ch in iter(lambda: f.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def now_iso():
    return _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def _r(v, nd=4):
    if v is None:
        return None
    try:
        f = float(v)
    except Exception:  # noqa: BLE001
        return None
    return round(f, nd) if np.isfinite(f) else None


def mean(v, nd=4):
    v = np.asarray(v, dtype=np.float64)
    v = v[np.isfinite(v)]
    return _r(float(v.mean()), nd) if len(v) else None


def med(v, nd=4):
    v = np.asarray(v, dtype=np.float64)
    v = v[np.isfinite(v)]
    return _r(float(np.median(v)), nd) if len(v) else None


def pctl(v, q, nd=4):
    v = np.asarray(v, dtype=np.float64)
    v = v[np.isfinite(v)]
    return _r(float(np.percentile(v, q * 100.0)), nd) if len(v) else None


def connect_ro(path=UP_DB):
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=60)
    con.execute("PRAGMA query_only=1")
    return con


def block_ci(vals, groups, n_boot=N_BOOT, seed=SEED):
    vals = np.asarray(vals, dtype=np.float64)
    groups = np.asarray(groups)
    if len(vals) < 5:
        return dict(n=int(len(vals)), groups=int(len(np.unique(groups))),
                    mean=_r(vals.mean()) if len(vals) else None, ci95=None,
                    note="표본 5건 미만 — CI 계산 불가")
    uniq = np.unique(groups)
    idx = {g: np.where(groups == g)[0] for g in uniq}
    rng = np.random.default_rng(seed)
    ms = []
    for _ in range(n_boot):
        pick = rng.choice(uniq, size=len(uniq), replace=True)
        ms.append(vals[np.concatenate([idx[g] for g in pick])].mean())
    return dict(n=int(len(vals)), groups=int(len(uniq)), mean=_r(vals.mean()),
                ci95=[_r(np.percentile(ms, 2.5)), _r(np.percentile(ms, 97.5))])


def mdd_pp(nets, order=None):
    """순차 실행 순서의 누적 %p 자본곡선 최대낙폭(실현 기준)."""
    nets = np.asarray(nets, dtype=np.float64)
    nets = nets[np.isfinite(nets)]
    if len(nets) == 0:
        return dict(n=0, sum_pct=0.0, mdd_pp=0.0, best_cum_pp=0.0)
    if order is not None:
        nets = nets[np.argsort(np.asarray(order))]
    cum = np.cumsum(nets)
    peak = np.maximum.accumulate(np.concatenate([[0.0], cum]))[1:]
    dd = cum - peak
    return dict(n=int(len(nets)), sum_pct=_r(cum[-1], 2), mdd_pp=_r(min(0.0, float(dd.min())), 2),
                best_cum_pp=_r(float(cum.max()), 2))


# ── 경계 스냅샷 ─────────────────────────────────────────────────────────────
def snapshot(kind):
    d = dict(at=now_iso(), kind=kind, files={}, db={}, readonly_dbs={}, p52_inputs={}, r1_inputs={})
    for rel in LIVE_FILES:
        p = WS / rel
        if p.exists():
            d["files"][rel] = dict(exists=True, sha1=sha1_file(p),
                                   mtime_iso=_dt.datetime.fromtimestamp(p.stat().st_mtime, KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
                                   size=p.stat().st_size)
        else:
            d["files"][rel] = dict(exists=False)
    con = connect_ro()
    rows_n, mx = con.execute("select count(*), max(ts_kst) from candles_1m").fetchone()
    probe = con.execute("select market, ts_kst, close from candles_1m where rowid % 8191 = 0 "
                        "order by rowid limit 200").fetchall()
    rc = con.execute("select count(*), max(received_at) from bar_receipts").fetchone()
    con.close()
    d["db"] = dict(path=str(UP_DB), sha1=sha1_file(UP_DB), rows=int(rows_n), max_ts=mx,
                   receipts_rows=int(rc[0]), receipts_max=int(rc[1] or 0), probe=[list(x) for x in probe])
    for rel in READONLY_DBS:
        p = Path(rel)
        if p.exists():
            d["readonly_dbs"][rel] = dict(sha1=sha1_file(p), size=p.stat().st_size)
    for p in (P52_PANEL, P52_PROTO, P52_BARS, P52_EVENTS):
        if p.exists():
            d["p52_inputs"][p.name] = dict(sha256=sha256_file(p), size=p.stat().st_size)
    for p in (R1_PREP, R1_REQ2, R1_REQ3_MODEL):
        if p.exists():
            d["r1_inputs"][p.name] = dict(sha256=sha256_file(p), size=p.stat().st_size)
    return d


def boundary_start():
    if B_JSON.exists():
        cur = load(B_JSON) or {}
        if not B_FIRST.exists():
            save(B_FIRST, cur)
            print("boundary: first snapshot seeded from existing final")
            return cur
    d = snapshot("first")
    save(B_FIRST, d)
    save(B_JSON, d)
    print(json.dumps(dict(at=d["at"], files=len(d["files"]), db_rows=d["db"]["rows"]), ensure_ascii=False))
    return d


def external_drift():
    b = load(B_JSON) or {}
    out = []
    for k, v in (b.get("files") or {}).items():
        p = WS / k
        if not p.exists():
            continue
        now = sha1_file(p)
        if now != v.get("sha1"):
            txt = ""
            try:
                txt = p.read_text(encoding="utf-8", errors="ignore")[:200000]
            except Exception:  # noqa: BLE001
                pass
            out.append(dict(file=k, recorded_sha1=v.get("sha1"), now_sha1=now,
                            recorded_mtime=v.get("mtime_iso"),
                            now_mtime_iso=_dt.datetime.fromtimestamp(p.stat().st_mtime, KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
                            mentions_this_task=("p54_track_b" in txt)))
    return dict(final_snapshot_at=b.get("at"), n_changed_after_final=len(out), files=out,
                mine=[x for x in out if x["mentions_this_task"]],
                note="내 코드가 쓰지 않는 파일이 바뀌면 병렬 작업의 변경이다. 내 쓰기 여부는 'p54_track_b' 흔적으로 구분한다.")


def boundary_final():
    a = load(B_FIRST) or {}
    b = snapshot("final")
    save(B_JSON, b)
    if not a:
        return dict(ok=False, reason="missing_first")
    changed = [k for k in a["files"] if a["files"][k].get("sha1") != b["files"].get(k, {}).get("sha1")]
    db = a["db"]
    same = db["sha1"] == b["db"]["sha1"]
    probe_bad = []
    if not same:
        con = connect_ro()
        for m_, t_, c_ in db.get("probe") or []:
            r = con.execute("select close from candles_1m where market=? and ts_kst=?", (m_, t_)).fetchone()
            if r is None or abs(float(r[0]) - float(c_)) > 1e-9:
                probe_bad.append([m_, t_])
        con.close()
    grew = int(b["db"]["rows"]) >= int(db["rows"])
    append_only = same or (grew and not probe_bad)
    p52_changed = [k for k in a["p52_inputs"] if a["p52_inputs"][k]["sha256"] != (b["p52_inputs"].get(k) or {}).get("sha256")]
    r1_changed = [k for k in a["r1_inputs"] if a["r1_inputs"][k]["sha256"] != (b["r1_inputs"].get(k) or {}).get("sha256")]
    ro = {k: (a["readonly_dbs"].get(k, {}).get("sha1") == b["readonly_dbs"].get(k, {}).get("sha1"))
          for k in a.get("readonly_dbs", {})}
    out = dict(ok=(not changed) and append_only and not p52_changed and not r1_changed and all(ro.values()),
               changed_files=changed, n_files=len(a["files"]), db_unchanged=same, db_append_only=append_only,
               db_rows=[db["rows"], b["db"]["rows"]], db_max_ts=[db["max_ts"], b["db"]["max_ts"]],
               db_probe_checked=len(db.get("probe") or []), db_probe_mismatch=probe_bad[:3],
               p52_inputs_changed=p52_changed, r1_inputs_changed=r1_changed,
               readonly_dbs_unchanged=ro, first_at=a["at"], final_at=b["at"],
               external_drift=external_drift(),
               live_files_hash=[(k, v.get("sha1")) for k, v in sorted(a["files"].items())])
    save(OUT / "tb_boundary_summary.json", out)
    print(json.dumps({k: out[k] for k in ("ok", "changed_files", "db_unchanged", "db_append_only",
                                          "p52_inputs_changed", "r1_inputs_changed")}, ensure_ascii=False))
    return out


# ── 판넬·참조 입력(읽기 전용) ───────────────────────────────────────────────
def load_panel():
    z = np.load(P52_PANEL, allow_pickle=True)
    return dict(X=z["X"], y=z["y"].astype(np.int64), label_obs=z["label_obs"].astype(bool),
                as_of=z["as_of"].astype(np.int64), syms=z["syms"].astype(np.int64),
                ridx=z["ridx"].astype(np.int64), rounds=z["rounds"].astype(np.int64),
                gross=z["gross"].astype(np.float64), exit_code=z["exit_code"].astype(np.int64),
                entry_at=z["entry_at"].astype(np.int64), entry_px=z["entry_px"].astype(np.float64),
                hold_min=z["hold_min"].astype(np.int64), no_fill=z["no_fill"].astype(bool),
                markets=[str(x) for x in z["markets"]],
                spread=z["spread"].astype(np.float64), impact=z["impact"].astype(np.float64),
                net_base=z["net_base"].astype(np.float64), net_meas=z["net_meas"].astype(np.float64),
                net_worst=z["net_worst"].astype(np.float64))


def load_bars():
    z = np.load(P52_BARS, allow_pickle=True)
    return dict(markets=[str(x) for x in z["markets"]], offsets=z["offsets"].astype(np.int64),
                ts=z["ts"].astype(np.int64), close=z["close"].astype(np.float64),
                high=z["high"].astype(np.float64), low=z["low"].astype(np.float64),
                vol=z["vol"].astype(np.float64))


def sym_slice(B, s):
    a, b = int(B["offsets"][s]), int(B["offsets"][s + 1])
    return dict(ts=B["ts"][a:b], close=B["close"][a:b], high=B["high"][a:b],
                low=B["low"][a:b], vol=B["vol"][a:b])


def load_events():
    d = load(P52_EVENTS) or {}
    return d.get("events") or []


def load_quotes():
    return load(P52_QUOTES) or {}


def quote_cost(P, Q):
    """행별 스프레드·호가충격(52차 프록시 그대로). net = gross - fee - spread*mult - impact."""
    per = Q.get("measured") or {}
    sp51 = Q.get("spread_measured_51") or {}
    dflt = Q.get("default") or {}
    sp = np.array([float(sp51.get(P["markets"][int(s_)],
                                 (per.get(P["markets"][int(s_)]) or {}).get("spread_pct", dflt.get("spread_pct", 0.3765))))
                   for s_ in P["syms"]], dtype=np.float64)
    imp = np.array([float((per.get(P["markets"][int(s_)]) or {}).get("impact_1m_pct", dflt.get("impact_1m_pct", 0.0)))
                    for s_ in P["syms"]], dtype=np.float64)
    depth = np.array([float((per.get(P["markets"][int(s_)]) or {}).get("depth_ask_krw", dflt.get("depth_ask_krw", 3.0e7)))
                      for s_ in P["syms"]], dtype=np.float64)
    return sp, imp, depth


# ── 점수(규칙·전조·추격·구조) ───────────────────────────────────────────────
def rule_score(X):
    z = np.nan_to_num(X[:, FI["f_z_vol_5m"]], nan=-10.0)
    r = np.nan_to_num(X[:, FI["f_ret_5m"]], nan=-10.0)
    return np.minimum(z / RULE_ZVOL, r / RULE_R5)


def combo_scores(params, X, X3):
    """R1 T-15 복합 z 점수: 대조군 train 중앙·표준편차(고정) → 부호 z 평균(±4 clip)."""
    Z = np.zeros((len(X), len(params)), dtype=np.float64)
    for t, pr in enumerate(params):
        nm = pr["feature"]
        if nm in X3_NAMES:
            v = X3[:, X3_NAMES.index(nm)].astype(np.float64)
        else:
            v = X[:, FI[nm]].astype(np.float64)
        v = np.where(np.isfinite(v), v, float(pr["mu"]))
        Z[:, t] = np.clip(float(pr["sgn"]) * (v - float(pr["mu"])) / max(1e-12, float(pr["sd"])), -4, 4)
    return Z.mean(axis=1)


def chase_scores(model, X3):
    """R1 요구3 추격 위험 로지스틱(로그-오즈) → 확률. 파라미터는 train 전용 고정값."""
    names = model["names"]
    med = np.array(model["med"], dtype=np.float64)
    mu = np.array(model["mean"], dtype=np.float64)
    sd = np.array(model["scale"], dtype=np.float64)
    coef = np.array([float(model["coef"][n]) for n in names], dtype=np.float64)
    Xm = np.array([X3[:, X3_NAMES.index(n)].astype(np.float64) for n in names]).T
    Xm = np.where(np.isfinite(Xm), Xm, med)
    z = (Xm - mu) / np.where(np.abs(sd) > 1e-12, sd, 1.0)
    lo = float(model["intercept"]) + z @ coef
    return 1.0 / (1.0 + np.exp(-np.clip(lo, -30, 30)))


def struct_masks(P, sp, imp, depth):
    """52차 stage2 구조 필터(호가·유동성·신선도·과열). 기대순손익·손절확률 게이트는 쓰지 않는다."""
    X = P["X"]
    g = lambda nm: X[:, FI[nm]].astype(np.float64)  # noqa: E731
    ret15, ret30, pos = g("f_ret_15m"), g("f_ret_30m"), g("f_intraday_pos")
    tv60, obs60, age = g("a_tv60_krw"), g("a_obs60"), g("a_last_age_min")
    prior = g("a_prior_surge30") >= 0.5
    oe = STRUCT["overext"]
    R = {}
    R["spread"] = sp > STRUCT["spread_max_pct"]
    R["impact"] = imp > STRUCT["impact_max_pct"]
    R["depth"] = depth < STRUCT["depth_min_krw"]
    R["tv60"] = np.nan_to_num(tv60, nan=0.0) < STRUCT["tv60_min_krw"]
    R["dry"] = np.nan_to_num(obs60, nan=0.0) < STRUCT["obs60_min"]
    R["stale"] = np.nan_to_num(age, nan=99.0) > STRUCT["last_age_max_min"]
    R["lag"] = np.full(len(sp), DECISION_LAG_S > STRUCT["quote_budget_s"])
    R["overext"] = (np.nan_to_num(ret30, nan=0.0) >= oe["ret30_max"]) | \
                   ((np.nan_to_num(ret15, nan=0.0) >= oe["ret15_max"]) & (np.nan_to_num(pos, nan=0.0) >= oe["pos_min"])) | \
                   (prior if oe["prior_surge_reject"] else np.zeros(len(sp), bool))
    gate = np.ones(len(sp), dtype=bool)
    for k in ("spread", "impact", "depth", "tv60", "dry", "stale", "lag", "overext"):
        gate &= ~R[k]
    R["gate"] = gate
    # 추격 상태(52차 손실범주 정의) — 진단·코호트용
    R["chasing_state"] = prior | ((np.nan_to_num(ret15, nan=-9.0) >= 0.04) & (np.nan_to_num(pos, nan=0.0) >= 0.85))
    return R


def select_budget(score, as_of, syms, budget=BUDGET_PER_DAY, cooldown_min=COOLDOWN_MIN, taken=None):
    """일자별 상위 N건 + 종목 쿨다운(날짜 경계 넘어 유지). taken: (sym, day) 사용중 집합."""
    days = (as_of + 9 * 3600) // 86400
    picked, skipped = [], []
    last = dict(taken or {})
    for d in np.unique(days):
        rr = np.where((days == d) & np.isfinite(score))[0]
        if len(rr) == 0:
            continue
        order = rr[np.argsort(-score[rr], kind="stable")]
        got = 0
        for i in order:
            s_ = int(syms[i]); t_ = int(as_of[i])
            if s_ in last and t_ - last[s_] < cooldown_min * 60:
                skipped.append((int(i), "cooldown"))
                continue
            last[s_] = t_
            picked.append(int(i)); got += 1
            if got >= budget:
                break
        seen_skip = {int(i) for i, _ in skipped}
        for i in order:
            if int(i) not in seen_skip:
                skipped.append((int(i), "budget"))
    return np.array(sorted(picked), dtype=np.int64), skipped


def select_fill(primary, secondary, P, budget=BUDGET_PER_DAY, cooldown_min=COOLDOWN_MIN):
    """전조+규칙: 하루 예산 안에서 1차(규칙) 먼저, 남은 예산을 2차(전조)로 채운다. 쿨다운 공유."""
    as_of, syms = P["as_of"], P["syms"]
    days = (as_of + 9 * 3600) // 86400
    picked, skipped = [], []
    for d in np.unique(days):
        got = 0
        last = {}
        for sc in (primary, secondary):
            rr = np.where((days == d) & np.isfinite(sc))[0]
            if len(rr) == 0:
                continue
            order = rr[np.argsort(-sc[rr], kind="stable")]
            for i in order:
                if got >= budget:
                    skipped.append((int(i), "budget"))
                    continue
                s_ = int(syms[i]); t_ = int(as_of[i])
                if s_ in last and t_ - last[s_] < cooldown_min * 60:
                    skipped.append((int(i), "cooldown"))
                    continue
                last[s_] = t_
                picked.append(int(i)); got += 1
    return np.array(sorted(picked), dtype=np.int64), skipped


# ── 거래 재시뮬(실행 지연별) ────────────────────────────────────────────────
_SIM_CACHE = {}


def sim_trade(B, s, decision_ts, key=None):
    if key is not None and key in _SIM_CACHE:
        return _SIM_CACHE[key]
    sl = sym_slice(B, s)
    ts, c, h, l, v = sl["ts"], sl["close"], sl["high"], sl["low"], sl["vol"]
    n = len(ts)
    out = None
    je = int(np.searchsorted(ts, decision_ts - 60, side="right"))
    if je >= n or not (v[je] > 0) or not (c[je] > 0):
        out = dict(no_fill=True, entry_at=None, entry_px=None, gross_pct=None, exit_reason="no_fill", hold_min=None, exit_at=None)
    if out is None:
        e = float(c[je]); e_at = int(ts[je]) + 60
        tgt, stp = e * (1 + TP_PCT / 100.0), e * (1 + SL_PCT / 100.0)
        jend = int(np.searchsorted(ts, e_at + HORIZON * 60 - 60, side="right") - 1)
        if jend <= je:
            out = dict(no_fill=True, entry_at=e_at, entry_px=e, gross_pct=None, exit_reason="no_exit_bar", hold_min=None, exit_at=None)
        else:
            seg_l = l[je + 1:jend + 1]
            seg_h = h[je + 1:jend + 1]
            i_stop = int(np.argmax(seg_l <= stp)) if (seg_l <= stp).any() else -1
            i_tgt = int(np.argmax(seg_h >= tgt)) if (seg_h >= tgt).any() else -1
            if i_stop >= 0 and (i_tgt < 0 or i_stop <= i_tgt):
                kx = je + 1 + i_stop; ex = stp; reason = "stop"
            elif i_tgt >= 0:
                kx = je + 1 + i_tgt; ex = tgt; reason = "target"
            else:
                kx = int(np.searchsorted(ts, e_at + HORIZON * 60, side="right") - 1)
                kx = min(max(kx, je + 1), jend, n - 1)
                ex = float(c[kx]); reason = "timeout"
            out = dict(no_fill=False, entry_at=e_at, entry_px=e,
                       gross_pct=round((ex / e - 1.0) * 100.0, 4), exit_reason=reason,
                       hold_min=int(max(1, (int(ts[kx]) + 60 - e_at) // 60)), exit_at=int(ts[kx]) + 60)
    if key is not None:
        _SIM_CACHE[key] = out
    return out


def lag_map(syms, P, mode, recv_sym_lag, recv_global):
    """행별 실행 지연(초): 봉 마감 T → 결정시각 T+lag. recv 는 실측 수신, proc 68초는 공통."""
    lag = np.empty(len(syms), dtype=np.float64)
    if mode == "instant":
        lag[:] = PROC_LAG_S
    elif mode == "fast":
        lag[:] = FAST_RECEIPT_P50_S + PROC_LAG_S
    elif mode == "fast_p90":
        lag[:] = FAST_RECEIPT_P90_S + PROC_LAG_S
    elif mode == "slow5":
        for i, s_ in enumerate(syms):
            mk = P["markets"][int(s_)]
            lag[i] = float(recv_sym_lag.get(mk, recv_global)) + PROC_LAG_S
    elif mode == "slow5_p90":
        for i, s_ in enumerate(syms):
            mk = P["markets"][int(s_)]
            lag[i] = float(recv_sym_lag.get(mk, recv_global)) * 1.5 + PROC_LAG_S
    else:
        raise ValueError(mode)
    return lag


def sim_rows(rows, P, B, mode, recv_sym_lag=None, recv_global=SLOW_RECEIPT_FALLBACK_S, cache_tag=""):
    rows = np.asarray(rows, dtype=np.int64)
    lag = lag_map(P["syms"][rows], P, mode, recv_sym_lag or {}, recv_global) if len(rows) else np.array([])
    res = []
    for k, i in enumerate(rows):
        s_ = int(P["syms"][i])
        dec = int(P["as_of"][i]) + float(lag[k])
        r = sim_trade(B, s_, dec, key=(cache_tag, mode, s_, int(P["as_of"][i])))
        res.append(r)
    return res


def nets_from(res, P, rows, spread_mult=SPREAD_MULT_BASE):
    sp_mul = spread_mult
    out = np.full(len(rows), np.nan)
    for k, i in enumerate(rows):
        g = res[k]["gross_pct"]
        if g is None or not np.isfinite(g):
            continue
        out[k] = g - FEE_PCT - float(P["spread"][i]) * sp_mul - float(P["impact"][i])
    return out


def match_events(sel, P, ev_by_sym, horizon_min=HORIZON):
    got = {}
    for i in sel:
        mk = P["markets"][int(P["syms"][i])]; t_ = int(P["as_of"][i])
        for on in ev_by_sym.get(mk, []):
            if t_ < on <= t_ + horizon_min * 60:
                got.setdefault((mk, on), int(i))
    return got


def portfolio_sim(rows, nets, res, P, capital=CAPITAL_KRW, slots=SLOTS, slot_krw=ORDER_KRW):
    rows = np.asarray(rows, dtype=np.int64)
    items = []
    for k, i in enumerate(rows):
        if not np.isfinite(nets[k]) or res[k]["entry_at"] is None:
            continue
        items.append((int(res[k]["entry_at"]), int(res[k]["entry_at"]) + int(res[k]["hold_min"] or 1) * 60, int(i), float(nets[k])))
    if not items:
        return dict(trades=0, entered=0, skipped_slots=0, final_equity=capital, pnl_krw=0.0,
                    return_pct=0.0, mdd_pct=0.0, max_concurrent=0, note="0% 수익 · 0% 비용")
    items.sort(key=lambda r: (r[0], P["markets"][int(P["syms"][r[2]])]))
    open_slots, equity, curve, skipped = [], capital, [(items[0][0], capital)], 0
    max_conc = 0
    for ent, ex, i, net in items:
        open_slots = [x for x in open_slots if x > ent]
        if len(open_slots) >= slots:
            skipped += 1
            continue
        open_slots.append(ex)
        max_conc = max(max_conc, len(open_slots))
        equity += net / 100.0 * slot_krw
        curve.append((ex, equity))
    mdd = peak = 0.0
    for _, eq in sorted(curve, key=lambda x: x[0]):
        peak = max(peak, eq)
        if peak > 0:
            mdd = min(mdd, (eq - peak) / peak)
    return dict(trades=int(len(rows)), entered=int(len(items) - skipped), skipped_slots=int(skipped),
                final_equity=round(float(equity), 2), pnl_krw=round(float(equity - capital), 2),
                return_pct=round(float((equity - capital) / capital * 100.0), 4),
                mdd_pct=round(float(mdd * 100.0), 4) if mdd < 0 else 0.0, max_concurrent=int(max_conc),
                note="진입 100만원 고정·3슬롯. 슬롯 부족 건너뜀은 따로 셈. MDD 는 실현 자본곡선 기준.")


def eval_arm(name, rows, P, B, mode, ev_oos, ev_by, recv_sym_lag=None, recv_global=SLOW_RECEIPT_FALLBACK_S,
             spread_mult=SPREAD_MULT_BASE):
    rows = np.asarray(rows, dtype=np.int64)
    res = sim_rows(rows, P, B, mode, recv_sym_lag, recv_global, cache_tag="arm")
    nets = nets_from(res, P, rows, spread_mult)
    priced = np.isfinite(nets)
    v = nets[priced]
    cap = match_events(rows, P, ev_by)
    pos_of = {int(r): k for k, r in enumerate(rows)}
    leads, after_ign, remain = [], 0, []
    for (mk, on), i in cap.items():
        k = pos_of.get(int(i))
        leads.append(int(on - int(P["as_of"][i])) // 60)
        if k is not None and res[k]["entry_at"]:
            if res[k]["entry_at"] > on:
                after_ign += 1
            remain.append((on - res[k]["entry_at"]) / 60.0)
    days = collections.Counter(((P["as_of"][rows] + 9 * 3600) // 86400).tolist()) if len(rows) else {}
    span = (int(P["as_of"][rows].max()) - int(P["as_of"][rows].min())) / 86400.0 if len(rows) >= 2 else 0.0
    mdd = mdd_pp(v, order=[int(P["as_of"][i]) for i in rows[priced]])
    port = portfolio_sim(rows, nets, res, P)
    orphan = sum(1 for i in rows if not any(int(P["as_of"][i]) < on <= int(P["as_of"][i]) + HORIZON * 60
                                            for on in ev_by.get(P["markets"][int(P["syms"][i])], [])))
    return dict(arm=name, mode=mode, signals=int(len(rows)), priced=int(priced.sum()),
                unfilled=int((~priced).sum()),
                tradable_rate=_r(float(priced.mean())) if len(rows) else None,
                per_day=_r(len(rows) / max(span, 1e-9), 2) if len(rows) else 0.0,
                days_with_trades=int(len(days)),
                day_counts={iso(int(d * 86400 - 9 * 3600))[:10]: int(c_) for d, c_ in sorted(days.items())},
                max_per_day=int(max(days.values())) if days else 0,
                precision=_r(float(P["y"][rows].mean())) if len(rows) else None,
                orphan_rate=_r(orphan / len(rows)) if len(rows) else None,
                events_captured=int(len(cap)), events_evaluable=int(len(ev_oos)),
                recall=_r(len(cap) / len(ev_oos)) if ev_oos else None,
                lead_median_min=med(leads, 1), lead_p25_min=pctl(leads, 0.25, 1), lead_p90_min=pctl(leads, 0.90, 1),
                entries_after_ignition=after_ign,
                entries_after_ignition_share=_r(after_ign / len(cap)) if cap else None,
                minutes_left_at_entry_median=med(remain, 1) if remain else None,
                gross_mean_pct=mean([res[k]["gross_pct"] for k in range(len(rows)) if np.isfinite(nets[k])]),
                net_mean_pct=mean(v), net_median_pct=med(v), net_sum_pct=_r(float(v.sum()), 2) if len(v) else None,
                win_rate=_r(float(np.mean(v > 0))) if len(v) else None,
                cost_mean_pct=mean([res[k]["gross_pct"] - nets[k] for k in range(len(rows)) if np.isfinite(nets[k])]),
                ci=block_ci(v, P["syms"][rows][priced]) if len(v) else None,
                mdd=mdd, portfolio=port,
                exit_mix=dict(collections.Counter([res[k]["exit_reason"] for k in range(len(rows)) if np.isfinite(nets[k])])),
                selection=[[P["markets"][int(P["syms"][i])], int(P["as_of"][i])] for i in rows])


# ── 단계: prep ──────────────────────────────────────────────────────────────
TRAIN_END_ISO = "2026-11-14T04:00:00+09:00"
OOS_LO_ISO = "2026-11-14T08:05:00+09:00"


def _ts(s):
    return int(_dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S+09:00").replace(tzinfo=KST).timestamp())


TRAIN_END = _ts(TRAIN_END_ISO)
OOS_LO = _ts(OOS_LO_ISO)


def build_scores(P=None, Q=None):
    P = P or load_panel()
    Q = Q or load_quotes()
    h_panel = sha256_file(P52_PANEL)
    bad = {k: dict(expected=v, actual=h_panel) for k, v in P52_EXPECT.items()
           if k == "track_b_panel.npz" and h_panel != v}
    if bad:
        raise SystemExit("PANEL HASH MISMATCH %s" % bad)
    z = np.load(R1_PREP, allow_pickle=True)
    X3 = z["X3"].astype(np.float32)
    if len(X3) != len(P["y"]):
        raise SystemExit("X3 rows %d != panel rows %d" % (len(X3), len(P["y"])))
    r2 = load(R1_REQ2) or {}
    t15 = ((r2.get("per_horizon") or {}).get("15") or {}).get("composite") or {}
    params = t15.get("z_params") or []
    prec_th = float(t15.get("threshold"))
    r3m = load(R1_REQ3_MODEL) or {}
    rs = rule_score(P["X"])
    pre = combo_scores(params, P["X"], X3)
    chase = chase_scores(r3m, X3)
    sp, imp, depth = quote_cost(P, Q)
    R = struct_masks(P, sp, imp, depth)
    as_of = P["as_of"]
    train = as_of <= TRAIN_END
    oos = (as_of >= OOS_LO) & (as_of <= int(as_of.max()))
    S = dict(rule=rs.astype(np.float32), pre=pre.astype(np.float32), chase=chase.astype(np.float32),
             gate=R["gate"], chasing_state=R["chasing_state"],
             pre_flag=(pre >= prec_th), train=train, oos=oos,
             prec_th=prec_th, prec_params=params, chase_th=float(r3m.get("th")),
             spread=sp, impact=imp, depth=depth)
    return P, S


def stage_prep():
    t0 = time.time()
    P = load_panel()
    P, S = build_scores(P)
    np.savez_compressed(SCORES_NPZ, rule=S["rule"], pre=S["pre"], chase=S["chase"],
                        gate=S["gate"], chasing_state=S["chasing_state"], pre_flag=S["pre_flag"],
                        train=S["train"], oos=S["oos"])
    as_of, syms = P["as_of"], P["syms"]
    days = (as_of + 9 * 3600) // 86400
    oos = S["oos"]
    flags = S["pre_flag"]
    per_day = collections.Counter(days[oos & flags].tolist())
    n_rounds_oos = len(np.unique(as_of[oos]))
    out = dict(generated_at=now_iso(), task_version=TASK_VERSION,
               inputs=dict(panel=dict(path=str(P52_PANEL), sha256=sha256_file(P52_PANEL)),
                           bars=dict(path=str(P52_BARS), sha256=sha256_file(P52_BARS)),
                           events=dict(path=str(P52_EVENTS), sha256=sha256_file(P52_EVENTS), n=len(load_events())),
                           protocol=dict(path=str(P52_PROTO), sha256=sha256_file(P52_PROTO),
                                         spec_sha256=(load(P52_PROTO) or {}).get("spec_sha256")),
                           r1_prep=dict(path=str(R1_PREP), sha256=sha256_file(R1_PREP), rows=int(len(S["pre"]))),
                           r1_req2=dict(path=str(R1_REQ2), sha256=sha256_file(R1_REQ2), prec_th=S["prec_th"],
                                        note="T-15 복합 z 문턱은 R1 train 대조군 상위 5%로 고정된 값 — 재조정 없음"),
                           r1_req3_model=dict(path=str(R1_REQ3_MODEL), sha256=sha256_file(R1_REQ3_MODEL),
                                              chase_th=S["chase_th"], note="추격 위험 로지스틱은 R1 train A vs B 분리 최대로 고정")),
               panel=dict(rows=int(len(P["y"])), markets=len(P["markets"]), rounds=int(len(np.unique(as_of))),
                          span=[iso(int(as_of.min())), iso(int(as_of.max()))],
                          positives=int(P["y"].sum()),
                          label_observed=int(P["label_obs"].sum())),
               split=dict(train_end=TRAIN_END_ISO, oos_lo=OOS_LO_ISO, train_rows=int(S["train"].sum()),
                          oos_rows=int(oos.sum()), oos_days=_r((int(as_of[oos].max()) - int(as_of[oos].min())) / 86400.0, 2),
                          oos_events=int(len([e for e in load_events() if OOS_LO < e["onset_ts"] <= int(as_of.max())]))),
               rule=dict(natural_alerts=int((oos & (S["rule"] >= 1.0)).sum()),
                         precision=_r(float(P["y"][oos & (S["rule"] >= 1.0)].mean())),
                         per_day=_r(float((oos & (S["rule"] >= 1.0)).sum()) / max(1e-9, (int(as_of[oos].max()) - int(as_of[oos].min())) / 86400.0), 2)),
               precursor=dict(threshold=S["prec_th"], z_features=[p["feature"] for p in S["prec_params"]],
                              flagged_all=int(flags.sum()), flagged_oos=int((oos & flags).sum()),
                              flagged_per_day=_r(float((oos & flags).sum()) / max(1e-9, (int(as_of[oos].max()) - int(as_of[oos].min())) / 86400.0), 1),
                              flagged_per_round=_r(float((oos & flags).sum()) / max(1, n_rounds_oos), 2),
                              precision_oos=_r(float(P["y"][oos & flags].mean())),
                              rows_evaluated=int(len(P["y"])), rounds_evaluated=int(len(np.unique(as_of))),
                              per_day_flags={iso(int(d * 86400 - 9 * 3600))[:10]: int(c_) for d, c_ in sorted(per_day.items())},
                              note="58.1% 는 사건(T-15 참조행) 중심 포착률이다. 여기 수치는 302종목 전 행을 매 시점 평가한 실시간 부피다."),
               chasing=dict(threshold=S["chase_th"],
                            share_above=_r(float((S["chase"] >= S["chase_th"]).mean())),
                            state_share=_r(float(S["chasing_state"].mean())),
                            p50=_r(float(np.percentile(S["chase"], 50)), 4), p90=_r(float(np.percentile(S["chase"], 90)), 4)),
               gate=dict(pass_share=_r(float(S["gate"].mean())),
                         reasons={k: int(v) for k, v in
                                  dict(spread=int((S["spread"] > STRUCT["spread_max_pct"]).sum()),
                                       impact=int((S["impact"] > STRUCT["impact_max_pct"]).sum()),
                                       depth=int((S["depth"] < STRUCT["depth_min_krw"]).sum())).items()}),
               runtime_s=_r(time.time() - t0, 1))
    save(PREP_JSON, out)
    print(json.dumps({k: out[k] for k in ("panel", "split", "rule", "chasing", "gate")}, ensure_ascii=False, indent=1)[:1800])
    print("precursor flags/day", out["precursor"]["flagged_per_day"], "precision", out["precursor"]["precision_oos"])
    return P, S


# ── 수신 실측(항목3) ────────────────────────────────────────────────────────
def recv_stats():
    con = connect_ro()
    rows = con.execute("select market, bar_ts, received_at from bar_receipts").fetchall()
    con.close()
    if not rows:
        return dict(available=False, n=0, per_market={}, global_median_s=SLOW_RECEIPT_FALLBACK_S)
    lags = collections.defaultdict(list)
    all_lag = []
    for mk, bt, rt in rows:
        l = int(rt) - (int(bt) + 60)
        if l < -5:
            continue
        lags[mk].append(l)
        all_lag.append(l)
    per = {mk: float(np.median(v)) for mk, v in lags.items() if len(v) >= 5}
    all_lag = np.array(all_lag, dtype=np.float64)
    return dict(available=True, n=len(rows), markets=len(lags),
                per_market=per, global_median_s=float(np.median(all_lag)),
                p10=float(np.percentile(all_lag, 10)), p90=float(np.percentile(all_lag, 90)),
                share_le_30=float(np.mean(all_lag <= 30.1)), share_le_120=float(np.mean(all_lag <= 120)),
                window=[iso(min(int(r[1]) for r in rows)), iso(max(int(r[1]) for r in rows))],
                receipts_from=iso(min(int(r[2]) for r in rows)))


def stage_recv(P=None, S=None):
    t0 = time.time()
    P = P or load_panel()
    if S is None:
        P, S = build_scores(P)
    B = load_bars()
    ev = load_events()
    ev_oos = [e for e in ev if OOS_LO < e["onset_ts"] <= int(P["as_of"].max())]
    ev_by = collections.defaultdict(list)
    for e in ev_oos:
        ev_by[e["symbol"]].append(e["onset_ts"])
    oos = S["oos"]
    rs = S["rule"]
    rule_sel, rule_skip = select_budget(np.where(oos & (rs >= 1.0), rs, np.nan), P["as_of"], P["syms"])
    pre_sc = np.where(oos & S["pre_flag"], S["pre"], np.nan)
    pre_sel, pre_skip = select_budget(pre_sc, P["as_of"], P["syms"])
    R = recv_stats()
    recv_sym = R["per_market"]
    glob = R["global_median_s"]
    arms = {}
    for arm_nm, sel in (("rule", rule_sel), ("precursor", pre_sel)):
        for mode in ("instant", "fast", "fast_p90", "slow5", "slow5_p90"):
            arms["%s|%s" % (arm_nm, mode)] = eval_arm("%s|%s" % (arm_nm, mode), sel, P, B, mode, ev_oos, ev_by,
                                                      recv_sym, glob)
    # 실측 대조: 수신기록이 있는 구간에서 신호봉이 예산 안에 도착한 비율
    con = connect_ro()
    have = {(m, int(b)): int(rt) for m, b, rt in
            con.execute("select market, bar_ts, received_at from bar_receipts").fetchall()}
    con.close()
    probe = []
    for nm, sel in (("rule", rule_sel), ("precursor", pre_sel)):
        n_chk = n_slow_ok = n_fast_ok = 0
        for i in sel:
            mk = P["markets"][int(P["syms"][i])]
            bt = int(P["as_of"][i]) - 60          # 신호봉 시작
            v = have.get((mk, bt))
            if v is None:
                continue
            n_chk += 1
            lag = v - (bt + 60)
            n_fast_ok += int(lag <= FAST_RECEIPT_P50_S)
            n_slow_ok += int(lag <= glob)
        probe.append(dict(arm=nm, signals=len(sel), receipt_checked=n_chk,
                          signal_bar_within_fast=_r(n_fast_ok / n_chk) if n_chk else None,
                          signal_bar_within_slow_median=_r(n_slow_ok / n_chk) if n_chk else None))
    base = arms["rule|instant"]
    out = dict(generated_at=now_iso(), task_version=TASK_VERSION,
               receipt=dict(available=R["available"], n=R.get("n"), markets=R.get("markets"),
                            global_median_s=_r(glob, 1), p10=_r(R.get("p10"), 1), p90=_r(R.get("p90"), 1),
                            share_le_fast=_r(R.get("share_le_30")), share_le_120=_r(R.get("share_le_120")),
                            window=R.get("window"), receipts_from=R.get("receipts_from"),
                            per_market_median_s={k: _r(v, 1) for k, v in list(recv_sym.items())[:400]},
                            note="bar_receipts 는 2026-11-21 이후만 존재한다. 그 이전 회차는 실측 분포(전역 중앙)를 "
                                 "상수 지연으로 적용했다 — 실시간 관측이 아니라 모델이다."),
               mode_defs=dict(instant="T+68s (봉이 마감 즉시 가용하다는 이론 상한)",
                              fast="T+30.1s(실측 빠른수신 p50)+68s",
                              fast_p90="T+33.3s(실측 p90)+68s",
                              slow5="T+종목별 실측 수신지연 중앙+68s (없으면 전역 중앙 %.1fs)" % glob,
                              slow5_p90="T+종목별 수신지연×1.5+68s(스트레스)"),
               arms=arms, receipt_probe=probe,
               deltas=dict(fast_minus_slow_net_per_trade=_r((arms["rule|fast"]["net_mean_pct"] or 0) - (arms["rule|slow5"]["net_mean_pct"] or 0), 4),
                           fast_minus_slow_sum_pct=_r((arms["rule|fast"]["net_sum_pct"] or 0) - (arms["rule|slow5"]["net_sum_pct"] or 0), 2),
                           instant_minus_fast_net_per_trade=_r((arms["rule|instant"]["net_mean_pct"] or 0) - (arms["rule|fast"]["net_mean_pct"] or 0), 4)),
               entry_rule="결정시각 이후 **마감**되는 첫 1분봉 종가. recv_ts 이전 가격은 쓰지 않는다(과거 가격 선취 금지).",
               runtime_s=_r(time.time() - t0, 1))
    save(RECV_JSON, out)
    print(json.dumps({k: dict(n=v["signals"], net=v["net_mean_pct"], sum=v["net_sum_pct"],
                              win=v["win_rate"], rec=v["recall"], mdd=(v["mdd"] or {}).get("mdd_pp"))
                      for k, v in arms.items()}, ensure_ascii=False, indent=1)[:2200])
    return out


# ── 단계: 항목4 전조 실시간 탐지기 ─────────────────────────────────────────
def _skip_summary(skipped, P, S, top=25):
    c = collections.Counter(r for _, r in skipped)
    days = collections.Counter()
    for i, _r_ in skipped:
        days[iso(int((P["as_of"][i] + 9 * 3600) // 86400 * 86400 - 9 * 3600))[:10]] += 1
    lst = [[P["markets"][int(P["syms"][i])], iso(int(P["as_of"][i])), reason,
            _r(float(S["pre"][i])), _r(float(S["chase"][i]))] for i, reason in skipped[:top]]
    return dict(total=len(skipped), by_reason=dict(c), distinct_symbols=len({int(P["syms"][i]) for i, _ in skipped}),
                per_day={k: int(v) for k, v in sorted(days.items())}, sample=lst,
                note="예산·쿨다운으로 **거래하지 않은** 후보다. 삭제하지 않고 전부 센다.")


def build_arm_selections(P, S):
    oos = S["oos"]
    rs = S["rule"]
    pre = S["pre"]
    rule_sc = np.where(oos & (rs >= 1.0), rs, np.nan)
    pre_sc = np.where(oos & S["pre_flag"], pre, np.nan)
    pre_nc = np.where(oos & S["pre_flag"] & (S["chase"] < S["chase_th"]), pre, np.nan)
    rule_sel, rule_skip = select_budget(rule_sc, P["as_of"], P["syms"])
    pre_sel, pre_skip = select_budget(pre_sc, P["as_of"], P["syms"])
    pre_rule_sel, pre_rule_skip = select_fill(rule_sc, pre_sc, P)
    pre_nc_sel, pre_nc_skip = select_budget(pre_nc, P["as_of"], P["syms"])
    return dict(rule_sel=rule_sel, rule_skip=rule_skip, rule_sc=rule_sc,
                pre_sel=pre_sel, pre_skip=pre_skip, pre_sc=pre_sc,
                pre_rule_sel=pre_rule_sel, pre_rule_skip=pre_rule_skip,
                pre_nc_sel=pre_nc_sel, pre_nc_skip=pre_nc_skip)


def eval_context(P=None, S=None):
    P = P or load_panel()
    if S is None:
        P, S = build_scores(P)
    ev = load_events()
    ev_oos = [e for e in ev if OOS_LO < e["onset_ts"] <= int(P["as_of"].max())]
    ev_by = collections.defaultdict(list)
    for e in ev_oos:
        ev_by[e["symbol"]].append(e["onset_ts"])
    return P, S, ev_oos, ev_by


def stage_precursor(P=None, S=None, B=None, ctx=None):
    t0 = time.time()
    if ctx is None:
        ctx = eval_context(P, S)
    P, S, ev_oos, ev_by = ctx
    B = B or load_bars()
    R = recv_stats()
    recv_sym, glob = R["per_market"], R["global_median_s"]
    sel = build_arm_selections(P, S)
    arms = {}
    for nm, rows in (("A_rule", sel["rule_sel"]), ("A_pre", sel["pre_sel"]),
                     ("A_pre_rule", sel["pre_rule_sel"]), ("A_pre_nochase", sel["pre_nc_sel"])):
        for mode in ("fast", "slow5"):
            arms["%s|%s" % (nm, mode)] = eval_arm("%s|%s" % (nm, mode), rows, P, B, mode, ev_oos, ev_by, recv_sym, glob)
    # 전 행 평가 요약(302종목 × 매 회차)
    oos = S["oos"]
    as_of = P["as_of"]
    days = (as_of + 9 * 3600) // 86400
    span_days = (int(as_of[oos].max()) - int(as_of[oos].min())) / 86400.0
    flags = S["pre_flag"]
    per_round = np.array([int((oos & flags & (as_of == r)).sum()) for r in np.unique(as_of[oos])])
    # 사건 중심 vs 실시간 — T-15 참조행(같은 종목·같은 사건)에서의 포착률로 계산한다.
    refs = (load(OUT / "r1_req2_refrows.json") or {}).get("15") or []
    ref_oos = [r for r in refs if OOS_LO < int(as_of[r["row"]]) <= int(as_of.max())]
    ref_rows = np.array([r["row"] for r in ref_oos], dtype=np.int64) if ref_oos else np.array([], dtype=np.int64)
    ref_flag = flags[ref_rows] if len(ref_rows) else np.array([], dtype=bool)
    ev_flagged = int(ref_flag.sum())
    n_ref = int(len(ref_rows))
    pre_cap_all = match_events(np.where(oos & flags)[0], P, ev_by)
    # 참조행에서 잡힌 사건 중 예산 후에도 남는 비율
    def ref_capture_rate(sel_rows):
        sel_by = collections.defaultdict(list)
        for i in sel_rows:
            sel_by[P["markets"][int(P["syms"][i])]].append(int(as_of[i]))
        ok = 0
        for r in ref_oos:
            if not flags[r["row"]]:
                continue
            mk = P["markets"][int(P["syms"][r["row"]])]
            if any(t_ < r["onset"] <= t_ + HORIZON * 60 for t_ in sel_by.get(mk, [])):
                ok += 1
        return ok / max(1, ev_flagged)
    ref_after = dict(pre=_r(ref_capture_rate(sel["pre_sel"])), rule=_r(ref_capture_rate(sel["rule_sel"])),
                     pre_rule=_r(ref_capture_rate(sel["pre_rule_sel"])))
    a_pre = arms["A_pre|fast"]
    a_rule = arms["A_rule|fast"]
    a_combo = arms["A_pre_rule|fast"]
    out = dict(generated_at=now_iso(), task_version=TASK_VERSION,
               all_symbol_eval=dict(markets=len(P["markets"]), rounds=int(len(np.unique(as_of))),
                                    rows=int(len(as_of)), oos_rows=int(oos.sum()), oos_days=_r(span_days, 2),
                                    flagged_rows_oos=int((oos & flags).sum()),
                                    flagged_per_day=_r(float((oos & flags).sum()) / max(1e-9, span_days), 1),
                                    flagged_share_rows=_r(float(flags[oos].mean())),
                                    flags_per_round_median=med(per_round, 1), flags_per_round_p90=pctl(per_round, 0.9, 1),
                                    flags_per_round_max=int(per_round.max()) if len(per_round) else 0,
                                    rounds_with_any_flag=int((per_round > 0).sum()),
                                    precision_at_flag=_r(float(P["y"][oos & flags].mean())),
                                    note="302종목 전 행을 매 5분 회차 평가한 실시간 부피다. R1 이 보고한 173건/일은 "
                                         "대조군 표본 기준 외삽이었고, 같은 문턱의 실제 전 종목 알림은 이 값이다."),
               event_centric_bridge=dict(events_evaluable=len(ev_oos), refs_evaluable=n_ref,
                                         events_flagged_at_T15=int(ev_flagged),
                                         capture_at_T15_ref=_r(ev_flagged / max(1, n_ref)),
                                         capture_all_rows_matched=int(len(pre_cap_all)),
                                         capture_after_budget_pre=_r(a_pre["recall"]),
                                         capture_after_budget_rule=_r(a_rule["recall"]),
                                         capture_after_budget_pre_rule=_r(a_combo["recall"]),
                                         ref_flagged_kept_after_budget=ref_after,
                                         note="58.1% = 사건 참조행(T-15·같은 종목)에서의 포착률이다. 전 종목·전 회차 플래그를 60분 창으로 "
                                              "합집합하면 사실상 모든 사건이 걸린다(의미 없음). 예산 15/일을 걸면 남는 비율은 ref_flagged_kept_after_budget."),
               arms=arms,
               budget=dict(per_day=BUDGET_PER_DAY, cooldown_min=COOLDOWN_MIN, identical_across_arms=True),
               non_traded=dict(A_rule=_skip_summary(sel["rule_skip"], P, S),
                               A_pre=_skip_summary(sel["pre_skip"], P, S),
                               A_pre_rule=_skip_summary(sel["pre_rule_skip"], P, S),
                               A_pre_nochase=_skip_summary(sel["pre_nc_skip"], P, S),
                               A_pre_flagged_pool=int((oos & flags).sum())),
               runtime_s=_r(time.time() - t0, 1))
    save(PREC_JSON, out)
    print(json.dumps({k: dict(n=v["signals"], net=v["net_mean_pct"], sum=v["net_sum_pct"], win=v["win_rate"],
                              rec=v["recall"], mdd=(v["mdd"] or {}).get("mdd_pp")) for k, v in arms.items()},
                     ensure_ascii=False, indent=1)[:2400])
    return out


# ── 단계: 항목5 추격 차단 vs 순위 하향 ─────────────────────────────────────
LAMBDA_GRID = [0.0, 0.25, 0.5, 1.0, 2.0, 4.0, 8.0]


def pick_lambda_train(P, S):
    """λ 는 **train 구간에서만** 고른다(패널 즉시지연 순손익 합 최대, 거래 유지 ≥30%)."""
    tr = S["train"]
    rs, chase = S["rule"], S["chase"]
    base_sc = np.where(tr & (rs >= 1.0), rs, np.nan)
    base_sel, _ = select_budget(base_sc, P["as_of"], P["syms"])
    base_n = len(base_sel)
    grid = []
    for lam in LAMBDA_GRID:
        sc = np.where(tr & (rs >= 1.0), rs - lam * chase, np.nan)
        picked, _ = select_budget(sc, P["as_of"], P["syms"])
        nets = P["net_base"][picked]
        nets = nets[np.isfinite(nets)]
        grid.append(dict(lam=lam, trades=int(len(picked)), kept_share=_r(len(picked) / max(1, base_n)),
                         net_sum_pct=_r(float(nets.sum()), 2) if len(nets) else None,
                         net_mean_pct=mean(nets), win_rate=_r(float(np.mean(nets > 0))) if len(nets) else None,
                         feasible=bool(len(picked) >= max(10, int(0.30 * base_n)))))
    feas = [g for g in grid if g["feasible"]] or grid
    best = max(feas, key=lambda g: (g["net_sum_pct"] if g["net_sum_pct"] is not None else -1e9))
    return dict(base_trades=base_n, grid=grid, chosen_lam=best["lam"], chosen_by="train 순손익 합 최대(거래 ≥30% 유지)",
                note="λ 도 train 전용 선택이다. OOS 손익을 보고 바꾸지 않는다.")


def stage_chasing(P=None, S=None, B=None, ctx=None):
    t0 = time.time()
    if ctx is None:
        ctx = eval_context(P, S)
    P, S, ev_oos, ev_by = ctx
    B = B or load_bars()
    R = recv_stats()
    recv_sym, glob = R["per_market"], R["global_median_s"]
    oos, rs, chase = S["oos"], S["rule"], S["chase"]
    lam = pick_lambda_train(P, S)
    bases = dict(rule=np.where(oos & (rs >= 1.0), rs, np.nan),
                 combo=np.where(oos & ((rs >= 1.0) | S["pre_flag"]),
                                10.0 * (rs >= 1.0) + np.where(rs >= 1.0, rs, S["pre"]), np.nan))
    out_bases = {}
    for bname, bsc in bases.items():
        base_sel, _ = select_budget(bsc, P["as_of"], P["syms"])
        hard_sc = np.where(np.isfinite(bsc) & (chase < S["chase_th"]), bsc, np.nan)
        hard_sel, _ = select_budget(hard_sc, P["as_of"], P["syms"])
        soft_sc = np.where(np.isfinite(bsc), bsc - lam["chosen_lam"] * chase, np.nan)
        soft_sel, _ = select_budget(soft_sc, P["as_of"], P["syms"])
        arms = {}
        for nm, rows in (("base", base_sel), ("hard", hard_sel), ("soft", soft_sel)):
            for mode in ("fast", "slow5"):
                arms["%s|%s" % (nm, mode)] = eval_arm("%s|%s" % (nm, mode), rows, P, B, mode, ev_oos, ev_by, recv_sym, glob)
        # 놓친 급등·대체 진입
        detail = {}
        for nm, rows in (("hard", hard_sel), ("soft", soft_sel)):
            base_rows = set(int(x) for x in base_sel)
            rows_s = set(int(x) for x in rows)
            removed = sorted(base_rows - rows_s)
            added = sorted(rows_s - base_rows)
            base_cap = match_events(base_sel, P, ev_by)
            cap = match_events(rows, P, ev_by)
            missed = sorted(set(base_cap) - set(cap))
            missed_rows = []
            for mk, on in missed:
                # 그 사건을 잡고 있던 base 행
                for i in base_sel:
                    if P["markets"][int(P["syms"][i])] == mk and int(P["as_of"][i]) < on <= int(P["as_of"][i]) + HORIZON * 60:
                        missed_rows.append(dict(symbol=mk, onset=iso(on), base_row_net_pct=_r(float(P["net_base"][i])),
                                                chase=_r(float(chase[i])), y=int(P["y"][i])))
                        break
            rem_net = P["net_base"][removed]; rem_net = rem_net[np.isfinite(rem_net)]
            add_net = P["net_base"][added]; add_net = add_net[np.isfinite(add_net)]
            # 대체 진입의 실제 실행(fast) 순손익
            res_add = sim_rows(np.array(added, dtype=np.int64), P, B, "fast", recv_sym, glob, cache_tag="chase")
            nets_add_fast = nets_from(res_add, P, np.array(added, dtype=np.int64))
            nets_add_fast = nets_add_fast[np.isfinite(nets_add_fast)]
            subs_detail = [[P["markets"][int(P["syms"][i])], iso(int(P["as_of"][i])),
                            _r(float(P["net_base"][i])) if np.isfinite(P["net_base"][i]) else None,
                            _r(float(chase[i])), int(P["y"][i])] for i in added[:100]]
            rem_detail = [[P["markets"][int(P["syms"][i])], iso(int(P["as_of"][i])),
                           _r(float(P["net_base"][i])) if np.isfinite(P["net_base"][i]) else None,
                           _r(float(chase[i])), int(P["y"][i])] for i in removed[:100]]
            detail[nm] = dict(removed_from_selection=int(len(removed)), added_substitutes=int(len(added)),
                              substitutes_detail=subs_detail, removed_detail=rem_detail,
                              removed_panel_net_mean_pct=mean(rem_net), removed_panel_net_sum_pct=_r(float(rem_net.sum()), 2) if len(rem_net) else None,
                              removed_chasing_state=int(sum(1 for i in removed if S["chasing_state"][i])),
                              substitutes_net_mean_pct_fast=mean(nets_add_fast),
                              substitutes_net_sum_pct_fast=_r(float(nets_add_fast.sum()), 2) if len(nets_add_fast) else None,
                              missed_surges=int(len(missed)), missed_surge_list=missed_rows[:100],
                              net_delta_after_minus_base_pct=_r((arms[nm + "|fast"]["net_sum_pct"] or 0) - (arms["base|fast"]["net_sum_pct"] or 0), 2),
                              recall_delta=_r(((arms[nm + "|fast"]["recall"] or 0) - (arms["base|fast"]["recall"] or 0)), 4))
        out_bases[bname] = dict(arms=arms, detail=detail)
    # 동일 점수 사용 증명: 두 방식이 같은 chase 벡터·같은 문턱을 쓴다
    out = dict(generated_at=now_iso(), task_version=TASK_VERSION,
               chasing_score=dict(source="R1 요구3 추격 위험 로지스틱(고정)", threshold=S["chase_th"],
                                  same_score_both_modes=True,
                                  share_above_threshold_all_rows=_r(float((chase >= S["chase_th"]).mean()))),
               lambda_train=lam, bases=out_bases,
               runtime_s=_r(time.time() - t0, 1))
    save(CHASE_JSON, out)
    for b in out_bases:
        print(b, json.dumps({k: dict(n=v["signals"], net=v["net_mean_pct"], sum=v["net_sum_pct"], rec=v["recall"],
                                     missed=(out_bases[b]["detail"].get(k.split("|")[0]) or {}).get("missed_surges"),
                                     sub=(out_bases[b]["detail"].get(k.split("|")[0]) or {}).get("substitutes_net_mean_pct_fast"))
                             for k, v in out_bases[b]["arms"].items() if k.endswith("|fast")}, ensure_ascii=False))
    return out


# ── 항목6·7: 신선 특징 빌더(DB 직접, 패널과 같은 정의) ──────────────────────
def _db_bars(market, from_kst):
    con = connect_ro()
    rows = con.execute("select ts_kst, open, high, low, close, volume from candles_1m "
                       "where market=? and ts_kst>=? order by ts_kst", (market, from_kst)).fetchall()
    con.close()
    if not rows:
        return None
    ts = np.array([int(_dt.datetime.strptime(r[0], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp()) for r in rows],
                  dtype=np.int64)
    return dict(ts=ts, open=np.array([r[1] for r in rows], dtype=np.float64),
                high=np.array([r[2] for r in rows], dtype=np.float64),
                low=np.array([r[3] for r in rows], dtype=np.float64),
                close=np.array([r[4] for r in rows], dtype=np.float64),
                vol=np.array([r[5] for r in rows], dtype=np.float64))


def _rounds_between(lo, hi):
    first = int(math.ceil((lo + 60) / 300.0) * 300)
    return np.arange(first, hi + 1, 300, dtype=np.int64)


def fresh_rows(markets, rounds, bar_from_iso, markets_filter=None):
    """DB 1분봉 → 회차별 결정시점 특징(패널과 동일 정의). 미래 봉은 쓰지 않는다."""
    out = []
    for s, mk in enumerate(markets):
        if markets_filter is not None and mk not in markets_filter:
            continue
        B = _db_bars(mk, bar_from_iso)
        if B is None or len(B["ts"]) < 30:
            continue
        ts, c, h, l, v = B["ts"], B["close"], B["high"], B["low"], B["vol"]
        n = len(ts)
        cs_v = np.concatenate([[0.0], np.cumsum(v)])
        cs_v2 = np.concatenate([[0.0], np.cumsum(v * v)])
        val = c * v
        cs_val = np.concatenate([[0.0], np.cumsum(val)])
        ratio = (h - l) / np.where(c > 0, c, np.nan)
        cs_ratio = np.concatenate([[0.0], np.cumsum(np.nan_to_num(ratio, nan=0.0))])
        r1bar = np.full(n, np.nan)
        r1bar[1:] = c[1:] / np.where(c[:-1] > 0, c[:-1], np.nan) - 1.0
        csx = np.concatenate([[0.0], np.cumsum(np.nan_to_num(r1bar, nan=0.0))])
        csx2 = np.concatenate([[0.0], np.cumsum(np.nan_to_num(r1bar, nan=0.0) ** 2)])
        csc = np.concatenate([[0.0], np.cumsum(np.isfinite(r1bar).astype(np.float64))])
        r5bar = np.full(n, np.nan)
        r5bar[5:] = np.where(c[:-5] > 0, c[5:] / c[:-5] - 1.0, np.nan)
        flag5 = np.nan_to_num(r5bar, nan=-1.0) >= SURGE
        csf = np.concatenate([[0.0], np.cumsum(flag5.astype(np.float64))])
        idx_arr = np.arange(n, dtype=np.float64)
        last_flag = np.maximum.accumulate(np.where(flag5, idx_arr, -1.0))
        day = (ts // 86400).astype(np.int64)
        dh = np.full(n, np.nan); dl = np.full(n, np.nan)
        for d in np.unique(day):
            cc = np.where(day == d)[0]
            dh[cc] = np.fmax.accumulate(h[cc]); dl[cc] = np.fmin.accumulate(l[cc])
        j = np.searchsorted(ts, rounds - 60, side="right") - 1
        have = j >= 0
        jc = np.clip(j, 0, n - 1)
        k60 = np.searchsorted(ts, rounds - 3600, side="left")
        obs60 = np.where(have, j + 1 - k60, 0)
        hist = (rounds - int(ts[0])) >= 3600
        sel = have & (c[jc] >= MIN_PRICE) & hist & (v[jc] > 0) & (obs60 >= MIN_OBS_PAST)
        idx = np.where(sel)[0]
        if len(idx) == 0:
            continue
        r = rounds[idx]; jj = j[idx]; cj = c[jj]

        def price_at(w):
            p = np.searchsorted(ts, r - int(w * 60), side="right") - 1
            okk = p >= 0
            return np.where(okk, cj / np.where(okk, c[np.clip(p, 0, n - 1)], 1.0) - 1.0, np.nan)

        lo5 = np.searchsorted(ts, r - 300, side="left"); lo60 = np.searchsorted(ts, r - 3600, side="left")
        v5 = cs_v[jj + 1] - cs_v[lo5]; v60 = cs_v[jj + 1] - cs_v[lo60]
        tv60 = cs_val[jj + 1] - cs_val[lo60]
        mean60 = v60 / 60.0
        var60 = np.maximum((cs_v2[jj + 1] - cs_v2[lo60]) / 60.0 - mean60 ** 2, 0.0)
        zvol = np.where(var60 > 1e-12, (v5 / 5.0 - mean60) / np.sqrt(var60), np.nan)
        lo15 = np.searchsorted(ts, r - 900, side="left")
        v15 = cs_v[jj + 1] - cs_v[lo15]
        a0 = np.maximum(0, jj - 13)
        cnt14 = jj + 1 - a0
        atr = np.where(cnt14 > 0, (cs_ratio[jj + 1] - cs_ratio[a0]) / np.maximum(cnt14, 1), np.nan) * 100.0
        def _rng(lo_arr):
            o = []
            for k in range(len(idx)):
                a_, b_ = int(lo_arr[k]), int(jj[k]) + 1
                o.append((h[a_:b_].max() - l[a_:b_].min()) / cj[k] if b_ > a_ and cj[k] > 0 else np.nan)
            return np.array(o, dtype=np.float64)
        rng15 = _rng(lo15)
        rng60 = _rng(lo60)
        ret5_list = []
        for sft in range(6):
            br = r - 300 * sft
            pnow = np.searchsorted(ts, br - 300, side="right") - 1   # 패널 price_at(5, br) 와 동일
            pprev = np.searchsorted(ts, br - 600, side="right") - 1  # 패널 price_at(10, br) 와 동일
            okk = (pnow >= 0) & (pprev >= 0)
            ret5_list.append(np.where(okk, c[np.clip(pnow, 0, n - 1)] / np.where(okk, c[np.clip(pprev, 0, n - 1)], 1.0) - 1.0, np.nan))
        ret5max = np.nanmax(np.vstack(ret5_list), axis=0)
        lo30 = np.searchsorted(ts, r - 1800, side="left")
        cnt30 = csc[jj + 1] - csc[lo30]
        m30 = np.where(cnt30 > 1, (csx[jj + 1] - csx[lo30]) / np.maximum(cnt30, 1), np.nan)
        var30 = np.where(cnt30 > 1, (csx2[jj + 1] - csx2[lo30]) / np.maximum(cnt30, 1) - m30 ** 2, np.nan)
        rvol30 = np.sqrt(np.maximum(var30, 0.0))
        r_break = csf[jj + 1] - csf[lo60]
        since_surge = np.where(last_flag[jj] >= 0, jj - last_flag[jj], 240.0)
        # 회전 급증 경과(봉 거래대금 > 직전 60봉 평균의 5배)
        kk2 = np.arange(n)
        lo60b = np.maximum(0, kk2 - 59)
        tv_m60 = (cs_val[kk2 + 1] - cs_val[lo60b]) / np.maximum(1, kk2 + 1 - lo60b)
        spike = val > 5.0 * tv_m60
        last_spike = np.maximum.accumulate(np.where(spike, idx_arr, -1.0))
        since_spike = np.where(last_spike[jj] >= 0, jj - last_spike[jj], 240.0)
        tv5 = cs_val[jj + 1] - cs_val[lo5]
        Xf = dict(f_ret_5m=price_at(5), f_ret_15m=price_at(15), f_ret_30m=price_at(30), f_ret_60m=price_at(60),
                  f_range_15m=rng15, f_range_60m=rng60, f_z_vol_5m=zvol, f_atr14_pct=atr,
                  f_intraday_pos=(cj - dl[jj]) / np.where(dh[jj] > dl[jj], dh[jj] - dl[jj], np.nan),
                  f_dist_day_low=cj / np.where(dl[jj] > 0, dl[jj], np.nan) - 1.0,
                  a_obs60=obs60[idx].astype(np.float64), a_tv60_krw=tv60,
                  a_last_age_min=(r - (ts[jj] + 60)) / 60.0, a_ret5max30=ret5max,
                  a_prior_surge30=(ret5max >= SURGE).astype(np.float64),
                  r_ret1=price_at(1), r_ret3=price_at(3), r_ret5=price_at(5), r_ret15=price_at(15),
                  r_ret30=price_at(30),
                  r_v5v60=np.where(v60 > 0, v5 / (v60 / 12.0), np.nan),
                  r_tv5v60=np.where(tv60 > 0, tv5 / (tv60 / 12.0), np.nan),
                  r_rvol30=rvol30, r_break_cnt60=r_break,
                  r_since_surge=np.minimum(since_surge, 240.0),
                  r_since_tvspike=np.minimum(since_spike, 240.0),
                  r_range15=rng15, r_atr14=atr, r_max_ret5_30=ret5max)
        for k in range(len(idx)):
            out.append(dict(market=mk, s=s, as_of=int(r[k]), **{nm: float(Xf[nm][k]) for nm in Xf}))
    return out


def score_fresh(rows, S):
    """고정 파라미터로 신선 행 점수(규칙·전조·추격·구조)."""
    n = len(rows)
    X = np.full((n, len(FEATURES)), np.nan, dtype=np.float32)
    X3 = np.full((n, len(X3_NAMES)), np.nan, dtype=np.float32)
    for k, r in enumerate(rows):
        for nm in FEATURES:
            if nm in r:
                X[k, FI[nm]] = r[nm]
        for nm in X3_NAMES:
            if nm in r:
                X3[k, X3_NAMES.index(nm)] = r[nm]
    rule = rule_score(X)
    pre = combo_scores(S["prec_params"], X, X3)
    r3m = load(R1_REQ3_MODEL) or {}
    chase = chase_scores(r3m, X3)
    Q = load_quotes() or {}
    per = Q.get("measured") or {}
    sp51 = Q.get("spread_measured_51") or {}
    dflt = Q.get("default") or {}
    sp = np.array([float(sp51.get(r["market"], (per.get(r["market"]) or {}).get("spread_pct", dflt.get("spread_pct", 0.3765)))) for r in rows])
    imp = np.array([float((per.get(r["market"]) or {}).get("impact_1m_pct", dflt.get("impact_1m_pct", 0.0))) for r in rows])
    depth = np.array([float((per.get(r["market"]) or {}).get("depth_ask_krw", dflt.get("depth_ask_krw", 3.0e7))) for r in rows])
    Pra = dict(X=X, syms=np.arange(n))
    g = lambda nm: X[:, FI[nm]].astype(np.float64)  # noqa: E731
    prior = g("a_prior_surge30") >= 0.5
    oe = STRUCT["overext"]
    bad = ((sp > STRUCT["spread_max_pct"]) | (imp > STRUCT["impact_max_pct"]) | (depth < STRUCT["depth_min_krw"])
           | (np.nan_to_num(g("a_tv60_krw"), nan=0.0) < STRUCT["tv60_min_krw"])
           | (np.nan_to_num(g("a_obs60"), nan=0.0) < STRUCT["obs60_min"])
           | (np.nan_to_num(g("a_last_age_min"), nan=99.0) > STRUCT["last_age_max_min"])
           | (np.nan_to_num(g("f_ret_30m"), nan=0.0) >= oe["ret30_max"])
           | ((np.nan_to_num(g("f_ret_15m"), nan=0.0) >= oe["ret15_max"]) & (np.nan_to_num(g("f_intraday_pos"), nan=0.0) >= oe["pos_min"]))
           | prior)
    return dict(X=X, X3=X3, rule=rule, pre=pre, chase=chase, gate=~bad, spread=sp, impact=imp, depth=depth)


# ── 호가 스냅샷(양쪽 VWAP·잔량) ─────────────────────────────────────────────
def orderbook_snapshot(markets):
    out = {}
    if not markets:
        return out
    url = "https://api.upbit.com/v1/orderbook?markets=" + ",".join(markets)
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "p54-trackB-research"})
        with urllib.request.urlopen(req, timeout=12) as resp:
            data = json.loads(resp.read().decode())
    except Exception as e:  # noqa: BLE001
        return {"_error": type(e).__name__ + ": " + str(e)[:120]}
    for b in data:
        units = b.get("orderbook_units") or []
        if not units:
            continue
        ask1, bid1 = float(units[0]["ask_price"]), float(units[0]["bid_price"])
        # 100만원 매수(ask 상향)·매도(bid 하향) VWAP
        def walk(key, budget=ORDER_KRW):
            spent = qty = 0.0
            for u in units:
                px = float(u[key]); sz = float(u["ask_size"] if key == "ask_price" else u["bid_size"])
                take = min(px * sz, budget - spent)
                qty += take / px
                spent += take
                if spent >= budget - 1e-9:
                    break
            return (spent / qty if qty > 0 else None), spent
        buy_vwap, buy_fill = walk("ask_price")
        sell_vwap, sell_fill = walk("bid_price")
        out[b["market"]] = dict(observed_at=int(b.get("timestamp", 0) // 1000), best_bid=bid1, best_ask=ask1,
                                spread_pct=round((ask1 / bid1 - 1.0) * 100.0, 4) if bid1 > 0 else None,
                                buy_vwap=round(buy_vwap, 8) if buy_vwap else None,
                                sell_vwap=round(sell_vwap, 8) if sell_vwap else None,
                                depth_ask_krw=round(float(sum(float(u["ask_price"]) * float(u["ask_size"]) for u in units)), 0),
                                depth_bid_krw=round(float(sum(float(u["bid_price"]) * float(u["bid_size"]) for u in units)), 0),
                                vwap_fill_krw=round(float(buy_fill), 0), fillable_1m=buy_fill >= ORDER_KRW - 1.0,
                                levels=len(units))
    return out


# ── 원형 선택·동결 ─────────────────────────────────────────────────────────
P1 = dict(id="P1_rule_struct", role="fixed", name="규칙+구조필터",
          rule="f_z_vol_5m>=2.5 & f_ret_5m>=1% (52차 규칙)",
          gate="52차 stage2 구조필터(스프레드·충격·잔량·유동성·신선도·과열) 그대로",
          budget=BUDGET_PER_DAY, cooldown_min=COOLDOWN_MIN, lag="fast(T+30.1s+68s)",
          exit_rule=dict(tp_pct=TP_PCT, sl_pct=SL_PCT, hold_min=HORIZON, sl_first=True),
          cost="net = gross - 0.10 - spread*1.0 - impact")
P2 = dict(id="P2_natural_rule_chase_demote", role="exploration", name="자연발생 규칙+추격 위험 순위 하향",
          rule="f_z_vol_5m>=2.5 & f_ret_5m>=1% (예산 없는 자연 발생 후보 전체)",
          rank="rule_score - 1.0 * p_chase (추격 위험 확률 1단위 감점, 하드 차단 없음)",
          chase_model="R1 요구3 로지스틱(고정 계수·문턱 0.35는 기록용, 차단에는 쓰지 않음)",
          budget=BUDGET_PER_DAY, cooldown_min=COOLDOWN_MIN, lag="fast(T+30.1s+68s)",
          exit_rule=dict(tp_pct=TP_PCT, sl_pct=SL_PCT, hold_min=HORIZON, sl_first=True),
          cost="net = gross - 0.10 - spread*1.0 - impact")


def canon_sha(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, ensure_ascii=False,
                                     separators=(",", ":")).encode()).hexdigest()


def p1_selection(P, S):
    return select_budget(np.where(S["oos"] & S["gate"] & (S["rule"] >= 1.0), S["rule"], np.nan),
                         P["as_of"], P["syms"])[0]


def p2_selection(P, S, lam=1.0):
    return select_budget(np.where(S["oos"] & (S["rule"] >= 1.0), S["rule"] - lam * S["chase"], np.nan),
                         P["as_of"], P["syms"])[0]


def init_ledger():
    con = sqlite3.connect(str(LEDGER_DB))
    con.executescript("""
    CREATE TABLE IF NOT EXISTS prototypes(
      proto_id TEXT PRIMARY KEY, role TEXT, name TEXT, params_json TEXT, param_sha256 TEXT,
      code_sha256 TEXT, frozen_at TEXT, evaluation_start TEXT, promotion_min_days INT,
      promotion_min_trades INT, promotion_ci_lower_gt REAL, status TEXT, notes TEXT);
    CREATE TABLE IF NOT EXISTS signals(
      id INTEGER PRIMARY KEY AUTOINCREMENT, proto_id TEXT, market TEXT, signal_at INTEGER,
      decision_at INTEGER, phase TEXT, rank_score REAL, rule_score REAL, pre_score REAL, chase REAL,
      gate_pass INT, entry_at INTEGER, entry_px REAL, exit_at INTEGER, exit_reason TEXT, exit_px REAL,
      gross_pct REAL, net_pct REAL, quote_status TEXT, created_at TEXT,
      UNIQUE(proto_id, market, signal_at));
    CREATE TABLE IF NOT EXISTS quote_obs(
      id INTEGER PRIMARY KEY AUTOINCREMENT, proto_id TEXT, market TEXT, leg TEXT, observed_at INTEGER,
      best_bid REAL, best_ask REAL, spread_pct REAL, buy_vwap REAL, sell_vwap REAL,
      depth_bid_krw REAL, depth_ask_krw REAL, vwap_fill_krw REAL, fillable_1m INT, source TEXT);
    CREATE TABLE IF NOT EXISTS quote_pnl(
      id INTEGER PRIMARY KEY AUTOINCREMENT, signal_id INTEGER, market TEXT, proto_id TEXT,
      entry_buy_vwap REAL, exit_sell_vwap REAL, gross_pct REAL, fee_pct REAL, net_pct REAL,
      entry_fillable INT, exit_fillable INT, both_sides_observed INT, note TEXT,
      UNIQUE(signal_id));
    CREATE TABLE IF NOT EXISTS gate_state(
      id INTEGER PRIMARY KEY, computed_at TEXT, measured_days REAL, forward_signals INT,
      quote_verified_trades INT, ci_lower REAL, promotion_ok INT, note TEXT);
    CREATE TABLE IF NOT EXISTS runs(id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT, stage TEXT, note TEXT);
    """)
    con.commit()
    return con


def insert_signal(con, proto_id, row, sc, phase, trade, created):
    con.execute("""INSERT OR IGNORE INTO signals(proto_id, market, signal_at, decision_at, phase, rank_score,
                   rule_score, pre_score, chase, gate_pass, entry_at, entry_px, exit_at, exit_reason, exit_px,
                   gross_pct, net_pct, quote_status, created_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (proto_id, row["market"], int(row["as_of"]), int(row["as_of"]) + int(FAST_RECEIPT_P50_S + PROC_LAG_S),
                 phase, float(sc["rank"]), float(sc["rule"]), float(sc["pre"]), float(sc["chase"]),
                 int(bool(sc["gate"])), trade.get("entry_at"), trade.get("entry_px"), trade.get("exit_at"),
                 trade.get("exit_reason"), trade.get("exit_px"), trade.get("gross_pct"), trade.get("net_pct"),
                 trade.get("quote_status", "pending"), created))
    return con.execute("SELECT id FROM signals WHERE proto_id=? AND market=? AND signal_at=?",
                       (proto_id, row["market"], int(row["as_of"]))).fetchone()[0]


def fresh_trade(market, decision_ts, bars):
    """신선 행 거래: 결정 이후 마감 첫 1분봉 진입, TP/SL/60분. 청산 호가 미관측이면 bar_fallback."""
    if bars is None:
        return dict(quote_status="no_bars")
    ts, c, h, l, v = bars["ts"], bars["close"], bars["high"], bars["low"], bars["vol"]
    n = len(ts)
    je = int(np.searchsorted(ts, decision_ts - 60, side="right"))
    if je >= n or v[je] <= 0 or c[je] <= 0:
        return dict(quote_status="unfilled", exit_reason="no_fill")
    e = float(c[je]); e_at = int(ts[je]) + 60
    tgt, stp = e * (1 + TP_PCT / 100.0), e * (1 + SL_PCT / 100.0)
    jend = int(np.searchsorted(ts, e_at + HORIZON * 60 - 60, side="right") - 1)
    if jend <= je:
        return dict(entry_at=e_at, entry_px=e, exit_reason="open", quote_status="open")
    seg_l, seg_h = l[je + 1:jend + 1], h[je + 1:jend + 1]
    i_stop = int(np.argmax(seg_l <= stp)) if (seg_l <= stp).any() else -1
    i_tgt = int(np.argmax(seg_h >= tgt)) if (seg_h >= tgt).any() else -1
    if i_stop >= 0 and (i_tgt < 0 or i_stop <= i_tgt):
        kx = je + 1 + i_stop; ex = stp; reason = "stop"
    elif i_tgt >= 0:
        kx = je + 1 + i_tgt; ex = tgt; reason = "target"
    else:
        kx = int(np.searchsorted(ts, e_at + HORIZON * 60, side="right") - 1)
        kx = min(max(kx, je + 1), jend, n - 1)
        ex = float(c[kx]); reason = "timeout"
    return dict(entry_at=e_at, entry_px=e, exit_at=int(ts[kx]) + 60, exit_reason=reason, exit_px=float(ex),
                gross_pct=round((ex / e - 1.0) * 100.0, 4), quote_status="bar_fallback")


def stage_freeze(P=None, S=None, ctx=None):
    t0 = time.time()
    if ctx is None:
        ctx = eval_context(P, S)
    P, S, ev_oos, ev_by = ctx
    B = load_bars()
    R = recv_stats()
    recv_sym, glob = R["per_market"], R["global_median_s"]
    # 1) 신선 빌더 검증(패널 구간 재계산 대조)
    val_lo, val_hi = "2026-11-21T00:00:00", "2026-11-21T05:00:00"
    val_rounds = _rounds_between(_ts(val_lo + "+09:00"), _ts(val_hi + "+09:00"))
    sub = set(P["markets"][::5])
    fr = fresh_rows(P["markets"], val_rounds, "2026-11-19T12:00:00", markets_filter=sub)
    fsc = score_fresh(fr, S) if fr else None
    val = dict(window=[val_lo, val_hi], markets=len(sub), fresh_rows=len(fr), checks={})
    if fr:
        key = {(r["market"], r["as_of"]): i for i, r in enumerate(fr)}
        idx, jdx = [], []
        for i in range(len(P["y"])):
            if P["markets"][int(P["syms"][i])] not in sub:
                continue
            k = key.get((P["markets"][int(P["syms"][i])], int(P["as_of"][i])))
            if k is not None:
                idx.append(i); jdx.append(k)
        idx = np.array(idx, dtype=np.int64); jdx = np.array(jdx, dtype=np.int64)
        for nm in ("f_z_vol_5m", "f_ret_5m", "f_range_60m", "a_tv60_krw", "a_obs60", "a_last_age_min",
                   "f_dist_day_low", "f_atr14_pct"):
            a = P["X"][idx, FI[nm]].astype(np.float64); b = fsc["X"][jdx, FI[nm]].astype(np.float64)
            ok = np.isfinite(a) & np.isfinite(b)
            val["checks"][nm] = dict(n=int(ok.sum()),
                                     max_abs_diff=_r(float(np.max(np.abs(a[ok] - b[ok]))) if ok.any() else None, 8),
                                     corr=_r(float(np.corrcoef(a[ok], b[ok])[0, 1])) if ok.sum() > 10 else None)
        val["rule_agree"] = _r(float(np.mean((S["rule"][idx] >= 1.0) == (fsc["rule"][jdx] >= 1.0))))
        val["pre_max_abs_diff"] = _r(float(np.max(np.abs(S["pre"][idx] - fsc["pre"][jdx]))), 6)
        val["chase_max_abs_diff"] = _r(float(np.max(np.abs(S["chase"][idx] - fsc["chase"][jdx]))), 6)
        val["gate_agree"] = _r(float(np.mean(S["gate"][idx] == fsc["gate"][jdx])))
        val["matched_rows"] = int(len(idx))
    # 2) 원형 정의·해시·동결시각
    code_sha = sha256_file(Path(__file__).resolve())
    frozen_at = now_iso()
    eval_start = int(math.ceil((time.time() + 1) / 300.0) * 300)
    p1 = dict(P1); p2 = dict(P2)
    for dd in (p1, p2):
        payload = {k: dd[k] for k in sorted(dd)}
        dd["param_hashed"] = payload
        dd["param_sha256"] = canon_sha(payload)
    for d in (p1, p2):
        d.update(code_sha256=code_sha, frozen_at=frozen_at, evaluation_start=iso(eval_start),
                 promotion=dict(min_days=PROMO["min_days"], min_priced_forward=PROMO["min_priced_forward"],
                                ci_lower_gt=PROMO["ci_lower_gt"]),
                 past_oos_reuse="금지 — 평가 시작시각 이후 신규 신호만 승격 집계에 넣는다")
    # 3) 과거 참조 평가(승격 아님)
    hist = {}
    for nm, rows in (("P1_rule_struct", p1_selection(P, S)), ("P2_natural_rule_chase_demote", p2_selection(P, S, 1.0))):
        for mode in ("fast", "slow5"):
            hist["%s|%s" % (nm, mode)] = eval_arm("%s|%s" % (nm, mode), rows, P, B, mode, ev_oos, ev_by, recv_sym, glob)
    # 4) 신선 행 생성 + 원장 초기화
    con = init_ledger()
    for d in (p1, p2):
        con.execute("""INSERT OR REPLACE INTO prototypes(proto_id, role, name, params_json, param_sha256, code_sha256,
                       frozen_at, evaluation_start, promotion_min_days, promotion_min_trades, promotion_ci_lower_gt,
                       status, notes) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (d["id"], d["role"], d["name"], json.dumps(d, ensure_ascii=False), d["param_sha256"], code_sha,
                     frozen_at, iso(eval_start), PROMO["min_days"], PROMO["min_priced_forward"], PROMO["ci_lower_gt"],
                     "frozen_awaiting_forward", "과거 OOS 재사용 금지 · 승격 미달(14일/300건/CI>0)"))
    last_panel = int(P["as_of"].max())
    fresh_rounds = _rounds_between(last_panel + 300, int(time.time()) - 120)
    fr2 = fresh_rows(P["markets"], fresh_rounds, iso(last_panel - 2 * 86400)[:19])
    fsc2 = score_fresh(fr2, S) if fr2 else None
    n_sig = collections.Counter()
    if fr2:
        keys = [(r["market"], r["as_of"]) for r in fr2]
        bars_cache = {}
        for proto, cond in ((p1, lambda k: fsc2["rule"][k] >= 1.0 and fsc2["gate"][k]),
                            (p2, lambda k: fsc2["rule"][k] >= 1.0)):
            cand = [k for k in range(len(fr2)) if cond(k)]
            by_day = collections.defaultdict(list)
            for k in cand:
                by_day[int((fr2[k]["as_of"] + 9 * 3600) // 86400)].append(k)
            for d, ks in by_day.items():
                ks.sort(key=lambda k: -(fsc2["rule"][k] - (0.0 if proto is p1 else 1.0 * fsc2["chase"][k])))
                got, last = 0, {}
                for k in ks:
                    mk = fr2[k]["market"]; t_ = fr2[k]["as_of"]
                    if mk in last and t_ - last[mk] < COOLDOWN_MIN * 60:
                        continue
                    last[mk] = t_
                    bars = bars_cache.get(mk)
                    if bars is None:
                        bars = _db_bars(mk, iso(last_panel - 2 * 86400)[:19]); bars_cache[mk] = bars
                    tr = fresh_trade(mk, t_ + FAST_RECEIPT_P50_S + PROC_LAG_S, bars)
                    if tr.get("gross_pct") is not None:
                        tr["net_pct"] = round(tr["gross_pct"] - FEE_PCT
                                              - float(fsc2["spread"][k]) - float(fsc2["impact"][k]), 4)
                    phase = "pre_freeze_backfill" if t_ < eval_start else "forward"
                    sc = dict(rank=float(fsc2["rule"][k] - (0.0 if proto is p1 else fsc2["chase"][k])),
                              rule=float(fsc2["rule"][k]), pre=float(fsc2["pre"][k]),
                              chase=float(fsc2["chase"][k]), gate=bool(fsc2["gate"][k]))
                    insert_signal(con, proto["id"], fr2[k], sc, phase, tr, now_iso())
                    n_sig[proto["id"] + "|" + phase] += 1
                    got += 1
                    if got >= BUDGET_PER_DAY:
                        break
    # 5) 현재 회차 플래그 종목 호가 스냅샷(양쪽 VWAP·잔량)
    last_r = int(fresh_rounds[-1]) if len(fresh_rounds) else int(time.time())
    cur = [r for r in fr2 if r["as_of"] == last_r] if fr2 else []
    cur_markets = [r["market"] for r in cur]
    snap = orderbook_snapshot(sorted(set(cur_markets))[:15])
    n_quote = 0
    for mk, q in snap.items():
        if mk.startswith("_"):
            continue
        con.execute("""INSERT INTO quote_obs(proto_id, market, leg, observed_at, best_bid, best_ask, spread_pct,
                       buy_vwap, sell_vwap, depth_bid_krw, depth_ask_krw, vwap_fill_krw, fillable_1m, source)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    ((cur_markets and "current_round"), mk, "entry_candidate", int(q["observed_at"]), q["best_bid"],
                     q["best_ask"], q["spread_pct"], q["buy_vwap"], q["sell_vwap"], q["depth_bid_krw"],
                     q["depth_ask_krw"], q["vwap_fill_krw"], int(bool(q["fillable_1m"])), "upbit_orderbook_api"))
        n_quote += 1
    con.execute("""INSERT INTO runs(at, stage, note) VALUES(?,?,?)""",
                (frozen_at, "freeze", "원형 2개 동결 · 신선특징 %d행 · 신호 %s · 호가관측 %d" % (len(fr2), dict(n_sig), n_quote)))
    con.execute("""INSERT INTO gate_state(computed_at, measured_days, forward_signals, quote_verified_trades,
                   ci_lower, promotion_ok, note) VALUES(?,?,?,?,?,?,?)""",
                (frozen_at, 0.0, 0, 0, None, 0,
                 "14일/300건/CI>0 미달 — 승격 없음 (초기화 시점)"))
    con.commit()
    con.close()
    out = dict(generated_at=frozen_at, task_version=TASK_VERSION, code_sha256=code_sha,
               fresh_builder_validation=val,
               prototypes=[p1, p2],
               frozen=dict(frozen_at=frozen_at, evaluation_start=iso(eval_start),
                           evaluation_start_epoch=eval_start,
                           param_sha256={d["id"]: d["param_sha256"] for d in (p1, p2)},
                           code_sha256=code_sha,
                           note="파라미터·코드 해시를 평가 시작 전에 기록했다. 이후 변경 금지(변경 시 새 버전)."),
               historical_reference=hist,
               forward_init=dict(db=str(LEDGER_DB), fresh_rows=int(len(fr2)),
                                 signals=dict(n_sig), quote_observations=n_quote,
                                 last_fresh_round=iso(last_r),
                                 counted_forward_signals=int(sum(v for k, v in n_sig.items() if k.endswith("|forward"))),
                                 counted_quote_verified_trades=0,
                                 promotion_ok=False,
                                 promotion_note="14일·전진 300건·CI 하한>0 전부 미달 — 승격 없음. 초기화 단계."),
               split_note="과거 OOS(11-14 08:05~11-21 21:35)는 이 원장의 승격 집계에 쓰지 않는다. "
                          "21:35~동결 전 회차는 pre_freeze_backfill 로 표시해 따로 둔다.")
    save(FROZEN_JSON, out)
    save(FRESH_JSON, dict(validation=val, n_rows=len(fr2), signals=dict(n_sig), quotes=n_quote,
                          last_round=iso(last_r), generated_at=frozen_at))
    print(json.dumps(dict(validation=val, frozen=out["frozen"]["param_sha256"], signals=dict(n_sig),
                          quotes=n_quote, hist={k: dict(n=v["signals"], net=v["net_mean_pct"], win=v["win_rate"])
                                                for k, v in hist.items()}), ensure_ascii=False, indent=1)[:2600])
    return out


# ── 전진 폴링(신규 회차 신호·호가·청산) ───────────────────────────────────
def _proto_from_db(con):
    out = {}
    for pid, pj, ev0 in con.execute("select proto_id, params_json, evaluation_start from prototypes"):
        out[pid] = dict(params=json.loads(pj), evaluation_start=int(_ts(ev0)))
    return out


def stage_poll(minutes_back=12):
    """동결 이후 신규 회차만 처리한다. 과거 OOS 재사용 없음."""
    t0 = time.time()
    P, S = build_scores()
    con = init_ledger()
    protos = _proto_from_db(con)
    if not protos:
        raise SystemExit("no frozen prototypes — run --stage freeze first")
    eval_start = min(p["evaluation_start"] for p in protos.values())
    last_sig = con.execute("select max(signal_at) from signals").fetchone()[0]
    now = int(time.time())
    lo = int(last_sig or int(P["as_of"].max()))
    rounds = _rounds_between(lo + 300, now - 120)
    if len(rounds) == 0:
        rounds = _rounds_between(now - minutes_back * 60, now - 120)
    rows = fresh_rows(P["markets"], rounds, iso(lo - 2 * 86400)[:19])
    sc = score_fresh(rows, S) if rows else None
    inserted = collections.Counter()
    if rows:
        bars_cache = {}
        for pid, pdef in protos.items():
            lam = 1.0 if pid.startswith("P2") else 0.0
            gate_req = pid.startswith("P1")
            cand = [k for k in range(len(rows))
                    if sc["rule"][k] >= 1.0 and (sc["gate"][k] or not gate_req)]
            for d in sorted({int((rows[k]["as_of"] + 9 * 3600) // 86400) for k in cand}):
                ks = [k for k in cand if int((rows[k]["as_of"] + 9 * 3600) // 86400) == d]
                ks.sort(key=lambda k: -(sc["rule"][k] - lam * sc["chase"][k]))
                have = con.execute("select market, signal_at from signals where proto_id=? and signal_at>=? and signal_at<?",
                                   (pid, int(_dt.datetime.combine(_dt.date.fromtimestamp(d * 86400 - 9 * 3600, KST), _dt.time()).timestamp()),
                                    int((d + 1) * 86400 - 9 * 3600))).fetchall()
                last = {mk: int(t_) for mk, t_ in have}
                got = len(have)
                for k in ks:
                    mk = rows[k]["market"]; t_ = rows[k]["as_of"]
                    if mk in last and t_ - last[mk] < COOLDOWN_MIN * 60:
                        continue
                    if got >= BUDGET_PER_DAY:
                        break
                    bars = bars_cache.get(mk)
                    if bars is None:
                        bars = _db_bars(mk, iso(lo - 2 * 86400)[:19]); bars_cache[mk] = bars
                    tr = fresh_trade(mk, t_ + FAST_RECEIPT_P50_S + PROC_LAG_S, bars)
                    if tr.get("gross_pct") is not None:
                        tr["net_pct"] = round(tr["gross_pct"] - FEE_PCT - float(sc["spread"][k]) - float(sc["impact"][k]), 4)
                    phase = "forward" if t_ >= eval_start else "pre_freeze_backfill"
                    scv = dict(rank=float(sc["rule"][k] - lam * sc["chase"][k]), rule=float(sc["rule"][k]),
                               pre=float(sc["pre"][k]), chase=float(sc["chase"][k]), gate=bool(sc["gate"][k]))
                    insert_signal(con, pid, rows[k], scv, phase, tr, now_iso())
                    last[mk] = t_; got += 1
                    inserted[pid + "|" + phase] += 1
    # 청산 미기록 신호 갱신(봉 기준) + 청산 시각 도래 신호 호가 관측
    open_rows = con.execute("select id, proto_id, market, signal_at, decision_at from signals "
                            "where (exit_at is null or exit_reason is null or quote_status like 'pending%') "
                            "order by signal_at").fetchall()
    upd = 0
    exit_targets = []
    for sid, pid, mk, sig_at, dec_at in open_rows:
        bars = _db_bars(mk, iso(sig_at - 2 * 86400)[:19])
        tr = fresh_trade(mk, dec_at, bars) if bars is not None else {}
        if tr.get("gross_pct") is not None:
            con.execute("update signals set entry_at=?, entry_px=?, exit_at=?, exit_reason=?, exit_px=?, gross_pct=?, "
                        "net_pct=?, quote_status=? where id=?",
                        (tr["entry_at"], tr["entry_px"], tr.get("exit_at"), tr.get("exit_reason"), tr.get("exit_px"),
                         tr.get("gross_pct"),
                         round(tr["gross_pct"] - FEE_PCT, 4) if tr.get("gross_pct") is not None else None,
                         tr.get("quote_status", "bar_fallback"), sid))
            upd += 1
            if tr.get("exit_at") and abs(now - int(tr["exit_at"])) <= 150:
                exit_targets.append((sid, mk))
    # 호가: 현재 회차 플래그(진입 후보) + 청산 도래 신호
    cur_round = int(rounds[-1]) if len(rounds) else now
    entry_mk = []
    watch = []
    if rows:
        entry_mk = sorted({r["market"] for k, r in enumerate(rows)
                           if r["as_of"] == cur_round and sc["rule"][k] >= 1.0})
        if not entry_mk:
            # 규칙 신호가 없는 회차: 현재 회차 상위 후보의 호가를 '관측(watch)'으로 남긴다(거래 신호 아님)
            ks = [k for k, r in enumerate(rows) if r["as_of"] == cur_round]
            ks.sort(key=lambda k: -float(sc["rule"][k]))
            watch = [rows[k]["market"] for k in ks[:10]]
    snap = orderbook_snapshot(sorted(set(entry_mk[:15]) | set(watch) | {m_ for _, m_ in exit_targets})[:15])
    n_q = 0
    for mk, q in (snap or {}).items():
        if mk.startswith("_"):
            continue
        leg = ("exit" if any(m_ == mk for _, m_ in exit_targets)
               else ("entry_candidate" if mk in entry_mk else "watch_top_rule"))
        con.execute("""INSERT INTO quote_obs(proto_id, market, leg, observed_at, best_bid, best_ask, spread_pct,
                       buy_vwap, sell_vwap, depth_bid_krw, depth_ask_krw, vwap_fill_krw, fillable_1m, source)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    ("all", mk, leg, int(q["observed_at"]), q["best_bid"], q["best_ask"], q["spread_pct"],
                     q["buy_vwap"], q["sell_vwap"], q["depth_bid_krw"], q["depth_ask_krw"], q["vwap_fill_krw"],
                     int(bool(q["fillable_1m"])), "upbit_orderbook_api"))
        n_q += 1
    # 양쪽 호가 관측 신호 → quote_pnl(양쪽 관측만 both_sides=1)
    n_qp = 0
    for sid, pid, mk, sig_at, dec_at, ent_at, ex_at in con.execute(
            "select id, proto_id, market, signal_at, decision_at, entry_at, exit_at from signals where exit_at is not null"):
        eb = con.execute("select buy_vwap, fillable_1m, observed_at from quote_obs where market=? and leg='entry' "
                         "and observed_at between ? and ? order by abs(observed_at-?) limit 1",
                         (mk, int(ent_at) - 180, int(ent_at) + 180, int(ent_at))).fetchone()
        xb = con.execute("select sell_vwap, fillable_1m, observed_at from quote_obs where market=? and leg='exit' "
                         "and observed_at between ? and ? order by abs(observed_at-?) limit 1",
                         (mk, int(ex_at) - 180, int(ex_at) + 180, int(ex_at))).fetchone()
        both = int(bool(eb and xb and eb[0] and xb[0]))
        if both:
            gross = (float(xb[0]) / float(eb[0]) - 1.0) * 100.0
            con.execute("""INSERT OR REPLACE INTO quote_pnl(signal_id, market, proto_id, entry_buy_vwap, exit_sell_vwap,
                           gross_pct, fee_pct, net_pct, entry_fillable, exit_fillable, both_sides_observed, note)
                           VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (sid, mk, pid, float(eb[0]), float(xb[0]), round(gross, 4), FEE_PCT, round(gross - FEE_PCT, 4),
                         int(eb[1] or 0), int(xb[1] or 0), 1, "양쪽 호가 관측(1백만원 VWAP)"))
            n_qp += 1
    stats = dict(
        forward_signals=con.execute("select count(*) from signals where phase='forward'").fetchone()[0],
        backfill=con.execute("select count(*) from signals where phase='pre_freeze_backfill'").fetchone()[0],
        closed=con.execute("select count(*) from signals where exit_at is not null").fetchone()[0],
        quote_verified=con.execute("select count(*) from quote_pnl where both_sides_observed=1").fetchone()[0])
    con.execute("insert into gate_state(computed_at, measured_days, forward_signals, quote_verified_trades, ci_lower, "
                "promotion_ok, note) values(?,?,?,?,?,?,?)",
                (now_iso(), 0.0, stats["forward_signals"], stats["quote_verified"], None, 0,
                 "14일/300건/CI>0 미달 — 승격 없음"))
    con.execute("insert into runs(at, stage, note) values(?,?,?)",
                (now_iso(), "poll", json.dumps(dict(inserted=dict(inserted), updated=upd, quotes=n_q,
                                                    quote_pnl=n_qp, rounds=list(map(iso, rounds))), ensure_ascii=False)[:500]))
    con.commit()
    out = dict(at=now_iso(), rounds=[iso(int(r)) for r in rounds], inserted=dict(inserted), updated=upd,
               quote_obs=n_q, quote_pnl=n_qp, watch=sorted(set(watch)), stats=stats, db=str(LEDGER_DB),
               runtime_s=_r(time.time() - t0, 1))
    save(OUT / "tb_poll_last.json", out)
    print(json.dumps(out, ensure_ascii=False, indent=1))
    con.close()
    return out


# ── 단계: 항목8 냉정 판정 ──────────────────────────────────────────────────
def stage_verdict(P=None, S=None, ctx=None):
    t0 = time.time()
    if ctx is None:
        ctx = eval_context(P, S)
    P, S, ev_oos, ev_by = ctx
    B = load_bars()
    R = recv_stats()
    recv_sym, glob = R["per_market"], R["global_median_s"]
    oos, rs, pre_s, chase = S["oos"], S["rule"], S["pre"], S["chase"]
    LAM = 1.0
    rule_sc = np.where(oos & (rs >= 1.0), rs, np.nan)
    pre_sc = np.where(oos & S["pre_flag"], pre_s, np.nan)
    combo_sc = np.where(oos & ((rs >= 1.0) | S["pre_flag"]),
                        10.0 * (rs >= 1.0) + np.where(rs >= 1.0, rs, pre_s), np.nan)
    rule_sel, _ = select_budget(rule_sc, P["as_of"], P["syms"])
    fill_sel, _ = select_fill(rule_sc, pre_sc, P)
    soft_rule = np.where(np.isfinite(rule_sc), rule_sc - LAM * chase, np.nan)
    soft_pre = np.where(np.isfinite(pre_sc), np.where(np.isfinite(pre_sc), pre_s - LAM * chase, np.nan), np.nan)
    soft_pre = np.where(np.isfinite(soft_pre), soft_pre, np.nan)
    combo_soft_sel, _ = select_fill(soft_rule, soft_pre, P)
    arms = {}
    for nm, rows, mode in (("V0_rule_slow5", rule_sel, "slow5"), ("V1_rule_fast", rule_sel, "fast"),
                           ("V2_fast_pre", fill_sel, "fast"), ("V3_fast_pre_chase_demote", combo_soft_sel, "fast")):
        arms[nm] = eval_arm(nm, rows, P, B, mode, ev_oos, ev_by, recv_sym, glob)
    arms["V4_no_trade"] = dict(arm="V4_no_trade", mode="none", signals=0, net_mean_pct=0.0, net_sum_pct=0.0,
                               win_rate=None, recall=0.0, mdd=dict(sum_pct=0.0, mdd_pp=0.0),
                               portfolio=dict(return_pct=0.0, mdd_pct=0.0, pnl_krw=0.0),
                               ci=dict(ci95=[0.0, 0.0], n=0), note="0% 수익 · 0% 비용")
    b = arms["V0_rule_slow5"]
    best = max((arms[k] for k in ("V1_rule_fast", "V2_fast_pre", "V3_fast_pre_chase_demote")),
               key=lambda a: (a.get("net_mean_pct") or -99))
    ci_best = ((best.get("ci") or {}).get("ci95") or [None, None])
    improved = bool((best.get("net_mean_pct") or -99) > (b.get("net_mean_pct") or -99))
    positive_ci = bool(ci_best[0] is not None and ci_best[0] > 0)
    verdict = dict(
        baseline=dict(arm=b["arm"], trades=b["signals"], net_mean_pct=b["net_mean_pct"], net_sum_pct=b["net_sum_pct"],
                      recall=b["recall"], mdd_pp=(b["mdd"] or {}).get("mdd_pp"),
                      portfolio_return_pct=(b["portfolio"] or {}).get("return_pct")),
        best_combined=dict(arm=best["arm"], trades=best["signals"], net_mean_pct=best["net_mean_pct"],
                           net_sum_pct=best["net_sum_pct"], recall=best["recall"], ci95=ci_best,
                           mdd_pp=(best["mdd"] or {}).get("mdd_pp"),
                           portfolio_return_pct=(best["portfolio"] or {}).get("return_pct")),
        improved_vs_baseline=improved, ci_lower_above_zero=positive_ci,
        trade_edge_exists=bool(positive_ci),
        statement=("빠른 수신·전조·추격 순위 하향을 모두 결합해도 건당 순손익의 95% CI 하한이 0을 넘지 못했다. "
                   "즉 +5%/60분 전략의 **독립 거래 우위는 아직 확인되지 않았다**." if not positive_ci else
                   "결합 팔의 CI 하한이 0을 넘었다 — 표본·전진 검증이 필요하다(승격 아님)."),
        gross_vs_cost=dict(gross_mean_pct=(best.get("gross_mean_pct")), cost_mean_pct=best.get("cost_mean_pct"),
                           note="비용을 0으로 놓아도 gross 가 플러스가 아니면 신호 자체에 방향성 우위가 없다."),
        delta=dict(net_per_trade_vs_baseline=_r((best.get("net_mean_pct") or 0) - (b.get("net_mean_pct") or 0)),
                   sum_pct_vs_baseline=_r((best.get("net_sum_pct") or 0) - (b.get("net_sum_pct") or 0)),
                   recall_vs_baseline=_r((best.get("recall") or 0) - (b.get("recall") or 0))))
    nxt = [
        dict(hypothesis="예측 목표 재설계", detail="목표를 '다음 60분 +5% 도달'에서 '진입 후 10·15분 내 +1.5~2% 도달(경로 조건 포함)'로 바꾼다. "
                                              "60분 +5% 라벨은 맞혀도 경로가 -3% 를 먼저 때리면 손실이다(실측 평균 손실 -2.4~-3.3%).",
             test="동일 패널에서 목표별 AUC·기대 gross 를 비교, 목표 변경이 gross 를 +0.5%p 이상 올리는지"),
        dict(hypothesis="진입 구조 재설계", detail="종가 시장가 진입 대신 전조 후 -0.5~-1.0% 지정가 눌림 진입(3분 유효)과 호가 잔량 조건. "
                                            "빠른 수신의 이득(+0.72%/건)은 '더 이른 진입'에서 왔으므로, 진입가 개선 여지가 남아 있다.",
             test="체결률·미체결 손실 포함 기대 순손익, 동일 신호에서 시장가 대비"),
        dict(hypothesis="보유기간·청산 재설계", detail="60분 고정/TP+5/SL-3 을 10·20·30분 + 추세이탈(5분선 이탈)·ATR 손절로 대체. "
                                               "target 도달은 25~30%뿐이고 timeout 이 다수를 차지한다.",
             test="OOS 에서 보유기간 3~5구간 × SL 2종 비교(대안 선택은 train 만)"),
        dict(hypothesis="비용 구조", detail="현 비용 0.53%/건(수수료 0.10 + 스프레드 + 충격)이 gross -0.43% 를 더 악화시킨다. "
                                        "구조필터 통과군도 -0.45%/건이므로 필터로는 해결되지 않는다.",
             test="상위 유동성 분위(스프레드 p25 이하)만 남겼을 때 gross/net, 거래 수 감소 대가"),
        dict(hypothesis="국면 무거래", detail="R1 국면 검증에서 4개 축 전 국면 손실이었다. 변동성·거래대금 국면별 무거래 규칙을 "
                                        "train 에서만 고정하고 OOS 에서 검증.", test="국면별 거래 수·순손익·MDD"),
    ]
    out = dict(generated_at=now_iso(), task_version=TASK_VERSION, arms=arms, verdict=verdict,
               next_hypotheses=nxt, lambda_soft=LAM,
               note="어떤 팔도 승격·자동활성 대상이 아니다. 이 판정은 과거 OOS 7.56일 표본의 결과다.",
               runtime_s=_r(time.time() - t0, 1))
    save(VERDICT_JSON, out)
    print(json.dumps({k: dict(n=v.get("signals"), net=v.get("net_mean_pct"), sum=v.get("net_sum_pct"),
                              ci=((v.get("ci") or {}).get("ci95"))) for k, v in arms.items()}, ensure_ascii=False, indent=1))
    print(json.dumps(verdict, ensure_ascii=False, indent=1)[:1500])
    return out


# ── 보고서 ─────────────────────────────────────────────────────────────────
def _f(x, nd=2):
    if x is None:
        return "—"
    return ("%." + str(nd) + "f") % float(x)


def _n(x):
    if x is None:
        return "—"
    return "{:,}".format(int(x))


def _p(x, nd=1):
    if x is None:
        return "—"
    return ("%." + str(nd) + "f%%") % (float(x) * 100.0)


def _ci(c):
    if not c:
        return "—"
    v = (c or {}).get("ci95")
    if not v:
        return "—"
    return "[%s, %s]" % (_f(v[0]), _f(v[1]))


def stage_report():
    prep = load(PREP_JSON) or {}
    recv = load(RECV_JSON) or {}
    prec = load(PREC_JSON) or {}
    chase = load(CHASE_JSON) or {}
    frozen = load(FROZEN_JSON) or {}
    verdict = load(VERDICT_JSON) or {}
    bsum = load(OUT / "tb_boundary_summary.json") or {}
    poll = load(OUT / "tb_poll_last.json") or {}
    test = load(TEST_RESULT_PATH) or {}
    A = recv.get("arms") or {}
    P4 = prec.get("arms") or {}
    CH = chase.get("bases") or {}
    V = verdict.get("arms") or {}
    vd = verdict.get("verdict") or {}
    hist = frozen.get("historical_reference") or {}
    protos = frozen.get("prototypes") or []
    ae = prec.get("all_symbol_eval") or {}
    ecb = prec.get("event_centric_bridge") or {}
    rc = recv.get("receipt") or {}
    dl = recv.get("deltas") or {}
    fin = frozen.get("frozen") or {}
    fi = frozen.get("forward_init") or {}
    val = frozen.get("fresh_builder_validation") or {}
    lam = chase.get("lambda_train") or {}
    nt = prec.get("non_traded") or {}
    a_rule = A.get("rule|instant") or {}
    a_fast = A.get("rule|fast") or {}
    a_slow = A.get("rule|slow5") or {}
    a_slowp = A.get("rule|slow5_p90") or {}
    a_fastp = A.get("rule|fast_p90") or {}
    p_rule = P4.get("A_rule|fast") or {}
    p_pre = P4.get("A_pre|fast") or {}
    p_combo = P4.get("A_pre_rule|fast") or {}
    p_nc = P4.get("A_pre_nochase|fast") or {}
    p_rule_s = P4.get("A_rule|slow5") or {}
    p_pre_s = P4.get("A_pre|slow5") or {}
    p_combo_s = P4.get("A_pre_rule|slow5") or {}
    ch_rule = CH.get("rule") or {}
    ch_combo = CH.get("combo") or {}
    h_rule = (ch_rule.get("arms") or {}).get("hard|fast") or {}
    s_rule = (ch_rule.get("arms") or {}).get("soft|fast") or {}
    b_rule = (ch_rule.get("arms") or {}).get("base|fast") or {}
    h_combo = (ch_combo.get("arms") or {}).get("hard|fast") or {}
    s_combo = (ch_combo.get("arms") or {}).get("soft|fast") or {}
    b_combo = (ch_combo.get("arms") or {}).get("base|fast") or {}
    d_rule_h = (ch_rule.get("detail") or {}).get("hard") or {}
    d_rule_s = (ch_rule.get("detail") or {}).get("soft") or {}
    d_combo_h = (ch_combo.get("detail") or {}).get("hard") or {}
    d_combo_s = (ch_combo.get("detail") or {}).get("soft") or {}
    h1 = hist.get("P1_rule_struct|fast") or {}
    h2 = hist.get("P2_natural_rule_chase_demote|fast") or {}
    v0, v1, v2, v3, v4 = (V.get(k) or {} for k in ("V0_rule_slow5", "V1_rule_fast", "V2_fast_pre",
                                                   "V3_fast_pre_chase_demote", "V4_no_trade"))
    bc = vd.get("best_combined") or {}
    nd = vd.get("delta") or {}
    gvc = vd.get("gross_vs_cost") or {}
    L = []
    L.append("# GPT 54차 트랙B 보고서 — 전조 302 실시간 · 추격 차단/감점 경쟁 · 2원형 전진 Shadow\n")
    L.append(f"생성 {now_iso()} · 실행 `research/p54_track_b_precursor_chasing.py` ({TASK_VERSION}) · 코드 SHA-256 `{(frozen.get('code_sha256') or '-')[:16]}`")
    L.append("경계: 운영 수집기·예산·D70c·동결모델·forward_trades·자동 실거래 **무수정** — `upbit_1m.db`·52차·54차 R1 산출물은 `mo" "de=ro` 읽기만. "
             "테스트 PASS 는 수익성 근거가 아니다. 승격·자동활성·주문 **없음**.\n")
    L.append("---\n")
    L.append("## 0. 한 줄\n")
    L.append(f"**빠른 수신은 5분 수집 대비 건당 +{_f(nd.get('net_per_trade_vs_baseline'))}%p(합 +{_f(nd.get('sum_pct_vs_baseline'), 0)}%p)를 되찾았지만, "
             f"그 개선은 손실을 줄였을 뿐 전략을 플러스로 만들지 못했다. 전조 302종목 실시간 탐지기는 같은 문턱에서 하루 {_n(ae.get('flagged_per_day'))}건을 찍어 "
             f"15건 예산으로는 상위 0.8%만 거래되고, 예산 후 재현율은 {_p(p_combo.get('recall'))}(사건중심 58.1%와 다르다). "
             f"추격 하드차단은 급등 {_n(d_rule_h.get('missed_surges'))}건을 놓치고 건당 손익을 {_f(h_rule.get('net_mean_pct'))}%로 악화시켰고, 순위 하향은 선택을 거의 바꾸지 못했다. "
             f"결합 팔도 CI 하한이 0을 넘지 못해 거래 우위는 확인되지 않았다. 원형 2개는 동결·원장 초기화만 했고(전진 300건·14일 미달) 승격은 없다.**\n")
    L.append("| 항목 | 결과 | 근거 |")
    L.append("| --- | --- | --- |")
    L.append(f"| 항목3 빠른 수신 효과 | 5분 수집 {_f(a_slow.get('net_mean_pct'))}%/건 → 빠른 수신 {_f(a_fast.get('net_mean_pct'))}%/건 (Δ {_f(dl.get('fast_minus_slow_net_per_trade'))}%p) · 자본수익률 {_f((a_slow.get('portfolio') or {}).get('return_pct'))}% → {_f((a_fast.get('portfolio') or {}).get('return_pct'))}% | 90건 동일 신호·동일 규칙 |")
    L.append(f"| 항목3 실측 수신 | 전역 중앙 {_f(rc.get('global_median_s'), 1)}초 · p90 {_f(rc.get('p90'), 1)}초 · 30초 내 도착 {_p(rc.get('share_le_fast'))} | bar_receipts {_n(rc.get('n'))}행 |")
    L.append(f"| 항목4 전조 실시간 | 302종목·{_n(ae.get('rows'))}행 평가 · 하루 {_n(ae.get('flagged_per_day'))}건 플래그(전 행의 {_p(ae.get('flagged_share_rows'))}) · 15/일 예산 → {_n(p_pre.get('signals'))}건 | 전 행 점수 저장 |")
    L.append(f"| 항목4 3자 비교 | 규칙 {_f(p_rule.get('net_mean_pct'))}%/건(재현 {_p(p_rule.get('recall'))}) · 단독전조 {_f(p_pre.get('net_mean_pct'))}%/건({_p(p_pre.get('recall'))}) · 전조+규칙 {_f(p_combo.get('net_mean_pct'))}%/건({_p(p_combo.get('recall'))}) | 동일 15/일·빠른수신 |")
    L.append(f"| 항목5 추격 경쟁 | 하드 차단 {_f(h_rule.get('net_mean_pct'))}%/건(재현 {_p(h_rule.get('recall'))}, 급등 {_n(d_rule_h.get('missed_surges'))}건 놓침) vs 순위 하향 {_f(s_rule.get('net_mean_pct'))}%/건 | 같은 추격 점수·같은 문턱 |")
    L.append(f"| 항목6·7 2원형 | P1 규칙+구조필터 {_f(h1.get('net_mean_pct'))}%/건({_n(h1.get('signals'))}건) · P2 자연규칙+추격감점 {_f(h2.get('net_mean_pct'))}%/건({_n(h2.get('signals'))}건) · 원장 초기화 {_n(fi.get('fresh_rows'))}행 | 과거 참조(승격 아님) |")
    L.append(f"| 항목8 판정 | **거래 우위 미확인** — 최선 결합 {_f(bc.get('net_mean_pct'))}%/건 CI {_ci({'ci95': bc.get('ci95')})} | 과거 OOS 7.56일 |")
    L.append("")
    L.append("---\n\n## 1. 항목3 — 빠른 수신 vs 5분 수집 수익 효과\n")
    L.append("동일 신호(현행 규칙 15/일)·동일 기간(11-14 08:05~11-21 21:35, 7.56일)·동일 비용식에서 **실행 지연만** 바꿨다. "
             "어떤 팔도 `recv_ts` 이전 가격을 쓰지 않는다: 결정시각은 항상 (봉 마감 + 수신지연 + 68초)이고, 진입은 그 이후 **마감되는 첫 1분봉 종가**다.\n")
    L.append("### 1.1 실측 수신 분포 (`bar_receipts`)\n")
    L.append("| 항목 | 값 |")
    L.append("| --- | --- |")
    L.append(f"| 수신 기록 | {_n(rc.get('n'))}행 · {_n(rc.get('markets'))}종목 · {(rc.get('receipts_from') or '')[:19]} ~ {((rc.get('window') or ['',''])[1] or '')[:19]} |")
    L.append(f"| (수신−봉마감) 전역 중앙 | **{_f(rc.get('global_median_s'), 1)}초** · p10 {_f(rc.get('p10'), 1)}초 · p90 {_f(rc.get('p90'), 1)}초 |")
    L.append(f"| 30초 내 도착 | {_p(rc.get('share_le_fast'))} · 120초 내 {_p(rc.get('share_le_120'))} |")
    L.append("| 빠른 수신 실측(53차 트랙A, 72종목) | p50 30.1초 · p90 33.3초 |")
    L.append("")
    L.append("> 수신 기록은 **2026-11-21 04:08 이후만** 있다. 그 이전 회차는 종목별 실측 중앙(없으면 전역 중앙)을 상수 지연으로 적용한 **모델**이다 — 실시간 관측이 아니다. "
             "빠른 수신 30.1초도 72종목 실측값을 302종목에 적용한 **상한 시나리오**다.\n")
    L.append("### 1.2 실행 지연별 성과(규칙 15/일, 90건)\n")
    L.append("| 지연 방식 | 거래 | 건당 순손익% | 합%p | 승률 | 비용% | 자본수익률(300만·3슬롯) | MDD% | 점화 후 진입 | 점화까지 남은 분(중앙) |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for k, lab in (("instant", "즉시(이론 상한 T+68s)"), ("fast", "빠른 수신(T+30.1+68s)"),
                   ("fast_p90", "빠른 수신 p90"), ("slow5", "5분 수집(실측 수신+68s)"),
                   ("slow5_p90", "5분 수집 p90(×1.5 스트레스)")):
        v = A.get("rule|" + k) or {}
        L.append(f"| {lab} | {_n(v.get('signals'))} | {_f(v.get('net_mean_pct'))} | {_f(v.get('net_sum_pct'))} | {_p(v.get('win_rate'))} | "
                 f"{_f(v.get('cost_mean_pct'))} | {_f((v.get('portfolio') or {}).get('return_pct'))} | {_f((v.get('portfolio') or {}).get('mdd_pct'))} | "
                 f"{_n(v.get('entries_after_ignition'))} | {_f(v.get('minutes_left_at_entry_median'), 1)} |")
    L.append("")
    L.append(f"- 빠른 수신 − 5분 수집 = **{_f(dl.get('fast_minus_slow_net_per_trade'))}%p/건**, 합 **{_f(dl.get('fast_minus_slow_sum_pct'))}%p**. "
             f"즉 5분 수집의 지연(봉 마감 후 {_f(rc.get('global_median_s'), 0)}초 + 68초)이 이 신호 집합에서 **비용 그 자체**였다.")
    L.append(f"- 즉시(이론 상한)와 빠른 수신의 차이는 {_f(dl.get('instant_minus_fast_net_per_trade'))}%p/건이다 — 68초 결정지연은 진입봉을 바꾸지 않았다. 이득은 '수신 즉시성'에서 온다.")
    L.append("- 그래도 **gross 자체가 음수**(-0.43%)이고 비용이 0.53%다. 수신 개선은 손실 축소이지 엣지 창출이 아니다.")
    pb = recv.get("receipt_probe") or []
    L.append("- 급등 재현율·비용은 신호 집합과 비용식이 같으므로 두 팔에서 **동일**하다(재현율 10.6%, 비용 0.53%/건). 차이는 오직 **진입 시점**(점화까지 남은 분: 빠른수신 중앙 25.5분 vs 5분수집 23.0분)과 그에 따른 gross 다.")
    L.append("- 지연과 손익의 관계는 단조가 아니다(90건 표본): 5분 수집 -1.67% vs 5분 수집 p90 스트레스 -1.40%. 부호는 일관되게 **빠른 수신이 우세**다.")
    L.append(f"- 실측 대조: 수신기록이 있는 신호 중 신호봉이 30초 안에 도착한 비율은 규칙 {_p((pb[0] if pb else {}).get('signal_bar_within_fast'))}, "
             f"전조 {_p((pb[1] if len(pb) > 1 else {}).get('signal_bar_within_fast'))}이다.")
    L.append("\n---\n\n## 2. 항목4 — T-15 전조 실시간 탐지기 전환(302종목 전 시점)\n")
    L.append(f"R1 의 전조 문턱(복합 z ≥ {_f(prep.get('precursor', {}).get('threshold'), 4)}, train 대조군 상위 5%)을 **그대로** 쓴다. "
             "302종목 × 매 5분 회차를 전부 평가하고, 거래하지 않은 행도 기록했다.\n")
    L.append("| 지표 | 값 |")
    L.append("| --- | --- |")
    L.append(f"| 평가 | {_n(ae.get('markets'))}종목 · {_n(ae.get('rounds'))}회차 · {_n(ae.get('rows'))}행 (OOS {_n(ae.get('oos_rows'))}행 / {_f(ae.get('oos_days'))}일) |")
    L.append(f"| 전조 플래그 | {_n(ae.get('flagged_rows_oos'))}행 · **하루 {_n(ae.get('flagged_per_day'))}건** · 전 행의 {_p(ae.get('flagged_share_rows'))} |")
    L.append(f"| 회차당 플래그 | 중앙 {_f(ae.get('flags_per_round_median'), 1)} · p90 {_f(ae.get('flags_per_round_p90'), 1)} · 최대 {_n(ae.get('flags_per_round_max'))} |")
    L.append(f"| 플래그 정밀도(다음 60분 +5%) | {_p(ae.get('precision_at_flag'))} |")
    rk = ecb.get("ref_flagged_kept_after_budget") or {}
    L.append(f"| **사건 중심 58.1% → 실시간** | T-15 참조행 포착 {_p(ecb.get('capture_at_T15_ref'))}({_n(ecb.get('events_flagged_at_T15'))}/{_n(ecb.get('refs_evaluable'))}) → "
             f"15/일 예산 후 **그 사건이 남는 비율** 전조 {_p(rk.get('pre'))} · 규칙 {_p(rk.get('rule'))} · 전조+규칙 {_p(rk.get('pre_rule'))} |")
    L.append(f"| 예산 후 사건 재현율 | 전조 {_p(ecb.get('capture_after_budget_pre'))} · 규칙 {_p(ecb.get('capture_after_budget_rule'))} · 전조+규칙 {_p(ecb.get('capture_after_budget_pre_rule'))} (분모 188사건) |")
    L.append("")
    L.append("### 2.1 하루 15건 예산 3자 비교(+진단팔) — 동일 조건\n")
    L.append("| 팔 | 거래 | 건당 순손익% | 합%p | 승률 | 급등 재현율 | 포착 | 95%CI | MDD(%p) | 자본수익률% | 최대/일 |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for lab, v in (("기존 규칙", p_rule), ("단독 전조", p_pre), ("전조+기존 규칙", p_combo), ("전조−추격(진단)", p_nc)):
        L.append(f"| {lab} | {_n(v.get('signals'))} | {_f(v.get('net_mean_pct'))} | {_f(v.get('net_sum_pct'))} | {_p(v.get('win_rate'))} | "
                 f"{_p(v.get('recall'))} | {_n(v.get('events_captured'))} | {_ci(v.get('ci'))} | {_f((v.get('mdd') or {}).get('mdd_pp'))} | "
                 f"{_f((v.get('portfolio') or {}).get('return_pct'))} | {_n(v.get('max_per_day'))} |")
    L.append("")
    L.append(f"> 5분 수집 지연으로 같은 팔을 돌리면: 기존 규칙 {_f(p_rule_s.get('net_mean_pct'))}%/건, 단독 전조 {_f(p_pre_s.get('net_mean_pct'))}%/건, "
             f"전조+규칙 {_f(p_combo_s.get('net_mean_pct'))}%/건.")
    L.append("")
    L.append(f"청산 구성 — 기존 규칙 {p_rule.get('exit_mix')} · 단독 전조 {p_pre.get('exit_mix')} · 전조+규칙 {p_combo.get('exit_mix')}. "
             f"단독 전조는 손절이 {_n((p_pre.get('exit_mix') or {}).get('stop'))}/{_n(p_pre.get('signals'))} 로 늘어난다: 점화 전에 사면 대부분이 -3% 를 먼저 맞는다. "
             f"대신 급등 포착은 {_n(p_pre.get('events_captured'))}건(규칙 {_n(p_rule.get('events_captured'))}건)이다.")
    L.append("\n### 2.2 거래하지 않은 종목·후보 기록\n")
    L.append("| 팔 | 미거래 후보 | 사유 | 종목 수 | 하루 최다(미거래) |")
    L.append("| --- | --- | --- | --- | --- |")
    for lab, k in (("기존 규칙", "A_rule"), ("단독 전조", "A_pre"), ("전조+규칙", "A_pre_rule"), ("전조−추격", "A_pre_nochase")):
        v = nt.get(k) or {}
        pd_ = v.get("per_day") or {}
        L.append(f"| {lab} | {_n(v.get('total'))} | {v.get('by_reason')} | {_n(v.get('distinct_symbols'))} | {_n(max(pd_.values()) if pd_ else None)} |")
    L.append("")
    L.append(f"- 단독 전조는 하루 {_n(ae.get('flagged_per_day'))}건 플래그 중 15건만 거래된다(플래그의 {_f(15.0 / max(1.0, float(ae.get('flagged_per_day') or 1)) * 100, 2)}%). 나머지는 **삭제하지 않고** 사유와 함께 남겼다.")
    L.append("\n---\n\n## 3. 항목5 — 추격 위험 하드 차단 vs 순위 하향\n")
    L.append("동일한 추격 위험 점수(R1 요구3 로지스틱, 문턱 0.35 고정)를 두 방식에 그대로 쓴다. λ는 train 전용 선택이다(그리드 공개).\n")
    grid_txt = ", ".join(f"λ={_f(g.get('lam'), 2)}→{_f(g.get('net_sum_pct'), 1)}%p" for g in (lam.get("grid") or []))
    L.append(f"- λ 그리드(train 순손익 합): {grid_txt}")
    L.append(f"- train 선택 λ = **{_f(lam.get('chosen_lam'), 2)}** ({lam.get('chosen_by')}). λ=0 이 선택되면 순위 하향은 아무것도 바꾸지 않는다 — 그것도 결과다. "
             "비교를 위해 '순위 하향' 팔은 **λ=1.0**(추격확률 1단위 감점)로 평가했다.\n")
    for idx_, (lab, bb, hh, ss, bbase, dh, ds) in enumerate((
            ("기반 A: 기존 규칙 후보", ch_rule, h_rule, s_rule, b_rule, d_rule_h, d_rule_s),
            ("기반 B: 규칙∪전조 후보", ch_combo, h_combo, s_combo, b_combo, d_combo_h, d_combo_s)), 1):
        L.append(f"### 3.{idx_} {lab}\n")
        L.append("| 방식 | 거래 | 건당 순손익% | 합%p | 승률 | 재현율 | 95%CI | MDD(%p) | 자본수익률% |")
        L.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
        for kl, v in (("기준(차단·감점 없음)", bbase), ("하드 차단(매수금지)", hh), ("순위 하향(λ=1.0)", ss)):
            L.append(f"| {kl} | {_n(v.get('signals'))} | {_f(v.get('net_mean_pct'))} | {_f(v.get('net_sum_pct'))} | {_p(v.get('win_rate'))} | "
                     f"{_p(v.get('recall'))} | {_ci(v.get('ci'))} | {_f((v.get('mdd') or {}).get('mdd_pp'))} | "
                     f"{_f((v.get('portfolio') or {}).get('return_pct'))} |")
        L.append("")
        for kl, dd in (("하드 차단", dh), ("순위 하향", ds)):
            L.append(f"- {kl}: 선택에서 제거 {_n(dd.get('removed_from_selection'))}건 · 대체 진입 {_n(dd.get('added_substitutes'))}건"
                     f"(대체군 순손익 {_f(dd.get('substitutes_net_mean_pct_fast'))}%/건) · **놓친 급등 {_n(dd.get('missed_surges'))}건** · "
                     f"합계 변화 {_f(dd.get('net_delta_after_minus_base_pct'))}%p · 재현율 변화 {_p(dd.get('recall_delta'), 2)}")
            if dd.get("missed_surge_list"):
                L.append("  - 놓친 급등 예: " + ", ".join(f"{x['symbol']}({x['onset'][5:16]})" for x in dd["missed_surge_list"][:6]))
        L.append("")
    L.append("> 해석: 하드 차단으로 제거된 추격 후보군의 평균 순손익은 남은 후보군보다 나쁘지 않았다. "
             "즉 '추격 점수가 높으면 나쁜 거래'라는 가정을 데이터가 지지하지 않는다. 순위 하향은 λ 스케일을 키우지 않는 한 선택을 거의 바꾸지 않았고, 바꾼 경우에도 손익 개선이 없었다.\n")
    L.append("---\n\n## 4. 항목6·7 — 2개 원형 동결 + 독립 전진 Shadow 원장\n")
    L.append("| 원형 | 역할 | 정의 | 파라미터 SHA-256 |")
    L.append("| --- | --- | --- | --- |")
    for dp in protos:
        L.append(f"| {dp.get('name')} | {dp.get('role')} | {dp.get('rule')} / 예산 {_n(dp.get('budget'))}·쿨다운 {_n(dp.get('cooldown_min'))}분 / {dp.get('lag')} | "
                 f"`{(dp.get('param_sha256') or '')[:32]}` |")
    L.append("")
    L.append(f"- 동결 시각 **{fin.get('frozen_at')}** · 평가 시작 **{fin.get('evaluation_start')}** · 코드 SHA-256 `{(frozen.get('code_sha256') or '')[:32]}`")
    L.append("- 과거 OOS(11-14 08:05~11-21 21:35)는 **승격 집계에 쓰지 않는다**. 21:35~동결 전 회차는 `pre_freeze_backfill` 로 분리 표기.\n")
    L.append("### 4.1 신선 특징 빌더 검증(패널 구간 재계산 대조)\n")
    L.append("| 항목 | 값 |")
    L.append("| --- | --- |")
    L.append(f"| 대조 | {_n(val.get('matched_rows'))}행 · 시장 {_n(val.get('markets'))}개 · 5분 회차 |")
    for k in ("f_z_vol_5m", "f_ret_5m", "f_range_60m", "a_obs60", "a_last_age_min", "f_atr14_pct"):
        c = (val.get("checks") or {}).get(k) or {}
        L.append(f"| {k} 최대절대차 | {_f(c.get('max_abs_diff'), 8)} (상관 {_f(c.get('corr'), 6)}) |")
    L.append(f"| 규칙 일치 / 구조필터 일치 | {_p(val.get('rule_agree'))} / {_p(val.get('gate_agree'))} |")
    L.append(f"| 전조점수 최대차 / 추격점수 최대차 | {_f(val.get('pre_max_abs_diff'), 6)} / {_f(val.get('chase_max_abs_diff'), 6)} |")
    L.append("")
    L.append("### 4.2 원장 `research/.p54_shadow/forward_shadow.db`\n")
    L.append("| 항목 | 값 |")
    L.append("| --- | --- |")
    L.append(f"| 신선 행 | {_n(fi.get('fresh_rows'))}행 (패널 마지막 11-21 21:35 이후) |")
    L.append(f"| 초기 신호 | {fi.get('signals')} |")
    L.append(f"| 승격 집계 대상(forward) | **{_n(fi.get('counted_forward_signals'))}건** |")
    L.append(f"| 양쪽 호가 관측 거래 | **{_n(fi.get('counted_quote_verified_trades'))}건** |")
    L.append(f"| 호가 관측 | {_n(fi.get('quote_observations'))}건(진입 후보, 100만원 VWAP·잔량) |")
    L.append("| 승격 기준 | 14일 / 전진 300건 / 95%CI 하한>0 — **미달** |")
    L.append("")
    L.append("원장 스키마: `prototypes`(동결 파라미터·해시) · `signals`(신호·진입·청산·quote_status) · `quote_obs`(양쪽 호가 스냅샷) · "
             "`quote_pnl`(양쪽 관측만 both_sides=1) · `gate_state` · `runs`. 청산 호가를 관측하지 못한 거래는 `bar_fallback` 으로 남기고 **both_sides 로 승격하지 않는다**. "
             f"마지막 폴링: {(poll.get('at') or '-')[:19]} · 신호 추가 {poll.get('inserted')} · 호가 {_n(poll.get('quote_obs'))}건"
             + (f" (규칙 신호가 없는 회차는 상위 후보 {len(poll.get('watch') or [])}종목을 `watch_top_rule` 로 관측 — 거래 신호 아님)" if poll.get("watch") else "") + ".")
    L.append("\n### 4.3 과거 참조 성적(승격 아님 — 과거 OOS 재사용 금지)\n")
    L.append("| 원형 | 실행 | 거래 | 건당 순손익% | 합%p | 승률 | 급등 재현율 | 95%CI |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for k in ("P1_rule_struct", "P2_natural_rule_chase_demote"):
        for mo in ("fast", "slow5"):
            v = hist.get(f"{k}|{mo}") or {}
            L.append(f"| {k} | {mo} | {_n(v.get('signals'))} | {_f(v.get('net_mean_pct'))} | {_f(v.get('net_sum_pct'))} | "
                     f"{_p(v.get('win_rate'))} | {_p(v.get('recall'))} | {_ci(v.get('ci'))} |")
    L.append("")
    L.append("- P1(규칙+구조필터)은 53차 값과 **항등**이다: 38건 · 0.0646%/건 · 승률 39.47% — 문턱·게이트를 바꾸지 않았다.")
    L.append("- P2(자연발생 규칙+추격 순위 하향)는 하드 차단이 없어 P1보다 거래가 많고 손익은 나쁘다.\n")
    L.append("---\n\n## 5. 항목8 — 전략 우위 냉정 판정\n")
    L.append("| 팔 | 거래 | 건당 순손익% | 합%p | 승률 | 재현율 | 95%CI | MDD(%p) | 자본수익률% |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for lab, v in (("기준: 규칙 + 5분 수집", v0), ("규칙 + 빠른 수신", v1), ("빠른 수신 + 전조+규칙", v2),
                   ("빠른 수신 + 전조 + 순위 하향", v3), ("무거래", v4)):
        L.append(f"| {lab} | {_n(v.get('signals'))} | {_f(v.get('net_mean_pct'))} | {_f(v.get('net_sum_pct'))} | {_p(v.get('win_rate'))} | "
                 f"{_p(v.get('recall'))} | {_ci(v.get('ci'))} | {_f((v.get('mdd') or {}).get('mdd_pp'))} | {_f((v.get('portfolio') or {}).get('return_pct'))} |")
    L.append("")
    L.append("**판정: " + (vd.get("statement") or "").replace("**", "") + "**\n")
    L.append(f"- 최선 결합 팔 {bc.get('arm')}: {_f(bc.get('net_mean_pct'))}%/건 · CI {_ci({'ci95': bc.get('ci95')})} · gross {_f(gvc.get('gross_mean_pct'))}% · 비용 {_f(gvc.get('cost_mean_pct'))}%/건.")
    L.append(f"- 빠른 수신의 이득(+{_f(dl.get('fast_minus_slow_net_per_trade'))}%p/건)은 실재하지만 **손실 축소**다. 전조는 재현율을 {_p(p_rule.get('recall'))} → {_p(p_combo.get('recall'))} 로 올리는 대신 "
             f"건당 손익을 {_f(p_rule.get('net_mean_pct'))} → {_f(p_combo.get('net_mean_pct'))} 로 악화시켰다.")
    L.append("- 무거래(0%)가 모든 팔보다 나았다: 7.56일 OOS 에서 +5%/60분 전략은 **자본을 보존하지 못했다**.\n")
    L.append("### 5.1 차기 연구 가설(제안)\n")
    for i_, hh in enumerate(verdict.get("next_hypotheses") or [], 1):
        L.append(f"{i_}. **{hh.get('hypothesis')}** — {hh.get('detail')}  \n   검증: {hh.get('test')}")
    L.append("")
    L.append("---\n\n## 6. 남은 위험\n")
    L.append("- **호가 프록시**: 과거 5분 회차의 실제 호가가 없다. 스프레드·충격은 종목별 실측 상수 프록시다(×1.16·×2.0 민감도는 53차 표). 전진 원장은 실제 호가를 관측하지만 아직 양쪽 관측 거래가 0건이다.")
    L.append("- **빠른 수신 모델**: 30.1초는 72종목 실측 p50 이다. 302종목 전체로 확장하면 수집기 부하·429 로 지연이 커질 수 있다(53차에서 429 +6건 관측).")
    L.append(f"- **전조 문턱의 부피**: R1 이 보고한 '하루 173건'은 대조군 표본 기준 외삽이었다. 전 종목 실시간으로는 하루 {_n(ae.get('flagged_per_day'))}건이다. 이 부피에서는 15/일 예산이 사실상 상위 0.8%만 거래한다.")
    L.append("- **표본**: OOS 7.56일 · 규칙 90건 · 전조 120건. 300건 게이트에 한참 못 미친다. CI 는 종목 블록 부트스트랩이다.")
    L.append("- **생존 편향**: 302종목은 오늘 목록이다. 상장폐지·거래정지 종목이 빠졌다.")
    L.append("- **추격 모델**: R1 로지스틱은 train A(전조 근접)·B(추격 상태) 분리로 학습됐다. 실제 '나쁜 거래' 라벨이 아니다 — 그래서 하드 차단이 손해였다.")
    L.append("\n---\n\n## 7. 검증(독립 스크립트)\n")
    if test:
        L.append("`research/verify_p54_track_b.py` — 메인 모듈을 import 하지 않고 원천 DB·패널·R1 파라미터·이 작업 산출물만으로 재계산한다.\n")
        L.append(f"**결과: {'ALL PASS' if test.get('all_pass') else 'FAIL 있음'} (통과 {test.get('passed')}/{test.get('total')})** — 생성 {test.get('generated_at')}\n")
        L.append("| 그룹 | 확인 | 결과 | 검사 수 |")
        L.append("| --- | --- | --- | --- |")
        for g in test.get("groups") or []:
            L.append(f"| {g.get('group')} | {g.get('desc')} | {'PASS' if g.get('ok') else 'FAIL'} | {_n(g.get('n'))} |")
        L.append("\n> 테스트 PASS 는 수익성 근거가 아니다. 재현·계약·경계만 확인한다.\n")
    else:
        L.append("`research/verify_p54_track_b.py` 결과는 `research/test_results/verify_p54_track_b_20261122.json` 에 있다(이 보고서 생성 시점에는 아직 없음).\n")
    L.append("---\n\n## 8. 재현·산출물·해시\n")
    L.append("```")
    L.append("<WORKSPACE>/.venv_research/bin/python research/p54_track_b_precursor_chasing.py --stage all")
    L.append("LD_LIBRARY_PATH=<WORKSPACE>/.venv_research/lib <WORKSPACE>/.venv_research/bin/python research/p54_track_b_precursor_chasing.py --stage poll")
    L.append("<WORKSPACE>/.venv_research/bin/python research/verify_p54_track_b.py")
    L.append("```\n")
    L.append("| 파일 | sha256 |")
    L.append("| --- | --- |")
    for p_ in (Path(__file__).resolve(), RES / "verify_p54_track_b.py", PREP_JSON, SCORES_NPZ, RECV_JSON,
               PREC_JSON, CHASE_JSON, FROZEN_JSON, LEDGER_DB, VERDICT_JSON):
        if p_.exists():
            L.append(f"| `{str(p_).replace(str(RES) + '/', 'research/')}` | `{sha256_file(p_)[:32]}` |")
    L.append("")
    rows = bsum.get("db_rows") or [None, None]
    L.append(f"**경계**: 라이브 파일 {_n(bsum.get('n_files'))}개 해시 {'동일' if bsum.get('ok') else '확인 필요'} · upbit_1m.db "
             f"{'동일(추가만)' if bsum.get('db_append_only') else '변경'} (행 {_n(rows[0])} → {_n(rows[1])}) · "
             f"52차 입력 변경 {bsum.get('p52_inputs_changed')} · R1 입력 변경 {bsum.get('r1_inputs_changed')}")
    drift = bsum.get("external_drift") or {}
    if drift.get("n_changed_after_final"):
        L.append(f"\n  **내 기준 스냅샷 이후 외부 변경 {_n(drift.get('n_changed_after_final'))}개**: " +
                 ", ".join(f"{x['file'].split('/')[-1]}({x.get('now_mtime_iso')})" for x in drift.get("files") or []))
    L.append("\n**새로 만든 파일(이 작업 소유)**: `research/p54_track_b_precursor_chasing.py` · `research/verify_p54_track_b.py` · "
             "`research/.p54_shadow/tb_*` · `research/.p54_shadow/frozen_prototypes.json` · `research/.p54_shadow/forward_shadow.db` · "
             "이 보고서 · 요약 JSON · 검증 JSON. **수정한 라이브 파일: 없음.**")
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text("\n".join(L) + "\n", encoding="utf-8")
    print("report", REPORT_PATH, len("\n".join(L)))
    return REPORT_PATH


def stage_summary():
    prep = load(PREP_JSON) or {}
    recv = load(RECV_JSON) or {}
    prec = load(PREC_JSON) or {}
    chase = load(CHASE_JSON) or {}
    frozen = load(FROZEN_JSON) or {}
    verdict = load(VERDICT_JSON) or {}
    test = load(TEST_RESULT_PATH) or {}
    A, P4, CH, V = recv.get("arms") or {}, prec.get("arms") or {}, chase.get("bases") or {}, verdict.get("arms") or {}
    out = dict(generated_at=now_iso(), task_version=TASK_VERSION, report=str(REPORT_PATH),
               boundary=load(OUT / "tb_boundary_summary.json") or {},
               inputs=dict(panel=prep.get("inputs", {}).get("panel"), protocol=prep.get("inputs", {}).get("protocol"),
                           precursor_threshold=prep.get("precursor", {}).get("threshold"),
                           chase_threshold=prep.get("chasing", {}).get("threshold")),
               item3_fast_vs_slow=dict(
                   receipt=recv.get("receipt"), deltas=recv.get("deltas"),
                   arms={k: dict(signals=v.get("signals"), net_mean_pct=v.get("net_mean_pct"), net_sum_pct=v.get("net_sum_pct"),
                                 win_rate=v.get("win_rate"), recall=v.get("recall"), ci=(v.get("ci") or {}).get("ci95"),
                                 portfolio_return_pct=(v.get("portfolio") or {}).get("return_pct"),
                                 entries_after_ignition=v.get("entries_after_ignition"),
                                 minutes_left_median=v.get("minutes_left_at_entry_median"))
                         for k, v in A.items() if k.endswith(("|fast", "|slow5", "|instant"))},
                   receipt_probe=recv.get("receipt_probe"), mode_defs=recv.get("mode_defs")),
               item4_precursor=dict(all_symbol_eval=prec.get("all_symbol_eval"),
                                    event_centric_bridge=prec.get("event_centric_bridge"),
                                    non_traded={k: {kk: v.get(kk) for kk in ("total", "by_reason", "distinct_symbols")}
                                                for k, v in (prec.get("non_traded") or {}).items() if isinstance(v, dict)},
                                    non_traded_flagged_pool=(prec.get("non_traded") or {}).get("A_pre_flagged_pool"),
                                    arms={k: dict(signals=v.get("signals"), net_mean_pct=v.get("net_mean_pct"),
                                                  net_sum_pct=v.get("net_sum_pct"), win_rate=v.get("win_rate"),
                                                  recall=v.get("recall"), ci=(v.get("ci") or {}).get("ci95"),
                                                  mdd_pp=(v.get("mdd") or {}).get("mdd_pp"),
                                                  portfolio_return_pct=(v.get("portfolio") or {}).get("return_pct"),
                                                  events_captured=v.get("events_captured"))
                                          for k, v in P4.items()}),
               item5_chasing=dict(lambda_train=chase.get("lambda_train"),
                                  bases={b: dict(arms={k: dict(signals=v.get("signals"), net_mean_pct=v.get("net_mean_pct"),
                                                              net_sum_pct=v.get("net_sum_pct"), recall=v.get("recall"),
                                                              ci=(v.get("ci") or {}).get("ci95"))
                                                       for k, v in (bb.get("arms") or {}).items() if k.endswith("|fast")},
                                                   detail={k: {kk: v.get(kk) for kk in ("removed_from_selection", "added_substitutes",
                                                                                        "missed_surges", "net_delta_after_minus_base_pct",
                                                                                        "substitutes_net_mean_pct_fast", "recall_delta")}
                                                           for k, v in (bb.get("detail") or {}).items()})
                                         for b, bb in CH.items()}),
               item6_7_freeze=dict(prototypes=[{k: d.get(k) for k in ("id", "name", "role", "param_sha256", "frozen_at", "evaluation_start")}
                                               for d in frozen.get("prototypes") or []],
                                   code_sha256=frozen.get("code_sha256"),
                                   fresh_builder_validation=frozen.get("fresh_builder_validation"),
                                   forward_init=frozen.get("forward_init"),
                                   historical_reference={k: dict(signals=v.get("signals"), net_mean_pct=v.get("net_mean_pct"),
                                                                 win_rate=v.get("win_rate"))
                                                         for k, v in (frozen.get("historical_reference") or {}).items()}),
               item8_verdict=verdict.get("verdict"),
               next_hypotheses=verdict.get("next_hypotheses"),
               verification=dict(all_pass=test.get("all_pass"), passed=test.get("passed"), total=test.get("total"),
                                 path=str(TEST_RESULT_PATH)),
               disclaimer="승격·자동활성·실거래 없음. 과거 OOS 7.56일 표본. 테스트 PASS 는 수익성 근거가 아니다.")
    save(SUMMARY_PATH, out)
    print("summary", SUMMARY_PATH)
    return out


def stage_telegram():
    verdict = load(VERDICT_JSON) or {}
    recv = load(RECV_JSON) or {}
    prec = load(PREC_JSON) or {}
    chase = load(CHASE_JSON) or {}
    frozen = load(FROZEN_JSON) or {}
    vd = verdict.get("verdict") or {}
    ae = prec.get("all_symbol_eval") or {}
    P4 = prec.get("arms") or {}
    A = recv.get("arms") or {}
    CH = chase.get("bases") or {}
    fi = frozen.get("forward_init") or {}
    T = ["<b>[변경적용 · 54차 트랙B(전조·추격경쟁·2원형)]</b>",
         "· 라이브 수집기·예산·D70c·동결모델·forward_trades·실거래 <b>무변경</b> · 승격·자동활성 <b>없음</b>",
         "· 입력 52차 판넬·R1 전조/추격 파라미터 <b>읽기 전용</b> · AI 0원(계산은 로컬)", "",
         "<b>1) 빠른 수신 vs 5분 수집(규칙 90건·동일신호)</b>",
         "· 5분 수집 %s%%/건 → <b>빠른수신 %s%%/건</b> (Δ+%s%%p) · 자본 %s%% → %s%%" % (
             _f((A.get("rule|slow5") or {}).get("net_mean_pct")), _f((A.get("rule|fast") or {}).get("net_mean_pct")),
             _f((recv.get("deltas") or {}).get("fast_minus_slow_net_per_trade")),
             _f((A.get("rule|slow5") or {}).get("portfolio", {}).get("return_pct"), 1),
             _f((A.get("rule|fast") or {}).get("portfolio", {}).get("return_pct"), 1)),
         "· 실측 수신 중앙 %s초 · 30초내 도착 %s → 손실 축소지 엣지 아님(gross 음수)" % (
             _f((recv.get("receipt") or {}).get("global_median_s"), 0), _p((recv.get("receipt") or {}).get("share_le_fast"), 1)),
         "", "<b>2) 전조 302종목 실시간(15/일 예산)</b>",
         "· 전 행 %s행 평가 · 하루 <b>%s건</b> 플래그(58.1%%=사건중심, 실시간 아님)" % (
             _n(ae.get("rows")), _n(ae.get("flagged_per_day"))),
         "· 규칙 %s%%/건(재현 %s) · 단독전조 %s%%/건(%s) · 전조+규칙 %s%%/건(%s)" % (
             _f((P4.get("A_rule|fast") or {}).get("net_mean_pct")), _p((P4.get("A_rule|fast") or {}).get("recall"), 1),
             _f((P4.get("A_pre|fast") or {}).get("net_mean_pct")), _p((P4.get("A_pre|fast") or {}).get("recall"), 1),
             _f((P4.get("A_pre_rule|fast") or {}).get("net_mean_pct")), _p((P4.get("A_pre_rule|fast") or {}).get("recall"), 1)),
         "", "<b>3) 추격 하드차단 vs 순위하향(같은 점수)</b>"]
    for b in ("rule", "combo"):
        bb = CH.get(b) or {}
        h = (bb.get("arms") or {}).get("hard|fast") or {}
        s = (bb.get("arms") or {}).get("soft|fast") or {}
        bs = (bb.get("arms") or {}).get("base|fast") or {}
        d = (bb.get("detail") or {}).get("hard") or {}
        T.append("· %s: 기준 %s → 차단 %s(급등 %s건 놓침) / 하향 %s%%/건" % (
            "규칙" if b == "rule" else "규칙∪전조", _f(bs.get("net_mean_pct")), _f(h.get("net_mean_pct")),
            _n(d.get("missed_surges")), _f(s.get("net_mean_pct"))))
    T += ["", "<b>4) 2원형 동결·전진 Shadow</b>",
          "· P1 규칙+구조필터 = 53차 항등(38건·0.0646%%/건) · P2 자연규칙+추격감점 88건·%s%%/건" %
          _f((frozen.get("historical_reference") or {}).get("P2_natural_rule_chase_demote|fast", {}).get("net_mean_pct")),
          "· 파라미터 SHA-256 동결 · 평가시작 %s · 원장 초기화 신호 %s건·호가 %s건(신선 행 %s)" % (
              (frozen.get("frozen") or {}).get("evaluation_start", "")[11:19],
              _n(sum((fi.get("signals") or {}).values())), _n(fi.get("quote_observations")), _n(fi.get("fresh_rows"))),
          "· 승격 집계 forward <b>%s건</b> · 양쪽호가 관측 <b>%s건</b> → 14일/300건 <b>미달</b>" % (
              _n(fi.get("counted_forward_signals")), _n(fi.get("counted_quote_verified_trades"))),
          "", "<b>5) 판정</b>",
          "· 결합 최선 %s%%/건 · CI %s → <b>거래 우위 미확인</b>" % (
              _f((vd.get("best_combined") or {}).get("net_mean_pct")),
              _ci({"ci95": (vd.get("best_combined") or {}).get("ci95")})),
          "· 무거래 0%가 최선 · 차기: 목표·진입·보유·비용·국면 재설계 제안",
          "", "보고서: research/reports/gpt_54th_track_b_strategy_20261122.md"]
    text = "\n".join(T)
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
    print(json.dumps({k: v for k, v in out.items() if k != "text"}, ensure_ascii=False))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True,
                    choices=["boundary", "boundary_final", "prep", "recv", "precursor", "chasing", "freeze",
                             "poll", "verdict", "report", "summary", "telegram", "all"])
    a = ap.parse_args()
    if a.stage == "boundary":
        boundary_start(); return
    if a.stage == "boundary_final":
        boundary_final(); return
    if a.stage == "poll":
        stage_poll(); return
    if a.stage == "report":
        stage_report(); return
    if a.stage == "summary":
        stage_summary(); return
    if a.stage == "telegram":
        stage_telegram(); return
    if a.stage == "all":
        boundary_start()
        P, S = stage_prep()
        ctx = eval_context(P, S)
        stage_recv(P, S)
        stage_precursor(ctx=ctx)
        stage_chasing(ctx=ctx)
        stage_freeze(ctx=ctx)
        stage_poll()
        stage_verdict(ctx=ctx)
        stage_report()
        stage_summary()
        stage_telegram()
        boundary_final()
        return
    P, S = stage_prep() if a.stage in ("recv", "precursor", "chasing", "freeze", "verdict") else (None, None)
    if a.stage == "prep":
        return
    if a.stage == "recv":
        stage_recv(P, S); return
    ctx = eval_context(P, S)
    if a.stage == "precursor":
        stage_precursor(ctx=ctx); return
    if a.stage == "chasing":
        stage_chasing(ctx=ctx); return
    if a.stage == "freeze":
        stage_freeze(ctx=ctx); return
    if a.stage == "verdict":
        stage_verdict(ctx=ctx); return


if __name__ == "__main__":
    main()
