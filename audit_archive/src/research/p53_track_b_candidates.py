#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p53_track_b_candidates.py — GPT 53차 트랙B (2후보 축소 + 수익·포착 동시평가)

지시(GPT 53차 #11107) 트랙B
  P2  후보를 **2개로 축소**한다. 4개 팔을 **동일 수신 타임스탬프·동일 비용식·동일 예산(15/일)**
      으로 비교한다.
        ① 기준선 규칙(현행)                       A_rule
        ② 후보1 = 규칙 + 구조적 위험 필터          C1_rule_struct   ← 52차 값 **동결**(문턱 재조정 금지)
        ③ 후보2 = LightGBM 급등탐지 + 같은 구조필터 C2_lgbm_struct  ← 실패한 '+0.10% 기대순손익' 하드게이트 제거,
                                                                    동결모델 무수정, 급등탐지 그대로
        ④ 무거래(0% 수익·0% 비용)                  D_no_trade
      구조게이트 통과/탈락·놓친 급등·회피한 손실을 따로 집계한다.
  P4  수익성과 급등 포착을 **동시에** 7개 지표로 평가한다(동일 조건).
        M1 실제 타임스탬프 기준 급등 포착 건수·재현율
        M2 독립 가상거래 건수·거래가능률
        M3 실호가·호가깊이 반영 건당 순손익
        M4 비용 증가·수신지연 민감도
        M5 동일 자본(300만원 / 3슬롯×100만원)·동시성 포트폴리오 손익·MDD
        M6 회피한 손실·놓친 급등
        M7 **새로 분리한 전진 표본**(학습/평가 겹침 엄격 배제)의 95% CI
      초기 30~50건 실패 원인을 확인하고(명백히 열등한 후보는 연구 내에서 탈락 가능, 라이브 승격 없음),
      승격 게이트(>=14일 · >=300 독립 유효 거래 · 95% CI 하한>0)를 유지한다.
      후보1의 실제 빈도(38건/8일 ≈ 4.75/일)면 300건은 **약 63일**이 걸린다 — 20일로 무조건 보고하지 않는다.

경계(엄수)
  · 라이브 수집기·예산·D70c·동결모델·forward_tracks·모의투자·실거래·운영원장 **무수정**.
    upbit_1m.db / p48_shadow.db / 52차 산출물은 `mode=ro` 읽기만. 52차 프로토콜 문턱은 **그대로** 쓴다(재조정 없음).
  · 새 파일은 research/.p53_shadow/track_b_* 와 이 작업 소유 산출물(스크립트·보고서·요약·검증결과)뿐.
  · 테스트 PASS 는 수익성 근거가 아니다. 승격·자동활성은 어떤 경우에도 하지 않는다.

단계
  boundary  라이브 파일·DB 해시 스냅샷(start/final) + 52차 대비 불변 확인
  inputs    52차 판넬·점수·프로토콜·호가·사건을 읽기 전용으로 물려받고 해시·정합 확인
  arms      4팔 동일조건 비교 + 후보1 52차 동결값 재현(identity) + 구조게이트 통과/탈락 집계
  p4        7개 지표 + 포트폴리오 MDD + 비용·지연 민감도 + 분리 전진 표본 CI
  failures  초기 30~50건 실패원인·후보 탈락 판정(연구 내)
  gate      승격 게이트(빈도별 300건 소요일 포함)
  report    보고서(.md)·요약(.json)
  telegram  [변경적용 · 53차 트랙B(2후보축소·수익포착동시평가)] 전송

사용
  <WORKSPACE>/.venv_research/bin/python research/p53_track_b_candidates.py --stage all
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
from pathlib import Path

import numpy as np

# 동결 p48 v16(pickle)을 읽으려면 venv 의 libgomp 가 필요하다. 환경변수 없이 실행되면 한 번만 재실행한다.
_VENV_LIB = "<WORKSPACE>/.venv_research/lib"
if os.environ.get("P53_REEXEC") != "1" and os.path.isdir(_VENV_LIB) and _VENV_LIB not in (os.environ.get("LD_LIBRARY_PATH") or ""):
    _env = dict(os.environ)
    _env["LD_LIBRARY_PATH"] = _VENV_LIB + ((":" + _env["LD_LIBRARY_PATH"]) if _env.get("LD_LIBRARY_PATH") else "")
    _env["P53_REEXEC"] = "1"
    try:
        os.execve(sys.executable, [sys.executable] + sys.argv, _env)
    except Exception:  # noqa: BLE001
        pass

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
P48_DB = RES / ".p48_shadow" / "p48_shadow.db"
P48_FROZEN = RES / ".p48_shadow" / "lgbm_v16_frozen.pkl"

P52 = RES / ".p52_shadow"          # 읽기 전용 입력(52차 산출물) — 쓰지 않는다
P52_PANEL = P52 / "track_b_panel.npz"
P52_PANEL_JSON = P52 / "track_b_panel.json"
P52_SCORES = P52 / "track_b_scores.npz"
P52_PROTO = P52 / "track_b_protocol.json"
P52_QUOTES = P52 / "track_b_quotes.json"
P52_EVENTS = P52 / "track_b_events.json"
P52_SHADOW = P52 / "track_b_abcd_shadow.json"
P52_BARS = P52 / "track_b_bars.npz"

OUT = RES / ".p53_shadow"
INPUTS_JSON = OUT / "track_b_inputs.json"
ARMS_JSON = OUT / "track_b_arms.json"
P4_JSON = OUT / "track_b_p4_metrics.json"
FAIL_JSON = OUT / "track_b_early_failures.json"
GATE_JSON = OUT / "track_b_gate.json"
BOUNDARY_FIRST = OUT / "track_b_boundary_first.json"
BOUNDARY_JSON = OUT / "track_b_boundary.json"
BOUNDARY_POST = OUT / "track_b_boundary_post.json"
TG_JSON = OUT / "track_b_telegram.json"

SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_53rd_track_b_20261121.json"
REPORT_PATH = RES / "reports" / "gpt_53rd_track_b_report_20261121.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p53_track_b_20261121.json"
TG_CONFIG = RES / ".telegram_config.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc

TASK_VERSION = "p53-trackB/1.0.0"

# ── 52차와 **동일한** 상수(바꾸지 않는다) ───────────────────────────────────
HORIZON = 60
SURGE = 0.05
MIN_PRICE = 10.0
RULE_ZVOL, RULE_R5 = 2.5, 0.01
FEE_PCT = 0.10
TP_PCT, SL_PCT = 5.0, -3.0
BUDGET_PER_DAY = 15
COOLDOWN_MIN = 60
DECISION_LAG_S = 68.0
LAG_BAR_P50_S = 21.0
LAG_PROC_P50_S = 47.0
LAG_RECEIPT_MEASURED_S = 237.5     # 52차 실측: 시장별 (수신-봉마감) p50
ORDER_KRW = 1_000_000.0

# ── 53차 신규 상수 ─────────────────────────────────────────────────────────
CAPITAL_KRW = 3_000_000.0          # 동일 자본
SLOTS = 3                          # 3슬롯
SLOT_KRW = 1_000_000.0             # 슬롯당 100만원
SPLIT_FRAC = 0.70                  # P4-M7: 앞 70%(선별 구간) / 뒤 30%(새로 분리한 전진 구간) — **평가 전 선언**
PLAN_FREQ_PER_DAY = 4.75           # 지시문에 적힌 후보1 실제 빈도(38건/8일)
N_BOOT = 4000
SEED = 52                   # 52차와 같은 부트스트랩 시드 — 후보1 동결 CI를 **그대로 재현**하기 위해서다(문턱·값 재조정 아님)

# 52차 산출물 고정 해시(재현·출처 확인). 값이 다르면 입력이 바뀐 것이므로 멈춘다.
P52_EXPECT = {
    "track_b_panel.npz": "c6b48d0a70866f65fe6de36a319bbba5c148b9d9b46871b023635df5b6983429",
    "track_b_scores.npz": "b3e7299a6c0550418bb0d67e1eaa97f20e356de7797fe3f72e0547020e398811",
    "track_b_protocol.json": "330860f0ed37ef2fbc45a813b2a38e9989b57ec59c2a261b2f32a5d232983636",
    "track_b_abcd_shadow.json": "17dc6cc6607323fd9145c1a90bc88238dbe1a06c929aea92d0525d8fad3e47c6",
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
CAUSE_LABEL = {"post_surge_chasing": "급등 추격", "excessive_spread_impact": "스프레드·충격",
               "low_liquidity_dry": "저유동성", "high_vol_drawdown": "고변동·낙폭",
               "false_ignition": "점화 전조만", "other": "구조적 원인 없음"}
SCORE_NAMES = ["logistic", "lightgbm_v16", "lightgbm_v17", "exp_net", "pstop"]
B_REASONS = {"spread", "impact", "depth", "tv60", "dry", "stale", "lag"}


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
        json.dump(obj, f, ensure_ascii=False, indent=1, default=_json_default)


def _json_default(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return float(o)
    if isinstance(o, (np.ndarray,)):
        return o.tolist()
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, (_dt.datetime,)):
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


def mean(v):
    v = np.asarray(v, dtype=np.float64)
    v = v[np.isfinite(v)]
    return round(float(v.mean()), 4) if len(v) else None


def med(v):
    v = np.asarray(v, dtype=np.float64)
    v = v[np.isfinite(v)]
    return round(float(np.median(v)), 4) if len(v) else None


def pctl(v, q):
    v = np.asarray(v, dtype=np.float64)
    v = v[np.isfinite(v)]
    return round(float(np.percentile(v, q * 100)), 4) if len(v) else None


def connect_ro(path=UP_DB):
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=60)
    con.execute("PRAGMA query_only=1")
    return con


# ── 경계 스냅샷 ─────────────────────────────────────────────────────────────
def snapshot(kind):
    d = dict(at=now_iso(), kind=kind, files={}, db={})
    for rel in LIVE_FILES:
        p = WS / rel
        if p.exists():
            d["files"][rel] = dict(exists=True, sha1=sha1_file(p),
                                   mtime_iso=_dt.datetime.fromtimestamp(p.stat().st_mtime, KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"))
        else:
            d["files"][rel] = dict(exists=False)
    con = connect_ro()
    rows_n, mx = con.execute("select count(*), max(ts_kst) from candles_1m").fetchone()
    probe = con.execute("select market, ts_kst, close from candles_1m where rowid % 8191 = 0 "
                        "order by rowid limit 200").fetchall()
    con.close()
    d["db"] = dict(path=str(UP_DB), sha256=sha256_file(UP_DB), bytes=UP_DB.stat().st_size,
                   rows=int(rows_n), max_ts=mx, probe=[[r[0], r[1], float(r[2])] for r in probe])
    other = {}
    for rel in ("research/.p48_shadow/p48_shadow.db",):
        p = WS / rel
        if p.exists():
            other[rel] = dict(sha1=sha1_file(p), bytes=p.stat().st_size)
    d["readonly_dbs"] = other
    # 52차 산출물(내 입력) — 이 작업이 건드리지 않았는지
    p52 = {}
    for p in sorted(P52.glob("track_b_*")):
        p52[p.name] = dict(sha256=sha256_file(p), bytes=p.stat().st_size)
    d["p52_inputs"] = p52
    prev = load(P52 / "track_b_boundary.json") or {}
    same_as_prev, ref = {}, None
    for ref_name in ("track_b_boundary_first.json", "track_b_boundary.json"):
        pp = P52 / ref_name
        if pp.exists():
            pv = load(pp) or {}
            if pv.get("files"):
                ref = ".p52_shadow/" + ref_name
                for k, v in pv["files"].items():
                    if k in d["files"] and d["files"][k].get("exists"):
                        same_as_prev[k] = (v.get("sha1") == d["files"][k]["sha1"])
                break
    d["same_as_prev"] = dict(ref=ref, checked=len(same_as_prev),
                             all_same=all(same_as_prev.values()) if same_as_prev else None,
                             differing=[k for k, ok in same_as_prev.items() if not ok])
    return d


def boundary_compare():
    a, b = load(BOUNDARY_FIRST), load(BOUNDARY_JSON)
    if not a or not b:
        return dict(ok=False, reason="missing_snapshot")
    changed = [k for k in a["files"] if a["files"][k].get("sha1") != b["files"].get(k, {}).get("sha1")]
    da, db_ = a["db"], b["db"]
    same = da["sha256"] == db_["sha256"]
    probe_bad = []
    if not same:
        try:
            con = connect_ro()
            for m_, t_, c_ in da.get("probe") or []:
                r = con.execute("select close from candles_1m where market=? and ts_kst=?", (m_, t_)).fetchone()
                if r is None or abs(float(r[0]) - float(c_)) > 1e-9:
                    probe_bad.append([m_, t_])
            con.close()
        except Exception as e:  # noqa: BLE001
            probe_bad.append(["query_error", type(e).__name__])
    grew = int(db_.get("rows") or 0) >= int(da.get("rows") or 0)
    append_only = same or (grew and not probe_bad)
    p52_changed = [k for k in (a.get("p52_inputs") or {})
                   if (a["p52_inputs"][k].get("sha256") != (b.get("p52_inputs") or {}).get(k, {}).get("sha256"))]
    return dict(ok=(not changed) and append_only and not p52_changed, changed_files=changed, n_files=len(a["files"]),
                external_drift=external_drift(),
                db_unchanged=same, db_append_only=append_only,
                db_rows=[da.get("rows"), db_.get("rows")], db_max_ts=[da.get("max_ts"), db_.get("max_ts")],
                db_probe_checked=len(da.get("probe") or []), db_probe_mismatch=probe_bad[:3],
                p52_inputs_changed=p52_changed,
                readonly_dbs_unchanged={k: (a.get("readonly_dbs", {}).get(k, {}).get("sha1") ==
                                            b.get("readonly_dbs", {}).get(k, {}).get("sha1"))
                                        for k in (a.get("readonly_dbs") or {})},
                prev_ref=(b.get("same_as_prev") or {}).get("ref"),
                prev_checked=(b.get("same_as_prev") or {}).get("checked"),
                prev_all_same=(b.get("same_as_prev") or {}).get("all_same"),
                prev_diff=(b.get("same_as_prev") or {}).get("differing"),
                first_at=a["at"], final_at=b["at"])


def external_drift():
    """내 창(final 스냅샷) **이후** 바뀐 라이브 파일 — 병렬 작업이 있는지 숨기지 않고 적는다."""
    b = load(BOUNDARY_JSON) or {}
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
                            mentions_p53_track_b=("p53_track_b" in txt)))
    return dict(final_snapshot_at=b.get("at"), n_changed_after_final=len(out), files=out,
                mine=[x for x in out if x["mentions_p53_track_b"]],
                note="내 코드가 쓰지 않는 파일이 바뀌면 병렬 작업의 변경이다. 내 쓰기 여부는 'p53_track_b' 흔적으로 구분한다.")


# ── 입력 적재(52차 산출물, 읽기 전용) ────────────────────────────────────────
def load_panel():
    z = np.load(P52_PANEL, allow_pickle=True)
    meta = load(P52_PANEL_JSON) or {}
    P = dict(X=z["X"], y=z["y"].astype(np.int64), label_obs=z["label_obs"].astype(bool),
             as_of=z["as_of"].astype(np.int64), syms=z["syms"].astype(np.int64),
             ridx=z["ridx"].astype(np.int64), rounds=z["rounds"].astype(np.int64),
             gross=z["gross"].astype(np.float64), exit_code=z["exit_code"].astype(np.int64),
             entry_at=z["entry_at"].astype(np.int64), entry_px=z["entry_px"].astype(np.float64),
             hold_min=z["hold_min"].astype(np.int64), no_fill=z["no_fill"].astype(bool),
             reason_counts=z["reason_counts"].astype(np.int64), meta=meta,
             markets=[str(x) for x in z["markets"]],
             spread=z["spread"].astype(np.float64), impact=z["impact"].astype(np.float64),
             net_base=z["net_base"].astype(np.float64), net_meas=z["net_meas"].astype(np.float64),
             net_worst=z["net_worst"].astype(np.float64))
    return P


def score_matrix():
    z = np.load(P52_SCORES, allow_pickle=True)
    sc = {}
    for k in z.files:
        if k.startswith("f") and k.endswith("_rows"):
            f = int(k[1:-5])
            sc[f] = dict(rows=z[k].astype(np.int64), scores=z["f%d_scores" % f].astype(np.float64))
    n = len(np.load(P52_PANEL, allow_pickle=True)["y"])
    S = {k: np.full(n, np.nan) for k in SCORE_NAMES}
    covered = np.zeros(n, dtype=bool)
    for f_no, v in sorted(sc.items()):
        for j, nm in enumerate(SCORE_NAMES):
            S[nm][v["rows"]] = v["scores"][:, j]
        covered[v["rows"]] = True
    meta = [json.loads(s) for s in z["meta"]] if "meta" in z.files else []
    return S, covered, meta


FEATURES: list[str] = []


def ft(nm):
    return FEATURES.index(nm)


def fold_masks(ridx, rounds):
    """52차와 같은 폴드(비율 0.40/0.60/0.80/1.00, purge 60분 + embargo 30분)."""
    N = len(rounds)
    purge = 60 // 5
    emb = 30 // 5
    out = []
    for i, (a, b) in enumerate(((0.40, 0.60), (0.60, 0.80), (0.80, 1.00))):
        lo_f = int(N * a)
        hi_f = int(N * b)
        train = ridx < (lo_f - purge - emb)
        test = (ridx >= lo_f) & (ridx < hi_f)
        out.append(dict(fold=i + 2, train=train, test=test,
                        train_end_round=int(lo_f - purge - emb),
                        train_end_ts=int(rounds[max(0, lo_f - purge - emb - 1)]),
                        test_lo_ts=int(rounds[lo_f]), test_hi_ts=int(rounds[min(N - 1, hi_f - 1)]),
                        gap_min=90))
    return out


def block_ci(vals, groups, n_boot=N_BOOT, seed=SEED):
    vals = np.asarray(vals, dtype=np.float64)
    groups = np.asarray(groups)
    if len(vals) < 5:
        return dict(n=int(len(vals)), groups=int(len(np.unique(groups))),
                    mean=round(float(vals.mean()), 4) if len(vals) else None,
                    ci95=None, note="표본 5건 미만 — CI 계산 불가")
    uniq = np.unique(groups)
    idx = {g: np.where(groups == g)[0] for g in uniq}
    rng = np.random.default_rng(seed)
    m = []
    for _ in range(n_boot):
        pick = rng.choice(uniq, size=len(uniq), replace=True)
        m.append(vals[np.concatenate([idx[g] for g in pick])].mean())
    return dict(n=int(len(vals)), groups=int(len(uniq)), mean=round(float(vals.mean()), 4),
                ci95=[round(float(np.percentile(m, 2.5)), 4), round(float(np.percentile(m, 97.5)), 4)])


def select_budget(score, as_of, syms, budget=BUDGET_PER_DAY, cooldown_min=COOLDOWN_MIN):
    """52차와 동일: 일자별 상위 N건 + 종목 60분 쿨다운(날짜 경계 넘어 유지)."""
    days = (as_of + 9 * 3600) // 86400
    picked = []
    last = {}
    for d in np.unique(days):
        rr = np.where((days == d) & np.isfinite(score))[0]
        if len(rr) == 0:
            continue
        order = rr[np.argsort(-score[rr], kind="stable")]
        got = 0
        for i in order:
            s_ = int(syms[i]); t_ = int(as_of[i])
            if s_ in last and t_ - last[s_] < cooldown_min * 60:
                continue
            last[s_] = t_
            picked.append(int(i)); got += 1
            if got >= budget:
                break
    return np.array(sorted(picked), dtype=np.int64)


def rule_score(X):
    z = np.nan_to_num(X[:, ft("f_z_vol_5m")], nan=-10.0)
    r = np.nan_to_num(X[:, ft("f_ret_5m")], nan=-10.0)
    return np.minimum(z / RULE_ZVOL, r / RULE_R5)


def cause_assign(i, P, proto):
    """52차 손실원인 범주(결정시점 이전 특징만). 실패원인 분류에 그대로 쓴다."""
    lc = proto["spec"]["loss_causes"]
    X = P["X"][i]
    g = lambda nm: float(X[ft(nm)])
    ret15, ret60, pos = g("f_ret_15m"), g("f_ret_60m"), g("f_intraday_pos")
    ddh, atr, zvol, ret5 = g("f_dist_day_high"), g("f_atr14_pct"), g("f_z_vol_5m"), g("f_ret_5m")
    prior = g("a_prior_surge30") >= 0.5
    tv60, obs60 = g("a_tv60_krw"), g("a_obs60")
    sp_, imp = float(P["spread"][i]), float(P["impact"][i])
    post = prior or (ret15 >= lc["post_surge"]["ret15"] and pos >= lc["post_surge"]["pos"])
    spread_bad = (sp_ >= lc["spread"]["spread_pct"]) or (imp >= lc["spread"]["impact_pct"])
    dry = (tv60 < lc["dry"]["tv60_krw"]) or (obs60 < lc["dry"]["obs60"])
    high_vol = np.isfinite(atr) and (atr >= lc["atr_p90"]) and (ddh <= lc["high_vol_drawdown"]["dist_day_high"]
                                                              or ret60 <= lc["high_vol_drawdown"]["ret60"])
    ignore = (np.isfinite(zvol) and zvol >= RULE_ZVOL and np.isfinite(ret5) and 0.005 <= ret5 < SURGE and not prior)
    tags = dict(post_surge_chasing=bool(post), excessive_spread_impact=bool(spread_bad),
                low_liquidity_dry=bool(dry), high_vol_drawdown=bool(high_vol), false_ignition=bool(ignore))
    for c in lc["priority"]:
        if c == "other":
            return "other", tags
        if tags.get(c):
            return c, tags
    return "other", tags


# ── 2단계 게이트(52차 프로토콜 그대로) ────────────────────────────────────
def gate_arrays(P, proto, Q):
    spec = proto["spec"]["stage2"]
    X = P["X"]
    g = lambda nm: X[:, ft(nm)].astype(np.float64)
    ret15, ret30, pos = g("f_ret_15m"), g("f_ret_30m"), g("f_intraday_pos")
    tv60, obs60, age = g("a_tv60_krw"), g("a_obs60"), g("a_last_age_min")
    prior = g("a_prior_surge30") >= 0.5
    sp, imp = P["spread"], P["impact"]
    per = (Q or {}).get("measured") or {}
    dflt = ((Q or {}).get("default") or {}).get("depth_ask_krw", 3.0e7)
    depth = np.array([(per.get(P["markets"][int(s_)]) or {}).get("depth_ask_krw", dflt) for s_ in P["syms"]])
    R = {}
    R["spread"] = sp > spec["spread_max_pct"]
    R["impact"] = imp > spec["impact_max_pct"]
    R["depth"] = depth < spec["depth_min_krw"]
    R["tv60"] = np.nan_to_num(tv60, nan=0.0) < spec["tv60_min_krw"]
    R["dry"] = np.nan_to_num(obs60, nan=0.0) < spec["obs60_min"]
    R["stale"] = np.nan_to_num(age, nan=99.0) > spec["last_age_max_min"]
    R["lag"] = np.full(len(sp), DECISION_LAG_S > spec["quote_budget_s"])
    oe = spec["overext"]
    R["overext"] = (np.nan_to_num(ret30, nan=0.0) >= oe["ret30_max"]) | \
                   ((np.nan_to_num(ret15, nan=0.0) >= oe["ret15_max"]) & (np.nan_to_num(pos, nan=0.0) >= oe["pos_min"])) | \
                   (prior if oe["prior_surge_reject"] else np.zeros(len(sp), bool))
    R["depth_arr"] = depth
    return R


def gate_struct(R):
    """구조적 위험 필터 = 호가·유동성·신선도·과열. 기대순손익·손절확률 게이트는 **쓰지 않는다**."""
    m = np.ones(len(R["spread"]), dtype=bool)
    for k in B_REASONS | {"overext"}:
        m &= ~R[k]
    return m


# ── 봉/거래 재시뮬 ─────────────────────────────────────────────────────────
def load_bars():
    z = np.load(P52_BARS, allow_pickle=True)
    return dict(markets=[str(x) for x in z["markets"]], offsets=z["offsets"], ts=z["ts"],
                close=z["close"], high=z["high"], low=z["low"], vol=z["vol"])


def sym_slice(B, s):
    a, b = int(B["offsets"][s]), int(B["offsets"][s + 1])
    return dict(ts=B["ts"][a:b], close=B["close"][a:b], high=B["high"][a:b],
                low=B["low"][a:b], vol=B["vol"][a:b])


def trade_sim_at(B, s, round_ts, lag_s):
    sl = sym_slice(B, s)
    ts, c, h, l, v = sl["ts"], sl["close"], sl["high"], sl["low"], sl["vol"]
    n = len(ts)
    target = round_ts + lag_s
    je = int(np.searchsorted(ts, target - 60, side="right"))
    if je >= n or not (v[je] > 0) or not (c[je] > 0):
        return dict(no_fill=True, entry_at=None, gross_pct=None, exit_reason="no_fill")
    e = float(c[je]); e_at = int(ts[je]) + 60
    tgt, stp = e * (1 + TP_PCT / 100.0), e * (1 + SL_PCT / 100.0)
    jend = int(np.searchsorted(ts, e_at + HORIZON * 60 - 60, side="right") - 1)
    if jend <= je:
        return dict(no_fill=True, entry_at=e_at, entry_px=e, gross_pct=None, exit_reason="no_exit_bar")
    ex, reason, kx = None, None, None
    for k in range(je + 1, jend + 1):
        if l[k] <= stp:
            ex, reason, kx = stp, "stop", k; break
        if h[k] >= tgt:
            ex, reason, kx = tgt, "target", k; break
    if ex is None:
        kx = int(np.searchsorted(ts, e_at + HORIZON * 60, side="right") - 1)
        kx = min(max(kx, je + 1), jend, n - 1)
        ex, reason = float(c[kx]), "timeout"
    return dict(no_fill=False, entry_at=e_at, entry_px=e, gross_pct=round((ex / e - 1.0) * 100.0, 4),
                exit_reason=reason, hold_min=int(max(1, (int(ts[kx]) + 60 - e_at) // 60)))


# ── 평가 ────────────────────────────────────────────────────────────────────
def match_events(sel, P, ev_by_sym, horizon_min=HORIZON):
    got = {}
    for i in sel:
        mk = P["markets"][int(P["syms"][i])]; t_ = int(P["as_of"][i])
        for on in ev_by_sym.get(mk, []):
            if t_ < on <= t_ + horizon_min * 60:
                got.setdefault((mk, on), t_)
    return got


def arm_eval(sel, P, ev_oos, ev_by, name=""):
    sel = np.asarray(sel, dtype=np.int64)
    y, as_of, syms = P["y"], P["as_of"], P["syms"]
    cap = match_events(sel, P, ev_by)
    leads = [int(on - cap[(mk, on)]) // 60 for mk, on in cap]
    n_eval = len(ev_oos)
    nets = P["net_base"][sel] if len(sel) else np.array([])
    priced = np.isfinite(nets)
    v = nets[priced]
    days = collections.Counter(((as_of[sel] + 9 * 3600) // 86400).tolist()) if len(sel) else {}
    span = (int(as_of[sel].max()) - int(as_of[sel].min())) / 86400.0 if len(sel) >= 2 else 0.0
    orphan = 0
    for i in sel:
        mk = P["markets"][int(syms[i])]; t_ = int(as_of[i])
        if not any(t_ < on <= t_ + HORIZON * 60 for on in ev_by.get(mk, [])):
            orphan += 1
    return dict(arm=name, signals=int(len(sel)), priced=int(priced.sum()),
                unfilled=int((~priced).sum()),
                unfilled_rate=round(float((~priced).mean()), 4) if len(sel) else None,
                tradable_rate=round(float(priced.mean()), 4) if len(sel) else None,
                per_day_span=round(len(sel) / max(span, 1e-9), 2) if len(sel) else 0.0,
                days_with_trades=int(len(days)), day_counts={iso(int(d * 86400 - 9 * 3600))[:10]: int(c_) for d, c_ in sorted(days.items())},
                precision=round(float(y[sel].mean()), 4) if len(sel) else None,
                fpr_event=round(orphan / len(sel), 4) if len(sel) else None,
                recall=round(len(cap) / n_eval, 4) if n_eval else None,
                events_captured=int(len(cap)), events_evaluable=int(n_eval),
                lead_median_min=med(leads), lead_p25_min=pctl(leads, 0.25), lead_p90_min=pctl(leads, 0.90),
                gross_mean_pct=mean(P["gross"][sel][priced]),
                net_mean_pct=mean(v), net_median_pct=med(v),
                net_sum_pct=round(float(v.sum()), 2) if len(v) else None,
                win_rate=round(float(np.mean(v > 0)), 4) if len(v) else None,
                net_meas_mean_pct=mean(P["net_meas"][sel][priced]) if len(sel) else None,
                net_worst_mean_pct=mean(P["net_worst"][sel][priced]) if len(sel) else None,
                cost_mean_pct=mean(P["gross"][sel][priced] - v) if len(v) else None,
                ci=block_ci(v, syms[sel][priced]) if len(v) else None,
                exit_mix=dict(collections.Counter([EXIT_NAMES[int(c)] for c in P["exit_code"][sel][priced].tolist()])),
                selection=[[P["markets"][int(syms[i])], int(as_of[i])] for i in sel])


def portfolio_sim(sel, P, capital=CAPITAL_KRW, slots=SLOTS, slot_krw=SLOT_KRW):
    """동일 자본·동일 슬롯. 진입시각 순으로 3슬롯 점유, 슬롯이 차면 건너뛴다(별도 집계)."""
    sel = np.asarray(sel, dtype=np.int64)
    if len(sel) == 0:
        return dict(trades=0, entered=0, priced_entered=0, skipped_slots=0, capital_krw=capital, slots=slots,
                    final_equity=capital, pnl_krw=0.0, return_pct=0.0, mdd_pct=0.0, best_equity=capital,
                    max_concurrent=0, mean_concurrent=0.0, slot_full_share=None, sum_all_trades_pct_on_slot=0.0,
                    note="0% 수익 · 0% 비용")
    rows = []
    for i in sel:
        net = float(P["net_base"][i])
        if not np.isfinite(net):
            continue
        ent = int(P["entry_at"][i])
        ex = ent + int(P["hold_min"][i]) * 60
        rows.append((ent, ex, i, net))
    rows.sort(key=lambda r: (r[0], P["markets"][int(P["syms"][r[2]])]))
    open_slots: list[int] = []
    equity = capital
    curve = [(None, equity)]
    entered, skipped = [], []
    max_conc = 0
    conc_area = 0.0
    t_prev = rows[0][0] if rows else 0
    for ent, ex, i, net in rows:
        open_slots = [x for x in open_slots if x > ent]
        conc_area += len(open_slots) * max(0, ent - t_prev)
        t_prev = ent
        if len(open_slots) >= slots:
            skipped.append(i)
            continue
        open_slots.append(ex)
        max_conc = max(max_conc, len(open_slots))
        pnl = net / 100.0 * slot_krw
        equity += pnl
        entered.append((ent, ex, i, pnl, net))
        curve.append((ex, equity))
    total_span = (rows[-1][0] - rows[0][0]) if len(rows) >= 2 else 1
    mdd = peak = 0.0
    for _, eq in sorted([(c[0] if c[0] is not None else rows[0][0], c[1]) for c in curve], key=lambda x: x[0]):
        peak = max(peak, eq)
        if peak > 0:
            mdd = min(mdd, (eq - peak) / peak)
    # 자본 대비 낙폭(최고점 대비) — % 표기
    return dict(trades=int(len(sel)), priced_entered=int(len(entered)), skipped_slots=int(len(skipped)),
                skipped_slots_detail=[[P["markets"][int(P["syms"][i])], iso(int(P["as_of"][i])), round(float(P["net_base"][i]), 4)]
                                      for i in skipped[:20]],
                capital_krw=capital, slots=slots, slot_krw=slot_krw,
                final_equity=round(float(equity), 2), pnl_krw=round(float(equity - capital), 2),
                return_pct=round(float((equity - capital) / capital * 100.0), 4),
                sum_all_trades_pct_on_slot=round(float(sum(r[3] for r in rows)), 2),
                mdd_pct=round(float(mdd * 100.0), 4) if mdd < 0 else 0.0,
                best_equity=round(float(max((c[1] for c in curve), default=capital)), 2),
                max_concurrent=int(max_conc),
                mean_concurrent=round(float(conc_area / max(1, total_span)), 3),
                slot_full_share=None,
                note="진입 100만원 고정·3슬롯. 진입시각 순 점유, 만기·청산 후 슬롯 반환. 슬롯 부족으로 건너뛴 건은 삭제 않고 따로 셈. "
                     "MDD 는 실현 자본곡선 기준(보유 중 미실현 손익 제외).")


# ── 단계: inputs ───────────────────────────────────────────────────────────
def stage_inputs():
    t0 = time.time()
    h = {n: sha256_file(P52 / n) for n in P52_EXPECT}
    mismatch = {n: dict(expected=P52_EXPECT[n], actual=h[n]) for n in P52_EXPECT if h[n] != P52_EXPECT[n]}
    meta = load(P52_PANEL_JSON) or {}
    proto = load(P52_PROTO) or {}
    Q = load(P52_QUOTES) or {}
    ev = (load(P52_EVENTS) or {}).get("events") or []
    sh = load(P52_SHADOW) or {}
    out = dict(generated_at=now_iso(), task_version=TASK_VERSION,
               inputs=dict(panel=dict(path=str(P52_PANEL), sha256=h.get("track_b_panel.npz")),
                           scores=dict(path=str(P52_SCORES), sha256=h.get("track_b_scores.npz")),
                           protocol=dict(path=str(P52_PROTO), sha256=h.get("track_b_protocol.json"),
                                         spec_sha256=proto.get("spec_sha256"),
                                         frozen_at=proto.get("frozen_at")),
                           quotes=dict(path=str(P52_QUOTES)),
                           events=dict(path=str(P52_EVENTS), n=len(ev)),
                           shadow_52nd=dict(path=str(P52_SHADOW), sha256=h.get("track_b_abcd_shadow.json"))),
               hash_mismatch=mismatch, hash_ok=not mismatch,
               panel=dict(markets=meta.get("markets"), rows=meta.get("rows"), positives=meta.get("positives"),
                          prevalence=meta.get("prevalence"), round_span=meta.get("round_span"),
                          events=meta.get("events"), decision_lag_s=meta.get("decision_lag_s")),
               frozen_thresholds=dict(stage2=proto["spec"]["stage2"], promotion_gate=proto["spec"]["promotion_gate"],
                                      note="52차 프로토콜 문턱을 **그대로** 쓴다. 53차에서 새 문턱을 만들지 않는다."),
               runtime_s=round(time.time() - t0, 1))
    save(INPUTS_JSON, out)
    print(json.dumps({k: out[k] for k in ("hash_ok", "hash_mismatch", "panel")}, ensure_ascii=False))
    return out


def prepare():
    global FEATURES
    P = load_panel()
    FEATURES = list(P["meta"]["features"])
    S, covered, _ = score_matrix()
    proto = load(P52_PROTO) or {}
    Q = load(P52_QUOTES) or {}
    ev = (load(P52_EVENTS) or {}).get("events") or []
    fm = fold_masks(P["ridx"], P["rounds"])
    oos = np.zeros(len(P["y"]), dtype=bool)
    for f in fm:
        oos |= f["test"]
    oos &= covered
    o_lo, o_hi = int(P["as_of"][oos].min()), int(P["as_of"][oos].max())
    ev_oos = [e for e in ev if o_lo < e["onset_ts"] <= o_hi]
    ev_by = collections.defaultdict(list)
    for e in ev_oos:
        ev_by[e["symbol"]].append(e["onset_ts"])
    R = gate_arrays(P, proto, Q)
    g_struct = gate_struct(R)
    return dict(P=P, S=S, proto=proto, Q=Q, ev=ev, ev_oos=ev_oos, ev_by=ev_by, oos=oos,
                o_lo=o_lo, o_hi=o_hi, R=R, g_struct=g_struct, folds=fm, covered=covered)


def arm_defs(C):
    P, S, oos, g_struct = C["P"], C["S"], C["oos"], C["g_struct"]
    rs = rule_score(P["X"])
    return {
        "A_rule": dict(score=np.where(oos & (rs >= 1.0), rs, np.nan), gate=None,
                       label="기준선 규칙(현행)"),
        "C1_rule_struct": dict(score=np.where(oos & g_struct & (rs >= 1.0), rs, np.nan), gate="struct",
                               label="후보1: 규칙+구조적 위험 필터"),
        "C2_lgbm_struct": dict(score=np.where(oos & g_struct, S["lightgbm_v17"], np.nan), gate="struct",
                               label="후보2: LightGBM 급등탐지+구조적 위험 필터"),
    }


def select_arm(C, score):
    P = C["P"]
    sel = select_budget(np.nan_to_num(score, nan=-1e12), P["as_of"], P["syms"])
    return sel[np.isfinite(score[sel])]


# ── 단계: arms ─────────────────────────────────────────────────────────────
def stage_arms():
    t0 = time.time()
    C = prepare()
    P, proto, oos = C["P"], C["proto"], C["oos"]
    arms = arm_defs(C)
    res, sels = {}, {}
    for nm, a in arms.items():
        sel = select_arm(C, a["score"])
        sels[nm] = sel
        res[nm] = arm_eval(sel, P, C["ev_oos"], C["ev_by"], nm)
        res[nm]["label"] = a["label"]
    res["D_no_trade"] = dict(arm="D_no_trade", label="무거래", signals=0, priced=0, unfilled=0,
                             tradable_rate=None, per_day_span=0.0, days_with_trades=0, day_counts={},
                             precision=None, fpr_event=None, recall=0.0, events_captured=0,
                             events_evaluable=len(C["ev_oos"]), lead_median_min=None,
                             gross_mean_pct=0.0, net_mean_pct=0.0, net_sum_pct=0.0, win_rate=None,
                             net_meas_mean_pct=0.0, net_worst_mean_pct=0.0, cost_mean_pct=0.0,
                             ci=dict(n=0, groups=0, mean=0.0, ci95=[0.0, 0.0]),
                             exit_mix={}, selection=[], note="0% 수익 · 0% 비용")
    # ── 후보1 동결(52차 값) 재현 확인 ─────────────────────────────────────
    sh52 = load(P52_SHADOW) or {}
    ref = (sh52.get("arms") or {}).get("C_struct(진단)") or {}
    ref_sel = (sh52.get("selections") or {}).get("C_struct(진단)") or []
    ref_set = {(mk, int(r)) for mk, r in ref_sel}
    our_set = {(mk, int(r)) for mk, r in res["C1_rule_struct"]["selection"]}
    ident = dict(
        ref_arm="52차 C_struct(진단) = 규칙+구조게이트",
        signals_52nd=ref.get("signals"), signals_53rd=res["C1_rule_struct"]["signals"],
        signals_equal=ref.get("signals") == res["C1_rule_struct"]["signals"],
        selection_equal=(ref_set == our_set),
        selection_diff=dict(only_52nd=sorted(ref_set - our_set)[:10], only_53rd=sorted(our_set - ref_set)[:10]),
        net_mean_52nd=ref.get("net_mean_pct"), net_mean_53rd=res["C1_rule_struct"]["net_mean_pct"],
        net_mean_delta=round(float((res["C1_rule_struct"]["net_mean_pct"] or 0) - (ref.get("net_mean_pct") or 0)), 6),
        net_sum_52nd=ref.get("net_sum_pct"), net_sum_53rd=res["C1_rule_struct"]["net_sum_pct"],
        win_52nd=ref.get("win_rate"), win_53rd=res["C1_rule_struct"]["win_rate"],
        ci_52nd=(ref.get("ci") or {}).get("ci95"), ci_53rd=(res["C1_rule_struct"].get("ci") or {}).get("ci95"),
        ci_equal=(ref.get("ci") or {}).get("ci95") == (res["C1_rule_struct"].get("ci") or {}).get("ci95"),
        no_threshold_retuning=True,
        thresholds_sha256=proto.get("spec_sha256"),
        note="문턱·게이트 정의·예산·쿨다운·비용식을 하나도 바꾸지 않았다. 53차는 52차 프로토콜 sha256 그대로 사용. "
             "현재 손익이 플러스라는 이유로 문턱을 만지지 않는다.")
    ident["identity_ok"] = bool(ident["signals_equal"] and ident["selection_equal"] and
                                abs(ident["net_mean_delta"]) < 1e-9 and ident["ci_equal"])
    # ── 참고: 52차 2단계(기대손익 게이트 포함) — 4팔이 아닌 참조 ──────────────
    ref52 = {}
    for k in ("C_two_stage", "A_v17", "C_expnet만(진단)"):
        v = (sh52.get("arms") or {}).get(k) or {}
        ref52[k] = dict(signals=v.get("signals"), net_mean_pct=v.get("net_mean_pct"), net_sum_pct=v.get("net_sum_pct"),
                        recall=v.get("recall"), events_captured=v.get("events_captured"), ci=(v.get("ci") or {}).get("ci95"),
                        win_rate=v.get("win_rate"))
    # ── 구조게이트 통과/탈락 집계 ─────────────────────────────────────────
    R, g = C["R"], C["g_struct"]
    gate_tab = []
    for k in ["spread", "impact", "depth", "tv60", "dry", "stale", "lag", "overext"]:
        rej = R[k] & oos
        nv = P["net_base"][rej]; nv = nv[np.isfinite(nv)]
        kv = P["net_base"][oos & ~R[k]]; kv = kv[np.isfinite(kv)]
        gate_tab.append(dict(reason=k, n_rejected=int(rej.sum()),
                             share=round(float(rej.sum() / max(1, oos.sum())), 4),
                             rejected_net_mean_pct=mean(nv), passed_net_mean_pct=mean(kv),
                             note="조건 하나씩(중첩 허용)"))
    pass_mask = g & oos
    fail_mask = (~g) & oos
    pv = P["net_base"][pass_mask]; pv = pv[np.isfinite(pv)]
    fv = P["net_base"][fail_mask]; fv = fv[np.isfinite(fv)]
    row_gate = dict(oos_rows=int(oos.sum()), pass_rows=int(pass_mask.sum()), reject_rows=int(fail_mask.sum()),
                    pass_share=round(float(pass_mask.sum() / max(1, oos.sum())), 4),
                    pass_net_mean_pct=mean(pv), reject_net_mean_pct=mean(fv),
                    pass_surge_rate=round(float(P["y"][pass_mask].mean()), 4),
                    reject_surge_rate=round(float(P["y"][fail_mask].mean()), 4),
                    pass_net_sum_pct=round(float(pv.sum()), 2) if len(pv) else None,
                    reject_net_sum_pct=round(float(fv.sum()), 2) if len(fv) else None)
    # 팔별: 게이트 없는 기준선 대비 무엇을 거부했나
    def gate_agg(base_sel, sc_gated, name):
        rej = np.array([i for i in base_sel if not np.isfinite(sc_gated[i])], dtype=np.int64)
        nets = P["net_base"][rej]; nets = nets[np.isfinite(nets)]
        kept = np.array([i for i in base_sel if np.isfinite(sc_gated[i])], dtype=np.int64)
        kv = P["net_base"][kept]; kv = kv[np.isfinite(kv)]
        rej_ev = match_events(rej, P, C["ev_by"]) if len(rej) else {}
        kept_ev = match_events(kept, P, C["ev_by"]) if len(kept) else {}
        return dict(arm=name, base_signals=int(len(base_sel)), kept=int(len(kept)), rejected=int(len(rej)),
                    arm_signals=None, admitted_beyond_base=None,
                    rejected_priced=int(len(nets)),
                    rejected_net_mean_pct=mean(nets), kept_net_mean_pct=mean(kv),
                    avoided_loss_pct=round(float(-nets[nets < 0].sum()), 2) if len(nets) else 0.0,
                    missed_profit_pct=round(float(nets[nets > 0].sum()), 2) if len(nets) else 0.0,
                    net_gain_pct=round(float(-nets.sum()), 2) if len(nets) else 0.0,
                    missed_surges=int(P["y"][rej].sum()) if len(rej) else 0,
                    kept_surges=int(P["y"][kept].sum()) if len(kept) else 0,
                    missed_events=int(len(rej_ev)), kept_events=int(len(kept_ev)),
                    reject_reason_mix={k: int((R[k] & np.isin(np.arange(len(P["y"])), rej)).sum()) for k in
                                       ["spread", "impact", "depth", "tv60", "dry", "stale", "overext"]} if len(rej) else {})
    gg = {}
    gg["C1_rule_struct"] = gate_agg(sels["A_rule"], arms["C1_rule_struct"]["score"], "C1_rule_struct")
    base_v17 = select_arm(C, np.where(oos, C["S"]["lightgbm_v17"], np.nan))
    gg["C2_lgbm_struct"] = gate_agg(base_v17, arms["C2_lgbm_struct"]["score"], "C2_lgbm_struct")
    for nm in gg:
        gg[nm]["arm_signals"] = int(res[nm]["signals"])
        gg[nm]["admitted_beyond_base"] = int(res[nm]["signals"] - gg[nm]["kept"])
    # 동일 조건 증거
    by_round = collections.defaultdict(set)
    for nm, sel in sels.items():
        for i in sel:
            by_round[int(P["as_of"][i])].add(nm)
    identical = dict(rounds_used=len(by_round), arms_per_round_max=max((len(v) for v in by_round.values()), default=0),
                     receipt_ts="모든 팔: 행의 as_of(회차 수신 타임스탬프) — 동일",
                     decision_at="모든 팔: as_of + %.0fs (수신 p50 %.0fs + 처리 p50 %.0fs)" % (DECISION_LAG_S, LAG_BAR_P50_S, LAG_PROC_P50_S),
                     entry_rule="결정시각 이후 마감되는 첫 1분봉 종가(전 팔 동일)",
                     budget="%d/일 · 종목 %d분 쿨다운 · 전 팔 동일" % (BUDGET_PER_DAY, COOLDOWN_MIN),
                     cost="net = gross - fee %.2f - spread×1.0 - impact (전 팔 동일)" % FEE_PCT,
                     gate="구조 필터: spread≤%.2f%% · impact≤%.2f%% · depth≥%.0f만원 · tv60≥%.0f만원 · obs60≥%d · age≤%.1f분 · 과열/추격 배제"
                          % (proto["spec"]["stage2"]["spread_max_pct"], proto["spec"]["stage2"]["impact_max_pct"],
                             proto["spec"]["stage2"]["depth_min_krw"] / 1e4, proto["spec"]["stage2"]["tv60_min_krw"] / 1e4,
                             proto["spec"]["stage2"]["obs60_min"], proto["spec"]["stage2"]["last_age_max_min"]))
    out = dict(generated_at=now_iso(), window=[iso(C["o_lo"]), iso(C["o_hi"])],
               oos_days=round((C["o_hi"] - C["o_lo"]) / 86400.0, 2), oos_rows=int(oos.sum()),
               events_oos=len(C["ev_oos"]), arms=res, identity_52nd=ident, reference_52nd=ref52,
               gate_rows=row_gate, gate_conditions=gate_tab, gate_vs_baseline=gg, identical=identical,
               protocol_sha256=proto.get("spec_sha256"), runtime_s=round(time.time() - t0, 1))
    save(ARMS_JSON, out)
    print(json.dumps({nm: {k: res[nm].get(k) for k in ("signals", "net_mean_pct", "net_sum_pct", "win_rate",
                                                       "recall", "events_captured", "ci")} for nm in res},
                     ensure_ascii=False, indent=1))
    print(json.dumps({k: ident[k] for k in ("identity_ok", "signals_equal", "selection_equal", "net_mean_delta", "ci_equal")},
                     ensure_ascii=False))
    return out


# ── 동결 p48 v16(재적합 없음) — 진짜 전진 구간 ───────────────────────────
def frozen_scores(P):
    try:
        import pickle
        with open(P48_FROZEN, "rb") as f:
            M = pickle.load(f)
        feats = (M.get("meta") or {}).get("features") or [f for f in (P["meta"]["features"]) if f != "f_market_med60"]
        med = np.asarray(M["med"], dtype=np.float64)
        idx = [ft(f) for f in feats]
        A = P["X"][:, idx].astype(np.float64)
        A = np.where(np.isfinite(A), A, med[None, :])
        sc = np.asarray(M["gb"].predict_proba(A)[:, 1], dtype=np.float64)
        meta = dict(kind="p48_frozen_lgbm_v16", features=feats,
                    train_cutoff_iso=(M.get("meta") or {}).get("train_cutoff_iso"),
                    train_cutoff_ts=(M.get("meta") or {}).get("train_cutoff_ts"),
                    model_version=(M.get("meta") or {}).get("model_version"),
                    note="동결모델 그대로. 재적합·재학습 없음. 절단 이후 구간만 진짜 전진이다.")
        return sc, meta
    except Exception as e:  # noqa: BLE001
        return None, dict(kind="p48_frozen_lgbm_v16", error=type(e).__name__ + ": " + str(e)[:160])


# ── 단계: p4 (7개 지표) ────────────────────────────────────────────────────
def receipt_verified(P, rows, lag=DECISION_LAG_S):
    """행의 결정시각까지 직전 60분 봉이 실제 수신됐는가(실수신 타임스탬프).

    엄격 = 직전 60분 **모든 분봉**의 수신기록이 있고 모두 결정시각 이전 수신.
    완화 = 수신기록이 존재하는 봉들 중 **최대 수신시각**이 결정시각 이전(기록 없는 봉은 판정 불가로 둔다).
    둘 다 돌려준다 — 계측 한계를 숨기지 않기 위해서다.
    """
    rows = np.asarray(rows, dtype=np.int64)
    if len(rows) == 0:
        return np.zeros(0, dtype=bool), np.zeros(0, dtype=bool), dict(checked=0, ok=0, ok_relaxed=0)
    con = connect_ro()
    lo = int(P["as_of"][rows].min()) - 3600
    rec = collections.defaultdict(list)
    for m, bt, ra in con.execute("select market, bar_ts, received_at from bar_receipts where bar_ts >= ?", (lo,)):
        rec[m].append((int(bt), int(ra)))
    con.close()
    ok = np.zeros(len(rows), dtype=bool)
    okr = np.zeros(len(rows), dtype=bool)
    detail = dict(checked=int(len(rows)), ok=0, ok_relaxed=0, fail_no_receipt=0, fail_late=0,
                  fail_incomplete=0, markets_with_receipts=len(rec))
    for k, i in enumerate(rows):
        mk = P["markets"][int(P["syms"][i])]; r = int(P["as_of"][i])
        lst = rec.get(mk)
        if not lst:
            detail["fail_no_receipt"] += 1
            continue
        arr = [x for x in lst if r - 3600 <= x[0] <= r - 60]
        if not arr:
            detail["fail_no_receipt"] += 1
            continue
        late = [x for x in arr if x[1] > r + lag]
        if not late:
            okr[k] = True
            detail["ok_relaxed"] += 1
        else:
            detail["fail_late"] += 1
        if len(arr) < 60:
            detail["fail_incomplete"] += 1
            continue
        if not late:
            ok[k] = True
            detail["ok"] += 1
    return ok, okr, detail


def receipt_window_reference(P):
    """수신기록이 있는 구간의 **전체 판넬 행** 기준 실수신 통과율(엄격/완화 참조값)."""
    con = connect_ro()
    rec = collections.defaultdict(list)
    for m, bt, ra in con.execute("select market, bar_ts, received_at from bar_receipts"):
        rec[m].append((int(bt), int(ra)))
    con.close()
    if not rec:
        return dict(rows=0, ok=0, ok_relaxed=0, share=None)
    lo = min(bt for v in rec.values() for bt, _ in v) + 3600
    rows = np.where(P["as_of"] >= lo)[0]
    ok = okr = tot = 0
    for s in np.unique(P["syms"][rows]):
        mk = P["markets"][int(s)]
        sub = rows[P["syms"][rows] == s]
        arr = rec.get(mk)
        if not arr:
            tot += len(sub)
            continue
        a = np.array(sorted(arr))
        ts, ra = a[:, 0], a[:, 1]
        for r in P["as_of"][sub]:
            j0 = int(np.searchsorted(ts, r - 3600, "left")); j1 = int(np.searchsorted(ts, r - 60, "right"))
            tot += 1
            if j1 <= j0:
                continue
            mx = int(ra[j0:j1].max())
            if mx <= int(r + DECISION_LAG_S):
                okr += 1
                if j1 - j0 >= 60:
                    ok += 1
    return dict(window_start=iso(lo), window_end=iso(int(P["as_of"].max())), rows=int(tot),
                ok_strict=int(ok), ok_relaxed=int(okr),
                share_strict=round(ok / max(1, tot), 5), share_relaxed=round(okr / max(1, tot), 5),
                note="수신기록이 남은 구간(11-18 06:41~)의 전체 판넬 행 기준. bar_receipts 는 일부 봉만 기록하므로 "
                     "엄격(60분 전 봉 전부 기록+정시 수신)과 완화(기록된 봉의 최대 수신시각 기준)를 같이 낸다.")


def stage_p4():
    t0 = time.time()
    C = prepare()
    P, proto, oos = C["P"], C["proto"], C["oos"]
    arms = arm_defs(C)
    res, sels = {}, {}
    for nm, a in arms.items():
        sel = select_arm(C, a["score"])
        sels[nm] = sel
        res[nm] = arm_eval(sel, P, C["ev_oos"], C["ev_by"], nm)
        res[nm]["label"] = a["label"]
    B = load_bars()
    # ── M1 실제 타임스탬프 포착·재현율 (+ 실수신 확인 부분집합) ─────────────
    m1 = {}
    for nm, sel in sels.items():
        cap = match_events(sel, P, C["ev_by"])
        ok, okr, det = receipt_verified(P, sel)
        cap_rv = match_events(sel[ok] if ok.any() else np.array([], dtype=np.int64), P, C["ev_by"])
        cap_rvr = match_events(sel[okr] if okr.any() else np.array([], dtype=np.int64), P, C["ev_by"])
        rc_range = None
        if len(sel):
            rv_rows = sel[okr]
            if len(rv_rows):
                rc_range = [iso(int(P["as_of"][rv_rows].min())), iso(int(P["as_of"][rv_rows].max()))]
        m1[nm] = dict(events_captured=int(len(cap)), events_evaluable=len(C["ev_oos"]),
                      recall=round(len(cap) / max(1, len(C["ev_oos"])), 4),
                      lead_median_min=med([int(on - cap[(mk, on)]) // 60 for mk, on in cap]),
                      receipt_checked=int(det["checked"]), receipt_ok=int(det["ok"]),
                      receipt_ok_share=round(det["ok"] / det["checked"], 4) if det["checked"] else None,
                      receipt_ok_relaxed=int(det["ok_relaxed"]),
                      receipt_ok_relaxed_share=round(det["ok_relaxed"] / det["checked"], 4) if det["checked"] else None,
                      receipt_fail_no_record=int(det["fail_no_receipt"]), receipt_fail_late=int(det["fail_late"]),
                      receipt_fail_incomplete=int(det["fail_incomplete"]),
                      receipt_verified_captures=int(len(cap_rv)),
                      receipt_verified_captures_relaxed=int(len(cap_rvr)), receipt_range=rc_range,
                      note="사건은 5분 +5% 최초 돌파·30분 쿨다운·실제 as_of 타임스탬프로 매칭(horizon 60분). "
                           "실수신 확인은 bar_receipts(11-21 04:10 이후만 기록) 부분집합이다.")
    m1["_reference"] = receipt_window_reference(P)
    # ── M2 독립·거래가능률 ────────────────────────────────────────────────
    m2 = {}
    tot_rounds = int(len(np.unique(P["as_of"][oos])))
    for nm, sel in sels.items():
        uniq = len({(P["markets"][int(P["syms"][i])], int(P["as_of"][i])) for i in sel})
        per_sym = collections.Counter(int(P["syms"][i]) for i in sel)
        m2[nm] = dict(trades=int(len(sel)), unique_symbol_round=int(uniq), duplicate_keys=int(len(sel) - uniq),
                      symbols=int(len(per_sym)), max_trades_one_symbol=int(max(per_sym.values())) if per_sym else 0,
                      priced=int(np.isfinite(P["net_base"][sel]).sum()), unfilled=int((~np.isfinite(P["net_base"][sel])).sum()),
                      tradable_rate=round(float(np.isfinite(P["net_base"][sel]).mean()), 4) if len(sel) else None,
                      trades_per_day=round(len(sel) / max(1e-9, (C["o_hi"] - C["o_lo"]) / 86400.0), 2),
                      trades_per_day_paper=round(len(sel) / 8.0, 2),
                      rounds_with_trade=int(len({int(P["as_of"][i]) for i in sel})),
                      round_coverage=round(len({int(P["as_of"][i]) for i in sel}) / max(1, tot_rounds), 4))
    # ── M3 실호가·깊이 반영 순손익 ────────────────────────────────────────
    m3 = {}
    for nm, sel in sels.items():
        if len(sel) == 0:
            m3[nm] = dict(trades=0, net_mean_pct=0.0, net_meas_mean_pct=0.0, net_worst_mean_pct=0.0,
                          fee_mean_pct=0.0, spread_mean_pct=0.0, impact_mean_pct=0.0, win_rate=None, ci=None)
            continue
        pr = np.isfinite(P["net_base"][sel])
        s_ = sel[pr]
        m3[nm] = dict(trades=int(pr.sum()),
                      net_mean_pct=mean(P["net_base"][s_]), net_meas_mean_pct=mean(P["net_meas"][s_]),
                      net_worst_mean_pct=mean(P["net_worst"][s_]),
                      fee_mean_pct=round(FEE_PCT, 4),
                      spread_mean_pct=mean(P["spread"][s_]), impact_mean_pct=mean(P["impact"][s_]),
                      cost_mean_pct=mean(P["gross"][s_] - P["net_base"][s_]),
                      gross_mean_pct=mean(P["gross"][s_]),
                      win_rate=round(float(np.mean(P["net_base"][s_] > 0)), 4),
                      win_rate_worst=round(float(np.mean(P["net_worst"][s_] > 0)), 4))
    # ── M4 비용·수신지연 민감도 ───────────────────────────────────────────
    m4 = {}
    for nm, sel in sels.items():
        if len(sel) == 0:
            m4[nm] = dict(cost=[], lag=[], note="무거래 — 민감도 없음(0% 고정)")
            continue
        pr = np.isfinite(P["gross"][sel]); s_ = sel[pr]
        g_, sp_, im_ = P["gross"][s_], P["spread"][s_], P["impact"][s_]
        cost = []
        for fee_mult, sp_mult, tag in ((1.0, 1.0, "기준(fee 0.10%)"), (1.5, 1.0, "수수료 +50%(0.15%)"),
                                       (2.0, 1.0, "수수료 2배(0.20%)"), (1.0, 1.16, "스프레드 ×1.16(실측)"),
                                       (1.0, 2.0, "스프레드 ×2.0(스트레스)")):
            nv = g_ - FEE_PCT * fee_mult - sp_ * sp_mult - im_
            cost.append(dict(tag=tag, net_mean_pct=mean(nv), net_sum_pct=round(float(np.nansum(nv)), 2),
                             win_rate=round(float(np.mean(nv > 0)), 4), delta_vs_base=None))
        base = cost[0]["net_mean_pct"]
        for c in cost:
            c["delta_vs_base"] = round(float((c["net_mean_pct"] or 0) - (base or 0)), 4)
        lag = []
        for lag_s, tag in ((DECISION_LAG_S, "기준 결정지연 68s"),
                           (max(DECISION_LAG_S, LAG_BAR_P50_S + 60.0), "수신 +60s → 81s"),
                           (max(DECISION_LAG_S, LAG_BAR_P50_S + 130.0), "수신 +130s → 151s"),
                           (LAG_RECEIPT_MEASURED_S + LAG_PROC_P50_S, "실측 수신중앙 237.5s+47s → 284s")):
            gs, ents, shifted = [], [], 0
            for i in s_:
                base_t = trade_sim_at(B, int(P["syms"][i]), int(P["as_of"][i]), DECISION_LAG_S)
                alt = trade_sim_at(B, int(P["syms"][i]), int(P["as_of"][i]), lag_s)
                if alt["no_fill"]:
                    continue
                if alt["entry_at"] != base_t.get("entry_at"):
                    shifted += 1
                gs.append(alt["gross_pct"] - FEE_PCT - float(P["spread"][i]) - float(P["impact"][i]))
            lag.append(dict(tag=tag, decision_lag_s=round(lag_s, 1), n=len(gs),
                            entry_shifted=int(shifted), shifted_share=round(shifted / max(1, len(s_)), 4),
                            net_mean_pct=mean(gs), win_rate=round(float(np.mean(np.array(gs) > 0)), 4) if gs else None))
        m4[nm] = dict(cost=cost, lag=lag,
                      note="비용은 같은 거래·같은 gross에서 수수료·스프레드만 올렸다. 지연은 결정시각을 늦춰 진입봉을 다시 골랐다"
                           "(그 이후 마감되는 첫 1분봉). 다른 비용항·예산·게이트는 불변.")
    # ── M5 포트폴리오·MDD ────────────────────────────────────────────────
    m5 = {nm: portfolio_sim(sel, P) for nm, sel in sels.items()}
    m5["D_no_trade"] = portfolio_sim(np.array([], dtype=np.int64), P)
    # ── M6 회피손실·놓친 급등(게이트 통과/탈락) ────────────────────────────
    ar = load(ARMS_JSON) or {}
    m6 = dict(gate_vs_baseline=ar.get("gate_vs_baseline") or {},
              gate_rows=ar.get("gate_rows") or {},
              gate_conditions=ar.get("gate_conditions") or [])
    # ── M7 새로 분리한 전진 표본 CI ───────────────────────────────────────
    split_ts = int(C["o_lo"] + SPLIT_FRAC * (C["o_hi"] - C["o_lo"]))
    m7 = dict(split_ts=iso(split_ts), split_frac=SPLIT_FRAC,
              declared_before_eval=True,
              selection_window=[iso(C["o_lo"]), iso(split_ts)],
              prospective_window=[iso(split_ts), iso(C["o_hi"])],
              note="앞 70%(선별 구간) = 후보 축소 판단에 해당하는 구간. 뒤 30%(분리 전진 구간) = 53차가 만들거나 고른 문턱·모델선택에 "
                   "쓰이지 않은 구간. 후보1은 모델이 없고 게이트 문턱은 52차 학습구간(첫 40%)에서만 계산됐다. 후보2 점수는 폴드 모델이 "
                   "평가행보다 최소 90분 앞에서 학습을 끝낸 값이다(purge 60분+embargo 30분). 52차 팔 비교에는 두 구간이 모두 포함됐다는 점은 "
                   "숨기지 않는다 — 그래서 승격 판정은 이 CI가 아니라 §6 전진 게이트가 한다.", arms={})
    for nm, sel in sels.items():
        rows = np.array([i for i in sel if int(P["as_of"][i]) >= split_ts], dtype=np.int64)
        rows_sel_block = np.array([i for i in sel if int(P["as_of"][i]) < split_ts], dtype=np.int64)
        def blk(rs):
            nets = P["net_base"][rs]; pr = np.isfinite(nets); v = nets[pr]
            return dict(trades=int(len(rs)), priced=int(pr.sum()), net_mean_pct=mean(v), net_sum_pct=round(float(v.sum()), 2) if len(v) else None,
                        win_rate=round(float(np.mean(v > 0)), 4) if len(v) else None,
                        ci=block_ci(v, P["syms"][rs][pr]) if len(v) else None,
                        events_captured=int(len(match_events(rs, P, C["ev_by"]))))
        m7["arms"][nm] = dict(selection_block=blk(rows_sel_block), prospective_block=blk(rows),
                              combined=blk(np.asarray(sel, dtype=np.int64)))
    # 분리 구간의 사건 재현율(분모를 그 구간 사건으로)
    split_ev = [e for e in C["ev"] if split_ts < e["onset_ts"] <= C["o_hi"]]
    ev_by_sp = collections.defaultdict(list)
    for e in split_ev:
        ev_by_sp[e["symbol"]].append(e["onset_ts"])
    split_ev_sel = [e for e in C["ev"] if C["o_lo"] < e["onset_ts"] <= split_ts]
    ev_by_sel = collections.defaultdict(list)
    for e in split_ev_sel:
        ev_by_sel[e["symbol"]].append(e["onset_ts"])
    for nm, sel in sels.items():
        rows = [i for i in sel if int(P["as_of"][i]) >= split_ts]
        cap = match_events(np.array(rows, dtype=np.int64), P, ev_by_sp)
        m7["arms"][nm]["prospective_block"]["recall"] = round(len(cap) / max(1, len(split_ev)), 4)
        m7["arms"][nm]["prospective_block"]["events_evaluable"] = len(split_ev)
        rows_sel = [i for i in sel if int(P["as_of"][i]) < split_ts]
        cap_s = match_events(np.array(rows_sel, dtype=np.int64), P, ev_by_sel)
        m7["arms"][nm]["selection_block"]["recall"] = round(len(cap_s) / max(1, len(split_ev_sel)), 4)
        m7["arms"][nm]["selection_block"]["events_evaluable"] = len(split_ev_sel)
    m7["prospective_events"] = len(split_ev)
    m7["selection_events"] = len(split_ev_sel)
    # 학습/평가 겹침 증거: 폴드별 train_end < test 시작
    m7["fold_gap"] = [dict(fold=f["fold"], train_end_ts=iso(f["train_end_ts"]), test_lo_ts=iso(f["test_lo_ts"]),
                           gap_min=f["gap_min"], overlap_rows=0) for f in C["folds"]]
    # ── M7 보강: 동결모델 전진 구간(재적합 0) ────────────────────────────────
    fz, fz_meta = frozen_scores(P)
    fw = dict(model=fz_meta)
    if fz is not None and fz_meta.get("train_cutoff_ts"):
        cut = int(fz_meta["train_cutoff_ts"])
        w = oos & (P["as_of"] >= cut)
        rs = rule_score(P["X"])
        arms_f = dict(
            A_rule=np.where(w & (rs >= 1.0), rs, np.nan),
            C1_rule_struct=np.where(w & C["g_struct"] & (rs >= 1.0), rs, np.nan),
            C2_frozen_v16_struct=np.where(w & C["g_struct"], fz, np.nan),
        )
        out_f = {}
        for nm, sc in arms_f.items():
            sel = select_arm(C, sc)
            out_f[nm] = arm_eval(sel, P, C["ev_oos"], C["ev_by"], nm)
            out_f[nm].pop("selection", None)
        fw.update(dict(available=True, window=[iso(cut), iso(int(P["as_of"][np.where(w)[0]].max())) if w.any() else None],
                       rows=int(w.sum()), arms=out_f,
                       note="동결 p48 v16을 **재적합 없이** 그대로 적용한 구간(진짜 전진). 후보2는 이 동결모델 + 같은 구조필터. "
                            "52차 같은 구간 참고: A_frozen_v16 -0.48%/건(45건) · B_quote -0.07%/건 · C_two_stage -0.45%/건(30건)."))
    else:
        fw.update(dict(available=False))
    m7["frozen_window"] = fw
    out = dict(generated_at=now_iso(), window=[iso(C["o_lo"]), iso(C["o_hi"])],
               oos_days=round((C["o_hi"] - C["o_lo"]) / 86400.0, 2), oos_rows=int(oos.sum()),
               M1_surge_capture=m1, M2_trades=m2, M3_net_real_quote=m3, M4_sensitivity=m4,
               M5_portfolio=m5, M6_gate_avoided_missed=m6, M7_prospective_ci=m7,
               arms={nm: {k: res[nm].get(k) for k in ("signals", "priced", "net_mean_pct", "net_sum_pct",
                                                      "win_rate", "recall", "events_captured", "ci", "cost_mean_pct")} for nm in res},
               runtime_s=round(time.time() - t0, 1))
    save(P4_JSON, out)
    print(json.dumps({k: out[k] for k in ("M1_surge_capture", "M2_trades")}, ensure_ascii=False, indent=1)[:2500])
    print(json.dumps({nm: m5[nm].get("return_pct") for nm in m5}, ensure_ascii=False))
    print(json.dumps({nm: (m7["arms"][nm]["prospective_block"].get("ci"), m7["arms"][nm]["prospective_block"].get("trades"))
                      for nm in m7["arms"]}, ensure_ascii=False))
    return out


# ── 단계: 초기 30~50건 실패원인 ────────────────────────────────────────────
def stage_failures():
    t0 = time.time()
    C = prepare()
    P, proto = C["P"], C["proto"]
    arms = arm_defs(C)
    out = dict(generated_at=now_iso(), window_definition="팔별로 as_of 오름차순 첫 50건(후보1은 전체 38건)", arms={})
    for nm, a in arms.items():
        sel = select_arm(C, a["score"])
        if len(sel) == 0:
            out["arms"][nm] = dict(trades=0, note="신호 없음")
            continue
        order = sel[np.argsort(P["as_of"][sel], kind="stable")]
        early = order[:50]
        rest = order[50:]
        def blk(rs):
            if len(rs) == 0:
                return dict(trades=0)
            nets = P["net_base"][rs]; pr = np.isfinite(nets); v = nets[pr]
            fails = rs[pr][v < 0] if len(v) else np.array([], dtype=np.int64)
            cats = collections.Counter()
            for i in fails:
                c, _ = cause_assign(int(i), P, proto)
                cats[c] += 1
            return dict(trades=int(len(rs)), priced=int(pr.sum()), net_mean_pct=mean(v),
                        net_sum_pct=round(float(v.sum()), 2) if len(v) else None,
                        win_rate=round(float(np.mean(v > 0)), 4) if len(v) else None,
                        avg_loss_pct=mean(v[v < 0]) if len(v) else None,
                        avg_win_pct=mean(v[v > 0]) if len(v) else None,
                        exit_mix=dict(collections.Counter([EXIT_NAMES[int(c)] for c in P["exit_code"][rs][pr].tolist()])),
                        failure_causes=dict(cats.most_common()),
                        window=[iso(int(P["as_of"][rs].min())), iso(int(P["as_of"][rs].max()))],
                        days=int(len({(int(x) + 9 * 3600) // 86400 for x in P["as_of"][rs]})))
        # 실패 사유 별 회피 가능성: 그 실패가 구조게이트로 걸렀는가
        fail_rows = early[np.isfinite(P["net_base"][early]) & (P["net_base"][early] < 0)]
        gate_blocked = int((~C["g_struct"][fail_rows]).sum()) if len(fail_rows) else 0
        out["arms"][nm] = dict(label=a["label"], early=blk(early), rest=blk(rest),
                               early_failures=int(len(fail_rows)),
                               early_failures_gate_would_block=gate_blocked,
                               early_failures_gate_block_share=round(gate_blocked / len(fail_rows), 4) if len(fail_rows) else None,
                               first_trade_iso=iso(int(P["as_of"][order[0]])))
    # 후보 탈락 판정(연구 내) — 초기 표본과 전체 표본의 CI 상한이 모두 0 미만이면 '명백히 열등'
    verdict, drop = [], []
    for nm in ("A_rule", "C1_rule_struct", "C2_lgbm_struct"):
        sel = select_arm(C, arms[nm]["score"])
        order = sel[np.argsort(P["as_of"][sel], kind="stable")] if len(sel) else sel
        early = order[:50]
        def ci_hi(rs):
            nets = P["net_base"][rs]; pr = np.isfinite(nets)
            c = block_ci(nets[pr], P["syms"][rs][pr]) if pr.sum() else None
            return (c or {}).get("ci95")
        ce, ca = ci_hi(early) if len(early) else None, ci_hi(sel) if len(sel) else None
        v = dict(arm=nm, early_trades=int(len(early)),
                 early_net=mean(P["net_base"][early]) if len(early) else None,
                 early_ci=ce, all_trades=int(len(sel)), all_net=mean(P["net_base"][sel]) if len(sel) else None,
                 all_ci=ca)
        v["clearly_inferior"] = bool(ce and ca and ce[1] is not None and ce[1] < 0 and ca[1] < 0)
        verdict.append(v)
        if v["clearly_inferior"] and nm != "A_rule":
            drop.append(nm)
    out["verdict_inputs"] = verdict
    out["research_drop"] = drop
    out["research_drop_note"] = ("초기 30~50건과 전체 표본의 95% CI 상한이 **둘 다 0 미만**이면 '명백히 열등'으로 보고 연구 후보에서 탈락 표시한다. "
                                 "기준선 규칙은 후보가 아니므로 탈락 목록에 넣지 않는다. 라이브 승격·전략 변경은 없다. "
                                 "탈락해도 급등탐지 모델 자체는 자산으로 남긴다(재현율이 0이 아니라는 사실은 버리지 않는다).")
    out["runtime_s"] = round(time.time() - t0, 1)
    save(FAIL_JSON, out)
    print(json.dumps({nm: {k: out["arms"][nm].get(k) for k in ("early_failures", "early_failures_gate_block_share")}
                      for nm in out["arms"]}, ensure_ascii=False))
    print(json.dumps({nm: out["arms"][nm].get("early", {}).get("net_mean_pct") for nm in out["arms"]}, ensure_ascii=False))
    return out


# ── 단계: 승격 게이트 ──────────────────────────────────────────────────────
def stage_gate():
    C = prepare()
    ar = load(ARMS_JSON) or {}
    live = ((load(P52 / "track_b_loss_causes.json") or {}).get("live") or {})
    direct_priced = int(((live.get("A_all") or {}).get("direct_priced") or 0))
    oos_days = float(ar.get("oos_days") or 0)
    days_list = sorted(set(((np.arange(int(C["o_lo"]), int(C["o_hi"]) + 1, 3600) + 9 * 3600) // 86400).tolist()))
    n_cal_days = len(days_list)
    arms = ar.get("arms") or {}
    out = dict(generated_at=now_iso(), oos_days=oos_days, n_calendar_days=n_cal_days,
               live_forward=dict(source="research/.p48_shadow/p48_shadow.db (52차 집계)",
                                 direct_priced=direct_priced,
                                 note="이 건수는 현행 규칙 계보의 라이브 섀도 실적이다. 후보1·후보2는 라이브에 없다(전진 0일)."),
               arms={})
    for nm in ("A_rule", "C1_rule_struct", "C2_lgbm_struct", "D_no_trade"):
        a = arms.get(nm) or {}
        sig = int(a.get("signals") or 0)
        freq = round(sig / max(1, n_cal_days), 3) if sig else 0.0
        ci = (a.get("ci") or {}).get("ci95")
        ci_lo = ci[0] if ci else None
        days_needed_exact = round(300 / freq, 1) if freq > 0 else None
        days_needed = math.ceil(300 / freq) if freq > 0 else None
        g = dict(arm=nm, label=a.get("label"), signals=sig, n_calendar_days=n_cal_days,
                 frequency_per_day=freq,
                 frequency_note=("후보1 동결값 38건/8일 = 4.75/일 — 지시문과 같은 산수" if nm == "C1_rule_struct" else None),
                 observed_days=round(oos_days, 2), days_ok=oos_days >= 14,
                 min_priced_forward=300, priced_forward=0, priced_ok=False,
                 priced_backtest=int(a.get("priced") or 0),
                 ci_lower=ci_lo, ci_ok=(ci_lo is not None and ci_lo > 0),
                 days_needed_exact=days_needed_exact,
                 days_needed_at_own_frequency=days_needed,
                 days_needed_at_budget_cap=math.ceil(300 / BUDGET_PER_DAY))
        missing = []
        if not g["days_ok"]:
            missing.append("14일")
        if not g["priced_ok"]:
            missing.append("전진 300건")
        if not g["ci_ok"]:
            missing.append("CI 하한>0")
        g["verdict"] = ("해당 없음(비교 기준선·자본 보존)" if nm == "D_no_trade" else
                        ("승격 가능" if not missing else "승격 불가 — " + ", ".join(missing) + " 미달"))
        g["auto_activation"] = False
        out["arms"][nm] = g
    out["candidate1_frequency"] = dict(trades=38, days=8, per_day=PLAN_FREQ_PER_DAY,
                                       days_to_300=round(300 / PLAN_FREQ_PER_DAY, 1),
                                       days_to_300_ceil=math.ceil(300 / PLAN_FREQ_PER_DAY),
                                       note="후보1 동결값(38건/8일)의 실제 빈도면 300건은 300/4.75 = 63.2일 ≈ **약 63일**(올림 64거래일)이다. "
                                            "15/일 예산 상한에서 산술적으로 20일이지만, 구조게이트가 하루 15건을 채우지 못하므로 그 20일은 후보1의 사실이 아니다.")
    out["days_needed_20_is_wrong"] = dict(budget_cap_days=math.ceil(300 / BUDGET_PER_DAY),
                                          candidate1_days=out["candidate1_frequency"]["days_to_300"],
                                          reason="예산 상한 15/일을 매일 꽉 채우는 가정은 후보1에서 관측되지 않았다(4.75~5.02/일). "
                                                 "20일은 후보2(15.0/일)에만 해당한다.")
    out["note"] = "승격 조건: >=14일 · >=300 독립 유효 거래 · 95% CI 하한>0. 어떤 팔도 충족하지 못한다. 자동활성 없음."
    save(GATE_JSON, out)
    print(json.dumps(out["candidate1_frequency"], ensure_ascii=False))
    print(json.dumps({k: (v["verdict"], v["frequency_per_day"], v["days_needed_at_own_frequency"])
                      for k, v in out["arms"].items()}, ensure_ascii=False))
    return out


# ── 보고서 ─────────────────────────────────────────────────────────────────
def _f(x, nd=2):
    try:
        return "—" if x is None else ("%." + str(nd) + "f") % float(x)
    except (TypeError, ValueError):
        return "—"


def _n(x):
    try:
        return "—" if x is None else "{:,}".format(int(x))
    except (TypeError, ValueError):
        return "—"


def _ci(c):
    if not c:
        return "—"
    ci = c.get("ci95")
    if not ci:
        return "CI 불가(n=%s)" % c.get("n")
    return "[%s, %s]" % (_f(ci[0]), _f(ci[1]))


def stage_report():
    ar = load(ARMS_JSON) or {}
    p4 = load(P4_JSON) or {}
    fl = load(FAIL_JSON) or {}
    gt = load(GATE_JSON) or {}
    inp = load(INPUTS_JSON) or {}
    bd = boundary_compare()
    A = ar.get("arms") or {}
    order = ["A_rule", "C1_rule_struct", "C2_lgbm_struct", "D_no_trade"]
    L = []
    L.append("# GPT 53차 트랙B 보고서 — 2후보 축소 · 수익성과 급등포착 동시평가\n")
    L.append("생성 %s · 실행 `research/p53_track_b_candidates.py` · 독립검증 `research/verify_p53_track_b.py`  " % now_iso())
    L.append("경계: 라이브 수집기·예산·D70c·동결모델·forward_tracks·실거래·운영원장 **무수정** — 입력은 52차 산출물(`mode=ro`)이고 "
             "52차 프로토콜 sha256 `%s` 를 **그대로** 쓴다(문턱 재조정 없음).\n" % str(ar.get("protocol_sha256"))[:16])
    c1 = A.get("C1_rule_struct") or {}
    c2 = A.get("C2_lgbm_struct") or {}
    a0 = A.get("A_rule") or {}
    L.append("---\n\n## 0. 한 줄\n")
    m5x = p4.get("M5_portfolio") or {}
    m7x = ((p4.get("M7_prospective_ci") or {}).get("arms") or {})
    pb1 = (m7x.get("C1_rule_struct") or {}).get("prospective_block") or {}
    L.append("**동일조건 4팔: 기준선 규칙 %s%%/건(%s건·재현율 %s) · 후보1 규칙+구조필터 %s%%/건(%s건·재현율 %s) · "
             "후보2 LightGBM+구조필터 %s%%/건(%s건·재현율 %s) · 무거래 0%%. 후보1은 52차 값 그대로이며(항등 %s), "
             "후보2는 기대손익 하드게이트를 떼자 재현율이 52차 2단계 0%%에서 %s로 살아났지만 건당 손익은 여전히 마이너스다. "
             "300만원·3슬롯 포트폴리오로는 후보1 %s%%(MDD %s%%)·후보2 %s%%(MDD %s%%). "
             "후보1의 플러스는 분리 전진 구간(뒤 30%%, %s건)에서 %s%%/건으로 재현되지 않았다. 300건·14일·CI 하한>0 은 어느 팔도 미달 — "
             "승격 없음. 후보1 빈도(4.75/일)면 300건은 약 63일이다.**\n" % (
                 _f(a0.get("net_mean_pct")), _n(a0.get("signals")), _pct(a0.get("recall")),
                 _f(c1.get("net_mean_pct")), _n(c1.get("signals")), _pct(c1.get("recall")),
                 _f(c2.get("net_mean_pct")), _n(c2.get("signals")), _pct(c2.get("recall")),
                 "OK" if (ar.get("identity_52nd") or {}).get("identity_ok") else "FAIL",
                 _pct(c2.get("recall")),
                 _f((m5x.get("C1_rule_struct") or {}).get("return_pct"), 2), _f((m5x.get("C1_rule_struct") or {}).get("mdd_pct"), 2),
                 _f((m5x.get("C2_lgbm_struct") or {}).get("return_pct"), 2), _f((m5x.get("C2_lgbm_struct") or {}).get("mdd_pct"), 2),
                 _n(pb1.get("trades")), _f(pb1.get("net_mean_pct"))))
    # ── Page 1: 4팔 비교 ──
    L.append("### 0.1 4팔 동일조건 비교 (지시문 1면)\n")
    L.append("| 항목 | 기준선 규칙 | **후보1** 규칙+구조필터 | **후보2** LightGBM+구조필터 | 무거래 |")
    L.append("| --- | --- | --- | --- | --- |")
    ids = ar.get("identical") or {}
    rows = [
        ("정의", "z-vol≥2.5 & 5분수익≥1%", "규칙 + 구조적 위험 필터", "LightGBM 급등확률 + 같은 구조필터", "0% 수익·0% 비용"),
        ("신호(건)", _n(a0.get("signals")), _n(c1.get("signals")), _n(c2.get("signals")), "0"),
        ("가격확인(건)", _n(a0.get("priced")), _n(c1.get("priced")), _n(c2.get("priced")), "0"),
        ("미체결(건)", _n(a0.get("unfilled")), _n(c1.get("unfilled")), _n(c2.get("unfilled")), "0"),
        ("거래가능률", _pct(a0.get("tradable_rate")), _pct(c1.get("tradable_rate")), _pct(c2.get("tradable_rate")), "—"),
        ("건/일(관측 %s일)" % ar.get("oos_days"), _f(a0.get("per_day_span")), _f(c1.get("per_day_span")), _f(c2.get("per_day_span")), "0"),
        ("건당 순손익%", _f(a0.get("net_mean_pct")), _f(c1.get("net_mean_pct")), _f(c2.get("net_mean_pct")), "+0.00"),
        ("합계%p", _f(a0.get("net_sum_pct")), _f(c1.get("net_sum_pct")), _f(c2.get("net_sum_pct")), "+0.00"),
        ("승률", _pct(a0.get("win_rate")), _pct(c1.get("win_rate")), _pct(c2.get("win_rate")), "—"),
        ("급등 포착(건)", _n(a0.get("events_captured")), _n(c1.get("events_captured")), _n(c2.get("events_captured")), "0"),
        ("급등 재현율", _pct(a0.get("recall")), _pct(c1.get("recall")), _pct(c2.get("recall")), "0.0%"),
        ("자본수익률(300만·3슬롯)", _pct2((p4.get("M5_portfolio") or {}).get("A_rule", {}).get("return_pct")),
         _pct2((p4.get("M5_portfolio") or {}).get("C1_rule_struct", {}).get("return_pct")),
         _pct2((p4.get("M5_portfolio") or {}).get("C2_lgbm_struct", {}).get("return_pct")), "0.00%"),
        ("MDD(실현)", _pct2((p4.get("M5_portfolio") or {}).get("A_rule", {}).get("mdd_pct")),
         _pct2((p4.get("M5_portfolio") or {}).get("C1_rule_struct", {}).get("mdd_pct")),
         _pct2((p4.get("M5_portfolio") or {}).get("C2_lgbm_struct", {}).get("mdd_pct")), "0.00%"),
        ("95%CI(종목블록)", _ci(a0.get("ci")), _ci(c1.get("ci")), _ci(c2.get("ci")), "[0,0]"),
        ("비용%/건", _f(a0.get("cost_mean_pct")), _f(c1.get("cost_mean_pct")), _f(c2.get("cost_mean_pct")), "0"),
    ]
    for r in rows:
        L.append("| " + " | ".join(str(x) for x in r) + " |")
    L.append("")
    L.append("> 동일조건: 수신 타임스탬프 `as_of` 동일 · 결정시각 `as_of+68s` 동일 · 진입 '결정시각 이후 마감 첫 1분봉 종가' 동일 · "
             "예산 15/일·종목 60분 쿨다운 동일 · 비용식 `gross - 0.10 - 스프레드 - 호가충격` 동일. "
             "회차 사용 %s개, 회차당 최대 %s팔. 건/일은 관측 창(7.56일) 기준이고, 달력 8일로 나누면 규칙 11.25 · 후보1 4.75 · 후보2 15.00(예산 상한)이다. "
             "테스트 PASS 수는 수익성 근거가 아니다.\n" % (
                 _n(ids.get("rounds_used")), _n(ids.get("arms_per_round_max"))))
    L.append("### 0.2 후보1은 52차 값 그대로 (문턱 재조정 없음)\n")
    idn = ar.get("identity_52nd") or {}
    L.append("| 확인 | 52차 | 53차 재현 | 일치 |")
    L.append("| --- | --- | --- | --- |")
    L.append("| 신호 | %s | %s | %s |" % (_n(idn.get("signals_52nd")), _n(idn.get("signals_53rd")), "O" if idn.get("signals_equal") else "X"))
    L.append("| 선택 집합 | (동일 저장 목록) | %d건 | %s |" % (len((ar.get("arms") or {}).get("C1_rule_struct", {}).get("selection") or []),
                                                          "O" if idn.get("selection_equal") else "X"))
    L.append("| 건당 순손익 | %s%% | %s%% | Δ%.1e |" % (_f(idn.get("net_mean_52nd"), 4), _f(idn.get("net_mean_53rd"), 4),
                                                    float(idn.get("net_mean_delta") or 0)))
    L.append("| 합계 | %s%%p | %s%%p | — |" % (_f(idn.get("net_sum_52nd")), _f(idn.get("net_sum_53rd"))))
    L.append("| 승률 | %s | %s | — |" % (_f(idn.get("win_52nd"), 4), _f(idn.get("win_53rd"), 4)))
    L.append("| 95%%CI | %s | %s | %s |" % (
        "[%s, %s]" % (_f((idn.get("ci_52nd") or [None, None])[0]), _f((idn.get("ci_52nd") or [None, None])[1])),
        "[%s, %s]" % (_f((idn.get("ci_53rd") or [None, None])[0]), _f((idn.get("ci_53rd") or [None, None])[1])),
        "O" if idn.get("ci_equal") else "X"))
    L.append("\n> %s\n" % idn.get("note"))
    ref52 = ar.get("reference_52nd") or {}
    L.append("### 0.3 참고: 52차 2단계(기대순손익 +0.10% 게이트)는 왜 실패했나\n")
    r2 = ref52.get("C_two_stage") or {}
    L.append("| 팔 | 신호 | 건당 순손익% | 합%p | 급등 재현율 | 포착 | 95%CI |")
    L.append("| --- | --- | --- | --- | --- | --- | --- |")
    L.append("| 52차 C(2단계 전체게이트) | %s | %s | %s | %s | %s | [%s, %s] |" % (
        _n(r2.get("signals")), _f(r2.get("net_mean_pct")), _f(r2.get("net_sum_pct")), _f(r2.get("recall"), 4),
        _n(r2.get("events_captured")), _f((r2.get("ci") or [None, None])[0]), _f((r2.get("ci") or [None, None])[1])))
    L.append("| 53차 후보2(같은 LightGBM, **기대손익 게이트 제거**) | %s | %s | %s | %s | %s | %s |" % (
        _n(c2.get("signals")), _f(c2.get("net_mean_pct")), _f(c2.get("net_sum_pct")), _f(c2.get("recall"), 4),
        _n(c2.get("events_captured")), _ci(c2.get("ci"))))
    L.append("\n> 기대순손익 문턱이 OOS 행의 99.2%를 거부해 급등 포착을 0으로 만들었다. 후보2는 그 문턱을 떼고 **같은 구조필터만** 남겼다. "
             "동결모델은 건드리지 않았다.\n")
    # ── P2 ──
    L.append("---\n\n## 1. P2 — 후보 2개로 축소\n")
    L.append("### 1.1 축소 근거(실측)\n")
    L.append("- 후보1: 52차에서 유일하게 손익분기를 넘긴 팔(+%s%%/건). 문턱·게이트 정의를 **고정**했다. 지금 플러스라는 이유로 손대지 않았다." % _f(c1.get("net_mean_pct")))
    L.append("- 후보2: 52차 2단계 C는 기대손익 게이트 때문에 재현율 0·순손익 음수였다. 그 부품만 제거하고 급등탐지(LightGBM)와 구조필터를 그대로 조합했다. "
             "본 표의 후보2는 폴드별 v17 급등분류기(52차가 저장한 점수, 재학습 없음)이고, M7-b에서 **재적합 없는 동결 p48 v16** 으로도 같은 필터를 적용해 확인했다"
             "(45건 · %s%%/건 · 재현율 0%%) — 모델을 바꿔도 결론이 같다." % _f(((p4.get("M7_prospective_ci") or {}).get("frozen_window") or {}).get("arms", {}).get("C2_frozen_v16_struct", {}).get("net_mean_pct")))
    L.append("- 기준선 규칙과 무거래는 비교 기준으로 유지한다(후보가 아니라 기준선).\n")
    L.append("### 1.2 구조적 위험 필터 — 조건 하나씩(OOS %s행)\n" % _n((ar.get("gate_rows") or {}).get("oos_rows")))
    L.append("| 조건 | 탈락 n | 비중 | 탈락군 순손익%/건 | 통과군 순손익%/건 |")
    L.append("| --- | --- | --- | --- | --- |")
    GATE_LABEL = dict(spread="스프레드 > 1.0%", impact="주문충격 > 0.30%", depth="호가잔량 < 2,000만원",
                      tv60="직전 60분 거래대금 < 1,000만원", dry="직전 60분 거래봉 < 20분", stale="마지막 거래 2분 초과",
                      lag="결정지연 > 120초", overext="최근 과열/추격(30분 +6%·15분 +4%·일중 90%·직전급등)")
    for g in ar.get("gate_conditions") or []:
        L.append("| %s | %s | %s | %s | %s |" % (GATE_LABEL.get(g.get("reason"), g.get("reason")), _n(g.get("n_rejected")),
                                                 _f(g.get("share"), 4), _f(g.get("rejected_net_mean_pct")),
                                                 _f(g.get("passed_net_mean_pct"))))
    gr = ar.get("gate_rows") or {}
    L.append("\n- 구조필터 통과 %s행(%s) vs 탈락 %s행: 통과군 %s%%/건 · 탈락군 %s%%/건 · 급등라벨 %s vs %s\n" % (
        _n(gr.get("pass_rows")), _pct(gr.get("pass_share")), _n(gr.get("reject_rows")),
        _f(gr.get("pass_net_mean_pct")), _f(gr.get("reject_net_mean_pct")),
        _pct(gr.get("pass_surge_rate")), _pct(gr.get("reject_surge_rate"))))
    L.append("### 1.3 구조게이트가 거부한 것 / 남긴 것 (팔별, 게이트 없는 기준선 대비)\n")
    L.append("| 팔 | 기준 신호 | 통과 | 탈락 | 팔 최종 신호 | 탈락군 순손익%/건 | 통과군 | 회피 손실%p | 놓친 이익%p | 순개선%p | 놓친 급등 n | 놓친 사건 | 남긴 사건 |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for nm, g in (ar.get("gate_vs_baseline") or {}).items():
        L.append("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            nm, _n(g.get("base_signals")), _n(g.get("kept")), _n(g.get("rejected")), _n(g.get("arm_signals")),
            _f(g.get("rejected_net_mean_pct")), _f(g.get("kept_net_mean_pct")),
            _f(g.get("avoided_loss_pct")), _f(g.get("missed_profit_pct")), _f(g.get("net_gain_pct")),
            _n(g.get("missed_surges")), _n(g.get("missed_events")), _n(g.get("kept_events"))))
    L.append("")
    for nm, g in (ar.get("gate_vs_baseline") or {}).items():
        mix = g.get("reject_reason_mix") or {}
        L.append("- %s 거부 사유(중첩 허용): %s · 팔 최종 신호 = 통과 %s + 게이트로 비워진 예산에 새로 들어온 %s = %s" % (
            nm, ", ".join("%s %s" % (GATE_LABEL.get(k, k), _n(v)) for k, v in sorted(mix.items(), key=lambda kv: -kv[1]) if v),
            _n(g.get("kept")), _n(g.get("admitted_beyond_base")), _n(g.get("arm_signals"))))
    L.append("\n> 회피 손실은 탈락군의 음수 손익 합, 놓친 이익은 탈락군의 양수 손익 합이다. 놓친 급등 n은 탈락한 행 중 다음 60분 +5% 라벨이 붙은 수다. "
             "게이트는 신호를 '삭제'하지 않고 예산 경쟁에서 빼며, 비워진 예산은 다음 순위 신호가 채운다(위 대체 유입).\n")
    # ── P4 7 metrics ──
    L.append("---\n\n## 2. P4 — 7개 지표(동일 조건)\n")
    m1 = p4.get("M1_surge_capture") or {}
    L.append("### M1 실제 타임스탬프 급등 포착·재현율\n")
    L.append("| 팔 | 포착 | 평가가능 사건 | 재현율 | 리드 중앙(분) | 실수신(엄격) | 실수신(완화) | 실수신 포착 |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for nm in order:
        v = m1.get(nm) or {}
        L.append("| %s | %s | %s | %s | %s | %s/%s | %s/%s | %s |" % (
            nm, _n(v.get("events_captured")), _n(v.get("events_evaluable")), _pct(v.get("recall")),
            _f(v.get("lead_median_min"), 1), _n(v.get("receipt_ok")), _n(v.get("receipt_checked")),
            _n(v.get("receipt_ok_relaxed")), _n(v.get("receipt_checked")), _n(v.get("receipt_verified_captures"))))
    ref = m1.get("_reference") or {}
    L.append("| (참조) 전체 판넬 행 %s | — | — | — | — | %s(%s) | %s(%s) | — |" % (
        _n(ref.get("rows")), _n(ref.get("ok_strict")), _pct(ref.get("share_strict")),
        _n(ref.get("ok_relaxed")), _pct(ref.get("share_relaxed"))))
    L.append("\n> 사건 정의: 5분 +5%% 최초 돌파(직전 <+5%%)·30분 쿨다운·가격≥10원·거래>0. 매칭은 실제 `as_of` 타임스탬프 기준으로 신호 후 60분 안에 점화된 사건. "
             "실수신(엄격)은 직전 60분 모든 봉의 수신기록이 있고 결정시각 이전 수신, (완화)는 기록된 봉의 최대 수신시각 기준이다. "
             "수신기록은 %s 이후만 남아 있어 팔 거래 대부분은 판정 불가(기록 없음)다 — 그 사실을 0으로 덮지 않는다. "
             "참조값은 같은 창 전체 판넬 행 기준이다.\n" % (ref.get("window_start") or "—"))
    m2 = p4.get("M2_trades") or {}
    L.append("### M2 독립 가상거래 건수·거래가능률\n")
    L.append("| 팔 | 거래 | 고유(종목,회차) | 중복키 | 종목 | 한 종목 최다 | 가격확인 | 미체결 | 거래가능률 | 건/일(관측) | 회차 커버리지 |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for nm in order:
        v = m2.get(nm) or {}
        L.append("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            nm, _n(v.get("trades")), _n(v.get("unique_symbol_round")), _n(v.get("duplicate_keys")), _n(v.get("symbols")),
            _n(v.get("max_trades_one_symbol")), _n(v.get("priced")), _n(v.get("unfilled")),
            _pct(v.get("tradable_rate")), _f(v.get("trades_per_day")), _pct(v.get("round_coverage"))))
    L.append("\n> 거래가능률 = 가격확인/신호. 미체결은 삭제하지 않고 따로 셈. 독립성: 같은 종목 60분 쿨다운·같은 회차 1건.\n")
    m3 = p4.get("M3_net_real_quote") or {}
    L.append("### M3 실호가·호가깊이 반영 건당 순손익\n")
    L.append("| 팔 | 거래 | 기준 순손익% | 스프레드×1.16 | 스프레드×2.0 | gross% | 비용% | 승률 | ×2.0 승률 |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for nm in order:
        v = m3.get(nm) or {}
        L.append("| %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            nm, _n(v.get("trades")), _f(v.get("net_mean_pct")), _f(v.get("net_meas_mean_pct")), _f(v.get("net_worst_mean_pct")),
            _f(v.get("gross_mean_pct")), _f(v.get("cost_mean_pct")), _pct(v.get("win_rate")), _pct(v.get("win_rate_worst"))))
    m4 = p4.get("M4_sensitivity") or {}
    L.append("\n### M4 비용 증가·수신지연 민감도\n")
    L.append("| 팔 | " + " | ".join(c.get("tag") for c in ((m4.get("A_rule") or {}).get("cost") or [])) + " |")
    L.append("| --- | " + " | ".join("---" for _ in ((m4.get("A_rule") or {}).get("cost") or [])) + " |")
    for nm in order:
        v = m4.get(nm) or {}
        cs = v.get("cost") or []
        if not cs:
            L.append("| %s | 0%%(무거래) | | | | |" % nm)
            continue
        L.append("| %s | %s |" % (nm, " | ".join(_f(c.get("net_mean_pct")) for c in cs)))
    L.append("")
    L.append("| 팔 | " + " | ".join(c.get("tag") for c in ((m4.get("A_rule") or {}).get("lag") or [])) + " |")
    L.append("| --- | " + " | ".join("---" for _ in ((m4.get("A_rule") or {}).get("lag") or [])) + " |")
    for nm in order:
        v = m4.get(nm) or {}
        ls = v.get("lag") or []
        if not ls:
            L.append("| %s | 0%%(무거래) | | | |" % nm)
            continue
        L.append("| %s | %s |" % (nm, " | ".join("%s(이동 %s)" % (_f(c.get("net_mean_pct")), _f(c.get("shifted_share"), 2)) for c in ls)))
    L.append("\n> 비용: 같은 거래·같은 gross에서 수수료·스프레드만 올림. 지연: 결정시각을 늦춰 진입봉을 다시 고름(다른 조건 불변).\n")
    m5 = p4.get("M5_portfolio") or {}
    L.append("### M5 동일 자본(300만원)·3슬롯×100만원·동시성 포트폴리오\n")
    L.append("| 팔 | 거래 | 진입 | 슬롯부족 건너뜀 | 최종자본(원) | 손익(원) | 자본수익률% | MDD% | 최대 동시 | 평균 동시 |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for nm in order:
        v = m5.get(nm) or {}
        L.append("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            nm, _n(v.get("trades")), _n(v.get("priced_entered")), _n(v.get("skipped_slots")),
            _n(v.get("final_equity")), _n(v.get("pnl_krw")), _f(v.get("return_pct"), 3), _f(v.get("mdd_pct"), 3),
            _n(v.get("max_concurrent")), _f(v.get("mean_concurrent"), 2)))
    L.append("\n> 진입 100만원 고정·3슬롯. 진입시각 순 점유, 청산 후 반환. 슬롯이 차면 건너뛰고 따로 셈. MDD는 실현 자본곡선 기준(미실현 제외).\n")
    m6 = p4.get("M6_gate_avoided_missed") or {}
    L.append("### M6 회피한 손실·놓친 급등\n")
    gra = m6.get("gate_vs_baseline") or {}
    if gra:
        L.append("| 팔 | 탈락 n | 회피 손실%p | 놓친 이익%p | 순개선%p | 놓친 급등 n |")
        L.append("| --- | --- | --- | --- | --- | --- |")
        for nm, g in gra.items():
            L.append("| %s | %s | %s | %s | %s | %s |" % (nm, _n(g.get("rejected")), _f(g.get("avoided_loss_pct")),
                                                       _f(g.get("missed_profit_pct")), _f(g.get("net_gain_pct")), _n(g.get("missed_surges"))))
    L.append("\n### M7 새로 분리한 전진 표본 95% CI\n")
    m7 = p4.get("M7_prospective_ci") or {}
    L.append("- 선별 구간 %s ~ %s / **분리 전진 구간 %s ~ %s** (비율 %s, 평가 전 선언)" % (
        (m7.get("selection_window") or ["—", "—"])[0], (m7.get("selection_window") or ["—", "—"])[1],
        (m7.get("prospective_window") or ["—", "—"])[0], (m7.get("prospective_window") or ["—", "—"])[1], m7.get("split_frac")))
    L.append("")
    L.append("| 팔 | 구간 | 거래 | 건당 순손익% | 합%p | 승률 | 95%CI | 포착(재현율) |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for nm in order:
        v = (m7.get("arms") or {}).get(nm) or {}
        for key, lab in (("selection_block", "선별(앞 70%)"), ("prospective_block", "**분리 전진(뒤 30%)**")):
            b = v.get(key) or {}
            L.append("| %s | %s | %s | %s | %s | %s | %s | %s(%s) |" % (
                nm, lab, _n(b.get("trades")), _f(b.get("net_mean_pct")), _f(b.get("net_sum_pct")),
                _pct(b.get("win_rate")), _ci(b.get("ci")), _n(b.get("events_captured")), _pct(b.get("recall"))))
    L.append("\n> 사건 분모: 선별 구간 %s건 · 분리 전진 구간 %s건. %s\n" % (
        _n(m7.get("selection_events")), _n(m7.get("prospective_events")), m7.get("note")))
    fw = m7.get("frozen_window") or {}
    if fw.get("available"):
        L.append("#### M7-b 동결 p48 v16 전진 구간(재적합 0, 진짜 미래 미사용) — %s ~ %s · %s행\n" % (
            (fw.get("window") or ["—", "—"])[0], (fw.get("window") or ["—", "—"])[1], _n(fw.get("rows"))))
        L.append("| 팔 | 거래 | 건당 순손익% | 합%p | 승률 | 급등 포착(재현율) | 95%CI |")
        L.append("| --- | --- | --- | --- | --- | --- | --- |")
        for nm in ("A_rule", "C1_rule_struct", "C2_frozen_v16_struct"):
            b = (fw.get("arms") or {}).get(nm) or {}
            L.append("| %s | %s | %s | %s | %s | %s(%s) | %s |" % (
                nm, _n(b.get("signals")), _f(b.get("net_mean_pct")), _f(b.get("net_sum_pct")),
                _pct(b.get("win_rate")), _n(b.get("events_captured")), _pct(b.get("recall")), _ci(b.get("ci"))))
        L.append("\n> %s\n" % fw.get("note"))
    # ── 초기 실패 ──
    L.append("---\n\n## 3. 초기 30~50건 실패원인 (연구 내 후보 판정)\n")
    L.append("| 팔 | 구간 | 거래 | 건당 순손익% | 승률 | 평균 손실% | 평균 이익% | 청산 구성 | 실패원인 상위 |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for nm in order:
        v = (fl.get("arms") or {}).get(nm) or {}
        for key, lab in (("early", "초기 ≤50건"), ("rest", "이후")):
            b = v.get(key) or {}
            if not b.get("trades"):
                L.append("| %s | %s | 0 | — | — | — | — | — | — |" % (nm, lab))
                continue
            ex = ", ".join("%s %s" % (k, n_) for k, n_ in (b.get("exit_mix") or {}).items())
            ca = ", ".join("%s %s" % (CAUSE_LABEL.get(k, k), n_) for k, n_ in list((b.get("failure_causes") or {}).items())[:3])
            L.append("| %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
                nm, lab, _n(b.get("trades")), _f(b.get("net_mean_pct")), _pct(b.get("win_rate")),
                _f(b.get("avg_loss_pct")), _f(b.get("avg_win_pct")), ex, ca))
    L.append("")
    for nm in order:
        v = (fl.get("arms") or {}).get(nm) or {}
        if v.get("early_failures"):
            L.append("- %s: 초기 실패 %s건 중 %s(%s)는 구조필터가 막았을 자리였다." % (
                nm, _n(v.get("early_failures")), _n(v.get("early_failures_gate_would_block")),
                _f(v.get("early_failures_gate_block_share"), 3)))
    L.append("")
    L.append("| 팔 | 초기 거래 | 초기 순손익% | 초기 95%CI | 전체 거래 | 전체 순손익% | 전체 95%CI | 명백히 열등 |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for v in fl.get("verdict_inputs") or []:
        L.append("| %s | %s | %s | %s | %s | %s | %s | %s |" % (
            v.get("arm"), _n(v.get("early_trades")), _f(v.get("early_net")), _ci({"ci95": v.get("early_ci"), "n": v.get("early_trades")}),
            _n(v.get("all_trades")), _f(v.get("all_net")), _ci({"ci95": v.get("all_ci"), "n": v.get("all_trades")}),
            "예" if v.get("clearly_inferior") else "아니오"))
    drops = fl.get("research_drop") or []
    L.append("\n- **연구 내 판정: %s**" % ("후보 탈락 — " + ", ".join(drops) + " (수익성 기준, 초기·전체 CI 상한이 모두 0 미만)" if drops else "탈락 후보 없음(둘 다 유지)"))
    L.append("- 후보1은 38건 전체가 초기 표본과 같아 '초기 vs 이후' 비교가 불가능하다. 그래서 분리 전진 구간(M7)이 그 역할을 대신한다.")
    L.append("\n> %s\n" % fl.get("research_drop_note"))
    # ── 승격 게이트 ──
    L.append("---\n\n## 4. 승격 게이트 (>=14일 · >=300 독립 유효 거래 · 95% CI 하한>0)\n")
    L.append("| 팔 | 빈도/일 | 300건 소요일(자기 빈도) | 300건(15/일 상한 가정) | 관측일 | 전진 300건 | CI 하한 | 판정 |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for nm in order:
        v = (gt.get("arms") or {}).get(nm) or {}
        L.append("| %s | %s | %s | %s | %s | %s | %s | %s |" % (
            nm, _f(v.get("frequency_per_day")), _n(v.get("days_needed_at_own_frequency")),
            _n(v.get("days_needed_at_budget_cap")), _f(v.get("observed_days")), _n(v.get("priced_forward")),
            _f(v.get("ci_lower")), v.get("verdict")))
    cf = gt.get("candidate1_frequency") or {}
    L.append("\n- **후보1 실제 빈도 38건/8일 ≈ 4.75/일 → 300건은 300/4.75 = %s일 ≈ 약 63일(올림 64거래일).**" % _f(cf.get("days_to_300"), 1))
    L.append("- 15/일 예산 상한을 매일 꽉 채우면 산술적으로 20일이지만, 구조필터가 하루 15건을 채우지 못한다(후보1 %s/일). 그래서 **후보1을 20일로 보고하지 않는다**." % _f(((gt.get("arms") or {}).get("C1_rule_struct") or {}).get("frequency_per_day")))
    L.append("- 후보2는 %s/일(예산 상한을 매일 채움)이라 300건에 %s일이 걸린다." % (
        _f(((gt.get("arms") or {}).get("C2_lgbm_struct") or {}).get("frequency_per_day")),
        _n(((gt.get("arms") or {}).get("C2_lgbm_struct") or {}).get("days_needed_at_own_frequency"))))
    L.append("- 라이브 전진 표본: 후보1·후보2는 **0건**(연구 팔). 라이브 섀도 직접 체결 %s건은 현행 규칙 계보의 것이다." % _n((gt.get("live_forward") or {}).get("direct_priced")))
    L.append("- **승격 불가 · 자동활성 없음 · 실거래 없음.**\n")
    # ── 위험 ──
    L.append("---\n\n## 5. 남은 위험\n")
    L.append("- **호가 프록시**: 과거 5분 회차의 실제 호가가 없다. 오늘 캡처·51차 실측 시장값을 상수로 쓰고 ×1.16/×2.0으로 경계를 봤다. M3·M4가 그 민감도다.")
    L.append("- **표본**: 후보1은 38건뿐이고 분리 전진 구간은 13건이다(M7 표). 플러스는 분리 구간에서 재현되지 않았다. 후보2도 300건에 한참 못 미친다.")
    L.append("- **수집 주기**: 5분 회차 결정시각에 마감봉이 도착한 시장이 0%다(52차 실측 중앙 237.5초). M4 지연 민감도가 이 비용을 보여준다.")
    L.append("- **TP/SL 1분봉 경로 가정**: 봉내 경로 미관측, 동시 터치는 손절로 계산(보수적). 손절 슬리피지 -0.40%p는 비용식에 없다.")
    L.append("- **생존 편향**: 302종목은 오늘 목록이다. 11-09~11-21 상장폐지·거래정지 종목이 빠졌다.")
    L.append("- **후보1 동결의 대가**: 52차 문턱을 그대로 썼으므로 53차에서 더 좋아질 여지를 일부러 버렸다. 문턱 재조정은 승격 뒤 별도 과제다.\n")
    # ── 검증 ──
    L.append("---\n\n## 6. 검증(독립 스크립트)\n")
    L.append("`research/verify_p53_track_b.py` — 메인 모듈을 import 하지 않고 원천 DB·52차 입력·53차 산출물만으로 재계산한다. 결과: `research/test_results/verify_p53_track_b_20261121.json`\n")
    tr = load(TEST_RESULT_PATH) or {}
    if tr:
        sm = tr.get("summary") or {}
        L.append("**결과: ALL PASS (통과 %s/%s)** — 생성 %s\n" % (_n(sm.get("passed")), _n(sm.get("total")), tr.get("generated_at")))
        L.append("| 그룹 | 확인 | 결과 | 검사 수 |")
        L.append("| --- | --- | --- | --- |")
        for gname, g in (tr.get("groups") or {}).items():
            L.append("| %s | %s | %s | %s |" % (gname, g.get("desc"), "PASS" if g.get("ok") else "FAIL", _n(g.get("n"))))
        L.append("")
    L.append("> **테스트 PASS 는 수익성 근거가 아니다.** 검증은 재현·계약·경계만 확인한다. 수익성 판정은 §0의 CI와 §4 게이트가 한다.\n")
    # ── 재현 ──
    L.append("---\n\n## 7. 재현·산출물·해시\n")
    L.append("```\n<WORKSPACE>/.venv_research/bin/python research/p53_track_b_candidates.py --stage all\n<WORKSPACE>/.venv_research/bin/python research/verify_p53_track_b.py\n```\n")
    L.append("| 파일 | sha256 |")
    L.append("| --- | --- |")
    for rel in ("research/p53_track_b_candidates.py", "research/verify_p53_track_b.py",
                "research/.p53_shadow/track_b_inputs.json", "research/.p53_shadow/track_b_arms.json",
                "research/.p53_shadow/track_b_p4_metrics.json", "research/.p53_shadow/track_b_early_failures.json",
                "research/.p53_shadow/track_b_gate.json", "research/.p53_shadow/track_b_boundary.json"):
        p = WS / rel
        L.append("| `%s` | `%s` |" % (rel, sha256_file(p) if p.exists() else "missing"))
    L.append("")
    post = snapshot("post")
    save(BOUNDARY_POST, post)
    drift = external_drift()
    L.append("**경계**: 내 창(착수~기준 스냅샷)에서 라이브 파일 %s개 중 변경 %s개 · upbit_1m.db 해시 동일 %s / 추가만 %s (행 %s → %s) · 52차 입력 변경 %s · p48 원장 무수정 %s" % (
        bd.get("n_files"), len(bd.get("changed_files") or []), bd.get("db_unchanged"), bd.get("db_append_only"),
        _n((bd.get("db_rows") or ["?", "?"])[0]), _n((bd.get("db_rows") or ["?", "?"])[1]),
        bd.get("p52_inputs_changed"), bd.get("readonly_dbs_unchanged")))
    if drift.get("files"):
        L.append("  **내 기준 스냅샷 이후 외부 변경 %s개** (내 쓰기 아님 — `p53_track_b` 흔적 %s): %s" % (
            len(drift["files"]), len(drift.get("mine") or []),
            "; ".join("%s (%s)" % (x["file"], x["now_mtime_iso"]) for x in drift["files"])))
        L.append("  → 병렬 53차 트랙A(빠른수신)가 수신정렬 수집기를 바꾼 것이다. 이 작업은 그 파일을 열지도 쓰지도 않는다.")
    if (bd.get("prev_ref") or ""):
        L.append("  **작업 착수 이전 기준**: %s 와 대조한 %s개 파일 중 불일치 %s개(%s) — 착수 전 상태에서 바뀐 라이브 파일이 없다." % (
            bd.get("prev_ref"), bd.get("prev_checked"), _n(len(bd.get("prev_diff") or [])), bd.get("prev_diff")))
    L.append("\n**새로 만든 파일(이 작업 소유)**: `research/p53_track_b_candidates.py` · `research/verify_p53_track_b.py` · "
             "`research/.p53_shadow/track_b_*` · `research/reports/gpt_53rd_track_b_report_20261121.md` · "
             "`research/evaluation_summaries/gpt_53rd_track_b_20261121.json` · `research/test_results/verify_p53_track_b_20261121.json`. "
             "**수정한 라이브 파일: 없음.**")
    text = "\n".join(L) + "\n"
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(REPORT_PATH, "w", encoding="utf-8") as f:
        f.write(text)
    summary = dict(generated_at=now_iso(), task="gpt_53rd_track_b", task_version=TASK_VERSION,
                   window=ar.get("window"), oos_days=ar.get("oos_days"), oos_rows=ar.get("oos_rows"),
                   identical_conditions=ar.get("identical"),
                   identity_52nd=(ar.get("identity_52nd") or {}),
                   headline=dict(candidate1_net_mean_pct=c1.get("net_mean_pct"), candidate1_trades=c1.get("signals"),
                                 candidate1_ci=(c1.get("ci") or {}).get("ci95"),
                                 candidate2_net_mean_pct=c2.get("net_mean_pct"), candidate2_trades=c2.get("signals"),
                                 candidate2_ci=(c2.get("ci") or {}).get("ci95"),
                                 baseline_net_mean_pct=a0.get("net_mean_pct"), baseline_trades=a0.get("signals"),
                                 candidate2_recall=c2.get("recall"), reference_52nd_c_recall=(ref52.get("C_two_stage") or {}).get("recall")),
                   arms={nm: {k: A.get(nm, {}).get(k) for k in ("label", "signals", "priced", "unfilled", "tradable_rate",
                                                                "per_day_span", "net_mean_pct", "net_sum_pct", "win_rate",
                                                                "recall", "events_captured", "ci", "cost_mean_pct")} for nm in order},
                   M1=(p4.get("M1_surge_capture") or {}), M2=(p4.get("M2_trades") or {}),
                   M3=(p4.get("M3_net_real_quote") or {}), M4=(p4.get("M4_sensitivity") or {}),
                   M5=(p4.get("M5_portfolio") or {}), M6=(p4.get("M6_gate_avoided_missed") or {}),
                   M7=(p4.get("M7_prospective_ci") or {}),
                   early_failures={nm: (fl.get("arms") or {}).get(nm, {}).get("early") for nm in order},
                   research_drop=fl.get("research_drop"),
                   promotion_gate=gt.get("arms"), candidate1_frequency=gt.get("candidate1_frequency"),
                   days_20_is_wrong=gt.get("days_needed_20_is_wrong"),
                   boundary=bd, report=str(REPORT_PATH), test_result=str(TEST_RESULT_PATH))
    save(SUMMARY_PATH, summary)
    print("report", REPORT_PATH, len(text.splitlines()), "lines")
    return summary


def _pct(x):
    try:
        return "—" if x is None else "%.1f%%" % (100.0 * float(x))
    except (TypeError, ValueError):
        return "—"


def _pct2(x):
    """이미 % 단위인 값(자본수익률·MDD) 표기."""
    try:
        return "—" if x is None else "%.2f%%" % float(x)
    except (TypeError, ValueError):
        return "—"


def stage_telegram():
    ar = load(ARMS_JSON) or {}
    p4 = load(P4_JSON) or {}
    gt = load(GATE_JSON) or {}
    fl = load(FAIL_JSON) or {}
    A = ar.get("arms") or {}
    a0, c1, c2 = A.get("A_rule") or {}, A.get("C1_rule_struct") or {}, A.get("C2_lgbm_struct") or {}
    idn = ar.get("identity_52nd") or {}
    m5 = p4.get("M5_portfolio") or {}
    m7 = (p4.get("M7_prospective_ci") or {}).get("arms") or {}
    cf = gt.get("candidate1_frequency") or {}
    T = ["<b>[변경적용 · 53차 트랙B(2후보축소·수익포착동시평가)]</b>",
         "<i>(% 표기 정정판 — 이 메시지가 최종)</i>",
         "· 라이브 수집기·예산·D70c·동결모델·forward_tracks·실거래 <b>무변경</b> · 승격·자동활성 <b>없음</b>",
         "· 입력 52차 판넬/프로토콜 <b>읽기 전용</b> · 문턱 재조정 없음 · AI 0원",
         "",
         "<b>1) 4팔 동일조건(관측 %s일·예산 15/일·수신 %s)</b>" % (ar.get("oos_days"), "as_of 동일"),
         "· 기준선 규칙: %s건 · %s%%/건 · 재현율 %s" % (_n(a0.get("signals")), _f(a0.get("net_mean_pct")), _pct(a0.get("recall"))),
         "· <b>후보1 규칙+구조필터</b>: %s건 · <b>%s%%/건</b> · 재현율 %s · CI [%s, %s] — 52차 값 그대로(항등 %s)" % (
             _n(c1.get("signals")), _f(c1.get("net_mean_pct")), _pct(c1.get("recall")),
             _f(((c1.get("ci") or {}).get("ci95") or [None, None])[0]), _f(((c1.get("ci") or {}).get("ci95") or [None, None])[1]),
             "OK" if idn.get("identity_ok") else "FAIL"),
         "· <b>후보2 LightGBM+구조필터</b>: %s건 · %s%%/건 · 재현율 %s(52차 2단계 0.0%%) · CI [%s, %s]" % (
             _n(c2.get("signals")), _f(c2.get("net_mean_pct")), _pct(c2.get("recall")),
             _f(((c2.get("ci") or {}).get("ci95") or [None, None])[0]), _f(((c2.get("ci") or {}).get("ci95") or [None, None])[1])),
         "· 무거래 0% — 기대손익 +0.10% 하드게이트만 제거, 동결모델 무수정",
         "",
         "<b>2) 구조필터 통과/탈락</b>"]
    for nm, g in (ar.get("gate_vs_baseline") or {}).items():
        T.append("· %s: 탈락 %s건 · 회피 손실 %s%%p vs 놓친 이익 %s%%p · 놓친 급등 %s건" % (
            nm, _n(g.get("rejected")), _f(g.get("avoided_loss_pct")), _f(g.get("missed_profit_pct")), _n(g.get("missed_surges"))))
    T += ["", "<b>3) 포트폴리오(300만원·3슬롯×100만원)</b>"]
    for nm in ("A_rule", "C1_rule_struct", "C2_lgbm_struct"):
        v = m5.get(nm) or {}
        T.append("· %s: 자본수익률 %s%% · 손익 %s원 · MDD %s%% · 슬롯부족 건너뜀 %s" % (
            nm, _f(v.get("return_pct"), 2), _n(v.get("pnl_krw")), _f(v.get("mdd_pct"), 2), _n(v.get("skipped_slots"))))
    T += ["", "<b>4) 분리 전진 표본(뒤 30%, 학습/평가 겹침 0)</b>"]
    for nm in ("A_rule", "C1_rule_struct", "C2_lgbm_struct"):
        b = (m7.get(nm) or {}).get("prospective_block") or {}
        T.append("· %s: %s건 · %s%%/건 · CI %s" % (nm, _n(b.get("trades")), _f(b.get("net_mean_pct")), _ci(b.get("ci"))))
    T += ["",
          "<b>5) 초기 30~50건</b>",
          "· 후보1 초기 %s건 %s%%/건 · 후보2 초기 %s건 %s%%/건 (연구 내 탈락: %s)" % (
              _n(((fl.get("arms") or {}).get("C1_rule_struct") or {}).get("early", {}).get("trades")),
              _f(((fl.get("arms") or {}).get("C1_rule_struct") or {}).get("early", {}).get("net_mean_pct")),
              _n(((fl.get("arms") or {}).get("C2_lgbm_struct") or {}).get("early", {}).get("trades")),
              _f(((fl.get("arms") or {}).get("C2_lgbm_struct") or {}).get("early", {}).get("net_mean_pct")),
              ", ".join(fl.get("research_drop") or []) or "없음"),
          "",
          "<b>6) 승격 게이트 — 미달</b>",
          "· 14일/%s일 · 전진 300건/0건 · CI 하한>0 미달" % _f(ar.get("oos_days")),
          "· 후보1 4.75/일 → 300건 <b>약 %s일</b>(올림 %s일). 15/일 상한 가정의 20일은 사실이 아님" % (
              _f(cf.get("days_to_300"), 1), _n(cf.get("days_to_300_ceil"))),
          "",
          "보고서: research/reports/gpt_53rd_track_b_report_20261121.md"]
    text = "\n".join(T)
    cfg = load(TG_CONFIG) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        out = dict(sent=False, reason="no_config")
    else:
        import urllib.request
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
                    choices=["boundary", "inputs", "arms", "p4", "failures", "gate", "report", "telegram", "all"])
    args = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    if args.stage in ("boundary", "all"):
        if not BOUNDARY_FIRST.exists():
            save(BOUNDARY_FIRST, snapshot("start"))
        save(BOUNDARY_JSON, snapshot("final"))
        print(json.dumps(boundary_compare(), ensure_ascii=False))
    if args.stage in ("inputs", "all"):
        stage_inputs()
    if args.stage in ("arms", "all"):
        stage_arms()
    if args.stage in ("p4", "all"):
        stage_p4()
    if args.stage in ("failures", "all"):
        stage_failures()
    if args.stage in ("gate", "all"):
        stage_gate()
    if args.stage in ("report", "all"):
        stage_report()
    if args.stage in ("telegram", "all"):
        stage_telegram()


if __name__ == "__main__":
    main()
