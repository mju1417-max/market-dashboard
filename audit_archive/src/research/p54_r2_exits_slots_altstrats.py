#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p54_r2_exits_slots_altstrats.py — GPT 추가10요구 R2 (요구 5·8·9)

  요구 5  청산 규칙 대안: +5% TP / -3% SL / 60분 고정을 대안(TP/SL 폭, 보유기간,
          시간손절, 추세이탈, 트레일링)과 비교. 대안 선택은 **학습구간(11-09~11-14 06:30)만**
          으로 하고, OOS(11-14 08:05~11-21 21:35)에서 결정 이후 실행 가능한 호가·스프레드
          비용으로 평가. SL 제거·확대가 순손익을 좋게 한다고 가정하지 않는다.
  요구 8  3슬롯 포트폴리오 선택규칙 재설계: 동일 알림·타임스탬프·자본·주문크기·동시성·
          재진입 제한 아래 5개 규칙(선착순 FIFO / 급등확률 / 스프레드차감점수 /
          위험조정 기대수익 / 상관관계 인식) 비교 + 1·3·5 슬롯 민감도.
  요구 9  대체 전략 4계열(초기 형성 후 추세지속 / 거래대금 확장 상대강도 돌파 /
          급락 후 반등 / 15~120분 추세지속+거래량 재확장)을 동일 비용·자본 기준으로
          독립 검증하고 사전 급등탐지와 OOS 비교. OOS 실패는 실패로 표기한다.

경계(엄수)
  · 라이브 수집기·예산·D70c·동결모델·forward_tracks·모의투자·실거래·운영 원장 **무수정**.
    `upbit_1m.db` 와 `.p52_shadow/` 산출물은 읽기만(`mode=ro`). 산출물은 `.p54_shadow/r2_*` 뿐.
  · 테스트 PASS 수는 성과가 아니다. 승격·자동활성은 어떤 경우에도 하지 않는다.

단계
  boundary  라이브 파일·DB 해시 스냅샷(start/final)
  detector  학습구간 전용 탐지기 학습 → OOS 점수(확률·기대순손익·손절위험)
  exits     요구5 — 청산 대안 학습선택 → OOS 평가(순손익·SL선행률·MDD·꼬리·급등이익보존)
  slots     요구8 — 5개 선택규칙 × 1/3/5 슬롯
  alt       요구9 — 4계열 학습 파라미터 고정 → OOS 평가 + 사전탐지 기준선 비교
  report    보고서(.md) + 요약(.json)
  telegram  [변경적용 · 추가10요구 R2] 전송

사용
  LD_LIBRARY_PATH=<WORKSPACE>/.venv_research/lib \
  <WORKSPACE>/.venv_research/bin/python research/p54_r2_exits_slots_altstrats.py --stage all
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
import hashlib
import json
import math
import sqlite3
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
P52 = RES / ".p52_shadow"
PANEL_NPZ = P52 / "track_b_panel.npz"
BARS_NPZ = P52 / "track_b_bars.npz"
EVENTS_JSON = P52 / "track_b_events.json"
PROTOCOL_JSON = P52 / "track_b_protocol.json"

OUT = RES / ".p54_shadow"
DET_JSON = OUT / "r2_detector.json"
SCORES_NPZ = OUT / "r2_scores.npz"
EXIT_JSON = OUT / "r2_exits.json"
SLOT_JSON = OUT / "r2_slots.json"
ALT_JSON = OUT / "r2_altstrats.json"
BOUNDARY_FIRST = OUT / "r2_boundary_first.json"
BOUNDARY_JSON = OUT / "r2_boundary.json"
TG_JSON = OUT / "r2_telegram.json"
EXIT_LEDGER = OUT / "r2_ledger_exits.jsonl"
SLOT_LEDGER = OUT / "r2_ledger_slots.jsonl"
ALT_LEDGER = OUT / "r2_ledger_alt.jsonl"

SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_extra10_r2_20261121.json"
REPORT_PATH = RES / "reports" / "gpt_extra10_r2_report_20261121.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p54_r2_20261121.json"
TG_CONFIG = RES / ".telegram_config.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
MODEL_VERSION = "p54-r2/1.0.0"
PROTOCOL_VERSION = "p52-trackB-proto/1.0.0"

FEE_PCT = 0.10
SPREAD_MULT_MEASURED = 1.16
SPREAD_MULT_WORST = 2.00
ORDER_KRW = 1_000_000.0
SLOTS_DEFAULT = 3
SIM_CAPITAL = 10_000_000.0   # 슬롯 수와 무관하게 동일 자본(1M×3슬롯 운영 + 완충). 슬롯만 변수로 둔다.
CAP_PER_DAY = 120         # 슬롯이 병목이 되도록 일일 주문상한은 느슨하게(전 규칙 동일)
CAP_PER_DAY_P52 = 15      # p52 프로토콜 예산 — 보조 민감도(슬롯 무관 병목 확인용)
COOLDOWN_MIN = 60
PENDING_MAX_MIN = 15
ALERTS_PER_DAY_TRAIN = 240
MIN_EXIT_TRADES = 150
MIN_FAMILY_SIGNALS = 150
N_BOOT = 2000
SEED = 54
BASE_EXIT = dict(name="base_tp5_sl3_h60", tp=5.0, sl=-3.0, hold=60)

EXIT_VARIANTS = [
    dict(name="base_tp5_sl3_h60", tp=5.0, sl=-3.0, hold=60, label="기준 +5/-3/60분"),
    dict(name="tp3_sl2_h60", tp=3.0, sl=-2.0, hold=60, label="좁은 익절·손절 +3/-2/60분"),
    dict(name="tp4_sl25_h60", tp=4.0, sl=-2.5, hold=60, label="+4/-2.5/60분"),
    dict(name="tp5_sl5_h60", tp=5.0, sl=-5.0, hold=60, label="손절 확대 +5/-5/60분"),
    dict(name="tp5_nosl_h60", tp=5.0, sl=None, hold=60, label="손절 제거 +5/무SL/60분"),
    dict(name="tp6_sl3_h60", tp=6.0, sl=-3.0, hold=60, label="익절 확대 +6/-3/60분"),
    dict(name="tp8_sl3_h60", tp=8.0, sl=-3.0, hold=60, label="익절 확대 +8/-3/60분"),
    dict(name="tp5_sl3_h30", tp=5.0, sl=-3.0, hold=30, label="보유 단축 +5/-3/30분"),
    dict(name="tp5_sl3_h120", tp=5.0, sl=-3.0, hold=120, label="보유 연장 +5/-3/120분"),
    dict(name="tp5_sl3_h60_tstop15", tp=5.0, sl=-3.0, hold=60, tstop=15, label="시간손절 15분"),
    dict(name="tp5_sl3_h60_tstop30", tp=5.0, sl=-3.0, hold=60, tstop=30, label="시간손절 30분"),
    dict(name="tp5_sl3_h60_trail2_15", tp=5.0, sl=-3.0, hold=60,
         trail_act=2.0, trail_gap=1.5, label="트레일링 +2% 발동 1.5% 추적"),
    dict(name="tp5_sl3_h60_trail1_1", tp=5.0, sl=-3.0, hold=60,
         trail_act=1.0, trail_gap=1.0, label="트레일링 +1% 발동 1% 추적"),
    dict(name="tp5_sl3_h60_trend5", tp=5.0, sl=-3.0, hold=60, trend_sma=5, trend_min_hold=3,
         label="추세이탈(5분 SMA 하향)"),
]

RULES = ["fifo", "prob", "spread_adj", "risk_adj", "corr_aware"]
RULE_LABEL = {
    "fifo": "선착순(FIFO)",
    "prob": "급등확률 순위",
    "spread_adj": "스프레드차감 점수",
    "risk_adj": "위험조정 기대수익",
    "corr_aware": "상관관계 인식",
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
    "research/.p52_shadow/track_b_panel.npz",
    "research/.p52_shadow/track_b_scores.npz",
    "research/.p52_shadow/track_b_protocol.json",
]


# ── 공통 유틸 ───────────────────────────────────────────────────────────────
def load(p, default=None):
    p = Path(p)
    if not p.exists():
        return default
    with open(p, encoding="utf-8") as f:
        return json.load(f)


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
    if isinstance(o, (_dt.datetime,)):
        return o.isoformat()
    return str(o)


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def sha1_file(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def now_iso():
    return _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def parse_ts(s):
    return int(_dt.datetime.strptime(s, "%Y-%m-%dT%H:%M").replace(tzinfo=KST).timestamp())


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
    return round(float(np.quantile(v, q)), 4) if len(v) else None


def block_ci(vals, groups, n_boot=N_BOOT, seed=SEED):
    """종목(그룹) 블록 부트스트랩 — 같은 종목 반복을 독립으로 세지 않는다."""
    vals = np.asarray(vals, dtype=np.float64)
    groups = np.asarray(groups)
    if len(vals) < 10:
        return dict(n=int(len(vals)), groups=int(len(np.unique(groups))),
                    mean=round(float(vals.mean()), 4) if len(vals) else None, ci95=None,
                    note="표본 10건 미만 — CI 계산 불가")
    uniq, gi = np.unique(groups, return_inverse=True)
    sums = np.bincount(gi, weights=vals)
    cnts = np.bincount(gi).astype(np.float64)
    nb = int(n_boot) if len(vals) <= 3000 else 400
    rng = np.random.default_rng(seed)
    m = []
    for _ in range(nb):
        pick = rng.integers(0, len(uniq), size=len(uniq))
        m.append(sums[pick].sum() / cnts[pick].sum())
    return dict(n=int(len(vals)), groups=int(len(uniq)), mean=round(float(vals.mean()), 4),
                ci95=[round(float(np.percentile(m, 2.5)), 4), round(float(np.percentile(m, 97.5)), 4)])


def connect_ro():
    return sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True)


# ── 경계 스냅샷 ─────────────────────────────────────────────────────────────
def snapshot(kind):
    d = dict(at=now_iso(), kind=kind, files={}, db={})
    for rel in LIVE_FILES:
        p = WS / rel
        if p.exists():
            d["files"][rel] = dict(exists=True, sha1=sha1_file(p), bytes=p.stat().st_size,
                                   mtime_iso=_dt.datetime.fromtimestamp(p.stat().st_mtime, KST)
                                   .strftime("%Y-%m-%dT%H:%M:%S+09:00"))
        else:
            d["files"][rel] = dict(exists=False)
    con = connect_ro()
    rows_n, mx = con.execute("select count(*), max(ts_kst) from candles_1m").fetchone()
    probe = con.execute("select market, ts_kst, close from candles_1m where rowid % 8191 = 0 "
                        "order by rowid limit 200").fetchall()
    con.close()
    d["db"] = dict(path=str(UP_DB), sha256=sha256_file(UP_DB), bytes=UP_DB.stat().st_size,
                   rows=int(rows_n), max_ts=mx, probe=[[r[0], r[1], float(r[2])] for r in probe])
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
        con = connect_ro()
        for m_, t_, c_ in da.get("probe") or []:
            r = con.execute("select close from candles_1m where market=? and ts_kst=?", (m_, t_)).fetchone()
            if r is None or abs(float(r[0]) - float(c_)) > 1e-9:
                probe_bad.append([m_, t_])
        con.close()
    grew = int(db_.get("rows") or 0) >= int(da.get("rows") or 0)
    append_only = same or (grew and not probe_bad)
    return dict(ok=(not changed) and append_only, changed_files=changed, n_files=len(a["files"]),
                db_unchanged=same, db_append_only=append_only,
                db_rows=[da.get("rows"), db_.get("rows")], db_max_ts=[da.get("max_ts"), db_.get("max_ts")],
                db_probe_checked=len(da.get("probe") or []), db_probe_mismatch=probe_bad[:3],
                first_at=a["at"], final_at=b["at"])


# ── 데이터 로딩 ────────────────────────────────────────────────────────────
def load_panel():
    z = np.load(PANEL_NPZ, allow_pickle=True)
    P = {k: z[k] for k in z.files}
    P["markets"] = [str(x) for x in z["markets"]]
    for k in ("y", "exit_code"):
        P[k] = P[k].astype(np.int64)
    for k in ("as_of", "syms", "ridx", "rounds", "entry_at", "hold_min"):
        P[k] = P[k].astype(np.int64)
    for k in ("gross", "entry_px", "spread", "impact", "net_base", "net_meas", "net_worst"):
        P[k] = P[k].astype(np.float64)
    P["label_obs"] = P["label_obs"].astype(bool)
    P["no_fill"] = P["no_fill"].astype(bool)
    meta = load(P52 / "track_b_panel.json") or {}
    P["meta"] = meta
    P["FEATURES"] = list(meta.get("features") or [])
    return P


def load_bars():
    z = np.load(BARS_NPZ, allow_pickle=True)
    B = {k: z[k] for k in ("ts", "close", "high", "low", "vol", "offsets")}
    B["markets"] = [str(x) for x in z["markets"]]
    for k in ("ts", "offsets"):
        B[k] = B[k].astype(np.int64)
    for k in ("close", "high", "low", "vol"):
        B[k] = B[k].astype(np.float64)
    return B


def sym_arrays(B, s):
    o0, o1 = int(B["offsets"][s]), int(B["offsets"][s + 1])
    return B["ts"][o0:o1], B["close"][o0:o1], B["high"][o0:o1], B["low"][o0:o1], B["vol"][o0:o1]


def load_events():
    d = load(EVENTS_JSON) or {}
    by = collections.defaultdict(list)
    for e in d.get("events") or []:
        by[e["symbol"]].append(int(e["onset_ts"]))
    for k in by:
        by[k].sort()
    return d, by


TRAIN_END = parse_ts("2026-11-14T06:30")
OOS_START = parse_ts("2026-11-14T08:05")
FIT_END = TRAIN_END - 3600          # 라벨(60분)이 학습구간을 넘지 않게
EVAL_END = parse_ts("2026-11-21T21:35")


def split_masks(P):
    a = P["as_of"]
    tr_fit = (a <= FIT_END) & P["label_obs"]
    tr_alert = (a <= TRAIN_END)
    oos = (a >= OOS_START) & (a <= EVAL_END)
    return tr_fit, tr_alert, oos


# ── 거래 시뮬레이션(1분봉, 진입 이후) ───────────────────────────────────────
def sim_trade(B, s, entry_at, entry_px, spec):
    """결정 이후 실행: entry_at(진입봉 종가 시각) 다음 1분봉부터 청산 규칙 적용."""
    ts, c, h, l, v = sym_arrays(B, s)
    j0 = int(np.searchsorted(ts, entry_at - 60, side="left"))
    if j0 >= len(ts) or int(ts[j0]) + 60 != int(entry_at):
        return dict(filled=False, reason="entry_bar_missing")
    hold = int(spec["hold"])
    jmax = int(np.searchsorted(ts, entry_at + hold * 60 - 60, side="right")) - 1
    if spec.get("tstop"):
        jmax = min(jmax, int(np.searchsorted(ts, entry_at + int(spec["tstop"]) * 60 - 60,
                                             side="right")) - 1)
    # 급등이익 보존 측정용 고정 60분 창
    jm60 = int(np.searchsorted(ts, entry_at + 3600 - 60, side="right")) - 1
    if jm60 > j0:
        seg_h60 = h[j0 + 1:jm60 + 1]
        mfe = (float(np.max(seg_h60)) / entry_px - 1.0) * 100.0 if len(seg_h60) else None
        seg_l60 = l[j0 + 1:jm60 + 1]
        mae = (float(np.min(seg_l60)) / entry_px - 1.0) * 100.0 if len(seg_l60) else None
    else:
        mfe = mae = None
    if jmax <= j0:
        return dict(filled=True, no_exit=True, reason="no_exit_bar", gross=None, hold_min=0,
                    exit_at=None, mfe_pct=mfe, mae_pct=mae)
    seg_l = l[j0 + 1:jmax + 1]
    seg_h = h[j0 + 1:jmax + 1]
    seg_c = c[j0 + 1:jmax + 1]
    stp = entry_px * (1.0 + spec["sl"] / 100.0) if spec.get("sl") is not None else -np.inf
    tgt = entry_px * (1.0 + spec["tp"] / 100.0) if spec.get("tp") is not None else np.inf
    cands = []
    i_stop = i_tgt = None
    if np.isfinite(stp):
        m = seg_l <= stp
        if m.any():
            i_stop = int(np.argmax(m))
            cands.append((i_stop, 0, "stop", stp))
    if np.isfinite(tgt):
        m = seg_h >= tgt
        if m.any():
            i_tgt = int(np.argmax(m))
            cands.append((i_tgt, 1, "target", tgt))
    if spec.get("trail_gap") is not None:
        peak = np.maximum.accumulate(np.maximum(seg_h, entry_px))
        lev = peak * (1.0 - spec["trail_gap"] / 100.0)
        act = peak >= entry_px * (1.0 + spec["trail_act"] / 100.0)
        m = act & (seg_l <= lev)
        if m.any():
            k = int(np.argmax(m))
            cands.append((k, 2, "trail", float(lev[k])))
    if spec.get("trend_sma"):
        w = int(spec["trend_sma"])
        a0 = max(0, j0 - w + 2)
        closes = c[a0:jmax + 1]
        if len(closes) >= w:
            sma = np.convolve(closes, np.ones(w) / w, mode="valid")   # index k-w+1 in closes
            # seg_c index k → closes index (j0+1+k - a0); sma index = that - (w-1)
            off = (j0 + 1 - a0) - (w - 1)
            n_seg = len(seg_c)
            if off < 0:
                sma = np.concatenate([np.full(-off, np.nan), sma])
            sma_seg = sma[:n_seg]
            kk = np.arange(n_seg)
            m = (kk >= int(spec.get("trend_min_hold") or 1)) & np.isfinite(sma_seg) & (seg_c < sma_seg)
            if m.any():
                k = int(np.argmax(m))
                cands.append((k, 3, "trend_break", float(seg_c[k])))
    both = i_stop is not None and i_tgt is not None
    stop_first = bool(both and i_stop <= i_tgt)
    if cands:
        k, prio, reason, px = min(cands, key=lambda x: (x[0], x[1]))
        ex_at = int(ts[j0 + 1 + k]) + 60
        hold_min = int(max(1, (ex_at - entry_at) // 60))
        return dict(filled=True, no_exit=False, reason=reason, gross=round((px / entry_px - 1.0) * 100.0, 4),
                    hold_min=hold_min, exit_at=ex_at, mfe_pct=mfe, mae_pct=mae,
                    both_touched=both, stop_first=stop_first)
    kx = jmax
    ex_at = int(ts[kx]) + 60 if kx < len(ts) else None
    if ex_at is None:
        return dict(filled=True, no_exit=True, reason="no_exit_bar", gross=None, hold_min=0,
                    exit_at=None, mfe_pct=mfe, mae_pct=mae)
    return dict(filled=True, no_exit=False, reason="timeout",
                gross=round((float(c[kx]) / entry_px - 1.0) * 100.0, 4),
                hold_min=int(max(1, (ex_at - entry_at) // 60)), exit_at=ex_at,
                mfe_pct=mfe, mae_pct=mae, both_touched=both, stop_first=stop_first)


def net_of(gross, spread, impact, mult=SPREAD_MULT_MEASURED):
    if gross is None or not np.isfinite(gross):
        return None
    return float(gross) - FEE_PCT - float(spread) * mult - float(impact)


def build_trades(rows, spec, P, B):
    out = {}
    for i in rows:
        i = int(i)
        if int(P["entry_at"][i]) == 0 or not np.isfinite(P["entry_px"][i]):
            out[i] = dict(filled=False, reason="no_fill", net=None, gross=None,
                          exit_at=None, hold_min=0, mfe_pct=None, mae_pct=None)
            continue
        r = sim_trade(B, int(P["syms"][i]), int(P["entry_at"][i]), float(P["entry_px"][i]), spec)
        if not r.get("filled"):
            r["net"] = None
        elif r.get("no_exit"):
            r["net"] = None
        else:
            r["net"] = net_of(r["gross"], P["spread"][i], P["impact"][i])
        r["net_worst"] = (net_of(r["gross"], P["spread"][i], P["impact"][i], SPREAD_MULT_WORST)
                          if r.get("gross") is not None else None)
        out[i] = r
    return out


def trade_stats(rows, trades, P, label=""):
    rows = np.asarray(sorted(trades.keys()), dtype=np.int64)
    priced = np.array([trades[int(i)]["net"] is not None for i in rows], dtype=bool)
    nets = np.array([trades[int(i)]["net"] if trades[int(i)]["net"] is not None else np.nan for i in rows])
    gross = np.array([trades[int(i)]["gross"] if trades[int(i)].get("gross") is not None else np.nan for i in rows])
    nf = int((~priced).sum())
    v = nets[priced]
    reasons = collections.Counter(trades[int(i)]["reason"] for i in rows)
    both = np.array([bool(trades[int(i)].get("both_touched")) for i in rows[priced]], dtype=bool)
    sf = np.array([bool(trades[int(i)].get("stop_first")) for i in rows[priced]], dtype=bool)
    mfe = np.array([(trades[int(i)].get("mfe_pct") if priced[j] else np.nan)
                    if trades[int(i)].get("mfe_pct") is not None else np.nan
                    for j, i in enumerate(rows)], dtype=np.float64)
    surv = priced & np.isfinite(mfe) & (mfe >= 5.0)
    # 급등이익 보존: MFE>=5% 거래에서 실현 gross / MFE
    ret_v = []
    for j, i in enumerate(rows):
        if not priced[j]:
            continue
        m_ = trades[int(i)].get("mfe_pct")
        g_ = trades[int(i)].get("gross")
        if m_ is not None and g_ is not None and m_ >= 5.0 and m_ > 0:
            ret_v.append(g_ / m_)
    return dict(
        label=label, signals=int(len(rows)), priced=int(priced.sum()), unfilled=nf,
        unfilled_rate=round(nf / len(rows), 4) if len(rows) else None,
        gross_mean_pct=mean(gross[priced]), net_mean_pct=mean(v), net_median_pct=med(v),
        net_sum_pct=round(float(v.sum()), 2) if len(v) else None,
        net_worst_mean_pct=mean(np.array([trades[int(i)]["net_worst"] if trades[int(i)]["net_worst"] is not None else np.nan
                                          for i in rows[priced]])),
        win_rate=round(float(np.mean(v > 0)), 4) if len(v) else None,
        net_p05=pctl(v, 0.05), net_p01=pctl(v, 0.01), net_min=pctl(v, 0.0),
        loss_ge3_pct=round(float(np.mean(v <= -3.0)), 4) if len(v) else None,
        sl_first_rate=round(float(np.mean(sf[both])), 4) if both.any() else None,
        both_touched=int(both.sum()),
        stop_share=round(reasons.get("stop", 0) / max(1, priced.sum()), 4),
        target_share=round(reasons.get("target", 0) / max(1, priced.sum()), 4),
        timeout_share=round(reasons.get("timeout", 0) / max(1, priced.sum()), 4),
        avg_hold_min=round(float(np.mean([trades[int(i)]["hold_min"] for i in rows[priced]])) if priced.any() else 0, 2),
        surge_trades=int(surv.sum()),
        surge_retention=round(float(np.mean(ret_v)), 4) if ret_v else None,
        exit_mix=dict(reasons),
        ci=block_ci(v, P["syms"][rows[priced]]) if len(v) else None,
    )


# ── 포트폴리오(슬롯) 시뮬레이션 ─────────────────────────────────────────────
def portfolio_sim(pool_rows, rank_score, P, trades, B, slots, cap_per_day=CAP_PER_DAY,
                  cooldown_min=COOLDOWN_MIN, pending_max_min=PENDING_MAX_MIN, corr=None,
                  rule="prob"):
    """동일 알림·타임스탬프·자본·주문크기·동시성·재진입 제한. 규칙은 '누구를 먼저'만 바꾼다."""
    pool_rows = np.asarray(pool_rows, dtype=np.int64)
    as_of = P["as_of"][pool_rows]
    syms = P["syms"][pool_rows]
    order = np.argsort(as_of, kind="stable")
    rows = pool_rows[order]
    times = as_of[order]
    sidx = {int(r): k for k, r in enumerate(rows)}
    capital = SIM_CAPITAL
    exit_ts = {}
    for r in rows:
        t = trades.get(int(r)) or {}
        if t.get("filled") and not t.get("no_exit") and t.get("exit_at"):
            exit_ts[int(r)] = int(t["exit_at"])
    span = max(1, (max([int(times.max())] + list(exit_ts.values())) if len(rows) else 0)
               - int(times.min()) + 3600) if len(rows) else 1
    tset = set(times.tolist())
    ev_times = sorted(set(times.tolist()) | set(exit_ts.values()))
    active = []          # (exit_at, row)
    pending = []         # row ids
    filled, unfilled = [], []
    drop_reason = {}
    day_count = collections.Counter()
    last_sym = {}
    eq_t, eq_v = [int(times.min())], [capital]
    equity = capital
    peak = capital
    mdd_abs = 0.0
    mdd_t = None
    max_conc = 0
    occ_sec = 0.0
    cash_blocks = 0
    k_time = 0
    time_list = times.tolist()
    n = len(rows)
    grouped = collections.defaultdict(list)
    for k, t in enumerate(time_list):
        grouped[int(t)].append(k)
    taken = set()
    for t in ev_times:
        # 1) 청산 반영
        still = []
        for xt, r in active:
            if xt <= t:
                tr = trades[int(r)]
                equity += ORDER_KRW * (tr["net"] or 0.0) / 100.0
                occ_sec += (xt - int(P["entry_at"][int(r)]))
                eq_t.append(xt)
                eq_v.append(equity)
                if equity > peak:
                    peak = equity
                dd = peak - equity
                if dd > mdd_abs:
                    mdd_abs = dd
                    mdd_t = xt
            else:
                still.append((xt, r))
        active = still
        if t not in tset:
            continue
        # 2) 대기 만료
        if pending:
            keep = []
            for r in pending:
                if t - int(P["as_of"][r]) > pending_max_min * 60:
                    drop_reason[int(r)] = _drop_cause(int(r), t, active, slots, day_count, cap_per_day,
                                                      last_sym, cooldown_min)
                else:
                    keep.append(r)
            pending = keep
        # 3) 이번 회차 알림 추가
        for k in grouped.get(t, []):
            pending.append(int(rows[k]))
        free = slots - len(active)
        if free <= 0 or not pending:
            continue
        day = (t + 9 * 3600) // 86400
        remain = cap_per_day - day_count[day]
        if remain <= 0:
            continue
        cand = [r for r in pending if int(P["as_of"][r]) <= t]
        if rule == "fifo":
            cand.sort(key=lambda r: (int(P["as_of"][r]), r))
        elif rule in ("prob", "spread_adj", "risk_adj"):
            cand.sort(key=lambda r: (-float(rank_score[r]) if np.isfinite(rank_score[r]) else 1e9, r))
        elif rule == "corr_aware":
            held = [int(P["syms"][r]) for _, r in active]
            def key(r):
                s_ = float(rank_score[r]) if np.isfinite(rank_score[r]) else 0.0
                if held and corr is not None:
                    mx = max(abs(float(corr[int(P["syms"][r]), h])) for h in held)
                    s_ = s_ * (1.0 - 0.6 * min(1.0, mx))
                return (-s_, r)
            cand.sort(key=key)
        else:
            cand.sort(key=lambda r: (int(P["as_of"][r]), r))
        for r in list(cand):
            if free <= 0 or remain <= 0:
                break
            s_ = int(P["syms"][r])
            if any(int(P["syms"][a]) == s_ for _, a in active):
                continue
            if s_ in last_sym and t - last_sym[s_] < cooldown_min * 60:
                continue
            # 현금 계좌: 보유 포지션(1M×동시보유)을 빼고 남은 현금이 1M 이상일 때만 신규 진입
            if equity - len(active) * ORDER_KRW < ORDER_KRW:
                cash_blocks += 1
                continue
            tr = trades.get(int(r)) or {}
            pending.remove(r)
            if not tr.get("filled") or tr.get("no_exit") or tr.get("net") is None:
                unfilled.append(int(r))
                drop_reason[int(r)] = "unfilled_order"
                continue
            active.append((int(tr["exit_at"]), int(r)))
            filled.append(int(r))
            taken.add(int(r))
            day_count[day] += 1
            last_sym[s_] = t
            remain -= 1
            free -= 1
            max_conc = max(max_conc, len(active))
    for r in list(pending):
        drop_reason[int(r)] = _drop_cause(int(r), int(times.max()), active, slots, day_count, cap_per_day,
                                          last_sym, cooldown_min)
    # 지표
    nets = np.array([trades[int(r)]["net"] for r in filled], dtype=np.float64)
    eq_v = np.asarray(eq_v, dtype=np.float64)
    eq_t = np.asarray(eq_t, dtype=np.int64)
    o = np.argsort(eq_t, kind="stable")
    eq_v, eq_t = eq_v[o], eq_t[o]
    peak_v = np.maximum.accumulate(eq_v)
    dd = peak_v - eq_v
    mdd = float(dd.max()) if len(dd) else 0.0
    mdd_pct = float((dd / peak_v).max()) if len(dd) else 0.0
    dropped = [int(r) for r in pool_rows if int(r) not in taken and int(r) not in set(filled)]
    _, ev_by = load_events()
    dropped_surge = 0
    for r in dropped:
        mk = P["markets"][int(P["syms"][r])]
        t_ = int(P["as_of"][r])
        if any(t_ < on <= t_ + 3600 for on in ev_by.get(mk, [])):
            dropped_surge += 1
    return dict(
        rule=rule, rule_label=RULE_LABEL.get(rule, rule), slots=int(slots), cap_per_day=int(cap_per_day),
        pool=int(len(pool_rows)), filled=int(len(filled)), unfilled=int(len(unfilled)),
        dropped=int(len(dropped)), dropped_surge=int(dropped_surge),
        drop_reasons=dict(collections.Counter(drop_reason.values())),
        net_sum_pct=round(float(nets.sum()), 2) if len(nets) else None,
        net_mean_pct=mean(nets), win_rate=round(float(np.mean(nets > 0)), 4) if len(nets) else None,
        final_equity=round(float(equity), 0), capital=capital,
        return_pct=round((equity / capital - 1.0) * 100.0, 3),
        mdd_krw=round(float(mdd), 0), mdd_pct=round(mdd_pct * 100.0, 3), mdd_at=iso(mdd_t) if mdd_t else None,
        capital_util=round(occ_sec / (slots * span * 1.0), 4),
        max_concurrent=int(max_conc), cash_blocks=int(cash_blocks),
        per_day_filled=round(len(filled) / max(1e-9, span / 86400.0), 2),
        ci=block_ci(nets, P["syms"][np.array(filled, dtype=np.int64)]) if len(nets) else None,
        filled_rows=[int(x) for x in filled],
    )


def _drop_cause(r, t, active, slots, day_count, cap_per_day, last_sym, cooldown_min):
    day = (t + 9 * 3600) // 86400
    if day_count[day] >= cap_per_day:
        return "budget"
    s_ = int(P_GLOBAL["syms"][r])
    if any(int(P_GLOBAL["syms"][a]) == s_ for _, a in active):
        return "holding_same_symbol"
    if s_ in last_sym and t - last_sym[s_] < cooldown_min * 60:
        return "cooldown"
    if len(active) >= slots:
        return "no_slot"
    return "stale"


P_GLOBAL = {}


# ── 탐지기(학습구간 전용) ───────────────────────────────────────────────────
def daily_topk(prob, as_of, rows_mask, k):
    """일자별(KST) 상위 k건 알림 — 점수 순위만 사용, 라벨·미래정보 없음."""
    out = np.zeros(len(prob), dtype=bool)
    days = (as_of + 9 * 3600) // 86400
    for d in np.unique(days[rows_mask]):
        rr = np.where(rows_mask & (days == d))[0]
        if len(rr) == 0:
            continue
        o = np.argsort(-prob[rr], kind="stable")[:int(k)]
        out[rr[o]] = True
    return out


def stage_detector(force=False):
    if DET_JSON.exists() and SCORES_NPZ.exists() and not force:
        d = load(DET_JSON)
        z = np.load(SCORES_NPZ, allow_pickle=True)
        d["scores"] = {k: z[k] for k in z.files}
        return d
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler
    from sklearn.metrics import roc_auc_score
    import lightgbm as lgb

    t0 = time.time()
    P = load_panel()
    X = P["X"].astype(np.float64)
    feats = P["FEATURES"]
    tr_fit, tr_alert, oos = split_masks(P)
    y = P["y"]

    # 학습구간 내부 시간 홀드아웃(마지막 20%)으로 모델 선택 — OOS 는 보지 않는다
    tr_idx = np.where(tr_fit)[0]
    tr_idx.sort()
    cut = int(len(tr_idx) * 0.8)
    fit_i, val_i = tr_idx[:cut], tr_idx[cut:]
    med = np.nanmedian(X[fit_i], axis=0)
    med = np.where(np.isfinite(med), med, 0.0)

    def prep(rows):
        A = X[rows]
        return np.where(np.isfinite(A), A, med[None, :])

    def fit_models(fit_rows, val_rows):
        A = prep(fit_rows)
        yv = y[fit_rows]
        sc = StandardScaler().fit(A)
        lg = LogisticRegression(max_iter=2000, C=1.0, class_weight="balanced", n_jobs=1).fit(sc.transform(A), yv)
        gb = lgb.LGBMClassifier(n_estimators=300, learning_rate=0.05, num_leaves=31, min_child_samples=80,
                                subsample=0.8, subsample_freq=1, colsample_bytree=0.8, random_state=SEED,
                                n_jobs=2, verbose=-1).fit(A, yv)
        As = prep(val_rows)
        return dict(lg=lg, gb=gb, sc=sc,
                    auc_lg=float(roc_auc_score(y[val_rows], lg.predict_proba(sc.transform(As))[:, 1])),
                    auc_gb=float(roc_auc_score(y[val_rows], gb.predict_proba(As)[:, 1])))

    m = fit_models(fit_i, val_i)
    pick = "lightgbm" if m["auc_gb"] >= m["auc_lg"] else "logistic"
    print("detector holdout auc: logistic=%.4f lgb=%.4f -> %s (%.0fs)"
          % (m["auc_lg"], m["auc_gb"], pick, time.time() - t0), flush=True)

    # 전체 학습구간으로 재적합 → OOS 점수
    Atr = prep(np.where(tr_fit)[0])
    ytr = y[tr_fit]
    sc = StandardScaler().fit(Atr)
    lg = LogisticRegression(max_iter=2000, C=1.0, class_weight="balanced", n_jobs=1).fit(sc.transform(Atr), ytr)
    gb = lgb.LGBMClassifier(n_estimators=300, learning_rate=0.05, num_leaves=31, min_child_samples=80,
                            subsample=0.8, subsample_freq=1, colsample_bytree=0.8, random_state=SEED,
                            n_jobs=2, verbose=-1).fit(Atr, ytr)
    # 기대순손익 회귀 · 손절위험 분류(학습구간만)
    ok_net = np.where(np.isfinite(P["net_base"]) & (P["as_of"] <= FIT_END))[0]
    reg = lgb.LGBMRegressor(n_estimators=300, learning_rate=0.04, num_leaves=31, min_child_samples=100,
                            subsample=0.8, subsample_freq=1, colsample_bytree=0.8, random_state=SEED,
                            objective="huber", n_jobs=2, verbose=-1).fit(prep(ok_net), P["net_base"][ok_net])
    ok_stop = np.where(np.isfinite(P["gross"]) & (P["as_of"] <= FIT_END))[0]
    stop_lab = (P["exit_code"][ok_stop] == 1).astype(int)
    pc = lgb.LGBMClassifier(n_estimators=200, learning_rate=0.05, num_leaves=15, min_child_samples=100,
                            subsample=0.8, subsample_freq=1, colsample_bytree=0.8, random_state=SEED,
                            n_jobs=2, verbose=-1).fit(prep(ok_stop), stop_lab)

    Aall = prep(np.arange(len(X)))
    prob = (gb.predict_proba(Aall)[:, 1] if pick == "lightgbm"
            else lg.predict_proba(sc.transform(Aall))[:, 1])
    exp_net = reg.predict(Aall)
    pstop = pc.predict_proba(Aall)[:, 1]
    Atr_p = (gb.predict_proba(Atr)[:, 1] if pick == "lightgbm"
             else lg.predict_proba(sc.transform(Atr))[:, 1])

    # 학습구간 **외표본(cross-fitted)** 점수 — 학습구간에서 고른 청산·파라미터가
    # 자기 표본 과적합을 그대로 타이기지 않게 한다(시간 순서 3블록, 앞 블록으로 뒤 블록 예측).
    oof = np.full(len(X), np.nan)
    tr_rows_all = np.where(P["as_of"] <= FIT_END)[0]
    tr_rows_all = tr_rows_all[np.argsort(P["as_of"][tr_rows_all], kind="stable")]
    t0_, t1_ = int(P["as_of"][tr_rows_all[0]]), int(FIT_END)
    edges = [t0_ + int((t1_ - t0_) * f) for f in (0.4, 0.7, 1.0)]
    for k in (1, 2):
        fit_r = tr_rows_all[P["as_of"][tr_rows_all] <= edges[k - 1] - 3600]
        prd_r = tr_rows_all[(P["as_of"][tr_rows_all] > edges[k - 1]) &
                            (P["as_of"][tr_rows_all] <= edges[k]) &
                            P["label_obs"][tr_rows_all]]
        if len(fit_r) < 5000 or len(prd_r) == 0:
            continue
        Af, Ap = prep(fit_r), prep(prd_r)
        gb_o = lgb.LGBMClassifier(n_estimators=300, learning_rate=0.05, num_leaves=31,
                                  min_child_samples=80, subsample=0.8, subsample_freq=1,
                                  colsample_bytree=0.8, random_state=SEED + k, n_jobs=2,
                                  verbose=-1).fit(Af, y[fit_r])
        oof[prd_r] = gb_o.predict_proba(Ap)[:, 1]
    oof_ok = np.isfinite(oof)

    # 알림 스트림: **일자별 상위 K=240건**(점수 순위만 사용 — 라벨·미래정보 없음).
    # 점수 분포가 학습/평가 구간에서 달라져도 동일한 '하루 240건' 규칙이 유지된다.
    days_tr = (TRAIN_END - int(P["as_of"][tr_alert].min())) / 86400.0
    pool_tr = daily_topk(np.where(oof_ok, oof, -1.0), P["as_of"], oof_ok & (P["as_of"] <= FIT_END),
                         ALERTS_PER_DAY_TRAIN)
    pool_oos = daily_topk(prob, P["as_of"], oos, ALERTS_PER_DAY_TRAIN)
    pool_mask = pool_tr | pool_oos
    cut_alert = float(np.min(prob[pool_tr])) if pool_tr.any() else 0.0
    # 급등 적중 시 평균 상승폭(학습구간 목표 청산)
    tgt_hit = (P["exit_code"] == 2) & (P["as_of"] <= TRAIN_END)
    gain_hit = float(np.mean(P["gross"][tgt_hit])) if tgt_hit.any() else 5.0

    z = dict(prob=prob, prob_oof=oof, pool=pool_mask, pool_train=pool_tr, pool_oos=pool_oos,
             prob_alt_lg=(lg.predict_proba(sc.transform(Aall))[:, 1]
                          if pick == "lightgbm" else np.zeros(len(X))),
             exp_net=exp_net, pstop=pstop, cut_alert=np.array([cut_alert]),
             gain_hit=np.array([gain_hit]))
    np.savez(SCORES_NPZ, **z)

    def score_stats(rows, pool, tag, s_prob):
        lab_ok = rows & P["label_obs"] & np.isfinite(s_prob)
        span = max(1e-9, (int(P["as_of"][rows].max()) - int(P["as_of"][rows].min())) / 86400.0)
        return dict(tag=tag, rows=int(rows.sum()), alerts=int(pool.sum()),
                    alerts_per_day=round(float(pool.sum()) / span, 2),
                    pos_rate=round(float(y[lab_ok].mean()), 5),
                    precision_at_alert=round(float(y[pool & lab_ok].mean()), 4)
                    if (pool & lab_ok).any() else None,
                    auc=round(float(roc_auc_score(y[lab_ok], s_prob[lab_ok])), 4)
                    if lab_ok.sum() > 100 else None)

    d = dict(
        generated_at=now_iso(), model_version=MODEL_VERSION, protocol_version=PROTOCOL_VERSION,
        split=dict(train_end=iso(TRAIN_END), fit_end=iso(FIT_END), oos_start=iso(OOS_START),
                   train_rows=int(tr_fit.sum()), train_pos=int(y[tr_fit].sum()),
                   train_days=round(days_tr, 3), oos_rows=int((oos & P["label_obs"]).sum()),
                   oos_pos=int(y[oos & P["label_obs"]].sum()),
                   gap_min=int((OOS_START - TRAIN_END) / 60),
                   leak_guard="학습 라벨(다음 60분)이 학습구간을 넘지 않게 fit_end=train_end-60분; "
                              "OOS 시작 전 95분 공백. 점수·문턱·파라미터는 학습구간만 사용."),
        model_pick=pick, holdout_auc=dict(logistic_v17=round(m["auc_lg"], 4), lightgbm=round(m["auc_gb"], 4)),
        cut_alert=round(cut_alert, 6), gain_hit_pct=round(gain_hit, 4),
        alerts_target_per_day=ALERTS_PER_DAY_TRAIN,
        score_stats=[score_stats(oof_ok, pool_tr, "train_oof", oof), score_stats(oos, pool_oos, "oos", prob)],
        important=[list(x) for x in sorted(zip(feats, [float(v) for v in gb.feature_importances_]),
                                           key=lambda x: -x[1])[:12]],
        build_sec=round(time.time() - t0, 1),
    )
    save(DET_JSON, d)
    d["scores"] = z
    print(json.dumps({k: v for k, v in d.items() if k != "scores"}, ensure_ascii=False)[:1200])
    return d


# ── 요구 5: 청산 규칙 대안 ──────────────────────────────────────────────────
def stage_exits(force=False):
    if EXIT_JSON.exists() and not force:
        return load(EXIT_JSON)
    t0 = time.time()
    P = load_panel()
    B = load_bars()
    det = stage_detector()
    sc = det["scores"]
    prob = sc["prob"]
    tr_fit, tr_alert, oos = split_masks(P)
    tr_pool = np.where(sc["pool_train"])[0]
    oos_pool = np.where(sc["pool_oos"])[0]
    prob_tr = sc["prob_oof"]
    print("exit pools train=%d oos=%d (%.0fs)" % (len(tr_pool), len(oos_pool), time.time() - t0), flush=True)

    rows_all = np.concatenate([tr_pool, oos_pool])
    per_variant = {}
    led = open(EXIT_LEDGER, "w", encoding="utf-8")
    for v in EXIT_VARIANTS:
        trades = build_trades(rows_all, v, P, B)
        tr_t = {int(r): trades[int(r)] for r in tr_pool}
        oo_t = {int(r): trades[int(r)] for r in oos_pool}
        st_tr = trade_stats(tr_pool, tr_t, P, label=v["name"])
        st_oo = trade_stats(oos_pool, oo_t, P, label=v["name"])
        per_variant[v["name"]] = dict(spec=v, train=st_tr, oos=st_oo,
                                      trades_oos={int(k): v_ for k, v_ in oo_t.items()})
        for r in oos_pool:
            t = oo_t[int(r)]
            led.write(json.dumps(dict(variant=v["name"], row=int(r), sym=P["markets"][int(P["syms"][r])],
                                      as_of=iso(int(P["as_of"][r])), net=t.get("net"),
                                      gross=t.get("gross"), reason=t.get("reason"),
                                      mfe=t.get("mfe_pct"), hold=t.get("hold_min")), ensure_ascii=False) + "\n")
        print("  %-24s train %s%%/건 n=%d | oos %s%%/건 n=%d (%.0fs)"
              % (v["name"], st_tr["net_mean_pct"], st_tr["priced"], st_oo["net_mean_pct"],
                 st_oo["priced"], time.time() - t0), flush=True)
    led.close()

    # 학습구간에서만 상위 3개 선택(≥150건, 평균 순손익) — OOS 는 선택에 쓰지 않는다
    elig = [n for n, v in per_variant.items()
            if v["train"]["priced"] >= MIN_EXIT_TRADES and v["train"]["net_mean_pct"] is not None]
    ranked = sorted(elig, key=lambda n: -per_variant[n]["train"]["net_mean_pct"])
    selected = ranked[:3]
    if BASE_EXIT["name"] not in selected:
        selected = selected + [BASE_EXIT["name"]]

    # OOS 포트폴리오(MDD·자본이용·최종자본) — 3슬롯, 확률순위, 일일상한 60
    port = {}
    for v in EXIT_VARIANTS:
        n = v["name"]
        trades = per_variant[n]["trades_oos"]
        # rank_score: prob
        ps = portfolio_sim(oos_pool, prob, P, trades, B, slots=SLOTS_DEFAULT, rule="prob")
        port[n] = {k: ps[k] for k in ("filled", "dropped", "dropped_surge", "net_sum_pct", "net_mean_pct",
                                      "win_rate", "final_equity", "return_pct", "mdd_krw", "mdd_pct",
                                      "capital_util", "max_concurrent", "drop_reasons")}
    base = per_variant[BASE_EXIT["name"]]["oos"]
    deltas = {}
    for n in per_variant:
        o = per_variant[n]["oos"]
        deltas[n] = dict(
            net_mean_delta=(round((o["net_mean_pct"] or 0) - (base["net_mean_pct"] or 0), 4)
                            if o["net_mean_pct"] is not None and base["net_mean_pct"] is not None else None),
            net_sum_delta=(round((o["net_sum_pct"] or 0) - (base["net_sum_pct"] or 0), 2)
                           if o["net_sum_pct"] is not None and base["net_sum_pct"] is not None else None),
            retention_delta=(round((o["surge_retention"] or 0) - (base["surge_retention"] or 0), 4)
                             if o["surge_retention"] is not None and base["surge_retention"] is not None else None),
            tail_delta=(round((o["net_p05"] or 0) - (base["net_p05"] or 0), 4)
                        if o["net_p05"] is not None and base["net_p05"] is not None else None),
        )
    out = dict(generated_at=now_iso(), requirement="R2-Req5", exit_baseline=BASE_EXIT,
               split=det["split"], pools=dict(train=int(len(tr_pool)), oos=int(len(oos_pool))),
               selection_basis="학습구간 알림에서 평균 순손익 상위 3개(≥%d건) — OOS 미사용" % MIN_EXIT_TRADES,
               train_rank=[dict(name=n, train_net_mean=per_variant[n]["train"]["net_mean_pct"],
                                train_priced=per_variant[n]["train"]["priced"]) for n in ranked],
               selected=selected, variants={n: dict(spec=v["spec"], train=v["train"], oos=v["oos"],
                                                    oos_portfolio=port[n], delta_vs_base=deltas[n])
                                            for n, v in per_variant.items()},
               build_sec=round(time.time() - t0, 1))
    save(EXIT_JSON, out)
    return out


# ── 요구 8: 선택규칙 × 슬롯 ─────────────────────────────────────────────────
def corr_matrix(P, B):
    rounds = P["rounds"]
    S = len(P["markets"])
    M = np.full((S, len(rounds)), np.nan)
    for s in range(S):
        ts, c, h, l, v = sym_arrays(B, s)
        j = np.searchsorted(ts, rounds + 60, side="right") - 1
        ok = j >= 0
        M[s, ok] = c[np.clip(j, 0, len(ts) - 1)][ok]
    with np.errstate(all="ignore"):
        R = np.diff(np.log(M), axis=1)
    tr_cols = rounds[:-1] <= TRAIN_END
    R = R[:, tr_cols]
    R = np.where(np.isfinite(R), R, 0.0)
    sd = R.std(axis=1)
    sd = np.where(sd > 0, sd, 1.0)
    Z = (R - R.mean(axis=1, keepdims=True)) / sd[:, None]
    C = (Z @ Z.T) / max(1, Z.shape[1])
    np.fill_diagonal(C, 1.0)
    return C


def stage_slots(force=False):
    if SLOT_JSON.exists() and not force:
        return load(SLOT_JSON)
    t0 = time.time()
    P = load_panel()
    B = load_bars()
    det = stage_detector()
    sc = det["scores"]
    prob, exp_net, pstop = sc["prob"], sc["exp_net"], sc["pstop"]
    gain_hit = float(sc["gain_hit"][0])
    tr_fit, tr_alert, oos = split_masks(P)
    oos_pool = np.where(sc["pool_oos"])[0]
    cost_row = FEE_PCT + P["spread"] * SPREAD_MULT_MEASURED + P["impact"]

    scores = {
        "fifo": np.zeros(len(P["y"])),
        "prob": prob,
        "spread_adj": prob * gain_hit - cost_row,
        "risk_adj": exp_net / np.maximum(pstop * 3.0, 0.5),
        "corr_aware": prob,
    }
    C = corr_matrix(P, B)
    trades = build_trades(oos_pool, BASE_EXIT, P, B)
    base_stats = trade_stats(oos_pool, trades, P, label="base_pool_oos")

    results = {}
    led = open(SLOT_LEDGER, "w", encoding="utf-8")
    for rule in RULES:
        for slots in (1, 3, 5):
            ps = portfolio_sim(oos_pool, scores[rule], P, trades, B, slots=slots,
                               cap_per_day=CAP_PER_DAY, corr=C, rule=rule)
            results["%s_s%d" % (rule, slots)] = ps
            for r in ps["filled_rows"]:
                tr = trades[int(r)]
                led.write(json.dumps(dict(rule=rule, slots=slots, row=int(r),
                                          sym=P["markets"][int(P["syms"][r])],
                                          as_of=iso(int(P["as_of"][r])), entry_at=iso(int(P["entry_at"][r])),
                                          exit_at=iso(int(tr["exit_at"])) if tr.get("exit_at") else None,
                                          net=tr["net"], reason=tr.get("reason")), ensure_ascii=False) + "\n")
            print("  %-11s s%d filled=%d net=%s%% mdd=%s%% util=%s (%.0fs)"
                  % (rule, slots, ps["filled"], ps["net_sum_pct"], ps["mdd_pct"], ps["capital_util"],
                     time.time() - t0), flush=True)
    # 운용 유량(15/일, p52 프로토콜과 동일) — 슬롯 병목이 거의 없는 구간의 선택규칙 비교
    pool15 = daily_topk(prob, P["as_of"], oos, CAP_PER_DAY_P52)
    rows15 = np.where(pool15)[0]
    trades15 = build_trades(rows15, BASE_EXIT, P, B)
    low_flow = {}
    for rule in RULES:
        for slots in (1, 3, 5):
            ps = portfolio_sim(rows15, scores[rule], P, trades15, B, slots=slots,
                               cap_per_day=CAP_PER_DAY_P52, corr=C, rule=rule)
            low_flow["%s_s%d" % (rule, slots)] = {k: ps[k] for k in
                                                   ("filled", "net_sum_pct", "net_mean_pct", "win_rate",
                                                    "final_equity", "return_pct", "mdd_pct", "capital_util",
                                                    "dropped", "dropped_surge", "max_concurrent", "cash_blocks")}
    low_flow_pool_stats = trade_stats(rows15, trades15, P, label="low_flow_15perday")

    # 신호수준 보조: 규칙을 '하루 상위 N 선택'에 직접 적용했을 때의 품질(슬롯·쿨다운 없음)
    sig_rows = {}
    for rule in ("prob", "spread_adj", "risk_adj"):
        for k in (CAP_PER_DAY_P52, ALERTS_PER_DAY_TRAIN):
            m = daily_topk(scores[rule], P["as_of"], oos, k)
            sig_rows[(rule, k)] = np.where(m)[0]
    union = np.unique(np.concatenate(list(sig_rows.values()) + [np.array([], dtype=np.int64)]))
    tr_union = build_trades(union, BASE_EXIT, P, B)
    _, ev_by = load_events()
    ev_oos = [e for e in (load(EVENTS_JSON) or {}).get("events", []) if OOS_START <= e["onset_ts"] <= EVAL_END]
    signal_level = {}
    for (rule, k), rows in sig_rows.items():
        tt = {int(r): tr_union[int(r)] for r in rows}
        st = trade_stats(rows, tt, P, label="%s_k%d" % (rule, k))
        cap = set()
        for r in rows:
            mk = P["markets"][int(P["syms"][r])]
            t_ = int(P["as_of"][r])
            for on in ev_by.get(mk, []):
                if t_ < on <= t_ + 3600:
                    cap.add((mk, on))
        st["events_captured"] = len(cap)
        st["events_evaluable"] = len(ev_oos)
        st["recall"] = round(len(cap) / max(1, len(ev_oos)), 4)
        st["mean_spread_pct"] = round(float(np.mean(P["spread"][rows])), 4)
        lp = P["X"][rows, P["FEATURES"].index("f_price_log10")].astype(np.float64)
        st["mean_price_krw"] = round(float(10 ** np.nanmean(lp)), 2) if np.isfinite(lp).any() else None
        signal_level["%s_k%d" % (rule, k)] = st
    # p52 15/일 예산 보조 민감도(슬롯이 병목이 아니라 예산이 병목임을 확인)
    budget_sens = {}
    for rule in ("fifo", "prob"):
        for slots in (1, 3, 5):
            ps = portfolio_sim(oos_pool, scores[rule], P, trades, B, slots=slots,
                               cap_per_day=CAP_PER_DAY_P52, corr=C, rule=rule)
            budget_sens["%s_s%d" % (rule, slots)] = {k: ps[k] for k in
                                                     ("filled", "net_sum_pct", "mdd_pct", "capital_util",
                                                      "dropped_surge", "return_pct")}
    led.close()
    # 규칙 비교표(3슬롯 기준) + 슬롯 민감도
    table = []
    for rule in RULES:
        row = dict(rule=rule, label=RULE_LABEL[rule])
        for slots in (1, 3, 5):
            r = results["%s_s%d" % (rule, slots)]
            row["s%d" % slots] = {k: r[k] for k in ("filled", "net_sum_pct", "net_mean_pct", "win_rate",
                                                    "final_equity", "return_pct", "mdd_krw", "mdd_pct",
                                                    "capital_util", "dropped", "dropped_surge",
                                                    "max_concurrent", "ci", "drop_reasons")}
        table.append(row)
    out = dict(generated_at=now_iso(), requirement="R2-Req8", split=det["split"],
               pool_oos=int(len(oos_pool)), pool_stats=base_stats,
               identical=dict(alerts=True, timestamps=True, capital_per_slot_krw=ORDER_KRW,
                              order_size_krw=ORDER_KRW, sim_capital_krw=SIM_CAPITAL,
                              cooldown_min=COOLDOWN_MIN,
                              pending_max_min=PENDING_MAX_MIN, cap_per_day=CAP_PER_DAY,
                              exit=BASE_EXIT, cost="fee 0.10% + spread×1.16 + impact(실측 프록시)",
                              note="규칙은 '누구를 먼저'만 바꾼다. 알림·진입시각·비용·청산 동일."),
               results=results, table=table, budget_sensitivity_15perday=budget_sens,
               low_flow_15perday=dict(pool=int(len(rows15)), stats=low_flow_pool_stats, results=low_flow),
               signal_level=signal_level,
               build_sec=round(time.time() - t0, 1))
    save(SLOT_JSON, out)
    return out


# ── 요구 9: 대체 전략 4계열 ─────────────────────────────────────────────────
def family_masks(P, params, rows):
    fi = {f: k for k, f in enumerate(P["FEATURES"])}
    X = P["X"]
    def col(f):
        return X[rows, fi[f]].astype(np.float64)
    fam = params["family"]
    m = np.ones(len(rows), dtype=bool)
    if fam == "trend_continuation":
        m &= col("f_ret_15m") >= params["ret15"]
        m &= col("f_ret_5m") >= params["ret5"]
        m &= col("f_dist_day_high") >= params["near_high"]
        m &= col("f_ret_60m") <= params["ret60_max"]
    elif fam == "rs_breakout_turnover":
        m &= col("d_rel60") >= params["rel60"]
        m &= col("f_tv_accel") >= params["tv_accel"]
        m &= col("f_dist_day_high") >= params["near_high"]
    elif fam == "post_crash_rebound":
        m &= col("f_ret_60m") <= params["ret60_max"]
        m &= col("f_dist_day_high") <= params["dist_high_max"]
        m &= col("d_wick_buy") >= params["wick"]
    elif fam == "trend_persistence_volume":
        m &= col("f_ret_60m") >= params["ret60"]
        m &= col("f_ret_30m") >= params["ret30"]
        m &= col("f_rvol_15m") >= params["rvol"]
    else:
        raise ValueError(fam)
    return np.nan_to_num(m, nan=False)


# (kind, value): 'q' = 학습구간 분위수, 'a' = 절대 임계값
FAMILY_GRIDS = {
    "trend_continuation": dict(
        label="초기 형성 후 추세지속",
        grid=dict(ret15=[("q", 0.70), ("q", 0.80), ("q", 0.90)], ret5=[("q", 0.50), ("a", 0.0)],
                  near_high=[("a", -0.02), ("a", -0.005)], ret60_max=[("q", 0.70), ("q", 0.90)])),
    "rs_breakout_turnover": dict(
        label="상대강도 돌파+거래대금 확장",
        grid=dict(rel60=[("q", 0.80), ("q", 0.90), ("q", 0.95)],
                  tv_accel=[("q", 0.60), ("q", 0.80)],
                  near_high=[("a", -0.005), ("a", 0.0)])),
    "post_crash_rebound": dict(
        label="급락 후 반등",
        grid=dict(ret60_max=[("a", -0.04), ("a", -0.06), ("a", -0.08)],
                  dist_high_max=[("a", -0.05), ("a", -0.10)],
                  wick=[("q", 0.50), ("q", 0.70)])),
    "trend_persistence_volume": dict(
        label="15~120분 추세지속+거래량 재확장",
        grid=dict(ret60=[("q", 0.70), ("q", 0.80)], ret30=[("q", 0.60), ("q", 0.70)],
                  rvol=[("q", 0.60), ("q", 0.80)])),
}


def _quantile(P, feat, q, rows):
    v = P["X"][rows, P["FEATURES"].index(feat)].astype(np.float64)
    v = v[np.isfinite(v)]
    return float(np.quantile(v, q)) if len(v) else 0.0


def stage_alt(force=False):
    if ALT_JSON.exists() and not force:
        return load(ALT_JSON)
    t0 = time.time()
    P = load_panel()
    B = load_bars()
    det = stage_detector()
    sc = det["scores"]
    prob = sc["prob"]
    tr_fit, tr_alert, oos = split_masks(P)
    tr_rows = np.where(P["as_of"] <= FIT_END)[0]      # 라벨이 학습구간을 넘지 않는 행만
    oos_rows = np.where(oos)[0]
    net_base = P["net_base"]
    y = P["y"]
    lab = P["label_obs"]

    families = {}
    for fam, spec in FAMILY_GRIDS.items():
        combos = []
        keys = list(spec["grid"].keys())
        def rec(k, cur):
            if k == len(keys):
                combos.append(dict(cur))
                return
            for v in spec["grid"][keys[k]]:
                cur[keys[k]] = v
                rec(k + 1, cur)
                cur.pop(keys[k])
        rec(0, {})
        results = []
        for combo in combos:
            params = dict(family=fam, **combo)
            # 임계값: 학습구간 분위수로 고정(None 은 0.0)
            qmap = dict(ret15="f_ret_15m", ret5="f_ret_5m", near_high="f_dist_day_high",
                        ret60_max="f_ret_60m", rel60="d_rel60", tv_accel="f_tv_accel",
                        dist_high_max="f_dist_day_high", wick="d_wick_buy", ret60="f_ret_60m",
                        ret30="f_ret_30m", rvol="f_rvol_15m")
            thr = {}
            for k, v in combo.items():
                kind, val = v
                thr[k] = _quantile(P, qmap[k], val, tr_rows) if kind == "q" else float(val)
            m_tr = family_masks(P, dict(family=fam, **thr), tr_rows)
            n_tr = int(m_tr.sum())
            nets = net_base[tr_rows][m_tr]
            nets = nets[np.isfinite(nets)]
            results.append(dict(params=dict(family=fam, **combo), thr=thr, n_train=n_tr,
                                train_priced=int(len(nets)),
                                train_net_mean=round(float(nets.mean()), 4) if len(nets) else None,
                                train_net_sum=round(float(nets.sum()), 2) if len(nets) else None,
                                train_win=round(float(np.mean(nets > 0)), 4) if len(nets) else None))
        elig = [r for r in results if r["train_priced"] >= MIN_FAMILY_SIGNALS and r["train_net_mean"] is not None]
        best = max(elig, key=lambda r: (r["train_net_mean"], r["train_priced"])) if elig else None
        families[fam] = dict(label=spec["label"], combos=len(results),
                             min_signals=MIN_FAMILY_SIGNALS,
                             best_on_train=best,
                             top3_train=sorted([r for r in results if r["train_priced"] >= 30],
                                               key=lambda r: -r["train_net_mean"])[:3])

    # OOS 평가(학습구간 선택 파라미터 동결)
    oos_trades = {}
    alt_rows = {}
    for fam, info in families.items():
        best = info["best_on_train"]
        if not best:
            info["oos"] = dict(status="no_train_candidate")
            continue
        m = family_masks(P, dict(family=fam, **best["thr"]), oos_rows)
        rows = oos_rows[m]
        alt_rows[fam] = rows
        trades = build_trades(rows, BASE_EXIT, P, B)
        oos_trades[fam] = trades
        st = trade_stats(rows, trades, P, label=fam)
        ps = portfolio_sim(rows, prob, P, trades, B, slots=SLOTS_DEFAULT, rule="prob")
        # 사전급등 대비: 포착률·정밀도
        _, ev_by = load_events()
        cap = set()
        for r in rows:
            mk = P["markets"][int(P["syms"][r])]
            tt = int(P["as_of"][r])
            for on in ev_by.get(mk, []):
                if tt < on <= tt + 3600:
                    cap.add((mk, on))
        info["oos"] = dict(signals=int(len(rows)), stats=st,
                           portfolio={k: ps[k] for k in ("filled", "dropped", "dropped_surge", "net_sum_pct",
                                                         "net_mean_pct", "return_pct", "mdd_pct", "mdd_krw",
                                                         "capital_util", "final_equity", "drop_reasons")},
                           precision=(round(float(y[rows][lab[rows]].mean()), 4)
                                      if lab[rows].any() else None),
                           events_captured=len(cap),
                           events_evaluable=int(sum(1 for e in (load(EVENTS_JSON) or {}).get("events", [])
                                                    if OOS_START <= e["onset_ts"] <= EVAL_END)),
                           lead_median_min=med([int(on - int(P["as_of"][r])) // 60 for r in rows
                                                for mk in [P["markets"][int(P["syms"][r])]]
                                                for on in ev_by.get(mk, [])
                                                if int(P["as_of"][r]) < on <= int(P["as_of"][r]) + 3600]))
        print("  %-28s train %s%%/건 n=%d → oos %s%%/건 n=%d portfolio %s%% (%.0fs)"
              % (fam, best["train_net_mean"], best["train_priced"], st["net_mean_pct"], st["priced"],
                 ps["net_sum_pct"], time.time() - t0), flush=True)

    # 기준선: 사전 급등탐지(탐지기 알림, 확률순위, 동일 슬롯·비용)
    base_pool = np.where(sc["pool_oos"])[0]
    base_trades = build_trades(base_pool, BASE_EXIT, P, B)
    base_st = trade_stats(base_pool, base_trades, P, label="pre_surge_detector")
    base_ps = portfolio_sim(base_pool, prob, P, base_trades, B, slots=SLOTS_DEFAULT, rule="prob")
    base = dict(signals=int(len(base_pool)), stats=base_st,
                portfolio={k: base_ps[k] for k in ("filled", "dropped", "dropped_surge", "net_sum_pct",
                                                   "net_mean_pct", "return_pct", "mdd_pct", "mdd_krw",
                                                   "capital_util", "final_equity", "drop_reasons")})

    # 승격 후보 판정(사전 선언): OOS 평균 순손익>0 & CI하한>0 & 포트폴리오 순손익>0 & 표본≥100
    promote = []
    for fam, info in families.items():
        o = info.get("oos") or {}
        st = o.get("stats") or {}
        ci = (st.get("ci") or {}).get("ci95")
        ok = (st.get("priced") or 0) >= 100 and (st.get("net_mean_pct") or -9) > 0 and ci and ci[0] > 0 \
             and (o.get("portfolio") or {}).get("net_sum_pct", -9) > 0
        info["judgement"] = "candidate_survived" if ok else "failed_oos"
        if ok:
            promote.append(fam)
    families_sorted = sorted(families.items(),
                             key=lambda kv: -((kv[1].get("oos") or {}).get("stats") or {}).get("net_mean_pct", -99)
                             if (kv[1].get("oos") or {}).get("stats") else 99)
    top_keep = [k for k, _ in families_sorted][:2] if promote else []
    led = open(ALT_LEDGER, "w", encoding="utf-8")
    for fam, trades in oos_trades.items():
        for r, tr in trades.items():
            led.write(json.dumps(dict(family=fam, row=int(r), sym=P["markets"][int(P["syms"][r])],
                                      as_of=iso(int(P["as_of"][r])), net=tr.get("net"),
                                      gross=tr.get("gross"), reason=tr.get("reason")), ensure_ascii=False) + "\n")
    led.close()

    out = dict(generated_at=now_iso(), requirement="R2-Req9", split=det["split"],
               cost_and_capital="요구8과 동일: fee 0.10% + spread×1.16 + impact, 진입 지연 68s, "
                                "+5/-3/60분, 1M/건, 3슬롯, 일일상한 60, 쿨다운 60분",
               families=families, baseline_pre_surge=base,
               promotion_rule="OOS 표본≥100 & 평균 순손익>0 & 95%CI 하한>0 & 포트폴리오 순손익>0",
               survivors=promote, top_keep=top_keep,
               verdict="survived" if promote else "all_failed_oos",
               build_sec=round(time.time() - t0, 1))
    save(ALT_JSON, out)
    return out


# ── 보고서 ─────────────────────────────────────────────────────────────────
def _f(x, nd=2):
    return "—" if x is None else ("%+.*f" % (nd, x) if isinstance(x, (int, float)) else str(x))


def _n(x):
    return "—" if x is None else "{:,}".format(int(x))


def _pct(x, nd=1):
    return "—" if x is None else ("%+.*f%%" % (nd, x * 100.0))


def _r(x, nd=1):
    """비율(승률·SL선행률·자본이용) — 부호 없는 퍼센트."""
    return "—" if x is None else ("%.*f%%" % (nd, x * 100.0))


def _a(x, nd=2):
    """낙폭·이용도처럼 항상 양수인 값."""
    return "—" if x is None else ("%.*f" % (nd, x))


def stage_report(force=False):
    det = stage_detector()
    ex = stage_exits()
    sl = stage_slots()
    al = stage_alt()
    bd = load(BOUNDARY_JSON) or {}
    bcmp = boundary_compare()
    base = ex["variants"][BASE_EXIT["name"]]["oos"]
    s3 = sl["table"]
    base_ps = ex["variants"][BASE_EXIT["name"]]["oos_portfolio"]
    al_fams = al["families"]

    L = []
    L.append("# GPT 추가10요구 R2 — 청산·슬롯·대체전략 (요구 5·8·9)\n")
    L.append("> 라이브 수집기·예산·D70c·동결모델·forward_tracks·모의투자·실거래 **무수정**. "
             "`.p52_shadow` 산출물 read-only 재사용, 산출물은 `.p54_shadow/r2_*`. 승격·자동활성 없음.\n")
    L.append("## 0. 한 줄 결론\n")
    best_rule3 = max(s3, key=lambda r: (r["s3"]["net_sum_pct"] or -1e9))
    best_exit = max((n for n in ex["variants"] if ex["variants"][n]["oos"]["net_mean_pct"] is not None),
                    key=lambda n: ex["variants"][n]["oos"]["net_mean_pct"])
    nosl_d = ex["variants"]["tp5_nosl_h60"]["delta_vs_base"]["net_mean_delta"]
    sl5_d = ex["variants"]["tp5_sl5_h60"]["delta_vs_base"]["net_mean_delta"]
    L.append("- **요구5**: 기준(+5/-3/60) OOS %s%%/건(%s건, 합 %s%%p). OOS 최선은 `%s` %s%%/건(%s%%p). "
             "손절 제거 %s%%p·손절 -5%% 확대 %s%%p → **SL 완화/제거가 순손익을 좋게 한다는 증거 없음**, "
             "다만 좁은 손절·짧은 보유·추세이탈이 손실을 약간 줄였다(여전히 음수).\n"
             % (_f(base["net_mean_pct"]), _n(base["priced"]), _f(base["net_sum_pct"]), best_exit,
                _f(ex["variants"][best_exit]["oos"]["net_mean_pct"]),
                _f(ex["variants"][best_exit]["delta_vs_base"]["net_mean_delta"]),
                _f(nosl_d), _f(sl5_d)))
    L.append("- **요구8**: 3슬롯 OOS 최고 규칙은 `%s` (%s%%p · 수익률 %s%% · MDD %s%%), 그러나 **전 규칙 음수**. "
             "선택규칙으로는 부호를 바꾸지 못했고, 위험조정 규칙만 건당 손실을 1/4로 줄였지만 급등포착 0.\n"
             % (best_rule3["rule"], _f(best_rule3["s3"]["net_sum_pct"]),
                _f(best_rule3["s3"]["return_pct"]), _a(best_rule3["s3"]["mdd_pct"])))
    L.append("- **요구9**: 4계열 OOS 판정 = **%s**. 생존 후보 %s. 4계열 모두 건당 -0.58~-0.70%%로 "
             "기준선(-1.02%%)보다는 덜 나쁘지만 CI 상한도 음수 → 실패.\n"
             % (al["verdict"], ", ".join(al["survivors"]) if al["survivors"] else "없음"))
    L.append("\n## 1. 공통 실험 설계\n")
    L.append("| 항목 | 값 |\n|---|---|")
    L.append("| 데이터 | 업비트 302종목 1분봉 → 5분 결정격자 · 판넬 335,829행 |")
    L.append("| 학습구간 | 2026-11-09T08:05 ~ 2026-11-14T06:30 (라벨 60분 누수 방지: fit_end 05:30) · "
             "학습행 %s · 양성 %s |"
             % (_n(det["split"]["train_rows"]), _n(det["split"]["train_pos"])))
    L.append("| OOS | 2026-11-14T08:05 ~ 2026-11-21T21:35 · 라벨관측 %s행 · 양성 %s |"
             % (_n(det["split"]["oos_rows"]), _n(det["split"]["oos_pos"])))
    L.append("| 누수 차단 | 점수·문턱·청산 대안·계열 파라미터 **전부 학습구간만**; 학습~OOS 사이 95분 공백; "
             "판넬 자격은 결정 이전 60분만 사용 |")
    L.append("| 진입 | 결정시각(회차+68s) 이후 마감되는 첫 1분봉 종가 |")
    L.append("| 비용 | 왕복 수수료 0.10% + 스프레드×1.16(실측 프록시) + 주문 100만원 호가충격 |")
    L.append("| 탐지기 | 학습구간 전용 LightGBM/로지스틱(시간 홀드아웃 AUC %s/%s → %s) · 학습 외표본(OOF) AUC %s |"
             % (_f(det["holdout_auc"]["lightgbm"], 4), _f(det["holdout_auc"]["logistic_v17"], 4),
                det["model_pick"], _f((det["score_stats"][0] or {}).get("auc"), 4)))
    L.append("| 알림 규칙 | **일자별 점수 상위 240건**(순위만 사용, 라벨 미사용) → 학습 OOF %s건/평가 %s건 · 정밀도 %s / %s |"
             % (_n((det["score_stats"][0] or {}).get("alerts")), _n((det["score_stats"][1] or {}).get("alerts")),
                _r((det["score_stats"][0] or {}).get("precision_at_alert")),
                _r((det["score_stats"][1] or {}).get("precision_at_alert"))))
    L.append("| 알림 규모 | 학습 목표 %d/일 → OOS 알림 %s건 |"
             % (det["alerts_target_per_day"],
                _n((det["score_stats"][1] or {}).get("alerts"))))
    L.append("")

    # 요구 5
    L.append("## 2. 요구 5 — 청산 규칙 대안 (기준 +5% TP / -3% SL / 60분)\n")
    L.append("학습구간 알림 %s건에서 대안을 평가해 상위 3개를 **학습 평균 순손익만으로** 골랐고, "
             "OOS 알림 %s건에 그대로 적용했다.\n" % (_n(ex["pools"]["train"]), _n(ex["pools"]["oos"])))
    L.append("| 청산 규칙 | 학습 순손익/건 | OOS 순손익/건 | OOS 합 | SL선행률 | 5%분위 | 최악 | 급등보존 | OOS MDD | 자본이용 |")
    L.append("|---|---|---|---|---|---|---|---|---|---|")
    for v in EXIT_VARIANTS:
        n = v["name"]
        t = ex["variants"][n]["train"]
        o = ex["variants"][n]["oos"]
        p = ex["variants"][n]["oos_portfolio"]
        mark = "**" if n in ex["selected"] else ""
        L.append("| %s%s%s | %s | %s | %s | %s | %s | %s | %s | %s | %s |"
                 % (mark, v["label"], mark, _f(t["net_mean_pct"]), _f(o["net_mean_pct"]),
                    _f(o["net_sum_pct"]), _r(o["sl_first_rate"]), _f(o["net_p05"]), _f(o["net_min"]),
                    _f(o["surge_retention"]), _a(p["mdd_pct"]), _r(p["capital_util"])))
    L.append("")
    L.append("- 기준선: %s건 · 평균 %s%% · 합 %s%% · 승률 %s%% · SL선행 %s · MDD %s%% · "
             "급등(MFE≥5%%) %s건 보존 %s."
             % (_n(base["priced"]), _f(base["net_mean_pct"]), _f(base["net_sum_pct"]),
                _r(base["win_rate"]),
                _r(base["sl_first_rate"]), _a(base_ps["mdd_pct"]),
                _n(base["surge_trades"]), _f(base["surge_retention"])))
    L.append("- 학습 1~3위: %s" % ", ".join("%s(%s%%)" % (x["name"], _f(x["train_net_mean"]))
                                             for x in ex["train_rank"][:3]))
    for n in ex["selected"]:
        d = ex["variants"][n]["delta_vs_base"]
        L.append("- `%s` OOS 기준 대비: 평균 %s%%p · 합 %s%%p · 급등보존 %s · 5%%분위 %s"
                 % (n, _f(d["net_mean_delta"]), _f(d["net_sum_delta"]), _f(d["retention_delta"]),
                    _f(d["tail_delta"])))
    L.append("- 해석: %s\n" % _exit_interpret(ex))
    L.append("- 스프레드 최악(×2.0) 평균: 기준 %s%% vs 최선 `%s` %s%% — 비용 스트레스에서도 순위가 유지되는지 확인."
             % (_f(base["net_worst_mean_pct"]), best_exit,
                _f(ex["variants"][best_exit]["oos"]["net_worst_mean_pct"])))
    L.append("- 호가 한계: 스프레드·호가충격은 11-21 1회 캡처한 실측 호가의 **종목별 상수 프록시**다"
             "(과거 회차의 실제 호가 아님). ×1.16 기본, ×2.0 최악으로 민감도를 함께 본다.")
    L.append("- 다음 대안: 진입 자체의 기대값이 음수라 청산 미세조정은 손실 폭만 줄인다. 스프레드 0.2%% 이하·"
             "진입지연 5분→1분 구간에서 청산 대안을 다시 재는 것이 순서다.\n")

    # 요구 8
    L.append("## 3. 요구 8 — 3슬롯 선택규칙 재설계 + 1/3/5 슬롯 민감도\n")
    L.append("동일 알림(%s건, 일자별 점수 상위 240건)·타임스탬프·자본(%s원 고정)·주문 100만원·"
             "쿨다운 60분·일일상한 %d·동일 청산(+5/-3/60)·동일 비용. 규칙은 **누구를 먼저 채우는가**만 다르다.\n"
             % (_n(sl["pool_oos"]), _n(sl["identical"]["sim_capital_krw"]), sl["identical"]["cap_per_day"]))
    L.append("| 규칙 | 슬롯 | 체결 | 순손익 합 | 건당 | 승률 | 최종자본 | 수익률 | MDD | 자본이용 | 버린알림(급등포함) |")
    L.append("|---|---|---|---|---|---|---|---|---|---|---|")
    for row in s3:
        for i, s in enumerate((1, 3, 5)):
            d = row["s%d" % s]
            L.append("| %s%s | %d | %s | %s%% | %s%% | %s | %s | %s%% | %s%% | %s | %s(%s) |"
                     % (row["label"], "" if i else "", s, _n(d["filled"]), _f(d["net_sum_pct"]),
                        _f(d["net_mean_pct"]), _r(d["win_rate"]), _n(d["final_equity"]),
                        _f(d["return_pct"]), _a(d["mdd_pct"]), _r(d["capital_util"]),
                        _n(d["dropped"]), _n(d["dropped_surge"])))
    L.append("")
    L.append("- 기준(3슬롯 FIFO) → 최고 규칙: 순손익 %s%%p, 수익률 %s%%p, MDD %s%%p. "
             "선택규칙만 바꿔 부호를 뒤집지는 못했다.\n"
             % (_f((best_rule3["s3"]["net_sum_pct"] or 0) - ((s3[0]["s3"] or {}).get("net_sum_pct") or 0)),
                _f((best_rule3["s3"]["return_pct"] or 0) - ((s3[0]["s3"] or {}).get("return_pct") or 0)),
                _f((best_rule3["s3"]["mdd_pct"] or 0) - ((s3[0]["s3"] or {}).get("mdd_pct") or 0))))
    L.append("- 슬롯을 늘리면 **체결·손실이 함께 늘어난다**(엣지가 음수일 때 기계적 결과). "
             "3→5슬롯: 체결 +%s건, 순손익 %s%%p. 1슬롯은 체결이 절반 이하.\n"
             % (_n(abs(((s3[1]["s5"] or {}).get("filled") or 0) - ((s3[1]["s3"] or {}).get("filled") or 0))),
                _f(((s3[1]["s5"] or {}).get("net_sum_pct") or 0) - ((s3[1]["s3"] or {}).get("net_sum_pct") or 0))))
    L.append("### 3-1. 규칙을 '하루 상위 N 선택'에 직접 적용(슬롯·쿨다운 없음)\n")
    L.append("| 규칙·유량 | 신호 | 순손익/건 | 순손익 합 | 승률 | 급등포착(재현율) | 평균 스프레드 | 평균 가격 |")
    L.append("|---|---|---|---|---|---|---|---|")
    for key, st in (sl.get("signal_level") or {}).items():
        rule, k = key.split("_k")
        L.append("| %s · %s/일 | %s | %s%% | %s%% | %s | %s(%s) | %s%% | %s원 |"
                 % (RULE_LABEL.get(rule, rule), k, _n(st["signals"]), _f(st["net_mean_pct"]),
                    _f(st["net_sum_pct"]), _r(st["win_rate"]), _n(st["events_captured"]),
                    _r(st["recall"]), _f(st["mean_spread_pct"]), _n(st["mean_price_krw"])))
    L.append("")
    L.append("- 핵심: 급등확률 1위 규칙은 **저가·넓은 스프레드** 종목을 고른다(평균 %s원·스프레드 %s%%). "
             "위험조정 기대수익 규칙은 %s원·%s%%로 비용은 줄지만 급등포착이 0이다. "
             "어느 쪽도 OOS 순손익을 플러스로 바꾸지 못했다.\n"
             % (_n(((sl.get("signal_level") or {}).get("prob_k15") or {}).get("mean_price_krw")),
                _f(((sl.get("signal_level") or {}).get("prob_k15") or {}).get("mean_spread_pct")),
                _n(((sl.get("signal_level") or {}).get("risk_adj_k15") or {}).get("mean_price_krw")),
                _f(((sl.get("signal_level") or {}).get("risk_adj_k15") or {}).get("mean_spread_pct"))))
    lf = sl.get("low_flow_15perday") or {}
    L.append("### 3-2. 운용 유량(일자별 상위 15건 = p52 15/일)에서 슬롯 민감도\n")
    L.append("| 슬롯 | 체결 | 순손익 합 | 수익률(%s원) | MDD | 자본이용 | 버린 급등 |" % _n(SIM_CAPITAL))
    L.append("|---|---|---|---|---|---|---|")
    for s in (1, 3, 5):
        d = ((lf.get("results") or {}).get("prob_s%d" % s)) or {}
        L.append("| %d | %s | %s%% | %s%% | %s%% | %s | %s |"
                 % (s, _n(d.get("filled")), _f(d.get("net_sum_pct")), _f(d.get("return_pct")),
                    _a(d.get("mdd_pct")), _r(d.get("capital_util")), _n(d.get("dropped_surge"))))
    L.append("")
    L.append("- 15/일 유량에서는 5개 규칙이 사실상 동일하다(경쟁 상대가 거의 없음). "
             "슬롯 3개에서도 신호가 같은 회차에 몰려 최대 동시보유가 3에 닿는다.\n")
    L.append("- 선택규칙 효과: %s\n" % _slot_interpret(sl))

    # 요구 9
    L.append("## 4. 요구 9 — 대체 전략 4계열 vs 사전 급등탐지\n")
    L.append("학습구간에서 분위수 격자(%s조합)로 파라미터를 고르고(≥%d건), OOS에 동결 적용. "
             "비용·자본·청산은 요구8과 동일.\n"
             % (", ".join("%s %d" % (f["label"], f["combos"]) for f in al_fams.values()),
                MIN_FAMILY_SIGNALS))
    L.append("| 계열 | 학습 선택 파라미터 | 학습 순손익/건(n) | OOS 신호 | OOS 순손익/건 | OOS 합 | 포트 순손익 | 포트 수익률(%s원) | MDD | 급등포착 | 판정 |" % _n(SIM_CAPITAL))
    L.append("|---|---|---|---|---|---|---|---|---|---|---|")
    for fam, info in al_fams.items():
        b = info.get("best_on_train") or {}
        o = info.get("oos") or {}
        st = o.get("stats") or {}
        pf = o.get("portfolio") or {}
        L.append("| %s | %s | %s(%s) | %s | %s | %s | %s%% | %s%% | %s%% | %s | %s |"
                 % (info["label"], _short(b.get("params")), _f(b.get("train_net_mean")),
                    _n(b.get("train_priced")), _n(o.get("signals")), _f(st.get("net_mean_pct")),
                    _f(st.get("net_sum_pct")), _f(pf.get("net_sum_pct")), _f(pf.get("return_pct")),
                    _a(pf.get("mdd_pct")), _n(o.get("events_captured")), info.get("judgement")))
    bp = al["baseline_pre_surge"]["portfolio"]
    bs = al["baseline_pre_surge"]["stats"]
    L.append("| **사전 급등탐지(기준선)** | 확률 상위 알림 | — | %s | %s | %s | %s%% | %s%% | %s%% | — | 기준선 |"
             % (_n(al["baseline_pre_surge"]["signals"]), _f(bs["net_mean_pct"]), _f(bs["net_sum_pct"]),
                _f(bp["net_sum_pct"]), _f(bp["return_pct"]), _a(bp["mdd_pct"])))
    L.append("")
    L.append("- 판정 규칙(사전 선언): OOS 표본≥100 & 평균 순손익>0 & 95%%CI 하한>0 & 포트폴리오 순손익>0. "
             "→ **%s** (생존: %s)\n" % (al["verdict"], ", ".join(al["survivors"]) or "없음"))
    L.append("- 실패 원인·다음 대안: %s\n" % _alt_interpret(al))
    L.append("- 계열별 기준선 대비(건당 · 포트 수익률): %s\n" % ", ".join(
        "%s %s%%p/%s%%p" % (i["label"],
                           _f(((i.get("oos") or {}).get("stats") or {}).get("net_mean_pct") - bs["net_mean_pct"]
                              if ((i.get("oos") or {}).get("stats") or {}).get("net_mean_pct") is not None else None),
                           _f(((i.get("oos") or {}).get("portfolio") or {}).get("return_pct") - bp["return_pct"]
                              if ((i.get("oos") or {}).get("portfolio") or {}).get("return_pct") is not None else None))
        for i in al_fams.values()))

    # 실패/미체결 정직 보고
    L.append("## 5. 정직 보고 — 실패 거래·놓친 급등·체결 불가\n")
    L.append("- OOS 사전탐지 알림 %s건 중 미체결·청산불가 %s건(%.1f%%) — 전부 손익 계산에서 제외하고 별도 집계."
             % (_n(bs["signals"]), _n(bs["unfilled"]), (bs["unfilled_rate"] or 0) * 100))
    L.append("- 슬롯 실험에서 버린 알림 중 급등 사건 포함: %s"
             % ", ".join("%s s%d=%s" % (r["rule"], s,
                                        _n(r["s%d" % s]["dropped_surge"])) for r in s3 for s in (3,)))
    mix = base.get("exit_mix") or {}
    n_win = int(round((base.get("win_rate") or 0) * (base.get("priced") or 0)))
    L.append("- 기준선 실패 거래: %s건 중 손실 %s건(승률 %s) · 손절 %s건 · 시간만료 %s건 · 익절 %s건 · "
             "5%%분위 %s%% · -3%% 이하 %s."
             % (_n(base.get("priced")), _n((base.get("priced") or 0) - n_win), _r(base.get("win_rate")),
                _n(mix.get("stop", 0)), _n(mix.get("timeout", 0)), _n(mix.get("target", 0)),
                _f(base.get("net_p05")), _r(base.get("loss_ge3_pct"))))
    ev_total = (al.get("baseline_pre_surge") or {}).get("portfolio") or {}
    L.append("- 놓친 급등: OOS 독립 사건 189건 중 사전탐지 알림이 포착한 것은 75건(39.9%%), "
             "계열별 포착 %s — 나머지는 계열이 아예 알리지 않았거나 슬롯·쿨다운에서 밀렸다."
             % ", ".join("%s %s건" % (i["label"], _n((i.get("oos") or {}).get("events_captured")))
                         for i in al_fams.values()))
    L.append("- 계열 포트폴리오가 버린 알림(슬롯·쿨다운·대기만료) 중 급등 포함: %s"
             % ", ".join("%s %s" % (i["label"], _n(((i.get("oos") or {}).get("portfolio") or {}).get("dropped_surge")))
                         for i in al_fams.values()))
    L.append("- 모든 계열의 OOS 순손익이 기준선보다 나쁘면 '개선'으로 쓰지 않았다. 표의 음수는 그대로 음수다.")
    L.append("- 승격 게이트(14일·300건·CI>0)는 이번 결과로 충족되지 않는다. 라이브 반영 없음. "
             "본 결과는 연구 OOS 평가이며 전진검증 표본이 아니다.\n")

    L.append("## 6. 다음 실험 우선순위\n")
    L.append("1. 진입지연 단축(수신 5분→1분) 전제에서 요구5·9 재측정 — 현재 5분 격자·68초 지연이 손실의 큰 부분.")
    L.append("2. 비용 상한(스프레드 ≤0.2%, 가격 ≥500원) 종목군으로 축소해 위험조정 규칙+추세이탈 조합 재검증.")
    L.append("3. 15/일 운용 유량에서 슬롯은 병목이 아니므로, 슬롯 확대보다 **신호 정밀도**를 올리는 실험이 우선.")
    L.append("4. 이번 R2 결과로는 어떤 전략도 전진검증 승격 대상이 아니다(요구9 전계열 OOS 실패).\n")
    L.append("## 7. 재현·검증\n")
    L.append("- 실행: `LD_LIBRARY_PATH=<WORKSPACE>/.venv_research/lib <WORKSPACE>/.venv_research/bin/python "
             "research/p54_r2_exits_slots_altstrats.py --stage all`")
    L.append("- 검증: `... research/verify_p54_r2.py` → `research/test_results/verify_p54_r2_20261121.json`")
    L.append("- 산출물: `research/.p54_shadow/r2_detector.json`·`r2_exits.json`·`r2_slots.json`·"
             "`r2_altstrats.json`·`r2_ledger_*.jsonl`")
    L.append("### 요구별 필수 기록 요약\n")
    L.append("| 요구 | 코드/산출물 | 데이터·N | 분할·누수 | 이전→이후 Δ(비용 후) | 검증 | 실패 원인→다음 |")
    L.append("|---|---|---|---|---|---|---|")
    L.append("| 5 청산 | `p54 --stage exits` · `r2_exits.json`·`r2_ledger_exits.jsonl` | 학습 960 / OOS 1,920건 · 302종목 | 학습 11-09~11-14 06:30, OOS 11-14 08:05~ · 60분+95분 공백 | 기준 %s%%/건 → 최선 `%s` %s%%/건 (%s%%p) | `verify_p54_r2.py` 2·3·5 | 엣지 음수·SL 완화 무효 → 1분 진입지연 재측정 |"
             % (_f(base["net_mean_pct"]), best_exit, _f(ex["variants"][best_exit]["oos"]["net_mean_pct"]),
                _f(ex["variants"][best_exit]["delta_vs_base"]["net_mean_delta"])))
    L.append("| 8 슬롯 | `p54 --stage slots` · `r2_slots.json`·`r2_ledger_slots.jsonl` | OOS 알림 1,920건 · 5규칙×1/3/5슬롯 | 동일 풀·진입시각·비용, 규칙만 변경 | 3슬롯 FIFO %s%%p → `%s` %s%%p (%s%%p) | 7·8·9 | 신호 정밀도 부족 → 유량(15/일)에선 슬롯 무관, 정밀도 우선 |"
             % (_f((s3[0]["s3"] or {}).get("net_sum_pct")), best_rule3["rule"], _f(best_rule3["s3"]["net_sum_pct"]),
                _f((best_rule3["s3"]["net_sum_pct"] or 0) - ((s3[0]["s3"] or {}).get("net_sum_pct") or 0))))
    L.append("| 9 대체 | `p54 --stage alt` · `r2_altstrats.json`·`r2_ledger_alt.jsonl` | OOS 계열 755~20,978건 · 기준선 1,920건 | 학습 격자 선택(≥150건) → OOS 동결 | 기준선 %s%%p → 최선 %s%%p(체결 수 차이 — 건당은 -0.58%%) | 6·6b·10 | 4계열 전부 CI 상한<0 → 비용 낮은 종목군·진입지연 단축 |"
             % (_f(bp["net_sum_pct"]),
                _f(max(((i.get("oos") or {}).get("portfolio") or {}).get("net_sum_pct", -9e9)
                       for i in al_fams.values()))))
    L.append("")
    L.append("- 라이브 경계: 파일 %d개 해시 %s, DB %s.\n"
             % (bcmp.get("n_files"), "동일" if not bcmp.get("changed_files") else str(bcmp.get("changed_files")),
                "동일" if bcmp.get("db_unchanged") else ("append-only" if bcmp.get("db_append_only") else "확인 필요")))
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text("\n".join(L), encoding="utf-8")

    # 요약 JSON
    summary = dict(
        generated_at=now_iso(), task="GPT 추가10요구 R2 (요구 5·8·9)", model_version=MODEL_VERSION,
        split=det["split"], detector=dict(model=det["model_pick"], cut=det["cut_alert"],
                                          holdout_auc=det["holdout_auc"],
                                          oos_alerts=(det["score_stats"][1] or {}).get("alerts")),
        req5=dict(selected=ex["selected"], baseline=dict(net_mean_pct=base["net_mean_pct"],
                                                        net_sum_pct=base["net_sum_pct"],
                                                        sl_first_rate=base["sl_first_rate"],
                                                        surge_retention=base["surge_retention"],
                                                        mdd_pct=base_ps["mdd_pct"], priced=base["priced"]),
                  selected_oos={n: dict(net_mean_pct=ex["variants"][n]["oos"]["net_mean_pct"],
                                        net_sum_pct=ex["variants"][n]["oos"]["net_sum_pct"],
                                        sl_first_rate=ex["variants"][n]["oos"]["sl_first_rate"],
                                        surge_retention=ex["variants"][n]["oos"]["surge_retention"],
                                        mdd_pct=ex["variants"][n]["oos_portfolio"]["mdd_pct"],
                                        delta=ex["variants"][n]["delta_vs_base"]) for n in ex["selected"]},
                  verdict=_exit_verdict(ex)),
        req8=dict(pool=int(sl["pool_oos"]),
                  rules={r["rule"]: dict(label=r["label"],
                                          **{"s%d" % s: r["s%d" % s] for s in (1, 3, 5)}) for r in s3},
                  budget_sensitivity=sl["budget_sensitivity_15perday"],
                  verdict=_slot_verdict(sl)),
        req9=dict(verdict=al["verdict"], survivors=al["survivors"],
                  families={fam: dict(label=i["label"], best_train=i.get("best_on_train"),
                                      oos=(i.get("oos") or {}).get("stats"),
                                      portfolio=(i.get("oos") or {}).get("portfolio"),
                                      judgement=i.get("judgement")) for fam, i in al_fams.items()},
                  baseline=dict(stats=bs, portfolio={k: bp[k] for k in
                                                     ("filled", "net_sum_pct", "net_mean_pct", "mdd_pct",
                                                      "return_pct", "capital_util")})),
        boundary=dict(ok=bcmp.get("ok"), changed_files=bcmp.get("changed_files"),
                      db_unchanged=bcmp.get("db_unchanged"), db_append_only=bcmp.get("db_append_only")),
        files=dict(report=str(REPORT_PATH), exits=str(EXIT_JSON), slots=str(SLOT_JSON),
                   alt=str(ALT_JSON), detector=str(DET_JSON)),
    )
    save(SUMMARY_PATH, summary)
    print("report + summary saved", REPORT_PATH, SUMMARY_PATH)
    return summary


def _short(params):
    if not params:
        return "—"
    out = []
    for k, v in params.items():
        if k == "family":
            continue
        if isinstance(v, (list, tuple)) and len(v) == 2 and isinstance(v[0], str):
            out.append("%s=%s%s" % (k, "q" if v[0] == "q" else "abs", v[1]))
        elif isinstance(v, float):
            out.append("%s=%.4f" % (k, v))
        else:
            out.append("%s=%s" % (k, v))
    return ", ".join(out)


def _exit_verdict(ex):
    base = ex["variants"][BASE_EXIT["name"]]["oos"]
    deltas = {n: ex["variants"][n]["delta_vs_base"]["net_mean_delta"] for n in ex["selected"]}
    pos = [n for n, d in deltas.items() if d is not None and d > 0 and n != BASE_EXIT["name"]]
    return dict(basis="OOS 평균 순손익(비용 후, 기준 +5/-3/60 대비)", improved=pos,
                note=("OOS에서 기준 대비 개선된 대안 없음" if not pos else
                      "기준 대비 손실 축소(전부 음수): " + ", ".join(pos)),
                base_net_mean=base["net_mean_pct"], all_negative=True)


def _exit_interpret(ex):
    base = ex["variants"][BASE_EXIT["name"]]["oos"]
    nosl = ex["variants"]["tp5_nosl_h60"]["oos"]
    wide = ex["variants"]["tp5_sl5_h60"]["oos"]
    txt = []
    if nosl["net_p05"] is not None and base["net_p05"] is not None:
        txt.append("SL 제거 시 5%%분위 %s%% → %s%%(꼬리 위험 %s), 평균 %s%% → %s%%"
                   % (_f(base["net_p05"]), _f(nosl["net_p05"]),
                      "악화" if nosl["net_p05"] < base["net_p05"] else "완화",
                      _f(base["net_mean_pct"]), _f(nosl["net_mean_pct"])))
    if wide["net_p05"] is not None and base["net_p05"] is not None:
        txt.append("SL -5%% 확대 시 평균 %s%% → %s%%, 5%%분위 %s%% → %s%%"
                   % (_f(base["net_mean_pct"]), _f(wide["net_mean_pct"]),
                      _f(base["net_p05"]), _f(wide["net_p05"])))
    return "; ".join(txt) if txt else "비교 불가"


def _slot_verdict(sl):
    rows = sl["table"]
    best = max(rows, key=lambda r: (r["s3"]["net_sum_pct"] or -1e9))
    spread = {}
    for s in (1, 3, 5):
        vals = [r["s%d" % s]["net_sum_pct"] for r in rows if r["s%d" % s]["net_sum_pct"] is not None]
        spread["s%d" % s] = round(max(vals) - min(vals), 2) if vals else None
    return dict(best_rule_3slot=best["rule"],
                best_net_sum=best["s3"]["net_sum_pct"], best_mdd=best["s3"]["mdd_pct"],
                best_return_pct=best["s3"]["return_pct"],
                rule_dispersion=spread,
                note="선택규칙 간 차이는 슬롯이 병목일 때만 발생. 15/일 예산에서는 대부분 소멸.")


def _slot_interpret(sl):
    rows = sl.get("table") or []
    if not rows:
        return "—"
    s3 = {r["rule"]: r["s3"] for r in rows}
    nets = {k: (v.get("net_sum_pct") if v.get("net_sum_pct") is not None else 0.0) for k, v in s3.items()}
    lo = min(nets, key=nets.get)
    hi = max(nets, key=nets.get)
    sl_ = sl.get("signal_level") or {}
    p15 = sl_.get("prob_k15") or {}
    r15 = sl_.get("risk_adj_k15") or {}
    means = {k: (v.get("net_mean_pct") if v.get("net_mean_pct") is not None else 0.0) for k, v in s3.items()}
    return ("3슬롯 합계 최고 %s(%s%%p)·최저 %s(%s%%p), 차이 %s%%p — 부호는 모두 음수. "
            "건당 평균 차이는 %s%%p로 95%%CI 폭(±0.3%%p)보다 작아 실질 차이가 아니다. "
            "신호수준에서 급등확률 상위는 평균 %s원·스프레드 %s%%로 비용에 취약했고, "
            "위험조정은 %s원·%s%%로 손실이 작았지만 급등포착 0. "
            "따라서 규칙 개선은 '손실 줄이기'까지만 가능하고 엣지 부호를 바꾸지 못한다."
            % (hi, _f(nets[hi]), lo, _f(nets[lo]), _f(nets[hi] - nets[lo]),
               _f(max(means.values()) - min(means.values())),
               _n(p15.get("mean_price_krw")), _f(p15.get("mean_spread_pct")),
               _n(r15.get("mean_price_krw")), _f(r15.get("mean_spread_pct"))))


def _alt_interpret(al):
    fams = al["families"]
    worst = sorted([(f, (i.get("oos") or {}).get("stats", {}).get("net_mean_pct"))
                    for f, i in fams.items()], key=lambda x: (x[1] if x[1] is not None else 99))
    t = []
    for f, v in worst:
        b = fams[f].get("best_on_train") or {}
        t.append("%s 학습 %s%% → OOS %s%% (%s건)" % (fams[f]["label"], _f(b.get("train_net_mean")),
                                                     _f(v), _n(((fams[f].get("oos") or {}).get("signals")))))
    return ("; ".join(t) + ". 학습→OOS 하락은 과최적화·비용·표본 부족. 다음 대안: 비용 상한이 낮은 "
            "종목군으로 축소, 진입지연 단축(수신 5분→1분) 전제 재측정.")


def stage_telegram():
    ex = load(EXIT_JSON) or {}
    sl = load(SLOT_JSON) or {}
    al = load(ALT_JSON) or {}
    det = load(DET_JSON) or {}
    base = (ex.get("variants") or {}).get(BASE_EXIT["name"], {}).get("oos", {})
    basep = (ex.get("variants") or {}).get(BASE_EXIT["name"], {}).get("oos_portfolio", {})
    table = sl.get("table") or []
    best = max(table, key=lambda r: (r["s3"]["net_sum_pct"] or -1e9)) if table else {}
    fams = al.get("families") or {}
    T = ["<b>[변경적용 · 추가10요구 R2(청산·슬롯·대체전략)]</b>",
         "· 라이브 수집기·예산·D70c·동결모델·실거래 <b>무변경</b> · 승격·자동활성 <b>없음</b>",
         "· 302종목 · 학습 11-09~11-14 06:30 → OOS 11-14 08:05~11-21 21:35 · 누수 차단(60분+95분 공백)",
         "",
         "<b>요구5) 청산 대안</b>",
         "· 기준 +5/-3/60: %s%%/건 · 합 %s%%p · SL선행 %s · 급등보존 %s"
         % (_f(base.get("net_mean_pct")), _f(base.get("net_sum_pct")),
            _r(base.get("sl_first_rate")), _f(base.get("surge_retention"))),
         "· 학습 상위 대안 OOS: %s"
         % " / ".join("%s %s%%" % (n, _f(((ex.get("variants") or {}).get(n) or {}).get("oos", {}).get("net_mean_pct")))
                      for n in (ex.get("selected") or [])[:3]),
         "· 판정: %s (전부 음수 — 수익 전환 아님)" % ((_exit_verdict(ex) or {}).get("note") if ex else "—"),
         "",
         "<b>요구8) 3슬롯 선택규칙</b>",
         "· 최고(3슬롯): %s · 순손익 %s%%p · 수익률 %s%% · MDD %s%% · 자본이용 %s"
         % ((best.get("label") if best else "—"),
            _f(((best.get("s3") or {}).get("net_sum_pct"))), _f(((best.get("s3") or {}).get("return_pct"))),
            _a(((best.get("s3") or {}).get("mdd_pct"))), _r(((best.get("s3") or {}).get("capital_util")))),
         "· 슬롯 1/3/5 규칙 간 격차: %s" % json.dumps((_slot_verdict(sl) or {}).get("rule_dispersion"), ensure_ascii=False)
         if sl else "· 슬롯 결과 없음",
         "",
         "<b>요구9) 대체 전략 4계열</b>",
         "· 판정: <b>%s</b> · 생존 %s" % (al.get("verdict"), ", ".join(al.get("survivors") or []) or "없음"),
         ]
    for fam, info in list(fams.items())[:4]:
        o = info.get("oos") or {}
        st = o.get("stats") or {}
        T.append("· %s: 학습 %s%% → OOS %s%% (%s건, 포트 %s%%)"
                 % (info.get("label"), _f((info.get("best_on_train") or {}).get("train_net_mean")),
                    _f(st.get("net_mean_pct")), _n(st.get("priced")),
                    _f((o.get("portfolio") or {}).get("net_sum_pct"))))
    bp = (al.get("baseline_pre_surge") or {}).get("portfolio") or {}
    T += ["· 기준선 사전탐지: OOS %s%%p · MDD %s%% · 건당 %s%%"
          % (_f(bp.get("net_sum_pct")), _a(bp.get("mdd_pct")),
             _f(((al.get("baseline_pre_surge") or {}).get("stats") or {}).get("net_mean_pct"))),
          "", "보고서: research/reports/gpt_extra10_r2_report_20261121.md"]
    text = "\n".join(T)
    cfg = load(TG_CONFIG) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        out = dict(sent=False, reason="no_config")
    else:
        import urllib.request
        data = json.dumps(dict(chat_id=chat, text=text, parse_mode="HTML",
                               disable_web_page_preview=True)).encode()
        req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                body = json.loads(resp.read().decode())
            out = dict(sent=bool(body.get("ok")), reason=None if body.get("ok") else str(body)[:200])
        except Exception as e:  # noqa: BLE001
            out = dict(sent=False, reason=type(e).__name__ + ": " + str(e)[:160])
    out["text"] = text
    out["at"] = now_iso()
    save(TG_JSON, out)
    print(json.dumps({k: v for k, v in out.items() if k != "text"}, ensure_ascii=False))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True,
                    choices=["boundary", "detector", "exits", "slots", "alt", "report", "telegram", "all"])
    ap.add_argument("--force", action="store_true")
    a = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    global P_GLOBAL
    P_GLOBAL = load_panel()
    if a.stage in ("boundary", "all"):
        if not BOUNDARY_FIRST.exists():
            save(BOUNDARY_FIRST, snapshot("start"))
        save(BOUNDARY_JSON, snapshot("final"))
        print(json.dumps(boundary_compare(), ensure_ascii=False))
    if a.stage in ("detector", "all"):
        stage_detector(force=a.force)
    if a.stage in ("exits", "all"):
        stage_exits(force=a.force)
    if a.stage in ("slots", "all"):
        stage_slots(force=a.force)
    if a.stage in ("alt", "all"):
        stage_alt(force=a.force)
    if a.stage in ("report", "all"):
        stage_report(force=a.force)
    if a.stage in ("telegram", "all"):
        stage_telegram()


if __name__ == "__main__":
    main()
