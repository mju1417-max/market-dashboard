#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/forecast_eval.py — 예측값(원장) ↔ 실제 미래 결과 대조 평가.

전제
  예측값은 `research/forecast_ledger.py` 의 **append-only 원장**(판단 시점 값 + 해시 사슬)에서만 읽는다.
  결과(정답)는 `rec_live.db`(읽기 전용)와, 업비트는 1분봉 DB(`upbit_1m.db`, 읽기 전용)에서 읽는다.
  평가 코드가 예측값을 다시 계산하지 않는다 — 발송 본문에 적은 그 값이 그대로 채점 대상이다.

정의 고정(평가 전에 못 박는 것)
  · `exp_rise_pct` = 예상 상승률(%p, 조건 버킷 MFE 중앙값)  ↔ 실제 `shadow_handoff.max_pct`(같은 지평 MFE)
  · `pred_prob` = **비용 차감 승률**(rec_cond_forecast.hit = 순손익>0 비율)  ↔ 실제 `end_pct - cost_bp/100 > 0`
    → 목표 도달률과 섞지 않는다(`3b` 는 용어 정합성 점검용 참고값).
  · `hit_target` = shadow 채점 엔진의 목표(3%) 도달 여부.
  · 청산 규칙 = 손절 우선(-2%) → 목표(+3%) → 만기 종가 (shadow_handoff 의 target/stop).
    발송 본문의 `downside_pct`(-25.8% 등)는 손절가가 아니라 '하락 위험'이라 쓰지 않는다.

산출 지표 7개
  1) 예측 상승률 오차 — MAE · RMSE · 편향(예측−실제) · 중앙절대오차 (%p)
  2) 목표 상승률 도달 적중률 — 실제 도달 비율(미도달률 포함), 예측확률 구간별 분해
  3) 확률 보정(Calibration) · Brier Score — 구간표·ECE·MCE·Brier·기후 기준선 대비 skill·AUC
  4) 급등 사전포착률 · 미포착률 — 급등 시작 60분 전~5분 후 같은 종목 예측이 원장에 있었나(+시장별)
  5) 목표 도달시간 · 최대 상승 도달시간 — 1분봉 실측(도달 시각) + 예측 eta 오차(원장에 수치가 있을 때만)
  6) 실제 집행 가능 가격(`first_fillable`) 기준 순수익 — 판단 뒤 첫 1분봉 시가 진입, 비용 차감
  7) 기존 모델(baseline) 대비 개선 — 직전 예측 이동중앙값(MAE skill) · 직전 실측 승률(Brier skill)

상태 표기
  각 지표는 `state`=`measured`/`unmeasured` 이고, `unmeasured` 면 `note` 에 사유·표본수를 적는다.
  0 으로 채우지 않는다 — 원장에 없는 값은 "미측정"이다.

사용
  python3 research/forecast_eval.py                        # 최신 요약 JSON 갱신 + 표 출력
  python3 research/forecast_eval.py --json | --no-bars | --no-write
  python3 research/forecast_eval.py --db <사본> --ledger <사본> --out <경로>
  python3 research/forecast_eval.py --selftest             # 네트워크·실데이터 0
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import statistics
import sys
import time
from datetime import datetime, timedelta, timezone

WS = "/workspace"
sys.path.insert(0, os.path.join(WS, "research"))
import forecast_ledger as FL  # noqa: E402

OUT_PATH = os.path.join(WS, "research", "evaluation_summaries", "forecast_eval_latest.json")
UP_1M = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
KST = timezone(timedelta(hours=9))
MARKET_COST_BP = {"UP": 20.0, "KR": 25.0, "US": 15.0}   # 원장에 cost_bp 없을 때의 기본(왕복 bp)
CAPTURE_PRE_SEC = 3600      # 사전포착 인정: 급등 시작 60분 전부터
CAPTURE_POST_SEC = 300      # 급등 시작 5분 후까지
MIN_N = 30                  # 확률·보정 지표 최소 표본
MIN_N_SMALL = 5             # 시간·손익 지표 최소 표본
MIN_REPLAY_BARS = 30        # 1분봉 재생 최소 봉 수(60분 지평의 절반) — 희박하면 손실로 계상하지 않는다
MAX_FILL_DELAY_SEC = 300    # 판단→첫 체결 봉 5분 초과는 '집행 불가'로 보고 재생 제외


# ---------------------------------------------------------------- helpers
def iso(ts):
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S") if ts else None


def _f(v, nd=4):
    return None if v is None else round(float(v), nd)


def _utc_str(ts):
    return datetime.fromtimestamp(int(ts), timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def unmeasured(note, n=0, **kw):
    d = {"state": "unmeasured", "n": n, "note": note}
    d.update(kw)
    return d


# ---------------------------------------------------------------- inputs
def load_predictions(ledger_path=FL.LEDGER_PATH):
    """원장 → 예측 행(+해시 검증 결과)."""
    ver = FL.verify_chain(ledger_path)
    rows = [r for _, r in FL.iter_records(ledger_path) if "_broken" not in r]
    rows.sort(key=lambda x: (x.get("decision_ts") or 0, x.get("rec_id") or ""))
    return rows, ver


def load_outcomes(db_path):
    """rec_live.db(읽기 전용) → rec_id 별 결과·추적 정보."""
    con = sqlite3.connect("file:%s?mode=ro" % db_path, uri=True)
    con.row_factory = sqlite3.Row
    out = {"shadow": {}, "shadow_all": {}, "outcome": {}, "dual": {}, "rec_state": {},
           "surge_path": {}, "window": {}}
    try:
        for r in con.execute("SELECT * FROM shadow_handoff"):
            d = dict(r)
            out["shadow_all"][(r["rec_id"], int(r["horizon_sec"]))] = d
            if r["state"] == "SCORED":
                out["shadow"][(r["rec_id"], int(r["horizon_sec"]))] = d
        for r in con.execute("SELECT * FROM outcome"):
            out["outcome"][r["rec_id"]] = dict(r)
        for r in con.execute("SELECT * FROM dual_time_eval"):
            out["dual"][r["rec_id"]] = dict(r)
        for r in con.execute("SELECT rec_id, market, symbol, cost_bp, target_pct, stop_pct, decision_ts,"
                             " first_received_ts, recv_lag_sec, entry_delay_sec, state FROM rec_state"):
            out["rec_state"][r["rec_id"]] = dict(r)
        for r in con.execute("SELECT event_key, horizon_sec, base_ts, base_px, mfe_pct, mfe_ts, at_ts,"
                             " ret_pct FROM surge_path WHERE horizon_sec=1800"):
            out["surge_path"][r["event_key"]] = dict(r)
        w = con.execute("SELECT MIN(first_ts) a, MAX(first_ts) b FROM surge_event WHERE stage='ongoing'").fetchone()
        out["window"] = {"surge_first_min": w["a"], "surge_first_max": w["b"]}
    finally:
        con.close()
    return out


def load_surge_events(db_path):
    con = sqlite3.connect("file:%s?mode=ro" % db_path, uri=True)
    con.row_factory = sqlite3.Row
    ev = [dict(r) for r in con.execute(
        "SELECT event_key, market, symbol, first_ts, detected_ts, decision_ts, jump_pct, send_state"
        " FROM surge_event WHERE stage='ongoing' AND first_ts IS NOT NULL ORDER BY first_ts")]
    missed = [dict(r) for r in con.execute(
        "SELECT market, class_code, COUNT(*) n, MIN(start_ts) a, MAX(start_ts) b FROM missed_surge"
        " GROUP BY market, class_code")]
    con.close()
    return ev, missed


# ---------------------------------------------------------------- bars
class Bars:
    """업비트 1분봉(읽기 전용). `cmkt` 는 DB 의 market 키 — 업비트는 `KRW-XXX` 심볼 그대로다."""

    def __init__(self, path=UP_1M):
        self.ok = os.path.exists(path)
        self.con = sqlite3.connect("file:%s?mode=ro" % path, uri=True) if self.ok else None
        self.cache = {}

    def window(self, cmkt, t0, t1):
        key = (cmkt, int(t0), int(t1))
        if key in self.cache:
            return self.cache[key]
        rowsv = []
        if self.con is not None:
            try:
                rowsv = self.con.execute(
                    "SELECT ts_utc, open, high, low, close FROM candles_1m"
                    " WHERE market=? AND ts_utc>=? AND ts_utc<=? ORDER BY ts_utc",
                    (cmkt, _utc_str(t0), _utc_str(t1))).fetchall()
            except Exception:
                rowsv = []
        bars = []
        for ts_s, o, h, l, c in rowsv:
            ts = int(datetime.strptime(ts_s, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
            bars.append((ts, float(o), float(h), float(l), float(c)))
        self.cache[key] = bars
        return bars

    def first_fillable(self, cmkt, decision_ts, horizon_sec=None):
        """판단 시각 이후 처음 '열린' 봉 — 그 봉 시가에 진입 가능(봉은 [ts, ts+60) 구간)."""
        bars = self.window(cmkt, decision_ts, decision_ts + 600)
        for ts, o, h, l, c in bars:
            if ts >= int(decision_ts):
                return {"ts": ts, "px": o, "delay_sec": ts - int(decision_ts)}
        return None

    def reach(self, cmkt, start_ts, ref_px, target_pct, horizon_sec):
        """기준가 대비 +target_pct 첫 도달 시각과 지평 내 최고 상승 시각·최고치."""
        bars = self.window(cmkt, start_ts, start_ts + int(horizon_sec))
        if not bars or not ref_px or target_pct is None:
            return None
        tgt = ref_px * (1 + float(target_pct) / 100.0)
        hit_ts = None
        hi, hi_ts = None, None
        for ts, o, h, l, c in bars:
            if ts < start_ts:
                continue
            if hit_ts is None and h >= tgt:
                hit_ts = ts
            if hi is None or h > hi:
                hi, hi_ts = h, ts
        return {"target_ts": hit_ts, "max_ts": hi_ts, "max_px": hi,
                "max_pct": ((hi / ref_px - 1) * 100.0) if hi else None}


def replay_up(bars, p, r):
    """업비트 1분봉 재생 — 판단 뒤 첫 봉 시가 진입, 손절 우선 → 목표 → 만기 종가.

    봉이 희박하면(수집기가 그 종목을 안 봤거나 결측) 집행 경로를 재생할 수 없으므로
    **손실로 계상하지 않고 제외**한다(`_replay_skip` 에 사유).
    """
    sym = str(p.get("symbol"))
    hz = p.get("horizon_sec") or 3600
    ff = bars.first_fillable(sym, p["decision_ts"], hz)
    if not ff:
        r["_replay_skip"] = "판단 이후 1분봉 없음"
        return
    win = bars.window(sym, ff["ts"], ff["ts"] + hz)
    r["_bars_n"] = len(win)
    if len(win) < MIN_REPLAY_BARS:
        r["_replay_skip"] = "봉 희박(%d봉<최소 %d)" % (len(win), MIN_REPLAY_BARS)
        return
    if ff["delay_sec"] > MAX_FILL_DELAY_SEC:
        r["_replay_skip"] = "체결 지연 %d초>%d초" % (ff["delay_sec"], MAX_FILL_DELAY_SEC)
        return
    r["_replay_ok"] = True
    r["_ff"] = ff
    r["_fill_delay_sec"] = ff["delay_sec"]
    ref = ff["px"]
    tgt_pct, stop_pct = r.get("_target_pct"), r.get("_stop_pct")
    stop_ts = tgt_ts = None
    if stop_pct is not None:
        stop_px = ref * (1 + float(stop_pct) / 100.0)
        for ts, o, h, l, c in win:
            if l <= stop_px:
                stop_ts = ts
                break
    if tgt_pct is not None:
        tgt_px = ref * (1 + float(tgt_pct) / 100.0)
        for ts, o, h, l, c in win:
            if h >= tgt_px:
                tgt_ts = ts
                break
    r["_ff_max_pct"] = (max(b[2] for b in win) / ref - 1) * 100.0
    if stop_ts is not None and (tgt_ts is None or stop_ts <= tgt_ts):
        exit_pct = float(stop_pct)            # 손절 먼저(보수적)
    elif tgt_ts is not None:
        exit_pct = float(tgt_pct)
    else:
        exit_pct = (win[-1][4] / ref - 1) * 100.0
    r["_ff_exit_pct"] = exit_pct
    r["_net_up_1m_first_fillable"] = exit_pct - r["_cost_pct"]


# ---------------------------------------------------------------- metrics
def m_rise_error(pairs):
    """1) 예측 상승률 MAE·RMSE (%p)."""
    xs = [(p, a) for (p, a) in pairs if p is not None and a is not None]
    if not xs:
        return unmeasured("예측(exp_rise_pct)과 같은 rec_id·지평의 실제 MFE 를 함께 가진 표본이 없다")
    err = [p - a for p, a in xs]
    n = len(err)
    return {"state": "measured", "n": n,
            "mae_pct": _f(sum(abs(e) for e in err) / n),
            "rmse_pct": _f((sum(e * e for e in err) / n) ** 0.5),
            "bias_pct": _f(sum(err) / n),
            "median_ae_pct": _f(statistics.median(abs(e) for e in err)),
            "pred_mean_pct": _f(sum(p for p, _ in xs) / n),
            "actual_mean_pct": _f(sum(a for _, a in xs) / n),
            "actual_p90_pct": _f(sorted(a for _, a in xs)[int(0.9 * (n - 1))]),
            "note": "실제값=shadow_handoff.max_pct(같은 지평 MFE). 예상 상승률은 '고점 중앙값' 예측이라 "
                    "개별 실현 최고치와의 오차는 구조적으로 크다(분포 폭)."}


def m_target_hit(rows, y_of):
    """2) 목표 상승률 도달 적중률."""
    ys = [y for r in rows if (y := y_of(r)) is not None]
    if not ys:
        return unmeasured("목표(target_pct)와 도달 여부를 함께 가진 표본이 없다")
    hit = sum(ys)
    d = {"state": "measured", "n": len(ys), "hit_rate": _f(hit / len(ys)),
         "miss_rate": _f(1 - hit / len(ys))}
    tg = [r["_target_pct"] for r in rows if r.get("_target_pct") is not None]
    if tg:
        d["target_pct_median"] = _f(statistics.median(tg), 2)
    hi = [y_of(r) for r in rows if (r.get("_pred_prob") or 0) >= 0.5 and y_of(r) is not None]
    lo = [y_of(r) for r in rows if (r.get("_pred_prob") or 0) < 0.5 and y_of(r) is not None]
    if len(hi) >= MIN_N_SMALL and len(lo) >= MIN_N_SMALL:
        d["by_pred_prob"] = {"p>=0.5": {"n": len(hi), "hit_rate": _f(sum(hi) / len(hi))},
                             "p<0.5": {"n": len(lo), "hit_rate": _f(sum(lo) / len(lo))},
                             "note": "pred_prob 는 '비용차감 승률'이라 목표 도달률과 방향이 다를 수 있다"
                                     "(고승률 버킷 = 변동 작은 소폭 상승)."}
    return d


def _auc(scores, labels):
    """순위 기반 AUC(동점 0.5) — sklearn 없이."""
    pairs = sorted(zip(scores, labels))
    n = len(pairs)
    ranks = [0.0] * n
    i = 0
    while i < n:
        j = i
        while j + 1 < n and pairs[j + 1][0] == pairs[i][0]:
            j += 1
        r = (i + j) / 2.0 + 1
        for k in range(i, j + 1):
            ranks[k] = r
        i = j + 1
    pos = sum(labels)
    neg = n - pos
    if not pos or not neg:
        return None
    s = sum(r for r, (_, y) in zip(ranks, pairs) if y)
    return (s - pos * (pos + 1) / 2.0) / (pos * neg)


def _brier_block(xs):
    n = len(xs)
    brier = sum((p - y) ** 2 for p, y in xs) / n
    base = sum(y for _, y in xs) / n
    brier_base = sum((base - y) ** 2 for _, y in xs) / n
    bins = []
    for k in range(10):
        lo, hi = k / 10.0, (k + 1) / 10.0
        sel = [(p, y) for p, y in xs if (lo <= p < hi) or (k == 9 and p >= hi)]
        if not sel:
            continue
        mp = sum(p for p, _ in sel) / len(sel)
        oy = sum(y for _, y in sel) / len(sel)
        bins.append({"range": "%.1f-%.1f" % (lo, hi), "n": len(sel),
                     "pred_mean": _f(mp), "observed": _f(oy), "gap": _f(oy - mp)})
    ece = sum(abs(b["gap"]) * b["n"] for b in bins) / n
    return {"n": n, "brier": _f(brier), "brier_baseline": _f(brier_base),
            "brier_skill": _f(1 - brier / brier_base if brier_base else None),
            "base_rate": _f(base), "pred_mean": _f(sum(p for p, _ in xs) / n),
            "ece": _f(ece), "mce": _f(max((abs(b["gap"]) for b in bins), default=None)),
            "bins": bins, "auc": _f(_auc([p for p, _ in xs], [y for _, y in xs]))}


def m_calibration(rows):
    """3) 확률 보정 + Brier. 정답 = 원장 pred_prob 정의(비용차감 승률)와 같은 사건."""
    xs = [(r["_pred_prob"], y) for r in rows
          if r.get("_pred_prob") is not None and (y := r.get("_win")) is not None]
    if len(xs) < MIN_N:
        return unmeasured("예측확률과 실제 승패를 함께 가진 표본이 %d건(최소 %d)" % (len(xs), MIN_N),
                          n=len(xs))
    d = {"state": "measured"}
    d.update(_brier_block(xs))
    d["note"] = ("예측확률=발송 본문 pred_prob(조건 버킷 전진 **비용차감 승률**), "
                 "정답=같은 지평 비용차감 순손익>0.")
    return d


def m_calibration_vs_target(rows):
    """3-보조) 같은 예측확률을 '목표 도달 여부'에 대조 — 정의 불일치 참고값(주 지표 아님)."""
    xs = [(r["_pred_prob"], r["_hit"]) for r in rows
          if r.get("_pred_prob") is not None and r.get("_hit") is not None]
    if len(xs) < MIN_N:
        return unmeasured("표본 %d건(최소 %d)" % (len(xs), MIN_N), n=len(xs))
    b = _brier_block(xs)
    return {"state": "measured", "n": b["n"], "brier": b["brier"],
            "base_rate_target_hit": b["base_rate"], "pred_mean": b["pred_mean"], "auc": b["auc"],
            "note": "pred_prob 정의(비용차감 승률)와 목표 도달률은 다른 사건이다 — 두 값을 섞어 "
                    "'보정 오차'로 해석하면 안 된다. 문안 용어('상승 예측 확률') 정합성 점검용."}


def m_capture(preds, events):
    """4) 급등 사전포착률·미포착률 — 급등 시작 −60분 ~ +5분 사이 같은 종목 예측이 있었나."""
    import bisect
    if not events:
        return unmeasured("급등 진행 중 원장(surge_event)에 first_ts 가 있는 사건이 없다")
    ts = sorted([p["decision_ts"] for p in preds if p.get("decision_ts")])
    if not ts:
        return unmeasured("원장 예측에 판단 시각이 없다")
    by_sym = {}
    for p in preds:
        if not p.get("decision_ts"):
            continue
        by_sym.setdefault((p.get("market"), str(p.get("symbol"))), []).append(p["decision_ts"])
    for v in by_sym.values():
        v.sort()
    t_lo, t_hi = ts[0], ts[-1]
    ev = [e for e in events if t_lo <= e["first_ts"] <= t_hi + CAPTURE_POST_SEC]
    if not ev:
        return unmeasured("원장 기간(판단 %s~%s)과 겹치는 급등 사건이 없다" % (iso(t_lo), iso(t_hi)), n=0)
    res = {}
    for e in ev:
        arr = by_sym.get((e["market"], str(e["symbol"])), [])
        lo, hi = e["first_ts"] - CAPTURE_PRE_SEC, e["first_ts"] + CAPTURE_POST_SEC
        j = bisect.bisect_left(arr, lo)
        cap = j < len(arr) and arr[j] <= hi
        # 엄격 분리 — 사전포착(급등 시작 전 예측, lead>0) vs 진행 중 포착(시작 뒤 0~300초).
        strict_ts = None
        k = bisect.bisect_right(arr, e["first_ts"]) - 1
        if k >= 0 and arr[k] >= lo:
            strict_ts = arr[k]
        prog_ts = None
        if j < len(arr) and e["first_ts"] < arr[j] <= e["first_ts"] + CAPTURE_POST_SEC:
            prog_ts = arr[j]
        m = res.setdefault(e["market"], {"n": 0, "cap": 0, "strict": 0, "prog": 0,
                                         "lead_sec": [], "prog_lag_sec": []})
        m["n"] += 1
        if cap:
            m["cap"] += 1
            m["lead_sec"].append(e["first_ts"] - arr[j])
        if strict_ts is not None:
            m["strict"] += 1
            m["lead_sec_strict"] = m.get("lead_sec_strict", [])
            m["lead_sec_strict"].append(e["first_ts"] - strict_ts)
        if prog_ts is not None:
            m["prog"] += 1
            m["prog_lag_sec"].append(prog_ts - e["first_ts"])
    # 감시 종목 한정 포착률 — 원장에 한 번이라도 예측이 있던 종목의 급등만 모아 본 비율.
    watched = set(by_sym)
    ev_w = [e for e in ev if (e["market"], str(e["symbol"])) in watched]
    cap_w = 0
    strict_w = 0
    prog_w = 0
    wl = {}
    for e in ev_w:
        arr = by_sym[(e["market"], str(e["symbol"]))]
        j = bisect.bisect_left(arr, e["first_ts"] - CAPTURE_PRE_SEC)
        hit = j < len(arr) and arr[j] <= e["first_ts"] + CAPTURE_POST_SEC
        k = bisect.bisect_right(arr, e["first_ts"]) - 1
        strict = k >= 0 and arr[k] >= e["first_ts"] - CAPTURE_PRE_SEC
        prog = (j < len(arr) and e["first_ts"] < arr[j] <= e["first_ts"] + CAPTURE_POST_SEC)
        cap_w += 1 if hit else 0
        strict_w += 1 if strict else 0
        prog_w += 1 if prog else 0
        w = wl.setdefault(e["market"], {"n": 0, "captured": 0, "strict": 0, "in_progress": 0,
                                        "lead_sec_strict": []})
        w["n"] += 1
        w["captured"] += 1 if hit else 0
        w["strict"] += 1 if strict else 0
        w["in_progress"] += 1 if prog else 0
        if strict:
            w["lead_sec_strict"].append(e["first_ts"] - arr[k])
    for w in wl.values():
        w["capture_rate"] = _f(w["captured"] / w["n"]) if w["n"] else None
        w["strict_rate"] = _f(w["strict"] / w["n"]) if w["n"] else None
        w["in_progress_rate"] = _f(w["in_progress"] / w["n"]) if w["n"] else None
        w["strict_lead_sec_median"] = (_f(statistics.median(w["lead_sec_strict"]))
                                       if w["lead_sec_strict"] else None)
    strict_lead_w = [x for w in wl.values() for x in w.get("lead_sec_strict", [])]
    for w in wl.values():
        w.pop("lead_sec_strict", None)
    n = sum(v["n"] for v in res.values())
    cap = sum(v["cap"] for v in res.values())
    strict = sum(v["strict"] for v in res.values())
    prog = sum(v["prog"] for v in res.values())
    by = {}
    for mk, v in sorted(res.items()):
        by[mk] = {"n": v["n"], "captured": v["cap"], "capture_rate": _f(v["cap"] / v["n"]),
                  "lead_sec_median": _f(statistics.median(v["lead_sec"])) if v["lead_sec"] else None,
                  "strict": v["strict"], "strict_rate": _f(v["strict"] / v["n"]),
                  "strict_lead_sec_median": (_f(statistics.median(v["lead_sec_strict"]))
                                             if v.get("lead_sec_strict") else None),
                  "in_progress": v["prog"], "in_progress_rate": _f(v["prog"] / v["n"]),
                  "in_progress_lag_sec_median": (_f(statistics.median(v["prog_lag_sec"]))
                                                 if v["prog_lag_sec"] else None)}
    leads = [x for v in res.values() for x in v["lead_sec"]]
    strict_leads = [x for v in res.values() for x in v.get("lead_sec_strict", [])]
    return {"state": "measured", "n_events": n, "captured": cap, "missed": n - cap,
            "capture_rate": _f(cap / n), "miss_rate": _f(1 - cap / n),
            "lead_sec_median": _f(statistics.median(leads)) if leads else None,
            "strict": {"captured": strict, "capture_rate": _f(strict / n),
                       "lead_sec_median": _f(statistics.median(strict_leads)) if strict_leads else None,
                       "definition": "급등 시작 시각 이전(lead>0)에 같은 종목 예측이 원장에 있었던 사건"},
            "in_progress": {"captured": prog, "capture_rate": _f(prog / n),
                            "definition": "급등 시작 뒤 0~%d초 사이에 처음 예측이 들어온 사건" % CAPTURE_POST_SEC},
            "window": {"pre_sec": CAPTURE_PRE_SEC, "post_sec": CAPTURE_POST_SEC},
            "by_market": by,
            "watchlist": {"n_events": len(ev_w), "captured": cap_w,
                          "capture_rate": _f(cap_w / len(ev_w)) if ev_w else None,
                          "strict": strict_w, "strict_rate": _f(strict_w / len(ev_w)) if ev_w else None,
                          "in_progress": prog_w,
                          "in_progress_rate": _f(prog_w / len(ev_w)) if ev_w else None,
                          "strict_lead_sec_median": _f(statistics.median(strict_lead_w))
                          if strict_lead_w else None,
                          "by_market": wl,
                          "note": "원장에 예측이 한 번이라도 있던 종목의 급등만 모아 본 비율 — "
                                  "'우리가 보는 종목에서 놓쳤나'를 보는 값"},
            "note": "포착=급등 시작 60분 전~5분 후 같은 시장·종목 예측이 원장에 존재(그 예측의 실제 "
                    "발송 여부와 무관 — '예측 단계에서 잡았나'만 본다). 분모(전 시장 급등)와 "
                    "분자(전략 후보 예측)의 범위가 달라 낮게 나오는 것이 정상이며, 감시 종목 한정 "
                    "값은 watchlist 에 따로 둔다."}


def m_reach(rows, bars, surge_path):
    """5) 목표 도달시간 · 최대 상승 도달시간(실측) + 예측 eta 오차(원장에 수치가 있을 때만)."""
    eta_pred = [r["eta_min"] for r in rows if r.get("eta_min") is not None]
    tg, mx, errs = [], [], []
    for r in rows:
        sp = surge_path.get(r.get("event_key") or ("rec|" + str(r.get("rec_id"))))
        if sp and sp.get("mfe_ts") and sp.get("base_ts"):
            mx.append((sp["mfe_ts"] - sp["base_ts"]) / 60.0)
        if bars is None or not r.get("_replay_ok") or r.get("_ff") is None:
            continue
        if r.get("_target_pct") is None:
            continue
        rr = bars.reach(str(r.get("symbol")), r["_ff"]["ts"], r["_ff"]["px"], r["_target_pct"],
                        r.get("horizon_sec") or 3600)
        if not rr:
            continue
        if rr["target_ts"]:
            mins = (rr["target_ts"] - r["_ff"]["ts"]) / 60.0
            tg.append(mins)
            if r.get("eta_min") is not None:
                errs.append(r["eta_min"] - mins)
        if rr["max_ts"]:
            mx.append((rr["max_ts"] - r["_ff"]["ts"]) / 60.0)
    d = {"state": "measured" if (len(tg) >= MIN_N_SMALL or len(mx) >= MIN_N_SMALL) else "unmeasured",
         "eta_predicted_n": len(eta_pred),
         "eta_pred_median_min": _f(statistics.median(eta_pred), 1) if eta_pred else None,
         "target_reach": ({"state": "measured", "n": len(tg),
                           "median_min": _f(statistics.median(tg), 1),
                           "mean_min": _f(sum(tg) / len(tg), 1)} if len(tg) >= MIN_N_SMALL
                          else {"state": "unmeasured", "n": len(tg),
                                "note": "1분봉으로 목표 도달 시각을 확인한 표본 %d건(최소 %d)"
                                        % (len(tg), MIN_N_SMALL)}),
         "max_reach": ({"state": "measured", "n": len(mx),
                        "median_min": _f(statistics.median(mx), 1)} if len(mx) >= MIN_N_SMALL
                       else {"state": "unmeasured", "n": len(mx),
                             "note": "지평 내 최고 상승 시각 표본 %d건(최소 %d)" % (len(mx), MIN_N_SMALL)})}
    if eta_pred:
        d["eta_error"] = ({"state": "measured", "n": len(errs),
                           "mae_min": _f(sum(abs(e) for e in errs) / len(errs), 1)} if errs else
                          {"state": "unmeasured", "n": 0,
                           "note": "예측 eta 가 있는 표본의 실제 도달 시각 미확보"})
    else:
        d["eta_error"] = {"state": "unmeasured", "n": 0,
                          "note": "원장에 eta_min 수치가 0건 — 발송 본문 '예상 시간 범위'는 수치가 아니고 "
                                  "(조건 버킷 eta_min 미산출) 예측 도달시간 오차를 잴 수 없다"}
    if d["state"] == "unmeasured":
        d["note"] = "도달시간 표본 부족"
    return d


def m_fillable_net(rows):
    """6) 실제 집행 가능 가격 기준 순수익(비용 차감)."""
    out = {}
    for basis, label in (("up_1m_first_fillable", "업비트 1분봉 첫 체결가(판단 뒤 첫 봉 시가)"),
                         ("ledger_entry_ref", "원장 진입 기준가(shadow_handoff.entry_ref)")):
        vals, delays = [], []
        for r in rows:
            net = r.get("_net_" + basis)
            if net is None:
                continue
            vals.append(net)
            if basis.startswith("up") and r.get("_fill_delay_sec") is not None:
                delays.append(r["_fill_delay_sec"])
        if len(vals) < MIN_N_SMALL:
            out[basis] = {"state": "unmeasured", "n": len(vals),
                          "note": "표본 %d건(최소 %d)" % (len(vals), MIN_N_SMALL), "basis": label}
            continue
        sv = sorted(vals)
        k = int(0.05 * (len(sv) - 1))
        trim = sv[k: len(sv) - k] or sv
        out[basis] = {"state": "measured", "n": len(sv), "basis": label,
                      "mean_pct": _f(sum(sv) / len(sv)), "mean_trim5_pct": _f(sum(trim) / len(trim)),
                      "median_pct": _f(statistics.median(sv)),
                      "p05_pct": _f(sv[k]),
                      "p25_pct": _f(sv[int(0.25 * (len(sv) - 1))]),
                      "p75_pct": _f(sv[int(0.75 * (len(sv) - 1))]),
                      "win_rate": _f(sum(1 for v in sv if v > 0) / len(sv)),
                      "sum_pct": _f(sum(sv), 1),
                      "fill_delay_sec_median": _f(statistics.median(delays), 1) if delays else None}
    d = {"state": "measured" if any(v["state"] == "measured" for v in out.values()) else "unmeasured"}
    d.update(out)
    d["rule"] = ("진입=집행 가능가, 청산=손절 우선(-2%%p) → 목표(+3%%p) → 만기 종가(shadow_handoff 의 "
                 "target/stop), 비용=원장 cost_bp(없으면 시장 기본 %s)" % MARKET_COST_BP)
    reasons = {}
    for r in rows:
        why = r.get("_replay_skip")
        if not why:
            continue
        if why.startswith("봉 희박"):
            key = "봉 희박(<%d봉)" % MIN_REPLAY_BARS
        elif why.startswith("체결 지연"):
            key = "체결 지연(>%d초)" % MAX_FILL_DELAY_SEC
        else:
            key = why
        reasons[key] = reasons.get(key, 0) + 1
    paired = []
    for r in rows:
        a, b = r.get("_net_up_1m_first_fillable"), r.get("_net_ledger_entry_ref")
        if a is None or b is None:
            continue
        paired.append({"diff": a - b, "fill": a, "ref": b,
                       "delay": r.get("_fill_delay_sec"),
                       "px_gap_pct": (((r["_ff"]["px"] / r["_entry_ref"]) - 1) * 100.0
                                      if r.get("_ff") and r.get("_entry_ref") else None)})
    d["excluded"] = {"note": "1분봉이 희박하거나 체결 지연이 %d초를 넘는 표본은 재생 불가로 제외"
                             "(손실로 계상하지 않음)" % MAX_FILL_DELAY_SEC,
                     "replay_ok": sum(1 for r in rows if r.get("_replay_ok")),
                     "skipped": sum(1 for r in rows if r.get("_replay_skip")),
                     "reasons": reasons}
    if len(paired) >= MIN_N_SMALL:
        diffs = sorted(p["diff"] for p in paired)
        by_delay = {}
        for lo, hi, label in ((0, 5, "0-5초"), (5, 30, "5-30초"), (30, 120, "30-120초"),
                              (120, 300, "120-300초")):
            sub = [p["diff"] for p in paired if p["delay"] is not None and lo <= p["delay"] < hi]
            if len(sub) >= MIN_N_SMALL:
                by_delay[label] = {"n": len(sub), "mean_diff_pct": _f(sum(sub) / len(sub),
                                                                      4)}
        d["paired_fillable_vs_entry_ref"] = {
            "state": "measured", "n": len(paired),
            "mean_diff_pct": _f(sum(diffs) / len(diffs), 4),
            "median_diff_pct": _f(statistics.median(diffs), 4),
            "p25_diff_pct": _f(diffs[int(0.25 * (len(diffs) - 1))], 4),
            "p75_diff_pct": _f(diffs[int(0.75 * (len(diffs) - 1))], 4),
            "fill_better_rate": _f(sum(1 for v in diffs if v > 0) / len(diffs)),
            "px_gap_median_pct": _f(statistics.median(
                [p["px_gap_pct"] for p in paired if p["px_gap_pct"] is not None]), 4),
            "by_delay": by_delay,
            "note": "같은 표본(재생 가능 836건)에서 기준가(entry_ref) 순손익과 집행가(first_fillable) "
                    "순손익의 짝차이. diff = 집행가 − 기준가."}
    skipped_rows = [r for r in rows if r.get("_replay_skip")]
    if skipped_rows:
        refs = [r.get("_net_ledger_entry_ref") for r in skipped_rows
                if r.get("_net_ledger_entry_ref") is not None]
        if len(refs) >= MIN_N_SMALL:
            d["excluded"]["ledger_ref_of_skipped"] = {
                "n": len(refs), "mean_pct": _f(sum(refs) / len(refs), 4),
                "median_pct": _f(statistics.median(refs), 4),
                "win_rate": _f(sum(1 for v in refs if v > 0) / len(refs)),
                "note": "재생 제외 표본의 기준가 순손익 — 집행가 성과가 아니라 참고값(대체 금지)"}
    if d["state"] == "unmeasured":
        d["note"] = "비용 차감 순수익을 낼 수 있는 표본이 없다"
    return d


def m_vs_baseline(rows):
    """7) baseline(직전 예측 이동중앙값 · 전략 실측 승률) 대비 개선."""
    d = {}
    hist, model, base = {}, [], []
    for r in rows:
        if r.get("_actual_mfe") is None or r.get("_pred_rise") is None:
            continue
        h = hist.setdefault((r.get("strategy"), r.get("market")), [])
        if len(h) >= MIN_N_SMALL:
            b = statistics.median(h)
            model.append(abs(r["_pred_rise"] - r["_actual_mfe"]))
            base.append(abs(b - r["_actual_mfe"]))
        h.append(r["_pred_rise"])
    if len(model) >= MIN_N:
        mae_m, mae_b = sum(model) / len(model), sum(base) / len(base)
        d["rise_mae"] = {"state": "measured", "n": len(model), "mae_model_pct": _f(mae_m),
                         "mae_baseline_pct": _f(mae_b),
                         "skill": _f(1 - mae_m / mae_b if mae_b else None),
                         "baseline": "같은 전략·시장의 직전 예측(원장) 이동중앙값"}
    else:
        d["rise_mae"] = unmeasured("직전 예측 baseline 표본 %d건(최소 %d)" % (len(model), MIN_N),
                                   n=len(model))
    hist2, score_m, score_b = {}, [], []
    for r in rows:
        if r.get("_pred_prob") is None or r.get("_win") is None:
            continue
        h = hist2.setdefault((r.get("strategy"), r.get("market")), [])
        if len(h) >= MIN_N_SMALL:
            b = sum(h) / len(h)
            score_m.append((r["_pred_prob"] - r["_win"]) ** 2)
            score_b.append((b - r["_win"]) ** 2)
        h.append(r["_win"])
    if len(score_m) >= MIN_N:
        bs_m, bs_b = sum(score_m) / len(score_m), sum(score_b) / len(score_b)
        d["prob_brier"] = {"state": "measured", "n": len(score_m), "brier_model": _f(bs_m),
                           "brier_baseline": _f(bs_b),
                           "skill": _f(1 - bs_m / bs_b if bs_b else None),
                           "baseline": "같은 전략·시장의 직전 실측 비용차감 승률(원장, 인과)"}
    else:
        d["prob_brier"] = unmeasured("직전 승률 baseline 표본 %d건(최소 %d)" % (len(score_m), MIN_N),
                                     n=len(score_m))
    d["state"] = "measured" if any(v["state"] == "measured" for v in d.values()) else "unmeasured"
    if d["state"] == "unmeasured":
        d["note"] = "baseline 대조에 필요한 이동 표본이 부족하다"
    return d


# ---------------------------------------------------------------- build
def _record_kind(r):
    """origin → 기록 종류: 실시간 훅 = live, 그 외(백필) = backfill."""
    return "live" if (r.get("origin") == "live_hook") else "backfill"


def evaluate(ledger_path=FL.LEDGER_PATH, db_path=FL.REC_DB, bars_path=UP_1M, use_bars=True,
             out_path=None, write=True, return_rows=False):
    t0 = time.time()
    preds, ver = load_predictions(ledger_path)
    oc = load_outcomes(db_path)
    events, missed = load_surge_events(db_path)
    bars = Bars(bars_path) if (use_bars and os.path.exists(bars_path)) else None

    rows = []
    for p in preds:
        r = dict(p)
        r["_pred_rise"] = p.get("exp_rise_pct")
        r["_pred_prob"] = p.get("pred_prob")
        r["_target_pct"] = p.get("target_pct")
        h = p.get("horizon_sec")
        sh = oc["shadow"].get((p.get("rec_id"), int(h))) if h else None
        if sh is None and h:
            for key, v in oc["shadow"].items():   # 같은 rec_id 의 채점 행(지평 ±10% 허용)
                if key[0] == p.get("rec_id") and abs(key[1] - int(h)) <= max(60, 0.1 * int(h)):
                    sh = v
                    break
        if sh is None and h:
            o = oc["outcome"].get(p.get("rec_id"))
            if o and o.get("mfe_pct") is not None and abs((o.get("horizon_sec") or 0) - int(h)) <= 600:
                sh = {"max_pct": o["mfe_pct"], "end_pct": o.get("realized_pct"),
                      "hit_target": (1 if (p.get("target_pct") is not None
                                           and o["mfe_pct"] >= p["target_pct"]) else 0),
                      "hit_stop": None, "entry_ref": o.get("entry_px"), "_from": "outcome"}
        if sh:
            r["_actual_mfe"] = sh.get("max_pct")
            r["_hit"] = (int(sh["hit_target"]) if sh.get("hit_target") is not None
                         else (1 if (sh.get("max_pct") is not None and r["_target_pct"] is not None
                                     and sh["max_pct"] >= r["_target_pct"]) else None))
            r["_end_pct"] = sh.get("end_pct")
            r["_hit_stop"] = sh.get("hit_stop")
            r["_entry_ref"] = sh.get("entry_ref")
            # 청산 규칙은 채점 엔진(shadow_handoff)의 목표·손절을 쓴다 — 발송 본문의 downside_pct 는
            # '하락 위험'(VaR 성격)이라 손절가가 아니다. 둘을 섞으면 손익이 왜곡된다.
            r["_stop_pct"] = sh.get("stop_pct") if sh.get("stop_pct") is not None else p.get("stop_pct")
            r["_outcome_src"] = sh.get("_from", "shadow_handoff")
        if not sh:
            # 왜 채점이 없는지 — 같은 rec_id 의 shadow 행(지평 무관) 상태를 본다.
            near = [v for k, v in (oc.get("shadow_all") or {}).items() if k[0] == p.get("rec_id")]
            if near:
                states = sorted({v.get("state") for v in near})
                r["_unscored_reason"] = "shadow_handoff 상태=%s(채점 전)" % "/".join(states)
            else:
                st = (oc["rec_state"].get(p.get("rec_id")) or {}).get("state")
                r["_unscored_reason"] = "shadow_handoff 행 없음(rec_state=%s)" % (st or "-")
        cost_bp = p.get("cost_bp")
        if cost_bp is None:
            cost_bp = MARKET_COST_BP.get(p.get("market") or "", 20.0)
        r["_cost_pct"] = float(cost_bp) / 100.0
        if r.get("_end_pct") is not None:
            # pred_prob 의 원장 정의는 '비용 차감 승률(순손익>0)' 이다(rec_cond_forecast.hit).
            r["_win"] = 1 if (float(r["_end_pct"]) - r["_cost_pct"]) > 0 else 0
        if r.get("_actual_mfe") is not None:
            if r.get("_hit_stop") == 1 and r.get("_stop_pct") is not None:
                exit_pct = float(r["_stop_pct"])
            elif r.get("_hit") == 1 and r["_target_pct"] is not None:
                exit_pct = float(r["_target_pct"])
            else:
                exit_pct = r.get("_end_pct")
            if exit_pct is not None:
                r["_policy_exit_pct"] = float(exit_pct)
                r["_net_ledger_entry_ref"] = float(exit_pct) - r["_cost_pct"]
                # 정책 청산(손절우선→목표→만기) 기준 승패 — `_win`(만기 종가 기준)과 별도로 남긴다.
                r["_win_policy"] = 1 if (float(exit_pct) - r["_cost_pct"]) > 0 else 0
        if bars is not None and p.get("market") == "UP" and p.get("decision_ts"):
            replay_up(bars, p, r)
        rows.append(r)

    scored = [r for r in rows if r.get("_actual_mfe") is not None]
    d = {
        "schema": "forecast_eval/v1",
        "generated_at": iso(time.time()),
        "window": {"first_decision": iso(min((r["decision_ts"] for r in rows if r.get("decision_ts")),
                                             default=None)),
                   "last_decision": iso(max((r["decision_ts"] for r in rows if r.get("decision_ts")),
                                            default=None))},
        "ledger": {"path": ledger_path, "verified": bool(ver.get("ok")), "count": ver.get("count"),
                   "last_seq": ver.get("last_seq"), "last_hash": ver.get("last_hash"),
                   "error_count": ver.get("error_count", 0), "head_mismatch": ver.get("head_mismatch"),
                   "by_origin": {}, "by_record_kind": {},
                   "exp_rise_measured": sum(1 for r in rows if r.get("_pred_rise") is not None),
                   "pred_prob_measured": sum(1 for r in rows if r.get("_pred_prob") is not None),
                   "eta_measured": sum(1 for r in rows if r.get("eta_min") is not None)},
        "coverage": {"predictions": len(rows), "scored": len(scored),
                     "scored_with_pred_rise": sum(1 for r in scored if r.get("_pred_rise") is not None),
                     "scored_with_pred_prob": sum(1 for r in scored if r.get("_pred_prob") is not None),
                     "by_market": {}, "outcome_sources": {}, "scored_by_record_kind": {}},
        "metrics": {},
        "notes": [],
    }
    for r in rows:
        mk = r.get("market") or "-"
        c = d["coverage"]["by_market"].setdefault(mk, {"predictions": 0, "scored": 0})
        c["predictions"] += 1
        org = r.get("origin") or "-"
        d["ledger"]["by_origin"][org] = d["ledger"]["by_origin"].get(org, 0) + 1
        kind = _record_kind(r)
        d["ledger"]["by_record_kind"][kind] = d["ledger"]["by_record_kind"].get(kind, 0) + 1
        if r.get("_actual_mfe") is not None:
            c["scored"] += 1
        elif r.get("_unscored_reason"):
            c.setdefault("unscored_reason", {})
            c["unscored_reason"][r["_unscored_reason"]] = c["unscored_reason"].get(r["_unscored_reason"], 0) + 1
        src = r.get("_outcome_src")
        if src:
            d["coverage"]["outcome_sources"][src] = d["coverage"]["outcome_sources"].get(src, 0) + 1
        if r.get("_actual_mfe") is not None:
            kind = _record_kind(r)
            sb = d["coverage"]["scored_by_record_kind"]
            sb[kind] = sb.get(kind, 0) + 1

    m = d["metrics"]
    m["1_rise_error"] = m_rise_error([(r.get("_pred_rise"), r.get("_actual_mfe")) for r in scored])
    m["2_target_hit"] = m_target_hit(scored, lambda r: r.get("_hit"))
    m["3_calibration_brier"] = m_calibration(scored)
    m["3b_pred_prob_vs_target_hit"] = m_calibration_vs_target(scored)
    m["4_capture"] = m_capture(rows, events)
    m["4_capture"]["supplement_missed_surge"] = {
        "note": "별도 원장(missed_surge) 분류 — 포착률 계산에는 넣지 않는다(정의·기간 다름).",
        "by_market_class": [{"market": x["market"], "class": x["class_code"], "n": x["n"],
                             "from": iso(x["a"]), "to": iso(x["b"])} for x in missed]}
    m["5_reach_time"] = m_reach(scored, bars, oc["surge_path"])
    m["6_fillable_net"] = m_fillable_net(scored)
    m["7_vs_baseline"] = m_vs_baseline(scored)
    # 채점 지연 점검 — 지평이 이미 지났는데 PENDING 인 행(채점기 정지·누락 신호)
    now = int(time.time())
    overdue = {}
    for (rid, hz), row in (oc.get("shadow_all") or {}).items():
        if row.get("state") != "PENDING":
            continue
        j = row.get("judged_at_ts")
        if j and j + int(hz) + 300 < now:
            overdue[row.get("market") or "-"] = overdue.get(row.get("market") or "-", 0) + 1
    d["coverage"]["overdue_pending"] = overdue
    if overdue:
        d["notes"].append("채점 지연 의심 — 지평이 지난 뒤에도 PENDING 인 채점 행: %s "
                          "(해당 예측은 평가 표본에서 빠져 있다)" % json.dumps(overdue, ensure_ascii=False))
    zero = [k for k, v in d["coverage"]["by_market"].items() if v["scored"] == 0]
    for mk in zero:
        d["notes"].append("%s 예측 %d건은 같은 rec_id의 채점(shadow_handoff SCORED)이 없어 평가에서 빠졌다 — "
                          "사유: %s" % (mk, d["coverage"]["by_market"][mk]["predictions"],
                                        json.dumps(d["coverage"]["by_market"][mk].get("unscored_reason", {}),
                                                   ensure_ascii=False)))
    if bars is None:
        d["notes"].append("1분봉 대조 생략(--no-bars) — 업비트 집행가·도달시간은 원장 기준만 있다.")
    if not ver.get("ok"):
        d["notes"].append("원장 사슬 검증 실패 — 지표의 변조 가능성을 배제할 수 없다: %s"
                          % json.dumps(ver.get("errors", [])[:3], ensure_ascii=False))
    d["elapsed_sec"] = round(time.time() - t0, 2)
    if write and out_path:
        os.makedirs(os.path.dirname(out_path), exist_ok=True)
        tmp = out_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, indent=1, default=float)
        os.replace(tmp, out_path)
    return (d, rows) if return_rows else d


def pretty(d):
    L = []
    L.append("예측 성능 평가 — %s (원장 %d행, 사슬 %s)" % (
        d["generated_at"], d["ledger"]["count"], "PASS" if d["ledger"]["verified"] else "FAIL"))
    L.append("  예측 %d · 채점 %d · 예상상승률 있음 %d · 예측확률 있음 %d" % (
        d["coverage"]["predictions"], d["coverage"]["scored"],
        d["coverage"]["scored_with_pred_rise"], d["coverage"]["scored_with_pred_prob"]))
    m = d["metrics"]
    e = m["1_rise_error"]
    L.append("  1) 상승률 오차: " + ("MAE %.3f%%p · RMSE %.3f%%p · 편향 %+.3f%%p (n=%d)" % (
        e["mae_pct"], e["rmse_pct"], e["bias_pct"], e["n"]) if e["state"] == "measured"
        else "미측정 — " + e["note"]))
    t = m["2_target_hit"]
    L.append("  2) 목표 도달 적중률: " + ("%.1f%% (n=%d, 미도달 %.1f%%)" % (
        t["hit_rate"] * 100, t["n"], t["miss_rate"] * 100) if t["state"] == "measured"
        else "미측정 — " + t["note"]))
    c = m["3_calibration_brier"]
    L.append("  3) 보정·Brier: " + ("Brier %.4f(기준 %.4f, skill %+.3f) · ECE %.3f · AUC %s (n=%d)" % (
        c["brier"], c["brier_baseline"], c["brier_skill"], c["ece"], c["auc"], c["n"])
        if c["state"] == "measured" else "미측정 — " + c["note"]))
    k = m["4_capture"]
    st = k.get("strict") or {}
    ip = k.get("in_progress") or {}
    L.append("  4) 급등 사전포착률: " + ("전체 %.1f%% (사건 %d, 포착 %d) · 사전 %.1f%% · 진행중 %.1f%% · 선행 중앙 %s초" % (
        k["capture_rate"] * 100, k["n_events"], k["captured"],
        (st.get("capture_rate") or 0) * 100, (ip.get("capture_rate") or 0) * 100, k["lead_sec_median"])
        if k["state"] == "measured" else "미측정 — " + k["note"]))
    rt = m["5_reach_time"]
    def _mins(blk):
        return ("%s분" % blk["median_min"]) if blk.get("median_min") is not None else "미측정"
    L.append("  5) 도달시간: " + ("목표 %s(n=%d) · 최고 %s(n=%d) · eta 예측 %d건" % (
        _mins(rt["target_reach"]), rt["target_reach"]["n"],
        _mins(rt["max_reach"]), rt["max_reach"]["n"], rt["eta_predicted_n"])
        if rt["state"] == "measured" else "미측정 — " + rt.get("note", "")))
    f = m["6_fillable_net"]
    u = f.get("up_1m_first_fillable") or {}
    if u.get("state") == "measured":
        L.append("  6) 집행가 순수익(업비트 1분봉): 평균 %+.3f%%p · 중앙 %+.3f%%p · 승률 %.1f%% "
                 "(n=%d, 체결지연 중앙 %s초)" % (u["mean_pct"], u["median_pct"], u["win_rate"] * 100,
                                                u["n"], u["fill_delay_sec_median"]))
    else:
        L.append("  6) 집행가 순수익: 미측정 — " + (u.get("note") or f.get("note") or "표본 부족"))
    v = m["7_vs_baseline"]
    L.append("  7) baseline 대비: " + (" · ".join(
        "%s skill %+.3f (n=%d)" % (kk, vv["skill"], vv["n"]) for kk, vv in
        (("상승률 MAE", v["rise_mae"]), ("확률 Brier", v["prob_brier"])) if vv["state"] == "measured")
        if v["state"] == "measured" else "미측정 — " + v["note"]))
    return "\n".join(L)


def to_markdown(d):
    """평가 결과를 사람이 읽는 1장 요약으로 — 값은 계산 결과에서 직접 채운다(수기 금지)."""
    m = d["metrics"]
    L = []
    L.append("# 예측 성능 평가 요약 (자동 생성)")
    L.append("")
    L.append("- 생성: %s · 원장 `%s` %d행 · 사슬 %s" % (
        d["generated_at"], os.path.basename(d["ledger"]["path"]), d["ledger"]["count"],
        "PASS" if d["ledger"]["verified"] else "FAIL"))
    bk = d["ledger"].get("by_record_kind") or {}
    if bk:
        L.append("- 기록 종류: 실시간(live) %d행 · 백필(backfill) %d행 — 실시간 0행이면 훅 기록이 막힌 것이다."
                 % (bk.get("live", 0), bk.get("backfill", 0)))
    L.append("- 판단 구간: %s ~ %s · 예측 %d건 · 채점 %d건" % (
        d["window"]["first_decision"], d["window"]["last_decision"],
        d["coverage"]["predictions"], d["coverage"]["scored"]))
    L.append("- 예측값 보유: 예상 상승률 %d건 · 예측확률 %d건 · 도달시간 %d건" % (
        d["coverage"]["scored_with_pred_rise"], d["coverage"]["scored_with_pred_prob"],
        d["ledger"]["eta_measured"]))
    L.append("")
    L.append("| 지표 | 상태 | 값 | n | 비고 |")
    L.append("|---|---|---|---:|---|")
    e = m["1_rise_error"]
    L.append("| 1. 예측 상승률 MAE/RMSE | %s | %s | %d | %s |" % (
        "측정" if e["state"] == "measured" else "미측정",
        ("MAE %.3f%%p · RMSE %.3f%%p · 편향 %+.3f%%p" % (e["mae_pct"], e["rmse_pct"], e["bias_pct"]))
        if e["state"] == "measured" else e["note"], e.get("n", 0),
        "실제값=같은 지평 MFE" if e["state"] == "measured" else ""))
    t = m["2_target_hit"]
    L.append("| 2. 목표 도달 적중률 | %s | %s | %d | 목표 %s%% |" % (
        "측정" if t["state"] == "measured" else "미측정",
        ("%.1f%% (미도달 %.1f%%)" % (t["hit_rate"] * 100, t["miss_rate"] * 100))
        if t["state"] == "measured" else t["note"], t.get("n", 0), t.get("target_pct_median")))
    c = m["3_calibration_brier"]
    L.append("| 3. 보정·Brier | %s | %s | %d | pred_prob=비용차감 승률 |" % (
        "측정" if c["state"] == "measured" else "미측정",
        ("Brier %.4f (기준 %.4f, skill %s) · ECE %.3f · AUC %s" % (
            c["brier"], c["brier_baseline"],
            "-" if c["brier_skill"] is None else "%+.3f" % c["brier_skill"], c["ece"],
            "-" if c["auc"] is None else c["auc"]))
        if c["state"] == "measured" else c["note"], c.get("n", 0)))
    k = m["4_capture"]
    wl = k.get("watchlist") or {}
    st = k.get("strict") or {}
    ip = k.get("in_progress") or {}
    L.append("| 4. 급등 사전포착률 | %s | %s | %d | 사전 %s / 진행중 %s · 감시종목 사전 %s |" % (
        "측정" if k["state"] == "measured" else "미측정",
        ("%.1f%% (포착 %d)" % (k["capture_rate"] * 100, k["captured"]))
        if k["state"] == "measured" else k["note"], k.get("n_events", 0),
        ("%.1f%% (%d건)" % (st["capture_rate"] * 100, st["captured"])) if st else "-",
        ("%.1f%% (%d건)" % (ip["capture_rate"] * 100, ip["captured"])) if ip else "-",
        ("%.1f%%" % (wl["strict_rate"] * 100)) if wl.get("strict_rate") is not None else "-"))
    rt = m["5_reach_time"]
    L.append("| 5. 도달시간 | %s | %s | %d | eta 예측 %d건 |" % (
        "측정" if rt["state"] == "measured" else "미측정",
        ("목표 %s · 최고 %s" % (
            ("%.0f분" % rt["target_reach"]["median_min"]) if rt["target_reach"].get("median_min") is not None else "미측정",
            ("%.0f분" % rt["max_reach"]["median_min"]) if rt["max_reach"].get("median_min") is not None else "미측정"))
        if rt["state"] == "measured" else rt.get("note", ""), rt["max_reach"].get("n", 0),
        rt["eta_predicted_n"]))
    f = m["6_fillable_net"]
    u = f.get("up_1m_first_fillable") or {}
    L.append("| 6. 집행가 순수익 | %s | %s | %d | 체결지연 중앙 %s초 |" % (
        "측정" if u.get("state") == "measured" else "미측정",
        ("평균 %+.3f%%p · 중앙 %+.3f%%p · 승률 %.1f%%" % (
            u["mean_pct"], u["median_pct"], u["win_rate"] * 100))
        if u.get("state") == "measured" else (u.get("note") or f.get("note", "")), u.get("n", 0),
        u.get("fill_delay_sec_median")))
    v = m["7_vs_baseline"]
    L.append("| 7. baseline 대비 | %s | %s | %d | |" % (
        "측정" if v["state"] == "measured" else "미측정",
        ("상승률 MAE skill %s · 확률 Brier skill %s" % (
            "%+.3f" % v["rise_mae"]["skill"] if v["rise_mae"]["skill"] is not None else "-",
            "%+.3f" % v["prob_brier"]["skill"] if v["prob_brier"]["skill"] is not None else "-"))
        if v["state"] == "measured" else v["note"],
        max(v.get("rise_mae", {}).get("n", 0), v.get("prob_brier", {}).get("n", 0))))
    L.append("")
    L.append("## 정의와 한계")
    L.append("- 정답 출처: `shadow_handoff`(같은 rec_id·지평의 채점 행). 채점이 없으면 그 예측은 평가에서 빠진다.")
    L.append("- 청산 규칙: 손절 우선(-2%) → 목표(+3%) → 만기 종가. 발송 본문의 `downside_pct`(-25.8% 등)는")
    L.append("  '하락 위험'이지 손절가가 아니므로 쓰지 않는다.")
    L.append("- 집행가: 업비트는 **판단 뒤 처음 열린 1분봉 시가**(`first_fillable`), 1분봉이 희박하거나")
    L.append("  체결 지연이 %d초를 넘는 표본은 제외한다(손실로 계상하지 않음). 남은 %d건." % (
        MAX_FILL_DELAY_SEC, u.get("n", 0)))
    ex = f.get("excluded") or {}
    if ex.get("reasons"):
        L.append("- 재생 제외 %d건 사유: %s" % (ex.get("skipped", 0), json.dumps(ex["reasons"],
                                                                           ensure_ascii=False)))
    pf = f.get("paired_fillable_vs_entry_ref") or {}
    if pf.get("state") == "measured":
        L.append("- 같은 표본 짝비교(집행가−기준가): 평균 %+.3f%%p · 중앙 %+.3f%%p (n=%d)" % (
            pf["mean_diff_pct"], pf["median_diff_pct"], pf["n"]))
    L.append("- 사전포착은 **급등 시작 전(lead>0)** 예측만, 진행 중 포착(시작 뒤 0~300초)은 따로 센다.")
    L.append("- `pred_prob`는 본문에서 '상승 예측 확률'로 표기되지만 계산은 **비용차감 승률**이다.")
    L.append("  목표 도달률에 대조한 값은 `metrics.3b_pred_prob_vs_target_hit`(참고)에 분리했다.")
    L.append("- `eta_min`(도달 예상 시간)은 원장에 수치가 없어 **예측 오차를 잴 수 없다**(미측정).")
    L.append("- 원장 사슬 검증: %s. 한계: 파일 전체 재작성은 막지 못하므로 머리 해시를 보고서와 대조해야 한다."
             % ("PASS" if d["ledger"]["verified"] else "FAIL"))
    if d.get("notes"):
        L.append("")
        L.append("## 실행 메모")
        for n in d["notes"]:
            L.append("- " + n)
    return "\n".join(L) + "\n"


def selftest():
    print("forecast_eval.selftest: 지표 함수 단위 확인")
    ok = True

    def chk(name, cond):
        nonlocal ok
        print(("PASS " if cond else "FAIL ") + name)
        ok = ok and bool(cond)

    r1 = m_rise_error([(1.0, 2.0), (2.0, 1.0)])
    chk("MAE/RMSE", r1["mae_pct"] == 1.0 and r1["rmse_pct"] == 1.0)
    chk("표본 없음 → 미측정", m_rise_error([])["state"] == "unmeasured")
    chk("확률 표본 부족 → 미측정",
        m_calibration([{"_pred_prob": 0.9, "_win": 1}, {"_pred_prob": 0.1, "_win": 0}])["state"]
        == "unmeasured")
    chk("AUC", abs(_auc([0.9, 0.1], [1, 0]) - 1.0) < 1e-9)
    chk("손익 표본 부족 → 미측정",
        m_fillable_net([{"_net_up_1m_first_fillable": 0.5}] * 2)["state"] == "unmeasured")
    n2 = m_fillable_net([{"_net_up_1m_first_fillable": -0.2}] * 2
                        + [{"_net_up_1m_first_fillable": 0.4}] * 4)
    chk("손익 평균 계산", n2["up_1m_first_fillable"]["state"] == "measured"
        and abs(n2["up_1m_first_fillable"]["mean_pct"] - 0.2) < 1e-9)
    print("== %s ==" % ("PASS" if ok else "FAIL"))
    return 0 if ok else 1


def main(argv=None):
    ap = argparse.ArgumentParser(description="예측 성능 평가")
    ap.add_argument("--ledger", default=FL.LEDGER_PATH)
    ap.add_argument("--db", default=FL.REC_DB)
    ap.add_argument("--bars", default=UP_1M)
    ap.add_argument("--out", default=OUT_PATH)
    ap.add_argument("--no-bars", action="store_true")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--no-write", action="store_true")
    ap.add_argument("--md", nargs="?", const=os.path.join(WS, "research", "evaluation_summaries",
                                                         "forecast_eval_latest.md"),
                    default=os.path.join(WS, "research", "evaluation_summaries",
                                         "forecast_eval_latest.md"),
                    help="사람용 요약 Markdown 경로(기본 evaluation_summaries/forecast_eval_latest.md)")
    a = ap.parse_args(argv)
    if a.selftest:
        return selftest()
    d = evaluate(a.ledger, a.db, a.bars, use_bars=not a.no_bars, out_path=a.out, write=not a.no_write)
    if md_path := getattr(a, "md", None):
        os.makedirs(os.path.dirname(md_path), exist_ok=True)
        with open(md_path, "w", encoding="utf-8") as f:
            f.write(to_markdown(d))
    if a.json:
        print(json.dumps(d, ensure_ascii=False, indent=1, default=float))
    else:
        print(pretty(d))
        if not a.no_write:
            print("저장: %s" % a.out)
    return 0 if d["ledger"]["verified"] else 2


if __name__ == "__main__":
    sys.exit(main())
