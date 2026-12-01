#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p88_track_c_eval.py — 제88차 트랙C 4항: 동일 실시간 예산 성능 비교.

무엇을 재나 (모두 **실측**, 없는 값은 미측정)
  · Precision@K  : 실시간 추천 K건 중 예측 기간 안에 +3%/+5%에 닿은 비율(사후 채점 기준)
  · Recall@K     : 같은 창의 +5% 급등 사건 중 추천이 1시간 안에 걸린 사건의 비율(missed_surge 귀속)
  · 선행시간      : 적중 건의 추천 시각 → 처음 목표(+3%)를 넘은 1분봉까지의 분(중앙·평균)
  · 상승폭 오차    : 판단 시점 '예상 상승률'(전략 평균) − 실현 최대 상승률 (부호·절대)
  · 체결 가능성    : 이중 시각 평가에서 판단 시각 체결가능 비율 / 발송 시각 체결가능 비율

동일 예산 기준선
  · 전략의 K = 실제로 낸 실시간 추천 수. 기준선은 **같은 K만큼 무작위로 골랐을 때**의 기대 정밀도다.
    시장·창의 (종목, 60분 구간) +5% 발생률을 1분봉에서 직접 세어 p 로 두고, K회 베르누이 기대·95% 구간을 낸다.
    (전략이 종목 선택에서 우위가 있는지 보는 최소 기준선. 모델 순위 기준선은 모델이 생기면 같은 코드로 비교한다.)

실패 원인 → 다음 실험
  · 각 실패는 `rec_lifecycle.RELEARN_ACTIONS`(수집 지연·발송 지연·가격 이탈·진입 후 반전·청산·종목 선택)의
    next_test 로 연결한다. 자동 적용하지 않는다(연구 후보).

사용
  python3 research/p88_track_c_eval.py --db <rec_live.db 사본> --out <json>
"""
from __future__ import annotations

import argparse
import json
import math
import random
import sqlite3
import sys
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("<WORKSPACE>")
sys.path.insert(0, str(ROOT / "research"))
import rec_lifecycle as L  # noqa: E402

KST = timezone(timedelta(hours=9))
DEFAULT_DB = ROOT / "scheduled-actions" / "🚀-실시간-추천-발송-연결" / "state" / "rec_live.db"
TARGETS = (2.0, 3.0, 5.0)


def iso(ts):
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S")


def _iso_to_ep(v):
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return int(v)
    try:
        return int(float(v))
    except Exception:
        pass
    try:
        return int(datetime.fromisoformat(str(v)).timestamp())
    except Exception:
        return None


def _wilson(k, n, z=1.96):
    if not n:
        return None
    p = k / n
    d = 1 + z * z / n
    c = p + z * z / (2 * n)
    r = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return [round((c - r) / d, 4), round((c + r) / d, 4)]


def trade_universe_base_rate(market, lo_ep, hi_ep, *, threshold=5.0, window_min=60, bars=None):
    """(종목, 60분 구간) 중 +5% 이상 상승이 있었던 비율 — 무작위 선택의 기대 정밀도."""
    bars = bars or L.Bars()
    con = bars.con(market)
    if con is None:
        return dict(ok=False, reason=bars.unavailable.get(market) or "bars_unavailable")
    key = L.KEY_COL[market]
    ts_int = L.TS_INT.get(market)
    lo, hi = (int(lo_ep), int(hi_ep)) if ts_int else (L.utc_iso(lo_ep), L.utc_iso(hi_ep))
    rows = con.execute(
        "SELECT %s, ts_utc, high, low, close FROM candles_1m WHERE ts_utc>=? AND ts_utc<=? "
        "ORDER BY %s, ts_utc" % (key, key), (lo, hi)).fetchall()
    if not rows:
        return dict(ok=False, reason="no_bars_in_window", rows=0)
    n_buckets = 0
    n_hits = 0
    cur_sym = None
    seq = []
    def _flush(seq):
        nonlocal n_buckets, n_hits
        if len(seq) < window_min + 1:
            return
        closes = [r[3] for r in seq]
        highs = [r[1] for r in seq]
        dq = deque()
        for i, h in enumerate(highs):
            while dq and highs[dq[-1]] <= h:
                dq.pop()
            dq.append(i)
            while dq[0] <= i - window_min:
                dq.popleft()
            if i >= window_min:
                base = closes[i - window_min]
                if base:
                    rise = (highs[dq[0]] / base - 1.0) * 100.0
                    n_buckets += 1
                    if rise >= threshold:
                        n_hits += 1
    for sym, ts, high, low, close in rows:
        if sym != cur_sym:
            _flush(seq)
            seq = []
            cur_sym = sym
        seq.append((ts, high, low, close))
    _flush(seq)
    return dict(ok=True, rows=len(rows), buckets=n_buckets, hits=n_hits,
                base_rate=round(n_hits / n_buckets, 6) if n_buckets else None,
                threshold_pct=threshold, window_min=window_min,
                note="(종목, 60분 구간) 단위 발생률 — 무작위 K 선택의 기대 정밀도(동일 예산 기준선)")


def first_cross_minutes(bars, market, symbol, start_ep, end_ep, entry, target_pct):
    rows = bars.rows(market, symbol, int(start_ep), int(end_ep))
    if not entry or entry <= 0:
        return None
    for ts, o, h, l, c in rows:
        if (h / entry - 1.0) * 100.0 >= target_pct:
            return round((int(ts) - int(start_ep)) / 60.0, 1)
    return None


def evaluate_market(con, market, *, bars=None, boot=400, seed=88):
    bars = bars or L.Bars()
    recs = [dict(r) for r in con.execute(
        "SELECT rec_id, symbol, strategy, signal_ts, recommend_ts, tier FROM recommendation "
        "WHERE market=? AND data_provenance='prospective_shadow' ORDER BY recommend_ts", (market,))]
    out = dict(market=market, k_actual=len(recs),
               window=dict(start=iso(recs[0]["recommend_ts"]) if recs else None,
                           end=iso(recs[-1]["recommend_ts"]) if recs else None))
    if recs:
        out["window"]["start_ts"] = recs[0]["recommend_ts"]
        out["window"]["end_ts"] = recs[-1]["recommend_ts"]
    # ── 사후 성과(추천별): shadow_handoff 우선, 없으면 dual_time_eval
    perf = {}
    for r in con.execute(
            "SELECT h.rec_id, h.max_pct, h.min_pct, h.end_pct, h.n_bars, h.state, h.target_pct "
            "FROM shadow_handoff h JOIN recommendation r ON r.rec_id=h.rec_id WHERE r.market=?", (market,)):
        perf[r["rec_id"]] = dict(max_pct=r["max_pct"], min_pct=r["min_pct"], end_pct=r["end_pct"],
                                 n_bars=r["n_bars"], hstate=r["state"], target_pct=r["target_pct"])
    dual = {}
    for r in con.execute(
            "SELECT d.rec_id, d.judged_fillable, d.sent_fillable, d.actual_max_pct, d.latency_sec,"
            " d.unfilled, d.expired FROM dual_time_eval d JOIN recommendation r ON r.rec_id=d.rec_id"
            " WHERE r.market=?", (market,)):
        dual[r["rec_id"]] = dict(judged_fillable=r["judged_fillable"], sent_fillable=r["sent_fillable"],
                                 actual_max_pct=r["actual_max_pct"], latency_sec=r["latency_sec"],
                                 unfilled=r["unfilled"], expired=r["expired"])
    for rec in recs:
        p = perf.get(rec["rec_id"]) or {}
        d = dual.get(rec["rec_id"]) or {}
        rec["max_pct"] = p.get("max_pct") if p.get("max_pct") is not None else d.get("actual_max_pct")
        rec["n_bars"] = p.get("n_bars")
        rec["fillable_judged"] = d.get("judged_fillable")
        rec["fillable_sent"] = d.get("sent_fillable")
        rec["latency_sec"] = d.get("latency_sec")
    evaluated = [r for r in recs if r["max_pct"] is not None]
    out["scored"] = dict(n=len(evaluated), of=len(recs),
                         reason=(None if evaluated else "사후 채점 표본 없음(지평 미도래·자료 공백)"))
    # ── Precision@K
    prec = {}
    for t in TARGETS:
        hits = sum(1 for r in evaluated if float(r["max_pct"]) >= t)
        prec["gt_%g" % t] = dict(hits=hits, k=len(evaluated),
                                 precision=round(hits / len(evaluated), 4) if evaluated else None,
                                 ci95=_wilson(hits, len(evaluated)))
    out["precision_at_k"] = prec
    # ── 예상 상승폭 오차(판단 시점 예측은 전략 평균; 개별 예측 아님)
    errs = []
    for r in evaluated:
        row = con.execute("SELECT exp_return_pct FROM rec_state WHERE rec_id=?", (r["rec_id"],)).fetchone()
        pred = row[0] if row else None
        r["pred_exp_pct"] = pred
        if pred is not None:
            errs.append((float(pred), float(r["max_pct"])))
    if errs:
        signed = [p - a for p, a in errs]
        out["rise_error"] = dict(n=len(errs),
                                 mean_signed=round(sum(signed) / len(signed), 4),
                                 mae=round(sum(abs(x) for x in signed) / len(signed), 4),
                                 note=("'예상 상승률'은 전략 평균(rec_state.exp_return_pct)이라 "
                                       "개별 신호 예측이 아니다 — 오차가 큰 이유이기도 하다."))
    else:
        out["rise_error"] = dict(n=0, note="판단 시점 예상 상승폭 산출물 없음(미측정)")
    # ── 선행시간(+3% 첫 도달)
    leads = []
    for r in evaluated:
        if float(r["max_pct"]) < 3.0:
            continue
        j0 = _iso_to_ep(r["recommend_ts"])
        ent = con.execute("SELECT entry_ref FROM shadow_handoff WHERE rec_id=?", (r["rec_id"],)).fetchone()
        entry = ent[0] if ent and ent[0] else None
        m = first_cross_minutes(bars, market, r["symbol"], j0, j0 + 3600, entry, 3.0)
        if m is not None:
            leads.append(m)
    leads.sort()
    out["lead_time"] = dict(n=len(leads),
                            median_min=(round(leads[len(leads) // 2], 1) if leads else None),
                            mean_min=(round(sum(leads) / len(leads), 1) if leads else None),
                            note="추천 시각 → 처음 +3%를 넘은 1분봉까지(추천 진입 기준가 대비)")
    # ── 체결 가능성
    f = [r for r in recs if r["fillable_judged"] is not None]
    if f:
        out["fillability"] = dict(n=len(f),
                                  judged_fillable_rate=round(sum(1 for r in f if r["fillable_judged"]) / len(f), 4),
                                  sent_fillable_rate=(round(sum(1 for r in f if r["fillable_sent"]) / len(f), 4)
                                                      if any(r["fillable_sent"] is not None for r in f) else None),
                                  note="판단 시각 체결가능/발송 시각 체결가능(발송 0이면 후자는 0)")
    else:
        out["fillability"] = dict(n=0, note="이중 시각 평가 없음(미측정)")
    # ── Recall@K (급등 사건 귀속) + 같은 예산 무작위 기준선
    if recs:
        lo, hi = recs[0]["recommend_ts"], recs[-1]["recommend_ts"]
        ev = con.execute(
            "SELECT COUNT(*), SUM(CASE WHEN json_extract(detail_json,'$.n_recs_1h')>0 THEN 1 ELSE 0 END),"
            " SUM(CASE WHEN class_code='수집 지연' THEN 1 ELSE 0 END),"
            " SUM(CASE WHEN class_code='종목 선택' THEN 1 ELSE 0 END),"
            " SUM(CASE WHEN class_code='발송 지연' THEN 1 ELSE 0 END),"
            " SUM(CASE WHEN captured=1 THEN 1 ELSE 0 END)"
            " FROM missed_surge WHERE market=? AND start_ts>=? AND start_ts<=?", (market, lo, hi)).fetchone()
        n_ev = int(ev[0] or 0)
        n_rec = int(ev[1] or 0)
        n_sent = int(ev[5] or 0)
        out["recall_at_k"] = dict(
            events=n_ev, with_recommendation=n_rec, dispatched_captured=n_sent,
            recall_recommendation=round(n_rec / n_ev, 4) if n_ev else None,
            recall_dispatch=round(n_sent / n_ev, 4) if n_ev else None,
            ci95_recommendation=_wilson(n_rec, n_ev),
            classes=dict(수집지연=int(ev[2] or 0), 종목선택=int(ev[3] or 0), 발송지연=int(ev[4] or 0)),
            note=("분모는 같은 창·시장의 +5% 급등 사건(missed_surge). recall_recommendation 은 급등 1시간 전 "
                  "추천이 **발생**한 비율(전략의 종목 선택+신호 능력), recall_dispatch 는 그 추천이 실제로 "
                  "**나간** 비율(지금은 발송 잠금으로 0 — 전략 성과가 아니다). 미포착 사유는 class_code."))
        base = trade_universe_base_rate(market, lo, hi, threshold=5.0, bars=bars)
        out["baseline_random"] = base
        if base.get("ok") and base.get("base_rate") is not None and recs:
            p = base["base_rate"]
            K = len(recs)
            rnd = random.Random(seed)
            sims = []
            for _ in range(boot):
                sims.append(sum(1 for _ in range(K) if rnd.random() < p) / K)
            sims.sort()
            out["baseline_random"].update(
                k=K, expected_precision=round(p, 6),
                sim_ci95=[round(sims[int(0.025 * boot)], 6), round(sims[int(0.975 * boot) - 1], 6)],
                actual_precision_gt5=prec["gt_5"]["precision"],
                verdict=("전략 > 무작위(95% 구간 밖)" if (prec["gt_5"]["precision"] or 0) > sims[int(0.975 * boot) - 1]
                         else ("전략 < 무작위(95% 구간 밖)" if (prec["gt_5"]["precision"] or 0) < sims[int(0.025 * boot)]
                               else "무작위와 구분 안 됨(95% 구간 안)")))
    else:
        out["recall_at_k"] = dict(events=None, with_recommendation=None, dispatched_captured=None,
                                  recall_recommendation=None, recall_dispatch=None,
                                  reason="실시간 추천 0건 — 분모/분자 모두 미측정")
        out["baseline_random"] = dict(ok=False, reason="실시간 추천 0건 — 동일 예산 없음")
    # ── 과거 재생(참고): 실시간 성과와 합치지 않는다
    bf = con.execute(
        "SELECT COUNT(*) FROM recommendation WHERE market=? AND data_provenance<>'prospective_shadow'",
        (market,)).fetchone()[0]
    out["backfill_reference"] = dict(n=int(bf), note="과거 재생 — 실시간 성과 집계에서 제외(참고 전용)")
    return out


def failure_to_next(res):
    """실패 원인 → 다음 실험(rec_lifecycle.RELEARN_ACTIONS 재사용, 연구 후보일 뿐 자동 적용 아님)."""
    out = []
    for mk, m in res.get("markets", {}).items():
        rc = m.get("recall_at_k") or {}
        classes = rc.get("classes") or {}
        for cls, n in sorted(classes.items(), key=lambda kv: -kv[1]):
            if not n:
                continue
            key = {"수집지연": "수집 지연", "종목선택": "종목 선택", "발송지연": "발송 지연"}.get(cls, cls)
            act = L.RELEARN_ACTIONS.get(key) or {}
            out.append(dict(market=mk, cause=key, events=n, action=act.get("action"),
                            next_test=act.get("next_test")))
        if not (m.get("precision_at_k") or {}).get("gt_3", {}).get("k"):
            out.append(dict(market=mk, cause="사후 채점 표본 없음", events=None,
                            action="채점 경로 점검(지평 도래·1분봉 결측)",
                            next_test="같은 창에서 채점 대기(PENDING) 수와 봉 결측률을 먼저 닫는다"))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=str(DEFAULT_DB))
    ap.add_argument("--out", default=str(ROOT / "research" / ".p88_track_c" / "artifacts" / "eval.json"))
    ap.add_argument("--markets", default="UP,KR,US")
    a = ap.parse_args()
    con = sqlite3.connect("file:%s?mode=ro" % a.db, uri=True, timeout=20)
    con.row_factory = sqlite3.Row
    bars = L.Bars()
    res = dict(at=iso(time.time()), db=a.db, source="rec_live.db(읽기 전용)",
               definition=dict(
                   precision="실시간 추천 K건 중 예측 기간 안 +2/+3/+5% 도달 비율(1분봉 고저 사후 채점)",
                   recall="같은 창 +5% 급등 사건 중 급등 1시간 전 추천이 **발생**한 비율(missed_surge)",
                   budget="K = 실제 실시간 추천 수(시장별). 기준선은 같은 K 무작위 선택의 기대 정밀도",
                   lead="추천 시각 → +3% 첫 도달(분)", rise_error="예상 상승률(전략 평균) − 실현 최대",
                   fillability="이중 시각 평가: 판단 시각/발송 시각 체결가능 비율"),
               markets={})
    for mk in [x for x in a.markets.split(",") if x]:
        try:
            res["markets"][mk] = evaluate_market(con, mk, bars=bars)
        except Exception as exc:
            res["markets"][mk] = dict(error="%s:%s" % (type(exc).__name__, exc))
    con.close()
    res["failure_to_next"] = failure_to_next(res)
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: res[k] for k in ("at", "failure_to_next")}, ensure_ascii=False, indent=1)[:2000])
    for mk, m in res["markets"].items():
        if "error" in m:
            print(mk, "ERROR", m["error"])
            continue
        print(mk, "K=%s" % m["k_actual"],
              "P@5=%s" % (m["precision_at_k"]["gt_5"]["precision"]),
              "R(rec)=%s" % (m.get("recall_at_k") or {}).get("recall_recommendation"),
              "R(sent)=%s" % (m.get("recall_at_k") or {}).get("recall_dispatch"),
              "base=%s" % (m.get("baseline_random") or {}).get("base_rate"),
              "verdict=%s" % (m.get("baseline_random") or {}).get("verdict"))
    print("saved:", out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
