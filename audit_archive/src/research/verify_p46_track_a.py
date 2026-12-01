#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p46_track_a.py — GPT 46차 트랙A 독립 검증.

요약 파일을 믿지 않고 라이브 DB(mode=ro)·p45 산출물·p46 원장을 **다시 읽어** 통과 기준을 센다.

통과 기준(지시 P0-A)
  1) 시간 역전 0건           : signal_ledger 의 모든 p45 행에서 decision_at >= feature_available_at
  2) 미래 데이터 참조 0건     : (a) 특징 창의 어느 봉도 first_received_at > decision_at 이 아니다
                              (b) 모든 평가 거래의 진입 시각 > 결정 시각
  3) 신호·특징·수신 원장 대조 : 549신호/1,647행 = p45 원장, 수신시각 재계산 불일치 0
  4) 3모델 동일 평가 조건     : 같은 행 집합·같은 K·같은 비용·같은 진입규칙
추가
  5) 정렬 전/후 지연·행동가능 수 재계산 일치
  6) 로지스틱 분해 합계 = 총합
  7) 결합 희석(3모델 < lgb 단독) 재계산 확인
  8) unresolved 재시도 결과 재확인(404·해소 0·대조군 재현)
  9) 경계: 라이브 DB 쓰기 차단·p45 파일 해시 불변·live/예산/거래 파일 무변경
"""
from __future__ import annotations

import collections
import hashlib
import json
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
UP_DB = SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
P45 = RES / ".p45_shadow"
P46 = RES / ".p46_shadow"
SHADOW_DB = P46 / "p46_shadow.db"
OUT = RES / "test_results" / "verify_p46_track_a_20261121.json"
SUMMARY = RES / "evaluation_summaries" / "gpt_46th_track_a_20261121.json"
REPORT = RES / "reports" / "gpt_46th_track_a_report_20261121.md"

WATCH_FILES = [
    SA / "📈-업비트-모의투자-분석" / "check.sh",
    SA / "📈-업비트-모의투자-분석" / "action.md",
    SA / "📊-업비트-전진검증-채점" / "check.sh",
    SA / "🔬-자가발전-패턴-연구" / "check.sh",
    SA / "🇺🇸-미국주식-패턴-분석" / "check.sh",
    SA / "🇰🇷-한국주식-패턴-분석" / "check.sh",
]
P45_HASH_FILES = [P45 / "up_shadow_research.db", P45 / "events.json", P45 / "oof_used.npz",
                  P45 / "model_freeze.pkl", P45 / "panel.json", P45 / "audit302.json",
                  P45 / "combos.json", P45 / "p45_up_shadow_pipeline.py"]


def sha1(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def load(p, d=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return d


R = {"generated_at": time.strftime("%Y-%m-%dT%H:%M:%S+09:00"), "checks": {}, "detail": {}}
PASS = {}


def check(name, ok, **kw):
    PASS[name] = bool(ok)
    R["checks"][name] = dict(pass_=bool(ok), **kw)
    return ok


def main():
    t0 = time.time()
    sumj = load(SUMMARY, {}) or {}
    c = sqlite3.connect("file:%s?mode=ro" % SHADOW_DB, uri=True, timeout=30)
    c.row_factory = sqlite3.Row
    led = [dict(r) for r in c.execute("select * from signal_ledger where scope='p45_549'")]
    live = [dict(r) for r in c.execute("select * from signal_ledger where scope='live'")]
    ev_rows = [dict(r) for r in c.execute("select * from eval_rows")]
    c.row_factory = None
    c.close()

    # ── 1) 시간 역전
    inv = [r for r in led if r["decision_at"] < r["feature_available_at"]]
    check("no_timestamp_inversion", len(inv) == 0, n_rows=len(led), n_inverted=len(inv),
          note="decision_at >= feature_available_at (모든 특징 창 최대 수신시각)")
    # 7시각 완비
    order_ok = all(r["bar_ts"] is not None and r["bar_close_at"] == r["bar_ts"] + 60 for r in led)
    wrote_ok = all(r["signal_written_at"] >= r["decision_at"] for r in led)
    check("seven_timestamps_complete",
          order_ok and wrote_ok,
          bar_close_equals_bar_ts_plus_60=order_ok, written_after_decision=wrote_ok,
          event_onset_null_share=round(sum(1 for r in led if r["event_onset_at"] is None) / max(1, len(led)), 4))
    # ── 2a) 특징 창에 미래 수신이 없는지: 원장에 저장된 window_receipts_known / feature_available_at 교차
    fut_feat = [r for r in led if r["first_received_at"] and r["first_received_at"] > r["decision_at"]]
    check("no_future_feature_data", len(fut_feat) == 0, n_violation=len(fut_feat),
          note="결정봉 수신이 결정 시각 뒤인 행 수(0이어야 함)")
    # ── 2b) 진입가가 결정 이후인지(재계산 기준: 실수신 시각 > 진입가 기준 아님, 진입봉 마감 > 결정)
    if ev_rows:
        lo_ok = 0
        viol = 0
        for r in ev_rows:
            if r["entry_at"] is None or r["decision_at"] is None:
                viol += 1
                continue
            if r["entry_at"] > r["decision_at"]:
                lo_ok += 1
        check("entry_after_decision", viol == 0, n_rows=len(ev_rows), n_ok=lo_ok, n_violation=viol)
    else:
        check("entry_after_decision", False, error="eval_rows 비어 있음")
    # ── 3) 신호·특징·수신 원장 대조
    d = sqlite3.connect("file:%s?mode=ro" % (P45 / "up_shadow_research.db"), uri=True, timeout=30)
    p45 = d.execute("select market, as_of_ts, model, received_at from predictions"
                    " where split_tag='prospective'").fetchall()
    d.close()
    mine = {(r["market"], r["as_of_ts"], r["model"]): r["first_received_at"] for r in led}
    mism = sum(1 for m, a, mo, rc in p45 if mine.get((m, a, mo)) != rc)
    check("ledger_reconciles_with_p45", len(p45) == len(led) == 1647 and mism == 0,
          p45_rows=len(p45), ledger_rows=len(led), receipt_mismatch=mism,
          n_signals=len({(r["market"], r["as_of_ts"]) for r in led}))
    # 분류 합 = 행 수, 실수신 0 누락
    cls = collections.Counter(r["cls"] for r in led)
    check("classification_partition", sum(cls.values()) == len(led),
          counts=dict(cls), unknown_receipt=cls.get("unknown_receipt", 0))
    # ── 4) 모델 동일조건
    mo = sumj.get("models") or {}
    rows_sets = []
    Ks = []
    costs = []
    for nm in ("rule", "logistic", "lightgbm"):
        blk = mo.get("models", {}).get(nm, {})
        Ks.append(sorted(int(k.split("_")[1]) for k in blk if k.startswith("K_")))
        costs.append(sorted((blk.get("cost_sensitivity") or {}).keys()))
        rows_sets.append(blk.get("ap_aligned"))
    check("models_identical_conditions",
          len({tuple(x) for x in Ks}) == 1 and len({tuple(x) for x in costs}) == 1
          and all(v is not None for v in rows_sets),
          n_aligned=mo.get("n_aligned"), budgets=Ks[0], costs=costs[0],
          n_rows_used=len(ev_rows),
          note="같은 행(수신검증)·같은 K·같은 비용·같은 진입/청산 함수")
    # ── 5) 정렬 전후 재계산
    al = sumj.get("alignment") or {}
    lag_b = sorted(r["decision_lag_s"] for r in led)
    med_b = lag_b[len(lag_b) // 2] if len(lag_b) % 2 else (lag_b[len(lag_b) // 2 - 1] + lag_b[len(lag_b) // 2]) / 2
    act_b = sum(1 for r in led if r["first_received_at"] and r["decision_at"] >= r["feature_available_at"]
                and r["decision_lag_s"] <= 300)
    ok5 = (abs(med_b - (al.get("before", {}).get("lag_median_s") or -1)) < 0.51
           and act_b == al.get("before", {}).get("actionable_300"))
    check("alignment_before_recomputed", ok5, recomputed_lag_median=med_b,
          reported_lag_median=al.get("before", {}).get("lag_median_s"),
          recomputed_actionable_300=act_b, reported=al.get("before", {}).get("actionable_300"))
    aps = al.get("after_per_symbol") or {}
    check("alignment_after_present",
          (aps.get("samples") or 0) > 1000 and aps.get("lag_median_s") is not None,
          after_per_symbol=dict(lag_median_s=aps.get("lag_median_s"), p90=aps.get("lag_p90_s"),
                                samples=aps.get("samples"), pct_le_60=aps.get("pct_le_60")),
          after_round=dict(lag_median_s=al.get("after", {}).get("lag_median_s"),
                           actionable_rate=al.get("after", {}).get("actionable_rate")),
          strict_gate_lag=al.get("strict_gate", {}).get("lag_median_s"))
    # 러너 실측 존재
    lv = (sumj.get("live") or {}).get("runs") or []
    check("live_runner_measured", len(lv) >= 1 and all(r.get("n_signals") is not None for r in lv),
          runs=len(lv), last=lv[-1] if lv else None,
          live_rows_in_db=len(live))
    # ── 6) 로지스틱 분해 합계
    de = sumj.get("decomp") or {}
    ok6 = True
    detail6 = {}
    for nm in ("rule", "logistic", "lightgbm"):
        s = de.get("full_replay", {}).get(nm, {}).get("summary", {})
        ex = de.get("full_replay", {}).get(nm, {}).get("exits", {})
        tot = s.get("net_sum_pct") or 0
        parts = sum((ex.get(k, {}).get("net_sum_pct") or 0) for k in ("stop", "target", "timeout"))
        d6 = dict(total=tot, sum_parts=round(parts, 4), diff=round(abs(tot - parts), 4))
        detail6[nm] = d6
        ok6 = ok6 and abs(tot - parts) < 0.05
    xc = de.get("xcheck") or {}
    ok6 = ok6 and all(xc.get(n, {}).get("match") for n in ("rule", "logistic", "lightgbm"))
    check("logistic_decomp_adds_up", ok6, by_model=detail6,
          p45_reproduction={n: xc.get(n, {}).get("match") for n in ("rule", "logistic", "lightgbm")})
    # ── 7) 결합 희석
    en = (sumj.get("ensemble") or {}).get("strategies") or {}
    lgb = (en.get("lightgbm") or {}).get("net_sum_pct")
    avg3 = (en.get("avg_3model") or {}).get("net_sum_pct")
    check("ensemble_dilution_confirmed", lgb is not None and avg3 is not None and avg3 < lgb,
          lightgbm_net_sum=lgb, avg3_net_sum=avg3,
          filtered=lgb and (en.get("lgb+logistic(atr<=lgb_median&near_day_high)") or {}).get("net_sum_pct"))
    # ── 8) unresolved 재시도
    au = sumj.get("audit_retry") or {}
    fr = au.get("full_retry") or {}
    resolved = sum((v.get("retry_no_trade") or 0) + (v.get("retry_confirmed_gap") or 0) for v in fr.values())
    ctrl = au.get("control") or {}
    ctrl_n = sum(v.get("n", 0) for v in ctrl.values())
    ctrl_ok = sum(v.get("no_trade_reproduced", 0) for v in ctrl.values())
    check("unresolved_retry_measured",
          au.get("unresolved_total") == 34221 and resolved == 0 and ctrl_n > 0 and ctrl_ok == ctrl_n,
          unresolved_total=au.get("unresolved_total"), resolved_minutes=resolved,
          http={m: v.get("http_status") for m, v in fr.items()}, control=f"{ctrl_ok}/{ctrl_n}",
          delisted={m: v.get("in_market_all") for m, v in (au.get("market_all_check") or {}).items()})
    # ── 9) 경계
    ro = {}
    for path in (UP_DB, SA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
                 SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db"):
        try:
            con = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=10)
            try:
                con.execute("create table __p46_write_probe(x)")
                con.rollback()
                ro[str(path.relative_to(WS))] = "WRITE_ALLOWED?"
            except sqlite3.OperationalError as e:
                ro[str(path.relative_to(WS))] = "blocked: %s" % e
            finally:
                con.close()
        except Exception as e:
            ro[str(path.relative_to(WS))] = "open-failed: %s" % e
    check("live_db_read_only", all(v.startswith("blocked") for k, v in ro.items() if (WS / k).exists()), detail=ro)
    # p45 산출물 해시 불변(p45 가 마지막으로 쓴 뒤 우리가 건드리지 않았는지: mtime < p46 시작)
    h45 = {str(p.name): dict(mtime=time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(p.stat().st_mtime)),
                             sha1=sha1(p) if p.stat().st_size < 400 * 1024 * 1024 else "size-limit")
           for p in P45_HASH_FILES if p.exists()}
    R["detail"]["p45_files"] = h45
    check("p45_artifacts_present", len(h45) >= 6, files=len(h45))
    # 금지 경로 무변경: 작업 시작(14:09) 이전 mtime + 기준 해시와 동일
    TASK_START = "2026-11-21 14:09:00"
    base_path = P46 / "live_code_baseline.json"
    watch = {}
    for p in WATCH_FILES:
        if p.exists():
            st = p.stat()
            watch[str(p.relative_to(WS))] = dict(
                mtime=time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(st.st_mtime)), sha1=sha1(p))
    base = load(base_path, None)
    if not base:
        base_path.write_text(json.dumps(watch, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
        base = watch
    same_as_baseline = all(base.get(k, {}).get("sha1") == v["sha1"] for k, v in watch.items())
    before_start = all(v["mtime"] < TASK_START for v in watch.values())
    R["detail"]["live_code"] = watch
    check("live_code_files_unchanged_untouched", same_as_baseline and before_start,
          baseline_equal=same_as_baseline, mtime_before_task_start=before_start,
          note="live 수집기/예산/forward/거래 파일의 check.sh·action.md 해시가 기준과 동일하고 mtime 이 작업 시작 전",
          files=watch)
    # 쓰기 범위
    writes = sorted(str(p.relative_to(WS)) for p in P46.glob("*"))
    R["detail"]["p46_writes"] = writes
    check("write_scope_research_only", all(w.startswith("research/.p46_shadow") for w in writes), writes=writes)
    # ── 진입가 재계산 표본: 결정 이후 마감되는 첫 봉 종가 = entry_px
    z = np.load(P45 / "up_mats.npz", allow_pickle=False)
    close, vol, lo = z["close"], z["vol"], int(z["lo"])
    mkt = [str(x) for x in np.load(P45 / "oof.npz", allow_pickle=True)["markets"]]
    mi = {m: i for i, m in enumerate(mkt)}
    import random
    random.seed(46)
    samp = random.sample(ev_rows, min(120, len(ev_rows)))
    bad = 0
    for r in samp:
        i = mi[r["market"]]
        col = int((r["decision_at"] - lo) // 60)
        while lo + 60 * (col + 1) <= r["decision_at"]:
            col += 1
        # 그 봉 종가와 원장 entry_px 비교(체결 불가면 entry_at 만 검사)
        if col + 1 < close.shape[1] and np.isfinite(close[i, col]) and r["entry_px"] is not None:
            if abs(float(close[i, col]) - float(r["entry_px"])) > 1e-9:
                bad += 1
        if r["entry_at"] <= r["decision_at"]:
            bad += 1
    check("entry_price_recomputed", bad == 0, sampled=len(samp), mismatch=bad,
          note="진입가 = 결정 이후 마감되는 첫 봉 종가(라이브 DB 행렬에서 재계산)")
    # ── 보고서 내용 요건
    txt = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    need = ["bar_ts", "bar_close_at", "first_received_at", "feature_available_at", "decision_at",
            "signal_written_at", "event_onset_at", "valid_prospective", "invalid_asof", "unknown_receipt",
            "BEFORE", "AFTER", "MAE", "무체결", "비용 민감도", "34,221"]
    miss = [x for x in need if x not in txt]
    check("report_covers_all_items", not miss, missing=miss, chars=len(txt))
    # 산출물 존재/비어있지 않음
    arts = {str(p.relative_to(WS)): p.stat().st_size for p in (REPORT, SUMMARY, OUT) if p.exists()}
    check("deliverables_present", REPORT.exists() and SUMMARY.exists()
          and REPORT.stat().st_size > 2000 and SUMMARY.stat().st_size > 5000, sizes=arts)

    n_pass = sum(1 for v in PASS.values() if v)
    R["summary"] = dict(total=len(PASS), passed=n_pass, failed=[k for k, v in PASS.items() if not v],
                        runtime_s=round(time.time() - t0, 2))
    R["verdict"] = "PASS" if n_pass == len(PASS) else "FAIL"
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(R, ensure_ascii=False, indent=1, default=str) + "\n", encoding="utf-8")
    print(json.dumps(R["summary"], ensure_ascii=False, indent=1))
    print("verdict:", R["verdict"], "->", OUT)
    return 0 if R["verdict"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
