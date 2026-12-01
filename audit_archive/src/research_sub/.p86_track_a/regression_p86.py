#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""86차 P0-1 회귀 검증 — 04시 확정 성과의 **분모·원본 일치** 3케이스.

케이스
  (a) 2026-11-25 390건: GEN3 381(-15.046) + ZVOL 9(-1.385) → 합 -16.431 · 평균 -0.042131
      원장이 CLOSED_KEEP=600 으로 잘려 지금은 338건만 남아 **라이브 재현이 불가능**하다.
      그래서 11-25 04:00 산출물(`daily_review_20261125.json`)의 `trades_window +
      liquidation_timeline`(그 시점 스냅숏)을 장부 JSON 모양으로 되살려 같은 함수에 넣는다.
  (b) 2026-11-26 161건: GEN3 151(-54.434) + ZVOL 10(+25.048) → 합 -29.386 · 평균 -0.182522
      정정본 `daily_review_20261126.json` 스냅숏으로 재현하고, **라이브 생성기 실행 결과**와도 대조한다.
  (c) 청산 0건: 확정 0건이면 손익·평균은 `null`(해당없음)이고 0으로 위장하지 않는다.
      감사 블록도 `ok=None`(해당없음)으로 내고 불일치로 만들지 않는다.

사용: python3 research/.p86_track_a/regression_p86.py
"""
from __future__ import annotations

import importlib.util
import json
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path(__file__).resolve().parents[2]
R = WS / "research"
KST = timezone(timedelta(hours=9))
WORK = R / ".p86_track_a"
WORK.mkdir(parents=True, exist_ok=True)


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def ledger_from_report(rep: dict, track: str) -> dict:
    """과거 04시 보고(스냅숏) → track_block 이 읽는 장부 모양."""
    blk = next((t for t in rep["markets"]["UP"]["tracks"] if t["track"] == track), None)
    if not blk:
        return {"closed": [], "stats": {"records_kept": 0}}
    tl = {t.get("id"): t for t in blk.get("liquidation_timeline") or []}
    closed = []
    for r in blk.get("trades_window") or []:
        t = tl.get(r.get("id")) or {}
        # 확정 인지 시각은 **초 단위**까지 살린다. confirm_kst 는 분 단위로 잘려 있어
        # 04:00:21 확정이 04:00:00 과 같아지면 '4시 이후 확정'이 '4시 확정'으로 새어 들어온다.
        settled = t.get("confirm_kst")
        if settled and t.get("confirm_lag_sec") is not None:
            settled = float(r["exit_ep"]) + float(t["confirm_lag_sec"])
        closed.append({
            "id": r.get("id"), "symbol": r.get("symbol"), "pnl_pct": r.get("pnl"),
            "entry_ts": r.get("entry_ep"), "exit_ts": r.get("exit_ep"),
            "settled_at": settled, "exit_reason": r.get("reason"),
        })
    return {"closed": closed, "stats": {"records_kept": len(closed)}, "last_run_at": None}


def build_markets(mod, report: dict, tmpdir: Path, lo, hi):
    tracks = []
    for track in ("UPBIT_GEN3", "UP_ZVOL_GATE", "UPBIT_GEN2"):
        p = tmpdir / ("%s_%s.json" % (tmpdir.name, track))
        p.write_text(json.dumps(ledger_from_report(report, track), ensure_ascii=False), encoding="utf-8")
        tracks.append(mod.track_block(track, p, lo, hi))
    return {"UP": {"tracks": tracks, "pnl": mod.market_pnl(tracks), "portfolio": {"event_in_window": 0,
                                                                                  "confirmed_by_cutoff": 0,
                                                                                  "confirm_unknown": 0}}}


def case_a(mod, report):
    td = WORK / "case_a"
    td.mkdir(parents=True, exist_ok=True)
    lo, hi = mod.ep("2026-11-24 04:00"), mod.ep("2026-11-25 04:00")
    mk = build_markets(mod, report, td, lo, hi)
    h = mod.up_headline(mk, {"rec_ids_linked_in_window": [], "rec_ids_all": []}, lo, hi)
    got = {"n": h["up_confirmed_n"], "sum": h["up_confirmed_sum_pnl"], "mean": h["up_confirmed_mean_pnl"],
           "gen3_n": h["up_confirmed_gen3_n"], "gen3_sum": h["up_confirmed_gen3_sum_pnl"],
           "zvol_n": h["up_confirmed_zvol_n"], "zvol_sum": h["up_confirmed_zvol_sum_pnl"],
           "event": h["up_event_in_window"], "after": h["up_confirmed_after_cutoff"]}
    exp = {"n": 390, "sum": -16.431, "mean": -0.042131, "gen3_n": 381, "gen3_sum": -15.046,
           "zvol_n": 9, "zvol_sum": -1.385, "event": 432, "after": 42}
    checks = {
        "n": got["n"] == exp["n"],
        "sum": abs((got["sum"] or 0) - exp["sum"]) < 1e-6,
        "mean": abs((got["mean"] or 0) - exp["mean"]) < 1e-6,
        "gen3": (got["gen3_n"], round(got["gen3_sum"] or 0, 3)) == (exp["gen3_n"], exp["gen3_sum"]),
        "zvol": (got["zvol_n"], round(got["zvol_sum"] or 0, 3)) == (exp["zvol_n"], exp["zvol_sum"]),
        "event": got["event"] == exp["event"],
        "after": got["after"] == exp["after"],
    }
    return {"case": "(a) 2026-11-25 390건", "got": got, "expected": exp,
            "checks": checks, "ok": all(checks.values())}


def case_b(mod, report):
    td = WORK / "case_b"
    td.mkdir(parents=True, exist_ok=True)
    lo, hi = mod.ep("2026-11-25 04:00"), mod.ep("2026-11-26 04:00")
    mk = build_markets(mod, report, td, lo, hi)
    h = mod.up_headline(mk, {"rec_ids_linked_in_window": [], "rec_ids_all": []}, lo, hi)
    live = json.loads((WORK / "live_11-26.json").read_text(encoding="utf-8"))["headline"]
    got = {"n": h["up_confirmed_n"], "sum": h["up_confirmed_sum_pnl"], "mean": h["up_confirmed_mean_pnl"],
           "gen3_n": h["up_confirmed_gen3_n"], "gen3_sum": h["up_confirmed_gen3_sum_pnl"],
           "zvol_n": h["up_confirmed_zvol_n"], "zvol_sum": h["up_confirmed_zvol_sum_pnl"],
           "event": h["up_event_in_window"], "after": h["up_confirmed_after_cutoff"],
           "slot3": h["up_confirmed_slot3_return"], "mdd": h["up_confirmed_slot3_mdd"]}
    exp = {"n": 161, "sum": -29.386, "mean": -0.182522, "gen3_n": 151, "gen3_sum": -54.434,
           "zvol_n": 10, "zvol_sum": 25.048, "event": 183, "after": 22,
           "slot3": -0.8747, "mdd": 1.925}
    checks = {
        "n": got["n"] == exp["n"],
        "sum": abs((got["sum"] or 0) - exp["sum"]) < 1e-6,
        "mean": abs((got["mean"] or 0) - exp["mean"]) < 1e-6,
        "gen3": (got["gen3_n"], round(got["gen3_sum"] or 0, 3)) == (exp["gen3_n"], exp["gen3_sum"]),
        "zvol": (got["zvol_n"], round(got["zvol_sum"] or 0, 3)) == (exp["zvol_n"], exp["zvol_sum"]),
        "event": got["event"] == exp["event"],
        "after": got["after"] == exp["after"],
        "slot3": abs((got["slot3"] or 0) - exp["slot3"]) < 1e-6,
        "mdd": abs((got["mdd"] or 0) - exp["mdd"]) < 1e-6,
        # 라이브 생성기 실행(원장 직접)과 같은 확정 집합인지 — 창 밖 이벤트 수는 지연 확정으로 달라질 수 있다
        "live_confirmed_n": live["up_confirmed_n"] == exp["n"],
        "live_mean": abs((live["up_confirmed_mean_pnl"] or 0) - exp["mean"]) < 1e-6,
        "live_gen3_mean_kept_separate": abs((live["up_confirmed_gen3_mean_pnl"] or 0) - (-0.3605)) < 1e-3,
    }
    return {"case": "(b) 2026-11-26 161건", "got": got, "expected": exp,
            "live_headline": {k: live.get(k) for k in ("up_confirmed_n", "up_confirmed_sum_pnl",
                                                      "up_confirmed_mean_pnl",
                                                      "up_confirmed_gen3_mean_pnl")},
            "checks": checks, "ok": all(checks.values())}


def case_c(mod):
    empty = {"markets": {"UP": {"tracks": []}}, "delivery": {}}
    if True:
        td = WORK / "case_c"
        td.mkdir(parents=True, exist_ok=True)
        mk = {"UP": {"tracks": [mod.track_block("UPBIT_GEN3", td / "none.json", LO, HI)],
                     "pnl": None}}
        mk["UP"]["pnl"] = mod.market_pnl(mk["UP"]["tracks"])
        mk["UP"]["portfolio"] = {"event_in_window": 0, "confirmed_by_cutoff": 0, "confirm_unknown": 0}
        h = mod.up_headline(mk, {"rec_ids_linked_in_window": [], "rec_ids_all": []}, LO, HI)
        # 같은 0건 상태를 감사 블록에도 넣어 본다(임시 EVAL_DIR).
        audit_mod = load("gha", R / "github_audit_summary.py")
        ev = td / "eval"
        ev.mkdir(parents=True, exist_ok=True)
        (ev / "daily_review_20261124.json").write_text(json.dumps({
            "meta": {"cutoff_kst": "2026-11-24 04:00", "telegram": "발송 완료", "window": {}},
            "headline": {"up_confirmed_n": 0, "up_confirmed_in_window": 0,
                         "up_confirmed_sum_pnl": None, "up_confirmed_mean_pnl": None,
                         "kr_confirmed_in_window": 0, "us_confirmed_in_window": 0,
                         "up_event_n_at_cutoff": 0},
            "markets": {"UP": {"tracks": [], "pnl": {}, "portfolio": {}}},
            "delivery": {}, "shadow_p78": {},
        }, ensure_ascii=False), encoding="utf-8")
        audit_mod.EVAL_DIR = ev
        perf = audit_mod._section_performance("test")
    checks = {
        "headline_n_zero": h["up_confirmed_n"] == 0,
        "headline_sum_none": h["up_confirmed_sum_pnl"] is None,
        "headline_mean_none": h["up_confirmed_mean_pnl"] is None,
        "headline_by_track_zero": h["up_confirmed_gen3_n"] == 0,
        "audit_zero_flagged": (perf.get("consistency") or {}).get("zero_liquidation_case") is True,
        "audit_not_vented_as_failure": (perf.get("consistency") or {}).get("ok") is None,
        "audit_mean_unknown": (perf.get("confirmed_metrics") or {}).get("mean_pnl_pct") == "미확인",
    }
    return {"case": "(c) 청산 0건", "headline": {k: h.get(k) for k in ("up_confirmed_n",
                                                                     "up_confirmed_sum_pnl",
                                                                     "up_confirmed_mean_pnl",
                                                                     "up_confirmed_gen3_n")},
            "audit_consistency": perf.get("consistency"), "checks": checks,
            "ok": all(checks.values())}


if __name__ == "__main__":
    mod = load("drg", R / "daily_report_generator.py")
    LO = mod.ep("2026-11-25 04:00")
    HI = mod.ep("2026-11-26 04:00")
    rep25 = json.loads((R / "evaluation_summaries" / "daily_review_20261125.json").read_text(encoding="utf-8"))
    rep26 = json.loads((R / "evaluation_summaries" / "daily_review_20261126.json").read_text(encoding="utf-8"))
    results = [case_a(mod, rep25), case_b(mod, rep26), case_c(mod)]
    out = {"generated_at_kst": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
           "generator_sha16": mod.sha16(R / "daily_report_generator.py"),
           "cases": results,
           "all_ok": all(r["ok"] for r in results)}
    (WORK / "regression_p86.json").write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(out, ensure_ascii=False, indent=1))
    sys.exit(0 if out["all_ok"] else 1)
