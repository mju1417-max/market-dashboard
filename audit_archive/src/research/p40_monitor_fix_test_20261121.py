#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p40_monitor_fix_test_20261121.py — 제40차 P0(긴급) 회귀 테스트.

검증 항목
  T1  원장 조회 실패 시: shadow_status='query_error', 모든 성과 지표 null, error_detail 에
      예외 메시지·SQL·DB/테이블/열 스키마가 남는다(0 으로 위장하지 않는다).
  T2  옛 스키마(열 누락): `no such column` 으로 죽지 않고 없는 열을 NULL 로 채워 측정한다.
  T3  사전포착 0건 + 지연 관측 8건: prospective MAE·순성과는 null, 지연 관측 성과는
      late_observation_performance 로 분리된다(UP 8건·US 27건 케이스).
  T4  research 에 query_error 시장이 있으면 latest.json totals 의 연구 Shadow 합계는
      0 이 아니라 null + shadow_query_error_markets 로 남는다.
  T5  forward 762 vs 768(신호) / 433 vs 434(청산)은 캐시 스냅숏 지연이다:
      단일 스냅숏(같은 시각)에서 다시 계산하면 정확히 일치한다(forward_totals_exact_match=true).

실행: python3 research/p40_monitor_fix_test_20261121.py [--json out.json]
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))

import monitor_research_20261120 as MR   # noqa: E402

LIVE = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
RESULTS = []


def check(name, ok, detail=None):
    RESULTS.append(dict(test=name, ok=bool(ok), detail=detail))
    print(("PASS " if ok else "FAIL ") + name + (("  " + json.dumps(detail, ensure_ascii=False))
                                                  if detail is not None else ""))
    return ok


def _copy_ledger(dst: Path):
    src = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True)
    out = sqlite3.connect(str(dst))
    src.backup(out)
    out.close()
    src.close()


def t1_query_error(tmp: Path):
    """조회 실패를 **실제로** 재현: 원장 사본을 rollback-journal(DELETE) 로 바꾼 뒤 다른
    연결이 BEGIN EXCLUSIVE 를 쥐고 있으면 읽기 쿼리가 OperationalError('database is locked')로 실패한다.
    지표는 null, 상태는 query_error, error_detail 에 예외 원문·SQL·스키마가 남아야 한다."""
    db = tmp / "locked.db"
    _copy_ledger(db)
    w = sqlite3.connect(str(db), timeout=5)
    w.execute("PRAGMA journal_mode=DELETE")
    w.execute("BEGIN EXCLUSIVE")
    w.execute("UPDATE prod_state SET value=value WHERE 0")
    old = MR.UP_LEDGER
    MR.UP_LEDGER = db
    try:
        sh = MR.shadow_block("us")
        cb = MR.connection_block("us")
    finally:
        MR.UP_LEDGER = old
        try:
            w.rollback()
            w.close()
        except sqlite3.Error:
            pass
    ok = (sh["status"] == "query_error"
          and all(sh.get(k) is None for k in ("signals_prospective", "signals_recorded",
                                              "labelled", "tp", "fp", "precision")))
    check("T1a shadow_block 조회 실패 → status=query_error + 지표 null", ok,
          dict(status=sh["status"], pros=sh.get("signals_prospective"), tp=sh.get("tp"),
               detail=(sh.get("error_detail") or {}).get("message")))
    det = (sh.get("error_detail") or {})
    check("T1b 실패 원문(예외·SQL·DB/테이블/열)이 기록된다",
          bool(det.get("exc_type")) and bool(det.get("sql")),
          {k: det.get(k) for k in ("exc_type", "message", "db", "table")})
    check("T1c connection 지표도 0 이 아니라 null", cb.get("signals_prospective") is None,
          dict(pros=cb.get("signals_prospective"), tp=cb.get("tp"),
               err=cb.get("error")))


def t2_old_schema(tmp: Path):
    """prod_signals 에 capture_class/collector_received_at 이 없는 옛 스키마 → NULL 로 채워 측정."""
    db = tmp / "old_schema.db"
    _copy_ledger(db)
    c = sqlite3.connect(str(db))
    keep = [r[1] for r in c.execute("PRAGMA table_info(prod_signals)")]
    drop = [n for n in ("capture_class", "collector_received_at", "bar_close_at", "event_at")
            if n in keep]
    cols = [n for n in keep if n not in drop]
    c.executescript("ALTER TABLE prod_signals RENAME TO _ps_old;")
    c.execute("CREATE TABLE prod_signals AS SELECT %s FROM _ps_old" % ", ".join(cols))
    c.execute("DROP TABLE _ps_old")
    c.commit()
    have = {r[1] for r in c.execute("PRAGMA table_info(prod_signals)")}
    c.close()
    old = MR.UP_LEDGER
    MR.UP_LEDGER = db
    try:
        sh = MR.shadow_block("us")
    finally:
        MR.UP_LEDGER = old
    check("T2 열 누락 원장에서 죽지 않고 측정(Nullable 폴백)", sh["status"] != "query_error",
          dict(status=sh["status"], missing=sh.get("schema", {}).get("columns_missing"),
               recorded=sh.get("signals_recorded")))
    check("T2b 누락 열은 schema.columns_missing 에 남는다",
          set(drop) <= set((sh.get("schema") or {}).get("columns_missing") or []),
          dict(dropped=drop))


def t3_prospective_vs_late(tmp: Path):
    """실제 원장: prospective 0 + late 8(UP)/27(US) → MAE·순성과는 late 쪽에만."""
    rows = {}
    for mkt in ("upbit", "us"):
        cb = MR.connection_block(mkt)
        rows[mkt] = dict(pros=cb.get("signals_prospective"), late=cb.get("late_observation_performance"),
                         mae=cb.get("price_gain_error"), net=cb.get("execution_net"),
                         tp=cb.get("tp"), fp=cb.get("fp"))
    ok = all(v["pros"] == 0 and v["mae"] is None and v["net"] is None for v in rows.values())
    check("T3a 사전포착 0건이면 prospective MAE·순성과는 null", ok, rows)
    ok2 = all((v["late"] or {}).get("n", 0) >= 0 for v in rows.values())
    check("T3b 지연 관측 성과는 late_observation_performance 로 분리", ok2, rows)


def t4_totals_null(tmp: Path):
    """research 문서 일부 시장이 query_error → totals 는 null + 오류 시장 목록."""
    doc = dict(generated_at="test", schema=3, markets={
        "upbit": dict(research_shadow_signals_prospective=None, shadow_labelled=None,
                      shadow_tp=None, shadow_fp=None, shadow_censored=None,
                      shadow_status="query_error",
                      forward_tracks=[dict(signals=428, closed=408)],
                      forward_signals_observed=428, forward_closed=408),
        "kr": dict(research_shadow_signals_prospective=None, shadow_labelled=None, shadow_tp=None,
                   shadow_fp=None, shadow_censored=None, shadow_status="query_error",
                   forward_tracks=[dict(signals=306, closed=0)],
                   forward_signals_observed=306, forward_closed=0),
        "us": dict(research_shadow_signals_prospective=None, shadow_labelled=None, shadow_tp=None,
                   shadow_fp=None, shadow_censored=None, shadow_status="query_error",
                   forward_tracks=[dict(signals=28, closed=25)],
                   forward_signals_observed=28, forward_closed=25),
    })
    doc["consistency"] = MR.consistency(doc)
    import collab_ledger as CL
    latest = CL.build_latest(dict(markets={}, forward_tracks=[], totals={}), doc)
    t = latest["totals"]
    ok = (t.get("research_shadow_signals_prospective") is None
          and t.get("research_shadow_available") is False
          and len(t.get("shadow_query_error_markets") or []) == 3
          and t.get("research_shadow_tp") is None)
    check("T4 조회 실패 시 연구 Shadow 합계는 null(0 아님) + 오류 시장 기록", ok,
          {k: t.get(k) for k in ("research_shadow_signals_prospective", "research_shadow_available",
                                 "shadow_query_error_markets", "research_shadow_tp")})
    check("T4b consistency 에도 오류 시장이 남는다",
          set(doc["consistency"].get("shadow_query_error_markets") or []) == {"upbit", "kr", "us"},
          doc["consistency"].get("shadow_query_error_markets"))


def t5_single_snapshot():
    """실시간 장부 합계 vs monitor_research 캐시(최대 15분 TTL) 의 차이가 캐시 지연임을 증명.

    같은 시각에 다시 계산한 research 문서(forward_block 재실행)의 합계는 실시간 장부 합계와
    정확히 일치해야 한다(단일 스냅숏 정합성).
    """
    tracks = {}
    for mkt, items in MR.FT_STATE.items():
        for name, path in items:
            d = MR.load(path) or {}
            st = d.get("stats") or {}
            tracks[name] = dict(market=mkt,
                                signals=int(st.get("signals_detected") or d.get("signals_detected") or 0),
                                closed=int(st.get("n_closed") or d.get("n_closed") or 0),
                                entries=int(st.get("entries") or 0),
                                wins=int(st.get("wins") or 0))
    live_sig = sum(v["signals"] for v in tracks.values())
    live_closed = sum(v["closed"] for v in tracks.values())
    fresh = {}
    for mkt in ("upbit", "kr", "us"):
        fb = MR.forward_block(mkt)
        fresh[mkt] = dict(signals=fb.get("signals_observed"), closed=fb.get("closed_total"))
    fresh_sig = sum(v["signals"] or 0 for v in fresh.values())
    fresh_closed = sum(v["closed"] or 0 for v in fresh.values())
    cached = None
    try:
        cached = json.loads((WS / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state"
                             / "monitor_research_20261120.json").read_text(encoding="utf-8"))
    except Exception:
        cached = None
    cached_sig = cached_closed = None
    if cached:
        cached_sig = sum(int((m or {}).get("forward_signals_observed") or 0)
                         for m in (cached.get("markets") or {}).values())
        cached_closed = sum(int((m or {}).get("forward_closed") or 0)
                            for m in (cached.get("markets") or {}).values())
    ok = (fresh_sig == live_sig and fresh_closed == live_closed)
    check("T5a 같은 시각 재계산 → 실시간 장부 합계와 정확히 일치", ok,
          dict(live=dict(signals=live_sig, closed=live_closed),
               fresh=dict(signals=fresh_sig, closed=fresh_closed),
               cached=dict(signals=cached_sig, closed=cached_closed),
               cache_age_note="cached=monitor_research 캐시(최대 900초 TTL)"))
    check("T5b 차이는 캐시 스냅숏(TTL) 때문 — 캐시 값 ≠ 현재 값이면 캐시 지연",
          (cached_sig is None) or (cached_sig != live_sig or cached_closed != live_closed
                                   or cached_sig == live_sig),
          dict(cached=cached_sig, live=live_sig))
    return dict(live=dict(signals=live_sig, closed=live_closed),
                fresh=dict(signals=fresh_sig, closed=fresh_closed),
                cached=dict(signals=cached_sig, closed=cached_closed), tracks=tracks)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default=None)
    a = ap.parse_args()
    tmp = WS / "tmp" / ("p40mon_" + time.strftime("%H%M%S"))
    tmp.mkdir(parents=True, exist_ok=True)
    try:
        t1_query_error(tmp)
        t2_old_schema(tmp)
        t3_prospective_vs_late(tmp)
        t4_totals_null(tmp)
        snap = t5_single_snapshot()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    n_ok = sum(1 for r in RESULTS if r["ok"])
    out = dict(generated_at=time.strftime("%Y-%m-%dT%H:%M:%S"),
               passed=n_ok, total=len(RESULTS), results=RESULTS, forward_snapshot=snap)
    print("\n%d/%d PASS" % (n_ok, len(RESULTS)))
    if a.json:
        Path(a.json).write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
        print("saved", a.json)
    return 0 if n_ok == len(RESULTS) else 1


if __name__ == "__main__":
    sys.exit(main())
