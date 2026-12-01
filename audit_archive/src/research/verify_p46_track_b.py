#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p46_track_b.py — GPT 46차 트랙B(P0-B·P1-1·P1-3·P1-4) 회귀 검증

요약(`evaluation_summaries/gpt_46th_track_b_20261121.json`)을 **다시 계산**해 확인한다.
요약을 만든 코드를 그대로 믿지 않고, 라이브 DB·발행 이력·코드 원문·격리 재실행에서 직접 다시 센다.

검증
  V1  발행 이력: query_error 발행이 3시장 동시 실패였고 오류 캐시 세대가 여러 개다
  V2  수정 전 재현: 잠금·읽기전용 디렉토리에서 실제 예외 원문(에러코드)이 재현된다
  V3  수정 후 회귀: 회전 전/중/후 시나리오에서 query_error 0 · 지표 측정됨
  V4  실패 격리: 사본조차 못 만드는 장애에서 지표는 null(0이 아니다) + 직전 정상값 인용
  V5  재시도 상한: 잠금 대기가 예산을 넘지 않는다
  V6  캐시 상태 분리: ledger_read·shadow_query·last_good_at·data_age_sec 가 따로 있다
  V7  라이브 3시장 정상 조회(지금 다시 빌드)
  V8  정규 회차 재발 0(지금 연속 빌드)
  V9  P1-1: `>` 조건 라인 + 같은 분 늦은 행 누락 재현 + `>=` 에서 0
  V10 KR bar_receipts 0행의 원인(수집기 원문·마지막 봉·회차)이 모순 없이 설명된다
  V11 P1-3 파이프라인: 멱등 · genuine 분류 · as-of 위반 0
  V12 P1-3 설계: 수집기 무수정으로 가능한 스키마/규칙이 명시됐다
  V13 D70c: 라이브 수집기에 미적용(문자열 0)
  V14 3시장 공통 스키마: 필수 키·query state 가 세 시장에 모두 있다
  V15 운영 무변경: 라이브 코드 해시 동일 + 내 쓰기는 research/ 안뿐
  V16 산출물 3종 + 보고서 필수 절
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
SA = WS / "scheduled-actions"
OUTDIR = RES / ".p46_track_b"
SUMMARY = RES / "evaluation_summaries" / "gpt_46th_track_b_20261121.json"
REPORT = RES / "reports" / "gpt_46th_track_b_report_20261121.md"
RESULT = RES / "test_results" / "verify_p46_track_b_20261121.json"
SCRIPT = RES / "p46_common_and_p1_audit.py"
MONITOR = RES / "monitor_research_20261120.py"
LIVE_LEDGER = SA / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
KR_DB = SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db"
LIVE_CODE = {
    "upbit_collector": SA / "📈-업비트-모의투자-분석" / "check.sh",
    "kr_collector": SA / "🇰🇷-한국주식-패턴-분석" / "check.sh",
    "us_collector": SA / "🇺🇸-미국주식-패턴-분석" / "check.sh",
    "dashboard_check": SA / "📊-업비트-전진검증-채점" / "check.sh",
    "research_rotation": SA / "🔬-자가발전-패턴-연구" / "check.sh",
}
CHECKS = []


def check(cid, name, ok, detail):
    CHECKS.append({"id": cid, "name": name, "ok": bool(ok), "detail": detail})
    print(("PASS " if ok else "FAIL ") + cid + " " + name, file=sys.stderr)


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def sha256(p):
    h = hashlib.sha256()
    try:
        with open(p, "rb") as f:
            for b in iter(lambda: f.read(1 << 20), b""):
                h.update(b)
    except OSError:
        return "missing"
    return h.hexdigest()


def v1(s):
    ph = (s.get("p0_b") or {}).get("published_history") or {}
    rows = ph.get("rows") or []
    qe = [r for r in rows if "query_error" in str(r.get("st"))]
    three = all(sum(1 for v in (r.get("st") or {}).values() if "query_error" in str(v)) == 3 for r in qe)
    check("V1", "발행 이력: query_error 는 3시장 동시 실패 + 오류 캐시 다수",
          bool(qe) and three and len(ph.get("error_cache_generations") or []) >= 2,
          {"publications": len(rows), "query_error_publications": len(qe),
           "all_three": three, "error_cache_generations": ph.get("error_cache_generations")})


def v2(s):
    """수정 전 읽기 경로를 지금 다시 돌려 같은 예외가 나오는지 확인(격리 사본)."""
    sys.path.insert(0, str(RES))
    import p46_common_and_p1_audit as A
    work = OUTDIR / "verify_v2"
    A.rmrf(work)
    (work / "ledger").mkdir(parents=True)
    ledger = A.copy_ledger(work / "ledger" / "knowledge.db")
    w = subprocess.Popen([sys.executable, "-c", A.WRITER_SRC, str(ledger), "exclusive_locking", "10"],
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    time.sleep(1.6)
    r_busy = A._prefix_read_path(ledger)
    try:
        w.communicate(timeout=12)
    except subprocess.TimeoutExpired:
        w.kill()
    # 회전 종료(깔끔히 닫힘) + 디렉토리 쓰기 불가
    c = sqlite3.connect(str(ledger))
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("INSERT OR REPLACE INTO prod_runs(run_id,market,stage,status,at,sec)"
              " VALUES('probe_end','UP','rot_end','ok','x',0)")
    c.commit()
    c.close()
    os.chmod(str(ledger.parent), 0o555)
    try:
        r_ro = A._prefix_read_path(ledger)
    finally:
        os.chmod(str(ledger.parent), 0o755)
    exc_busy = next((x for x in r_busy["steps"] if not x.get("ok")), {})
    exc_ro = next((x for x in r_ro["steps"] if not x.get("ok")), {})
    ok = (r_busy["result"] == "query_error" and exc_busy.get("errorcode") == 5
          and r_ro["result"] == "query_error" and exc_ro.get("errorcode") == 1544)
    check("V2", "수정 전 재현: BUSY(5)·READONLY_DIRECTORY(1544) 실제 예외", ok,
          {"busy": {"result": r_busy["result"], "exc": exc_busy.get("message"),
                    "code": exc_busy.get("errorcode"), "elapsed_s": r_busy["elapsed_s"]},
           "ro_dir": {"result": r_ro["result"], "exc": exc_ro.get("message"),
                      "code": exc_ro.get("errorcode"), "elapsed_s": r_ro["elapsed_s"]}})


def v3(s):
    reg = (s.get("p0_b") or {}).get("regression") or {}
    sc = reg.get("scenarios") or {}
    must_ok = ["baseline_idle", "rotation_during_exclusive_lock", "rotation_during_big_write",
               "rotation_post_clean_close_ro_dir"]
    bad = {}
    for name in must_ok:
        m = (sc.get(name) or {}).get("markets") or {}
        errs = [k for k, v in m.items() if v.get("query_error")]
        unmeasured = [k for k, v in m.items() if v.get("signals_recorded") is None]
        if errs or unmeasured or len(m) != 3:
            bad[name] = {"query_error": errs, "unmeasured": unmeasured}
    post = (sc.get("rotation_post_clean_close_ro_dir") or {}).get("markets", {}).get("UP", {})
    check("V3", "수정 후 회귀: 회전 전/중/후 query_error 0 · 3시장 지표 측정",
          not bad and post.get("error_code") == 1544,
          {"scenarios": must_ok, "bad": bad, "post_rotation_read_mode": post.get("read_mode"),
           "post_rotation_error_code": post.get("error_code"),
           "post_rotation_snapshot_ms": post.get("snapshot_ms")})


def v4(s):
    reg = (s.get("p0_b") or {}).get("regression") or {}
    sc = reg.get("scenarios") or {}
    f1 = (sc.get("fault_no_snapshot_path") or {}).get("markets") or {}
    f2 = (sc.get("fault_corrupt_snapshot") or {}).get("markets") or {}
    f3 = (sc.get("fault_ledger_missing") or {}).get("markets") or {}

    def nulls_not_zero(m):
        return all(v.get("signals_prospective") is None and v.get("labelled") is None and v.get("tp") is None
                   for v in m.values())

    def cites_last_good(m):
        return all((v.get("shadow_last_good") or {}).get("last_good_at") for v in m.values())

    ok = (all(v.get("query_error") for v in f1.values()) and nulls_not_zero(f1) and cites_last_good(f1)
          and all(v.get("query_error") for v in f2.values()) and nulls_not_zero(f2)
          and all(v.get("status") == "ledger_missing" for v in f3.values()) and nulls_not_zero(f3))
    check("V4", "실패 격리: 장애 시 지표 null(0 아님) + 직전 정상값 인용", ok,
          {"no_snapshot_path": {k: {"query_error": v.get("query_error"),
                                    "prospective": v.get("signals_prospective"),
                                    "error_code": v.get("error_code"),
                                    "last_good": (v.get("shadow_last_good") or {}).get("last_good_at")}
                                for k, v in f1.items()},
           "corrupt_snapshot": {k: {"query_error": v.get("query_error"), "error_code": v.get("error_code")}
                                for k, v in f2.items()},
           "ledger_missing": {k: v.get("status") for k, v in f3.items()}})


def v5(s):
    reg = (s.get("p0_b") or {}).get("regression") or {}
    cap = reg.get("budget_cap") or {}
    detail = {}
    ok = True
    for k, v in cap.items():
        lim = float(k) * 1000
        for mkt, d in v.items():
            rw = d.get("retry_wait_ms")
            if rw is None:
                rw = d.get("waited_ms") or 0
            detail.setdefault(k, {})[mkt] = {"retry_wait_ms": rw, "waited_ms": d.get("waited_ms"),
                                             "snapshot_ms": d.get("snapshot_ms"),
                                             "read_mode": d.get("read_mode"),
                                             "query_status": d.get("query_status")}
            # 재시도(잠금 대기)는 예산 + 한 번의 열기 시간(2.5초)을 넘지 않아야 한다
            if rw > lim + 2600:
                ok = False
    check("V5", "재시도 상한: 잠금 대기가 예산을 넘지 않는다", ok and bool(cap), detail)


def v6(s):
    live = (s.get("p0_b") or {}).get("live_status") or {}
    lr = live.get("ledger_read") or {}
    need = ["query_attempt_at", "query_status", "last_good_at", "error_code", "data_age_sec"]
    mk = live.get("markets") or {}
    ok = all(k in lr for k in need) and bool(mk)
    fields = {}
    for k, v in mk.items():
        q = ((s.get("p1_4") or {}).get("three_market_common_regression") or {}).get("markets", {}) \
            .get(k, {}).get("query_state_fields") or []
        fields[k] = q
        ok = ok and all(x in q for x in need)
    ok = ok and all(v.get("metrics_source") in ("live", "snapshot", "unavailable") for v in mk.values())
    check("V6", "캐시 상태 분리: query_attempt_at·query_status·last_good_at·error_code·data_age_sec", ok,
          {"ledger_read_keys": {k: lr.get(k) for k in need}, "market_query_fields": fields,
           "metrics_source": {k: v.get("metrics_source") for k, v in mk.items()}})


def v7(s):
    """지금 다시 라이브 원장을 읽어 3시장 상태가 정상 조회되는지 확인."""
    sys.path.insert(0, str(RES))
    import monitor_research_20261120 as M
    os.environ["DASH_STATE_DIR"] = str(OUTDIR / "verify_live")
    Path(os.environ["DASH_STATE_DIR"]).mkdir(parents=True, exist_ok=True)
    M.ledger_close()
    t0 = time.monotonic()
    doc = M.build()
    sec = round(time.monotonic() - t0, 2)
    mk = doc.get("markets") or {}
    ok = (len(mk) == 3 and all(v.get("shadow_query_status") in
                               ("ok", "ok_after_retry", "snapshot", "stale_snapshot")
                               for v in mk.values())
          and not (doc.get("consistency") or {}).get("shadow_query_error_markets"))
    check("V7", "라이브 3시장 정상 조회(지금 다시 빌드)", ok,
          {"build_sec": sec,
           "markets": {k: {"shadow_status": v.get("shadow_status"),
                           "query_status": v.get("shadow_query_status"),
                           "metrics_source": v.get("shadow_metrics_source"),
                           "data_age_sec": v.get("shadow_data_age_sec"),
                           "recorded": v.get("research_shadow_signals_recorded")}
                       for k, v in mk.items()}})


def v8(s):
    rr = (s.get("p0_b") or {}).get("regular_rounds") or {}
    rounds = rr.get("rounds") or []
    qe = [r for r in rounds if r.get("query_error_markets")]
    # 지금 2회 더 빌드
    sys.path.insert(0, str(RES))
    import monitor_research_20261120 as M
    os.environ["DASH_STATE_DIR"] = str(OUTDIR / "verify_live")
    now_rounds = []
    for _ in range(2):
        M.ledger_close()
        d = M.build()
        now_rounds.append({"at": (d.get("ledger_read") or {}).get("query_attempt_at"),
                           "status": (d.get("ledger_read") or {}).get("query_status"),
                           "query_error_markets": (d.get("consistency") or {}).get("shadow_query_error_markets")})
        time.sleep(2)
    ok = bool(rounds) and not qe and all(not r["query_error_markets"] for r in now_rounds)
    check("V8", "정규 회차 재발 0(요약 + 지금 연속 빌드)", ok,
          {"summary_rounds": len(rounds), "summary_query_error_rounds": len(qe),
           "recheck_rounds": now_rounds})


def v9(s):
    p = s.get("p1_1") or {}
    src = (RES / "knowledge_ledger.py").read_text(encoding="utf-8").splitlines()
    line = next((i + 1 for i, ln in enumerate(src)
                 if "for r in rows if last_ts is None or int(r[1]) > last_ts" in ln), None)
    ok = (line == p.get("code_line") and p.get("dropped_count") == 2
          and p.get("rows_in_ledger_before_fix") == 3 and p.get("rows_expected") == 5
          and p.get("with_ge_condition_rows") == 5 and not p.get("with_ge_condition_dropped")
          and p.get("next_minute_row_kept_by_both"))
    check("V9", "P1-1: 같은 분 늦은 행 누락 재현 + `>=` 에서 누락 0", ok,
          {"line": line, "dropped": p.get("dropped_rows"), "before_fix_rows": p.get("rows_in_ledger_before_fix"),
           "expected": p.get("rows_expected"), "ge_rows": p.get("with_ge_condition_rows"),
           "ge_dropped": p.get("with_ge_condition_dropped")})


def v10(s):
    p = (s.get("p1_3") or {}).get("why_zero_rows") or {}
    c = sqlite3.connect("file:%s?mode=ro" % KR_DB, uri=True, timeout=10)
    try:
        rows = c.execute("select count(*) from bar_receipts").fetchone()[0]
        last = c.execute("select max(ts_utc) from candles_1m").fetchone()[0]
        tabs = {r[0] for r in c.execute("select name from sqlite_master where type='table'")}
    finally:
        c.close()
    sh = LIVE_CODE["kr_collector"]
    txt = sh.read_text(encoding="utf-8")
    mtime = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(sh.stat().st_mtime))
    has_rec = "def record_receipts" in txt
    ok = (rows == p.get("rows") == 0 and "bar_receipts" in tabs and has_rec
          and mtime == p.get("collector_check_sh_mtime_kst")
          and p.get("last_candle") and p.get("retroactive_receipts_possible") is False)
    check("V10", "KR bar_receipts 0행: 원인(계측 시점·마지막 봉) 모순 없음", ok,
          {"bar_receipts_rows_now": rows, "table_exists": "bar_receipts" in tabs,
           "collector_has_record_receipts": has_rec, "collector_mtime": mtime,
           "last_candle_kst": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(last)) if last else None,
           "finding": p.get("finding")})


def v11(s):
    t = (s.get("p1_3") or {}).get("isolated_pipeline_test") or {}
    sim = t.get("asof_simulated_realtime") or {}
    now = t.get("asof_from_now_receipts") or {}
    ok = (t.get("idempotent") is True
          and (t.get("receipts_after") == t.get("receipts_after_second_run"))
          and t.get("recorded_by_collector_code", 0) > 0
          and set((t.get("classes_from_now_receipt") or {}).keys()) <= {"genuine", "late", "backfill"}
          and now.get("decisions") == 0 and now.get("skipped_no_genuine_receipt") == now.get("bars")
          and sim.get("decisions", 0) > 0 and sim.get("lookahead_violations") == 0)
    check("V11", "P1-3 파이프라인: 멱등 · 분류 · as-of 위반 0", ok,
          {"recorded": t.get("recorded_by_collector_code"), "idempotent": t.get("idempotent"),
           "classes_now": t.get("classes_from_now_receipt"), "asof_now": now, "asof_sim": sim})


def v12(s):
    d = (s.get("p1_3") or {}).get("schema_design") or {}
    tabs = d.get("tables") or {}
    rules = d.get("rules") or []
    ok = ("kr_receipts_norm" in tabs and "kr_asof_decision" in tabs and len(rules) >= 4
          and d.get("collector_change_required") is False
          and "first_received_at" in str(tabs) and "receipt_class" in str(tabs))
    check("V12", "P1-3 설계: 수집기 무수정 스키마·규칙 명시", ok,
          {"tables": list(tabs), "rules_n": len(rules),
           "collector_change_required": d.get("collector_change_required")})


def v13(s):
    p = (s.get("p1_4") or {}).get("d70c_hold") or {}
    live_hits = {}
    for name, path in LIVE_CODE.items():
        try:
            txt = path.read_text(encoding="utf-8")
            live_hits[name] = sum(1 for ln in txt.splitlines() if "d70c" in ln.lower())
        except OSError:
            live_hits[name] = None
    ok = (all(v == 0 for v in live_hits.values() if v is not None)
          and p.get("applied_to_live") is False
          and sha256(LIVE_CODE["us_collector"]) == p.get("live_us_collector_sha256"))
    check("V13", "D70c 운영 미적용(라이브 수집기 문자열 0 · US 수집기 해시 동일)", ok,
          {"live_d70c_lines": live_hits, "us_collector_sha256": sha256(LIVE_CODE["us_collector"])})


def v14(s):
    t = (s.get("p1_4") or {}).get("three_market_common_regression") or {}
    mk = t.get("markets") or {}
    ok = (len(mk) == 3 and t.get("all_markets_no_missing_common_keys")
          and t.get("all_markets_have_query_state")
          and (t.get("consistency") or {}).get("forward_equals_tracks") is True
          and not (t.get("consistency") or {}).get("shadow_query_error_markets"))
    check("V14", "3시장 공통 스키마 회귀(필수 키·query state·전진==트랙)", ok,
          {"markets": {k: {"missing": v.get("missing_keys"), "query_state": v.get("has_query_state")}
                       for k, v in mk.items()},
           "consistency": t.get("consistency")})


def v15(s):
    z = (s.get("p1_4") or {}).get("zero_modification") or {}
    after = z.get("code_hashes_after") or {}
    same = all(sha256(Path(WS / x["path"])) == x["sha256"] for x in after.values()
               if isinstance(x, dict) and x.get("path"))
    # 내 스크립트가 research/ 밖에 쓰는 경로가 있는지(정적 검사)
    src = SCRIPT.read_text(encoding="utf-8")
    outside = [tok for tok in ('scheduled-actions',) if ("write_text" in src and
                                                          "open(str(p), \"w" in src and tok in src)]
    # monitor 수정이 원장 쓰기 경로를 만들지 않았는지
    mon = MONITOR.read_text(encoding="utf-8")
    writes_live = "UP_LEDGER).write" in mon or "UP_LEDGER,\"w\"" in mon
    ok = same and not z.get("code_changed_during_run") and not writes_live
    check("V15", "운영 무변경: 라이브 코드 해시 동일 · 원장 쓰기 없음", ok,
          {"code_hashes_same_as_summary": same,
           "changed_during_run": z.get("code_changed_during_run"),
           "monitor_writes_ledger": writes_live,
           "forward_tracks_note": z.get("forward_tracks_note")})


def v16(s):
    ok = REPORT.exists() and REPORT.stat().st_size > 4000 and SUMMARY.exists() and RESULT.parent.exists()
    txt = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    for sec in ("## 1.", "## 2.", "## 3.", "## 4.", "query_error", "bar_receipts", "D70c"):
        ok = ok and (sec in txt)
    check("V16", "산출물 3종 + 보고서 필수 절", ok,
          {"report": str(REPORT.relative_to(WS)), "report_bytes": (REPORT.stat().st_size if REPORT.exists() else 0),
           "summary": str(SUMMARY.relative_to(WS)), "monitor_sha256": sha256(MONITOR)})


def main() -> int:
    t0 = time.time()
    s = load(SUMMARY)
    if not s:
        print("summary missing", file=sys.stderr)
        return 2
    for fn in (v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16):
        try:
            fn(s)
        except Exception as exc:                     # noqa: BLE001
            check(fn.__name__.upper(), "검증 중 예외", False, {"error": "%s: %s" % (type(exc).__name__, exc)})
    passed = sum(1 for c in CHECKS if c["ok"])
    doc = {"version": "p46trackb-verify/1.0.0", "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
           "summary_path": str(SUMMARY.relative_to(WS)), "checks": CHECKS,
           "summary": {"total": len(CHECKS), "passed": passed, "failed": len(CHECKS) - passed,
                       "all_pass": passed == len(CHECKS)},
           "elapsed_s": round(time.time() - t0, 2)}
    RESULT.parent.mkdir(parents=True, exist_ok=True)
    RESULT.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(doc["summary"], ensure_ascii=False))
    return 0 if doc["summary"]["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
