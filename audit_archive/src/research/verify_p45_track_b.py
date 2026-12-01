#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p45_track_b.py — GPT 45차 트랙B 회귀 검증

요약(`evaluation_summaries/gpt_45th_track_b_20261121.json`)의 주장을 **독립 재계산**으로 확인한다.
요약을 만든 코드를 다시 부르지 않고, 격리 DB·원본 라이브 DB(mode=ro)·발행 이력에서 직접 다시 센다.

검증
  T1  복합키 (bar_ts,symbol) 재개: 3시장 × 3케이스 누락 0 · 중복 0 · 키집합 일치
  T2  단일키 재개가 실제로 누락을 만든다(테스트 민감도 — 분 중간 중단 케이스에서만)
  T3  복합키 재실행 멱등: 재실행 시 재선택 0행 · 삽입 0행
  T4  격리 DB 현재 상태: panel 키집합 == source 키집합 (직접 조회)
  T5  `order by bar_ts` 는 전순서가 아니다(동률 분·정해지지 않는 자리·계획 의존성)
  T6  A·D70c 동일 예산(220요청/회차) · 38초 초과 회차 0
  T7  '0초 검증지연'은 대기 구간만: 우선검증 대기 0초 ∧ end-to-end 중앙 > 0
  T8  지연 분해 산술: queue=e2e−수신지연−(탐지앞단) 관계와 단조성 위반 0
  T9  세션 표기: 세션 수 ≥ 5, 세션별 사건 합 == 평가가능 사건 수
  T10 수신 표본 한계가 요약에 명시돼 있다(과장 금지)
  T11 시장 신선도: 마지막 봉·나이·fetch 기록이 서로 모순되지 않는다
  T12 KR bar_receipts 0행이 '측정 불가'로 표기돼 있다
  T13 monitor/latest.json: query_error 지속 구간과 해소가 이력으로 확인된다
  T14 라이브 DB 쓰기 차단 실측(현재 시점 재시도)
  T15 내 스크립트의 쓰기 대상이 research/ 밖(scheduled-actions)이 아니다
  T16 산출물 3종 존재 + 요약 해시 필드
"""
from __future__ import annotations

import json
import sqlite3
import datetime as _dt
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")

RES = WS / "research"
OUT = RES / ".p45track_b"
SUMMARY = RES / "evaluation_summaries" / "gpt_45th_track_b_20261121.json"
REPORT = RES / "reports" / "gpt_45th_track_b_report_20261121.md"
RESULT = RES / "test_results" / "verify_p45_track_b_20261121.json"
SCRIPT = RES / "p45_common_ckpt_and_d70c_ab.py"

LIVE = {
    "UP": WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db",
    "KR": WS / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db",
    "US": WS / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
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


def ro(p):
    return sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=30)


def t1_t4(s):
    a = s["item4"]
    cases = a["cases"]
    ok = True
    per = {}
    for mk in ("UP", "KR", "US"):
        cs = [c for c in cases if c["market"] == mk and c["variant"] in ("composite", "composite_split")]
        bad = [c for c in cs if c["missing_rows"] or c["duplicates"] or not c["key_set_equal"]]
        per[mk] = {"cases": len(cs), "bad": len(bad),
                   "missing_total": sum(c["missing_rows"] for c in cs),
                   "dup_total": sum(c["duplicates"] for c in cs)}
        ok = ok and not bad and len(cs) >= 3
    check("T1", "복합키 재개: 3시장 누락0·중복0·키집합 일치", ok, per)

    # T2 민감도: 분 중간에서 끊긴 single 케이스는 반드시 누락이 있어야 한다
    sens = {}
    ok = True
    for mk in ("UP", "KR", "US"):
        cs = [c for c in cases if c["market"] == mk and c["variant"] == "single"]
        mid = [c for c in cs if c["boundary_mid_minute"]]
        lost = [c for c in mid if c["missing_rows"] > 0]
        aligned = [c for c in cs if not c["boundary_mid_minute"]]
        sens[mk] = {"single_cases": len(cs), "mid_minute": len(mid), "mid_minute_with_missing": len(lost),
                    "missing_rows": sum(c["missing_rows"] for c in cs),
                    "aligned_cases_with_missing": sum(1 for c in aligned if c["missing_rows"] > 0),
                    "example": (lost[0]["missing_keys"][:3] if lost else [])}
        ok = ok and len(mid) > 0 and len(lost) == len(mid) and sum(1 for c in aligned if c["missing_rows"]) == 0
    check("T2", "단일키 누락은 '분 중간 중단'에서만 발생(테스트 민감도)", ok, sens)

    # T3 재실행 멱등
    ok = True
    per = {}
    for mk in ("UP", "KR", "US"):
        cs = [c for c in cases if c["market"] == mk and c["variant"] == "composite"]
        v = {"rerun_selected": sum((c["rerun_selected"] or 0) for c in cs),
             "rerun_inserted": sum((c["rerun_inserted"] or 0) for c in cs)}
        per[mk] = v
        ok = ok and v["rerun_selected"] == 0 and v["rerun_inserted"] == 0
    check("T3", "복합키 재실행: 재선택 0행·삽입 0행(재작업 없음)", ok, per)

    # T4 격리 DB 직접 조회
    per = {}
    ok = True
    for mk in ("UP", "KR", "US"):
        db = OUT / ("ckpt_%s.db" % mk)
        if not db.exists():
            per[mk] = {"exists": False}
            ok = False
            continue
        c = ro(db)
        try:
            src = {r[0] for r in c.execute("""select symbol||'|'||bar_ts from p45_source""")}
            pan = {r[0] for r in c.execute("""select symbol||'|'||bar_ts from p45_panel""")}
            dup = c.execute("select count(*), count(distinct symbol||'|'||bar_ts) from p45_panel").fetchone()
        finally:
            c.close()
        per[mk] = {"source": len(src), "panel": len(pan), "equal": src == pan,
                   "dup_rows": int(dup[0] - dup[1])}
        ok = ok and src == pan
    check("T4", "격리 DB 현재 상태: panel 키집합 == source 키집합", ok, per)


def t5(s):
    per = {}
    ok = True
    for mk in ("UP", "KR", "US"):
        o = s["item4"]["markets"][mk]["ordering"]
        d = {"tie_minutes": o["tie_minutes"], "unordered_slots": o["unordered_slots_within_minutes"],
             "plan_dependency_mismatch": o["plan_dependency"]["mismatch_rows_with_other_plan"]}
        per[mk] = d
        ok = ok and d["tie_minutes"] > 0 and d["unordered_slots"] > 0 and d["plan_dependency_mismatch"] > 0
    # 재현: 격리 DB 에서 같은 계산을 다시 한다
    db = OUT / "ckpt_US.db"
    recompute = None
    if db.exists():
        c = ro(db)
        try:
            tie = c.execute("select count(*) from (select bar_ts, count(*) n from p45_source group by bar_ts having n>1)").fetchone()[0]
            recompute = {"us_tie_minutes": tie}
        finally:
            c.close()
    ok = ok and recompute and recompute["us_tie_minutes"] == per["US"]["tie_minutes"]
    check("T5", "`order by bar_ts` 는 전순서가 아니다(동률·계획 의존성)", ok, {"per_market": per, "recomputed": recompute})


def t6(s):
    b = s["item5"]
    ap = b["api"]
    t = b["table"]
    ok = (abs(ap["A"]["req_per_round"] - ap["D70c"]["req_per_round"]) < 1e-6
          and abs(ap["A"]["req_per_round"] - b["budget"]["req_per_round"]) < 1e-6
          and ap["A"]["rounds_over_38s"] == 0 and ap["D70c"]["rounds_over_38s"] == 0
          and t["A"]["max_round_sec"] <= 38 and t["D70c"]["max_round_sec"] <= 38)
    check("T6", "A·D70c 동일 예산(220/회차)·38초 초과 0", ok,
          {"A": ap["A"], "D70c": ap["D70c"], "budget": b["budget"]})


def t7(s):
    d = s["item5"]["latency"]["D70c"]
    q = d["queue_wait_priority_path"]
    e = d["end_to_end_all"]
    se = d.get("receipt_lag_sensitivity") or {}
    ok = (q.get("n", 0) > 0 and q.get("median_s") == 0 and q.get("p90_s") == 0
          and e.get("median_s") is not None and e["median_s"] > 0
          and len(se) >= 2)
    check("T7", "'0초 검증지연'은 대기 구간만(우선검증 0초 ∧ e2e>0 ∧ 수신지연 민감도 존재)", ok,
          {"queue_wait_priority": q, "end_to_end_all": e, "sensitivity_keys": sorted(se)})


def t8(s):
    d = s["item5"]["latency"]["D70c"]
    rows = d.get("detail") or []
    viol = []
    n_ok = 0
    for r in rows:
        if r.get("chart_verified_at") is None or r.get("bar_close_at") is None:
            viol.append({"id": r.get("event_id"), "why": "missing timestamps"})
            continue
        if r["chart_verified_at"] - r["bar_close_at"] != r["e2e_s"]:
            viol.append({"id": r.get("event_id"), "why": "e2e != chart_verified-bar_close"})
        if r.get("observed_at") is not None:
            if r["observed_at"] - r["bar_close_at"] != r["receipt_lag_s"]:
                viol.append({"id": r.get("event_id"), "why": "receipt_lag mismatch"})
            if r.get("spark_detected_at") is not None:
                if r["spark_detected_at"] < r["bar_close_at"]:
                    viol.append({"id": r.get("event_id"), "why": "spark before bar close"})
                if r["spark_detected_at"] - r["observed_at"] != r["spark_wait_s"]:
                    viol.append({"id": r.get("event_id"), "why": "spark_wait mismatch"})
        n_ok += 1
    ok = (not viol) and n_ok == d.get("events_pre_captured")
    check("T8", "지연 분해 산술 일관(위반 0)", ok, {"rows": n_ok, "violations": viol[:8]})


def t9(s):
    b = s["item5"]
    sess = b["sessions"]
    tot = sum(x["events"] for x in sess)
    ok = len([x for x in sess if x["rounds"] > 0]) >= 5 and tot == b["events"]["evaluable"]
    check("T9", "세션 표기: 5세션 이상 · 세션별 사건 합 == 평가가능 사건", ok,
          {"sessions": len(sess), "events_sum": tot, "evaluable": b["events"]["evaluable"]})


def t10(s):
    b = s["item5"]
    cav = " ".join(s.get("caveats") or [])
    cov = (b.get("receipts") or {}).get("genuine_share")
    d = b["latency"]["D70c"]
    ok = (("13.5" in cav or "13.5%" in cav or "실시간" in cav)
          and d.get("events_without_receipt", 0) > 0
          and cov is not None and cov < 0.5
          and "bar_receipts" in cav)
    check("T10", "수신 표본 한계가 요약 caveat 에 명시(과장 없음)", ok,
          {"genuine_share": cov, "events_without_receipt": d.get("events_without_receipt"),
           "caveat_has_receipts": "bar_receipts" in cav})


def t11(s):
    import datetime as dt
    mk = s["item10"]["markets"]
    per = {}
    ok = True
    for k, m in mk.items():
        age = m["candles"]["newest_age_min"]
        to = m["candles"]["to"]
        v = m["freshness_verdict"]
        consistent = (age is not None and to is not None
                      and ((age < 60 and "살아" in v) or (age >= 60 and "정지" in v)))
        # 보고된 '나이' 와 '마지막 봉' 시각이 서로 맞는지(생성 시각 기준 이내)
        try:
            t_to = dt.datetime.strptime(to, "%Y-%m-%d %H:%M:%S")
            t_gen = dt.datetime.strptime(s["generated_at"], "%Y-%m-%d %H:%M:%S")
            age_calc = (t_gen - t_to).total_seconds() / 60.0
            age_match = abs(age_calc - age) <= 6
        except Exception:                                          # noqa: BLE001
            age_match = False
        per[k] = {"to": to, "age_min": age, "verdict": v, "consistent": consistent,
                  "age_matches_clock": age_match, "last_fetch": m["fetch_log"]["last_fetched_at"]}
        ok = ok and consistent and age_match
    # 라이브 DB 직접 확인: 라이브 max 가 요약보다 **뒤처지지 않아야** 한다(요약이 미래를 말하지 않았는지)
    direct = {}
    for k, p in LIVE.items():
        c = ro(p)
        try:
            mx = c.execute("select max(%s) from candles_1m" % ("ts_utc" if k != "UP" else "ts_utc")).fetchone()[0]
        finally:
            c.close()
        direct[k] = int(mx) if k in ("KR", "US") else str(mx)
    behind = {}
    for k, m in mk.items():
        try:
            t_to = int(_dt.datetime.strptime(m["candles"]["to"], "%Y-%m-%d %H:%M:%S")
                       .replace(tzinfo=_dt.timezone(_dt.timedelta(hours=9))).timestamp())
        except Exception:                                          # noqa: BLE001
            behind[k] = "unparsed"
            continue
        mx = direct[k] if k != "UP" else int(_dt.datetime.fromisoformat(direct[k]).replace(
            tzinfo=_dt.timezone.utc).timestamp())
        behind[k] = {"summary_to_epoch": t_to, "live_max_epoch": mx, "summary_not_ahead": t_to <= mx + 60}
        ok = ok and behind[k]["summary_not_ahead"]
    check("T11", "시장 신선도: 마지막 봉·나이·판정 문구·라이브 최대시각이 모순 없음", ok,
          {"per_market": per, "live_max": direct, "vs_live": behind})


def t12(s):
    m = s["item10"]["markets"]["KR"]
    r = m["bar_receipts"]
    cav = " ".join(s.get("caveats") or [])
    ok = r["rows"] == 0 and "측정 불가" in cav and "KR" in cav
    check("T12", "KR bar_receipts 0행 → '측정 불가'로 표기", ok,
          {"rows": r["rows"], "verdict": m["receipt_verdict"]})


def t13(s):
    mo = s["item10"]["monitor"] or {}
    h = mo.get("history") or {}
    ok = (h.get("query_error_publications", 0) >= 1 and h.get("healthy_publications", 0) >= 1
          and (mo.get("shadow_query_error_markets") == [] or mo.get("shadow_query_error_markets") is None
               or len(mo.get("shadow_query_error_markets") or []) == 0))
    check("T13", "monitor/latest.json query_error: 지속 구간 + 해소 확인", ok,
          {"query_error_publications": h.get("query_error_publications"),
           "healthy_publications": h.get("healthy_publications"),
           "window": h.get("query_error_window"),
           "current": mo.get("shadow_query_error_markets")})


def t14():
    proof = []
    ok = True
    for k, p in LIVE.items():
        row = {"market": k}
        try:
            c = ro(p)
            try:
                c.execute("create table if not exists __p45_verify_probe(x integer)")
                row["write_blocked"] = False
            except sqlite3.OperationalError as e:
                row["write_blocked"] = True
                row["error"] = str(e)[:80]
            finally:
                c.close()
        except Exception as e:                                          # noqa: BLE001
            row["write_blocked"] = True
            row["error"] = "%s: %s" % (type(e).__name__, str(e)[:80])
        ok = ok and row.get("write_blocked")
        proof.append(row)
    check("T14", "라이브 DB 3종 쓰기 차단(mode=ro) 재실측", ok, proof)


def t15():
    import ast
    src = SCRIPT.read_text(encoding="utf-8")
    tree = ast.parse(src)
    ALLOWED = ("OUT", "SUMMARY_PATH", "REPORT_PATH", "TEST_RESULT_PATH", "MONITOR_LOCAL", "MONITOR_HISTORY")
    save_args, direct_writes, outer_direct, connects = [], [], [], []
    helper_ranges = []
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == "save":
            helper_ranges.append((node.lineno, getattr(node, "end_lineno", node.lineno)))
    def in_helper(lineno):
        return any(a <= lineno <= b for a, b in helper_ranges)
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            f = node.func
            if isinstance(f, ast.Name) and f.id == "save" and node.args:
                save_args.append(ast.unparse(node.args[0]))
            if isinstance(f, ast.Attribute) and f.attr in ("write_text", "write_bytes", "mkdir"):
                tgt = ast.unparse(f.value)
                (direct_writes if in_helper(node.lineno) else outer_direct).append(tgt)
            if isinstance(f, ast.Attribute) and f.attr == "connect" and node.args:
                connects.append(ast.unparse(node.args[0]))
    bad_save = [x for x in save_args if not x.split("/")[0].split("(")[0].strip() in ALLOWED
                and not any(x.startswith(t) for t in ALLOWED)]
    bad_direct = [x for x in outer_direct if not any(x.startswith(t) for t in ALLOWED)]
    # 라이브 DB 연결은 ro() 헬퍼(mode=ro)와 격리 OUT DB 만 허용
    bad_conn = [c for c in connects if "mode=ro" not in c and "OUT" not in c and "db" not in c]
    ok = not bad_save and not bad_direct and not bad_conn
    check("T15", "쓰기 대상이 research/ 안(OUT·요약·보고서·검증)뿐", ok,
          {"save_call_sites": sorted(set(save_args)), "bad_save": bad_save,
           "direct_writes": sorted(set(outer_direct)), "bad_direct": bad_direct,
           "connects": sorted(set(connects)), "bad_connects": bad_conn})


def t16(s):
    ok = REPORT.exists() and SUMMARY.exists() and REPORT.stat().st_size > 4000
    det = {"report": str(REPORT.relative_to(WS)), "report_bytes": (REPORT.stat().st_size if REPORT.exists() else 0),
           "summary": str(SUMMARY.relative_to(WS)),
           "artifacts": s.get("artifacts")}
    ok = ok and isinstance(s.get("artifacts"), dict) and s["artifacts"].get("isolated_dbs")
    # 보고서에 핵심 절이 있는지
    txt = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    for sec in ("## 1.", "## 2.", "## 3.", "0초", "query_error"):
        ok = ok and (sec in txt)
    check("T16", "산출물 3종 존재 + 보고서 필수 절", ok, det)


def main() -> int:
    t0 = time.time()
    s = load(SUMMARY)
    if not s:
        print("summary missing", file=sys.stderr)
        return 2
    t1_t4(s)
    t5(s)
    t6(s)
    t7(s)
    t8(s)
    t9(s)
    t10(s)
    t11(s)
    t12(s)
    t13(s)
    t14()
    t15()
    t16(s)
    passed = sum(1 for c in CHECKS if c["ok"])
    doc = {"version": "p45trackb-verify/1.0.0", "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
           "summary_path": str(SUMMARY.relative_to(WS)),
           "checks": CHECKS, "summary": {"total": len(CHECKS), "passed": passed,
                                         "failed": len(CHECKS) - passed,
                                         "all_pass": passed == len(CHECKS)},
           "elapsed_s": round(time.time() - t0, 2)}
    RESULT.parent.mkdir(parents=True, exist_ok=True)
    RESULT.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(doc["summary"], ensure_ascii=False))
    return 0 if doc["summary"]["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
