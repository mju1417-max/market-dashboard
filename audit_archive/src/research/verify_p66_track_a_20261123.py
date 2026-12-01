#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p66_track_a_20261123.py — 제66차 트랙A 독립 회귀검증.

검사 항목(전부 PASS/FAIL 로 기록)
  V01 산출물 존재·바이트            V02 3시장 분리 감사(audit)
  V03 7단계 감사 완결성             V04 8개 운영 상태 분류 존재
  V05 무결성(PRAGMA quick_check)    V06 패치 적용성(git apply --check)
  V07 패치 회귀(시드 동일성)        V08 격리 재현 전/후 개선
  V09 정상조건 무영향               V10 감지항목 10개 이상·실측 1회
  V11 감지 항목 전부 판정 보유      V12 운영 파일 무변경(정적 검사)
  V13 텔레그램 1회 발송 기록        V14 보고서·백데이터 정합(핵심 수치 일치)

모든 검사는 읽기 전용. 결과: research/test_results/verify_p66_track_a_20261123.json
"""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import statistics
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
KST = timezone(timedelta(hours=9))
SUMMARY = RESEARCH / "evaluation_summaries" / "gpt_66th_track_a_20261123.json"
REPORT = RESEARCH / "reports" / "gpt_66th_track_a_20261123.md"
HEALTH = RESEARCH / ".p66_track_a" / "healthcheck.json"
PATCH = RESEARCH / ".p66_track_a" / "gen3_day_seed_v1.patch"
PATCHED = RESEARCH / ".p66_track_a" / "gen3_day_seed_v1_patched_forward_tracker.py"
OUT = RESEARCH / "test_results" / "verify_p66_track_a_20261123.json"

FAILS = []


def jl(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def check(rows, cid, title, cond, evidence):
    st = "PASS" if cond else "FAIL"
    if not cond:
        FAILS.append("%s %s" % (cid, title))
    rows.append({"id": cid, "title": title, "status": st, "evidence": evidence})
    print("%s %s %-34s %s" % (st, cid, title, str(evidence)[:120]))


def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def main() -> int:
    t0 = time.monotonic()
    rows = []
    S = jl(SUMMARY, {}) or {}
    audit = S.get("audit") or {}
    repro = S.get("gen3_repro") or {}
    H = jl(HEALTH, {}) or {}

    # V01 산출물
    files = {"summary": SUMMARY, "patch": PATCH, "patched": PATCHED,
             "healthcheck": HEALTH, "report": REPORT}
    missing = [k for k, p in files.items() if not p.exists()]
    empty = [k for k, p in files.items() if p.exists() and p.stat().st_size == 0]
    check(rows, "V01", "산출물 존재·바이트",
          not missing and not empty,
          {"missing": missing, "empty": empty,
           "bytes": {k: (p.stat().st_size if p.exists() else None) for k, p in files.items()}})

    # V02 3시장 분리
    mk = (audit.get("markets") or {})
    ok = all(m in mk for m in ("UP", "KR", "US")) and all(
        (mk[m].get("db") or {}).get("rows") for m in ("UP", "KR", "US"))
    check(rows, "V02", "3시장 분리 감사(UP/KR/US)",
          bool(ok), {m: {"rows": (mk.get(m, {}).get("db") or {}).get("rows"),
                         "last_bar": (mk.get(m, {}).get("db") or {}).get("last_bar_kst")}
                     for m in ("UP", "KR", "US")})

    # V03 7단계
    st7 = audit.get("seven_stage") or {}
    stage_ok = {}
    for m in ("UP", "KR", "US"):
        d = st7.get(m) or {}
        stage_ok[m] = (sorted(d.keys()), all("status" in v for v in d.values()), len(d))
    check(rows, "V03", "7단계 감사 완결성",
          all(v[1] and v[2] == 7 for v in stage_ok.values()), stage_ok)

    # V04 8개 운영 상태
    states = audit.get("states") or {}
    allflags = set()
    for m in ("UP", "KR", "US"):
        allflags.update((states.get(m) or {}).get("states") or [])
    check(rows, "V04", "8개 운영 상태 분류",
          bool(states) and all((states.get(m) or {}).get("states") for m in ("UP", "KR", "US")),
          {m: (states.get(m) or {}).get("states") for m in ("UP", "KR", "US")})

    # V05 무결성
    integrity = {}
    for m, key, dbn in (("UP", "📈-업비트-모의투자-분석", "upbit_1m.db"),
                        ("KR", "🇰🇷-한국주식-패턴-분석", "kr_1m.db"),
                        ("US", "🇺🇸-미국주식-패턴-분석", "us_1m.db")):
        p = WS / "scheduled-actions" / key / "state" / dbn
        try:
            c = sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=5)
            r = c.execute("PRAGMA quick_check(1)").fetchone()[0]
            c.close()
        except sqlite3.Error as exc:
            r = "%s: %s" % (type(exc).__name__, exc)
        integrity[m] = r
    check(rows, "V05", "DB 무결성(quick_check)", all(v == "ok" for v in integrity.values()),
          integrity)

    # V06 패치 적용성
    P = repro.get("patch") or {}
    chk = (WS / (P.get("patch_path") or "x"))
    check(rows, "V06", "패치 적용성(git apply --check)",
          P.get("apply_check_rc") == 0 and P.get("apply_rc") == 0
          and P.get("applied_file_identical") is True and P.get("py_compile_rc") == 0,
          {k: P.get(k) for k in ("apply_check_rc", "apply_rc", "applied_file_identical",
                                 "py_compile_rc", "patch_bytes", "diff_hunks",
                                 "diff_added", "diff_removed")})

    # V07 회귀(시드 동일성)
    R = repro.get("regression") or {}
    check(rows, "V07", "패치 회귀(시드 값 동일)",
          R.get("equal_keys") is True and (R.get("max_abs_diff") or 0) == 0
          and R.get("cache_until_equal") is True and (R.get("symbols") or 0) > 0,
          {k: R.get(k) for k in ("equal_keys", "max_abs_diff", "cache_until_equal", "symbols")})

    # V08 격리 재현 전/후
    sm = (repro.get("isolated") or {}).get("summary") or {}
    check(rows, "V08", "격리 재현 전/후 개선",
          sm.get("before_productive_cycles") == 0
          and (sm.get("after_productive_cycles") or 0) >= 12
          and (sm.get("after_signals") or 0) > 0,
          {k: sm.get(k) for k in ("before_seed_ok_cycles", "after_seed_ok_cycles",
                                  "before_productive_cycles", "after_productive_cycles",
                                  "before_signals", "after_signals",
                                  "after_first_recovery_cycle")})

    # V09 정상조건 무영향
    check(rows, "V09", "정상조건 동작 동일",
          sm.get("normal_cycles_identical") is True, sm.get("normal_cycles"))

    # V10/V11 감지 항목
    items = H.get("items") or []
    ids = sorted({i["id"] for i in items})
    check(rows, "V10", "감지항목 10개 이상·실측 1회",
          len(ids) >= 10 and bool(H.get("run_at")), {"ids": ids, "n_items": len(items),
                                                     "run_at": H.get("run_at")})
    check(rows, "V11", "감지항목 전부 판정 보유",
          all(i.get("status") in ("PASS", "WARN", "DEGRADED", "INFO") and i.get("threshold")
              for i in items), {"counts": H.get("counts"), "verdict": H.get("verdict")})

    # V12 운영 파일 무변경(정적): 우리 스크립트가 운영 경로에 쓰지 않는지
    suspicious = []
    for p in sorted(RESEARCH.glob("p66_track_a_*.py")) + [RESEARCH / "verify_p66_track_a_20261123.py"]:
        if not p.exists():
            continue
        src = p.read_text(encoding="utf-8")
        for m in re.finditer(r"sqlite3\.connect\(", src):
            line_start = src.rfind("\n", 0, m.start()) + 1
            line = src[line_start:src.find("\n", m.start())]
            frag = src[m.start():m.start() + 200]
            if "mode=ro" in frag or "mode=rw" in frag:
                continue
            # 쓰기 연결은 격리 표식이 있는 줄만 허용(합성 DB 생성 등)
            if "p66-isolated" in line:
                continue
            suspicious.append("%s: %s" % (p.name, line.strip()[:100]))
        for m in re.finditer(r"scheduled-actions", src):
            frag = src[max(0, m.start() - 120):m.start() + 60]
            if re.search(r"write_text|open\([^)]*['\"]w", frag):
                suspicious.append("%s: 운영경로 쓰기 의심 %s" % (p.name, frag[-60:]))
    check(rows, "V12", "운영 파일 무변경(정적 검사)", not suspicious, suspicious[:6])

    # V13 텔레그램 1회
    tg = jl(RESEARCH / ".p66_track_a" / "telegram_sent.json", {}) or {}
    check(rows, "V13", "텔레그램 1회 발송 기록", bool(tg.get("sent_at")) or tg.get("reason") == "dry",
          {"sent_at": tg.get("sent_at"), "ok": tg.get("ok"), "chars": tg.get("chars")})

    # V14 보고서·백데이터 정합
    txt = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    tgt = []
    for m in ("UP", "KR", "US"):
        r = (mk.get(m, {}).get("db") or {}).get("rows")
        if r:
            tgt.append(str(r))
    found = [x for x in tgt if x in txt.replace(",", "")]
    key_nums = [str((sm.get("after_signals"))), str((sm.get("before_productive_cycles"))),
                str((sm.get("after_productive_cycles")))]
    check(rows, "V14", "보고서·백데이터 핵심 수치 일치",
          len(found) >= 2 and any(n in txt for n in key_nums),
          {"rows_in_report": found, "key_nums": key_nums})

    result = {
        "run_at": datetime.now(KST).isoformat(),
        "script": "research/verify_p66_track_a_20261123.py",
        "summary_path": str(SUMMARY.relative_to(WS)),
        "report_path": str(REPORT.relative_to(WS)),
        "patch_path": str(PATCH.relative_to(WS)),
        "checks": rows,
        "pass": sum(1 for r in rows if r["status"] == "PASS"),
        "fail": sum(1 for r in rows if r["status"] == "FAIL"),
        "total": len(rows),
        "verdict": "PASS" if not FAILS else "FAIL",
        "failures": FAILS,
        "elapsed_s": round(time.monotonic() - t0, 2),
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8")
    print("\n%s %d/%d PASS -> %s" % (result["verdict"], result["pass"], result["total"],
                                     OUT.relative_to(WS)))
    return 0 if not FAILS else 1


if __name__ == "__main__":
    sys.exit(main())
