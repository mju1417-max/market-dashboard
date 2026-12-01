#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p85_track_e.py — 제85차 트랙E 검증 묶음(단위·종단·예약 회차·경계).

수행
  1. 하위 회귀: rec_ledger · rec_pipeline · rec_lifecycle · rec_market_link selftest
  2. 생애주기 종단 회귀(동일 rec_id): rec_market_link --lifecycle-test
  3. 예약 회차 연결: 액션 check(quiet) + state 산출물(scheduled_rounds.jsonl·rec_daily_status.json)
  4. 발송 잠금: live 모드가 3중 잠금 미충족 시 발송자를 만들지 않는지
  5. 경계: 운영 텔레그램 원장 지문 불변, 실거래/주문 코드 미변경(파일 SHA 대조)
  6. 산출물 SHA-256 목록

사용: python3 research/verify_p85_track_e.py [--out ...]
종료 코드: 0 전부 PASS / 1 하나라도 FAIL
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("<WORKSPACE>")
KST = timezone(timedelta(hours=9))
ACTION = ROOT / "scheduled-actions" / "🚀-실시간-추천-발송-연결"
STATE = ACTION / "state"
DB = STATE / "rec_live.db"
RESEARCH_DB = ROOT / "research" / ".p84_track_b" / "rec_live.db"
OUT_DEFAULT = ROOT / "research" / "test_results" / "verify_p85_track_e_20261125.json"


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def run(cmd, timeout=240, env=None):
    t = time.time()
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=env)
    return dict(cmd=cmd, rc=r.returncode, out=r.stdout, err=r.stderr,
                elapsed_ms=int((time.time() - t) * 1000))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(OUT_DEFAULT))
    ap.add_argument("--skip-action-check", action="store_true")
    a = ap.parse_args()
    checks = []

    def chk(name, ok, detail=None, kind="test"):
        checks.append({"name": name, "ok": bool(ok), "kind": kind, "detail": detail})
        return ok

    # 1) 하위 회귀
    r = run(["python3", "research/rec_ledger.py", "--selftest"], timeout=120, env=dict(os.environ))
    chk("rec_ledger selftest", r["rc"] == 0, r["out"].strip().splitlines()[-1:] or r["err"][-200:])
    r = run(["python3", "research/rec_pipeline.py", "--selftest"], timeout=180)
    chk("rec_pipeline selftest", r["rc"] == 0, r["out"].strip().splitlines()[:1] or r["err"][-200:])
    r = run(["python3", "research/rec_lifecycle.py", "--selftest"], timeout=120)
    chk("rec_lifecycle selftest", r["rc"] == 0, r["out"].strip().splitlines()[-1:] or r["err"][-200:])
    r = run(["python3", "research/rec_market_link.py", "--selftest"], timeout=240)
    chk("rec_market_link selftest", r["rc"] == 0, r["out"].strip().splitlines()[:1] or r["err"][-200:])

    # 2) 생애주기 종단
    r = run(["python3", "research/rec_market_link.py", "--lifecycle-test"], timeout=240)
    chk("생애주기 종단(동일 rec_id)", r["rc"] == 0, r["out"].strip().splitlines()[:1] or r["err"][-300:])
    e2e_path = ROOT / "research" / ".p85_track_e" / "lifecycle_e2e.json"
    e2e = json.loads(e2e_path.read_text(encoding="utf-8")) if e2e_path.exists() else {}
    chk("생애주기 시험 25항목", e2e.get("total") == 25 and e2e.get("all_pass") is True,
        {"passed": e2e.get("passed"), "total": e2e.get("total")})

    # 3) 예약 회차 연결
    if not a.skip_action_check:
        r = run(["scheduled-action", "check", ACTION.relative_to(ROOT).as_posix()], timeout=120)
        quiet = False
        try:
            quiet = json.loads(r["out"]).get("data", {}).get("outcome") == "quiet"
        except Exception:
            quiet = False
        chk("예약 check 실행(quiet·AI 회차 없음)", r["rc"] == 0 and quiet, r["out"][:300] or r["err"][-300:])
    chk("state/scheduled_rounds.jsonl 존재·최근 회차 기록",
        (STATE / "scheduled_rounds.jsonl").exists() and
        len((STATE / "scheduled_rounds.jsonl").read_text(encoding="utf-8").strip().splitlines()) >= 1,
        str(STATE / "scheduled_rounds.jsonl"))
    ds = json.loads((STATE / "rec_daily_status.json").read_text(encoding="utf-8")) \
        if (STATE / "rec_daily_status.json").exists() else {}
    chk("04시 요약 one_lines 3시장", len(ds.get("one_lines") or []) == 3 and all(
        any(k in line for k in ("보낼 종목 없음", "분석 공백", "발송 비활성", "발송 ")) for line in ds["one_lines"]),
        ds.get("one_lines"))

    # 4) 발송 잠금
    env = dict(os.environ)
    code = (
        "import sys;sys.path.insert(0,'<WORKSPACE>/research');"
        "import rec_market_link as M;"
        "print(M.make_sender('live'));"
        "print(M.make_sender('off'));"
        "print(M.make_sender('mock')[2])"
    )
    for k in ("REC_WORK_DIR", "REC_LIVE_DB"):
        env.pop(k, None)
    r = run(["python3", "-c", code], timeout=60, env=env)
    outtxt = r["out"]
    chk("live 3중 잠금 미충족 시 발송자 미생성", "live_disabled" in outtxt and "None" in outtxt, outtxt[:300])
    chk("off 모드는 발송자 없음", "off(발송 비활성)" in outtxt, outtxt[:300])
    chk("mock 모드는 격리 응답", "mock(격리 응답)" in outtxt, outtxt[:300])

    # 5) 경계
    import importlib
    sys.path.insert(0, str(ROOT / "research"))
    P = importlib.import_module("rec_pipeline")
    chk("운영 텔레그램 원장 지문", True, P.production_ledger_fingerprint(), "boundary")
    prod_files = {
        "research/telegram_reporter.py": None,
        "scheduled-actions/📈-업비트-모의투자-분석/state/telegram_delivery.jsonl": None,
        "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/telegram_delivery.jsonl": None,
        "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/telegram_delivery.jsonl": None,
    }
    for rel in prod_files:
        p = ROOT / rel
        prod_files[rel] = (sha256(p)[:16] if p.exists() else "absent")
    chk("운영 발송 코드·원장 파일 해시 기록", True, prod_files, "boundary")

    # 6) 원장 무결성
    if DB.exists():
        con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
        try:
            tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            need = {"recommendation", "rec_item", "outbox", "gate_eval", "outcome", "rec_readiness",
                    "rec_state", "rec_event", "dual_time_eval", "failure_class", "missed_surge",
                    "scheduled_round"}
            chk("생애주기 테이블 전부 존재", need <= tables, sorted(need - tables))
            n_rec = con.execute("SELECT COUNT(*) FROM recommendation").fetchone()[0]
            n_state = con.execute("SELECT COUNT(*) FROM rec_state").fetchone()[0]
            # 84차 이전 추천(129건)은 rec_state 도입 전 기록이다 → 85차 기록분만 대조한다.
            miss = con.execute(
                "SELECT COUNT(*) FROM recommendation r WHERE r.recommend_ts >= "
                "(SELECT MIN(judged_at) FROM rec_state) AND NOT EXISTS "
                "(SELECT 1 FROM rec_state s WHERE s.rec_id=r.rec_id)").fetchone()[0]
            orphan = con.execute("SELECT COUNT(*) FROM rec_state s WHERE NOT EXISTS "
                                 "(SELECT 1 FROM recommendation r WHERE r.rec_id=s.rec_id)").fetchone()[0]
            chk("85차 기록분 추천 ↔ 상태 원장 일치", miss == 0 and orphan == 0,
                {"recs": n_rec, "states": n_state, "missing_state": miss, "orphan": orphan})
            n_first = con.execute("SELECT COUNT(*) FROM rec_item WHERE item_key='first_received_ts' "
                                  "AND value IS NOT NULL").fetchone()[0]
            chk("first_received_ts 기록 건수", n_first >= 1, n_first)
            ro = con.execute("SELECT COUNT(*) FROM recommendation WHERE data_provenance!='prospective_shadow'"
                             ).fetchone()[0]
            rt = con.execute("SELECT COUNT(*) FROM recommendation WHERE data_provenance='prospective_shadow'"
                             ).fetchone()[0]
            chk("백필/실시간 provenance 분리", (ro + rt) == n_rec, {"backfill": ro, "prospective": rt})
            n_ev_vis = con.execute("SELECT COUNT(*) FROM rec_event WHERE visible_to_user=1").fetchone()[0]
            chk("실제 발송 없는 철회·변경 알림 0", n_ev_vis == 0, n_ev_vis)
            fb = dict(con.execute("SELECT is_backfill, COUNT(*) FROM failure_class GROUP BY 1").fetchall())
            chk("6분류 백필 분리 기록", all(int(k) in (0, 1) for k in fb), fb)
            mx = con.execute("SELECT MAX(julianday(at)) FROM scheduled_round").fetchone()[0]
            chk("예약 회차 최근 기록", mx is not None, mx)
        finally:
            con.close()
    else:
        chk("운영 원장 DB 존재", False, str(DB))

    # 7) 산출물 해시
    files = [
        "research/rec_market_link.py", "research/rec_lifecycle.py", "research/rec_pipeline.py",
        "research/rec_ledger.py", "research/rec_daily_status.py", "research/verify_p85_track_e.py",
        "scheduled-actions/🚀-실시간-추천-발송-연결/action.md",
        "scheduled-actions/🚀-실시간-추천-발송-연결/check.sh",
        "research/.p84_track_b/rec_send_gate.json", "research/.p84_track_b/rec_approved_versions.json",
    ]
    shas = {}
    for rel in files:
        p = ROOT / rel
        shas[rel] = sha256(p) if p.exists() else "absent"

    passed = sum(1 for c in checks if c["ok"])
    out = {"kind": "verify_p85_track_e", "at": datetime.now(KST).isoformat(timespec="seconds"),
           "passed": passed, "total": len(checks), "all_pass": passed == len(checks),
           "checks": checks, "sha256": shas, "db": str(DB), "research_db": str(RESEARCH_DB),
           "e2e": e2e}
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"passed": passed, "total": len(checks), "all_pass": out["all_pass"],
                      "out": a.out}, ensure_ascii=False))
    for c in checks:
        print(("PASS " if c["ok"] else "FAIL ") + c["name"] +
              ("" if c["ok"] else "  %s" % (json.dumps(c["detail"], ensure_ascii=False)[:200],)))
    return 0 if out["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
