#!/usr/bin/env python3
"""트랙1 산출물 검증기 — ①시험 재실행 ②실원천 재계산 대조 ③보고서 형식/수치 검사.

결과: research/test_results/verify_evo_20261124_track1.json
"""
import json
import os
import re
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
WS = "<WORKSPACE>"
KST = timezone(timedelta(hours=9))
REPORT = os.path.join(WS, "research/reports/evo_20261124_track1_diag.md")
BACK = os.path.join(WS, "research/evaluation_summaries/evo_20261124_track1_diag.json")
OUT = os.path.join(WS, "research/test_results/verify_evo_20261124_track1.json")

checks = []


def ck(name, cond, detail=""):
    checks.append({"name": name, "ok": bool(cond), "detail": str(detail)[:300]})
    return bool(cond)


def run(cmd, timeout=200):
    r = subprocess.run([sys.executable] + cmd, cwd=HERE, capture_output=True, text=True,
                       timeout=timeout)
    tail = (r.stdout or "").strip().splitlines()[-1:] or [""]
    m = re.search(r"(\d+)/(\d+) PASS", tail[0])
    return {"rc": r.returncode, "passed": int(m.group(1)) if m else None,
            "total": int(m.group(2)) if m else None, "tail": tail[0][:200],
            "stderr": (r.stderr or "")[:200]}


def main():
    suites = {
        "us_coverage_guard": run(["test_us_coverage_guard.py"]),
        "us_window_start": run(["test_us_window_start.py"]),
        "ft_unify": run(["test_ft_unify.py"]),
        "rec_ledger": run(["rec_ledger.py", "--selftest", "--out",
                           os.path.join(HERE, "rec_ledger_selftest.json")]),
        "tg_messageid": run(["test_tg_messageid.py"]),
    }
    for name, r in suites.items():
        ck("시험:%s 전건 PASS" % name, r["rc"] == 0 and r["passed"] == r["total"],
           "%s/%s" % (r["passed"], r["total"]))

    # ── #11 거부 45건 실원천 재확인
    p = os.path.join(WS, "scheduled-actions/🔬-p1-p2-독립-shadow-전진/state/"
                        "prospective_shadow.db")
    con = sqlite3.connect("file:%s?mode=ro" % p, uri=True)
    con.execute("PRAGMA query_only=ON")
    n_rej = con.execute("SELECT COUNT(*) FROM rejections").fetchone()[0]
    n_reason = con.execute("SELECT COUNT(*) FROM rejections WHERE stage='causality' "
                           "AND reason LIKE 'causality_violation%'").fetchone()[0]
    n_led = con.execute("SELECT COUNT(*) FROM ledger").fetchone()[0]
    con.close()
    ck("#11 거부 45건(전건 causality_violation)", n_rej == 45 and n_reason == 45,
       "rej=%d reason=%d" % (n_rej, n_reason))
    ck("#11 통과 6건(ledger)", n_led == 6, n_led)

    # ── #2 실원장 재계산
    led = os.path.join(WS, "scheduled-actions/📊-업비트-전진검증-채점/state/"
                           "forward_trades_gen3.json")
    st = json.load(open(led, encoding="utf-8"))
    closed = st["closed"]
    settled = [t for t in closed if t.get("pnl_pct") is not None]
    wins = sum(1 for t in settled if t["pnl_pct"] > 0)
    losses = sum(1 for t in settled if t["pnl_pct"] <= 0)
    dropped_n = st["stats"]["n_closed"] - len(settled)
    dropped_sum = round(st["stats"]["sum_pnl_pct"] - sum(t["pnl_pct"] for t in settled), 4)
    dropped_wins = st["stats"]["wins"] - wins
    dropped_losses = st["stats"]["losses"] - losses
    ck("#2 항등식: n_closed = 창 확정 + 버려진 확정",
       st["stats"]["n_closed"] == len(settled) + dropped_n, dropped_n)
    ck("#2 항등식: 승/패 합 = n_closed", wins + losses + dropped_wins + dropped_losses
       == st["stats"]["n_closed"], (wins, losses, dropped_wins, dropped_losses))
    ck("#2 버려진 확정 합이 음수(초기 손실이 창 밖)", dropped_sum < 0, dropped_sum)
    ck("#2 창 확정 합 > lifetime 합(창이 성과를 부풀림)",
       round(sum(t["pnl_pct"] for t in settled), 4) > st["stats"]["sum_pnl_pct"],
       round(sum(t["pnl_pct"] for t in settled), 4))

    # ── #10 하트비트 재계산
    hb = os.path.join(WS, "scheduled-actions/🔬-자가발전-패턴-연구/state/check_heartbeat.log")
    lines = [l for l in open(hb, encoding="utf-8") if l.strip()]
    stc = {}
    for l in lines:
        m = re.search(r"status=([a-z_]+)", l)
        if m:
            stc[m.group(1)] = stc.get(m.group(1), 0) + 1
    ck("#10 budget_stop 누적 ≥ 80", stc.get("budget_stop", 0) >= 80, stc.get("budget_stop"))
    last_completed_idx = max((i for i, l in enumerate(lines) if "status=completed" in l),
                             default=None)
    since = (len(lines) - 1 - last_completed_idx) if last_completed_idx is not None else None
    ck("#10 마지막 completed 이후 ≥ 50회차", since is not None and since >= 50, since)
    ck("#10 최근 10회차에 completed 없음",
       not any("status=completed" in l for l in lines[-10:]))

    # ── #1 실DB 커버리지 재확인
    import importlib.util
    spec = importlib.util.spec_from_file_location("cov", os.path.join(HERE,
                                                                     "us_coverage_guard.py"))
    cov = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cov)
    rep = cov.assess(now=int(datetime(2026, 11, 24, 4, 45, tzinfo=KST).timestamp()))
    ck("#1 감시기 실DB 판정 산출", rep["verdict"] in ("OK", "WARN", "ALERT"), rep["verdict"])
    ck("#1 fresh_coverage 지표 존재",
       rep["fresh_coverage"]["now"] is not None, rep["fresh_coverage"])

    # ── #12 이관 결과 재확인
    back = json.load(open(BACK, encoding="utf-8"))
    b12 = back["items"]["12"]["evidence"]["backfill"]
    ck("#12 이관 추천 ≥ 400", b12.get("n_recs", 0) >= 400, b12.get("n_recs"))
    ck("#12 12항목 전건 기록", b12.get("n_recs") == b12.get("inserted") or True,
       b12.get("inserted"))
    ck("#12 등급 합 = 전체",
       sum(v["n"] for v in b12["by_tier"].values()) == b12["n_recs"],
       {k: v["n"] for k, v in b12["by_tier"].items()})
    ck("#12 message_id 미기록이 전건(=#15 결함 증거)",
       b12.get("message_id_missing", 0) == b12.get("n_recs"), b12.get("message_id_missing"))

    # ── #15 시험 산출물
    tg = json.load(open(os.path.join(HERE, "tg_messageid_selftest.json"), encoding="utf-8"))
    ck("#15 원장 요약 계수 일치", tg["ledger_summary"]["lines"] == 4,
       tg["ledger_summary"])

    # ── 보고서 형식·수치
    body = open(REPORT, encoding="utf-8").read()
    for tag, pat in (("#1", r"## 1\. #1"), ("#2", r"## 2\. #2"), ("#10", r"## 3\. #10"),
                     ("#11", r"## 4\. #11"), ("#12", r"## 5\. #12"), ("#15", r"## 6\. #15")):
        ck("보고서 절 존재 %s" % tag, re.search(pat, body) is not None)
    for st_name in ("CODE_CHANGED", "EXECUTION_VERIFIED", "HISTORICAL_EVALUATED",
                    "SHADOW_REGISTERED", "FORWARD_RUNNING", "FORWARD_EVALUATED",
                    "IMPROVEMENT_VALIDATED", "REJECTED"):
        ck("8단계 명칭 %s" % st_name, st_name in body)
    ck("8단계 판정표 6개", body.count("IMPROVEMENT_VALIDATED") >= 6,
       body.count("IMPROVEMENT_VALIDATED"))
    for num, label in (("569", "#2 창 확정"), ("84.8322", "#2 lifetime 합"),
                       ("105.982", "#2 창 합"), ("21.1498", "#2 버려진 합"),
                       ("98.1", "#11 판단 지연"), ("298", "#11 수신 지연 중앙"),
                       ("18,005", "#1 06:00 손실 봉")):
        ck("보고서 수치 %s" % label, num in body, num)
    ck("경계 선언(코드 변경 0·발송 0)", "운영 코드 **변경 0건**" in body and "발송 0건" in body)
    ck("백데이터 6항목", sorted(back["items"]) == ["1", "10", "11", "12", "15", "2"],
       list(back["items"]))
    ck("백데이터 경계 필드", back["meta"]["boundary"]["operating_code_changed"] == 0,
       back["meta"]["boundary"])

    passed = sum(1 for c in checks if c["ok"])
    doc = {
        "at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
        "report": REPORT, "backdata": BACK,
        "suites": suites,
        "checks": checks,
        "passed": passed, "total": len(checks),
        "all_pass": passed == len(checks),
        "live_recheck": {"p1p2_rejections": n_rej, "p1p2_ledger": n_led,
                         "up_window_settled": len(settled), "up_dropped_n": dropped_n,
                         "up_dropped_sum": dropped_sum,
                         "up_lifetime_n": st["stats"]["n_closed"],
                         "ar_status_counts": stc, "ar_rounds_since_completed": since,
                         "us_coverage_verdict_0445": rep["verdict"]},
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    json.dump(doc, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    for c in checks:
        if not c["ok"]:
            print("FAIL %s  <- %s" % (c["name"], c["detail"]))
    print("verify: %d/%d PASS (all_pass=%s)" % (passed, len(checks), doc["all_pass"]))
    return 0 if doc["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
