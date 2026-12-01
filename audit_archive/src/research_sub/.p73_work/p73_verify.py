#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p73_work/p73_verify.py — 제73차 독립 검증: 보고서의 주장을 **다시 재서** PASS/FAIL 로 남긴다.

원칙
  · 모든 검사는 읽기 전용(mode=ro·파일 읽기)이며, 주장을 만든 스크립트의 출력 파일을 그대로 믿지 않고
    가능한 항목은 원장·파일·SHA 에서 **직접 다시 계산**한다(tests/preflight 는 결과 JSON 과 로그로 확인).
  · 하나라도 FAIL 이면 overall=FAIL 로 정직하게 남긴다.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
import sqlite3
import subprocess
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
KST = dt.timezone(dt.timedelta(hours=9))
OUT = WS / "research/test_results/verify_p73_20261123.json"
W = WS / "research/.p73_work"

PRE_A, PRE_B = "91d11ad75093a261d550bb7257294d179e4ec213ed692c509f44b9b19bf1de76", \
               "2676effcbab617fa3cb90da1d0993646bc9c82c978c69ce36ac5ca473d54fbf4"
POST_A, POST_B = "96e4b90f6ee958f815c8c556686fb54a5256ee6e8f29a3c3225b0f37b383c441", \
                 "359d9e5e4b1f3a49831dcb54cf43d8682d70503019ad67442c994edde37b9998"
PATCH_SHA = "d4999868c46a150c1ddd5b1bfc930f84211e00c24ddeabf89e3109790b2c8e65"


def sha(p: Path) -> str:
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def mtime(p: Path) -> str:
    return dt.datetime.fromtimestamp(Path(p).stat().st_mtime, KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=20)
    c.execute("pragma query_only=1")
    return c


def main() -> int:
    now = dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")
    checks = []

    def add(name, ok, observed, expected=None, note=None):
        checks.append({"check": name, "result": "PASS" if ok else "FAIL",
                       "observed": observed, "expected": expected, "note": note})

    # 1. 패치/적용 SHA
    add("patch_sha256_matches_handoff", sha(W.parent / ".p73_inbox/kr_rotate_state_path.patch") == PATCH_SHA,
        sha(W.parent / ".p73_inbox/kr_rotate_state_path.patch"), PATCH_SHA)
    add("production_connected_applied_sha", sha(WS / "research/production_connected.py") == POST_A,
        sha(WS / "research/production_connected.py"), POST_A)
    add("research_universe_applied_sha", sha(WS / "research/research_universe.py") == POST_B,
        sha(WS / "research/research_universe.py"), POST_B)
    add("backup_originals_sha",
        sha(W / "backup/production_connected.py.before") == PRE_A and
        sha(W / "backup/research_universe.py.before") == PRE_B,
        [sha(W / "backup/production_connected.py.before"), sha(W / "backup/research_universe.py.before")],
        [PRE_A, PRE_B])
    pc = subprocess.run([sys.executable, "-m", "py_compile",
                         str(WS / "research/production_connected.py"),
                         str(WS / "research/research_universe.py")], capture_output=True, text=True)
    add("py_compile_after_patch", pc.returncode == 0, pc.returncode, 0, pc.stderr[-300:] or None)

    # 2. 롤백 스크립트 존재·dry-run
    rb = W / "rollback_p73_kr.sh"
    r = subprocess.run(["sh", str(rb), "--dry-run"], capture_output=True, text=True)
    add("rollback_dry_run_exit0", r.returncode == 0, r.returncode, 0, r.stdout.strip().splitlines()[-1] if r.stdout else None)
    add("rollback_restores_original_sha",
        bool(re.search(re.escape(PRE_A), r.stdout)) and bool(re.search(re.escape(PRE_B), r.stdout)),
        "DRY-RUN want SHA 포함", "원본 SHA")

    # 3. 프리시드 캐시
    pre = json.loads((W / "p73_preseed_report.json").read_text(encoding="utf-8"))
    cache = Path(pre["cache_path"])
    add("preseed_cache_exists", cache.exists(), str(cache))
    add("preseed_cache_file_sha_matches", sha(cache) == pre["file_sha256"], sha(cache), pre["file_sha256"])
    doc = json.loads(cache.read_text(encoding="utf-8"))
    order_sha = hashlib.sha256("\n".join(doc["symbols"]).encode()).hexdigest()
    add("preseed_order_sha_recomputed", order_sha == pre["order_sha256"], order_sha, pre["order_sha256"])
    add("preseed_n150_cutoff_past",
        len(doc["symbols"]) == 150 and int(doc["cutoff_epoch"]) <= int(dt.datetime.now(KST).timestamp()),
        {"n": len(doc["symbols"]), "cutoff_kst": doc["cutoff_kst"]}, {"n": 150, "cutoff<=now": True})

    # 4. KR rotate 실패/성공 원장
    kb = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
    c = ro(kb)
    errs = c.execute("select run_id,at,detail_json from prod_runs where market='KR' and stage='rotate' "
                     "and status='error' order by at").fetchall()
    add("kr_rotate_errno30_before_patch_exists", len(errs) >= 4,
        {"n_errors": len(errs), "first": errs[0][1] if errs else None, "last": errs[-1][1] if errs else None},
        ">=4 (13:38·15:38·16:38·17:08)")
    add("kr_rotate_errors_all_errno30",
        all("Errno 30" in (e[2] or "") for e in errs), {"n": len(errs)}, "all Errno 30")
    post = c.execute("select run_id,at,status,sec,detail_json from prod_runs where market='KR' and stage='rotate' "
                     "and at>='2026-11-23T18:29:00+09:00' order by at").fetchall()
    add("kr_rotate_after_patch_all_ok", len(post) >= 1 and all(p[2] == "ok" for p in post),
        {"n": len(post), "statuses": [p[2] for p in post]}, "n>=1, all ok")
    add("kr_rotate_after_patch_no_errno30",
        all("Errno 30" not in (p[4] or "") for p in post), {"n": len(post)}, "no Errno 30")
    ups = c.execute("select at,status from prod_runs where market='UP' and at>='2026-11-23T18:29:00+09:00'").fetchall()
    uss = c.execute("select at,status from prod_runs where market='US' and at>='2026-11-23T18:29:00+09:00'").fetchall()
    add("up_runs_after_patch_ok", len(ups) >= 1 and all(x[1] == "ok" for x in ups),
        {"n": len(ups), "statuses": [x[1] for x in ups]}, "n>=1, all ok")
    add("us_runs_after_patch_ok", len(uss) >= 1 and all(x[1] == "ok" for x in uss),
        {"n": len(uss), "stages": None, "statuses": [x[1] for x in uss]}, "n>=1, all ok")
    krc = c.execute("select count(*),max(bar_ts) from research_panel where market='KR'").fetchone()
    ck = c.execute("select last_bar_ts from ingest_checkpoint where market='KR' and rule_id='panel'").fetchone()
    add("kr_panel_ingest_progressed",
        krc[1] is not None and krc[1] > 1795151940,   # > 11-20 14:19
        {"rows": krc[0], "max_bar": dt.datetime.fromtimestamp(krc[1], KST).strftime("%Y-%m-%dT%H:%M") if krc[1] else None,
         "ckpt": dt.datetime.fromtimestamp(ck[0], KST).strftime("%Y-%m-%dT%H:%M") if ck and ck[0] else None},
        "> 11-20 14:19")
    c.close()

    # 5. 시험 11/11
    tr = subprocess.run([sys.executable, "-m", "unittest", "discover", "-s", "research/.p73_inbox/tests", "-v"],
                        cwd=str(WS), capture_output=True, text=True,
                        env={"PYTHONPATH": "research/.p73_inbox", "PATH": "/usr/local/bin:/usr/bin:/bin"})
    tail = (tr.stderr or "")[-400:]
    m = re.search(r"Ran (\d+) tests", tail)
    add("unittest_11_of_11", bool(m) and m.group(1) == "11" and "OK" in tail,
        {"ran": m.group(1) if m else None, "tail": tail.strip().splitlines()[-1] if tail else None},
        "Ran 11 tests / OK")

    # 6. preflight 산출물
    pf = json.loads((W / "p73_preflight.json").read_text(encoding="utf-8"))
    add("preflight_gen3_latest_ok", pf["gen3_latest"]["ok"] is True,
        {"run_id": pf["gen3_latest"]["run_id"], "scan": pf["gen3_latest"]["scanned"],
         "universe": pf["gen3_latest"]["universe"], "errors": pf["gen3_latest"]["errors"]}, "ok=true")
    add("preflight_candle_to_cache_separated",
        pf["gen3_latest"]["collector_freshness"].get("published_candle_lag_s") is not None,
        pf["gen3_latest"]["collector_freshness"], "published_candle_lag_s 기록")
    rp = json.loads((W / "p73_gen3_replay_report.json").read_text(encoding="utf-8"))
    add("gen3_replay_12_distinct_pass", rp["evaluate_12_runs"]["verdict"] == "PASS",
        rp["evaluate_12_runs"], "PASS (재생, 실시간과 구분)")
    add("gen3_live_runs_insufficient_honest",
        pf["gen3_12_runs"]["verdict"] == "INSUFFICIENT",
        pf["gen3_12_runs"], "INSUFFICIENT(실시간 표본 부족) — 숨기지 않음")

    # 7. 13:38 컷오프
    cut = json.loads((W / "p73_cutoff_1338.json").read_text(encoding="utf-8"))
    add("cutoff_1338_was_future_label",
        cut["verdict"]["is_future_label"] is True and round(cut["verdict"]["future_min"]) == 112,
        cut["verdict"], {"is_future_label": True, "future_min": 112,
                         "note": "13:38:05 관측, 봉 13:38:00 → 111분55초"})
    add("cutoff_1338_reuse_condition_failed",
        cut["reuse_check_at_1338"]["reuse"] is False and cut["reuse_check_at_1338"]["abs_diff_s"] == 259200,
        cut["reuse_check_at_1338"], {"reuse": False, "abs_diff_s": 259200})

    # 8. 13/14/15 집계
    rc = json.loads((W / "p73_rounds_reconcile.json").read_text(encoding="utf-8"))
    s = rc["snapshots"]
    add("rounds_13_14_15_reproduced",
        (s["p72_verdict_13"]["rounds"], s["p72_report_table_14"]["rounds"], s["p72_bundle_written"]["rounds"]) == (13, 14, 15),
        {k: s[k]["rounds"] for k in s}, {"verdict_13": 13, "table_14": 14, "bundle_15": 15})
    c = ro(WS / "scheduled-actions/🔬-p1-p2-독립-shadow-전진/state/prospective_shadow.db")
    n_now = c.execute("select count(*) from rounds where round_at>='2026-11-23T16:35:00+09:00' "
                      "and evaluated_at<='2026-11-23T17:59:04+09:00'").fetchone()[0]
    c.close()
    add("rounds_recomputed_from_ledger_at_p72_snapshot", n_now == 15, n_now, 15)

    # 9. 동결 전략·주문 코드 무변경 확인(파일 mtime/SHA)
    frozen = {}
    for rel in ("research/forward_tracker_kr_s16.py", "research/forward_tracker_kr_vcp.py",
                "research/build_wave_template_us.py", "research/generation_rotation.py",
                "research/auto_researcher.py", "research/forward_tracker.py"):
        p = WS / rel
        if p.exists():
            frozen[rel] = {"sha256_16": sha(p)[:16], "mtime_kst": mtime(p)}
    add("frozen_modules_not_modified_today_after_patch",
        all(v["mtime_kst"] < "2026-11-23T18:00:00" for v in frozen.values()),
        frozen, "모두 18:00 이전 mtime(패치가 건드리지 않음)")

    # 10. 보고서·백데이터·ZIP
    add("report_exists", (WS / "research/reports/gpt_73rd_report_20261123.md").exists(),
        "research/reports/gpt_73rd_report_20261123.md")
    add("bundle_exists", (WS / "research/evaluation_summaries/gpt_73rd_bundle_20261123.json").exists(),
        "research/evaluation_summaries/gpt_73rd_bundle_20261123.json")
    zp = WS / "research/.p73_work/p73_audit_package_20261123.zip"
    add("audit_zip_exists", zp.exists(), str(zp))

    n_fail = sum(1 for x in checks if x["result"] == "FAIL")
    out = {"generated_at": now, "overall": "PASS" if n_fail == 0 else "FAIL",
           "n_checks": len(checks), "n_pass": len(checks) - n_fail, "n_fail": n_fail,
           "checks": checks,
           "method": "원장·파일·SHA 재계산 + 시험/프리플라이트 산출물 대조(읽기 전용)"}
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    for x in checks:
        print(f"[{x['result']}] {x['check']}  {json.dumps(x['observed'], ensure_ascii=False)[:160]}")
    print("OVERALL", out["overall"], f"{out['n_pass']}/{out['n_checks']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
