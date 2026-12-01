#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P84 트랙C 검증 — 산출물·지문·재현 명령·회귀 시험을 한 파일로 남긴다.

산출: research/test_results/verify_p84_track_c_20261124.json
재현: python3 research/.p84_track_c/p84c_verify.py
"""
from __future__ import annotations

import hashlib
import json
import os
import py_compile
import subprocess
import sys
from datetime import datetime, timezone, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
RESEARCH = os.path.dirname(HERE)
WS = os.path.dirname(RESEARCH)
KST = timezone(timedelta(hours=9))
OUT = os.path.join(RESEARCH, "test_results", "verify_p84_track_c_20261124.json")


def sha(path):
    if not os.path.exists(path):
        return None
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def jload(p):
    with open(p) as f:
        return json.load(f)


def main():
    tests = []

    def add(tid, name, ok, detail, evidence=None):
        tests.append({"id": tid, "name": name, "ok": bool(ok), "detail": detail,
                      "evidence": evidence or {}})

    files = {
        "daily_report_generator.py": os.path.join(RESEARCH, "daily_report_generator.py"),
        "p84c_equity.py": os.path.join(HERE, "p84c_equity.py"),
        "p84c_ab_receipt.py": os.path.join(HERE, "p84c_ab_receipt.py"),
        "p84c_parquet_accounting.py": os.path.join(HERE, "p84c_parquet_accounting.py"),
        "p84c_model_combined.py": os.path.join(HERE, "p84c_model_combined.py"),
    }
    for f in ("daily_report_generator.py", "p84c_equity.py", "p84c_ab_receipt.py",
              "p84c_parquet_accounting.py", "p84c_model_combined.py"):
        try:
            py_compile.compile(files[f], doraise=True)
            add("V01" if f == "daily_report_generator.py" else "V02", "py_compile %s" % f, True, "")
        except Exception as e:
            add("V01" if f == "daily_report_generator.py" else "V02", "py_compile %s" % f, False, str(e)[:200])

    # 산출물
    eq = jload(os.path.join(HERE, "artifacts", "equity_regression.json"))
    ab2 = jload(os.path.join(HERE, "artifacts", "ab_summary_v2.json"))
    ab = jload(os.path.join(HERE, "artifacts", "ab_receipt_v1.json"))
    pq = jload(os.path.join(HERE, "artifacts", "parquet_accounting.json"))
    md = jload(os.path.join(HERE, "artifacts", "model_combined.json"))
    ck = jload(os.path.join(HERE, "artifacts", "checkpoint_resume.json"))
    prereg = jload(os.path.join(HERE, "prereg_ab_receipt_v1.json"))

    add("V03", "자본곡선 회귀 8/8 + 옛 수치 재현", eq["summary"]["passed"] == eq["summary"]["tests"] == 8
        and eq["summary"]["retraction_confirmed"],
        "tests %d/%d, retraction_confirmed=%s" % (eq["summary"]["passed"], eq["summary"]["tests"],
                                                  eq["summary"]["retraction_confirmed"]),
        {"retraction": eq["retraction"]})

    add("V04", "교정 A/B 요약(ab_summary_v2)에 철회·교정 필드 분리",
        abs(ab2["corrected"]["A"]["portfolio_return_pct"] + 87.8711) < 0.01
        and abs(ab2["corrected"]["B"]["portfolio_return_pct"] + 60.3765) < 0.01
        and "equity_pct" in ab2["retracted"]["field_names"][0],
        "A %.4f%% · B %.4f%%" % (ab2["corrected"]["A"]["portfolio_return_pct"],
                                 ab2["corrected"]["B"]["portfolio_return_pct"]),
        {"corrected": ab2["corrected"]})

    r83 = open(os.path.join(RESEARCH, "reports", "gpt_83rd_track_b_20261124.md")).read()
    s83 = jload(os.path.join(RESEARCH, "evaluation_summaries", "gpt_83rd_track_b_20261124.json"))
    add("V05", "83차 보고서 본문에서 철회·교정값 표기", "철회" in r83 and "−87.87%" in r83
        and "−172.7%" in r83 and "84차" in r83, "보고서에 철회 표기·교정값 존재")
    add("V06", "83차 백데이터 JSON에 retractions 블록", "retractions" in s83
        and abs(s83["retractions"]["corrected"]["A"]["portfolio_return_pct"] + 87.8711) < 0.01,
        str(s83.get("retractions", {}).get("corrected", {}))[:160])

    # 사전 등록 순서
    p_pre = os.path.getmtime(os.path.join(HERE, "prereg_ab_receipt_v1.json"))
    p_art = os.path.getmtime(os.path.join(HERE, "artifacts", "ab_receipt_v1.json"))
    add("V07", "사전 등록이 실행 산출물보다 먼저", p_pre < p_art and prereg["status"] == "FROZEN_BEFORE_EXECUTION",
        "prereg %.0f < artifact %.0f (mtime)" % (p_pre, p_art),
        {"amendments": prereg.get("amendments"), "frozen_at_kst": prereg["frozen_at_kst"]})

    up = ab["markets"]["UP"]
    arms = up["arms"]
    stage_ok = all(arms[a]["candidates"] == arms[a]["budget_drop"] + arms[a]["slot_drop"] +
                   arms[a]["cooldown"] + arms[a]["virtual_send"] for a in ("R", "S", "P", "RW"))
    add("V08", "영수증 A/B 단계 카운트 정합·실제발송 0·쌍대 CI 존재",
        stage_ok and all(arms[a]["real_send"] == 0 for a in arms)
        and all(ab["experiments"][k]["paired"]["ci95"] for k in ab["experiments"])
        and up["coverage_honest_window"]["R"]["decisions"] > 0,
        "arms=%s · R eval_ok %s%% · 실발송 %s" % (
            list(arms), up["coverage_honest_window"]["R"]["eval_ok_pct"],
            {a: arms[a]["real_send"] for a in arms}),
        {"window": ab["window"], "coverage_honest": up["coverage_honest_window"]})

    add("V09", "KR·US 재생 가능 구간 측정", ab["markets"]["KR"]["sampled_decisions"] > 1000
        and ab["markets"]["US"]["sampled_decisions"] > 1000,
        "KR %s%%·US %s%% (30봉 충족 비율)" % (ab["markets"]["KR"]["ge30_pct"], ab["markets"]["US"]["ge30_pct"]),
        {"KR": ab["markets"]["KR"], "US": ab["markets"]["US"]})

    qc = pq["quoted_figure_check"]
    add("V10", "17,302,021행 회계 분리(중복 포함량·고유 키·활용)",
        pq["sum_rows_raw"] > qc["quoted_rows"] and pq["union_keys_all"] < pq["sum_rows_raw"]
        and pq["dataset_usage"]["rows"] > 0,
        "raw %s · union %s · dataset %s · quoted %s (5소스합 %s)" % (
            format(pq["sum_rows_raw"], ","), format(pq["union_keys_all"], ","),
            format(pq["dataset_usage"]["rows"], ","), format(qc["quoted_rows"], ","),
            format(qc["catalog_5source_sum"], ",")),
        {"quoted_figure_check": qc, "correction_leakage": pq["correction_leakage"]})

    sel = md["test_selection"]
    add("V11", "결합 평가 4규칙·CI·승격 없음", len(sel) == 4 and all(v.get("ci95_day_bootstrap") for v in sel.values())
        and md["verdict"]["promotion"].startswith("없음"),
        " · ".join("%s %.4f%%" % (k, v["mean_net_pct"]) for k, v in sel.items()),
        {"fill_check": md["fill_check"], "labels": md["labels"], "model_up": md["model_up"],
         "model_down": md["model_down"]})

    st = ck["resume_test"]["files_after_resume"]
    add("V12", "체크포인트 재개(중단→이어서 완료, 결과 동일)",
        ck["abort_test"]["exit_code"] == 9
        and st["stage_up.json"] < st["stage_down.json"]
        and abs(ck["resume_test"]["result_identical_to_full_run"]["B4"] + 0.0643) < 0.001,
        "up %s → down %s · resume %ss(전체 %ss)" % (
            st["stage_up.json"][11:], st["stage_down.json"][11:],
            ck["resume_test"]["seconds"], "61"))

    dry = jload(os.path.join(HERE, "artifacts", "dryrun", "preview.json"))
    dry_md = open(os.path.join(HERE, "artifacts", "dryrun", "preview.md")).read()
    h = dry["headline"]
    add("V13", "04시 드라이런: 배지·확정 분리·재구성 표·사용량 표",
        "자동 생성 · AI 검수 대기" in dry_md and "04:00까지 확정 인지" in dry_md
        and "당일 청산시각 재구성 표" in dry_md and "미확인 → AI 호출 없음" in dry_md
        and h["up_event_in_window"] == 133 and h["up_confirmed_in_window"] == 127
        and h["up_confirmed_after_cutoff"] == 6,
        "이벤트 %s → 04:00 확정 %s → 04:00 이후 확정 %s · 미확인 %s" % (
            h["up_event_in_window"], h["up_confirmed_in_window"],
            h["up_confirmed_after_cutoff"], h["up_confirm_unknown"]),
        {"headline": h, "usage_detail": dry["ai_usage_detail"]})

    # 00:47 청산 / 04:00:22 확정 합성 시험
    sys.path.insert(0, RESEARCH)
    import daily_report_generator as DRG
    tmp = os.path.join(HERE, "artifacts", "synthetic_ledger.json")
    cutoff = datetime(2026, 11, 24, 4, 0, tzinfo=KST)
    lo = cutoff.timestamp() - 86400
    hi = cutoff.timestamp()
    rows = [
        {"id": "S1", "symbol": "A", "pnl_pct": 1.0, "entry_ts": "2026-11-23T22:50:00", "exit_ts": "2026-11-24T00:47:00", "settled_at": "2026-11-24T04:00:22", "exit_reason": "만기"},
        {"id": "S2", "symbol": "B", "pnl_pct": 2.0, "entry_ts": "2026-11-23T22:00:00", "exit_ts": "2026-11-23T23:00:00", "settled_at": "2026-11-23T23:04:00", "exit_reason": "만기"},
        {"id": "S3", "symbol": "C", "pnl_pct": -1.0, "entry_ts": "2026-11-23T12:00:00", "exit_ts": "2026-11-23T13:00:00", "exit_reason": "만기"},
    ]
    with open(tmp, "w") as f:
        json.dump({"closed": rows, "pending": [], "open": [], "stats": {}}, f)
    tb = DRG.track_block("SYNTH", __import__("pathlib").Path(tmp), lo, hi)
    ok14 = (tb["event_in_window"] == 3 and tb["confirmed_by_cutoff"] == 1
            and tb["confirmed_after_cutoff"] == 1 and tb["confirm_unknown"] == 1
            and tb["confirmed_sum_pnl_window"] == 2.0
            and tb["liquidation_timeline"][0]["status"] in ("4시 확정 포함", "4시 이후 확정", "확정시각 미확인"))
    add("V14", "합성 장부: 00:47 청산·04:00:22 확정 → 4시 확정 열 제외", ok14,
        "이벤트 %s / 04:00 확정 %s / 이후 %s / 미확인 %s / 확정 합계 %s" % (
            tb["event_in_window"], tb["confirmed_by_cutoff"], tb["confirmed_after_cutoff"],
            tb["confirm_unknown"], tb["confirmed_sum_pnl_window"]),
        {"timeline": tb["liquidation_timeline"]})

    sent_marker = os.path.join(HERE, "artifacts", "drysend", "auto_report_sent_20261124.json")
    mock = os.path.join(HERE, "artifacts", "tg_mock", "mock_delivery.jsonl")
    nmock = sum(1 for _ in open(mock)) if os.path.exists(mock) else 0
    sent = jload(sent_marker) if os.path.exists(sent_marker) else {}
    add("V15", "모의 발송 1회·message_id·중복 가드(모의 채널만)",
        sent.get("mock") is True and sent.get("message_id") == "900001" and nmock == 1
        and not os.path.exists(os.path.join(RESEARCH, ".daily", "auto_report_sent_20261124.json")),
        "mock_ledger %d행 · marker message_id=%s · 운영 .daily 마커 없음" % (nmock, sent.get("message_id")),
        {"sent_marker": sent})

    act = jload(os.path.join(WS, "scheduled-actions", "🌅-매일-04시-종합-성과-리뷰-보고서", "meta.json"))
    nxt = datetime.fromisoformat(act["next_run_at"].replace("Z", "+00:00") if "Z" in act["next_run_at"]
                                 else act["next_run_at"])
    add("V16", "04:00 예약 실등록 상태(다음 실행 2026-11-25 04:00 KST)",
        nxt.astimezone(KST).strftime("%Y-%m-%d %H:%M") == "2026-11-25 04:00"
        and act.get("check_fail_count") == 0,
        "next_run_at=%s (%s KST) · registered_at=%s · check_fail=%s" % (
            act["next_run_at"], nxt.astimezone(KST).strftime("%Y-%m-%d %H:%M"),
            act.get("registered_at"), act.get("check_fail_count")),
        {"meta": act,
         "last_run_dir": sorted(os.listdir(os.path.join(WS, "scheduled-actions",
                                                        "🌅-매일-04시-종합-성과-리뷰-보고서", "runs")))[-2:]})

    rep = os.path.join(RESEARCH, "reports", "gpt_84th_track_c_20261124.md")
    ev = os.path.join(RESEARCH, "evaluation_summaries", "gpt_84th_track_c_20261124.json")
    ok17 = os.path.exists(rep) and os.path.exists(ev)
    add("V17", "84차 산출물(보고서·백데이터) 존재", ok17,
        "%s / %s" % ("reports/gpt_84th_track_c_20261124.md" if os.path.exists(rep) else "보고서 없음",
                     "evaluation_summaries/gpt_84th_track_c_20261124.json" if os.path.exists(ev) else "백데이터 없음"))

    out = {
        "track": "C", "round": 84,
        "title": "자본곡선 교정 · 영수증 기반 A/B · Parquet 회계 · 결합 모델 · 04시 확정시각 분리",
        "directive": "research/directives/gpt_84th_directive_20261124.md §4·§6",
        "started_at": "2026-11-24T14:31:00+09:00",
        "finished_at": datetime.now(KST).isoformat(),
        "workspace": WS,
        "total": len(tests), "passed": sum(1 for t in tests if t["ok"]),
        "failed": sum(1 for t in tests if not t["ok"]),
        "verdict": "PASS" if all(t["ok"] for t in tests) else "FAIL",
        "tests": tests,
        "artifacts": {
            "report": "research/reports/gpt_84th_track_c_20261124.md",
            "backdata": "research/evaluation_summaries/gpt_84th_track_c_20261124.json",
            "equity_regression": "research/.p84_track_c/artifacts/equity_regression.json",
            "ab_summary_v2": "research/.p84_track_c/artifacts/ab_summary_v2.json",
            "ab_receipt_v1": "research/.p84_track_c/artifacts/ab_receipt_v1.json",
            "prereg": "research/.p84_track_c/prereg_ab_receipt_v1.json",
            "parquet_accounting": "research/.p84_track_c/artifacts/parquet_accounting.json",
            "model_combined": "research/.p84_track_c/artifacts/model_combined.json",
            "checkpoint_resume": "research/.p84_track_c/artifacts/checkpoint_resume.json",
            "dryrun_md": "research/.p84_track_c/artifacts/dryrun/preview.md",
            "dryrun_json": "research/.p84_track_c/artifacts/dryrun/preview.json",
            "drysend_marker": "research/.p84_track_c/artifacts/drysend/auto_report_sent_20261124.json",
            "mock_telegram": "research/.p84_track_c/artifacts/tg_mock/mock_delivery.jsonl",
        },
        "fingerprints": {k: sha(v) for k, v in files.items()},
        "data_fingerprints": {
            "up_db_first64mb": ab["window"]["db_sha256"],
            "up_window": ab["window"],
            "p83_candidates_parquet": sha(os.path.join(RESEARCH, ".p83_track_b", "artifacts", "candidates.parquet")),
            "p79c_portfolio_engine": eq["engine_sha256"],
            "dataset_parquet_glob": "research/.p83_track_b/artifacts/dataset/*.parquet",
        },
        "run_ids": {
            "equity_regression": {"artifact": "research/.p84_track_c/artifacts/equity_regression.json",
                                  "generated_at": eq["generated_at"], "elapsed_sec": eq["summary"]["elapsed_sec"]},
            "ab_receipt": {"artifact": "research/.p84_track_c/artifacts/ab_receipt_v1.json",
                           "generated_at": ab["generated_at"], "elapsed_sec": ab["elapsed_sec"],
                           "window": ab["window"]["honest_from_kst"] + " ~ " + ab["window"]["hi_kst"],
                           "script_sha256": ab["script_sha256"], "prereg_sha256": ab["prereg_sha256"]},
            "parquet_accounting": {"artifact": "research/.p84_track_c/artifacts/parquet_accounting.json",
                                   "generated_at": pq["generated_at"], "elapsed_sec": pq["elapsed_sec"]},
            "model_combined": {"artifact": "research/.p84_track_c/artifacts/model_combined.json",
                               "generated_at": md["generated_at"], "elapsed_sec": md["elapsed_sec"],
                               "script_sha256": md["script_sha256"]},
            "daily_dryrun": {"artifact": "research/.p84_track_c/artifacts/dryrun/preview.json",
                             "generated_at": dry["meta"]["generated_at_kst"],
                             "generator_sha256_16": dry["meta"]["generator_sha256_16"],
                             "cutoff": dry["meta"]["cutoff_kst"]},
            "scheduled_04h_last_run": "scheduled-actions/🌅-매일-04시-종합-성과-리뷰-보고서/runs/20261123T190015Z",
        },
        "reproduce": [
            "<WORKSPACE>/.venv_research/bin/python research/.p84_track_c/p84c_equity.py",
            "LD_LIBRARY_PATH=<WORKSPACE>/.venv_research/lib <WORKSPACE>/.venv_research/bin/python research/.p84_track_c/p84c_ab_receipt.py",
            "<WORKSPACE>/.venv_research/bin/python research/.p84_track_c/p84c_parquet_accounting.py",
            "LD_LIBRARY_PATH=<WORKSPACE>/.venv_research/lib <WORKSPACE>/.venv_research/bin/python research/.p84_track_c/p84c_model_combined.py",
            "TZ=Asia/Seoul python3 research/daily_report_generator.py --cutoff \"2026-11-24 04:00\" "
            "--absorb-dir research/.p84_track_c/artifacts/dryrun --out-md research/.p84_track_c/artifacts/dryrun/preview.md "
            "--out-json research/.p84_track_c/artifacts/dryrun/preview.json",
            "python3 research/.p84_track_c/p84c_verify.py",
        ],
        "boundaries": {
            "telegram_real_send": 0, "telegram_mock_send": 1,
            "scheduled_action_changes": 0, "strategy_files_changed": 0,
            "live_db_write": 0, "real_trading": 0,
        },
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(json.dumps({k: out[k] for k in ("total", "passed", "failed", "verdict")}, ensure_ascii=False))
    for t in tests:
        print(("PASS" if t["ok"] else "FAIL"), t["id"], t["name"], "|", t["detail"][:140])
    return 0 if out["verdict"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
