#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p42_build_backdata.py — 42차 트랙1 보고서 백데이터(JSON) 생성.

보고서에 적은 수치를 **산출물 파일에서 직접 읽어** 채운다(손으로 옮겨 적지 않는다).
  · p42_rotation_metrics_20261121.json   (P0-A/P0-B)
  · p42_us_walkforward_20261121.json     (P0-C)
  · p42_sqlite_probe.json                (P1-A)
  · p42_fingerprint_kr_us.json           (P1-B)
  · verify_42nd_infra_20261121.json      (회귀)
  · monitor split (P1-C) — 실시간 재계산
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
SUMS = RES / "evaluation_summaries"
TESTS = RES / "test_results"
sys.path.insert(0, str(RES))


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def main():
    rot = load(SUMS / "p42_rotation_metrics_20261121.json") or {}
    wf = load(SUMS / "p42_us_walkforward_20261121.json") or {}
    sp = load(TESTS / "p42_sqlite_probe.json") or {}
    fp = load(TESTS / "p42_fingerprint_kr_us.json") or {}
    ver = load(TESTS / "verify_42nd_infra_20261121.json") or {}
    import monitor_research_20261120 as M
    mon = {m: {k: v for k, v in M.timestamp_split(m).items() if k != "timestamp_semantics"}
           for m in ("upbit", "kr", "us")}

    m42 = rot.get("metrics_42") or {}
    doc = dict(
        version="gpt_42nd_infra/1.0.0",
        generated_at=time.strftime("%Y-%m-%d %H:%M:%S KST"),
        scope="42차 트랙1 — P0-A·P0-B(정규 회차 지표) / P0-C(미국 큐 Q1 워크포워드) / P1-A(SQLite 진단·메모리) / P1-B(KR·US 지문) / P1-C(모니터 시각 분리)",
        regression=dict(path="research/test_results/verify_42nd_infra_20261121.json",
                        summary=(ver.get("summary") or {}).get("summary") or ver.get("summary")),
        P0_A_B=dict(
            window=rot.get("window"), scheduled=rot.get("scheduled"), rates=rot.get("rates"),
            metrics_42=m42,
            by_origin=rot.get("by_origin"),
            other_markets=rot.get("scheduled_other_markets"),
            code_cause=dict(
                bug="error_ratio 를 checkpoint_status=='error' 로 계산했는데, 엔진이 error 로 끝난 회차는 unfinished → partial_checkpoint 로 기록된다. main() 예외 경로는 rotation_runs 행을 남기지 않는다.",
                evidence=dict(legacy_checkpoint_based_error_ratio=(rot.get("rates") or {}).get("error_ratio_legacy_checkpoint"),
                              fixed_run_status_error_ratio=(rot.get("rates") or {}).get("error_ratio"),
                              run_status_dist=(rot.get("scheduled") or {}).get("run_status"),
                              checkpoint_dist=(rot.get("scheduled") or {}).get("checkpoint_status")),
                fix="모집단 분리(run_status 5종 / checkpoint_status 3종) + 옛 키 하위 호환 유지 + error_ratio 의미를 run_status 기준으로 정정"),
            populations=m42.get("populations")),
        P0_C=dict(
            window=wf.get("window"), budget=wf.get("budget"), design=wf.get("design"),
            measured=wf.get("measured"), collection_lag=wf.get("collection_lag"),
            model_check=wf.get("model_check"), results=wf.get("results"),
            results_watch_channel=wf.get("results_watch_channel"),
            comparison={
                "pre_capture_rate": {k: v.get("pre_capture_rate") for k, v in (wf.get("results") or {}).items()},
                "median_first_detection_delay_s": {k: (v.get("first_detection_delay") or {}).get("median_s")
                                                   for k, v in (wf.get("results") or {}).items()},
                "full_cycle_min": {k: (v.get("pool_coverage") or {}).get("full_cycle_min")
                                   for k, v in (wf.get("results") or {}).items()},
                "watch_channel_pre_capture_rate": {k: v.get("pre_capture_rate")
                                                   for k, v in (wf.get("results_watch_channel") or {}).items()},
            },
            caveats=wf.get("caveats")),
        P1_A=dict(temp_probe=sp.get("temp_probe"), temp_store_memory=sp.get("temp_store_memory"),
                  diag_cantopen=(sp.get("diag_cantopen") or {}).get("verdict"),
                  diag_busy=(sp.get("diag_busy") or {}).get("verdict"),
                  mem_available_kb=sp.get("mem_available_kb"), mem_total_kb=sp.get("mem_total_kb")),
        P1_B=dict(prod=fp.get("prod"), isolated={m: dict(VERDICT=(fp.get("isolated", {}).get(m) or {}).get("VERDICT"),
                                                          baseline=(fp.get("isolated", {}).get(m) or {}).get("baseline"),
                                                          layer2_detail=(fp.get("isolated", {}).get(m) or {}).get("layer2_detail"),
                                                          out_of_dev=(fp.get("isolated", {}).get(m) or {}).get("out_of_dev_backfill"),
                                                          out_of_dev_rule=(fp.get("isolated", {}).get(m) or {}).get("out_of_dev_rule"),
                                                          dev_range=(fp.get("isolated", {}).get(m) or {}).get("dev_range"))
                                             for m in ("KR", "US")}),
        P1_C=dict(timestamps=mon,
                  semantics=(M.timestamp_split("upbit").get("timestamp_semantics")),
                  diagnosis=dict(
                      cause="up_research 의 last_success = research_generations.created_at(마지막 새 세대 등록). 06:38 정규 회차는 no_new_data 로 적재·정상 완료했지만 새 세대가 없어 값이 04:37 에 멈췄다.",
                      fix="last_collect/ingest/eval/generation/partial_checkpoint/error/recovery/new_hypothesis_validation 로 분리(기존 last_success 유지)",
                      no_new_data_rule="no_new_data 는 적재 성공이지만 새 가설 검증 성공이 아니다 → last_eval_success·last_new_hypothesis_validation 에 들어가지 않는다")),
        artifacts={
            "report": "research/reports/gpt_42nd_infra_report_20261121.md",
            "backdata": "research/evaluation_summaries/gpt_42nd_infra_20261121.json",
            "regression": "research/test_results/verify_42nd_infra_20261121.json",
            "rotation_metrics": "research/evaluation_summaries/p42_rotation_metrics_20261121.json",
            "us_walkforward": "research/evaluation_summaries/p42_us_walkforward_20261121.json",
            "sqlite_probe": "research/test_results/p42_sqlite_probe.json",
            "fingerprint": "research/test_results/p42_fingerprint_kr_us.json",
        },
    )
    out = SUMS / "gpt_42nd_infra_20261121.json"
    out.write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print("saved", out.relative_to(WS))
    return 0


if __name__ == "__main__":
    sys.exit(main())
