#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p42_verify_all.py — 42차 회귀 검증(트랙1): P0-A/P0-B · P0-C · P1-A · P1-B · P1-C.

원칙
  · 각 항목은 **이미 실측한 산출물**(JSON)과 **지금 다시 계산한 값**을 함께 본다.
  · PASS 는 "그 수치가 요구대로 존재하고, 요구한 의미대로 계산됐다"는 뜻이다(전략 성과의 우열과 무관).
  · 실패는 숨기지 않는다: `fail` 목록과 사유를 그대로 남긴다.

사용
  python3 research/p42_verify_all.py --json research/test_results/verify_42nd_infra_20261121.json
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
SUMS = RES / "evaluation_summaries"
TESTS = RES / "test_results"
KST_H = 9


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


class Checker:
    def __init__(self):
        self.items = []

    def ck(self, group, name, ok, detail=None):
        self.items.append(dict(group=group, check=name, result=("PASS" if ok else "FAIL"),
                               detail=detail))
        return ok

    def summary(self):
        by = {}
        for it in self.items:
            g = by.setdefault(it["group"], dict(n=0, passed=0, failed=0))
            g["n"] += 1
            g["passed" if it["result"] == "PASS" else "failed"] += 1
        total = len(self.items)
        passed = sum(1 for i in self.items if i["result"] == "PASS")
        return dict(total=total, passed=passed, failed=total - passed,
                    all_pass=(passed == total), by_group=by,
                    fails=[i for i in self.items if i["result"] == "FAIL"])


def run_rotation_metrics():
    out = TESTS / "p42_rotation_metrics_recheck.json"
    p = subprocess.run([sys.executable, str(RES / "p41_rotation_24h_report.py"), "--json", str(out),
                        "--quiet"], capture_output=True, text=True, timeout=120)
    return load(out) or {}, (p.stderr or "")[-200:]


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default=str(TESTS / "verify_42nd_infra_20261121.json"))
    a = ap.parse_args(argv)
    c = Checker()
    t0 = time.time()

    # ══════════ P0-A / P0-B — 정규 회차 지표 정정 + 10개 지표
    rot, err = run_rotation_metrics()
    m42 = rot.get("metrics_42") or {}
    rates = rot.get("rates") or {}
    sched = rot.get("scheduled") or {}
    need10 = ["scheduled_expected", "scheduled_started", "scheduled_completed_ok", "scheduled_partial",
              "scheduled_error", "checkpoint_saved", "deferred_resumed", "deferred_dropped",
              "timeout_no_json", "maximum_pending_age"]
    c.ck("P0-A", "24h 집계기 실행(무과금·AI 0회)", bool(rot), rot.get("generated_at"))
    c.ck("P0-A", "42차 10개 지표가 모두 존재", all(k in m42 for k in need10),
         [k for k in need10 if k not in m42] or "all present")
    c.ck("P0-A", "24h 미도달을 정직하게 표기", (rot.get("window") or {}).get("reached_24h") is False,
         (rot.get("window") or {}).get("note"))
    legacy = rates.get("error_ratio_legacy_checkpoint")
    fixed = rates.get("error_ratio")
    c.ck("P0-A", "error_ratio 코드 원인 규명·수정(옛 0 vs 새 값)",
         (legacy == 0) and isinstance(fixed, (int, float)) and fixed > 0,
         dict(legacy_checkpoint_based=legacy, fixed_run_status_based=fixed,
              run_status_dist=sched.get("run_status"), checkpoint_dist=sched.get("checkpoint_status")))
    pops = m42.get("populations") or {}
    c.ck("P0-B", "run_status·checkpoint_status 를 서로 다른 모집단으로 명시",
         bool(pops.get("run_status")) and bool(pops.get("checkpoint_status"))
         and pops["run_status"]["denominator"] != pops["checkpoint_status"]["denominator"],
         dict(run=pops.get("run_status", {}).get("denominator"),
              ckpt=pops.get("checkpoint_status", {}).get("denominator")))
    pn = (m42.get("partial_next_completion_rate") or {})
    c.ck("P0-B", "부분 체크포인트 다음 정규 회차 완료율 산출", pn.get("rate") is not None,
         dict(n=pn.get("n"), rate=pn.get("rate"), detail=pn.get("detail")))
    c.ck("P0-B", "deferred 이어받기(회차·단계) 실측", "deferred_steps_resumed" in m42,
         dict(rounds=m42.get("deferred_rounds"), steps=f"{m42.get('deferred_steps_resumed')}/{m42.get('deferred_steps_total')}"))
    c.ck("P0-B", "TTL 6h 만료 폐기·superseded 수 산출",
         "ttl_expired_drops" in m42 and isinstance(m42.get("superseded"), dict),
         dict(ttl=m42.get("ttl_expired_drops"), superseded=m42.get("superseded")))
    c.ck("P0-B", "재개 후 원장 중복 여부(고유키 기준, post-fix)",
         (m42.get("ledger_duplicates") or {}).get("all_unique_post_fix") is True,
         {k: (v.get("dupes") if isinstance(v, dict) else v)
          for k, v in (m42.get("ledger_duplicates") or {}).items() if isinstance(v, dict)})
    c.ck("P0-B", "legacy 중복(41차 이전 링크)을 따로 셈", (m42.get("ledger_duplicates") or {}).get(
        "rotation_failure_links", {}).get("post_fix", {}).get("legacy_rows") is not None,
         (m42.get("ledger_duplicates") or {}).get("rotation_failure_links", {}).get("post_fix"))
    c.ck("P0-A", "정규 회차 실측이 테스트 회차와 분리됨",
         "scheduled" in (rot.get("by_origin") or {}),
         rot.get("by_origin"))

    # ══════════ P0-C — 미국 큐 시간순 워크포워드
    wf = load(SUMS / "p42_us_walkforward_20261121.json") or {}
    res = wf.get("results") or {}
    c.ck("P0-C", "워크포워드 산출물 존재", bool(res), (wf.get("window") or {}).get("since"))
    need10c = ["events_total_eligible", "events_after_window_start", "events_pre_captured",
               "lead_capture_rate", "first_detection_delay", "api", "symbol_max_gap",
               "events_unevaluable", "research60_freshness", "pool_coverage"]
    c.ck("P0-C", "42차 10개 지표가 4개 정책 모두에 존재",
         all(all(k in v for k in need10c) for v in res.values()) and set(res) == {"A", "B", "C", "BC"},
         {k: [x for x in need10c if x not in v] for k, v in res.items()})
    c.ck("P0-C", "매 시점 과거 수신분만 사용(누출 0 설계 명시)",
         "누출" in (wf.get("design", {}).get("no_leakage") or "") and
         "엄격" in (wf.get("design", {}).get("pre_capture") or ""),
         wf.get("design", {}).get("no_leakage"))
    c.ck("P0-C", "상위 k 포함을 사전포착으로 세지 않음(감지=방문 시각)",
         "상위 k" in (wf.get("design", {}).get("pre_capture") or "")
         and "fetch" in (wf.get("design", {}).get("detection") or ""),
         wf.get("design", {}).get("detection"))
    lead = [v["lead_capture_rate"] for v in res.values()]
    c.ck("P0-C", "5·10·15·30분 선행포착률 산출", all(set(l) == {"5m", "10m", "15m", "30m"} for l in lead),
         lead)
    c.ck("P0-C", "정책별 동일 요청 예산", (wf.get("budget") or {}).get("req_per_round") is not None,
         wf.get("budget"))
    api = {k: v["api"] for k, v in res.items()}
    c.ck("P0-C", "API 요청·바이트·실행시간 산출", all(a.get("requests") and a.get("bytes_total")
                                                 and a.get("runtime_s") for a in api.values()),
         {k: dict(req=a["req_per_round"], sec=a["runtime_per_round_s"]) for k, a in api.items()})
    mc = wf.get("model_check") or {}
    c.ck("P0-C", "방문 모델을 실제 수신 기록과 대조(검증)",
         (mc.get("sim_visit_to_nearest_real_receipt") or {}).get("n", 0) > 0,
         mc)
    c.ck("P0-C", "spark 감시 채널(안 B) 결과를 차트 채널과 분리 표기",
         bool(wf.get("results_watch_channel")),
         {k: (v.get("pre_capture_rate"), v.get("first_detection_delay", {}).get("median_s"))
          for k, v in (wf.get("results_watch_channel") or {}).items()})
    c.ck("P0-C", "실측 vs 시뮬레이션 구분", bool(wf.get("measured")) and bool(wf.get("design", {}).get("simulated")),
         wf.get("design", {}).get("simulated"))

    # ══════════ P1-A — SQLite 진단·메모리
    sp = load(TESTS / "p42_sqlite_probe.json") or {}
    c.ck("P1-A", "임시파일 실제 생성 테스트 수행(격리)", bool((sp.get("temp_probe") or {}).get("cases")),
         (sp.get("temp_probe") or {}).get("verdict"))
    ca = (sp.get("diag_cantopen") or {}).get("verdict") or {}
    c.ck("P1-A", "CANTOPEN 확장 코드·연결 순서 수집", ca.get("errorcode") == 14 and ca.get("connect_order_present"),
         ca)
    bu = (sp.get("diag_busy") or {}).get("verdict") or {}
    c.ck("P1-A", "동시 프로세스·POSIX 잠금 정보 수집", bu.get("is_busy") and bu.get("posix_locks"), bu)
    tm = sp.get("temp_store_memory") or {}
    c.ck("P1-A", "temp_store=MEMORY 최대 메모리 추정·OOM 위험 실측",
         (tm.get("panel_all_rows") or {}).get("delta_mem_kb") is not None and tm.get("oom_risk"),
         dict(dev=tm.get("dev_rows", {}).get("delta_mem_kb"),
              all_rows=tm.get("panel_all_rows", {}).get("delta_mem_kb"),
              risk=tm.get("oom_risk"), est=tm.get("estimation")))

    # ══════════ P1-B — KR·US 입력 지문
    fp = load(TESTS / "p42_fingerprint_kr_us.json") or {}
    prod = fp.get("prod") or {}
    c.ck("P1-B", "운영 원장 UP 지문 기준값 존재", (prod.get("UP") or {}).get("input_digest_present") is True,
         (prod.get("UP") or {}).get("input_digest_rows"))
    c.ck("P1-B", "운영 원장 KR·US 지문 유무를 사실대로 기록",
         (prod.get("KR") or {}).get("input_digest_present") is not None
         and (prod.get("US") or {}).get("input_digest_present") is not None,
         dict(KR=(prod.get("KR") or {}).get("input_digest_present"),
              US=(prod.get("US") or {}).get("input_digest_present"),
              note="없으면 없는 이유(배포 이후 평가 완료 rotate 회차 없음)를 함께 적는다"))
    iso = fp.get("isolated") or {}
    for m in ("KR", "US"):
        v = (iso.get(m) or {}).get("VERDICT") or {}
        c.ck("P1-B", f"{m} 격리: 지문 생성·새 run_key·재평가·Layer2·DEV밖 불변",
             bool(v.get("all_pass")), v)
        st = (iso.get(m) or {}).get("steps") or []
        ev = [x for x in st if x.get("step", "").startswith("rotate#3")]
        c.ck("P1-B", f"{m} DEV 변경 후 272 격자 재평가 실측",
             any((x.get("after", {}).get("rotation") or {}).get("tested") == 272 for x in ev),
             [(x.get("after", {}).get("rotation") or {}).get("tested") for x in ev])

    # ══════════ P1-C — 모니터 시각 분리
    sys.path.insert(0, str(RES))
    import monitor_research_20261120 as M  # noqa: E402
    split = {m: M.timestamp_split(m, legacy=None) for m in ("upbit", "kr", "us")}
    need = ["last_collect_success", "last_ingest_success", "last_eval_success",
            "last_generation_rotation", "last_partial_checkpoint", "last_error", "last_error_recovery",
            "last_new_hypothesis_validation"]
    c.ck("P1-C", "시각 분리 필드가 3시장 모두 존재",
         all(all(k in split[m] for k in need) for m in split), {m: list(split[m].keys()) for m in split})
    up = split["upbit"]
    c.ck("P1-C", "UP 06:38 정상 회차가 last_ingest_success 에 반영(04:37 과 구분)",
         (up.get("last_ingest_success") or "") > "2026-11-21 06:38",
         dict(last_ingest=up.get("last_ingest_success"),
              last_generation=up.get("last_generation_rotation"),
              last_eval=up.get("last_eval_success")))
    c.ck("P1-C", "오류→복구 시각 분리(06:08 오류, 이후 정상)",
         bool(up.get("last_error_recovery")) and (up.get("last_error") or "") <= (up.get("last_error_recovery") or ""),
         dict(last_error=up.get("last_error"), recovered=up.get("last_error_recovery")))
    c.ck("P1-C", "no_new_data 를 새 가설 검증 성공으로 세지 않음",
         up.get("last_new_hypothesis_validation") != up.get("last_eval_success")
         and (up.get("no_new_data_rounds_not_counted") or 0) > 0,
         dict(last_new_hypothesis_validation=up.get("last_new_hypothesis_validation"),
              no_new_data_rounds=up.get("no_new_data_rounds_not_counted"),
              semantics=(up.get("timestamp_semantics") or {}).get("last_new_hypothesis_validation")))
    sem = up.get("timestamp_semantics") or {}
    c.ck("P1-C", "분리 필드의 의미가 코드·문서에 정의됨", len(sem) >= 8, len(sem))
    # 기존 계약(하위 호환): last_success 필드는 그대로 남아야 한다
    try:
        u = M.up_research()
        c.ck("P1-C", "기존 대시보드 계약 호환(last_success 유지)", "last_success" in u,
             dict(last_success=u.get("last_success"), meaning=u.get("last_success_meaning")))
    except Exception as exc:  # noqa: BLE001
        c.ck("P1-C", "기존 대시보드 계약 호환(last_success 유지)", False, type(exc).__name__)

    summ = c.summary()
    doc = dict(version="verify_42nd_infra/1.0.0", generated_at=time.strftime("%Y-%m-%d %H:%M:%S"),
               scope="42차 트랙1 — P0-A/P0-B(정규지표) · P0-C(US 워크포워드 Q1) · P1-A(진단) · P1-B(지문) · P1-C(시각정합)",
               summary=summ, items=c.items,
               artifacts=dict(rotation_metrics="research/evaluation_summaries/p42_rotation_metrics_20261121.json",
                              us_walkforward="research/evaluation_summaries/p42_us_walkforward_20261121.json",
                              sqlite_probe="research/test_results/p42_sqlite_probe.json",
                              fingerprint="research/test_results/p42_fingerprint_kr_us.json"),
               elapsed_s=round(time.time() - t0, 1),
               note=("PASS 는 요구 지표가 요구된 의미로 존재·계산됨을 뜻한다. 전략 성과·승격 판단은 별개다. "
                     "24시간 무인 운영은 아직 24h 미도달(실제 경과만 기록)."))
    Path(a.json).parent.mkdir(parents=True, exist_ok=True)
    Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps(summ, ensure_ascii=False, indent=1))
    print("saved", a.json)
    return 0 if summ["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
