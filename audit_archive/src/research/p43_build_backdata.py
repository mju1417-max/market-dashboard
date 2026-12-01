#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p43_build_backdata.py — 43차 보고서 백데이터(JSON) 생성.

원천 파일(모두 이 실행의 실측 산출물)
  · research/evaluation_summaries/p43_rotation_metrics_20261121.json   (P0-A 집계기 실행 결과)
  · research/test_results/p43_us_l2_complete.json                      (P0-B US Layer 2 완주)
  · research/evaluation_summaries/p43_us_queue_q2_20261121.json        (P0-C/D 시뮬레이션)
  · research/evaluation_summaries/p43_us_queue_shift{150,300,450}.json (위상 민감도)
  · research/.p43_mem/state.json                                       (P1-A 메모리 실측)
  · research/test_results/p43_split_pipeline.json                      (P1-B/C 4단계 분리)

사용
  python3 research/p43_build_backdata.py --json research/evaluation_summaries/gpt_43rd_infra_20261121.json
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import statistics
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
KST = _dt.timezone(_dt.timedelta(hours=9))


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def kb(v):
    return round(v / 1024.0, 1) if isinstance(v, (int, float)) else None


def memory_summary():
    st = load(RES / ".p43_mem" / "state.json", {}) or {}
    ph = st.get("phases") or {}

    def one(name):
        p = ph.get(name) or {}
        s = p.get("sample") or {}
        return dict(at=s.get("at"), seconds=p.get("seconds"),
                    host_total_kb=(p.get("meminfo") or {}).get("total_kb"),
                    host_used_peak_kb=s.get("host_used_kb"),
                    host_used_median_kb=s.get("host_used_median_kb"),
                    host_avail_min_kb=s.get("host_avail_min_kb"),
                    child_rss_peak_kb=s.get("child_rss_kb"),
                    research_rss_peak_kb=s.get("research_rss_kb"),
                    collector_rss_peak_kb=s.get("collector_rss_kb"),
                    collector_process_visible=s.get("collector_seen"),
                    samples=s.get("samples"))

    base = one("baseline")
    base["cgroup"] = (ph.get("baseline") or {}).get("cgroup")
    base["namespace"] = (ph.get("baseline") or {}).get("namespace")
    col = one("collector")
    col["round_in_window"] = (ph.get("collector") or {}).get("collector_round")
    rs = one("research")
    conc = one("concurrent")
    conc["round_in_window"] = (ph.get("concurrent") or {}).get("collector_round")
    conc["overlap"] = (ph.get("concurrent") or {}).get("overlap")

    def delta(x, ref):
        try:
            return x - ref
        except Exception:
            return None

    ref = base.get("host_used_median_kb") or 0
    out = dict(
        host=dict(total_kb=base.get("host_total_kb"), total_gb=round(base["host_total_kb"] / 1048576, 2),
                  swap="0 (swap 없음)"),
        cgroup=base.get("cgroup"),
        namespace=base.get("namespace"),
        baseline=base,
        collector_alone=dict(col,
                             host_delta_vs_baseline_kb=delta(col.get("host_used_peak_kb"), ref),
                             note=("수집기 프로세스는 이 PID 네임스페이스에서 보이지 않는다(collector_process_visible=false). "
                                   "따라서 수집기의 몫은 호스트 사용량 델타로만 추정되며, 병렬 작업(다른 연구 태스크)이 "
                                   "같은 호스트를 쓰므로 **상한**이다.")),
        research_alone=dict(rs, host_delta_vs_baseline_kb=delta(rs.get("host_used_peak_kb"), ref),
                            note="연구 단독: 272 격자 재평가를 격리 DB 에서 실제로 돌리며 샘플링. child_rss = 그 프로세스의 피크."),
        concurrent=dict(conc,
                        host_delta_vs_baseline_kb=delta(conc.get("host_used_peak_kb"), ref),
                        research_share_kb=conc.get("child_rss_peak_kb"),
                        residual_after_research_kb=delta(conc.get("host_used_peak_kb"),
                                                         (ref or 0) + (conc.get("child_rss_peak_kb") or 0)),
                        note=("동시 실행: 수집기 회차(meta.last_started_run_at)가 측정 창 안에서 실제로 시작됐다. "
                              "호스트 델타는 캐시 회수 때문에 RSS 합과 1:1로 더해지지 않는다 — 그래서 "
                              "**동시 실행 피크(가용 최소)** 를 판단 근거로 쓴다.")),
    )
    # 판단
    tot = base.get("host_total_kb") or 1
    out["verdict"] = dict(
        container_limit="파일로 확인 불가 — /sys/fs/cgroup 미마운트(없음). 호스트 MemTotal 이 실효 상한(swap 없음).",
        current_used_gb=round((base.get("host_used_median_kb") or 0) / 1048576, 2),
        research_peak_mb=round((rs.get("child_rss_peak_kb") or 0) / 1024, 1),
        concurrent_peak_gb=round((conc.get("host_used_peak_kb") or 0) / 1048576, 2),
        concurrent_peak_share=round((conc.get("host_used_peak_kb") or 0) / tot, 4),
        min_available_mb=round((conc.get("host_avail_min_kb") or 0) / 1024, 1),
        oom_risk=("낮음 — 동시 실행 피크 %.2fGB / %.2fGB, 최소 가용 %.0fMB"
                  % ((conc.get("host_used_peak_kb") or 0) / 1048576, tot / 1048576,
                     (conc.get("host_avail_min_kb") or 0) / 1024)),
        caveat=("측정 중 다른 연구 태스크(3건)가 같은 호스트에서 돌고 있었다. 호스트 델타에는 그들의 메모리가 섞인다. "
                "수집기 프로세스는 별도 PID 네임스페이스라 직접 RSS 조회가 불가하다."),
    )
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default=str(RES / "evaluation_summaries" / "gpt_43rd_infra_20261121.json"))
    a = ap.parse_args(argv)
    rot = load(RES / "evaluation_summaries" / "p43_rotation_metrics_20261121.json", {}) or {}
    l2 = load(RES / "test_results" / "p43_us_l2_complete.json", {}) or {}
    q2 = load(RES / "evaluation_summaries" / "p43_us_queue_q2_20261121.json", {}) or {}
    shifts = {s: load(RES / "evaluation_summaries" / ("p43_us_queue_shift%d.json" % s), {}) or {}
              for s in (150, 300, 450)}
    split = load(RES / "test_results" / "p43_split_pipeline.json", {}) or {}
    q1r = load(RES / "evaluation_summaries" / "p43_us_queue_q1_recheck_20261121.json", {}) or {}
    q2r = load(RES / "evaluation_summaries" / "p43_us_queue_q2_recheck_20261121.json", {}) or {}
    mem = memory_summary()

    m43 = (rot.get("metrics_43") or {})
    ca = m43.get("carryover") or {}

    p0a = dict(
        window=rot.get("window"), generated_at=rot.get("generated_at"),
        version=rot.get("version"),
        round_table=dict(
            rounds=(rot.get("scheduled") or {}).get("rounds"),
            expected=(rot.get("scheduled") or {}).get("expected_rounds"),
            run_status=(rot.get("scheduled") or {}).get("run_status"),
            checkpoint_status=(rot.get("scheduled") or {}).get("checkpoint_status"),
            first=(rot.get("scheduled") or {}).get("first"), last=(rot.get("scheduled") or {}).get("last")),
        recovery_vs_resume=ca,
        timestamps=m43.get("timestamps"),
        deferred_vs_pending=m43.get("deferred_vs_pending"),
        failure_links=m43.get("failure_links"),
        honest_24h=m43.get("honest_24h"),
        no_new_data_is_not_success=m43.get("no_new_data_is_not_success"),
        populations=m43.get("populations_split"),
        old_mixed_metric=((rot.get("metrics_42") or {}).get("partial_next_completion_rate")),
        rates_42=rot.get("rates"),
        raw_metrics_42=rot.get("metrics_42"),
    )
    p0b = dict(verdict=l2.get("verdict"), prod_reality=l2.get("prod_reality"),
               setup=l2.get("setup"), layer2_attempts=[dict(try_no=t["try_no"], budget=t["budget"],
                                                             status=t["out"].get("status"),
                                                             tested=t["out"].get("tested"),
                                                             sec=t["out"].get("sec"))
                                                        for t in (l2.get("layer2") or {}).get("attempts") or []],
               other=l2.get("attempts_other"), elapsed_s=l2.get("elapsed_s"))
    p0c = dict(checks=q2.get("checks"), hot=q2.get("p0c", {}).get("hot_availability"),
               c_score=q2.get("p0c", {}).get("c_score_no_leak"),
               visit_vs_receipt=q2.get("p0c", {}).get("visit_vs_receipt"),
               A_vs_C=q2.get("p0c", {}).get("events_A_vs_C"),
               watch_candidates=q2.get("p0c", {}).get("watch_candidates"),
               false_alarms=q2.get("p0c", {}).get("false_alarms"),
               economics=q2.get("p0c", {}).get("economics"),
               equal_budget=q2.get("p0c", {}).get("equal_budget"),
               spark_fields=q2.get("spark_fields"))
    p0d = dict(compare=q2.get("p0d", {}).get("compare"),
               chart_verify_lag=q2.get("p0d", {}).get("chart_verify_lag"),
               budget_sensitivity=q2.get("p0d", {}).get("budget_sensitivity"),
               variants=q2.get("p0d", {}).get("variants"))
    phase_band = {}
    for pol in ("A", "C", "D70"):
        vals = []
        if q2.get("results", {}).get(pol):
            vals.append(q2["results"][pol]["events_pre_captured"])
        for s, d in shifts.items():
            r = (d.get("results") or {}).get(pol)
            if r:
                vals.append(r["events_pre_captured"])
        phase_band[pol] = dict(values=vals, min=(min(vals) if vals else None),
                               max=(max(vals) if vals else None),
                               note="라운드 시작 위상(0/+150/+300/+450초) 및 실행 시점에 따른 사전포착 건수 변동")

    doc = dict(
        version="gpt_43rd_infra/1.0.0",
        generated_at=_dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST"),
        title="43차 보완: P0-A(정규지표 7항목) · P0-B(US L2 272 완주) · P0-C(9항목) · P0-D(A+Spark) · P1-A(메모리) · P1-B/C(4단계 분리·시간순 편입)",
        p0c_cross_check=dict(
            note=("같은 3일 창(09:48~09:43)에서 42차 평가기(q1)와 43차 평가기(q2)를 나란히 돌려 구현 차이를 통제했다. "
                  "A 는 두 구현이 완전히 일치하고, C 는 누출 수정 때문에 1건 다르다."),
            window=dict(q1=(q1r.get("window") or {}).get("since"), q2=(q2r.get("window") or {}).get("since")),
            q1={k: (v.get("events_pre_captured"), v.get("pre_capture_rate")) for k, v in (q1r.get("results") or {}).items()},
            q2={k: (v.get("events_pre_captured"), v.get("pre_capture_rate")) for k, v in (q2r.get("results") or {}).items()},
            A_identical=(((q1r.get("results") or {}).get("A") or {}).get("events_pre_captured") ==
                         ((q2r.get("results") or {}).get("A") or {}).get("events_pre_captured")),
            C_diff=(((q2r.get("results") or {}).get("C") or {}).get("events_pre_captured", 0) -
                    ((q1r.get("results") or {}).get("C") or {}).get("events_pre_captured", 0)),
            C_diff_cause="q1 은 미방문 종목 점수를 0열(미래)로 clip, q2 는 −9(관측 없음) — 이 수정의 영향 1건"),
        boundary=dict(
            prod_ledger="scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db — mode=ro 읽기만",
            isolated_dirs=["research/.p43usl2", "research/.p43split", "research/.p43_mem"],
            unchanged=["US 수집 예산 38초", "Hot 상한(HOT_MAX 70)", "FETCH_CAP 250", "풀 1,500",
                       "회차 예산 24초", "generation_rotation.py 코드", "auto_researcher.py 코드"],
            simulation_only=["P0-C", "P0-D"]),
        p0a=p0a, p0b=p0b, p0c=p0c, p0d=p0d, p1a=mem, p1bc=split,
        p0c_phase_sensitivity=phase_band,
        sources=dict(rotation="research/evaluation_summaries/p43_rotation_metrics_20261121.json",
                     us_l2="research/test_results/p43_us_l2_complete.json",
                     queue="research/evaluation_summaries/p43_us_queue_q2_20261121.json",
                     memory="research/.p43_mem/state.json",
                     split="research/test_results/p43_split_pipeline.json"),
    )
    Path(a.json).parent.mkdir(parents=True, exist_ok=True)
    Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print("saved", a.json)
    print("p0a recovery/resume:", ca.get("error_recovery", {}).get("recovered"), ca.get("deferred_resume", {}).get("steps_resumed"))
    print("p0b:", p0b["verdict"].get("l2_status"), p0b["verdict"].get("l2_tested"))
    print("p1a:", mem["verdict"])
    return 0


if __name__ == "__main__":
    import sys
    sys.exit(main())
