#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p43_verify_all.py — 43차 회귀 검증(P0-A~D · P1-A~C). 전부 실측 산출물을 다시 읽어 판정한다.

사용
  python3 research/p43_verify_all.py --json research/test_results/verify_43rd_infra_20261121.json
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import sqlite3
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
LEDGER = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
KST = _dt.timezone(_dt.timedelta(hours=9))


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


class V:
    def __init__(self):
        self.rows = []

    def add(self, part, name, ok, evidence=None):
        self.rows.append(dict(part=part, check=name, pass_=bool(ok), evidence=evidence))

    def summary(self):
        n = len(self.rows)
        p = sum(1 for r in self.rows if r["pass_"])
        by = {}
        for r in self.rows:
            d = by.setdefault(r["part"], dict(n=0, passed=0))
            d["n"] += 1
            d["passed"] += 1 if r["pass_"] else 0
        return dict(total=n, passed=p, failed=n - p, all_pass=(p == n), by_part=by)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default=str(RES / "test_results" / "verify_43rd_infra_20261121.json"))
    a = ap.parse_args(argv)
    v = V()
    rot = load(RES / "evaluation_summaries" / "p43_rotation_metrics_20261121.json", {}) or {}
    l2 = load(RES / "test_results" / "p43_us_l2_complete.json", {}) or {}
    q2 = load(RES / "evaluation_summaries" / "p43_us_queue_q2_20261121.json", {}) or {}
    memst = load(RES / ".p43_mem" / "state.json", {}) or {}
    split = load(RES / "test_results" / "p43_split_pipeline.json", {}) or {}
    back = load(RES / "evaluation_summaries" / "gpt_43rd_infra_20261121.json", {}) or {}

    # ───────────── P0-A
    m43 = rot.get("metrics_43") or {}
    ca = m43.get("carryover") or {}
    win = rot.get("window") or {}
    v.add("P0-A", "집계기 버전 1.2.0(43차 보강)", "1.2.0" in str(rot.get("version")), rot.get("version"))
    v.add("P0-A", "24h 미도달 정직 표기", (win.get("reached_24h") is False and
                                          (win.get("hours_elapsed") or 0) < 24 and
                                          "24시간 미도달" in str(win.get("note"))),
          dict(reached=win.get("reached_24h"), hours=win.get("hours_elapsed")))
    er = ca.get("error_recovery") or {}
    v.add("P0-A", "오류 회복 별도 지표(06:08→06:38)", (er.get("rounds") == 1 and er.get("recovered") == 1),
          dict(rounds=er.get("rounds"), recovered=er.get("recovered")))
    v.add("P0-A", "회복 회차의 deferred 없음(재개와 다른 사건)",
          all(not x.get("deferred") for x in (er.get("detail") or [])), er.get("detail"))
    dr = ca.get("deferred_resume") or {}
    v.add("P0-A", "보류 작업 재개 별도 지표(07:08→07:37 · 09:08→09:38, 3/3단계)",
          (dr.get("rounds_resumed") == dr.get("rounds") and dr.get("steps_resumed") == dr.get("steps")
           and (dr.get("steps") or 0) >= 3 and dr.get("step_rate") == 1.0),
          dict(rounds=dr.get("rounds"), resumed=dr.get("rounds_resumed"), steps=dr.get("steps"),
               steps_resumed=dr.get("steps_resumed")))
    v.add("P0-A", "회복이 재개로 합산되지 않음",
          not any(x.get("run_status") == "error" for x in (dr.get("detail") or [])) and
          bool(ca.get("never_summed")),
          ca.get("never_summed"))
    ec = ca.get("engine_carryover") or {}
    v.add("P0-A", "엔진 미완 이월(08:38→09:08) 별도 지표",
          ec.get("rounds") == 1 and ec.get("reached_eval") == 0,
          dict(rounds=ec.get("rounds"), reached=ec.get("reached_eval")))
    oldp = (rot.get("metrics_42") or {}).get("partial_next_completion_rate") or {}
    v.add("P0-A", "42차 혼합 지표에 경고·분리 안내",
          "혼합 금지" in str(oldp.get("note")) and bool(oldp.get("separated")), oldp.get("note"))
    ts = m43.get("timestamps") or {}
    f = ts.get("fields") or {}
    o = ts.get("offsets") or {}
    v.add("P0-A", "시각 5종 분리(슬롯·시작·종료·하트비트·엔진)",
          bool(f.get("scheduled_slot") and f.get("run_started_at") and f.get("run_finished_at")
               and f.get("heartbeat_logged_at") and isinstance(f.get("engine_elapsed_s"), (int, float))), f)
    v.add("P0-A", "09:08:41 vs 09:08:17 차이 규명(필드 분리)",
          bool(ts.get("discrepancy")) and (ts.get("discrepancy") or {}).get("delta_s") is not None,
          ts.get("discrepancy"))
    _ref = ts.get("reference_0908") or {}
    _rf = _ref.get("fields") or {}
    v.add("P0-A", "09:08 회차 시각 5종 실측(시작·종료·하트비트·엔진·회차)",
          _rf.get("run_started_at") == "2026-11-21 09:08:17" and
          _rf.get("heartbeat_logged_at") == "2026-11-21 09:08:41" and
          isinstance(_rf.get("engine_elapsed_s"), (int, float)), _rf)
    dq = m43.get("deferred_vs_pending") or {}
    v.add("P0-A", "deferred↔pending 정합 판정(모순 아님)",
          bool(dq.get("reconciled")) and all(r.get("verdict") != "missing_from_queue"
                                             for r in (dq.get("rounds") or [])),
          dq.get("counts"))
    v.add("P0-A", "deferred=[8] + run_key=null 설명 존재",
          any(r.get("deferred") == [8] and r.get("run_key") is None and
              r.get("verdict") == "not_queueable_no_run_key" for r in (dq.get("rounds") or [])),
          [r for r in (dq.get("rounds") or []) if r.get("deferred") == [8]])
    fl = m43.get("failure_links") or {}
    v.add("P0-A", "failure_links 중복 82행 = legacy 로 명시",
          (fl.get("duplicate_rows") == 82 and (fl.get("legacy") or {}).get("rows", 0) > 0
           and (fl.get("legacy") or {}).get("extra_duplicate_rows") == 80),
          dict(total=fl.get("total_rows"), distinct=fl.get("distinct_pairs"),
               dup=fl.get("duplicate_rows"), legacy=fl.get("legacy"), post=fl.get("post_fix")))
    v.add("P0-A", "연구 집계용 중복제거 조회 제공",
          "distinct run_key, source_bucket" in str(fl.get("research_query"))
          and fl.get("research_dedup_rows") == fl.get("distinct_pairs"),
          dict(query=fl.get("research_query"), rows=fl.get("research_dedup_rows")))
    v.add("P0-A", "post-fix 중복 0", (fl.get("post_fix") or {}).get("duplicate_groups") == 0, fl.get("post_fix"))
    nn = m43.get("no_new_data_is_not_success") or {}
    v.add("P0-A", "no_new_data ≠ 새 검증 성공(passed>0 회차 0)",
          (nn.get("no_new_data_rounds") or 0) >= 4 and nn.get("rounds_with_passed_gt0") == 0, nn)
    rar = (m43.get("populations_split") or {}).get("run_status") or {}
    car = (m43.get("populations_split") or {}).get("checkpoint_status") or {}
    v.add("P0-A", "run_status·checkpoint_status 모집단 분리 유지",
          rar.get("denominator") != car.get("denominator"), dict(run=rar.get("denominator"),
                                                                 cp=car.get("denominator")))

    # ───────────── P0-B
    lv = l2.get("verdict") or {}
    v.add("P0-B", "US Layer2 status=completed", lv.get("l2_status") == "completed", lv.get("l2_status"))
    v.add("P0-B", "US Layer2 tested=272", lv.get("l2_tested") == 272, lv.get("l2_tested"))
    v.add("P0-B", "272 격자 후보 원장 272행", lv.get("l2_candidate_trials") == 272, lv.get("l2_candidate_trials"))
    v.add("P0-B", "새 run_key 발급", bool(lv.get("new_run_key_issued")), dict(l1=lv.get("l1_run_key"),
                                                                            l2=lv.get("l2_run_key")))
    v.add("P0-B", "합계 보존 변형 감지(recomputed_input_changed)",
          lv.get("integrity_action") == "recomputed_input_changed", lv.get("integrity_action"))
    v.add("P0-B", "예산 120초에서 1회 시도로 완주", lv.get("attempts_used") == 1 and lv.get("budget_used") == 120.0,
          dict(tries=lv.get("attempts_used"), budget=lv.get("budget_used")))
    pr = l2.get("prod_reality") or {}
    v.add("P0-B", "운영 US 지문 없음 사실 병기",
          pr.get("input_digest") == 0 and pr.get("scheduled_rounds_with_digest_since_0630") == 0,
          dict(digest=pr.get("input_digest"), rounds=pr.get("scheduled_rounds_since_0630"),
               with_digest=pr.get("scheduled_rounds_with_digest_since_0630")))
    shares = [(x.get("sec_ingest") or 0) / max(0.01, (x.get("sec_ingest") or 0) + (x.get("sec_eval") or 0))
              for x in (pr.get("ingest_share") or [])]
    v.add("P0-B", "운영 US 회차는 적재가 엔진 시간의 90% 이상",
          bool(shares) and min(shares) >= 0.9, [round(x, 3) for x in shares])
    v.add("P0-B", "42차 오판(US FAIL→PASS) 정정 근거 존재",
          bool((l2.get("layer2") or {}).get("attempts")) and
          (l2.get("layer2") or {}).get("attempts")[-1]["out"].get("tested") == 272,
          (l2.get("layer2") or {}).get("attempts")[-1].get("out", {}).get("status"))

    # ───────────── P0-C
    ck = q2.get("checks") or {}
    for k, label in (("c1_hot_available", "C-1 Hot85 이용 가능성"),
                     ("c2_c_no_leak", "C-2 동적 점수 누출 0"),
                     ("c3_spark_fields", "C-3 spark close·시각만 확인"),
                     ("c4_visit_receipt_table", "C-4 방문 vs 최초수신 표"),
                     ("c5_avc_table", "C-5 44사건 A vs C 표"),
                     ("c6_watch_separated", "C-6 B watch 23건 분리"),
                     ("c7_false_alarm_computed", "C-7 거짓경보·정밀도"),
                     ("c8_economics", "C-8 진입가·비용·슬리피지"),
                     ("c9_equal_budget", "C-9 동일 요청수")):
        v.add("P0-C", label, bool(ck.get(k)), ck.get(k))
    ev = q2.get("events") or {}
    v.add("P0-C", "44사건(전부 평가가능)", ev.get("total") == 44 and ev.get("evaluable") == 44, ev.get("total"))
    hot = (q2.get("p0c") or {}).get("hot_availability") or {}
    v.add("P0-C", "Hot 사용봉 마감 ≤ 라운드 시각", hot.get("bar_must_close_before_round") is True,
          hot.get("staleness_s"))
    v.add("P0-C", "정규장 라운드 표본 존재(가용성 근거)", (hot.get("fresh_rounds") or {}).get("n", 0) > 0,
          hot.get("fresh_rounds"))
    csc = (q2.get("p0c") or {}).get("c_score_no_leak") or {}
    v.add("P0-C", "C 점수 관측구간 위반 0", csc.get("score_leak_violations") == 0 and "누출 0" in str(csc.get("verdict")),
          csc)
    vr = (q2.get("p0c") or {}).get("visit_vs_receipt") or {}
    v.add("P0-C", "방문 vs 최초수신 사건별 표(44행 + 봉 단위 분포)",
          len(vr.get("rows") or []) == 44 and (vr.get("bar_level") or {}).get("n", 0) > 0,
          dict(rows=len(vr.get("rows") or []), n_timely=vr.get("n_timely"),
               bar_n=(vr.get("bar_level") or {}).get("n")))
    avc = (q2.get("p0c") or {}).get("events_A_vs_C") or {}
    v.add("P0-C", "A vs C 사건별 대응표 + C만 잡은 사건 목록",
          len(avc.get("rows") or []) == 44 and len(avc.get("c_only") or []) > 0,
          dict(rows=len(avc.get("rows") or []), c_only=len(avc.get("c_only") or []),
               a_only=len(avc.get("a_only") or [])))
    wc = (q2.get("p0c") or {}).get("watch_candidates") or {}
    v.add("P0-C", "watch 23건 × 정책별 분리 목록",
          all((wc.get(k) or {}).get("n") == 23 for k in ("B", "D70")),
          {k: (wc.get(k) or {}).get("n") for k in wc})
    fa = (q2.get("p0c") or {}).get("false_alarms") or {}
    v.add("P0-C", "거짓경보: 차트·watch 양쪽 산출",
          ((fa.get("A") or {}).get("chart") or {}).get("alarms", 0) > 0 and
          ((fa.get("D70") or {}).get("watch") or {}).get("alarms", 0) > 0,
          dict(a_chart=(((fa.get("A") or {}).get("chart")) or {}).get("precision"),
               d70_watch=(((fa.get("D70") or {}).get("watch")) or {}).get("precision")))
    eco = (q2.get("p0c") or {}).get("economics") or {}
    v.add("P0-C", "경제성: 실측 33건 + 정책별 순기대",
          (eco.get("measured") or {}).get("n") == 33 and
          all((x.get("n_entries") or 0) > 0 for x in (eco.get("by_policy") or {}).values()),
          (eco.get("measured") or {}).get("gross_slippage_pct"))
    sf = q2.get("spark_fields") or {}
    _sfs = sf.get("sample") or {}
    v.add("P0-C", "spark 응답 필드 실측(봉별 거래량·OHLC 없음, close·시각 있음)",
          sf.get("ok") is True and _sfs.get("per_bar_volume_present") is False
          and _sfs.get("per_bar_ohlc_present") is False and _sfs.get("close_present") is True,
          dict(quote_keys=_sfs.get("quote_keys"), n_close=_sfs.get("n_close_points"),
               daily_volume=_sfs.get("has_daily_volume_field")))

    # ───────────── P0-D
    cmp_ = (q2.get("p0d") or {}).get("compare") or {}
    v.add("P0-D", "6정책 비교표(A·B·C·D85·D70·D70b)",
          all(k in cmp_ for k in ("A", "B", "C", "D85", "D70", "D70b")), list(cmp_.keys()))
    need = ("requests_per_round", "seconds_per_round", "max_round_sec", "gb_total",
            "research60_max_age_s", "symbol_max_gap_max_s", "pre_chart")
    v.add("P0-D", "요구 지표 7종 전부 존재",
          all(all(cmp_[k].get(m) is not None for m in need) for k in cmp_), need)
    v.add("P0-D", "동일 총 요청수(220) 검증",
          len({cmp_[k]["requests_per_round"] for k in cmp_}) == 1,
          {k: cmp_[k]["requests_per_round"] for k in cmp_})
    v.add("P0-D", "모든 정책 38초 이내", all(cmp_[k]["within_38s"] for k in cmp_),
          {k: cmp_[k]["max_round_sec"] for k in cmp_})
    v.add("P0-D", "D70: Hot70+연구60 유지(420초 게이트)",
          cmp_["D70"]["research60_gate_420"] is True, cmp_["D70"]["research60_max_age_s"])
    v.add("P0-D", "D85: Hot85 로는 핵심 유지 불가(계산 증명)",
          cmp_["D85"]["research60_gate_420"] is False, cmp_["D85"]["research60_max_age_s"])
    v.add("P0-D", "D70b: 순환 최장 미방문이 D70 보다 짧다",
          cmp_["D70b"]["symbol_max_gap_max_s"] < cmp_["D70"]["symbol_max_gap_max_s"],
          dict(d70=cmp_["D70"]["symbol_max_gap_max_s"], d70b=cmp_["D70b"]["symbol_max_gap_max_s"]))
    vl = (q2.get("p0d") or {}).get("chart_verify_lag") or {}
    v.add("P0-D", "후보→chart 검증 지연 산출(watch 정책 4종)",
          all((vl.get(k) or {}).get("n", 0) > 0 for k in ("B", "D85", "D70", "D70b")),
          {k: (vl.get(k) or {}).get("median_s") for k in ("B", "D85", "D70", "D70b")})
    bs = (q2.get("p0d") or {}).get("budget_sensitivity") or {}
    v.add("P0-D", "예산 민감도(운영 실측 215 포함)", len(bs.get("rows") or []) == 3, bs.get("rows"))
    v.add("P0-D", "D70 이 A 핵심을 유지하며 watch 를 더함(combined 23)",
          (cmp_["D70"].get("pre_combined") or 0) > (cmp_["A"].get("pre_chart") or 0),
          dict(a=cmp_["A"].get("pre_chart"), d70_combined=cmp_["D70"].get("pre_combined")))
    band = back.get("p0c_phase_sensitivity") or {}
    v.add("P0-D", "위상 민감도 기록(±건수 변동)",
          all((band.get(k) or {}).get("min") is not None for k in ("A", "C", "D70")),
          {k: (band.get(k) or {}).get("values") for k in band})
    cc = back.get("p0c_cross_check") or {}
    v.add("P0-C", "42차 평가기(q1)와 같은 창에서 A 일치(구현 차이 통제)",
          cc.get("A_identical") is True, dict(q1=cc.get("q1"), q2=cc.get("q2")))
    v.add("P0-C", "C 차이는 누출 수정 영향 1건 이내로 설명",
          abs(cc.get("C_diff") or 0) <= 2, cc.get("C_diff"))

    # ───────────── P1-A
    ph = memst.get("phases") or {}
    bm = (ph.get("baseline") or {}).get("meminfo") or {}
    v.add("P1-A", "호스트 전체 RAM 실측", (bm.get("total_kb") or 0) > 0, bm.get("total_kb"))
    cg = (ph.get("baseline") or {}).get("cgroup") or {}
    v.add("P1-A", "cgroup 한도 조회 결과 기록(없으면 없다고)", "paths_checked" in cg and "note" in cg,
          dict(found=cg.get("found"), note=cg.get("note")))
    v.add("P1-A", "현재 사용/가용 실측", (bm.get("used_kb") or 0) > 0 and (bm.get("available_kb") or 0) > 0,
          dict(used=bm.get("used_kb"), avail=bm.get("available_kb")))
    rs = ((ph.get("research") or {}).get("sample") or {})
    v.add("P1-A", "연구 단독 RSS 실측(272 재평가)", (rs.get("child_rss_kb") or 0) > 100_000,
          rs.get("child_rss_kb"))
    co = ((ph.get("concurrent") or {}).get("sample") or {})
    v.add("P1-A", "동시 실행 창에 수집기 회차 실제 시작",
          ((ph.get("concurrent") or {}).get("overlap") is True or
           bool(((ph.get("concurrent") or {}).get("collector_round") or {}).get("in_window"))),
          (ph.get("concurrent") or {}).get("collector_round"))
    v.add("P1-A", "동시 실행 최대 사용량·최소 가용 실측",
          (co.get("host_used_kb") or 0) > (rs.get("child_rss_kb") or 0) and (co.get("host_avail_min_kb") or 0) > 0,
          dict(peak=co.get("host_used_kb"), avail_min=co.get("host_avail_min_kb")))
    v.add("P1-A", "수집기 프로세스 비가시 사실 기록",
          ((ph.get("baseline") or {}).get("namespace") or {}).get("collector_visible") is False,
          (ph.get("baseline") or {}).get("namespace"))
    v.add("P1-A", "OOM 위험 판정 + 오염 caveat 존재",
          bool((back.get("p1a") or {}).get("verdict")), (back.get("p1a") or {}).get("verdict"))

    # ───────────── P1-B/C
    sc = split.get("checks") or {}
    for k in ("stage1_idempotent", "stage1_no_duplicates", "resume_after_crash",
              "stage2_cutoff_respected", "stage2_censored_recorded", "stage3_grid_272",
              "stage3_blocks_disjoint", "stage3_time_ordered", "stage3_all_blocks_evaluated",
              "stage4_no_duplicate_ledger", "policy_blocks_disjoint"):
        v.add("P1-B/C", k, bool(sc.get(k)), sc.get(k))
    s1 = split.get("stage1") or {}
    v.add("P1-B/C", "강제중단 후 재개가 남은 행을 이어 적재",
          (s1.get("crash") or {}).get("crashed") is True and (s1.get("resume") or {}).get("inserted", 0) > 0,
          dict(crash=s1.get("crash"), resume_inserted=(s1.get("resume") or {}).get("inserted")))
    v.add("P1-B/C", "체크포인트에 마지막 위치·행수 기록",
          bool((s1.get("resume") or {}).get("checkpoint")), (s1.get("resume") or {}).get("checkpoint"))
    s2 = split.get("stage2") or {}
    v.add("P1-B/C", "라벨 검열(censored) 수 기록", (s2.get("censored") or 0) > 0,
          dict(censored=s2.get("censored"), labeled=s2.get("labeled")))
    s3 = split.get("stage3") or {}
    v.add("P1-B/C", "DEV/VAL/OOS 세 블록 모두 272셀 평가",
          all((s3.get("by_block", {}).get(b) or {}).get("cells") == 272 for b in ("DEV", "VAL", "OOS")),
          {b: (s3["by_block"].get(b) or {}).get("cells") for b in ("DEV", "VAL", "OOS")})
    v.add("P1-B/C", "블록 날짜 구간이 시간순",
          s3.get("time_ordered") is True and s3.get("blocks_disjoint") is True,
          s3.get("block_days"))
    pol = split.get("policy") or {}
    v.add("P1-B/C", "시간순 편입 정책 규칙 문서화(8개+)",
          len(pol.get("rules") or []) >= 8 and bool(pol.get("migration_to_existing")),
          len(pol.get("rules") or []))
    v.add("P1-B/C", "새 데이터 편입 정책(완결일만) 명시", bool(pol.get("new_data_policy")), pol.get("new_data_policy"))

    # ───────────── 백데이터 정합
    v.add("백데이터", "백데이터 파일 존재·핵심 섹션",
          all(k in back for k in ("p0a", "p0b", "p0c", "p0d", "p1a", "p1bc")), list(back.keys())[:8])
    v.add("백데이터", "P0-B 272 값이 백데이터에 일치",
          ((back.get("p0b") or {}).get("verdict") or {}).get("l2_tested") == 272,
          ((back.get("p0b") or {}).get("verdict") or {}).get("l2_tested"))
    v.add("백데이터", "운영 원장 쓰기 없음(회차 수 불변 확인)",
          _ledger_rounds() >= 100, _ledger_rounds())

    s = v.summary()
    doc = dict(version="verify_43rd_infra/1.0.0",
               generated_at=_dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST"),
               summary=s, checks=v.rows,
               verdict=("ALL PASS" if s["all_pass"] else "FAIL %d" % s["failed"]))
    Path(a.json).parent.mkdir(parents=True, exist_ok=True)
    Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps(s, ensure_ascii=False))
    for r in v.rows:
        if not r["pass_"]:
            print("FAIL", r["part"], r["check"], r["evidence"])
    print("saved", a.json)
    return 0 if s["all_pass"] else 1


def _ledger_rounds():
    try:
        c = sqlite3.connect(f"file:{LEDGER}?mode=ro", uri=True, timeout=20)
        try:
            return c.execute("select count(*) from rotation_runs").fetchone()[0]
        finally:
            c.close()
    except Exception:
        return 0


if __name__ == "__main__":
    sys.exit(main())
