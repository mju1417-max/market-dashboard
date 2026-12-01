#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p44_track_a.py — 44차 트랙A(P0-1~4 + 통합 JSON null) 회귀 검증

산출물을 **다시 읽어서** 판정한다(자기 보고를 그대로 믿지 않는다).
  · state.json(단계별 실측) · 보고서 md · 백데이터 json · as-of parquet · 격리 DB
  · 43차 검증기를 재실행해 이번 작업이 43차 상태를 흔들지 않았는지 확인

사용
  <WORKSPACE>/.venv_research/bin/python research/verify_p44_track_a.py
"""
from __future__ import annotations

import argparse
import ast
import hashlib
import json
import subprocess
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p44track_a"
STATE = OUT / "state.json"


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def sha1_file(p: Path) -> str:
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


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
    ap.add_argument("--json", default=str(RES / "test_results" / "verify_p44_track_a_20261121.json"))
    ap.add_argument("--skip-43rerun", action="store_true")
    a = ap.parse_args(argv)
    t_start = time.time()
    v = V()
    st = load(STATE, {}) or {}
    p0, p1, p2, p3, p4 = (st.get(k) or {} for k in ("P00", "P01", "P02", "P03", "P04"))
    rep = load(RES / "reports/gpt_44th_track_a_report_20261121.md".replace(".md", ".md"), None)
    ev_json = load(RES / "evaluation_summaries/gpt_44th_track_a_20261121.json", {}) or {}

    # ───────────── P00 통합 JSON null
    v43 = load(RES / "test_results/verify_43rd_infra_20261121.json", {}) or {}
    checks43 = v43.get("checks") or []
    n43 = len(checks43)
    p43_pass = sum(1 for c in checks43 if c.get("pass_") is True)
    bundle = load(RES / "evaluation_summaries/gpt_unified_bundle_20261121.json", {}) or {}
    b43 = ((bundle.get("regression_summary") or {}).get("infra_43rd") or {})
    v.add("P0-0", "43차 검증 파일 존재·파싱", bool(checks43), v43.get("version"))
    v.add("P0-0", "checks 배열 길이 88", n43 == 88, n43)
    v.add("P0-0", "pass_ true 88 (실패 0)", p43_pass == 88 and p43_pass == n43,
          dict(passed=p43_pass, total=n43))
    v.add("P0-0", "summary.by_part 합 = 88", sum(d["n"] for d in (v43.get("summary") or {}).get("by_part", {}).values()) == 88,
          (v43.get("summary") or {}).get("by_part"))
    v.add("P0-0", "state 의 by_part 계산이 summary 와 일치", p0.get("by_part_match") is True)
    v.add("P0-0", "번들 null 결함 재현(passed/total 이 None)", b43.get("passed") is None and b43.get("total") is None,
          dict(passed=b43.get("passed"), total=b43.get("total"), verdict=b43.get("verdict")))
    v.add("P0-0", "패치값이 실측과 일치(passed=88, total=88)",
          (p0.get("patch") or {}).get("set", {}).get("passed") == p43_pass ==
          (p0.get("patch") or {}).get("set", {}).get("total") == 88,
          (p0.get("patch") or {}).get("set"))
    v.add("P0-0", "43차 산출물은 수정하지 않음(번들도 그대로)",
          b43.get("passed") is None and sha1_file(RES / "test_results/verify_43rd_infra_20261121.json")
          == p0.get("source_verify_sha1"), p0.get("source_verify_sha1"))

    # ───────────── P01 PR-AUC
    m = p1.get("metrics_ap_and_trap") or {}
    kt = p1.get("at_k_1644") or {}
    evl = p1.get("event_level") or {}
    boot = ((p1.get("bootstrap") or {}).get("by_score") or {})
    v.add("P0-1", "검증집합 163,760행·양성 6,939 재현",
          (p1.get("sample") or {}).get("val_rows") == 163760 and (p1.get("sample") or {}).get("val_pos") == 6939,
          p1.get("sample"))
    v.add("P0-1", "로지스틱 AP 41차와 완전 일치(0.224359)",
          abs(((m.get("logistic") or {}).get("ap") or 0) - 0.224359) < 1e-9, (m.get("logistic") or {}).get("ap"))
    v.add("P0-1", "LightGBM AP 41차와 완전 일치(0.187735)",
          abs(((m.get("lightgbm") or {}).get("ap") or 0) - 0.187735) < 1e-9, (m.get("lightgbm") or {}).get("ap"))
    rb = m.get("rule_up_zvol_gate_binary") or {}
    v.add("P0-1", "규칙 AP 가 0.248175 가 아니다", abs((rb.get("ap") or 0) - 0.248175) > 0.1, rb.get("ap"))
    v.add("P0-1", "규칙 AP ≈ 0.054474", abs((rb.get("ap") or 0) - 0.054474) < 1e-4, rb.get("ap"))
    v.add("P0-1", "이진 AP = 재현율×정밀도+(1−재현율)×기저율 (항등식)",
          abs((rb.get("ap") or 0) - ((kt.get("rule_up_zvol_gate_binary") or {}).get("recall") or 0)
              * ((kt.get("rule_up_zvol_gate_binary") or {}).get("precision") or 0)
              - (1 - ((kt.get("rule_up_zvol_gate_binary") or {}).get("recall") or 0))
              * (rb.get("prevalence") or 0)) < 1e-6,
          dict(ap=rb.get("ap"), recall=(kt.get("rule_up_zvol_gate_binary") or {}).get("recall"),
               precision=(kt.get("rule_up_zvol_gate_binary") or {}).get("precision")))
    v.add("P0-1", "사다리꼴 PR-AUC 가 AP 보다 크다(이진 점수 왜곡)", (rb.get("trap_pr_auc") or 0) > (rb.get("ap") or 0),
          dict(ap=rb.get("ap"), trap=rb.get("trap_pr_auc")))
    v.add("P0-1", "규칙 ROC-AUC 가 사실상 무정보(0.5~0.6)", 0.5 < (rb.get("roc_auc") or 0) < 0.6, rb.get("roc_auc"))
    v.add("P0-1", "AP 순위 로지스틱>LightGBM>규칙",
          m["logistic"]["ap"] > m["lightgbm"]["ap"] > rb["ap"],
          [m["logistic"]["ap"], m["lightgbm"]["ap"], rb["ap"]])
    v.add("P0-1", "같은알림수 정밀도 순위 로지스틱>LightGBM>규칙",
          kt["logistic"]["precision"] > kt["lightgbm"]["precision"] > kt["rule_up_zvol_gate_binary"]["precision"],
          [kt["logistic"]["precision"], kt["lightgbm"]["precision"], kt["rule_up_zvol_gate_binary"]["precision"]])
    v.add("P0-1", "k=1,644 이 규칙 알림수와 일치",
          p1.get("matched_k") == kt["rule_up_zvol_gate_binary"]["k"] == 1644, p1.get("matched_k"))
    v.add("P0-1", "점수범위·임계값 3종 모두 기록",
          all(k in m and m[k].get("score_min") is not None and m[k].get("score_max") is not None
              and m[k].get("threshold_at_k") is not None for k in
              ("logistic", "lightgbm", "rule_up_zvol_gate_binary")),
          {k: dict(lo=m[k].get("score_min"), hi=m[k].get("score_max"), thr=m[k].get("threshold_at_k"))
           for k in m})
    cont = p1.get("continuous_rule_variants") or {}
    v.add("P0-1", "연속 규칙점수는 별도 실험으로 분리(5종)", len(cont) == 5 and "rule_up_zvol_gate_binary" not in cont,
          list(cont))
    v.add("P0-1", "연속 규칙점수도 이진 규칙보다 AP 가 높지만 모델보다 낮다",
          all(cont[x]["ap"] < m["logistic"]["ap"] for x in cont) and max(x["ap"] for x in cont.values()) > rb["ap"],
          {x: cont[x]["ap"] for x in cont})
    v.add("P0-1", "사건 재현율 41차 값 재현(규칙 0.469767)",
          abs((evl.get("rule_up_zvol_gate_binary") or {}).get("event_recall_60m", 0) - 0.469767) < 1e-6,
          (evl.get("rule_up_zvol_gate_binary") or {}).get("event_recall_60m"))
    v.add("P0-1", "bootstrap 300회 · 우승 단정 불가(P(LR>LGBM)<1)",
          (boot.get("logistic") or {}).get("n", 0) >= 250 and 0.5 < boot.get("p_logistic_gt_lightgbm", 0) < 1.0,
          dict(n=(boot.get("logistic") or {}).get("n"), p=boot.get("p_logistic_gt_lightgbm")))
    v.add("P0-1", "bootstrap AP 95% CI 가 겹친다",
          boot["logistic"]["ap_ci95"][0] < boot["lightgbm"]["ap_ci95"][1]
          and boot["lightgbm"]["ap_ci95"][0] < boot["logistic"]["ap_ci95"][1],
          dict(lr=boot["logistic"]["ap_ci95"], lgb=boot["lightgbm"]["ap_ci95"]))

    # ───────────── P02 선택편향
    sm = p2.get("sample") or {}
    dec = ((p2.get("decomposition") or {}).get("counts") or {})
    v.add("P0-2", "격자 2,174,400 · 302시장 재현", sm.get("grid_rows") == 2174400 and sm.get("markets") == 302,
          [sm.get("grid_rows"), sm.get("markets")])
    v.add("P0-2", "41차 수치 9종 전부 동일(재현)",
          all(x.get("same") for x in (sm.get("reproduced_41st") or {}).values())
          and len(sm.get("reproduced_41st") or {}) >= 9,
          {k: v_["same"] for k, v_ in (sm.get("reproduced_41st") or {}).items()})
    v.add("P0-2", "유지표본 라벨 파케이와 불일치 0",
          (sm.get("label_parity_with_p41_parquet") or {}).get("mismatch") == 0,
          sm.get("label_parity_with_p41_parquet"))
    v.add("P0-2", "제외 1,700,080행", sm.get("dropped_no_future") == 1700080, sm.get("dropped_no_future"))
    v.add("P0-2", "원인별 분해 합계 = 제외 총수(누락·중복 없음)",
          sum(dec.get(x, 0) for x in ("a_no_market_data", "b_illiquid_structural",
                                      "c_quiet_lull_dense_market", "d_window_edge")) == 1700080
          and dec.get("unassigned") == 0
          and dec.get("collection_gap") == 0 and dec.get("market_close") == 0,
          dict(total=dec.get("total"), unassigned=dec.get("unassigned")))
    live = p2.get("collector_liveness") or {}
    v.add("P0-2", "수집 공백 0 근거(BTC·XRP 7,200/7,200분, 전정지 분 0)",
          live.get("btc_minutes_covered") == 7200 and live.get("xrp_minutes_covered") == 7200
          and live.get("global_outage_minutes") == 0, live)
    v.add("P0-2", "장마감 0 근거(24시간 거래, 시간당 최소 봉수>0)",
          live.get("bars_per_hour_min", 0) > 0 and live.get("btc_bars_per_hour_min") == 60
          and min(live.get("hourly_cross_section_mean") or [0]) > 0, live.get("hourly_cross_section_mean"))
    gd = ((p2.get("decomposition") or {}).get("gap_detection") or {})
    v.add("P0-2", "수집 스킵 탐지: 밀집 시장 동시 급락 분 0 · 저점 분은 야간(01~05시)에 집중",
          gd.get("burst_drop_minutes") == 0 and
          sum((gd.get("low_cross_section_by_hour_kst") or [0] * 24)[1:6]) >= 0.9 * (gd.get("low_cross_section_minutes") or 1),
          gd)
    we = p2.get("window_edge_recoverable") or {}
    v.add("P0-2", "창 경계 회복 가능분이 0보다 크고 경계행 이하",
          0 < (we.get("recoverable_with_extra_60min") or 0) <= (we.get("edge_rows") or 0),
          dict(edge=we.get("edge_rows"), recoverable=we.get("recoverable_with_extra_60min")))
    v.add("P0-2", "검열 표본을 별도 추적(프록시 양성 계산됨)",
          (p2.get("censored_surge_proxy") or {}).get("censored_with_any_observed_bar", 0) > 0,
          p2.get("censored_surge_proxy"))
    pn = p2.get("partial_negatives") or {}
    v.add("P0-2", "부분관측(30~59봉) 부정 라벨 수·비율 실측", (pn.get("partial_30_59") or 0) > 0
          and 0 < (pn.get("partial_30_59_share") or 0) < 1, dict(n=pn.get("partial_30_59"),
                                                                share=pn.get("partial_30_59_share")))
    v.add("P0-2", "부분관측/완전관측 양성률 차이 실측(완전관측이 더 높다)",
          (pn.get("full_60_pos_rate") or 0) > (pn.get("partial_30_59_pos_rate") or 0) > 0,
          dict(partial=pn.get("partial_30_59_pos_rate"), full=pn.get("full_60_pos_rate")))
    rf = p2.get("refits") or {}
    v.add("P0-2", "완전관측만 재학습 지표 산출", (rf.get("strict") or {}).get("val_rows", 0) > 0,
          rf.get("strict"))
    pg = rf.get("purge") or {}
    v.add("P0-2", "분할 경계 purge 누출 실측(겹침>0 → 현행 결함 확인)", (pg.get("overlap_sec") or 0) > 0,
          dict(overlap_sec=pg.get("overlap_sec"), crossing=pg.get("crossing_rows")))
    v.add("P0-2", "purge60·embargo30 재학습 지표 존재",
          bool(pg.get("purged_refit")) and bool(pg.get("purged_embargo_refit")),
          dict(purge=pg.get("purged_refit", {}).get("logistic"),
               embargo=pg.get("purged_embargo_refit", {}).get("logistic")))
    cb = p2.get("conditional_base_rate") or {}
    v.add("P0-2", "4.2373%가 조건부임을 명시 + 무조건부 상한 < 관측",
          (cb.get("unconditional_grid_rate_upper") or 1) < (cb.get("observed") or 0)
          and "조건" in str(cb.get("what_it_mean")), cb)
    cov = p2.get("coverage") or {}
    v.add("P0-2", "커버리지: 시장·유동성10분위·날짜 3종 모두 존재",
          bool((cov.get("by_market") or {}).get("markets"))
          and len(cov.get("by_liquidity_decile") or []) == 10 and len(cov.get("by_date") or []) == 5,
          dict(markets=(cov.get("by_market") or {}).get("markets"),
               deciles=len(cov.get("by_liquidity_decile") or []), days=len(cov.get("by_date") or [])))
    d10, d1 = cov["by_liquidity_decile"][9], cov["by_liquidity_decile"][0]
    v.add("P0-2", "유동성 상위 10분위 커버리지가 하위보다 높다(단조 방향)", d10["coverage"] > d1["coverage"] * 10,
          dict(d1=d1["coverage"], d10=d10["coverage"]))
    mc = p2.get("missingness_corr") or {}
    v.add("P0-2", "검열률 vs 거래대금 강한 음의 상관(rho<-0.8)",
          (mc.get("cens_rate_vs_log_trade_value") or {}).get("rho", 0) < -0.8,
          mc.get("cens_rate_vs_log_trade_value"))
    v.add("P0-2", "급등 유무별 표본 유지율 비교 산출",
          ((p2.get("surge_vs_coverage") or {}).get("with_event") or {}).get("n", 0) > 0
          and ((p2.get("surge_vs_coverage") or {}).get("without_event") or {}).get("n", 0) > 0,
          p2.get("surge_vs_coverage"))

    # ───────────── P03 40행
    su = p3.get("setup") or {}
    md40 = p3.get("missing40") or {}
    v.add("P0-3", "원본 패널 145,377행 복원", (su.get("original_panel") or {}).get("rows") == 145377
          and su.get("original_panel_expected") == 145377, su.get("original_panel"))
    v.add("P0-3", "43차 복원 패널 145,337행 재현", (su.get("panel_before_restore") or {}).get("rows") == 145337,
          su.get("panel_before_restore"))
    v.add("P0-3", "누락 40행", md40.get("count") == 40, md40.get("count"))
    v.add("P0-3", "누락은 단일 분에 몰려 있다", len(md40.get("distinct_minutes") or []) == 1,
          md40.get("distinct_minutes"))
    dm = (md40.get("distinct_minutes") or [{}])[0]
    v.add("P0-3", "그 분은 source 60행 / 패널 20행", dm.get("n_source") == 60 and dm.get("n_in_panel") == 20, dm)
    v.add("P0-3", "누락 40키 전문 기록", len(md40.get("keys") or []) == 40, len(md40.get("keys") or []))
    rp = {c["chunk_seconds"]: c for c in (p3.get("reproduction") or {}).get("cases", [])
          if c.get("crash_after_chunks") is not None}
    v.add("P0-3", "원본 결함 재현: 중단 케이스 3종 모두 누락>0",
          all(c["missing_rows"] > 0 for c in rp.values()) and len(rp) == 3,
          {k: c["missing_rows"] for k, c in rp.items()})
    v.add("P0-3", "43차와 같은 조건(청크400·2회차 중단)에서 40행 정확 재현",
          rp.get(400, {}).get("missing_rows") == 40, rp.get(400, {}).get("missing_rows"))
    noc = [c for c in (p3.get("reproduction") or {}).get("cases", []) if c.get("crash_after_chunks") is None]
    v.add("P0-3", "무중단 실행은 원본도 누락 0(회귀검증이 못 잡은 이유)",
          bool(noc) and noc[0]["missing_rows"] == 0, noc[0] if noc else None)
    fc = (p3.get("fixed") or {}).get("cases") or []
    v.add("P0-3", "수정안 4시나리오 전부 키집합 완전 일치",
          len(fc) == 4 and all(c["key_set_equal"] for c in fc),
          [dict(chunk=c["chunk_seconds"], crash=c["crash_after_chunks"], equal=c["key_set_equal"]) for c in fc])
    v.add("P0-3", "수정안 누락 0·중복 0·재실행 삽입 0",
          all(c["missing_rows"] == 0 and c["duplicates"] == 0 and c["rerun_inserted"] == 0 for c in fc),
          [dict(missing=c["missing_rows"], dup=c["duplicates"], rerun=c["rerun_inserted"]) for c in fc])
    v.add("P0-3", "격리 사본에서만 작업(운영 원장 무수정)",
          str((p3.get("isolated_db") or "")).startswith("research/.p44track_a/")
          and sha1_file(RES / ".p43split/knowledge.db") == p3.get("source_db_sha1"),
          dict(isolated=p3.get("isolated_db"), sha1=p3.get("source_db_sha1")))
    v.add("P0-3", "수정 패치안 기록(파일·함수·변경점)",
          (p3.get("patch_recommendation") or {}).get("function") == "stage1_ingest"
          and len((p3.get("patch_recommendation") or {}).get("changes") or []) >= 3,
          p3.get("patch_recommendation"))

    # ───────────── P04 as-of
    inv = p4.get("inventory") or {}
    ds = p4.get("datasets") or {}
    v.add("P0-4", "UP 수신기록 실재·실수신 분리", (inv.get("UP") or {}).get("genuine_rows", 0) > 0,
          {k: (inv.get("UP") or {}).get(k) for k in ("rows", "genuine_rows", "genuine_share")})
    v.add("P0-4", "US 수신기록 실재·실수신 분리", (inv.get("US") or {}).get("genuine_rows", 0) > 0,
          {k: (inv.get("US") or {}).get(k) for k in ("rows", "genuine_rows", "genuine_share")})
    v.add("P0-4", "KR 수신기록 0행 → as-of 불가 명시", (inv.get("KR") or {}).get("rows") == 0
          and "as-of" in str((inv.get("KR") or {}).get("note")), (inv.get("KR") or {}).get("note"))
    for mk in ("UP", "US"):
        s = (ds.get(mk) or {}).get("summary") or {}
        v.add("P0-4", "%s as-of 표본 생성(%s행)" % (mk, f"{s.get('rows', 0):,}"), (s.get("rows") or 0) > 1000,
              dict(rows=s.get("rows"), symbols=s.get("symbols")))
        v.add("P0-4", "%s 6시각 완비율 ≥ 90%%" % mk,
              (s.get("all_six_timestamps") or 0) / max(s.get("rows") or 1, 1) >= 0.90,
              dict(all6=s.get("all_six_timestamps"), rows=s.get("rows")))
        v.add("P0-4", "%s 결측률 25%% 이하" % mk, (s.get("missingness_rate") or 1) <= 0.25, s.get("missingness_rate"))
        v.add("P0-4", "%s 5분격자 지연 실측" % mk, (s.get("five_min_grid") or {}).get("missed_share") is not None,
              s.get("five_min_grid"))
    for mk in ("UP", "US"):
        pth = (ds.get(mk) or {}).get("parquet")
        ok = bool(pth) and (WS / pth).exists() and sha1_file(WS / pth) == (ds.get(mk) or {}).get("parquet_sha1")
        v.add("P0-4", "%s as-of parquet 해시 일치" % mk, ok, pth)
    # parquet 내용 불변식
    try:
        import pyarrow.parquet as pq
        t = pq.read_table(WS / ds["UP"]["parquet"])
        cols = set(t.column_names)
        req = {"decision_at", "observed_at", "feature_ready_at", "signal_at",
               "first_executable_at", "label_matured_at"}
        v.add("P0-4", "6시각 열이 parquet 스키마에 존재", req.issubset(cols), sorted(req & cols))
        import numpy as np
        dec_, obs_, fr_, sig_, fx_, lm_, bt_ = (t[c].to_numpy() for c in
                                               ("decision_at", "observed_at", "feature_ready_at",
                                                "signal_at", "first_executable_at", "label_matured_at",
                                                "bar_ts"))
        v.add("P0-4", "불변식 signal_at = max(decision, feature_ready)",
              bool(np.all(sig_ == np.maximum(dec_, fr_))), int(len(sig_)))
        v.add("P0-4", "불변식 label_matured_at = bar_ts+3660", bool(np.all(lm_ == bt_ + 3660)), int(len(lm_)))
        ok_fx = np.isfinite(fx_)
        v.add("P0-4", "불변식 first_executable_at > signal_at (null 제외)",
              bool(np.all(fx_[ok_fx] > sig_[ok_fx])),
              dict(n=int(len(fx_)), non_null=int(ok_fx.sum()), null=int((~ok_fx).sum())))
        v.add("P0-4", "불변식 observed_at ≥ decision_at (지연 실수신)",
              bool(np.all(obs_ >= dec_)), int((obs_ < dec_).sum()))
    except Exception as exc:  # noqa: BLE001
        v.add("P0-4", "parquet 불변식 검사 실행", False, str(exc))
    kt = p4.get("kr_isolated_test") or {}
    v.add("P0-4", "KR 수신시각 기록 격리 테스트 통과", kt.get("pass") is True, kt)
    v.add("P0-4", "KR 중복 재삽입 시 최초 수신시각 유지", kt.get("dedupe_keeps_first") is True)
    dg = p4.get("design") or {}
    v.add("P0-4", "보존 확대 제안(3일→14일) 기록", any("14일" in x for x in (dg.get("proposals") or [])),
          dg.get("proposals"))
    rs = dg.get("replica_receipts_stale") or {}
    v.add("P0-4", "복제본 수신기록 지연 실측(복제본 < 원본)", (rs.get("receipts_max") or 0) < (rs.get("live_max") or 0),
          rs)
    evl4 = [(ds.get(mk) or {}).get("event_level") or {} for mk in ("UP", "US")]
    v.add("P0-4", "사건 단위 표본 크기·일반화 금지 명시",
          all("일반화" in str(e.get("note")) for e in evl4) and all((e.get("events") or 0) > 0 for e in evl4),
          [dict(events=e.get("events"), actionable=e.get("actionable_5min_before")) for e in evl4])

    # ───────────── 공통: 보고서·백데이터·무변경
    md_path = RES / "reports/gpt_44th_track_a_report_20261121.md"
    ev_path = RES / "evaluation_summaries/gpt_44th_track_a_20261121.json"
    md_txt = md_path.read_text(encoding="utf-8") if md_path.exists() else ""
    v.add("공통", "보고서 파일 존재", bool(md_txt) and len(md_txt) > 5000, dict(bytes=len(md_txt)))
    v.add("공통", "보고서에 P0-1~4 절 전부 존재",
          all(x in md_txt for x in ("## 0. ", "## 1. P0-1", "## 2. P0-2", "## 3. P0-3", "## 4. P0-4")),
          None)
    v.add("공통", "백데이터 json 파싱·5개 절 존재",
          all(k in (ev_json.get("sections") or {}) for k in ("p00", "p01", "p02", "p03", "p04")),
          sorted((ev_json.get("sections") or {}).keys()))
    v.add("공통", "보고서 해시가 state 와 일치", sha1_file(md_path) == (st.get("REPORT") or {}).get("report_sha1"),
          (st.get("REPORT") or {}).get("report_sha1"))

    # 운영 무변경(코드 수준): sqlite3.connect 대상이 전부 mode=ro 이거나 격리 사본
    src = (RES / "p44_track_a_p0.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    live_paths = {"UP_LIVE", "UP_REPLICA", "KR_DB", "US_DB", "P43_SPLIT_DB", "PROD"}
    bad = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) \
                and node.func.attr == "connect" and isinstance(node.func.value, ast.Name) \
                and node.func.value.id == "sqlite3":
            seg = ast.get_source_segment(src, node) or ""
            arg = node.args[0] if node.args else None
            is_ro = "mode=ro" in seg
            is_isolated = isinstance(arg, ast.Name) and arg.id in {"db", "krwork", "dst"}
            refs_live = any(x in seg for x in live_paths)
            if not (is_ro or (is_isolated and not refs_live)):
                bad.append(seg)
    v.add("공통", "모든 DB 연결이 mode=ro 이거나 research 격리 사본", not bad, bad or "위반 0건")
    v.add("공통", "운영 스크립트(check.sh·forward_tracker) 무수정",
          not any(x in src for x in ("forward_tracker", "check.sh\"", "pending_report.json")),
          "p44 코드에 운영 쓰기 경로 없음")

    # 43차 검증기 재실행 — 이번 작업이 43차 상태를 흔들지 않았는지
    if not a.skip_43rerun:
        tmp = OUT / "v43_rerun.json"
        try:
            pr = subprocess.run([sys.executable, str(RES / "p43_verify_all.py"), "--json", str(tmp)],
                                capture_output=True, text=True, timeout=180)
            rr = load(tmp, {}) or {}
            v.add("공통", "43차 검증기 재실행 88/88 (43차 상태 보존)",
                  (rr.get("summary") or {}).get("passed") == 88 and (rr.get("summary") or {}).get("total") == 88,
                  dict(summary=(rr.get("summary") or {}), rc=pr.returncode))
        except Exception as exc:  # noqa: BLE001
            v.add("공통", "43차 검증기 재실행", False, str(exc))

    out = dict(version="verify_p44_track_a/1.0.0",
               generated_at=time.strftime("%Y-%m-%d %H:%M:%S", time.localtime()),
               summary=v.summary(), checks=v.rows,
               state_sha1=sha1_file(STATE) if STATE.exists() else None,
               elapsed_s=round(time.time() - t_start, 1))
    Path(a.json).parent.mkdir(parents=True, exist_ok=True)
    Path(a.json).write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps(out["summary"], ensure_ascii=False))
    for r in v.rows:
        if not r["pass_"]:
            print("FAIL", r["part"], r["check"], str(r["evidence"])[:300])
    print("saved", a.json)
    return 0 if out["summary"]["all_pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
