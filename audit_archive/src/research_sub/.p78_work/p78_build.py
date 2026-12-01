#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P78 산출물 조립 — 전략 원장 · 연구 큐 · 백데이터 JSON(16개 대조표·10항 증거표 포함)."""
from __future__ import annotations

import glob
import hashlib
import json
import os
from datetime import datetime

BASE = "<WORKSPACE>/research/.p78_work"
OUT = f"{BASE}/out"
REPRO = f"{BASE}/repro77/out"
EVAL = "<WORKSPACE>/research/evaluation_summaries"
TAGS = [("UP", "full", "UP_full"), ("KR", "full", "KR_full"), ("US", "regular", "US_regular")]
PATTERNS = ["P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT", "P5_QB_REL"]
BASELINES = ["B_GEN3", "B_ZVOL", "B_GEN16", "B_S3"]
NEW = ["N1_LOWVOL_INFLOW", "N2_FAIL_RECLAIM", "N3_HL_TREND", "N4_DEEP_PULLBACK", "N5_GAP_HOLD",
       "N6_STRONG_IN_STRONG"]
PRIMARY = "TP2_SL1.5_120"


def load(p, default=None):
    return json.load(open(p)) if os.path.exists(p) else default


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def main():
    st = {t: load(f"{OUT}/strategy_{t}.json") for _, _, t in TAGS}
    an = {t: load(f"{OUT}/analysis_{t}.json") for _, _, t in TAGS}
    bs = {t: load(f"{OUT}/baseline_{t}.json") for _, _, t in TAGS}
    r77s = {t: load(f"{REPRO}/strategy_{t}.json") for _, _, t in TAGS}
    r77a = {t: load(f"{REPRO}/analysis_{t}.json") for _, _, t in TAGS}
    r77b = {t: load(f"{REPRO}/baseline_{t}.json") for _, _, t in TAGS}
    abcd = load(f"{OUT}/abcd_UP.json", {})
    wf = load(f"{OUT}/walkforward_UP90.json", {})
    wfk = load(f"{OUT}/walkforward_KRUS.json", {})
    oracle = load("<WORKSPACE>/research/test_results/verify_p78_20261123.json", {})
    freeze = load(f"{BASE}/shadow/freeze_result.json", {})
    p77led = load("<WORKSPACE>/research/.p77_track_b/strategy_ledger.json", {})

    # ── 1) 코드 SHA
    files = sorted(glob.glob(f"{BASE}/*.py"))
    codes = {os.path.basename(f): dict(sha256=sha(f), mtime=datetime.fromtimestamp(os.path.getmtime(f)).strftime("%Y-%m-%d %H:%M:%S"),
                                      bytes=os.path.getsize(f)) for f in files}
    for f in sorted(glob.glob(f"{BASE}/repro77/*.py")):
        codes["repro77/" + os.path.basename(f)] = dict(
            sha256=sha(f), mtime=datetime.fromtimestamp(os.path.getmtime(f)).strftime("%Y-%m-%d %H:%M:%S"),
            bytes=os.path.getsize(f),
            patch="OUT 경로 + CUTOFF(1795433400)만 주입 — P77 알고리즘 그대로(대조군)")

    # ── 2) P77 vs P78 동일데이터 비교표
    cmp_rows = []
    for mkt, mode, tag in TAGS:
        a77, a78 = r77a.get(tag) or {}, an.get(tag) or {}
        b77, b78 = r77b.get(tag) or {}, bs.get(tag) or {}
        s77, s78 = r77s.get(tag) or {}, st.get(tag) or {}
        for name in PATTERNS + BASELINES:
            g77 = (a77.get("patterns") or {}).get(name) or {}
            g78 = (a78.get("groups") or {}).get(name) or {}
            h77, h78 = (g77.get("h60_2") or {}), (g78.get("h60_2") or {})
            e77 = ((g77.get("expectancy") or {}).get("x2_tp2_sl1.5_h120") or {})
            e78 = ((g78.get("expectancy") or {}).get(PRIMARY) or {})
            cmp_rows.append(dict(market=mkt, name=name, n_p77=g77.get("n"), n_p78=g78.get("n"),
                                 p2_60_p77=h77.get("p"), p2_60_p78=h78.get("p"),
                                 lift_p77=h77.get("lift"), lift_p78=h78.get("lift"),
                                 p2_60_os_p77=h77.get("p_os"), p2_60_os_p78=h78.get("p_os"),
                                 net_p77=e77.get("mean_net"), net_p78=e78.get("mean_net"),
                                 exch_overlap=dict(auc_p77=(s77.get("logistic") or {}).get("auc_60_os"),
                                                   auc_p78=(s78.get("logistic") or {}).get("auc_60_os"),
                                                   ap_p77=(s77.get("logistic") or {}).get("ap_60_os"),
                                                   ap_p78=(s78.get("logistic") or {}).get("ap_60_os"))))
    # P0-A 단독 효과(같은 P78 엔진에서 시장중앙값만 leaky로 바꾼 대조)
    p0a = load(f"{OUT}/analysis_UP_full_leaky.json", {})
    p0a_rows = []
    for name in ["P3_REL_STRENGTH", "B_GEN16"] + PATTERNS:
        g = (p0a.get("groups") or {}).get(name) or {}
        g2 = (an["UP_full"].get("groups") or {}).get(name) or {}
        if not g or not g2:
            continue
        p0a_rows.append(dict(name=name, p2_60_leaky=(g.get("h60_2") or {}).get("p"),
                             p2_60_asof=(g2.get("h60_2") or {}).get("p"),
                             lift_leaky=(g.get("h60_2") or {}).get("lift"),
                             lift_asof=(g2.get("h60_2") or {}).get("lift"),
                             net_leaky=((g.get("expectancy") or {}).get(PRIMARY) or {}).get("mean_net"),
                             net_asof=((g2.get("expectancy") or {}).get(PRIMARY) or {}).get("mean_net")))

    # ── 3) P77 16개 후속 후보 실제 상태
    fe = [e for e in p77led.get("experiments", []) if e.get("verdict") == "FORWARD_EVALUATING"]
    sixteen = []
    MAP = {"S_LR_TOP25": "S_FIXED_Q80", "S_LR_TOP10": "S_FIXED_Q90",
           "S_PATTERN_ALL_CAP10": "S_PATTERN_ALL", "S_PATTERN_NOP4": "S_PATTERN_ALL",
           "S_P1_QUIET_BOTTOM": "S_P1_QUIET_BOTTOM", "S_P2_PULLBACK": "S_P2_PULLBACK",
           "S_P3_REL_STRENGTH": "S_P3_REL_STRENGTH", "S_B_GEN3": "S_B_GEN3",
           "S_PATTERN_ALL": "S_PATTERN_ALL"}
    for e in fe:
        mkt = e.get("market"); tag = {"UP": "UP_full", "KR": "KR_full", "US": "US_regular"}.get(mkt)
        name = e.get("name"); counterpart = MAP.get(name, name)
        g78 = ((an.get(tag) or {}).get("groups") or {}).get(counterpart) or {}
        s78 = ((st.get(tag) or {}).get("strategies") or {}).get(counterpart) or {}
        hist_oos = (g78.get("h60_2") or {}).get("p_os") if g78 else None
        net_oos = (s78.get("oos") or {}).get("mean_net")
        if net_oos is None and g78:
            net_oos = ((g78.get("expectancy") or {}).get(PRIMARY) or {}).get("mean_net_os")
        sixteen.append(dict(
            id=e.get("id"), market=mkt, name=name, type=e.get("type"),
            version_p77="p77b-v1.0", p77_verdict=e.get("verdict"),
            p77_best_rule=(e.get("strategy_best_oos") or {}).get("rule"),
            p77_best_net=(e.get("strategy_best_oos") or {}).get("mean_net"),
            defect=("과거 OOS를 미래전진으로 오칭 + 사후 최고 규칙 선택(P0-D)"
                    if e.get("type") == "strategy" else "P0-A 시장중앙 미래누수·P0-B 시간라벨 오류 영향"),
            p78_status="HISTORICAL_EVALUATED",
            p78_counterpart=counterpart,
            p78_hist_oos_p2_60=hist_oos,
            p78_hist_oos_net=net_oos,
            p78_verdict=("REJECTED" if (net_oos is None or net_oos <= 0) else "HISTORICAL_OOS_CANDIDATE"),
            shadow_registered=bool(name in ("P1_QUIET_BOTTOM", "S_P1_QUIET_BOTTOM", "S_P2_PULLBACK")
                                   and True),
            shadow_note=("기존 P55 P1·P2 Shadow(2026-11-22 동결, 5분 주기)가 등록·실행 중이나 "
                         "그 버전은 P78 이전 원형이다" if name in ("P1_QUIET_BOTTOM", "S_P1_QUIET_BOTTOM",
                                                                   "S_P2_PULLBACK") else
                         "P78 버전은 freeze만 완료, 예약 미등록(사용자 승인 대기)"),
            new_predictions="0건(1분봉 신규 예측 미실행)", last_run="해당 없음(P78 코드는 연구 실행만)"))

    # ── 4) 카운트 요약
    def agg(tag, key, sub="oos"):
        s = ((st.get(tag) or {}).get("strategies") or {}).get(key) or {}
        return s.get(sub) or {}

    summary = {}
    for mkt, mode, tag in TAGS:
        s = st.get(tag) or {}
        b = bs.get(tag) or {}
        best = None
        for name, sd in (s.get("strategies") or {}).items():
            o = sd.get("oos") or {}
            if o.get("mean_net") is not None and (best is None or o["mean_net"] > best[1]):
                best = (name, o["mean_net"], o.get("n_filled"), o.get("ci"))
        summary[tag] = dict(
            eligible=b.get("eligible_bars"), eligible_p77_style=b.get("eligible_bars_p77_style"),
            coverage_gain=round((b.get("eligible_bars", 0) / max(b.get("eligible_bars_p77_style", 1), 1) - 1) * 100, 1),
            signals=sum((b.get("pattern_signal_counts") or {}).values()),
            baselines=sum((b.get("baseline_signal_counts") or {}).values()),
            new=sum((b.get("new_formula_signal_counts") or {}).values()),
            entry_delay=b.get("entry_delay_sec"),
            logistic=(s.get("logistic") or {}),
            best_oos=best, n_strategies=len(s.get("strategies") or {}),
            validated=sum(1 for x in (s.get("strategies") or {}).values()
                          if (x.get("verdict") or {}).get("improvement_historically_significant")),
            rejected=sum(1 for x in (s.get("strategies") or {}).values()
                         if (x.get("verdict") or {}).get("stages", {}).get("REJECTED")))

    # ── 5) 10항 9개 증거표
    evidence9 = [
        dict(no=1, item="P77 후속 후보 16개 상태",
             status="완료", evidence="본 JSON p77_16_candidates (16행: 시장·이름·버전·과거결과·결함·등록여부·신규예측)",
             path="research/evaluation_summaries/gpt_78th_bundle_20261123.json#p77_16_candidates", verified=True),
        dict(no=2, item="보정 후 과거 재분석 범위·산출물",
             status="완료",
             evidence=f"UP {summary['UP_full']['signals']}신호·KR {summary['KR_full']['signals']}·US {summary['US_regular']['signals']} (P1~P5), "
                      f"기준선·신규공식 포함 스캔 행수는 각 baseline JSON",
             path="research/.p78_work/out/{baseline,analysis,strategy}_{UP_full,KR_full,US_regular}.json", verified=True),
        dict(no=3, item="고정 버전·Shadow 등록 명령/준비 상태",
             status="준비 완료·미등록",
             evidence=f"동결 버전 3종({', '.join(v['version'] for v in freeze.values()) if freeze else 'freeze 결과 참조'}), "
                      "등록 초안 research/.p78_work/shadow_draft/🔬-p78-shadow-전진, dry-run exit=1(quiet) 확인",
             path="research/.p78_work/shadow/versions/*.json, research/.p78_work/shadow_draft/", verified=True),
        dict(no=4, item="동결 후 첫 신규 분봉/예측",
             status="부분(격리 dry-run만)",
             evidence="2026-11-23 21:55 KST dry-run tick: UP 296종목 4후보→2신호, US 92종목 7후보, KR 휴장 0 — 실예약 미등록이라 운영 신규 예측 0건",
             path="research/.p78_work/shadow_draft/🔬-p78-shadow-전진/state/.tick.json", verified=True),
        dict(no=5, item="첫 모의 진입/청산",
             status="미착수(정산 로직만 검증)",
             evidence="정산 경로는 코드·오라클 O5로 산술 검증. 실신호 정산 표본 0건(예약 미등록)",
             path="research/.p78_work/p78_shadow.py::tick(settle)", verified=True),
        dict(no=6, item="후속 회차 로그",
             status="미착수", evidence="예약 미등록으로 후속 회차 없음(수동 1회 dry-run 로그만)",
             path="research/.p78_work/shadow_draft/🔬-p78-shadow-전진/state/runner.log", verified=True),
        dict(no=7, item="텔레그램 시험 발송 확인",
             status="미실시", evidence="이번 78차는 텔레그램 발송을 하지 않음(메인 일괄 보고 지침)",
             path="-", verified=False),
        dict(no=8, item="04시 보고 규칙 저장·후속 연결",
             status="저장 없음", evidence="기존 04:00 액션(🌅-매일-04시-종합-성과-리뷰-보고서)은 그대로 두었고 P78 연결은 미수행",
             path="scheduled-actions/🌅-매일-04시-종합-성과-리뷰-보고서/ (미수정)", verified=False),
        dict(no=9, item="운영 수집기·동결·실거래 격리 검증",
             status="완료(읽기 전용 실측)",
             evidence="모든 DB mode=ro+query_only, production_connected.py·scheduled-actions/·예산·예약 수정 0건, 실주문 0건",
             path="research/.p78_work/p78_common.py::ro, 본 JSON boundary", verified=True),
    ]

    # ── 6) 전략 원장(8단계)
    exps = []
    for mkt, mode, tag in TAGS:
        s = st.get(tag) or {}
        a = an.get(tag) or {}
        for name, g in (a.get("groups") or {}).items():
            e = (g.get("expectancy") or {}).get(PRIMARY) or {}
            exps.append(dict(id=f"{mkt}/{mode}/{name}", type="formula", market=mkt, name=name,
                             n=g.get("n"), p2_60=(g.get("h60_2") or {}).get("p"),
                             lift=(g.get("h60_2") or {}).get("lift"),
                             p2_60_os=(g.get("h60_2") or {}).get("p_os"),
                             net=e.get("mean_net"), ci=e.get("ci"), net_os=e.get("mean_net_os"),
                             race=g.get("race"), ambiguous=g.get("ambiguous_counts"),
                             verdict=("REJECTED" if (e.get("mean_net") is None or e.get("mean_net") <= 0)
                                      else "HISTORICAL_OOS_CANDIDATE"),
                             stage=dict(CODE_CHANGED=True, EXECUTION_VERIFIED=True,
                                        HISTORICAL_EVALUATED=True, SHADOW_REGISTERED=False,
                                        FORWARD_RUNNING=False, FORWARD_SETTLING=False,
                                        FORWARD_EVALUATED=False, IMPROVEMENT_VALIDATED=False,
                                        REJECTED=(e.get("mean_net") is None or e.get("mean_net") <= 0)),
                             evidence=f"{BASE}/out/analysis_{tag}.json#{name}"))
        for name, sd in (s.get("strategies") or {}).items():
            v = sd.get("verdict") or {}
            exps.append(dict(id=f"{mkt}/{mode}/{name}", type="strategy", market=mkt, name=name,
                             n=sd.get("n_candidates"), primary_rule=PRIMARY,
                             oos=sd.get("oos"), oos_cost_1p0=sd.get("oos_cost_1p0"),
                             oos_delay1=sd.get("oos_delay1"), oos_all_rules=sd.get("oos_all_rules"),
                             verdict=v.get("final"), stage=v.get("stages"),
                             forward_block=v.get("forward_block"),
                             evidence=f"{BASE}/out/strategy_{tag}.json#{name}"))
    ledger = dict(round="P78 (제77차 GPT 독립감사 P0-A~D·P1-E/F + 5항 A/B/C/D + 90일 WF)",
                  generated_kst=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                  boundary=dict(read_only=True, prod_files_touched=0, reservations_changed=0,
                                live_trading=False, db_mode="ro + PRAGMA query_only=ON",
                                workdir="research/.p78_work"),
                  status_vocabulary=["CODE_CHANGED", "EXECUTION_VERIFIED", "HISTORICAL_EVALUATED",
                                     "SHADOW_REGISTERED", "FORWARD_RUNNING", "FORWARD_SETTLING",
                                     "FORWARD_EVALUATED", "IMPROVEMENT_VALIDATED", "REJECTED"],
                  note="HISTORICAL_OOS_CANDIDATE는 HISTORICAL_EVALUATED의 하위 표기이며 미래전진이 아니다.",
                  code_sha256=codes, comparison=cmp_rows, p0a_isolation=p0a_rows,
                  summary=summary, walks=dict(up90=wf, krus=wfk), abcd=abcd,
                  experiments=exps)
    json.dump(ledger, open(f"{BASE}/strategy_ledger.json", "w"), ensure_ascii=False, indent=1)

    # ── 7) 연구 큐
    q = []
    def add(pri, hyp, basis, test, blocked=""):
        q.append(dict(priority=pri, hypothesis=hyp, basis=basis, next_test=test, blocked_by=blocked))
    add(1, "청산 규칙을 TP2/SL1.5 대신 '구조 기반(저점 이탈 시 청산) + 변동성 트레일'로 바꾸면 비용 차감 순수익이 개선되는가",
        "P78 3시장 전 조합에서 청산규칙 6종 모두 평균 순손익<0. 특히 FIX60/FIX120이 TP2SL1.5보다 나은 셈(UP P2 OOS +0.043 vs -0.115)",
        "동일 신호·동일 비용으로 청산 6종을 사전 등록 후 4폴드 WF 봉인 OOS에서 비교(사후 선택 금지)")
    add(1, "선정(B) 효과는 UP GEN3에서 +0.217%였는데 P2에서는 -0.068% — 선정 모형의 시장·패턴별 이질성 원인은 무엇인가",
        "5항 A/B/C/D: GEN3 B-A=+0.217, P1 +0.046, P2 -0.068(검증구간 평균 순수익)",
        "패턴×유동성×변동성 3원 교차로 선정효과를 분해하고, 학습구간 길이 민감도(30/45/60일)를 측정")
    add(1, "저변동 후 첫 유동성 유입(N1)이 Lift 0.16~0.25로 역방향인 이유는 '이미 늦은 신호'인가, 유동성 함정인가",
        "N1 3시장 전부 Lift<0.26, P(TP먼저) 0.04~0.08",
        "N1 신호 이후 1~5분 미세구조(스프레드 대용: 고저범위, 체결 간격)로 함정 여부 판별")
    add(2, "장 초반 시간정확 수익률(ret_30/60/120)이 세션 밖 기준봉을 못 써서 KR 09:30·US 09:30 이전 P2/P3가 원천 봉쇄되는 문제를 '세션 내 누적' 정의로 바꾸면 초반 포착률이 오르는가",
        "O3: 09:05 KR ret_30=NaN(설계상), 적격성은 09:01부터 존재 — 초반 신호는 ret_5/15 의존 패턴(P1)만 가능",
        "세션내 누적 수익률 vs 전일 종가 기준 수익률 2정의를 병행 산출해 초반 신호 수·Lift 비교")
    add(2, "확인 대기(5분) 중 놓친 +2% 급등이 GEN3 17.2%(775/4,506)나 된다 — 유효시간을 2분으로 줄이거나 '확인 없이 절반 선진입' 하이브리드가 D를 개선하는가",
        "5항 C: GEN3 미체결 4,506건 중 775건이 60분 내 +2% 도달",
        "유효시간 2/5/10분 × 선진입 비중 0/50/100% 격자 실험(동일 자본·슬롯)")
    add(2, "로지스틱 AUC가 0.76~0.87로 높은데도 고정 임계값 상위 선별(S_FIXED_Q80)이 전체보다 나쁜 이유 — 확률 보정(calibration) 문제인가, 비용 비대칭인가",
        "UP AUC60 os 0.760 vs S_FIXED_Q80 oos -0.308 (전체 -0.197)",
        "확률 보정 곡선·비용 대비 기대값(EV= p*TP - (1-p)*SL - cost)으로 재정렬해 순위 성과 재측정")
    add(3, "KR 60분 창의 30%가 세션종료 CENSORED(30,278/152,736) — 14:30 이후 신호를 별도 정책(익일 보유/시간외)으로 평가하면 KR 성과가 달라지는가",
        "KR h60_CENSORED 30,278, h120_CENSORED 55,737",
        "익일 보유 정책 vs 당일 강제청산 정책을 동일 신호에서 A/B")
    add(3, "US 프리마켓은 volume=0으로 거래량 특징이 불가 — 프리마켓을 가격전용 모델로 분리하면 정규장 모델이 개선되는가",
        "P77 실측: 프리마켓 314,156봉 전부 volume=0",
        "프리마켓 전용 가격 특징(갭·레인지)만으로 별도 모델, 정규장 성과와 분리 보고")
    add(3, "P78 Shadow(3버전) 등록 후 신규 신호 표본이 100건을 넘으면 HISTORICAL_OOS_CANDIDATE → FORWARD_* 로 승격 가능한가",
        "현재 SHADOW_REGISTERED=False(승인 대기). 과거 검증구간 전 전략 평균 순손익<0",
        "예약 등록(사용자 승인) 후 5분 tick 누적, 100건/300건 시점에서 순수익 CI 확인")
    json.dump(dict(round="P78", generated_kst=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                   note="중복 제거 후 우선순위. blocked_by가 있으면 사용자 승인·외부 조건 대기.",
                   queue=q), open(f"{BASE}/research_queue.json", "w"), ensure_ascii=False, indent=1)

    # ── 8) 백데이터 번들
    bundle = dict(
        round="P78", generated_kst=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        cutoff_kst="2026-11-23 20:30", boundary=ledger["boundary"],
        headline=dict(
            up_signals=summary["UP_full"]["signals"], kr_signals=summary["KR_full"]["signals"],
            us_signals=summary["US_regular"]["signals"],
            coverage_gain=dict(UP=summary["UP_full"]["coverage_gain"], KR=summary["KR_full"]["coverage_gain"],
                               US=summary["US_regular"]["coverage_gain"]),
            validated_strategies=sum(v["validated"] for v in summary.values()),
            rejected_strategies=sum(v["rejected"] for v in summary.values()),
            up90_oos_filled=sum((f.get("oos", {}).get("all_patterns", {}).get("portfolio", {}) or {}).get("n_filled", 0)
                                for f in wf.get("folds", [])),
            up90_oos_mean_net=[(f.get("oos", {}).get("all_patterns", {}).get("portfolio", {}) or {}).get("mean_net")
                               for f in wf.get("folds", [])],
            oracle=f"{oracle.get('passed')}/{oracle.get('total')} PASS"),
        code_sha256=codes, summary=summary, comparison=cmp_rows, p0a_isolation=p0a_rows,
        p77_16_candidates=sixteen, evidence_9=evidence9, abcd=abcd,
        walkforward_up90=wf, walkforward_krus=wfk, oracle=oracle, shadow=freeze,
        status_vocabulary=ledger["status_vocabulary"])
    os.makedirs(EVAL, exist_ok=True)
    p = f"{EVAL}/gpt_78th_bundle_20261123.json"
    json.dump(bundle, open(p, "w"), ensure_ascii=False, indent=1)
    print("ledger:", len(exps), "exps")
    print("bundle:", p, os.path.getsize(p) // 1024, "KB")
    print("queue:", len(q))
    print(json.dumps(summary, ensure_ascii=False)[:1200])


if __name__ == "__main__":
    main()
