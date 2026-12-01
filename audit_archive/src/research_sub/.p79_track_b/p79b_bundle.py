#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙B 백데이터 번들 생성 — 산출물에서 수치를 모아 GPT 전달용 JSON 한 벌로 묶는다."""
from __future__ import annotations

import hashlib
import json
import os
import sys

import polars as pl

sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import p78_common as C

ROOT = "<WORKSPACE>"
OUT = f"{ROOT}/research/.p78_work/out"
DST = f"{ROOT}/research/.p79_track_b"
TGT = f"{ROOT}/research/evaluation_summaries/gpt_79th_track_b_20261123.json"
RULE = "TP2_SL1.5_120"


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def main():
    audit = json.load(open(f"{DST}/early_expiry_audit.json", encoding="utf-8"))
    abcd = json.load(open(f"{DST}/abcd_v2_UP.json", encoding="utf-8"))
    dec = json.load(open(f"{DST}/c_entry_decomposition.json", encoding="utf-8"))
    queue = json.load(open(f"{DST}/research_queue_updated.json", encoding="utf-8"))
    ver = json.load(open(f"{ROOT}/research/test_results/verify_p79_track_b_20261123.json", encoding="utf-8"))
    p78abcd = json.load(open(f"{OUT}/abcd_UP.json", encoding="utf-8"))
    strat = {t: json.load(open(f"{OUT}/strategy_{t}.json", encoding="utf-8")) for t in ("UP_full", "KR_full", "US_regular")}
    t = pl.read_parquet(f"{DST}/trades_UP.parquet")

    # 1) 조기만기 감사 — 규칙·시장별 표
    sec1 = dict(
        code_paths=[
            dict(path="research/.p78_work/p78_common.py::exits", defect=(
                "fixed(): status!=OK 이어도 k>=j0 이면 SESSION_END/TIME 사유로 마지막 완결봉 종가 손익을 낸다. "
                "tpsl(): SL/TP 미도달 시 같은 방식으로 TIME 손익. CENSORED/NOT_MATURED 는 상태만 기록되고 손익은 확정치로 저장."),
                 impact="전 시장 신호 원장(signals_*.parquet)의 {rule}_net 이 오염"),
            dict(path="research/.p78_work/p78_scan.py", defect="위 exits() 결과를 그대로 저장. 상태(h{H}_status, {rule}_reason)는 보존 → 사후 식별 가능",
                 impact="원장에 조기만기 행이 확정 손익으로 기록"),
            dict(path="research/.p78_work/p78_strategy.py::portfolio", defect="net!=None 만 거래로 채택. reason/status 무시 → 조기만기 행이 실현손익·슬롯해제에 그대로 반영",
                 impact="strategy_*.json 전체 성과"),
            dict(path="research/.p78_work/p78_abcd.py::trades", defect="동일(RULE_net 직접 사용). C 재체결도 C.exits() 재사용",
                 impact="abcd_UP.json A/B/C/D"),
            dict(path="research/.p78_work/p78_wf.py::scan_archive", defect="sess_end=None·data_end=마지막봉+60 으로 exits 호출 → UP 자료 말단 행이 TIME 유한손익. WF `mk()`도 그대로 사용",
                 impact="walkforward_UP90.json / walkforward_KRUS.json"),
            dict(path="research/.p78_work/p78_shadow.py::settle", defect="np.isfinite(ex['net']) 이면 SETTLED — NOT_MATURED 도 확정(2-A 지시의 결함과 동일 뿌리, 수정은 트랙A 범위)",
                 impact="Shadow 원장(등록 전 dry-run)")],
        market_tables={mk: {r: {k: v for k, v in m["rules"][r].items()} for r in m["rules"]}
                       for mk, m in audit["markets"].items()},
        pools={mk: m["pools"] for mk, m in audit["markets"].items()},
        headline_filled=dict(
            note="P78 보고의 '검증구간 체결' 426/95/58건 구성과, 조기만기 제외 시 값",
            UP=audit["markets"]["UP"]["pools"]["pattern"]["oos_before"]["filled"],
            KR=audit["markets"]["KR"]["pools"]["pattern"]["oos_before"]["filled"],
            US=audit["markets"]["US"]["pools"]["pattern"]["oos_before"]["filled"]),
        reading=("UP은 조기만기 0.24%(149/62,289)로 영향 없음. KR 28.0%·US 36.0%는 창 미완결 상태로 손익이 확정된 행이며, "
                 "이들은 평균이 0 근처(KR +0.011, US −0.069)라 전체 평균을 0 쪽으로 끌어당겨 손실을 과소표시했다. "
                 "P78 보고의 'KR 60분 창 19.8% CENSORED 분리'는 확률표(analysis)에서만 지켜졌고 손익 레이어에는 적용되지 않았다."))

    # 2) A/B/C/D 재산출
    old_new = {}
    for name in ("B_GEN3", "P1_QUIET_BOTTOM", "P2_PULLBACK"):
        mine, ref = abcd["sets"][name], p78abcd["sets"][name]
        rows = {}
        for key, refkey in (("A", "A"), ("B", "B"), ("C_old", "C"), ("D_old", "D"),
                            ("C_new", None), ("D_new", None), ("C_nocap", None), ("C_carry", None), ("D_carry", None)):
            o = mine["results"][key]["oos"]
            r = dict(net_per_sent=o["net_per_sent"], filled_n=o["filled_n"],
                     trade=o["trade"], portfolio=o["portfolio"])
            if refkey:
                r["p78_filled_mean"] = (ref["res"][refkey]["oos"] or {}).get("mean_net")
                r["p78_portfolio_return_pct"] = (ref["res"][refkey]["oos"] or {}).get("portfolio_return_pct")
                r["reproduction_gap"] = None if r["portfolio"] is None else round(
                    (r["portfolio"]["mean_net"] or 0) - (r["p78_filled_mean"] or 0), 6)
            rows[key] = r
        old_new[name] = dict(n=mine["n"], threshold_q70=mine["threshold_q70"], n_selected=mine["n_selected"],
                             rows=rows, effects=mine["effects"],
                             entry_decomposition=dec.get(f"{name}|oos"),
                             unfilled_breakdown=mine["results"]["C_new_unfilled_breakdown"])
    fills = {}
    for name in ("B_GEN3", "P1_QUIET_BOTTOM", "P2_PULLBACK"):
        s = t.filter(pl.col("pattern") == name)
        fills[name] = dict(
            n=s.height,
            c_old_filled=s.filter(pl.col("c_old_filled")).height,
            c_new_filled=s.filter(pl.col("c_new_filled")).height,
            c_nocap_filled=s.filter(pl.col("c_nocap_filled")).height,
            c_carry_filled=s.filter(pl.col("c_carry_filled")).height,
            c_new_reasons={k: v for k, v in
                           s.filter(~pl.col("c_new_filled")).select(pl.col("c_new_reason").value_counts())
                           .unnest("c_new_reason").rows()},
            wait_median_old=float(s.filter(pl.col("c_old_filled"))["c_old_wait"].median() or 0),
            wait_median_new=float(s.filter(pl.col("c_new_filled"))["c_new_wait"].median() or 0))
    sec2 = dict(setup=abcd["setup"], definition=abcd["definition"], sets=old_new, fills=fills)

    # 3) 이질성 분해
    sec3 = {}
    for name in ("B_GEN3", "P1_QUIET_BOTTOM", "P2_PULLBACK"):
        d = abcd["sets"][name]["decomposition"]
        sec3[name] = dict(all=d["all"], oos=d["oos"],
                          effects=dict(paired_same_candidate_vs_A=abcd["sets"][name]["effects"]["paired_same_candidate_vs_A"],
                                       fill_overlap_with_A=abcd["sets"][name]["effects"]["fill_overlap_with_A"]))
    sec3["answer"] = dict(
        question="B가 실제 손실 후보를 골라냈는가, 아니면 거래 수나 종목 구성이 달라져 평균만 개선됐는가?",
        verdict=("대부분 후자다. 후보 단위(동일 진입·청산·동일 비용)로 보면 B가 제외한 집단이 B보다 나쁜 것은 "
                 "GEN3 학습구간에서만 유의(+0.162, CI [0.088,0.235])하고, 검증구간에서는 GEN3 +0.070(CI [−0.044,+0.183]), "
                 "P1 −0.127, P2 −0.039 로 유의성이 사라지거나 부호가 뒤집힌다. p_tp 순위와 실현손익의 순위상관은 "
                 "GEN3 −0.001 / P1 −0.040 / P2 −0.027 로 사실상 0이고, 확률 5분위도 단조가 아니다. "
                 "P78 표의 B−A(+0.217/+0.046/−0.068)는 슬롯 3·쿨다운 아래에서 '어떤 후보가 체결됐는가'가 바뀐 효과이며, "
                 "B 체결집합과 A 체결집합의 중복은 GEN3 31.3%·P1 68.0%·P2 47.1% 로 구성이 크게 달라진다."),
        evidence=dict(
            B_vs_excluded_ci={k: abcd["sets"][k]["decomposition"]["oos"]["B_vs_excluded"] for k in sec3 if isinstance(sec3[k], dict) and "oos" in sec3[k]},
            spearman={k: abcd["sets"][k]["decomposition"]["oos"].get("p_tp_spearman_vs_net") for k in ("B_GEN3", "P1_QUIET_BOTTOM", "P2_PULLBACK")},
            avg_win_loss_shift={k: dict(
                B_win=abcd["sets"][k]["decomposition"]["oos"]["B_selected"].get("avg_win"),
                B_loss=abcd["sets"][k]["decomposition"]["oos"]["B_selected"].get("avg_loss"),
                excl_win=abcd["sets"][k]["decomposition"]["oos"]["A_excluded_by_B"].get("avg_win"),
                excl_loss=abcd["sets"][k]["decomposition"]["oos"]["A_excluded_by_B"].get("avg_loss"))
                for k in ("B_GEN3", "P1_QUIET_BOTTOM", "P2_PULLBACK")}))

    # 4) 성과 정정 · 대기열
    sec4 = dict(
        labels=dict(
            UP=dict(n=426, mean_net_pct=-0.1974, type="과거 재생 모의체결(HISTORICAL_REPLAY)",
                    early_expiry_among_filled=3, mean_excluding_early=-0.1940),
            KR=dict(n=95, mean_net_pct=-0.7598, type="과거 재생 모의체결(HISTORICAL_REPLAY)",
                    early_expiry_among_filled=21, mean_excluding_early=-0.8266),
            US=dict(n=58, mean_net_pct=-0.3663, type="과거 재생 모의체결(HISTORICAL_REPLAY)",
                    early_expiry_among_filled=10, mean_excluding_early=-0.4313)),
        p1_B=dict(mean_net_pct=-0.1823, baseline_A_pct=-0.2283, delta_pp=0.0460,
                  note="P78 보고의 'P1 B +0.046%'는 수준이 아니라 기준선 대비 차이(%p)였다. 수준은 −0.182%.",
                  candidate_level_check=dict(B_mean=-0.1531, excluded_mean=-0.0257,
                                             note="후보 단위에서는 B가 제외한 집단보다 나쁘다 → +0.046%p는 체결집합 구성효과")),
        other_markets_replay=dict(
            note="KR/US의 A/B/C/D·패턴 전략 수치는 모두 과거 재생이며, 조기만기(세션종료/자료말단) 확정 손익이 22~36% 섞여 있다",
            KR_pattern_oos=dict(before=-0.7598, after_excluding_early=-0.8266),
            US_pattern_oos=dict(before=-0.3663, after_excluding_early=-0.4313)),
        queue=queue)

    bundle = dict(
        round="P79 트랙B", title="조기만기 전수감사 · A/B/C/D 재산출(확인 후 첫 관측가) · 동일 후보 ID 이질성 분해",
        generated_kst=C.datetime.now(C.KST).strftime("%Y-%m-%d %H:%M:%S"),
        cutoff_kst=abcd["cutoff_kst"], cost_pct=0.2, primary_rule=RULE,
        boundary=dict(read_only=True, db_access="mode=ro + PRAGMA query_only=ON",
                      writes_only="research/.p79_track_b/ · research/reports/ · research/evaluation_summaries/ · research/test_results/",
                      track_a_paths_touched=0, telegram_sent=0, scheduled_actions_registered=0),
        section1_early_expiry_audit=sec1, section2_abcd_v2=sec2,
        section3_heterogeneity=sec3, section4_corrections_queue=sec4,
        verification=dict(total=ver["total"], passed=ver["passed"],
                          items=[dict(item=v["item"], result=v["result"]) for v in ver["items"]],
                          path="research/test_results/verify_p79_track_b_20261123.json"),
        files={p: dict(bytes=os.path.getsize(p), sha256=sha(p)) for p in (
            f"{DST}/p79b_audit_early_expiry.py", f"{DST}/p79b_abcd_v2.py", f"{DST}/p79b_verify.py",
            f"{DST}/early_expiry_audit.json", f"{DST}/abcd_v2_UP.json", f"{DST}/trades_UP.parquet",
            f"{DST}/c_entry_decomposition.json", f"{DST}/research_queue_updated.json",
            f"{ROOT}/research/reports/gpt_79th_track_b_20261123.md") if os.path.exists(p)})
    json.dump(bundle, open(TGT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(f"[bundle] written {TGT} bytes={os.path.getsize(TGT)}")


if __name__ == "__main__":
    main()
