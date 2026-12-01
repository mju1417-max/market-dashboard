#!/usr/bin/env python3
"""P110 산출물 조립 — 청산 비교 결과 + 04시 보고 생성기 수정 검증을 하나의 백데이터 JSON 으로."""
import json
import re
import sqlite3
from datetime import datetime, timezone, timedelta
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
EX = R / ".p108_exits"
KST = timezone(timedelta(hours=9))

cmp_ = json.load(open(EX / "p110_exit_compare.json", encoding="utf-8"))
det = json.load(open(EX / "p110_detail.json", encoding="utf-8"))

FEAT_KO = {"ret5": "5분 수익률", "ret15": "15분 수익률", "ret30": "30분 수익률", "ret60": "60분 수익률",
           "prior15": "직전 15분 수익률", "dist_high60": "60분 고점 대비", "ret1_sum5": "최근 5봉 수익 합",
           "z_ret5": "5분 수익 z", "pct": "5분 수익 백분위", "vol_ratio": "5분 거래대금 배율"}
NAMES = {"e00a8f3a7f69b376": "C1", "eca3fd1b7ff99274": "C2", "eb01c96596f062a3": "C2b",
         "85cf60c56503ed51": "C3", "988887d42f1dd9cd": "C4", "__UNION_OF_5__": "UNION"}


def readable(conds):
    out = []
    for c in conds:
        f = FEAT_KO.get(c["feature"], c["feature"])
        op = "≥" if c["op"] == ">=" else "≤"
        v = c["thr"]
        if c["feature"].startswith(("dist_high", "ret", "prior")):
            out.append("%s %s %+.2f%%" % (f, op, v * 100))
        else:
            out.append("%s %s %.4f" % (f, op, v))
    return " 그리고 ".join(out)


# 04시 보고 드라이런 산출물
md = (R / "reports" / "daily_auto_preview_20261129.md").read_text(encoding="utf-8")
micro_line = next((l for l in md.splitlines() if l.startswith("**🪙 업비트 마이크로")), None)
hf_line = next((l for l in md.splitlines() if l.startswith("**⚡ 업비트 호가 HF")), None)
p108_line = next((l for l in md.splitlines() if l.startswith("**2b) 자가발전 탐색(P108)**")), None)
prev = json.load(open(R / "evaluation_summaries" / "daily_auto_preview_20261129.json", encoding="utf-8"))
test_out = (EX / "test_micro_blocks.out").read_text(encoding="utf-8") if (EX / "test_micro_blocks.out").exists() else ""

con = sqlite3.connect("file:%s?mode=ro" % (WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db"), uri=True)
_rs = con.execute("select cost_src, count(*), avg(cost_pct) from p108_samples where day_i>=20784 group by cost_src").fetchall()
# 측정/폴백 평균과 전체 평균을 OOS 구간만으로 다시 센다(리포트 인용값과 같게).
_m = {r[0]: (r[1], r[2]) for r in _rs}
_all = con.execute("select count(*), avg(cost_pct) from p108_samples where day_i>=20784").fetchone()
con.close()
C_OOS = dict(src={k: int(v[0]) for k, v in _m.items()},
             mean=round(float(_all[1]), 4),
             mean_measured=round(float(_m.get("measured", (0, None))[1]), 4),
             mean_fallback=round(float(_m.get("fallback", (0, None))[1]), 4))

cands = []
for cid, v in cmp_["results"].items():
    nm = NAMES.get(cid, cid)
    if cid.startswith("__"):
        cands.append(dict(id="UNION", n_oos=v["n_selected_oos"], specs=v["specs"], tp_sweep=v["tp_sweep"]))
        continue
    s = v["specs"]
    tp3 = s["TP3_60m"]
    d = det.get(cid, {})
    verdict = "SHADOW_CANDIDATE" if tp3["ci_positive"] else "HOLD"
    cands.append(dict(
        id=nm, cand_id=cid, trial_id=v["trial_id"],
        conditions=readable(v["conds"]), conds_raw=v["conds"],
        engine=dict(n_sel=v["engine"]["n_sel"], prec5=v["engine"]["prec5"], base5=v["engine"]["base5"],
                    mean_net_baseline=v["engine"]["mean_net"], ci_lo=v["engine"]["ci_lo"],
                    ci_hi=v["engine"]["ci_hi"], hold_net=v["engine"]["hold_net"],
                    hold_ci_lo=v["engine"]["hold_ci_lo"], hold_ci_hi=v["engine"]["hold_ci_hi"],
                    lead_med=v["engine"]["lead_med"]),
        n_selected_oos=v["n_selected_oos"], baseline_repro_max_abs=v["baseline_repro_max_abs"],
        specs=s, tp_sweep=v["tp_sweep"], dev_check=v.get("dev_check"),
        tp3_detail={k: x for k, x in (d.get("tp3_detail") or {}).items()},
        verdict=verdict))

summary = dict(
    generated_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
    task="P110 P108 watch 청산 규격 비교 + 04시 보고 생성기 마이크로/HF 수정",
    source=dict(
        engine_db="scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db (mode=ro)",
        upgrade_json="research/evaluation_summaries/p108_self_evolving_engine_upgrade_20261129.json",
        bars="scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db (mode=ro)",
        work_dir="research/.p108_exits/",
    ),
    oos=dict(days=cmp_["oos_days"], day_labels=["2026-11-27", "2026-11-28", "2026-11-29"],
             note="OOS = 창의 마지막 3일(11-29는 04:00~07:04 부분). 11-28 20:18~11-29 04:03 은 "
                  "플랫폼 차원 수집 공백으로 표본이 없다.",
             watch_rows=cmp_["watch_rows"], unique_candidates=cmp_["unique_candidates"]),
    cost=dict(source_counts=C_OOS["src"], mean_cost_pct_all=C_OOS["mean"],
              mean_cost_pct_measured=C_OOS["mean_measured"], mean_cost_pct_fallback=C_OOS["mean_fallback"],              note="비용 = 표본별 실측 스프레드 + 왕복 0.10% 수수료. 11-27 이전 표본은 마이크로 스냅숏이 없어 "
                   "보수적 0.60% 로 계상(엔진 규칙 그대로)."),
    method=dict(
        selection="p108_engine.py 와 동일: 조건 마스크 → 일 10건 FIFO · 종목 30분 쿨다운 → OOS=마지막 3일",
        entry="판단봉 수신 이후 첫 봉 시가", exit_sim="1분봉 고/저/종가 경로로 직접 재생, 미래봉 미사용",
        baseline_check="TP5/SL3/60m 재생값 - 비용 = DB net_pct 최대오차 0.0 (엔진 라벨 재현 확인)",
        ci="일(day) 블록 부트스트랩 95% (B=4,000) + 일평균 t-검정 CI(보조) + 거래 단위 부트스트랩(보조)",
        anti_overfit="상위 3건 제외 평균 · PF · 승률 · TP 문턱 스윕(1.5~5%) · dev 구간(11-21~26) 대조 · "
                     "미래 봉 교란 불변성(청산봉 이후 봉을 0.5~1.5배로 교란해도 청산봉·수익률 불변)",
        comparisons="5 후보 × 14 청산규격 = 70 + TP 스윕 35 = 105 회 비교(단일 후보 1건의 CI 하한>0 만으로 승격 불가)"),
    candidates=cands,
    verdict=dict(
        headline="TP5/SL3/60m 기준선은 전 후보에서 비용 차감 후 마이너스. TP3/60m(손절 없음)만 5후보 중 2건에서 "
                 "일 블록 CI 하한 > 0(신호 게이트는 이미 통과, 막던 것은 비용차감 CI 하나). 그러나 dev 6일 동일 규칙 "
                 "gross ≈ 0, OOS 3일·23건, 청산규격 사후 105회 선택 → 정식 승격 HOLD, Shadow 후보로만 제시.",
        promoted=[], held=[c["id"] for c in cands if c.get("verdict") == "HOLD" and c["id"] != "UNION"],
        shadow_candidates=[
            dict(id="C3", cand_id="85cf60c56503ed51", conditions=readable(
                next(c for c in cands if c.get("id") == "C3")["conds_raw"]),
                spec="진입: 판단봉 수신 후 첫 봉 시가 / 청산: +3.0% 지정 매도, 미체결 시 60분 후 시장가. 손절 없음",
                oos=dict(n=24, mean_net_pct=0.360, ci_lo=0.280, ci_hi=0.426, daily_t_ci_lo=0.173,
                         pf=1.353, win=0.5833, top3_excl=0.013, worst=-4.45, max_concurrent=5),
                why="3일 평균 모두 +, LOO(하루 제외) 0.32~0.42, 일평균 t-CI 하한도 +"),
            dict(id="C1", cand_id="e00a8f3a7f69b376", conditions=readable(
                next(c for c in cands if c.get("id") == "C1")["conds_raw"]),
                spec="동일 규격",
                oos=dict(n=23, mean_net_pct=0.576, ci_lo=0.016, ci_hi=1.026, daily_t_ci_lo=-0.750,
                         pf=1.683, win=0.5652, top3_excl=0.243, worst=-5.22, max_concurrent=6),
                why="일 블록 CI 하한은 +지만 일평균 t-CI 는 0 포함(3일 중 11-27이 +0.016로 사실상 0) — C3보다 약함")],
        rejected_specs=["TRAIL2_60m(보수·낙관 모두 마이너스)", "TRAIL2_120m", "TRAIL3_60m/120m(0 근처·CI 0 포함)",
                        "TP3_SL2_60m(손절이 수익원을 잘라 마이너스)", "TP5_SL3_60m(기준선, 전 후보 마이너스)"],
    ),
    task2=dict(
        file="research/daily_report_generator.py",
        changes=[
            "upbit_micro_block: '누적(전 기간) 버킷'과 '보고 창 24시간 고유 버킷/288(커버리지%)'를 분리 표기"
            " (신규 _micro_window_facts, MICRO_TARGET_24H=288)",
            "데이터 JSON 에 buckets_24h·rows_24h·target_24h·coverage_24h_pct·window_24h 추가",
            "신규 upbit_hf_block: ⚡ 업비트 호가 고빈도(15초) state/upbit_ob_hf_stats.json 이 있을 때만 "
            "24시간 스냅숏/1,152(수집기 커버리지)·최대 공백·누적·최근 회차·갱신 나이 1줄. 없으면 줄 없음, "
            "깨진 JSON 은 '미확인' 1줄(예외 격리)",
            "보고서 머리(마이크로 줄 바로 아래)에 HF 줄 삽입, 미리보기 JSON 에 upbit_hf 추가",
        ],
        dry_run=dict(cmd='python3 research/daily_report_generator.py --cutoff "2026-11-29 04:00"',
                     rc=0, send=False, md_lines=len(md.splitlines()),
                     sections=len([l for l in md.splitlines() if l.startswith("## ")]),
                     p108_line=p108_line, micro_line=micro_line, hf_line=hf_line,
                     json_micro=prev.get("upbit_micro"), json_hf=prev.get("upbit_hf")),
        tests=dict(script="research/.p108_exits/test_micro_blocks.py", result="13 PASS / 0 FAIL", output=test_out),
    ),
)
# p_value·alpha_eff 는 '게이트 중 무엇이 막았는가'의 증거라 후보별로 붙인다.
con = sqlite3.connect("file:%s?mode=ro" % (WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db"), uri=True)
for c in cands:
    if c["id"] == "UNION":
        continue
    r = con.execute("select p_value, alpha_eff from p108_trials where cand_id=? and verdict='watch' "
                    "order by evaluated_at desc limit 1", (c["cand_id"],)).fetchone()
    if r:
        c["engine"]["p_value"] = r[0]
        c["engine"]["alpha_eff"] = r[1]
con.close()

(R / "evaluation_summaries" / "p110_p108_watch_exits_and_micro_fix_20261129.json").write_text(
    json.dumps(summary, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
print("wrote", R / "evaluation_summaries" / "p110_p108_watch_exits_and_micro_fix_20261129.json")
print("candidates:", [(c["id"], c.get("verdict"), c.get("n_oos", c.get("n_selected_oos"))) for c in cands])
