#!/usr/bin/env python3
"""P77 트랙B — 전략 실험 원장 생성(성공·실패 전부 보존, 6단계 판정 포함).

산출물: research/.p77_track_b/strategy_ledger.json
"""
import json
import os
import sys
from datetime import datetime, timezone, timedelta

BASE = "<WORKSPACE>/research/.p77_track_b"
OUT = f"{BASE}/out"
KST = timezone(timedelta(hours=9))
TAGS = [("UP", "full"), ("KR", "full"), ("US", "regular"), ("US", "extended")]
PATTERNS = ["P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT", "P5_QB_REL"]
BASELINES = ["B_GEN3", "B_ZVOL", "B_GEN16", "B_S3"]
BASEMKT = {"UP": "B_GEN3", "KR": "B_GEN3", "US": "B_GEN16"}
CODE = {
    "P1_QUIET_BOTTOM": dict(file="research/.p77_track_b/p77b_common.py", func="pattern_masks:p1",
                            version="p77b-v1.0", desc="변동성압축(rng15/rng120<=0.35)+거래량고갈(voldry<=0.70)+4시간 하단(pos240<=0.40)+60분 저점 유지+5분 반등/거래량 첫 증가"),
    "P2_PULLBACK": dict(file="research/.p77_track_b/p77b_common.py", func="pattern_masks:p2",
                        version="p77b-v1.0", desc="120분 +1.5% 선행 상승 후 60분 고점 대비 -0.6~-3.0% 눌림, 눌림 거래량 감소(volx15<=0.85), 20분선 위, 3분 반등"),
    "P3_REL_STRENGTH": dict(file="research/.p77_track_b/p77b_common.py", func="pattern_masks:p3",
                            version="p77b-v1.0", desc="시장 중앙 30분 수익률 대비 +1.0%p 상대강도, 시장 중앙<=0(약세), 30분 +0.3%, 거래량 1.2배, 60분 +8% 이하"),
    "P4_SQUEEZE_BREAKOUT": dict(file="research/.p77_track_b/p77b_common.py", func="pattern_masks:p4",
                                version="p77b-v1.0", desc="60/240 변동성 압축(<=0.45), 240분 레인지<=6%, 60분 고점 돌파, 5분 거래량 1.8배"),
    "P5_QB_REL": dict(file="research/.p77_track_b/p77b_common.py", func="pattern_masks:p5",
                      version="p77b-v1.0", desc="P1 조용한바닥 + 상대강도 30분>=0 결합"),
    "B_GEN3": dict(file="research/.p77_track_b/p77b_scan.py", func="main:B_GEN3",
                   version="p77b-v1.0", desc="동결 GEN3 재현(일중위치<=0.15, 60분 -1.5%, 60분 거래대금>=1천만원)"),
    "B_GEN16": dict(file="research/.p77_track_b/p77b_scan.py", func="main:B_GEN16",
                    version="p77b-v1.0", desc="동결 GEN16 재현(ATR60>=0.60%, 60분 거래대금 증가·$1M, 시장 중앙 60분<=-0.38%)"),
    "B_ZVOL": dict(file="research/.p77_track_b/p77b_scan.py", func="main:B_ZVOL",
                   version="p77b-v1.0", desc="ZVOL2.5 재현(5분 거래대금 Z>=2.5, 5분 +1%, 60분 10억원)"),
    "B_S3": dict(file="research/.p77_track_b/p77b_scan.py", func="main:B_S3",
                 version="p77b-v1.0", desc="S3 재현(60분 +3%, 10분 고점 대비 -0.5%, 2분 +0.6%, 2분 거래량 2.5배)"),
}
STRAT_CODE = {
    "S_P1_QUIET_BOTTOM": "P1 단독", "S_P2_PULLBACK": "P2 단독", "S_P3_REL_STRENGTH": "P3 단독",
    "S_P4_SQUEEZE_BREAKOUT": "P4 단독", "S_P5_QB_REL": "P5 단독",
    "S_B_GEN3": "GEN3 기준선", "S_B_GEN16": "GEN16 기준선", "S_B_ZVOL": "ZVOL 기준선", "S_B_S3": "S3 기준선",
    "S_LR_TOP25": "로지스틱(P+2%/60분) 상위 25%", "S_LR_TOP10": "로지스틱 상위 10%",
    "S_PATTERN_ALL": "P1~P5 전체 + 로지스틱 순위", "S_PATTERN_ALL_CAP10": "P1~P5 + 일 10건 상한",
    "S_PATTERN_NOP4": "P1~P3·P5 + P4 회피 필터",
}


def load(p):
    return json.load(open(p)) if os.path.exists(p) else None


def stage_block(code_changed, exec_ok, hist_ok, fwd_ok, improved, rejected, ev):
    return {
        "CODE_CHANGED": dict(done=code_changed, evidence=ev.get("code")),
        "EXECUTION_VERIFIED": dict(done=exec_ok, evidence=ev.get("exec")),
        "HISTORICAL_EVALUATED": dict(done=hist_ok, evidence=ev.get("hist")),
        "FORWARD_EVALUATING": dict(done=fwd_ok, evidence=ev.get("fwd")),
        "IMPROVEMENT_VALIDATED": dict(done=improved, evidence=ev.get("improved")),
        "REJECTED": dict(done=rejected, evidence=ev.get("rejected")),
    }


def main():
    exps = []
    for market, mode in TAGS:
        tag = f"{market}_{mode}"
        an = load(f"{OUT}/analysis_{tag}.json")
        st = load(f"{OUT}/strategy_{tag}.json")
        why = load(f"{OUT}/why_{tag}.json")
        bs = load(f"{OUT}/baseline_{tag}.json")
        if not an or not st:
            continue
        bench = BASEMKT[market]
        bench_row = an["patterns"].get(bench, {})
        bench_h = bench_row.get("h60_2", {})
        bench_e = bench_row.get("expectancy", {}).get("x1_h120", {})
        # 패턴 실험
        for p in PATTERNS + BASELINES:
            r = an["patterns"].get(p)
            if not r or not r.get("n"):
                exps.append(dict(id=f"{market}/{mode}/{p}", market=market, mode=mode, type="pattern",
                                 name=p, code=CODE.get(p, {}), n=0, verdict="REJECTED",
                                 stage=stage_block(True, True, True, False, False, True,
                                                   dict(code="정의 고정", exec="신호 0건", hist="n=0",
                                                        fwd="표본 없음", rejected="동일 창에서 신호 0건")),
                                 note="신호 0건"))
                continue
            h = r.get("h60_2", {})
            e = r.get("expectancy", {}).get("x1_h120", {})
            e2 = r.get("expectancy", {}).get("x2_tp2_sl1.5_h120", {})
            w = why["patterns"].get(p, {})
            best_oos = st["strategies"].get(f"S_{p}", {}).get("best_oos") or {}
            pos_oos = h.get("p_os") is not None and h.get("lift_os") is not None and h["lift_os"] > 1.0
            net_oos = e.get("mean_net_os")
            improved = bool(net_oos is not None and net_oos > 0 and e.get("mean_net") is not None
                            and e["mean_net"] > 0 and (e.get("ci_low") or -9) > 0
                            and (bench_e.get("mean_net_os") or -9) < net_oos)
            verdict = "FORWARD_EVALUATING" if (net_oos is not None and net_oos > 0) else "REJECTED"
            exps.append(dict(
                id=f"{market}/{mode}/{p}", market=market, mode=mode,
                type=("pattern" if p in PATTERNS else "baseline"), name=p,
                code=CODE.get(p, dict(file="n/a", func="n/a", version="n/a", desc="기준선")),
                n=r["n"], raw_occurrences=r.get("raw_occurrences"),
                historical=dict(p2_60=h.get("p"), lift=h.get("lift"), n_tr=h.get("n_tr"), p_tr=h.get("p_tr")),
                forward=dict(p2_60=h.get("p_os"), lift=h.get("lift_os"), n_os=h.get("n_os")),
                lead_time=r.get("lead_time_2pct"),
                expectancy=dict(x1_h120=e, x2=e2),
                why_not_profitable=w,
                before=dict(name=bench, p2_60=bench_h.get("p"), net_x1_h120_all=bench_e.get("mean_net"),
                            net_x1_h120_os=bench_e.get("mean_net_os")),
                after=dict(p2_60=h.get("p"), net_x1_h120_all=e.get("mean_net"), net_x1_h120_os=net_oos),
                delta=dict(p2_60=None if (h.get("p") is None or bench_h.get("p") is None) else round(h["p"] - bench_h["p"], 4),
                           net_x1_h120_all=None if (e.get("mean_net") is None or bench_e.get("mean_net") is None)
                           else round(e["mean_net"] - bench_e["mean_net"], 4),
                           net_x1_h120_os=None if (net_oos is None or bench_e.get("mean_net_os") is None)
                           else round(net_oos - bench_e["mean_net_os"], 4)),
                strategy_best_oos=best_oos,
                verdict=verdict,
                stage=stage_block(True, True, True, True, improved, verdict == "REJECTED",
                                  dict(code=f"{CODE[p]['file']}::{CODE[p]['func']} ({CODE[p]['version']})",
                                       exec=f"out/logs/scan_{tag}.log",
                                       hist=f"train n={h.get('n_tr')} p={h.get('p_tr')} lift={h.get('lift')}",
                                       fwd=f"OOS n={h.get('n_os')} p={h.get('p_os')} lift={h.get('lift_os')}",
                                       improved=f"OOS x1_h120 net={net_oos} (기준선 {bench_e.get('mean_net_os')})",
                                       rejected="비용 차감 순수익 OOS<=0 또는 기준선 미개선"))))
        # 전략 실험
        for name, s in st["strategies"].items():
            b = s.get("best_oos") or {}
            prim = s.get("per_rule", {}).get("x1_h120", {})
            oos = s.get("oos", {}).get("x1_h120", {})
            verdict = s.get("verdict", "REJECTED")
            exps.append(dict(
                id=f"{market}/{mode}/{name}", market=market, mode=mode, type="strategy", name=name,
                code=dict(file="research/.p77_track_b/p77b_strategy.py", func="simulate/run",
                          version="p77b-v1.0", desc=STRAT_CODE.get(name, name)),
                n=s.get("n_candidates"),
                primary_rule="x1_h120", primary=dict(all=prim, oos=oos),
                best_oos=b, unconstrained=s.get("unconstrained"),
                before=dict(name=f"{bench} 기준선", oos_net=st.get("benchmarks", {}).get(bench)),
                after=dict(best_rule=b.get("rule"), best_oos_net=b.get("mean_net"), ci=b.get("ci")),
                delta=dict(net=None if (b.get("mean_net") is None or st.get("benchmarks", {}).get(bench) is None)
                           else round(b.get("mean_net") - (st.get("benchmarks", {}).get(bench) or 0), 4)),
                verdict=verdict,
                stage=stage_block(True, True, True, True, verdict == "IMPROVEMENT_VALIDATED", verdict == "REJECTED",
                                  dict(code="p77b_strategy.py 실행규칙 X1/X1b/X2/X2b/X3 + 3슬롯 포트폴리오",
                                       exec=f"out/logs/st_{tag}.log",
                                       hist="학습 구간(상위 70% 날짜) 지표", fwd=f"OOS 95%CI={b.get('ci')}",
                                       improved="OOS 평균 순수익>0 그리고 CI 하한>0 필요",
                                       rejected="OOS 평균 순수익<=0 또는 CI 하한<=0"))))
    us = load(f"{OUT}/us_session_compare.json")
    pre = load(f"{OUT}/us_premarket_price_only.json")
    extra = []
    if us:
        extra.append(dict(id="US/session/regular_vs_extended", type="us_model",
                          name="정규장 모델 vs 확장시간 모델",
                          code=dict(file="research/.p77_track_b/p77b_us_session.py", func="main",
                                    version="p77b-v1.0", desc="동일 규칙·동일 비용, 프리마켓 이력 포함 여부만 차이"),
                          result=us, verdict="REJECTED",
                          stage=stage_block(True, True, True, False, False, True,
                                            dict(code="p77b_us_session.py", exec="out/logs/session.log",
                                                 hist="동일 정규장 시점 비교표", fwd="프리마켓 신호 0건(유동성 게이트)",
                                                 rejected="프리마켓 봉 전부 volume=0 → 확장 모델 검증 불가"))))
    if pre:
        extra.append(dict(id="US/premarket/price_only", type="us_model", name="프리마켓 가격전용 모델",
                          code=dict(file="research/.p77_track_b/p77b_us_premarket.py", func="main",
                                    version="p77b-v1.0", desc="프리마켓 강세지속/갭다운반등 2규칙(거래량 특징 불가)"),
                          result=pre, verdict="REJECTED",
                          stage=stage_block(True, True, True, False, False, True,
                                            dict(code="p77b_us_premarket.py", exec="out/logs/premarket.log",
                                                 hist=f"기저 p2={pre['baseline_premarket']['p_g2_60']}",
                                                 fwd="체결·슬리피지 측정 불가(volume=0)",
                                                 rejected="프리마켓 거래량 0 → 실현 손익 검증 불가"))))
    ledger = dict(
        round="P77 트랙B (GPT 제74·75·76차 통합 감사 후속 4·5·6항)",
        generated_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST"),
        boundary=dict(read_only=True, prod_files_touched=0, reservation_changes=0,
                      live_trading=False, db_mode="ro + PRAGMA query_only=ON",
                      workdir="research/.p77_track_b"),
        snapshot=dict(
            note="1분봉 DB는 수집기가 계속 append하므로 스캔마다 표본이 소폭 변동(±수십 봉). 아래 수치는 마지막 실행 기준.",
            markets={f"{m}_{mo}": dict(eligible=load(f"{OUT}/baseline_{m}_{mo}.json")["eligible_bars"],
                                       symbols=load(f"{OUT}/baseline_{m}_{mo}.json")["symbols"],
                                       split=load(f"{OUT}/baseline_{m}_{mo}.json")["split_date"])
                     for m, mo in TAGS}),
        verdict_rules=dict(
            IMPROVEMENT_VALIDATED="OOS 평균 순수익>0 이고 95% CI 하한>0 이며 동일조건 기준선 대비 개선",
            FORWARD_EVALUATING="OOS 평균 순수익>0 이나 CI 하한<=0 → 추가 전진검증 필요",
            REJECTED="OOS 평균 순수익<=0 또는 통계적으로 기준선 미개선"),
        experiments=exps + extra)
    json.dump(ledger, open(f"{BASE}/strategy_ledger.json", "w"), ensure_ascii=False, indent=1)
    from collections import Counter
    print("ledger written:", len(ledger["experiments"]), Counter(e["verdict"] for e in ledger["experiments"]))


if __name__ == "__main__":
    main()
