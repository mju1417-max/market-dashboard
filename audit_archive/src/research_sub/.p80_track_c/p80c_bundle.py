#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P80 트랙C — 백데이터 JSON 조립(보고서용 원자료)."""
from __future__ import annotations

import glob
import json
import os
from datetime import datetime

OUT = "<WORKSPACE>/research/.p80_track_c/out"
DST = "<WORKSPACE>/research/evaluation_summaries/gpt_80th_track_c_20261123.json"

FILES = []
for p in sorted(glob.glob("<WORKSPACE>/research/.p80_track_c/*.py")):
    FILES.append(p)
for p in sorted(glob.glob(f"{OUT}/*.json")) + sorted(glob.glob(f"{OUT}/*.meta.json")):
    FILES.append(p)


def load(p):
    with open(p) as f:
        return json.load(f)


def main():
    scan = {}
    for mk in ("UP", "KR", "US"):
        rows = 0
        parts = 0
        fam = {}
        for p in sorted(glob.glob(f"{OUT}/scan_{mk}_s*.meta.json")):
            m = load(p)
            rows += m["rows"]
            parts += m["parts"]
        scan[mk] = dict(rows=rows, parts=parts)
    models = {mk: load(f"{OUT}/models_{mk}.json") for mk in ("UP", "KR", "US")}
    rel30 = {mk: load(f"{OUT}/rel30_{mk}.json") for mk in ("UP", "KR", "US")}
    n1 = {mk: load(f"{OUT}/n1_{mk}.json") for mk in ("UP", "KR", "US")}
    verify = load("<WORKSPACE>/research/test_results/verify_p80_track_c_20261123.json")
    bd = dict(
        report="<WORKSPACE>/research/reports/gpt_80th_track_c_20261123.md",
        track="P80-C", subject="P0 저상승 선별·기대순수익 / rel30 동일예산 경쟁 / N1 보유 중 축소·청산",
        generated=datetime.now().astimezone().isoformat(timespec="seconds"),
        boundary=dict(readonly_db="mode=ro + PRAGMA query_only=ON", isolated="research/.p80_track_c/",
                      track_a_b_untouched=True, telegram=0, live_trading=0),
        definitions=dict(
            entry_rule="C_new: 확인봉(종가>신호봉 종가) 다음 봉 시가, 신호봉 종가 대비 상한 +0.5%, 유효 300초",
            exit_rule="TP2/SL1.5/120 (사전 고정). 동일봉 TP·SL 동시는 SL 우선(보수)",
            cost_pct={"UP": 0.20, "KR": 0.41, "US": 0.20},
            label="fmax120 = 진입가 대비 120분 창 최대 고가 상승률. status==OK만 라벨(미관측 제외)",
            cooldown_sec=1800, slots=3,
            lowsurge_model="C2_LOWSURGE_LOGIT_v1 (로지스틱, 30특징, 학습구간만)",
            evnet_model="C2_EVNET_PROB_v1 (체결확률×[P(TP)+P(SL)+P(TIME)] 확률가중 기대순수익)",
            rel30_formula="REL30: ret_30>=0.5% & rng_15>=0.8 & 적격, 점수=rel30(%p)",
            n1_formula="N1_LOWVOL_INFLOW: rng_60<=1.20 & tv_z2>=3.0 & ret_5>=0.3 & ma20_gap>=0 & ret_60<=3.0 & close_pos_5>=0.6",
            folds={"UP": "확장창 3폴드(1-30/31-50, 1-50/51-70, 1-70/71-91)", "KR": "전반 6일 학습/후반 4일 검증",
                   "US": "전반 5일 학습/후반 4일 검증"}),
        coverage=scan,
        p0={mk: dict(market=mk, n_candidates=models[mk]["n_candidates"], n_days=models[mk]["n_days"],
                     day_first=models[mk]["day_first"], day_last=models[mk]["day_last"],
                     folds=models[mk]["folds"], ev_baseline=models[mk]["ev_baseline"],
                     models=models[mk]["models"], variants=models[mk]["variants"],
                     p_low_buckets=models[mk]["p_low_buckets"],
                     e_net_buckets=models[mk]["e_net_buckets"],
                     exit_5min_noresp=models[mk]["exit_5min_noresp"],
                     delay_2min=models[mk]["delay_2min"],
                     fold_detail=models[mk].get("fold_detail")) for mk in models},
        rel30=rel30,
        n1=n1,
        verify=dict(path="<WORKSPACE>/research/test_results/verify_p80_track_c_20261123.json",
                    n_tests=verify["n_tests"], n_pass=verify["n_pass"], tests=[
                        dict(test=t["test"], pass_=t["pass_"]) for t in verify["tests"]]),
        files=FILES)
    os.makedirs(os.path.dirname(DST), exist_ok=True)
    json.dump(bd, open(DST, "w"), ensure_ascii=False, indent=1, default=str)
    print("wrote", DST, os.path.getsize(DST))


if __name__ == "__main__":
    main()
