#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙D — 백데이터 JSON 조립(모든 실측 JSON·parquet 집계 재료 통합).

사용: d_bundle.py
산출: research/evaluation_summaries/gpt_79th_track_d_20261123.json
"""
from __future__ import annotations

import glob
import hashlib
import json
import os
import sys

import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import d_common as C

OUT = "<WORKSPACE>/research/.p79_track_d/out"
DEST = "<WORKSPACE>/research/evaluation_summaries/gpt_79th_track_d_20261123.json"
P78 = "<WORKSPACE>/research/.p78_work/out"
MARKETS = ("KR", "US", "UP90", "UP")


def J(p):
    return json.load(open(p)) if os.path.exists(p) else None


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def sig_days(market):
    src = {"KR": f"{P78}/signals_KR_full_part*.parquet", "US": f"{P78}/signals_US_regular_part*.parquet",
           "UP": f"{P78}/signals_UP_full_part*.parquet", "UP90": f"{OUT}/signals_UP90.parquet"}[market]
    fs = sorted(glob.glob(src))
    d = pl.concat([pl.read_parquet(f) for f in fs], how="vertical_relaxed") if len(fs) > 1 else pl.read_parquet(fs[0])
    EX = ("P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT", "P5_QB_REL", "B_GEN3")
    d = d.filter(pl.col("pattern").is_in(EX))
    return d["day"].n_unique(), d.height


def main():
    b = dict(meta=dict(task="79차 트랙D — 3시장 전수 급등·청산재설계·지연·N1·q80·시장별",
                       date="2026-11-23", timezone="Asia/Seoul",
                       cutoff_ts=C.CUTOFF_TS,
                       cutoff_kst=C.datetime.fromtimestamp(C.CUTOFF_TS, C.KST).strftime("%Y-%m-%d %H:%M"),
                       boundary="모든 접속 mode=ro + PRAGMA query_only=ON · 산출물 .p79_track_d/ + 보고서/백데이터/검증 3경로만",
                       telegram="메인 통합 일괄(트랙D 발송 없음)"))
    verify = J("<WORKSPACE>/research/test_results/verify_p79_track_d_20261123.json")
    b["meta"]["verification"] = dict(path="<WORKSPACE>/research/test_results/verify_p79_track_d_20261123.json",
                                     passed=verify["passed"], total=verify["total"], checks=verify["checks"])
    # 3항: 커버리지·사건·포착
    cov = {}
    for m in ("KR", "US", "UP90"):
        sw = J(f"{OUT}/sweep_{m}.json")
        cov[m] = dict(symbols=sw["symbols"], bars=sw["bars"], eligible_bars=sw["eligible"],
                      events=sw["events"], events_eligible=sw["events_elig"],
                      ctrl_sample=sw["ctrl_sample"], pop_sample=sw["pop_sample"],
                      first_day=sw.get("first_day"), last_day=sw.get("last_day"), ndays=sw.get("ndays"),
                      note=("UP 90일 아카이브(2026-08-24~11-21)" if m == "UP90" else "확보 구간 전수"))
    b["sec3_coverage"] = cov
    b["sec3_capture"] = {m: J(f"{OUT}/capture_{m}.json") for m in ("KR", "US", "UP90")}
    b["sec3_precursor"] = {m: J(f"{OUT}/precursor_{m}.json") for m in ("KR", "US", "UP90")}
    b["sec3_baseline_precision"] = J(f"{OUT}/baseline_precision.json")
    # 규칙: phase1 + 전수 스캔 + 동일예산 비교
    rules, scans = {}, {}
    for m in ("KR", "US", "UP90"):
        rules[m] = J(f"{OUT}/rules_{m}.json")
        scans[m] = J(f"{OUT}/rules_scan_{m}.json")
    b["sec4_1_rules_oos"] = rules
    b["sec4_1_rule_scan"] = scans
    eq = {}
    for m in ("KR", "US", "UP90"):
        nd, nsig = sig_days(m)
        sw = J(f"{OUT}/sweep_{m}.json")
        ndays = sw.get("ndays", nd)
        base_prec = b["sec3_baseline_precision"][m]["prec5_same_bar"]
        base_alerts_day = nsig / max(ndays, 1)
        base_captured = scans[m]["baseline_pre_captured"]
        n_obs = int(b["sec3_capture"][m]["5.0"]["observed"])
        rows = {}
        for k, v in scans[m]["rules"].items():
            o = rules[m]["oos"]["rules"].get(k)
            if not o:
                continue
            extra_cap = v["captured"] - base_captured
            fa_rule = v["alerts_per_day"] * (1 - o["prec5"])
            fa_base = base_alerts_day * (1 - base_prec)
            rows[k] = dict(alerts_per_day=v["alerts_per_day"], recall=v["recall"],
                           recall_of_observed=round(v["captured"] / max(n_obs, 1), 4),
                           precision5=o["prec5"], lift=o["lift5"], net=o["net_mean"], net_ci=o["net_ci"],
                           net_cost_x2=o["net_double_cost"], lead_median_min=v.get("lead_median_min"),
                           extra_captures=extra_cap,
                           extra_false_alarms_per_day=round(fa_rule - fa_base, 1))
        eq[m] = dict(baseline=dict(alerts_per_day=round(base_alerts_day, 1),
                                   recall=round(base_captured / max(n_obs, 1), 4),
                                   precision5=base_prec, captured=base_captured,
                                   n_events_observed=n_obs, n_events_eligible=scans[m]["n_events_5_elig"],
                                   signals_total=nsig),
                     rules=rows)
    b["sec4_1_equal_budget"] = eq
    # 4항②: 청산
    b["sec4_2_exits"] = {m: J(f"{OUT}/analysis_exits_{m}.json") for m in ("KR", "US", "UP")}
    # 4항③
    b["sec4_3_delay"] = {m: J(f"{OUT}/analysis_exits_{m}.json")["delay"] for m in ("KR", "US", "UP")}
    b["sec4_3_wait5min"] = J(f"{OUT}/delay5_accounting.json")
    # 4항④
    b["sec4_4_n1q80"] = {m: J(f"{OUT}/n1q80_{m}.json") for m in ("KR", "US", "UP")}
    # 4항⑤
    b["sec4_5_market"] = dict(KR_prevclose=J(f"{OUT}/market_KR_prevclose.json"),
                              KR_eod=J(f"{OUT}/market_KR_eod.json"),
                              US_premarket=J(f"{OUT}/market_US_pre.json"),
                              UP_hours=J(f"{OUT}/market_UP_hours.json"))
    b["sec4_combo"] = {m: J(f"{OUT}/combo_{m}.json") for m in ("KR", "US", "UP90")}
    # 비용 2배 민감도(청산): net_mean - cost (선형)
    sens = {}
    for m in ("KR", "US", "UP"):
        a = J(f"{OUT}/analysis_exits_{m}.json")
        c = a["cost_pct"]
        sens[m] = {k: dict(net=v["net_mean"], net_cost_x2=round(v["net_mean"] - c, 3))
                   for k, v in a["overall"].items()}
    b["sec4_2_exits_cost_sensitivity"] = sens
    b["code"] = {os.path.basename(f): dict(sha256=sha(f), bytes=os.path.getsize(f))
                 for f in sorted(glob.glob("<WORKSPACE>/research/.p79_track_d/*.py"))}
    b["artifacts"] = sorted(os.path.basename(f) for f in glob.glob(f"{OUT}/*"))
    os.makedirs(os.path.dirname(DEST), exist_ok=True)
    json.dump(b, open(DEST, "w"), ensure_ascii=False, indent=1, default=str)
    print("wrote", DEST, os.path.getsize(DEST) // 1024, "KB")
    # 콘솔 요약
    for m in ("KR", "US", "UP90"):
        print("==", m, "cov", cov[m]["symbols"], cov[m]["bars"], cov[m]["eligible_bars"], cov[m]["events"])
        c = b["sec3_capture"][m]
        for th in ("2.0", "3.0", "5.0"):
            r = c[th]
            print(f"   th{th} n={r['n']} obs={r['observed']} pre={r['pre']}({r['pre_rate_of_obs']}) late={r['late']} miss={r['miss']} unobs={r['unobserved']}")
        print("   rules", {k: (v["alerts_per_day"], v["recall"], v["precision5"], v["net"], v["extra_captures"]) for k, v in eq[m]["rules"].items() if k.endswith(":L2")})
        print("   base", eq[m]["baseline"])


if __name__ == "__main__":
    main()
