#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""트랙3 검증 — 보고서 수치 ↔ 백데이터 ↔ 원천 재계산 3중 대조 + 경계 검사.
산출: research/test_results/verify_evo_20261124_track3.json
"""
from __future__ import annotations

import glob
import importlib.util
import json
import os
import re
import sqlite3
import sys
from datetime import datetime

import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from t3_common import BASE, KST, OUT, ro

REPORT = "<WORKSPACE>/research/reports/evo_20261124_track3_p2.md"
SUM = "<WORKSPACE>/research/evaluation_summaries/evo_20261124_track3_p2.json"
VERIFY = "<WORKSPACE>/research/test_results/verify_evo_20261124_track3.json"
KR_DB = "<WORKSPACE>/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
US_DB = "<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
US_ARC = "<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/us_1m_full_20261109_20261124.db"

T = []


def chk(name, cond, detail=""):
    T.append(dict(test=name, pass_=bool(cond), detail=str(detail)))


def norm(s):
    return str(s).replace("−", "-").replace("–", "-")


def main():
    rep = open(REPORT).read()
    nr = norm(rep)
    S = json.load(open(SUM))
    audit = json.load(open(f"{OUT}/us_pre_audit.json"))
    model = json.load(open(f"{OUT}/us_pre_model.json"))
    armb = json.load(open(f"{OUT}/us_armB.json"))
    kr = json.load(open(f"{OUT}/kr_censored_ab.json"))

    # ── A. 원천 재계산
    fs = sorted(glob.glob("<WORKSPACE>/research/.p78_work/out/signals_KR_full_part*.parquet"))
    df = pl.concat([pl.read_parquet(f) for f in fs])
    chk("src_kr_signals_152736", df.height == 152736, f"parquet rows={df.height}")
    ncen = df.filter(pl.col("h60_status") == "CENSORED").height
    chk("src_kr_censored_30278", ncen == 30278, f"CENSORED={ncen}")
    chk("sum_item14_censored_matches", S["item14"]["source"]["censored"] == ncen,
        S["item14"]["source"]["censored"])
    chk("sum_item14_used_all", S["item14"]["source"]["used"] == ncen == kr["source"]["used"],
        S["item14"]["source"]["used"])

    con = ro(US_DB)
    q = (f"SELECT count(*), sum(CASE WHEN volume=0 THEN 1 ELSE 0 END) FROM candles_1m "
         f"WHERE ((ts_utc-18000)/60)%1440>=240 AND ((ts_utc-18000)/60)%1440<570")
    n1, z1 = con.execute(q).fetchone()
    con.close()
    chk("src_us1m_premarket_zero_100pct", n1 == z1 and n1 > 100000, f"{z1}/{n1}")
    con = ro(US_ARC)
    q2 = q
    n2, z2 = con.execute(q2).fetchone()
    con.close()
    chk("src_us_archive_premarket_zero_100pct", n2 == z2 and n2 > 200000, f"{z2}/{n2}")

    # ── B. #13
    chk("union_premarket_349267", audit["union"]["premarket_bars_distinct"] == 349267,
        audit["union"]["premarket_bars_distinct"])
    chk("armB_premarket_elig_0", armb["premarket"]["elig"] == 0, armb["premarket"]["elig"])
    chk("armB_premarket_all_signals_0",
        sum(armb["premarket"]["signals"].values()) == 0 and armb["premarket"]["gen3"] == 0,
        armb["premarket"]["signals"])
    chk("armB_regular_control_works", armb["regular_first_90min"]["elig"] > 900000,
        armb["regular_first_90min"]["elig"])
    e1 = model["E1_preopen"]
    chk("e1_n_23877", e1["n"] == 23877 and e1["days"] == 10, (e1["n"], e1["days"]))
    chk("e1_base_p2", abs(e1["base_p2"] - 0.1613) < 1e-9, e1["base_p2"])
    chk("e1_auc2", abs(e1["auc2"]["mean"] - 0.7352) < 1e-9, e1["auc2"]["mean"])
    chk("e1_lift", abs(e1["top5pct"]["lift"] - 4.165) < 1e-9, e1["top5pct"]["lift"])
    qq = model["Q_postopen"]
    chk("q_n_days", qq["n"] == 1359 and qq["days"] == 10, (qq["n"], qq["days"]))
    chk("q_base_mean", abs(qq["base_all"]["mean"] + 0.4567) < 1e-9, qq["base_all"]["mean"])
    chk("q_all_arms_negative",
        all(qq[k]["mean"] < 0 for k in ("top1", "top3", "top5", "top10")),
        {k: qq[k]["mean"] for k in ("top1", "top3", "top5", "top10")})
    chk("q_no_arm_significant",
        all(qq[k]["p_value"] > 0.05 for k in ("top1", "top3", "top5", "top10")),
        {k: qq[k]["p_value"] for k in ("top1", "top3", "top5", "top10")})
    chk("r_delta_auc_negative", model["R_regular_featureAB"]["delta_auc"] == -0.0021,
        model["R_regular_featureAB"]["delta_auc"])
    chk("rep_13_headline", "0.735" in nr and "-0.387" in nr and "-0.457" in nr
        and "349,267" in rep, "보고서 §0·§2 핵심 수치 존재")

    # ── C. #14
    P = kr["policies"]
    chk("kr_A_mean", abs(P["A"]["mean"] + 0.3733) < 1e-9, P["A"]["mean"])
    chk("kr_B1_mean", abs(P["B1"]["mean"] + 0.4617) < 1e-9, P["B1"]["mean"])
    chk("kr_B2_mean", abs(P["B2"]["mean"] + 0.4956) < 1e-9, P["B2"]["mean"])
    chk("kr_B3_mean", abs(P["B3"]["mean"] + 0.5610) < 1e-9, P["B3"]["mean"])
    chk("kr_diff_B1A", abs(kr["diff_B1_minus_A"]["mean"] + 0.0884) < 1e-9,
        kr["diff_B1_minus_A"]["mean"])
    chk("kr_diff_CIs_include_0",
        all(kr[f"diff_{k}_minus_A"]["day_ci"][0] <= 0 <= kr[f"diff_{k}_minus_A"]["day_ci"][1]
            for k in ("B1", "B2", "B3")),
        {k: kr[f"diff_{k}_minus_A"]["day_ci"] for k in ("B1", "B2", "B3")})
    chk("kr_crosscheck_fix60_zero", kr["cross_check_fix60"]["max_abs_diff"] == 0.0,
        kr["cross_check_fix60"])
    chk("kr_gap_tail", abs(kr["gap_risk"]["p5"] + 3.928) < 1e-9
        and abs(kr["gap_risk"]["le_m5"] - 0.0237) < 1e-9, kr["gap_risk"])
    neg_days = sum(1 for v in kr["by_day"].values() if v["A"] < 0)
    chk("kr_A_negative_8of9", neg_days == 8 and len(kr["by_day"]) == 9, f"{neg_days}/9")
    chk("kr_calendar_gap", kr["calendar_gap_days"].get("1") == 21802
        and kr["calendar_gap_days"].get("3") == 8442, kr["calendar_gap_days"])
    con = ro(KR_DB)
    qk = ("SELECT count(*) FROM candles_1m WHERE cast(substr(ts_kst,12,2) as int)*60"
          "+cast(substr(ts_kst,15,2) as int) BETWEEN 920 AND 929")
    z = con.execute(qk).fetchone()[0]
    con.close()
    chk("kr_closing_auction_bars_zero", z == 0, f"15:20-15:29 bars={z}")
    con = ro(KR_DB)
    q3 = ("SELECT count(*) FROM candles_1m WHERE cast(substr(ts_kst,12,2) as int)*60"
          "+cast(substr(ts_kst,15,2) as int) BETWEEN 900 AND 919")
    n1500 = con.execute(q3).fetchone()[0]
    con.close()
    chk("kr_bars_1500_1519", n1500 == 12692 == S["item14"]["data_limitation"]["kr_bars_1500_1519"],
        f"{n1500}")
    chk("rep_14_headline", "-0.373" in nr and "-0.462" in nr and "-3.93" in nr
        and "0.41" in nr, "보고서 §0·§3 핵심 수치 존재")

    # ── D. 보고서 ↔ 백데이터 정합
    chk("sum_exists_valid", isinstance(S, dict) and S["report_id"] == "evo_20261124_track3_p2",
        S.get("report_id"))
    chk("sum_item13_verdict", "REJECTED" in S["verdicts"]["item13"], S["verdicts"]["item13"])
    chk("sum_item14_verdict", "REJECTED" in S["verdicts"]["item14"], S["verdicts"]["item14"])
    chk("sum_boundary_zero_side_effects",
        S["boundary"]["telegram_sent"] == 0 and S["boundary"]["prod_files_touched"] == 0
        and S["boundary"]["reservations_changed"] == 0 and S["boundary"]["live_trading"] is False,
        S["boundary"])
    chk("rep_has_repro_section", "## 5. 재현·파일" in rep and "t3_kr_censored.py" in rep,
        "재현 절 존재")
    chk("rep_has_sample_limits", "표본 일수 한계" in rep and "84.2%" in rep, "표본 한계 명시")
    chk("rep_reports_both_verdicts", "REJECTED_FOR_EXECUTION" in rep
        and "REJECTED_FOR_DEPLOYMENT" in rep, "판정 표기")

    # ── E. 경계(코드 수준)
    src = ""
    for p in sorted(glob.glob(f"{BASE}/t3_*.py")):
        if p.endswith("t3_verify.py"):      # 자기 자신의 검사 패턴 문자열은 제외
            continue
        src += open(p).read()
    chk("no_write_sql", not re.search(r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE)\b", src),
        "쓰기 SQL 없음")
    chk("all_conn_ro", src.count("mode=ro") >= 2 and "sqlite3.connect(f\"file:{path}?mode=ro\"" in src,
        f"mode=ro {src.count('mode=ro')}회")
    tg = re.findall(r"api\.telegram|sendMessage|requests\.(?:get|post)\([^)]*telegram|bot\d+:",
                    src, re.I)
    chk("no_telegram", not tg, f"텔레그램 호출 {len(tg)}건(경계 선언 문자열 제외)")
    bad = [ln.strip()[:80] for ln in src.splitlines()
           if "scheduled-actions" in ln
           and re.search(r"(open\(|json\.dump|write|os\.remove|shutil|rmtree)", ln)]
    chk("no_reservation_path_write", not bad, f"예약 경로 쓰기 {len(bad)}건: {bad[:2]}")
    chk("artifacts_exist", all(os.path.exists(p) for p in
                               (f"{OUT}/us_pre_audit.json", f"{OUT}/us_armB.json",
                                f"{OUT}/us_pre_model.json", f"{OUT}/kr_censored_ab.json", SUM, REPORT)),
        "산출 4종+보고서+백데이터 존재")

    npass = sum(1 for t in T if t["pass_"])
    out = dict(generated_kst=datetime.now(KST).strftime("%Y-%m-%d %H:%M KST"),
               task="evo_20261124_track3_p2 (#13 US 프리마켓 가격전용 · #14 KR CENSORED 익일보유) 검증",
               target=[REPORT, SUM,
                       f"{OUT}/us_pre_audit.json", f"{OUT}/us_armB.json",
                       f"{OUT}/us_pre_model.json", f"{OUT}/kr_censored_ab.json"],
               n_tests=len(T), n_pass=npass, n_fail=len(T) - npass,
               result="PASS" if npass == len(T) else "FAIL", tests=T)
    os.makedirs(os.path.dirname(VERIFY), exist_ok=True)
    json.dump(out, open(VERIFY, "w"), ensure_ascii=False, indent=1)
    print(f"{npass}/{len(T)} PASS")
    for t in T:
        if not t["pass_"]:
            print("FAIL:", t["test"], t["detail"])


if __name__ == "__main__":
    main()
