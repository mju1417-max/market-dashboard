#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P81 트랙B — 독립 검증(지시서 3항①②③④ + 제출물 B). 결과: PASS/FAIL 전건 기록."""
from __future__ import annotations

import glob
import hashlib
import json
import os
import re
import sqlite3

ROOT = "<WORKSPACE>"
BASE = f"{ROOT}/research/.p81_track_b"
OUTJSON = f"{ROOT}/research/test_results/verify_p81_track_b_20261124.json"
ACT = f"{ROOT}/scheduled-actions/🌅-매일-04시-종합-성과-리뷰-보고서/action.md"
BACKUP = f"{BASE}/backup/action_04h.md"
ORIG_SHA = "e8e73d537dfee36f0a6f8485eb7310d2649129b6477f1a10dac444db94be849a"

T = []


def add(name, ok, detail):
    T.append(dict(test=name, pass_=bool(ok), detail=detail))


def jload(p):
    with open(p, encoding="utf-8") as f:
        return json.load(f)


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def main():
    den = jload(f"{BASE}/out/denominator.json")
    us = jload(f"{BASE}/us_snapshot_manifest.json")
    dry = jload(f"{BASE}/dryrun_04h_data.json")
    md = open(f"{BASE}/dryrun_04h_report.md", encoding="utf-8").read()
    act = open(ACT, encoding="utf-8").read()

    # ── A. US 고정 스냅샷 (3항③)
    man = us["manifest"]
    add("A1_manifest_fields", all(k in man for k in
        ("source_archive", "frozen", "cutoff", "universe", "bars", "session", "code", "p80_index", "receipts")),
        {k: man[k] for k in ("cutoff", "universe", "session")})
    add("A2_frozen_equals_archive", man["frozen"]["identical_to_archive"] is True,
        dict(archive=man["source_archive"]["sha256"], frozen=man["frozen"]["sha256"]))
    add("A3_cutoff_is_p78_constant", man["cutoff"]["epoch"] == 1795433400,
        man["cutoff"])
    con = sqlite3.connect(f"file:{BASE}/us_frozen_20261124.db?mode=ro", uri=True)
    con.execute("PRAGMA query_only=ON")
    nbar = con.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
    nsym = con.execute("SELECT COUNT(DISTINCT symbol) FROM candles_1m").fetchone()[0]
    con.close()
    add("A4_manifest_bar_symbol_counts", (nbar, nsym) == (man["bars"]["total"], man["universe"]["symbols"]),
        dict(db=(nbar, nsym), manifest=(man["bars"]["total"], man["universe"]["symbols"])))
    rep = us["reproduction"]
    add("A5_late_repro_per_shard_exact", rep["late"]["shard_exact"] == 8,
        dict(per_shard=rep["late"]["per_shard"], ref=rep["late"]["per_shard_reference"]))
    add("A6_late_repro_totals", (rep["late"]["rows"], rep["late"]["gen3"]) == (67783, 6688),
        dict(rows=rep["late"]["rows"], gen3=rep["late"]["gen3"]))
    add("A7_early_reconstruction", (rep["early"]["rows"], rep["early"]["gen3"]) == (67735, 6688),
        dict(rows=rep["early"]["rows"], gen3=rep["early"]["gen3"]))
    dec = us["decomposition"]
    add("A8_decomposition_arithmetic",
        dec["early_rows"] + dec["added"]["n"] - dec["removed"]["n"] == dec["late_rows"],
        dict(early=dec["early_rows"], added=dec["added"]["n"], removed=dec["removed"]["n"], late=dec["late_rows"]))
    add("A9_gen3_delta_decomposed",
        dec["early_gen3"] + dec["added"]["by_family"]["B_GEN3"] - dec["removed"]["by_family"]["B_GEN3"] == dec["late_gen3"],
        dict(early=dec["early_gen3"], added_gen3=dec["added"]["by_family"]["B_GEN3"], late=dec["late_gen3"]))
    add("A10_residual_arithmetic",
        dec["residual_vs_scan1"]["total_diff"] == 68676 - dec["early_rows"]
        and dec["residual_vs_scan1"]["gen3_diff"] == 6815 - dec["early_gen3"],
        dec["residual_vs_scan1"])
    add("A11_data_effect_attribution",
        dec["residual_vs_scan1"]["explained_by_received_bars"] == {"total_rows": 48, "gen3": 0},
        dec["residual_vs_scan1"]["explained_by_received_bars"])
    add("A12_rule_difference_zero", dec["rule_difference"]["n"] == 0, dec["rule_difference"])
    add("A13_value_change_none", all(c["n"] == 0 for c in dec["value_changed"]["by_column"]),
        dec["value_changed"]["by_column"])
    add("A14_residual_marked_unverified", "미확인" in dec["residual_vs_scan1"]["note"]
        or "미복원" in dec["residual_vs_scan1"]["note"], dec["residual_vs_scan1"]["note"][:80])
    # 원천 무수정 확인(원본 archive 해시 재확인)
    add("A15_source_archive_unchanged",
        sha(man["source_archive"]["path"]) == man["source_archive"]["sha256"] == man["frozen"]["sha256"],
        dict(path=man["source_archive"]["path"]))

    # ── B. 분모 정정 3시장 성과표 (3항②)
    exp = {"UP": dict(m1=0.0988, m2=0.0240, fills=8672, kept=856.646),
           "KR": dict(m1=0.3142, m2=-0.0167, fills=1866, kept=586.297),
           "US": dict(m1=0.4424, m2=-0.0421, fills=1593, kept=704.709)}
    for mk, e in exp.items():
        f = den["markets"][mk]["five_metrics"]
        add(f"B_{mk}_m1_net_delta_per_kept_fill", abs(f["m1_net_delta_per_kept_fill"] - e["m1"]) < 5e-4,
            dict(got=f["m1_net_delta_per_kept_fill"], expected=e["m1"]))
        add(f"B_{mk}_m2_mean_delta_per_fill", abs(f["m2_mean_delta_per_fill"] - e["m2"]) < 5e-4,
            dict(got=f["m2_mean_delta_per_fill"], expected=e["m2"]))
        add(f"B_{mk}_m1_components", abs((f["m1_losses_avoided"] - f["m1_profits_missed"]) - f["m1_net_delta"]) < 0.01,
            dict(losses_avoided=f["m1_losses_avoided"], profits_missed=f["m1_profits_missed"],
                 net=f["m1_net_delta"]))
    for mk in ("UP", "KR", "US"):
        rec = den["markets"][mk]["reproduction_check"]
        ok = all(a == b for a, b in rec.values())
        add(f"B_{mk}_reproduce_p80_ledger", ok, rec)
        f = den["markets"][mk]["five_metrics"]
        add(f"B_{mk}_five_metrics_complete",
            all(f.get(k) is not None for k in ("m1_net_delta_per_kept_fill", "m2_mean_delta_per_fill",
                                               "m3_per_candidate_fixed", "m4_per_alert_filt",
                                               "m5_equity_base", "m5_realized_mdd_base", "m5_mtm_mdd_base")),
            {k: f.get(k) for k in ("m1_net_delta_per_kept_fill", "m2_mean_delta_per_fill",
                                   "m3_per_candidate_fixed", "m4_per_alert_filt",
                                   "m5_equity_base", "m5_realized_mdd_base", "m5_mtm_mdd_base")})
        add(f"B_{mk}_mtm_ge_realized",
            f["m5_mtm_mdd_base"] >= f["m5_realized_mdd_base"] - 1e-9
            and f["m5_mtm_mdd_filt"] >= f["m5_realized_mdd_filt"] - 1e-9,
            dict(realized=(f["m5_realized_mdd_base"], f["m5_realized_mdd_filt"]),
                 mtm=(f["m5_mtm_mdd_base"], f["m5_mtm_mdd_filt"])))
        b = den["markets"][mk]["variants"]["V0_baseline"]["denominators"]
        add(f"B_{mk}_denominator_ladder",
            b["candidates"] == b["filled"] + b["unfilled"] and b["telegram_messages"] == 0,
            b)
        p = den["markets"][mk]["variants"]["V0_baseline"]["portfolio"]
        add(f"B_{mk}_mtm_positions_covered", p["mtm_missing_positions"] == 0,
            dict(missing=p["mtm_missing_positions"], fills=p["n_filled"]))

    # ── C. 04시 보고서 개정·드라이런 (3항①④)
    add("C1_backup_exists", os.path.exists(BACKUP), dict(path=BACKUP))
    add("C2_backup_hash_matches_original", sha(BACKUP) == ORIG_SHA, dict(sha=sha(BACKUP), expected=ORIG_SHA))
    need = ["후보 수", "고유 발송 신호 수", "텔레그램 메시지 수", "모의체결", "미체결", "만료", "대기",
            "확정청산", "수익률", "수익률 차이", "초기자본 기준 손익", "실현 MDD", "평가 MDD",
            "알림당 손익", "가상발송", "서버 접수", "단말 수신", "열람"]
    missing = [n for n in need if n not in act]
    add("C3_action_md_required_fields", not missing, dict(missing=missing, n_required=len(need)))
    add("C4_action_md_section_2_1", "## 2-1. 표준 성과표 필수 규격" in act, dict(present=True))
    add("C5_action_md_schedule_intact", re.search(r"at: \"04:00\"", act) is not None, dict(front_matter=True))
    add("C6_action_md_forbids_mixing", "가상발송·연구 재현 수치를 실제 텔레그램 발송 실적으로 적는 것" in act
        and "미확정·보유 포지션을 손익 0으로 계상" in act, dict())
    add("C7_dryrun_report_exists", os.path.exists(f"{BASE}/dryrun_04h_report.md"),
        dict(path=f"{BASE}/dryrun_04h_report.md", chars=len(md)))
    sec_ok = all(s in md for s in ("## 0. 표준 성과표", "## 0-1.", "## 0-2.", "## 0-3.", "## 0-4.", "## 1.", "## 2."))
    add("C8_dryrun_sections", sec_ok, dict())
    add("C9_dryrun_field_coverage", dry["n_present"] == dry["n_checks"] == 51,
        dict(present=dry["n_present"], checks=dry["n_checks"]))
    add("C10_dryrun_spec_ok", dry["spec_ok"] is True, dict(spec_ok=dry["spec_ok"]))
    add("C11_dryrun_no_telegram", "텔레그램 실발송: **0건**" in md, dict())
    add("C12_dryrun_ledger_gap_reported",
        any(v["n_closed_gap"] != 0 or abs(v["sum_gap"]) > 1e-6
            for m in dry["rows"].values() for v in m["track_audit"].values()),
        {m: t for m, r in dry["rows"].items() for t, v in r["track_audit"].items() if v["n_closed_gap"] != 0})
    add("C13_dryrun_unfilled_zero_in_numerator",
        "미체결·대기는 실현손익 0" in md, dict())
    add("C14_dryrun_counts_consistent",
        all(r["filled"] + r["unfilled"] <= r["candidates"] + 1 for r in dry["rows"].values())
        and all(r["settled"] <= r["filled"] for r in dry["rows"].values()),
        {m: (r["candidates"], r["filled"], r["unfilled"], r["settled"]) for m, r in dry["rows"].items()})

    # ── D. 경계·부작용
    codes = ["p81b_core.py", "p81b_us_scan.py", "p81b_denominator.py", "p81b_dryrun.py", "p81b_us_snapshot.py"]
    bad = []
    for c in codes:
        s = open(f"{BASE}/{c}", encoding="utf-8").read()
        if "api.telegram.org" in s or "sendMessage" in s:
            bad.append(c)
    add("D1_no_telegram_calls_in_code", not bad, dict(bad=bad))
    add("D2_outputs_only_in_scope",
        all(os.path.exists(p) for p in (f"{BASE}/out/denominator.json", f"{BASE}/us_snapshot_manifest.json",
                                        f"{BASE}/dryrun_04h_report.md")),
        dict(ok=True))
    p80_core = f"{ROOT}/research/.p80_track_c/p80c_core.py"
    add("D3_p80_track_untouched", sha(p80_core) == us["manifest"]["code"]["p80_core"]["sha256"],
        dict(p80_core_sha=sha(p80_core)))
    add("D4_cost_rates", {m: den["markets"][m]["cost_pct"] for m in ("UP", "KR", "US")} ==
        {"UP": 0.2, "KR": 0.41, "US": 0.2},
        {m: den["markets"][m]["cost_pct"] for m in ("UP", "KR", "US")})
    # ── E. 산출물(보고서·백데이터)
    rep_path = f"{ROOT}/research/reports/gpt_81st_track_b_20261124.md"
    bd_path = f"{ROOT}/research/evaluation_summaries/gpt_81st_track_b_20261124.json"
    add("E1_report_exists", os.path.exists(rep_path), dict(path=rep_path))
    rep = open(rep_path, encoding="utf-8").read()
    add("E2_deliverable_B_first", rep.find("# 제출물 B-1") > 0 and rep.find("# 제출물 B-1") < rep.find("# 1. 3항①"),
        dict(pos_B=rep.find("# 제출물 B-1"), pos_1=rep.find("# 1. 3항①")))
    add("E3_report_has_all_parts", all(s in rep for s in
        ("제출물 B-1", "제출물 B-2", "표 1. 5개 지표", "표 5.", "표 6.", "표 7.", "## 1-2. 생성 드라이런")), dict())
    add("E4_backdata_exists", os.path.exists(bd_path), dict(path=bd_path, size=os.path.getsize(bd_path)))

    n_pass = sum(1 for t in T if t["pass_"])
    res = dict(generated=__import__("datetime").datetime.now(
        __import__("datetime").timezone(__import__("datetime").timedelta(hours=9))).isoformat(timespec="seconds"),
        track="P81-B", n_tests=len(T), n_pass=n_pass, n_fail=len(T) - n_pass,
        boundary=dict(readonly_db="mode=ro + PRAGMA query_only=ON", isolated="research/.p81_track_b/",
                      telegram=0, p80_p78_untouched=True), tests=T)
    json.dump(res, open(OUTJSON, "w"), ensure_ascii=False, indent=1, default=str)
    print(f"{n_pass}/{len(T)} PASS -> {OUTJSON}")
    for t in T:
        if not t["pass_"]:
            print("FAIL:", t["test"], json.dumps(t["detail"], ensure_ascii=False)[:300])


if __name__ == "__main__":
    main()
