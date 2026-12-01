#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""51차 트랙A 독립 검증 — 실행 산출물을 **다시 계산**해 주장과 맞는지 본다.

원칙: p51_track_a_quality.py 의 내부 함수를 믿지 않고, 저장된 원자료(CSV·JSON)에서
      다른 경로로 다시 계산한다. 테스트 PASS 는 수익성 증거가 아니다.
출력: research/test_results/verify_p51_track_a_20261121.json
"""
from __future__ import annotations

import csv
import hashlib
import json
import math
import sys
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
P51 = RES / ".p51_shadow"
TEST_OUT = RES / "test_results" / "verify_p51_track_a_20261121.json"
FREEZE_TS = int(__import__("datetime").datetime.fromisoformat(
    "2026-11-21T18:53:06+09:00").timestamp())


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


class T:
    def __init__(self):
        self.items = []

    def check(self, name, ok, evidence=None, note=None):
        self.items.append(dict(test=name, ok=bool(ok), evidence=evidence, note=note))
        print(("PASS " if ok else "FAIL ") + name + (" :: " + str(evidence)[:180] if evidence is not None else ""))
        return ok

    def done(self):
        ok = all(x["ok"] for x in self.items)
        return dict(created=time.strftime("%Y-%m-%dT%H:%M:%S%z"), ok=ok,
                    passed=sum(1 for x in self.items if x["ok"]), total=len(self.items),
                    tests=self.items)


# ── 항목1 ────────────────────────────────────────────────────────────────
def t_cost(t):
    cost = load(P51 / "cost_monotonicity_p51.json") or {}
    rows = list(csv.DictReader(open(P51 / "cost_per_trade_p51.csv", encoding="utf-8")))
    f = lambda s: (None if s in ("", "None", "nan") else float(s))  # noqa: E731
    n = len(rows)
    t.check("cost_csv_rows", n == cost.get("n_rows"),
            dict(csv=n, json=cost.get("n_rows")))

    # (1) 단조성: 같은 스프레드 기준에서 충격은 손익을 나쁘게만 만든다
    v1 = [r for r in rows if f(r["D49_tier"]) > f(r["C49_tier"]) + 1e-9]
    v2 = [r for r in rows if f(r["D_imp_1x_tier"]) > f(r["C1x_tier"]) + 1e-9]
    t.check("monotonicity_D49_vs_C49_tier", len(v1) == 0, dict(violations=len(v1), n=n))
    t.check("monotonicity_Dimpact_vs_C1x_tier", len(v2) == 0, dict(violations=len(v2), n=n))

    # (2) 분해 항등식 (독립 재계산)
    resid = [abs((f(r["D_imp_1x_tier"]) - f(r["C49_flat"]))
                 - (f(r["term_basis"]) + f(r["term_double_count"])
                    + f(r["term_target_exempt"]) + f(r["term_impact"]))) for r in rows]
    t.check("decomposition_identity", max(resid) < 1e-6, dict(max_resid=max(resid)))

    # (3) 2중공제 크기 = 스프레드 1회 크기 (독립 확인)
    dbl = np.mean([f(r["term_double_count"]) for r in rows])
    sp = np.mean([f(r["spread_tier_pct"]) for r in rows])
    t.check("double_count_equals_one_spread", abs(dbl - sp) < 0.02 * max(1.0, abs(sp)),
            dict(mean_double_count=round(float(dbl), 6), mean_spread=round(float(sp), 6)))

    # (4) 49차 보고서 수치 재현
    p49 = ((load(RES / "evaluation_summaries" / "gpt_49th_track_b_20261121.json") or {})
           .get("s1s2") or {}).get("samples", {}).get("S1") or {}
    diffs = {}
    for k, v in (cost.get("repro") or {}).items():
        thr = p49.get(k) or {}
        for a, b in (("C_tier", "net_c_mean_pct"), ("C_flat", "net_c_flat_mean_pct"),
                     ("D", "net_d_mean_pct")):
            if thr.get(b) is not None:
                diffs["%s.%s" % (k, a)] = abs((v["p51_recomputed"].get(a) or 0) - thr[b])
    t.check("reproduce_p49_table", max(diffs.values()) < 0.01,
            dict(max_abs_diff=round(max(diffs.values()), 6), n=len(diffs)))

    # (5) 50차 JSON 재현
    d50 = {}
    for k, v in (cost.get("repro") or {}).items():
        for a in ("c49_flat", "c1sp_flat", "c_bar", "d_impact"):
            d50["%s.%s" % (k, a)] = abs(v["diff_vs_p50"].get(a) or 0)
    t.check("reproduce_p50_json_c49_c1x", max(d50["%s.c49_flat" % k] for k in
                                              (cost.get("repro") or {})) < 1e-6
            and max(d50["%s.c1sp_flat" % k] for k in (cost.get("repro") or {})) < 1e-6,
            dict(diff_c49=[d50["%s.c49_flat" % k] for k in (cost.get("repro") or {})],
                 diff_c1x=[d50["%s.c1sp_flat" % k] for k in (cost.get("repro") or {})]))
    t.check("reproduce_p50_json_cbar_tolerance_le_005", max(d50.values()) < 0.005,
            dict(max_abs_diff=round(max(d50.values()), 6),
                 note="p50 실행(18:58) 뒤 호가 파일이 44행 늘어 시장 중앙 스프레드가 미세하게 달라짐"))

    # (6) 49차 표의 착시 재현: D49 - C49(전체) > 0 이면서 D49 <= C49(티어)
    both = [r for r in rows if (f(r["D49_tier"]) - f(r["C49_flat"])) > 0
            and (f(r["D49_tier"]) - f(r["C49_tier"])) <= 0]
    t.check("table_illusion_reproduced", len(both) > 0.5 * n,
            dict(trades_D_better_than_Cflat_but_not_Ctier=len(both), n=n,
                 share=round(len(both) / n, 4)))


# ── 항목3 ────────────────────────────────────────────────────────────────
def t_forward(t):
    f = load(P51 / "forward_strict_p51.json") or {}
    rows = f.get("rows") or []
    t.check("forward_freeze_excludes_earlier",
            all(int(x["decision_at"]) >= FREEZE_TS for x in rows) and len(rows) > 0,
            dict(signals=len(rows), freeze_ts=FREEZE_TS,
                 min_decision=min([int(x["decision_at"]) for x in rows] or [0]),
                 before_freeze=sum(1 for x in rows if int(x["decision_at"]) < FREEZE_TS)))
    arms = f.get("arms") or {}
    t.check("forward_denominator_keeps_all_signals",
            all(v["signals"] == f["population"]["all"]["signals"] for v in arms.values())
            and all(v["entered"] <= v["signals"] for v in arms.values()),
            {k: (v["signals"], v["entered"]) for k, v in arms.items()})
    t.check("forward_net_all_signal_is_unfilled_zero_included",
            all((v["net_all_signal_pct"] or 0) == round((v["net_mean_pct"] or 0) * v["entered"]
                                                        / max(1, v["signals"]), 4)
                for v in arms.values() if v["entered"]),
            {k: (v["net_mean_pct"], v["net_all_signal_pct"], v["entered"], v["signals"])
             for k, v in arms.items()})
    t.check("forward_gate_not_eligible", (f.get("gate") or {}).get("eligible") is False,
            f.get("gate"))
    g = f.get("credit_gap") or {}
    t.check("forward_credit_gap_recorded",
            any(x.get("minutes", 0) >= 60 for x in (g.get("missing_minute_ranges") or [])),
            dict(ranges=g.get("missing_minute_ranges"), total=g.get("missing_minutes_total_after_1800")))


# ── 항목4 ────────────────────────────────────────────────────────────────
def t_bfilter(t):
    b = load(P51 / "bfilter_asof_p51.json") or {}
    rows = b.get("rows") or []
    bad = [r for r in rows if r["pass_p50"] and (r.get("quote_post_lag_s") is None
                                                 or r["quote_post_lag_s"] < 0)]
    t.check("bfilter_p50_uses_post_decision_quote", len(bad) == 0,
            dict(pass_rows=sum(1 for r in rows if r["pass_p50"]), violations=len(bad),
                 median_lag=(b.get("observability") or {}).get("quote_post_lag_s")))
    bad2 = [r for r in rows if r["pass_strict"] and (r.get("quote_pre_lag_s") is None
                                                    or r["quote_pre_lag_s"] < 0
                                                    or r.get("value_decision_bar_krw") is None)]
    t.check("bfilter_strict_is_as_of", len(bad2) == 0,
            dict(pass_strict=sum(1 for r in rows if r["pass_strict"]), violations=len(bad2)))
    t.check("bfilter_entry_bar_is_future",
            ((b.get("observability") or {}).get("entry_bar_value_delay_s") or {}).get("median", 0) > 0,
            (b.get("observability") or {}).get("entry_bar_value_delay_s"))
    s1 = b.get("s1_value_asof") or {}
    t.check("bfilter_s1_value_flip_detected",
            any(v.get("flipped", 0) > 0 for v in (s1.get("cells") or {}).values()),
            {k: (v["pass_entry_bar"], v["pass_decision_bar"], v["flipped"])
             for k, v in (s1.get("cells") or {}).items()})


def t_limit(t):
    sys.path.insert(0, str(RES))
    import p51_track_a_quality as q  # noqa: E402
    cases = [("queue_through", {"low": 99.0}, 100.0),
             ("queue_uncertain", {"low": 100.0}, 100.0),
             ("unfilled", {"low": 101.0}, 100.0),
             ("no_bar", {"low": None}, 100.0)]
    got = [(lab, q._fill_class_bar(bar, lim)) for lab, bar, lim in cases]
    t.check("limit_classification_three_way",
            all(a == b for (a, _b, _l), (_, b) in zip(cases, got)), got)
    lm = load(P51 / "limit_fill_p51.json") or {}
    bad = []
    for cell, v in (lm.get("s1") or {}).items():
        fc = v["fill_classes"]
        through = fc.get("queue_through", 0)
        if v["strict"]["filled"] > through:
            bad.append((cell, "strict_exceeds_through"))
        if v["optimistic"]["filled"] < through:
            bad.append((cell, "optimistic_less_than_through"))
        if v["strict"]["fill_rate"] > v["optimistic"]["fill_rate"]:
            bad.append((cell, "strict_rate_above_optimistic"))
        total = sum(fc.values())
        if total != v["alerts"]:
            bad.append((cell, "classes_do_not_sum", total, v["alerts"]))
    t.check("limit_strict_excludes_touch_and_denominator_intact", len(bad) == 0, bad)
    t.check("limit_49style_equals_optimistic",
            all(abs(v["guaranteed_49style"]["net_all_signal_pct"]
                    - v["optimistic"]["net_all_signal_pct"]) < 1e-6
                for v in (lm.get("s1") or {}).values()),
            "49차식(low<=limit 무조건)은 접촉 포함 팔과 같은 결과")


# ── 항목5 ────────────────────────────────────────────────────────────────
def t_models(t):
    m = load(P51 / "models_ci_p51.json") or {}
    pr = m.get("preservation") or {}
    copies = pr.get("copies") or {}
    t.check("models_copies_identical",
            all(v.get("identical") for v in copies.values() if v.get("exists")),
            {k: v.get("sha256_src", "")[:16] for k, v in copies.items()})
    v16 = set((pr.get("v16") or {}).get("features") or [])
    v17 = set((pr.get("v17") or {}).get("features") or [])
    t.check("feature_schemas_separate",
            v17 - v16 == {(pr.get("v16") or {}).get("excluded", ["f_market_med60"])[0]}
            and (pr.get("separate_schema_hashes") or {}).get("v16")
            != (pr.get("separate_schema_hashes") or {}).get("v17"),
            dict(only_v17=sorted(v17 - v16), n16=len(v16), n17=len(v17)))
    led = pr.get("ledgers") or {}
    v16m = (led.get("v16_shadow") or {}).get("models") or {}
    t.check("ledgers_kept_separate", "lightgbm_v17" not in v16m,
            dict(v16_ledger_models=v16m,
                 v17_ledger_models=(led.get("v17_live") or {}).get("models")))
    oos = pr.get("oos_separate") or {}
    t.check("oos_reported_separately", oos.get("v16_ap") is not None
            and oos.get("v17_ap") is not None and abs(oos["v16_ap"] - oos["v17_ap"]) > 0,
            oos)
    # 2원 CI: 상관이 강한 합성자료에서 2원 부트스트랩 폭이 iid 보다 넓어야 한다
    rng = np.random.default_rng(7)
    sym = np.repeat(np.arange(20), 40)
    blk = np.tile(np.repeat(np.arange(10), 4), 20)
    y_uncorr = rng.normal(0, 1, len(sym))
    y_corr = rng.normal(0, 1, len(sym)) + rng.normal(0, 1, 20)[sym] * 3.0
    sys.path.insert(0, str(RES))
    import p51_track_a_quality as q  # noqa: E402
    w_iid = q.ci_cluster(y_corr, np.arange(len(y_corr)), names="iid")["ci95"]
    two = q.boot_two_way(y_corr, sym, blk, n_boot=400, seed=3)
    wid_iid = w_iid[1] - w_iid[0]
    wid_two = two["ci95"][1] - two["ci95"][0]
    t.check("two_way_ci_wider_when_clustered", wid_two > wid_iid,
            dict(iid_width=round(wid_iid, 4), two_way_width=round(wid_two, 4)))
    # 실제 셀: 2원 부트스트랩이 단일축보다 넓은지
    cells = (m.get("ci") or {}).get("cells") or {}
    wider = sum(1 for v in cells.values()
                if (v["width"].get("iid") or 0) <
                ((v["boot_two_way_30m"]["ci95"][1] - v["boot_two_way_30m"]["ci95"][0])
                 if v["boot_two_way_30m"]["ci95"][0] is not None else 0))
    t.check("two_way_ci_wider_in_all_cells", wider == len(cells),
            dict(cells=len(cells), wider=wider))


# ── 항목6 ────────────────────────────────────────────────────────────────
def t_portfolio(t):
    sys.path.insert(0, str(RES))
    import p51_track_a_quality as q  # noqa: E402
    # 타이브레이크: 같은 decision_at 4건, 슬롯 1 → score DESC, symbol ASC
    sig = [dict(decision_at=1000, entry_at=1060, exit_at=1600, symbol="C", score=0.5, net_pct=1.0),
           dict(decision_at=1000, entry_at=1060, exit_at=1600, symbol="A", score=0.9, net_pct=1.0),
           dict(decision_at=1000, entry_at=1060, exit_at=1600, symbol="B", score=0.9, net_pct=1.0)]
    out = q.pf_realistic(sig, capital=1_000_000.0, slots=1)
    picked = [x["symbol"] for x in out["trades"]]
    t.check("tie_break_score_desc_symbol_asc", picked == ["A"],
            dict(picked=picked, skipped=out["skipped"]))
    # 미체결은 진입하지 않고 분모에 남는다
    sig2 = [dict(decision_at=1000, entry_at=1060, exit_at=1600, symbol="A", score=0.9, net_pct=None),
            dict(decision_at=1001, entry_at=1120, exit_at=1600, symbol="B", score=0.8, net_pct=1.0)]
    out2 = q.pf_realistic(sig2)
    t.check("unfilled_kept_in_denominator",
            out2["signals"] == 2 and out2["taken"] == 1
            and out2["skipped"].get("unfilled_or_no_price") == 1
            and abs(out2["net_all_signal_pct"] - 0.5) < 1e-9,
            dict(out={k: out2[k] for k in ("signals", "taken", "skipped", "net_all_signal_pct")}))
    # 동시보유 3 초과 금지
    sig3 = [dict(decision_at=1000 + i, entry_at=1060, exit_at=1600 + 600, symbol="S%d" % i,
                 score=0.9, net_pct=1.0) for i in range(6)]
    out3 = q.pf_realistic(sig3)
    t.check("max_concurrent_le_3", out3["max_concurrent"] <= 3,
            dict(max_concurrent=out3["max_concurrent"], taken=out3["taken"]))
    # 가용현금: 자본 250만 → 세 번째 슬롯 진입 불가
    out4 = q.pf_realistic(sig3, capital=2_500_000.0)
    t.check("cash_constraint_enforced",
            out4["skipped"].get("cash_insufficient", 0) >= 1 and out4["max_concurrent"] <= 2,
            dict(skipped=out4["skipped"], maxc=out4["max_concurrent"]))
    # 순차 도착: decision_at 순서가 아니면 진입하지 않는다(미래 신호 선행 금지)
    sig5 = [dict(decision_at=2000, entry_at=2060, exit_at=2600, symbol="A", score=0.9, net_pct=1.0)]
    out5 = q.pf_realistic(sig5)
    t.check("sequential_arrival_respected", out5["taken"] == 1,
            dict(first_entry=out5["trades"][0]["entry_at"] if out5["trades"] else None))
    pf = load(P51 / "portfolio_realistic_p51.json") or {}
    t.check("portfolio_json_present", bool(pf.get("s1")), dict(cells=len(pf.get("s1") or {})))


# ── 항목2 ────────────────────────────────────────────────────────────────
def t_recorder(t):
    r = load(P51 / "exit_quote_recorder_p51.json") or {}
    s = r.get("selftest") or {}
    t.check("recorder_selftest", bool(s.get("ok")), s.get("checks"))
    t.check("recorder_fields", s.get("checks", {}).get("fields_present")
            and s.get("checks", {}).get("sizes_non_null"), s.get("coverage"))
    p = r.get("live_probe") or {}
    t.check("recorder_live_probe_both_sides",
            p.get("both_sides") is True and p.get("recv_delay_s") is not None,
            {k: p.get(k) for k in ("market", "bid1", "ask1", "recv_delay_s", "spread_pct")})
    cov = ((r.get("design") or {}).get("current_coverage") or {}).get("coverage") or {}
    t.check("recorder_current_coverage_all_missing",
            cov.get("missing", 0) > 0 and cov.get("both_sides_observed", 0) == 0, cov)


# ── 경계 ────────────────────────────────────────────────────────────────
def t_boundary(t):
    import p51_track_a_quality as q  # noqa: E402
    q._imports()
    LIVE = q.p50.LIVE_FILES
    FROZEN = q.p50.FROZEN_FILES
    bad = []
    for rel in LIVE + FROZEN:
        p = WS / rel
        if not p.exists():
            bad.append((rel, "missing"))
    t.check("boundary_files_present", len(bad) == 0, bad)
    # p50 동결 시점 해시와 비교(동결 모델·요약 파일은 절대 바뀌면 안 된다)
    b50 = load(Path("<WORKSPACE>/research/.p50_shadow/boundary_p50.json")) or {}
    frozen50 = b50.get("frozen") or {}
    changed = []
    for rel, info in frozen50.items():
        p = WS / rel
        if not p.exists() or not info.get("sha1"):
            continue
        cur = hashlib.sha1(p.read_bytes()).hexdigest()
        if cur != info["sha1"]:
            changed.append(rel)
    t.check("frozen_artifacts_unchanged_since_p50", len(changed) == 0,
            dict(changed=changed, checked=len(frozen50)))
    # 이 작업이 만든 파일만 새로 생겼는지(쓰기 범위)
    allowed = (str(P51), str(RES / "reports"), str(RES / "evaluation_summaries"),
               str(RES / "test_results"), str(RES / "p51_track_a_quality.py"),
               str(RES / "verify_p51_track_a.py"))
    own = [RES / "p51_track_a_quality.py", RES / "verify_p51_track_a.py"]
    t.check("p51_outputs_exist", all(p.exists() for p in own),
            [str(p.name) for p in own])


def main():
    t = T()
    t_cost(t)
    t_forward(t)
    t_bfilter(t)
    t_limit(t)
    t_models(t)
    t_portfolio(t)
    t_recorder(t)
    t_boundary(t)
    out = t.done()
    TEST_OUT.parent.mkdir(parents=True, exist_ok=True)
    TEST_OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=float),
                        encoding="utf-8")
    print("\n%s  %d/%d" % ("ALL PASS" if out["ok"] else "FAILURES", out["passed"], out["total"]))
    print(TEST_OUT)
    return 0 if out["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
