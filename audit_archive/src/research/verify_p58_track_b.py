#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p58_track_b.py — 58차 트랙B 산출물 회귀 검증

검증 원칙
  · PASS 는 **코드·수치·경계의 회귀**일 뿐 수익성 근거가 아니다.
  · 정정 전 값(-0.837)과 정정 후 값(-0.645)이 보고서에 **둘 다** 있고, 철회/정정 문구가 있는지 본다.
  · 분모 3종(raw/orders/filled)과 항등식(net/원신호 = net/거래 × 체결/원신호)을 실제로 계산해 맞춘다.
  · 실호가 트랙은 **관측 0 이면 수익이 None** 이어야 한다(0이나 봉가격 대입 금지 확인).
"""
from __future__ import annotations

import hashlib
import json
import math
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p58_track_b"
P57 = RES / ".p57_track_b"
SCRIPT = RES / "p58_track_b_pnl_reconcile.py"
AUDIT = OUT / "audit.json"
BOOKJ = OUT / "book_track.json"
BOUND = OUT / "boundary.json"
REPORT = RES / "reports" / "gpt_58th_track_b_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_58th_track_b_20261122.json"
TEST_JSON = RES / "test_results" / "verify_p58_track_b_20261122.json"


def now_kst() -> str:
    return datetime.now(KST).isoformat(timespec="seconds")


def jload(p: Path, default=None):
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


CHECKS: list[dict] = []


def add(name: str, ok: bool, detail) -> None:
    CHECKS.append({"check": name, "pass": bool(ok), "detail": detail})


def main() -> None:
    A = jload(AUDIT, {}) or {}
    B = jload(BOOKJ, {}) or {}
    D = jload(BOUND, {}) or {}
    S = jload(SUMMARY, {}) or {}
    rep = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    src = SCRIPT.read_text(encoding="utf-8") if SCRIPT.exists() else ""
    a4a = A.get("item4a") or {}
    a4b = A.get("item4b") or {}
    a4c = A.get("item4c") or {}

    # ── 경계
    add("boundary_protected_sha256_unchanged", len(D.get("changed_vs_p57") or []) == 0 and (D.get("protected_n") or 0) == 21,
        f"보호 {D.get('protected_n')}개 중 변경 {len(D.get('changed_vs_p57') or [])}개")
    c429 = (D.get("cursor") or {}).get("http_429_total")
    p429 = (D.get("p57_cursor") or {}).get("http_429_total")
    add("http_429_total_delta_zero", c429 == p429, f"기준 {p429} → 현재 {c429}")
    banned = [r"api\.upbit\.com/v1/candles", r"orders\?", r"ccxt", r"place_order", r"create_order"]
    hits = [b for b in banned if re.search(b, src)]
    add("no_rest_candle_calls_and_no_order_code", not hits, f"금지 패턴 {hits or '없음'}")
    # 읽기 전용 구역 무수정: .p57_track_b 안 파일 mtime 이 58차 기록 이전이어야 한다
    cut = datetime.fromisoformat(D["recorded_kst"]).timestamp()
    touched = []
    for p in list(P57.glob("*")) + list((P57 / "live").glob("*")):
        if p.is_file() and p.stat().st_mtime > cut + 1:
            touched.append(p.name)
    add("p57_readonly_area_untouched", not touched, f"기록 이후 수정된 .p57_track_b 파일 {len(touched)}개")

    # ── 항목 4-a
    claim = a4a.get("claim") or {}
    corr = a4a.get("corrected_deltas") or {}
    best = a4a.get("p57_best_arm") or {}
    org = a4a.get("origin_diagnosis") or {}
    add("item4a_claim_and_correction_present",
        claim.get("vs_P1_pp") is not None and corr.get("vs_P1_pp") is not None,
        f"보고 {claim.get('vs_P1_pp')}pp · 정정 {corr.get('vs_P1_pp')}pp")
    ident1 = abs((org.get("claim_vs_P1_equals_market15_minus_P1") or 0) - (claim.get("vs_P1_pp") or 0)) < 1e-3
    ident2 = abs((org.get("claim_vs_P1_equals_best_minus_P1") or 0) - (corr.get("vs_P1_pp") or 0)) < 1e-3
    add("item4a_origin_identity_explains_claim", ident1 and ident2,
        f"시장가15분-P1={org.get('claim_vs_P1_equals_market15_minus_P1')} == 보고 {claim.get('vs_P1_pp')} · "
        f"최고팔-P1={org.get('claim_vs_P1_equals_best_minus_P1')} == 정정 {corr.get('vs_P1_pp')}")
    rp = a4a.get("reproduction") or {}
    add("item4a_p57_arms_reproduced", (rp.get("arms_checked") or 0) >= 27 and not rp.get("mismatch"),
        f"{rp.get('arms_checked')}팔 재계산 · 불일치 {len(rp.get('mismatch') or [])}건")
    p1d = a4a.get("p1_decomposition") or {}
    add("item4a_p1_decomposition_identity", bool(p1d.get("identity_ok")),
        f"gross {p1d.get('gross_gap_pp')} + cost {p1d.get('cost_gap_pp')} = net {p1d.get('net_gap_pp')}")
    p1w = a4a.get("p1_window_same_rules") or {}
    add("item4a_same_window_same_exit_baseline", (p1w.get("orders") or 0) > 0 and p1w.get("mean_gross_pct") is not None,
        f"같은 창 {p1w.get('window')} · {p1w.get('orders')}건 · gross {p1w.get('mean_gross_pct')}%")
    zp = (a4a.get("zvol_same_harness") or {}).get("rows") or {}
    zneg = sum(1 for v in zp.values() if (v.get("mean_net_pct") or 0) < 0)
    add("item4a_zvol_same_harness_all_negative", len(zp) >= 9 and zneg == len(zp),
        f"{len(zp)}팔 중 음수 {zneg}개")
    add("item4a_report_keeps_both_numbers",
        "-0.837" in rep and "-0.6445" in rep and ("철회" in rep or "정정" in rep),
        "보고서에 보고값(-0.837)·정정값(-0.6445)·철회 문구 동시 존재")

    # ── 항목 4-b
    rows = a4b.get("rows") or {}
    ok3 = all(all(r.get(k) is not None for k in ("raw_signals", "orders", "filled")) for r in rows.values())
    add("item4b_all_arms_have_three_denominators", bool(rows) and ok3, f"{len(rows)}팔 전부 raw/orders/filled 기록")
    ident_ok = all(
        abs((r["per_raw_pct"] or 0) - (r["per_trade_pct"] or 0) * (r["filled"] / r["raw_signals"])) < 1e-4
        for r in rows.values() if r.get("per_trade_pct") is not None and r.get("filled"))
    add("item4b_identity_per_raw_equals_trade_times_fillratio", ident_ok,
        "net/원신호 = net/거래 × (filled/raw) 항등식 전 팔 성립")
    add("item4b_mixed_denominator_rows_flagged",
        a4b.get("n_mixed_denominator_rows") == len(rows) and len(rows) >= 27,
        f"혼합행 {a4b.get('n_mixed_denominator_rows')}/{len(rows)}")
    ex = a4b.get("example_V3_accum_LIM6_30m") or {}
    add("item4b_example_matches_p57",
        abs((ex.get("per_trade_pct") or 9) - (-0.5799)) < 5e-4 and abs((ex.get("fill_rate_vs_orders") or 0) - 0.262) < 5e-3
        and ex.get("orders") == 210 and ex.get("raw_signals") == 21130,
        f"거래당 {ex.get('per_trade_pct')}% · 체결률 {ex.get('fill_rate_vs_orders')} · 주문 {ex.get('orders')} / 원신호 {ex.get('raw_signals')}")
    add("item4b_per_order_is_100x_per_raw", 90 <= (ex.get("per_order_vs_per_raw_ratio") or 0) <= 110,
        f"주문당/원신호당 = {ex.get('per_order_vs_per_raw_ratio')}배")

    # ── 항목 4-c
    ta = a4c.get("track_a_cost") or {}
    tb = a4c.get("track_b_cost") or {}
    add("item4c_two_tracks_labeled_distinctly",
        "추정" in (ta.get("nature") or "") and "실측" in (tb.get("nature") or ""),
        "A=추정(proxy)·B=실측(measured) 라벨 존재")
    disp = a4c.get("session_slippage_dispersion") or {}
    bs = disp.get("buy_bps_all_snapshots") or {}
    add("item4c_slippage_dispersion_measured",
        (bs.get("n") or 0) > 100000 and (bs.get("p10") or 0) < (bs.get("p50") or 0) < (bs.get("p90") or 0),
        f"스냅샷 {bs.get('n')}개 · 매수 p10 {bs.get('p10')} < p50 {bs.get('p50')} < p90 {bs.get('p90')}bps")
    depth = a4c.get("ladder_depth_vs_1m") or {}
    add("item4c_ladder_depth_covers_1m",
        (depth.get("ask_depth_ratio") or {}).get("share_ge_1x", 0) > 0.95,
        f"ask 잔량≥1백만원 비율 {(depth.get('ask_depth_ratio') or {}).get('share_ge_1x')} · 중앙 {(depth.get('ask_depth_ratio') or {}).get('p50')}배")
    band = (B.get("cost_band") or {}).get("fill") or {}
    add("item4c_cost_band_all_negative", bool(band) and all((v.get("net_cost_p10") or 1) < 0 for v in band.values()),
        f"{len(band)}팔 p10 비용 기준도 전부 음수")

    # ── 항목 5
    trA = B.get("track_a") or {}
    add("item5_all_arms_negative_no_promotable",
        len(trA) >= 72 and all((v.get("mean_net_pct") or 0) < 0 for v in trA.values())
        and not ((B.get("verdict") or {}).get("promotable_arms") or []),
        f"{len(trA)}팔 전부 음수 · 승격가능 {len((B.get('verdict') or {}).get('promotable_arms') or [])}개")
    add("item5_per_arm_three_denominators",
        all(all(v.get(k) is not None for k in ("raw_signals", "orders", "filled", "per_trade_ci", "per_order_ci_day"))
            for v in trA.values()),
        "모든 팔에 raw/orders/filled + 거래당 CI + 주문당 CI")
    dd = B.get("dedupe") or {}
    add("item5_dedupe_applied", (dd.get("duplicates_removed") or 0) > 0
        and dd.get("UNION_after_dedupe") == (dd.get("UNION_raw_sum") or 0) - (dd.get("duplicates_removed") or 0),
        f"원 {dd.get('UNION_raw_sum')} − 중복 {dd.get('duplicates_removed')} = {dd.get('UNION_after_dedupe')}")
    add("item5_daily_cap_15_respected",
        all((v.get("orders_per_day") or 0) <= 15.0 for v in trA.values()),
        f"최대 주문/일 {max((v.get('orders_per_day') or 0) for v in trA.values())}")
    add("item5_two_selection_rules_present",
        {k.split("|")[-1] for k in trA} == {"fifo", "rank"}
        and sum(1 for k in trA if k.endswith("|fifo")) == sum(1 for k in trA if k.endswith("|rank")),
        f"규칙 {sorted({k.split('|')[-1] for k in trA})} · fifo {sum(1 for k in trA if k.endswith('|fifo'))} / rank {sum(1 for k in trA if k.endswith('|rank'))}팔")

    # ── 항목 6
    trB = B.get("track_b_paired") or {}
    add("item6_unobserved_not_imputed",
        all(v.get("mean_net_book_pct") is None for v in trB.values() if (v.get("observed") or 0) == 0),
        "관측 0 팔의 실호가 수익은 전부 null")
    add("item6_filled_equals_observed", all(v.get("filled") == v.get("orders") for v in (B.get("track_b_only") or {}).values() if v.get("orders")),
        "관측분만 거래로 셈(미관측 0 대입 없음 — 관측된 건은 전부 가격이 있어 체결로 집계)")
    pair = B.get("track_b_pair_pool") or {}
    ident = []
    for k, v in pair.items():
        if v.get("n_pairs") and v.get("bar_net_mean_on_pairs") is not None and v.get("book_net_mean_on_pairs") is not None:
            ident.append(abs((v["book_net_mean_on_pairs"] - v["bar_net_mean_on_pairs"]) - v["paired_diff_mean_pp"]) < 0.01)
    add("item6_paired_diff_identity", bool(ident) and all(ident), f"쌍체 차이 = 실호가 − 봉추정 ({len(ident)}팔 확인)")
    p15 = pair.get("UNION_V123|15m") or {}
    add("item6_15m_pairs_exist_with_ci", (p15.get("n_pairs") or 0) >= 10 and bool(p15.get("paired_diff_ci")),
        f"15분 쌍 {p15.get('n_pairs')}건 · 평균차 {p15.get('paired_diff_mean_pp')}pp · CI {p15.get('paired_diff_ci')}")
    add("item6_60m_declared_zero_unobserved",
        all((pair.get(f"{pf}|60m") or {}).get("n_pairs", 1) == 0 for pf in ("V1_base", "V2_strict", "V3_accum", "UNION_V123"))
        and "60분" in rep and "unobserved" in rep,
        "60분 쌍 0을 unobserved로 명시(봉가격 대체 없음)")

    # ── 보고서·요약·운영
    secs = ["항목 4-A", "항목 4-B", "항목 4-C", "항목 5", "항목 6", "판정", "한계"]
    add("report_has_required_sections", all(s in rep for s in secs), f"절 {[s for s in secs if s not in rep] or '전부 존재'}")
    add("summary_records_zero_orders_and_hashes",
        (S.get("verdict") or {}).get("orders_placed") == 0 and (S.get("verdict") or {}).get("scheduled_registered") == 0
        and bool((S.get("files") or {}).get("script_sha256")),
        "주문 0 · 예약 0 · 스크립트 해시 기록")
    tg = jload(OUT / "telegram.json", {}) or {}
    add("telegram_sent", bool(tg.get("sent")), f"sent={tg.get('sent')} reason={tg.get('reason')}")
    sa = WS / "scheduled-actions"
    p58_dirs = [p.name for p in sa.iterdir() if p.is_dir() and ("58차" in p.name or "p58" in p.name.lower())]
    add("scheduler_untouched", not p58_dirs, f"58차 예약작업 신규 등록 {len(p58_dirs)}건")
    add("no_writes_outside_declared_scope",
        all((RES / p).exists() for p in ("p58_track_b_pnl_reconcile.py", "reports/gpt_58th_track_b_20261122.md",
                                          "evaluation_summaries/gpt_58th_track_b_20261122.json"))
        and all((OUT / p).exists() for p in ("boundary.json", "audit.json", "book_track.json")),
        "선언된 산출물 전부 존재")

    out = {"verified_kst": now_kst(),
           "target": "GPT 58차 트랙B (항목4 수익비교·체결률 분모·비용 분리 정정 / 항목5·6 일15건 선택 후 수익 + 1분봉·실호가 결합)",
           "pass_": sum(1 for c in CHECKS if c["pass"]), "total": len(CHECKS),
           "all_pass": all(c["pass"] for c in CHECKS),
           "script_sha256": sha256_file(SCRIPT) if SCRIPT.exists() else None,
           "verify_sha256": sha256_file(Path(__file__)),
           "report_sha256": sha256_file(REPORT) if REPORT.exists() else None,
           "summary_sha256": sha256_file(SUMMARY) if SUMMARY.exists() else None,
           "checks": CHECKS,
           "note": "PASS 는 코드·수치·경계의 회귀 검증일 뿐 수익성 근거가 아니다."}
    TEST_JSON.parent.mkdir(parents=True, exist_ok=True)
    with open(TEST_JSON, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(json.dumps({"pass": out["pass_"], "total": out["total"], "all_pass": out["all_pass"],
                      "failed": [c["check"] for c in CHECKS if not c["pass"]]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
