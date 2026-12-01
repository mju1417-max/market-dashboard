#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p57_track_b.py — GPT 제57차 트랙B 독립 회귀검증

검증 대상(제57차 트랙B = 항목 3 급등 전 패턴 재집중 · 항목 4 15/30/60분 매매 기준 변경)
  1) 경계: 보호파일 sha256 불변 / 운영 http_429_total 증가 0 / REST 캔들 호출 0 / 주문 코드 없음
  2) 항목3-A: 1분봉 13.7일 패널의 ①가격 ②거래대금 × 대조군(동일 시각·유사 유동성·유사 변동성)
  3) 항목3-B: WS 미시 세션의 ③체결강도 ④5단 호가 변화 — 표본 부족의 '정직한 표기' 확인
  4) 항목4: 탐지 정확도와 매매 순수익의 분리 측정, 거래당·시도당 손익, CI 하한 규칙, P1/P2/imb5 비교
  5) 산출물: 보고서·요약·텔레그램, 수치 재현(원천에서 다시 세어 대조)

사용: python3 verify_p57_track_b.py [--json]
종료 코드 0 = 전항 PASS, 1 = FAIL 있음
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p57_track_b"
REPORT = RES / "reports" / "gpt_57th_track_b_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_57th_track_b_20261122.json"
TEST_JSON = RES / "test_results" / "verify_p57_track_b_20261122.json"
SCRIPT = RES / "p57_track_b_patterns.py"
VERIFY = RES / "verify_p57_track_b.py"
OPS_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
CURSOR = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "collector_cursor.json"
RESULTS: list = []


def add(name: str, ok: bool, detail="", **extra):
    RESULTS.append({"check": name, "pass": bool(ok), "detail": detail, **extra})
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))


def jload(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default if default is not None else {}


def sha(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()
    base = jload(OUT / "boundary_base.json", {})
    ops_ev = jload(OUT / "ops_events.json", {})
    ops_st = jload(OUT / "ops_study.json", {})
    mic = jload(OUT / "micro_study.json", {})
    det = jload(OUT / "detect.json", {})
    cost = jload(OUT / "cost_table.json", {})
    sumry = jload(SUMMARY, {})
    tg = jload(OUT / "telegram.json", {})
    cur = jload(CURSOR, {})

    # ── 1. 경계
    files = base.get("files", {})
    bad = []
    for rel, rec in files.items():
        p = WS / rel
        if rec.get("missing"):
            continue
        if not p.exists() or sha(p) != rec.get("sha256"):
            bad.append(rel)
    add("boundary_protected_sha256_unchanged", not bad and bool(files),
        f"보호 {len(files)}개 중 변경 {len(bad)}개" + (f" → {bad[:3]}" if bad else ""))
    b429 = (base.get("cursor") or {}).get("http_429_total")
    n429 = cur.get("http_429_total")
    add("http_429_total_delta_zero", b429 is not None and n429 == b429,
        f"기준 {b429} → 현재 {n429} (Δ{None if b429 is None else (n429 or 0) - b429})")
    src = SCRIPT.read_text(encoding="utf-8")
    risk = [t for t in ("python-requests", "requests.get", "requests.post", "https://api.upbit.com",
                        "/v1/orders", "place_order", "create_order", "ccxt") if t in src]
    live_runs = []
    if (OUT / "live" / "runs.jsonl").exists():
        live_runs = [json.loads(x) for x in (OUT / "live" / "runs.jsonl").read_text().splitlines() if x.strip()]
    rest_used = [r for r in live_runs if r.get("rest_endpoints")]
    add("rest_candle_calls_zero_and_no_order_code", not risk and not rest_used,
        f"금지 패턴 {risk or '없음'} · 수집 runs {len(live_runs)}건 중 REST 사용 {len(rest_used)}건")

    # ── 2. 항목3-A
    st = ops_st.get("surge_types", {})
    need = ["E5(5분+3%)", "E15(15분+5%)", "E60(60분+5%)"]
    have = [k for k in need if k in st]
    sizes = {k: st[k].get("n_matched") for k in have}
    ok_pair = all(k in st and st[k].get("features", {}).get("pre_ret60", {}).get("n", 0) >= 20
                  and st[k].get("features", {}).get("pre_tvrel15", {}).get("n", 0) >= 20 for k in have)
    add("item3a_three_surge_types_with_controls", len(have) == 3 and ok_pair,
        f"유형 {have} · 매칭 사건수 {sizes} · ①ret60 ②tvrel15 각 n≥20")
    bal = {k: st[k].get("balance_after_matching", {}) for k in have}
    ok_bal = all(bal[k].get("log24h_turnover_mean_diff") is not None
                 and abs(bal[k]["log24h_turnover_mean_diff"]) <= 0.1
                 and abs(bal[k]["log24h_vol_mean_diff"]) <= 0.1 for k in have)
    add("item3a_control_balance_after_matching", ok_bal,
        "; ".join(f"{k}: 매출 {bal[k].get('log24h_turnover_mean_diff')}·변동성 {bal[k].get('log24h_vol_mean_diff')}"
                  for k in have))
    cov = {k: st[k].get("matched_coverage") for k in have}
    add("item3a_matched_coverage_honestly_reported", all(v is not None and v < 1.0 for v in cov.values()),
        f"매칭 커버리지 {cov} — 미매칭 사건을 숨기지 않고 비율로 남김")
    per_mk = ops_ev.get("per_market", {})
    sample = sorted(per_mk)[:6]
    mism = []
    con = sqlite3.connect(f"file:{OPS_DB}?mode=ro", uri=True)
    for mk in sample:
        rows = con.execute("select ts_kst, close from candles_1m where market=? order by ts_kst", (mk,)).fetchall()
        ts = [int(datetime.fromisoformat(r[0]).timestamp()) for r in rows]
        cl = [float(r[1]) for r in rows]
        cnt = 0
        last = -10 ** 9
        for i in range(5, len(ts)):
            if ts[i] - ts[i - 5] != 300 or cl[i - 5] <= 0:
                continue
            if (cl[i] / cl[i - 5] - 1) * 100 >= 3.0 and i - last > 5:
                cnt += 1
                last = i
        if cnt != per_mk[mk].get("e5"):
            mism.append((mk, cnt, per_mk[mk].get("e5")))
    con.close()
    add("item3a_event_count_reproduced_from_db", not mism,
        f"표본 {len(sample)}종목 5분+3% 재계산 일치" + (f" · 불일치 {mism[:2]}" if mism else ""))

    # ── 3. 항목3-B
    evn = mic.get("n_events", {})
    lab = mic.get("label_study_fwd15", {})
    ofi = lab.get("ofi300", {})
    ok_ofi = ofi.get("n", 0) >= 1000 and ofi.get("ic_spearman_fwd15") is not None
    ok_book = all(lab.get(k, {}).get("n", 0) >= 1000 for k in ("aunexp300", "imb5", "dimb300"))
    add("item3b_orderflow_and_ladder_features_present", ok_ofi and ok_book,
        f"③ofi300 n={ofi.get('n')} IC={ofi.get('ic_spearman_fwd15')} · ④aunexp/imb5/dimb n="
        f"{[lab.get(k, {}).get('n') for k in ('aunexp300', 'imb5', 'dimb300')]}")
    st_blocks = mic.get("event_study", {})
    small = [k for k in need if k in st_blocks and st_blocks[k].get("n_matched", 0) < 20]
    verdict_ok = all(("못 밝힘" in (st_blocks[k].get("verdict") or "")) for k in small)
    limits = mic.get("limits", {})
    add("item3b_small_sample_declared_not_invented", len(small) > 0 and verdict_ok and bool(limits),
        f"사건 표본 부족 유형 {[(k, st_blocks[k].get('n_matched')) for k in small]} · 한계 절 {list(limits)[:4]}")
    add("item3b_event_counts_stated", bool(evn) and all(isinstance(v, int) for v in evn.values()),
        f"사건 수 {evn}")

    # ── 4. 항목4
    d = det.get("detection", {})
    tr = det.get("trading_arms", {})
    holds = {h: any(k.endswith(f"_{h}m") for k in tr) for h in (15, 30, 60)}
    sepa = (d.get("precision_E5_within_30m") is not None and d.get("base_rate_E5_within_30m") is not None
            and d.get("lift_E5") is not None and d.get("recall_by_type"))
    add("item4_detection_measured_separately", bool(d) and sepa,
        f"정밀도 {d.get('precision_E5_within_30m')} (기준선 {d.get('base_rate_E5_within_30m')}, lift {d.get('lift_E5')}) "
        f"· 재현율 {[(k, v.get('recall')) for k, v in (d.get('recall_by_type') or {}).items()]}")
    add("item4_hold_15_30_60_all_present", all(holds.values()), f"보유기간 {holds}")
    both = [k for k, v in tr.items()
            if v.get("mean_net_pct") is not None and v.get("expected_net_per_attempt_pct") is not None]
    add("item4_per_trade_and_per_attempt_reported", len(both) >= 6,
        f"거래당·시도당 동시 산출 {len(both)}/{len(tr)} 팔")
    gross_ok = all((v.get("mean_gross_pct") is None or v.get("mean_net_pct") is None
                    or v["mean_net_pct"] < v["mean_gross_pct"]) for v in tr.values())
    cmin = (cost.get("pooled") or {})
    add("item4_net_below_gross_for_all_arms", gross_ok,
        f"풀링 비용 스프레드 {cmin.get('spread_bps')}bps·매수 {cmin.get('buy_slip_bps')}bps·매도 {cmin.get('sell_slip_bps')}bps")
    v = det.get("verdict", {})
    any_pos = any((x.get("net_ci_symbol_cluster") or [None])[0] is not None
                  and x["net_ci_symbol_cluster"][0] > 0 for x in tr.values())
    add("item4_ci_rule_applied", bool(v) and (v.get("promotable") == any_pos),
        f"승격가능={v.get('promotable')} · CI 하한>0 팔 존재={any_pos} · 최고팔 {v.get('best_arm')} "
        f"(하한 {v.get('best_ci_lower')})")
    base_arms = det.get("baseline_arms_p55", {})
    add("item4_baseline_comparison_present", "P1_rule_struct" in base_arms and "P2_natural_rule_chase_demote" in base_arms
        and "B0_uncond_15m" in tr and "IMB5_TOP10" in (mic.get("trades") or {}),
        f"P1 {base_arms.get('P1_rule_struct', {}).get('net_mean_pct')}% · "
        f"P2 {base_arms.get('P2_natural_rule_chase_demote', {}).get('net_mean_pct')}% · "
        f"imb5(MKT15) {(mic.get('trades') or {}).get('IMB5_TOP10', {}).get('MKT_15m', {}).get('mean_net_pct')}% · "
        f"무조건진입 {tr.get('B0_uncond_15m', {}).get('mean_net_pct')}%")
    mic_tr = mic.get("trades", {})
    sane = True
    for sig, arms in mic_tr.items():
        for k, x in arms.items():
            mn = x.get("mean_net_pct")
            if mn is not None and (abs(mn) > 50 or (x.get("entered") or 0) > (x.get("attempts") or 0)):
                sane = False
    add("item4_micro_trade_simulation_sane", sane and bool(mic_tr),
        f"신호 {list(mic_tr)} · |순수익|<50%·진입≤시도 확인")
    add("imb5_single_signal_not_prioritized", "제외" in str(limits.get("imb5", "")) and (
        "제외" in (REPORT.read_text(encoding="utf-8") if REPORT.exists() else "")),
        "미시·보고서 모두 '탐색 특징 전용, 단독 우선 개발 제외' 표기")

    # ── 5. 산출물
    ok_files = REPORT.exists() and SUMMARY.exists()
    add("report_and_summary_exist", ok_files,
        f"보고서 {REPORT.stat().st_size if REPORT.exists() else 0}B · 요약 {SUMMARY.stat().st_size if SUMMARY.exists() else 0}B")
    if ok_files:
        md = REPORT.read_text(encoding="utf-8")
        secs = ["항목 3", "항목 4", "판정", "한계"]
        add("report_has_required_sections", all(s in md for s in secs),
            f"절 확인 {[s for s in secs if s in md]}")
    hashes_ok = bool(sumry.get("hashes", {}).get("script_sha256")) and \
        sumry.get("promotions") == 0 and sumry.get("auto_enabled") is False and sumry.get("orders_placed") == 0
    add("summary_records_hashes_and_zero_orders", hashes_ok,
        f"승격 {sumry.get('promotions')} · 자동 {sumry.get('auto_enabled')} · 주문 {sumry.get('orders_placed')}")
    add("telegram_sent", bool(tg.get("sent")), f"sent={tg.get('sent')} reason={tg.get('reason')}")
    add("scheduler_untouched", not any("57차-트랙B" in p.name or "p57" in p.name
                                       for p in (WS / "scheduled-actions").glob("*")),
        "예약작업 폴더 신규 등록 없음(자동 주문·예약 미등록)")

    total = len(RESULTS)
    passed = sum(1 for r in RESULTS if r["pass"])
    out = {"verified_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "target": "GPT 57차 트랙B (항목3 급등전패턴·대조군 / 항목4 15·30·60분 매매)",
           "pass_": passed, "total": total, "all_pass": passed == total,
           "script_sha256": sha(SCRIPT) if SCRIPT.exists() else None,
           "verify_sha256": sha(VERIFY) if VERIFY.exists() else None,
           "report_sha256": sha(REPORT) if REPORT.exists() else None,
           "summary_sha256": sha(SUMMARY) if SUMMARY.exists() else None,
           "checks": RESULTS,
           "note": "PASS 는 코드·수치·경계의 회귀 검증일 뿐 수익성 근거가 아니다."}
    TEST_JSON.parent.mkdir(parents=True, exist_ok=True)
    TEST_JSON.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"\n{passed}/{total} PASS → {TEST_JSON.relative_to(WS)}")
    if args.json:
        print(json.dumps(out, ensure_ascii=False))
    return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
