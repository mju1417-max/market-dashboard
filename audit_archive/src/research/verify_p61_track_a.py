#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p61_track_a.py — 61차 트랙A 회귀·독립검증.

검증 항목
  V1  보호파일 무변경: 57차 `boundary_base.json`의 sha256 전수 재측정 → 변경 0
  V2  읽기 전용 입력 무변경: `.p61_track_a/ro_baseline.json`의 60·59·57차 산출 sha256 재측정 → 변경 0
  V3  60차 재현: 4정책 중 원형(A_future)이 60차 `sim_result`와 거래·시도·무거래·합계 일치(W3·OOS)
  V4  원장 항등식: 364 = 289 + 75 · 75 = 13 + 62 · 351 = 289 + 62 · 원장 13행 합계 일치
  V5  인과성: 위반 함수 = simulate_one 하나 · 선정 라인 미래참조 0 · ENTRY 특징 누수 0 ·
      인과적 대체 규칙이 원형과 동일 결과(차 0)
  V6  비용: 57차 표가 '중간가 대비'임을 문면·수치(슬리피지/스프레드≈0.5)로 확인 ·
      기본비용−60차 차이 = 스프레드 합/100 (산술 항등)
  V7  WATCH 동결: frozen 4모델·특징 일치 · p 재계산 오차 < 1e-6 · 앵커·선택 불일치 0 ·
      정밀도 84/364 · 재현율 84/235 · 30% vs 23.1% 분해 항등 3종
  V8  자산곡선 산술: 원화 손익 = Σ(100만원×순수익률) · 자본수익 = 손익/300만원 · MDD ≤ 0
  V9  경계: p61 스크립트에 주문·REST 코드 없음(텔레그램 단방향만) · 쓰기 경로가 허용 목록 안
  V10 산출물: 보고서·요약·7개 JSON 존재 · 보고서에 핵심 수치 포함
"""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p61_track_a"
P60 = RES / ".p60_track_b"
P57 = RES / ".p57_track_b"
SCRIPT = RES / "p61_track_a_audit.py"
VERIFY = RES / "verify_p61_track_a.py"
TEST_JSON = RES / "test_results" / "verify_p61_track_a_20261122.json"

CHECKS: list[dict] = []


def check(name: str, ok: bool, detail):
    CHECKS.append({"check": name, "ok": bool(ok), "detail": detail})
    print(("PASS" if ok else "FAIL"), name, json.dumps(detail, ensure_ascii=False)[:400])


def jload(p):
    return json.loads(Path(p).read_text(encoding="utf-8"))


def sha256_file(p):
    try:
        return hashlib.sha256(Path(p).read_bytes()).hexdigest()
    except Exception:  # noqa: BLE001
        return None


def main() -> int:
    # ── V1 보호파일 무변경(운영 수집기·동결 P1/P2·모델·예산·D70c·실거래·운영 원장)
    base = jload(P57 / "boundary_base.json")
    prot = {k: (v or {}).get("sha256") for k, v in (base.get("files") or {}).items()}
    changed = [rel for rel, h in prot.items() if h and sha256_file(WS / rel) != h]
    check("V1_protected_files_unchanged", not changed,
          {"checked": len([h for h in prot.values() if h]), "changed": changed[:10]})

    # ── V2 읽기 전용 입력 무변경(60·59·57차 산출)
    ro = jload(OUT / "ro_baseline.json")
    ro_changed = [rel for rel, h in (ro.get("readonly_inputs") or {}).items()
                  if h and sha256_file(WS / rel) != h]
    check("V2_readonly_inputs_unchanged", not ro_changed,
          {"checked": len(ro.get("readonly_inputs") or {}), "changed": ro_changed[:10]})

    cd = jload(OUT / "causal_dedup.json")
    lg = jload(OUT / "ledger_audit.json")
    cs = jload(OUT / "cost_audit.json")
    wv = jload(OUT / "watch_verify.json")
    fz = jload(OUT / "frozen_watch_p61.json")
    sa = jload(OUT / "source_audit.json")
    prep = jload(P60 / "prep_meta.json")
    p60sim = jload(P60 / "sim_result.json")
    ledger = jload(P60 / "trades_ledger.json")

    # ── V3 60차 재현
    rep = cd["reproduction"]
    ref_ok = all(rep[b]["match"] for b in ("W3", "OOS"))
    y_ok = float(cs["repro_p60_pipeline"]["y_max_abs_diff"] or 9) < 1e-6
    check("V3_reproduce_p60", ref_ok and y_ok,
          {"blocks": {b: rep[b] for b in ("W3", "OOS")},
           "entry_pipeline_y_max_abs_diff": cs["repro_p60_pipeline"]["y_max_abs_diff"]})

    # ── V4 원장 항등식
    ide = lg["identity"]
    led_oos = [x for x in ledger if x.get("block") == "OOS" and not x.get("always")]
    led_sum = round(sum(x["net_pct"] for x in led_oos), 4)
    ok4 = (ide["watch_candidates"] == ide["below_threshold"] + ide["attempts"]
           and ide["attempts"] == ide["filled"] + ide["unfilled_orders"]
           and ide["no_trade"] == ide["below_threshold"] + ide["unfilled_orders"]
           and len(led_oos) == ide["filled"]
           and abs(led_sum - float(p60sim["blocks"]["OOS"]["net_total_pct"])) < 0.01)
    check("V4_ledger_identity", ok4,
          {"identity": ide, "ledger_rows": len(led_oos), "ledger_sum": led_sum,
           "p60_sim_sum": p60sim["blocks"]["OOS"]["net_total_pct"]})

    # ── V5 인과성
    same_trades = cd["blocks"]["OOS"]["causal"]["trade_keys"] == cd["blocks"]["OOS"]["A_future"]["trade_keys"]
    zero_diff = abs((cd["blocks"]["OOS"]["causal"]["net_total_pct"] or 0)
                    - (cd["blocks"]["OOS"]["A_future"]["net_total_pct"] or 0)) < 1e-6
    ok5 = (sa["decision_path_violation_functions"] == ["simulate_one"]
           and not sa["watch_selection_future_refs"] and not sa["feature_leak"]
           and same_trades and zero_diff)
    check("V5_causality", ok5,
          {"violation_functions": sa["decision_path_violation_functions"],
           "selection_future_refs": len(sa["watch_selection_future_refs"]),
           "feature_leak": sa["feature_leak"],
           "causal_identical_trades": same_trades, "causal_net_diff_zero": zero_diff})

    # ── V6 비용
    note = (cs["p57_table"]["note"] or "") + " " + (cs["p57_table"]["formula"] or "")
    note_ok = ("중간가" in note) and ("스프레드" in note)
    ratio = float(cs["audit"]["slip_over_spread_ratio_median"])
    ratio_ok = 0.45 <= ratio <= 0.65
    per = cs["per_symbol"] if isinstance(cs["per_symbol"], dict) else {}
    spread_sum = 0.0
    for t in cs["same_trades"]["per_trade"]:
        spread_sum += float((per.get(t["mk"]) or {}).get("spread_bps") or 0.0) / 100.0
    delta_total = float(cs["same_trades"]["total_base_pct"]) - float(cs["same_trades"]["total_full_pct"])
    arith_ok = abs(delta_total - spread_sum) < 0.02
    check("V6_cost_double_count", note_ok and ratio_ok and arith_ok,
          {"p57_note_mentions_mid": note_ok, "slip_over_spread_median": ratio,
           "base_minus_full_pct": round(delta_total, 4), "spread_sum_pct": round(spread_sum, 4)})

    # ── V7 WATCH 동결·재생·재검산
    feats_ok = (fz.get("features") == prep.get("watch_feats")
                and set(fz.get("models", {})) == {"W1", "W2", "W3", "FINAL"})
    p_diff = abs(float(wv["reproduce"]["p_max_abs_diff"] or 9))
    prc = wv["precision_recall"]
    dec = wv["decomposition_30_vs_23"]
    ident_ok = all(bool(v) for k, v in dec["identity"].items() if isinstance(v, bool))
    ok7 = (feats_ok and p_diff < 1e-6
           and wv["reproduce"]["anchor_mismatch"] == 0 and wv["reproduce"]["selection_mismatch"] == 0
           and prc["hits_precision"] == 84 and prc["n_oos_candidates"] == 364
           and prc["hits_recall"] == 84 and prc["n_oos_episodes"] == 235
           and ident_ok and dec["identity"]["gap_rows"] == 25
           and wv["scan"]["max_candidates_per_tick"] <= 5 and wv["scan"]["within_budget"])
    check("V7_watch_frozen_verified", ok7,
          {"features_match": feats_ok, "p_max_abs_diff": p_diff,
           "anchor_mismatch": wv["reproduce"]["anchor_mismatch"],
           "selection_mismatch": wv["reproduce"]["selection_mismatch"],
           "precision": prc["precision"], "recall": prc["recall_unique"],
           "identities": dec["identity"], "decomp": dec["mfe_only_breakdown"],
           "scan_sec_per_tick": wv["scan"]["sec_per_tick"]})

    # ── V8 자산곡선 산술
    eqf = lg["equity"]["fill_basis_full_cost"]
    e_net = sum(float(t["net_fill_pct"]) for t in lg["repricing"]["trades"])
    pnl = sum(1_000_000 * float(t["net_fill_pct"]) / 100.0 for t in lg["repricing"]["trades"])
    ok8 = (abs(eqf["pnl_krw"] - pnl) < 5.0
           and abs(eqf["cum_return_pct_of_capital"] - pnl / 3_000_000 * 100.0) < 1e-3
           and eqf["mdd_pct_of_capital"] <= 0 and eqf["mtm_mdd_pct_of_capital"] <= 0
           and abs(lg["equity"]["p60_basis_full_cost"]["pnl_krw"]
                   - (-348070.0)) < 5.0)
    check("V8_equity_arithmetic", ok8,
          {"pnl_from_trades_krw": round(pnl, 2), "equity_pnl_krw": eqf["pnl_krw"],
           "cum_pct": eqf["cum_return_pct_of_capital"], "mdd_pct": eqf["mdd_pct_of_capital"],
           "mtm_mdd_pct": eqf["mtm_mdd_pct_of_capital"],
           "p60_basis_pnl_krw": lg["equity"]["p60_basis_full_cost"]["pnl_krw"],
           "sum_net_fill_pct": round(e_net, 4)})

    # ── V9 경계(주문·REST 부재 · 쓰기 경로)
    src = SCRIPT.read_text(encoding="utf-8")
    code_lines = [ln for ln in src.splitlines()
                  if ln.strip() and not ln.strip().startswith(("#", '"""', "·"))]
    code = "\n".join(code_lines)
    order_hits = re.findall(r"(place_order|create_order|post_order|api/v3/order|api/order|\.order\()",
                            code, flags=re.I)
    api_hits = re.findall(r"(upbit_api|X-BT-APIKEY|binance_api|bybit_api|okx_api)", code, flags=re.I)
    # 쓰기 호출의 대상만 검사(읽기 전용 경로 상수는 제외)
    write_hits: list[str] = []
    for ln in code_lines:
        if ln.strip().startswith("def ") or re.match(r"\s*p\.write_text\(", ln):
            continue   # 범용 저장 헬퍼 정의부는 제외(호출부만 검사)
        if not re.search(r"(jsave\(|write_text\(|np\.save\(|open_memmap\()", ln):
            continue
        write_hits.append(ln.strip())
    bad_write = [w for w in write_hits
                 if ("OUT" not in w and "REPORT" not in w and "SUMMARY" not in w)
                 or re.search(r"\bP(57|59|60)\b", w)]
    readonly_writes = re.findall(r"jsave\((P5[79]|P60)", code)
    check("V9_boundary_no_orders", (not order_hits) and (not api_hits) and (not bad_write)
          and (not readonly_writes),
          {"order_hits": order_hits, "api_hits": api_hits, "n_write_calls": len(write_hits),
           "write_targets_ok": not bad_write, "bad_write": bad_write[:5],
           "readonly_writes": readonly_writes})

    # ── V10 산출물
    files = {"report": RES / "reports" / "gpt_61st_track_a_20261122.md",
             "summary": RES / "evaluation_summaries" / "gpt_61st_track_a_20261122.json",
             "source_audit": OUT / "source_audit.json", "causal_dedup": OUT / "causal_dedup.json",
             "ledger_audit": OUT / "ledger_audit.json", "equity_curve": OUT / "equity_curve_300man.json",
             "cost_audit": OUT / "cost_audit.json", "watch_verify": OUT / "watch_verify.json",
             "frozen_watch": OUT / "frozen_watch_p61.json"}
    missing = [k for k, p in files.items() if not p.exists()]
    txt = files["report"].read_text(encoding="utf-8") if files["report"].exists() else ""
    needles = ["364 = 289 + 75", "13건 합계", "23.08%", "35.74%", "6.87%p", "frozen_watch_p61.json",
               "체결가 기준"]
    missing_txt = [n for n in needles if n not in txt]
    check("V10_artifacts", not missing and not missing_txt,
          {"missing_files": missing, "missing_text": missing_txt,
           "report_chars": len(txt)})

    ok = all(c["ok"] for c in CHECKS)
    out = {"script": "research/verify_p61_track_a.py", "target": "research/p61_track_a_audit.py",
           "finished_kst": __import__("datetime").datetime.now(
               __import__("datetime").timezone(__import__("datetime").timedelta(hours=9))
           ).isoformat(timespec="seconds"),
           "all_pass": ok, "n_checks": len(CHECKS),
           "n_pass": sum(1 for c in CHECKS if c["ok"]), "checks": CHECKS}
    TEST_JSON.parent.mkdir(parents=True, exist_ok=True)
    TEST_JSON.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"all_pass": ok, "n_pass": out["n_pass"], "n_checks": out["n_checks"],
                      "file": str(TEST_JSON)}, ensure_ascii=False))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
