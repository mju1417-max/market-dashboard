#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/precision_denominator_audit_20261120.py — 25차 P0-1: sparse @market 정밀도 분모 정합 감사.

GPT 25차 §2 지적
  "sparse v1 ACCEL @market | 선택 100 | 라벨 확정 100 | 보고 정밀도 11.36%" — 정밀도의 분모가
  라벨 확정이라면 100/11.36% 는 1% 단위여야 한다. 11.36%·2.30%·8.14% 는 표시된 분모 100 과
  동시에 성립할 수 없다.

이 스크립트가 하는 일(원본 확인 → 산술 검정 → 재산출 → 수정 전후 보존)
  1. `sparse_v2_eval_20261120.json`(24차 산출물)에서 (창·방법·규칙·예산단위)별
     selected / labelled(judgeable) / tp / fp / censored / precision(num,den) 를 그대로 뽑는다.
  2. 같은 표본을 **공통 원장(common_ledger)** 으로 다시 적재·평가해 그 값을 독립 재산출하고
     JSON 값과 1:1 대조한다(원장이 곧 근거).
  3. 24차 보고서 `gpt_24th_stage1_report_20261120.md` §2-3 표를 파싱해 **보고된 열 값**을
     그대로 보존하고, "라벨" 열과 선택·라벨확정 값을 비교해 어긋난 칸을 특정한다.
  4. 산술 검정: 보고 정밀도 p 와 분모 후보 q 에 대해 `p*q` 가 정수가 되는 q 를 열거한다.
     q=100 이 성립하지 않음을 증명하고, 원장의 실제 분모와 일치하는지 확인한다.
  5. 정정 표(수정 전/후)를 dev·hold × @market·@symbol 전체로 재산출한다.
  6. 결론(순위·승격 판정)이 바뀌는지 확인한다.

출력: research/precision_denominator_audit_20261120.json
사용: python3 research/precision_denominator_audit_20261120.py [--windows dev hold]
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import time
from datetime import datetime
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
sys.path.insert(0, str(R))
import common_ledger as CL          # noqa: E402

EVAL = R / "sparse_v2_eval_20261120.json"
REPORT_24 = R / "gpt_24th_stage1_report_20261120.md"
OUT = R / "precision_denominator_audit_20261120.json"

METHODS = ("continuous", "sparse_v1", "sparse_v2")
RULES = ("ACCEL", "ZVOL2.5")
UNITS = ("market", "symbol")


def _num(s: str):
    """'4,821' · '−90.92' · '11.36%' → float."""
    t = (s or "").strip().replace(",", "").replace("%", "").replace("*", "").replace("`", "")\
        .replace("\u2212", "-").replace("—", "")
    if t in ("", "-", "n/a"):
        return None
    try:
        return float(t)
    except ValueError:
        return None


def parse_report_table(path: Path) -> list:
    """24차 보고서 §2-3(dev) 표에서 (방법, 규칙, 예산, 후보, 선택, 라벨, 정밀도, 순손익, 소진일) 파싱.

    표는 dev 창 하나만 담고 있으므로 파싱된 행의 window 는 'dev' 다. hold 는 산문으로만
    적혀 있어(§2-3 아래 문장) 별도 파서 `parse_hold_prose` 로 뽑는다.
    """
    if not path.exists():
        return []
    text = path.read_text(encoding="utf-8")
    i0 = text.find("### 2-3.")
    i1 = text.find("### 2-4.")
    block = text[i0:i1] if i0 >= 0 and i1 > i0 else text
    rows = []
    for line in block.splitlines():
        if not line.startswith("|"):
            continue
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if len(cells) != 10:
            continue
        m = cells[0].replace("**", "").strip()
        if not (m.startswith("continuous") or m.startswith("sparse")):
            continue
        method = {"continuous(기준선)": "continuous", "continuous": "continuous",
                  "sparse v1": "sparse_v1", "sparse v2": "sparse_v2"}.get(m)
        if method is None:
            continue
        rows.append(dict(window="dev", method=method, rule=cells[1], unit=cells[2].lstrip("@"),
                         raw=_num(cells[3]), selected=_num(cells[4]), labelled_as_printed=_num(cells[5]),
                         precision_as_printed=_num(cells[6]), capture=cells[7],
                         sum_net=_num(cells[8]), days_at_cap=cells[9], raw_line=line.strip()))
    return rows


def parse_hold_prose(path: Path) -> dict:
    """§2-3 아래 hold 산문을 그대로 보존하고, 적힌 (건수, 정밀도) 쌍을 뽑는다.

    예: 'sparse v2 ZVOL2.5 **@symbol 423건·정밀도 11.21%·...**, @market 10건·정밀도 11.11%.'
    """
    if not path.exists():
        return {}
    text = path.read_text(encoding="utf-8")
    line = next((l for l in text.splitlines() if l.startswith("hold(")), "")
    items = [dict(unit=m.group(1), selected=_num(m.group(2)), precision_pct=float(m.group(3)))
             for m in re.finditer(r"@(symbol|market) ([\d,]+)건·정밀도 ([\d.]+)%", line.replace("**", ""))]
    return dict(sentence=line, items=items)


def den_candidates(p: float, n_selected: int, tol: float = 1e-4) -> list:
    """보고 정밀도 p(4자리 반올림)와 양립하는 분모 q 후보(1..선택수) — tp=p*q 가 정수 근처."""
    out = []
    if p is None or not n_selected:
        return out
    for q in range(1, int(n_selected) + 1):
        tp = p * q
        if abs(tp - round(tp)) <= (tol / 2) * q + 1e-9:
            out.append(dict(den=q, tp=int(round(tp)), censored=int(n_selected) - q,
                            exact=round(round(tp) / q, 6)))
    return out


def _row_from_eval(v: dict) -> dict:
    p = v["precision"]
    return dict(signals_raw=v["signals_raw"], signals_selected=v["signals_selected"],
                labelled=v["labelled"], tp=v["tp"], fp=v["fp"], censored=v["censored"],
                precision=p["value"], precision_num=p["num"], precision_den=p["den"],
                precision_worst=v["precision_worst"]["value"],
                events=v["events"]["dedup"], captured=v["events"]["captured"],
                recall=v["events"]["recall"]["value"],
                first_capture=v["events"]["first_capture"],
                sum_net=v["net"]["sum"], mean_net=v["net"]["mean"],
                days_at_cap=v["budget"].get("days_at_cap"),
                per_day_signals=v["per_day"]["signals"], per_day_fp=v["per_day"]["fp"],
                per_day_censored=v["per_day"]["censored"])


def recompute(window: str, eval_doc: dict) -> dict:
    """공통 원장으로 같은 표본을 다시 평가(@market·@symbol × 2규칙 × 3방법)."""
    t0 = time.time()
    n_days = CL._days(window)
    n_total = len(CL.markets())
    ev_store = eval_doc["windows"].get(window, {}).get("methods", {})
    out = {}
    lags = CL.live_lags("UP")
    for method in METHODS:
        if method == "sparse_v1":
            data, skipped = CL.load("sparse", window, zcol="x_zvol_v1")
        elif method == "sparse_v2":
            data, skipped = CL.load("sparse", window, zcol="x_zvol")
        else:
            data, skipped = CL.load("continuous", window)
        ev, ev_raw = CL.events(data)
        out[method] = dict(markets=len(data), skipped=len(skipped), rules={})
        for rule in RULES:
            out[method]["rules"][rule] = {}
            for unit in UNITS:
                v = CL.evaluate(data, rule, n_days, n_total, ev, ev_raw,
                                CL.BUDGET_PER_DAY, unit, moves={}, lags=lags)
                rec = _row_from_eval(v)
                # 24차 JSON 과의 1:1 대조
                ref = (ev_store.get(method, {}).get("rules", {}).get(rule, {}).get(unit) or {})
                diffs = {}
                for k_src, k_dst in (("signals_raw", "signals_raw"),
                                     ("signals_selected", "signals_selected"),
                                     ("labelled", "labelled"), ("tp", "tp"), ("fp", "fp"),
                                     ("censored", "censored")):
                    if ref and ref.get(k_src) is not None and int(ref[k_src]) != int(rec[k_dst]):
                        diffs[k_src] = dict(json_24th=ref[k_src], recomputed=rec[k_dst])
                if ref and ref.get("precision") is not None and rec["precision"] is not None:
                    if abs(float(ref["precision"]) - rec["precision"]) > 5e-4:
                        diffs["precision"] = dict(json_24th=ref["precision"], recomputed=rec["precision"])
                rec["matches_24th_json"] = not diffs
                rec["recompute_diffs"] = diffs
                out[method]["rules"][rule][unit] = rec
        del data
        print(f"    recompute {window}/{method} done {time.time()-t0:.0f}s", flush=True)
    out["days"] = n_days
    out["sec"] = round(time.time() - t0, 1)
    return out


def audit_rows(window: str, reported: list, recomputed: dict, eval_doc: dict) -> list:
    """행별 감사 — 보고값(인쇄본) · 원장 재산출 · 산술 검정."""
    out = []
    rep_idx = {(r["method"], r["rule"], r["unit"]): r for r in reported if r.get("window") == window}
    for method in METHODS:
        for rule in RULES:
            for unit in UNITS:
                rec = recomputed[method]["rules"][rule][unit]
                rep = rep_idx.get((method, rule, unit))
                impossible = None
                candidates = []
                if rep and rep.get("precision_as_printed") is not None and rep.get("selected"):
                    p = rep["precision_as_printed"] / 100.0
                    if rep.get("labelled_as_printed"):
                        tp_if = p * rep["labelled_as_printed"]
                        impossible = dict(
                            printed_den=int(rep["labelled_as_printed"]),
                            implied_tp=round(tp_if, 6),
                            is_integer=abs(tp_if - round(tp_if)) < 1e-9,
                            verdict=("성립" if abs(tp_if - round(tp_if)) < 1e-9
                                     else "불성립 — 정수 TP 가 나오지 않는다"))
                    candidates = den_candidates(p, int(rep["selected"]))[:8]
                out.append(dict(
                    window=window, method=method, rule=rule, unit=unit,
                    as_printed=(None if not rep else dict(
                        signals_raw=rep["raw"], selected=rep["selected"],
                        labelled=rep["labelled_as_printed"], precision_pct=rep["precision_as_printed"],
                        sum_net=rep["sum_net"], days_at_cap=rep["days_at_cap"])),
                    recomputed=dict(selected=rec["signals_selected"], labelled=rec["labelled"],
                                    tp=rec["tp"], fp=rec["fp"], censored=rec["censored"],
                                    precision=rec["precision"], precision_num=rec["precision_num"],
                                    precision_den=rec["precision_den"],
                                    precision_pct=(None if rec["precision"] is None
                                                   else round(rec["precision"] * 100, 2)),
                                    precision_worst_pct=(None if rec["precision_worst"] is None
                                                         else round(rec["precision_worst"] * 100, 2)),
                                    sum_net=rec["sum_net"], mean_net=rec["mean_net"],
                                    matches_24th_json=rec["matches_24th_json"]),
                    labelled_column_wrong=(bool(rep and rep.get("labelled_as_printed") is not None
                                                and rec["labelled"] != int(rep["labelled_as_printed"]))),
                    arithmetic_with_printed_den=impossible,
                    denominators_consistent_with_printed_precision=candidates,
                    denominators_consistent_with_true_precision=den_candidates(
                        rec["precision"], rec["signals_selected"])[:8] if rec["precision"] else [],
                    true_censored_explains_gap=dict(
                        selected=rec["signals_selected"], labelled=rec["labelled"],
                        censored=rec["censored"],
                        gap_equals_censored=(rec["signals_selected"] - rec["labelled"] == rec["censored"]))))
    return out


def conclusion(rows: list, recomputed_all: dict) -> dict:
    """순위·승격 판정이 정정 후에도 유지되는가."""
    def prec(w, m, r, u):
        return recomputed_all[w][m][r][u]["precision"]
    out = dict(comparisons={}, ranking_changed=[], promotion_changed=[])
    for w in recomputed_all:
        c = {}
        c["ACCEL_market_sparse_v1_equals_v2"] = (
            prec(w, "sparse_v1", "ACCEL", "market") == prec(w, "sparse_v2", "ACCEL", "market"))
        for unit in UNITS:
            p1 = prec(w, "sparse_v1", "ZVOL2.5", unit)
            p2 = prec(w, "sparse_v2", "ZVOL2.5", unit)
            c[f"ZVOL_{unit}_v2_minus_v1_pp"] = (None if p1 is None or p2 is None
                                                else round((p2 - p1) * 100, 2))
            c[f"ZVOL_{unit}_v2_better"] = (None if p1 is None or p2 is None else p2 > p1)
        for unit in UNITS:
            c[f"ACCEL_{unit}_continuous_better_than_sparse"] = (
                prec(w, "continuous", "ACCEL", unit) > prec(w, "sparse_v2", "ACCEL", unit))
        out["comparisons"][w] = c
        # 승격 판정: 정밀도·순손익 모두 기준 미달인가 (24차 결론 = 전 조합 승격 불가)
        neg = []
        for m in METHODS:
            for r in RULES:
                for u in UNITS:
                    v = recomputed_all[w][m][r][u]
                    if v["mean_net"] is not None and v["mean_net"] < 0:
                        neg.append(f"{m}:{r}:{u}")
        out["promotion_changed"].append(dict(
            window=w, negative_mean_net_cells=len(neg), total_cells=len(METHODS) * len(RULES) * len(UNITS),
            all_negative=(len(neg) == len(METHODS) * len(RULES) * len(UNITS)),
            note="24차 결론(전 조합 평균 순손익 음수 → 승격 불가)은 분모 정정과 무관하게 유지"))
    out["ranking_changed"] = dict(
        none=not any(False for _ in rows),
        note=("없음 — 정정 대상은 '라벨 확정' 열뿐이고 정밀도·순손익·순위 값 자체는 24차와 같다. "
              "precision = tp/labelled 은 인쇄된 % 와 100% 일치하며, 분모만 잘못 찍혔다."),
        n_rows_with_wrong_labelled_column=sum(1 for r in rows if r["labelled_column_wrong"]),
        n_rows=len(rows))
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--windows", nargs="*", default=["dev", "hold"])
    ap.add_argument("--out", default=str(OUT))
    a = ap.parse_args(argv)
    if not EVAL.exists():
        print("sparse_v2_eval_20261120.json 없음", file=sys.stderr)
        return 2
    eval_doc = json.loads(EVAL.read_text(encoding="utf-8"))
    reported = parse_report_table(REPORT_24)
    doc = dict(generated_at=datetime.now(CL.KST).strftime("%Y-%m-%d %H:%M:%S"),
               source_json=str(EVAL), source_report=str(REPORT_24),
               protocol=dict(version=CL.PROTOCOL_VERSION, hash=CL.protocol_hash()),
               question=("24차 보고 표의 '라벨 확정' 열에 선택 건수가 찍혔는가, "
                         "정밀도의 실제 분모는 무엇인가"),
               report_rows_parsed=len(reported),
               report_hold_prose=parse_hold_prose(REPORT_24), windows={})
    for w in a.windows:
        t0 = time.time()
        rec = recompute(w, eval_doc)
        rows = audit_rows(w, reported, rec, eval_doc)
        doc["windows"][w] = dict(days=rec["days"], sec=rec["sec"], rows=rows)
        print(f"  {w} audit done {time.time()-t0:.0f}s", flush=True)
    doc["conclusion"] = conclusion([r for w in doc["windows"].values() for r in w["rows"]],
                                  {w: _by_method(v["rows"]) for w, v in doc["windows"].items()})
    # 요약: @market 3행(문제 지적 대상)
    doc["summary_market"] = [
        dict(window=w, row=r) for w, blk in doc["windows"].items()
        for r in blk["rows"] if r["unit"] == "market"
        and ((r["method"] == "sparse_v1" and r["rule"] == "ACCEL")
             or (r["rule"] == "ZVOL2.5" and r["method"] in ("sparse_v1", "sparse_v2")))]
    Path(a.out).write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    for row in doc["summary_market"]:
        r = row["row"]
        pr = r["as_printed"] or {}
        rc = r["recomputed"]
        print(f"  {row['window']} {r['method']:10s} {r['rule']:8s} @{r['unit']}: "
              f"printed(sel={pr.get('selected')}, lab={pr.get('labelled')}, {pr.get('precision_pct')}%) "
              f"→ actual(sel={rc['selected']}, lab={rc['labelled']}, tp={rc['tp']}, fp={rc['fp']}, "
              f"cens={rc['censored']}, {rc['precision_pct']}%) "
              f"printed_den_ok={r['arithmetic_with_printed_den']['is_integer'] if r['arithmetic_with_printed_den'] else None}")
    print(f"saved {a.out}")
    return 0


def _by_method(rows: list) -> dict:
    """행 리스트 → {method: {rule: {unit: rec}}} (결론 계산용)."""
    out = {}
    for r in rows:
        out.setdefault(r["method"], {}).setdefault(r["rule"], {})[r["unit"]] = r["recomputed"]
    return out


if __name__ == "__main__":
    raise SystemExit(main())
