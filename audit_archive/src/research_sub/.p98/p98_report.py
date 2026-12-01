#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""98차 — 결과 통합: 백데이터 JSON + 보고서용 마크다운 표 생성."""
from __future__ import annotations

import json
import os

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
WS = "<WORKSPACE>"
MK = ["UP", "KR", "US"]


def J(p):
    with open(os.path.join(HERE, p)) as f:
        return json.load(f)


def main():
    meta = J("build_meta.json")
    auc = J("auc_results.json")
    sig = J("signal2_results.json")
    lim = J("limits_results.json")
    prof = J("profit_results.json")
    spec = json.load(open("<WORKSPACE>/research/.p97/p97_spec.json"))

    back = dict(
        task="P98 — 10분+ 조용한 선행(labd) 전용 라벨 기반 미시구조·조용한매집·동조화 특징 확장 및 OOS 수익성",
        created_at="2026-11-27",
        data_basis={m: dict(rows=meta[m]["rows"], days=meta[m]["n_days"], first_day=meta[m]["first_day"],
                            last_day=meta[m]["last_day"], symbols=meta[m]["symbols"],
                            fee_rt_pct=meta[m]["fee_rt_pct"], base_labd3=meta[m]["base_labd3"],
                            base_labd5=meta[m]["base_labd5"], uni_h60_E5=meta[m]["uni_h60_E5"],
                            source=meta[m]["source"]) for m in MK},
        splits=spec["splits"], cost_rt_pct=spec["cost_rt_pct"],
        panel_scripts="research/.p98/{p98_build,p98_io,p98_auc,p98_signal2,p98_limits,p98_profit,p98_report}.py",
        panel_files=[f"research/.p98/panel_{m}_part*.npz" for m in MK],
        single_auc={m: auc[m]["single"] for m in MK},
        single_auc_top={m: lim[m]["single_auc_top"] for m in MK},
        model_sets={m: auc[m]["model_sets"] for m in MK},
        model_chosen={m: dict(chosen=auc[m]["chosen"], kind=auc[m]["chosen_kind"], rank=auc[m]["set_rank_isval"],
                              finals=auc[m]["final_models"],
                              is_fit_days=auc[m]["is_fit_days"], is_val_days=auc[m]["is_val_days"]) for m in MK},
        model_auc_diff={m: lim[m]["model_auc_diff"] for m in MK},
        profitability={m: dict(universe=sig[m]["universe"], decile_oos=sig[m]["by_score"]["chosen"]["decile"].get("oos", {}),
                               budget_oos={k: dict(
                                   sel=v.get("oos", {}).get("sel", {}), placebo=v.get("oos", {}).get("placebo", {}))
                                   for k, v in sig[m]["by_score"]["chosen"]["budget"].items()},
                               budget_isval={k: dict(
                                   sel=v.get("is_val", {}).get("sel", {}), placebo=v.get("is_val", {}).get("placebo", {}))
                                   for k, v in sig[m]["by_score"]["chosen"]["budget"].items()},
                               new_only_b36={k: v.get("oos", {}).get("sel", {})
                                             for k, v in sig[m]["by_score"]["B_new36"]["budget"].items()},
                               new_only_decile_oos=sig[m]["by_score"]["B_new36"]["decile"].get("oos", {}),
                               pullback_filter=sig[m]["pullback_filter"])
                        for m in MK},
        redundancy={m: lim[m]["redundancy_vs_existing"] for m in MK},
        spearman_with_net={m: lim[m]["spearman_with_net_E5"] for m in MK},
        breakeven={m: lim[m]["breakeven"] for m in MK},
        sample_requirement={m: lim[m].get("sample_requirement", {}) for m in MK},
        profit_target_model={m: prof.get(m, {}).get("models", {}) for m in MK},
        constraints=dict(db_write=0, db_mode="ro", live_trading=False, auto_order=False,
                         frozen_strategy_change=0, scheduled_action_change=0, external_send=0),
    )
    out = os.path.join(WS, "research", "evaluation_summaries", "p98_quiet_lead_features_20261127.json")
    with open(out, "w") as f:
        json.dump(back, f, ensure_ascii=False, indent=1, default=str)
    print("wrote", out, round(os.path.getsize(out) / 1024, 1), "KiB")

    # ── 보고서용 표
    L = []
    L.append("### 표 A. 라벨 기저율·상한 (labd = t+1~9 조용 & t+10~40 +K%)\n")
    L.append("| 시장 | 행 | 일 | labd+3% | labd+5% | OOS labd5 사건 | OOS 사건 t+5 순손익 | OOS 우주 평균 |")
    L.append("|---|---:|---:|---:|---:|---:|---:|---:|")
    for m in MK:
        u = sig[m]["universe"]
        o = u.get("oos", {})
        L.append(f"| {m} | {meta[m]['rows']:,} | {meta[m]['n_days']} | {meta[m]['base_labd3']*100:.2f}% | "
                 f"{meta[m]['base_labd5']*100:.3f}% | {lim[m]['breakeven'].get('oos', {}).get('n_hit', 0):,} | "
                 f"{o.get('labd5_ceiling_E5')}% | {o.get('net_E5')}% |")

    L.append("\n### 표 B. 단독 AUC — 최고 신규 vs 최고 기존 (labd+5%)\n")
    L.append("| 시장 | 최고 신규 | AUC IS | AUC OOS | 최고 기존 | AUC IS | AUC OOS | 판별력 차이(신규−기존) IS | OOS |")
    L.append("|---|---|---:|---:|---|---:|---:|---|---|")
    for m in MK:
        t = lim[m]["single_auc_top"]
        L.append(f"| {m} | {t['best_new']} | {t['best_new_auc_is']} | {t['best_new_auc_oos']} | {t['best_existing']} | "
                 f"{t['best_existing_auc_is']} | {t['best_existing_auc_oos']} | {t['diff_ci_is']} | {t['diff_ci_oos']} |")

    L.append("\n### 표 C. 결합 모델 IS-val AUC (특징집합별) — 선택은 IS-val만\n")
    L.append("| 시장 | A 기존33 | B 신규36 | C 전체69 | D 미시24 | E 동조12 | 선택 | IS-val | MID AUC | OOS AUC |")
    L.append("|---|---:|---:|---:|---:|---:|---|---:|---:|---:|")
    for m in MK:
        s = auc[m]["model_sets"]
        f = auc[m]["final_models"].get(auc[m]["chosen"], {})
        L.append(f"| {m} | {s['A_existing33']['auc_val_hgb']:.4f} | {s['B_new36']['auc_val_hgb']:.4f} | "
                 f"{s['C_all69']['auc_val_hgb']:.4f} | {s['D_within24']['auc_val_hgb']:.4f} | "
                 f"{s['E_cross12']['auc_val_hgb']:.4f} | {auc[m]['chosen']} | {f.get('auc_is_val')} | "
                 f"{f.get('auc_mid')} | {f.get('auc_oos')} |")

    L.append("\n### 표 D. OOS 수익성 — 일 top-N 선택(t+5 진입·비용차감) vs 무작위 같은 예산\n")
    L.append("| 시장 | N | n | 순손익/건 | 95% CI | 상위3건 제외 | 양수일 | labd5 정밀도 | 무작위 N/day | 우주평균 |")
    L.append("|---|---:|---:|---:|---|---:|---|---:|---:|---:|")
    for m in MK:
        u = sig[m]["universe"].get("oos", {}).get("net_E5")
        for n in ("top5", "top20", "top60", "top200"):
            b = sig[m]["by_score"]["chosen"]["budget"][n]["oos"]
            s, p = b["sel"], b.get("placebo") or {}
            if s.get("n", 0) < 5:
                continue
            L.append(f"| {m} | {n} | {s['n']} | {s['net_E5']:+.2f} | {s['ci']} | {s.get('ex_top3')} | "
                     f"{s.get('pos_days')}/{s.get('days')} | {s.get('prec_labd5', 0)*100:.1f}% | "
                     f"{p.get('net_mean')} | {u} |")

    L.append("\n### 표 E. 점수 10분위(당일 내) OOS 순손익 — 점수가 수익 순서를 만드는가 (chosen)\n")
    L.append("| 시장 | " + " | ".join(f"d{i}(상위{11-i})" for i in range(1, 11)) + " |")
    L.append("|---|" + "---:|" * 10)
    for m in MK:
        d = sig[m]["by_score"]["chosen"]["decile"].get("oos", {})
        vals = []
        for i in range(1, 11):
            k = f"d{i}(top{11-i})"
            vals.append(f"{d[k]['net_E5']:+.2f}" if k in d else "—")
        L.append(f"| {m} | " + " | ".join(vals) + " |")

    L.append("\n### 표 F. 손익분기 정밀도 (사건=labd5)\n")
    L.append("| 시장 | 구간 | 사건 순손익 | 비사건 순손익 | 손익분기 정밀도 | 기저율 | 필요 lift |")
    L.append("|---|---|---:|---:|---:|---:|---:|")
    for m in MK:
        for per in ("is", "oos"):
            b = lim[m]["breakeven"].get(per)
            if not b:
                continue
            L.append(f"| {m} | {per.upper()} | {b['net_hit']:+.3f} | {b['net_miss']:+.3f} | "
                     f"{b['breakeven_precision']} | {b['base_rate']*100:.3f}% | {b['required_lift']} |")

    L.append("\n### 표 G. 수익 직접 학습(회귀) — 실현 60분 순손익 순위화\n")
    L.append("| 시장 | 특징 | IC IS-val | IC OOS | top5 OOS | top20 OOS | 상위3건 제외(top20) |")
    L.append("|---|---|---:|---:|---|---|---:|")
    for m in MK:
        for nm in ("A_existing33", "C_all69"):
            d = prof.get(m, {}).get("models", {}).get(nm)
            if not d:
                continue
            t5 = d.get("oos", {}).get("top5", {})
            t20 = d.get("oos", {}).get("top20", {})
            L.append(f"| {m} | {nm} | {d.get('ic_is_val')} | {d.get('ic_oos')} | "
                     f"{t5.get('net')} (n={t5.get('n')}) | {t20.get('net')} (n={t20.get('n')}) | {t20.get('ex3')} |")

    p = os.path.join(HERE, "report_tables.md")
    open(p, "w").write("\n".join(L))
    print("wrote", p)


if __name__ == "__main__":
    main()
