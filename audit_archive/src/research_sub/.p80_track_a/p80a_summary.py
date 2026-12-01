#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P80 트랙A — 보고서용 집계(구버전 백업 대조 · 1/2단계 분리 · 단계별 분모).

산출: research/evaluation_summaries/gpt_80th_track_a_20261123.json
      research/.p80_track_a/out/p80a_summary.json (동일 내용 사본)
"""
from __future__ import annotations

import glob
import json
import os
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import p78_strategy as ST   # noqa: E402

NEW = "<WORKSPACE>/research/.p78_work/out"
BASE = "<WORKSPACE>/research/.p80_track_a"
BK = sorted(glob.glob("<WORKSPACE>/research/.p78_work_v78_backup/*"))[-1]
OLD = os.path.join(BK, "out")
R = "TP2_SL1.5_120"


def jl(p):
    with open(p) as f:
        return json.load(f)


def strat_cmp(tag, old_tag=None, old_dir=None):
    old_tag = old_tag or tag
    od = old_dir or OLD
    o = jl(f"{od}/strategy_{old_tag}.json")
    n = jl(f"{NEW}/strategy_{tag}.json")
    rows = []
    for k in n["strategies"]:
        so = o["strategies"].get(k)
        if not so:
            continue
        po, pn = so["per_rule"][R], n["strategies"][k]["per_rule"][R]
        oo_o = so.get("oos") or {}
        oo_n = n["strategies"][k].get("oos") or {}
        rows.append(dict(strategy=k, n_candidates=pn["n_candidates"],
                         filled_before=po.get("n_filled"), filled_after=pn.get("n_filled"),
                         mean_net_before=po.get("mean_net"), mean_net_after=pn.get("mean_net"),
                         equity_before=po.get("equity_end"), equity_after=pn.get("equity_end_realized"),
                         mdd_before=po.get("mdd_pct"), rmdd_after=pn.get("realized_mdd_pct"),
                         mmdd_after=pn.get("mtm_mdd_pct"),
                         net_per_sent_pct_old=po.get("net_per_sent"),
                         net_per_sent_pct_new=pn.get("net_per_sent_pct"),
                         pnl_per_sent_capital_new=pn.get("pnl_per_sent_capital"),
                         oos_filled_before=oo_o.get("n_filled"), oos_filled_after=oo_n.get("n_filled"),
                         oos_mean_before=oo_o.get("mean_net"), oos_mean_after=oo_n.get("mean_net"),
                         oos_equity_before=oo_o.get("equity_end"),
                         oos_equity_after=oo_n.get("equity_end_realized"),
                         oos_mdd_before=oo_o.get("mdd_pct"), oos_rmdd_after=oo_n.get("realized_mdd_pct")))
    eq_diff = [r["equity_after"] - r["equity_before"] for r in rows
               if r["equity_after"] is not None and r["equity_before"] is not None]
    return dict(market=n["market"], n_strategies=len(rows),
                filled_identical=all(r["filled_before"] == r["filled_after"] for r in rows),
                mean_net_max_abs_diff=round(max(abs((r["mean_net_after"] or 0)
                                                    - (r["mean_net_before"] or 0)) for r in rows), 8),
                equity_diff_min=round(min(eq_diff), 4) if eq_diff else None,
                equity_diff_max=round(max(eq_diff), 4) if eq_diff else None,
                equity_diff_mean=round(float(np.mean(eq_diff)), 4) if eq_diff else None,
                field_spec_present="field_spec" in n,
                rows=rows)


def wf_cmp():
    o = jl(f"{OLD}/walkforward_UP90.json")
    n = jl(f"{NEW}/walkforward_UP90.json")
    rows = []
    for fo, fn in zip(o["folds"], n["folds"]):
        a = fo["oos"]["all_patterns"]["portfolio"]
        b = fn["oos"]["all_patterns"]["portfolio"]
        rows.append(dict(fold=fo["name"], n_oos=fo["n_oos"],
                         filled_before=a["n_filled"], filled_after=b["n_filled"],
                         mean_before=a["mean_net"], mean_after=b["mean_net"],
                         equity_before=a["equity_end"], equity_after=b["equity_end_realized"],
                         mdd_before=a["mdd_pct"], rmdd_after=b["realized_mdd_pct"],
                         open_after=b["n_open_unresolved"],
                         pnl_per_sent_old=a.get("net_per_sent"),
                         pnl_per_sent_note="구버전 net_per_sent는 %p/후보수(분모가 후보) — 신버전 pnl_per_sent_capital 과 단위·분모 모두 다름",
                         pnl_per_sent_capital_new=b.get("pnl_per_sent_capital"),
                         p2_60=fo["oos"]["all_patterns"]["p_hit2_60"]))
    return dict(market="UP90", folds=rows,
                filled_sum_before=sum(r["filled_before"] for r in rows),
                filled_sum_after=sum(r["filled_after"] for r in rows),
                fold_mean_arith_before=round(float(np.mean([r["mean_before"] for r in rows])), 4),
                fold_mean_arith_after=round(float(np.mean([r["mean_after"] for r in rows])), 4),
                fold_ret_arith_before=round(float(np.mean(
                    [f["oos"]["all_patterns"]["portfolio"]["portfolio_return_pct"]
                     for f in o["folds"]])), 4),
                fold_ret_arith_after=round(float(np.mean(
                    [f["oos"]["all_patterns"]["portfolio"]["portfolio_return_pct"]
                     for f in n["folds"]])), 4))


def krus_cmp():
    o = jl(f"{OLD}/walkforward_KRUS.json")
    n = jl(f"{NEW}/walkforward_KRUS.json")
    out = {}
    for m in n["markets"]:
        rows = []
        for fo, fn in zip(o["markets"][m]["folds"], n["markets"][m]["folds"]):
            a, b = fo.get("portfolio"), fn.get("portfolio")
            if not a or not b:
                rows.append(dict(fold=fo["name"], note=fo.get("note") or fn.get("note")))
                continue
            rows.append(dict(fold=fo["name"], oos=fo.get("oos"),
                             filled_before=a.get("n_filled"), filled_after=b.get("n_filled"),
                             mean_before=a.get("mean_net"), mean_after=b.get("mean_net"),
                             equity_before=a.get("equity_end"), equity_after=b.get("equity_end_realized"),
                             mdd_before=a.get("mdd_pct"), rmdd_after=b.get("realized_mdd_pct"),
                             open_after=b.get("n_open_unresolved")))
        out[m] = dict(days=n["markets"][m]["days"], n_signals=n["markets"][m]["n_signals"], folds=rows)
    return out


def stage_tables(stages):
    """1단계(회계만) → 2단계(청산·미확정) → 행삭제 비교표."""
    single = {}
    for m, v in stages["single"]["markets"].items():
        pools = {}
        for pn, p in v["pools"].items():
            s1, s2, dl, lg = (p["variants"]["STAGE1"], p["variants"]["STAGE2"],
                              p["variants"]["DELETE"], p["variants"]["LEGACY"])
            pools[pn] = dict(
                n_candidates=p["n_candidates"], n_unresolved_candidates=p["n_unresolved"],
                n_early_forced_candidates=p["n_early_forced"], n_ambig=p["n_ambig"],
                id_match_pct=p["id_check_stage1_vs_legacy"]["id_match_pct"],
                stages=dict(
                    후보=p["n_candidates"],
                    가상발송_s1=s1["n_virtual_sent"], 체결_s1=s1["n_filled"],
                    확정_s1=s1["n_settled"], 미확정_s1=s1["n_open_unresolved"],
                    가상발송_s2=s2["n_virtual_sent"], 체결_s2=s2["n_filled"],
                    확정_s2=s2["n_settled"], 미확정_s2=s2["n_open_unresolved"],
                    세션종료강제_s2=s2["n_early_forced_exit"],
                    게이트_s2=s2["gates"], 삭제된미확정=dl["n_dropped_unresolved"]),
                legacy=dict(n_filled=lg["n_filled"], equity=lg["equity_end"], mdd=lg["mdd_pct"],
                            net_per_sent_pct=lg.get("net_per_sent")),
                s1=dict(n_filled=s1["n_filled"], equity=s1["equity_end_realized"],
                        ret=s1["portfolio_return_pct"], rmdd=s1["realized_mdd_pct"],
                        net_per_sent_pct=s1["net_per_sent_pct"],
                        pnl_per_sent_capital=s1["pnl_per_sent_capital"]),
                s2=dict(n_filled=s2["n_filled"], settled=s2["n_settled"],
                        open=s2["n_open_unresolved"], equity=s2["equity_end_realized"],
                        equity_mtm=s2["equity_end_mtm"], ret=s2["portfolio_return_pct"],
                        ret_mtm=s2["portfolio_return_mtm_pct"],
                        rmdd=s2["realized_mdd_pct"], mmdd=s2["mtm_mdd_pct"],
                        net_per_sent_pct=s2["net_per_sent_pct"],
                        pnl_per_sent_capital=s2["pnl_per_sent_capital"]),
                delete=dict(n_filled=dl["n_filled"], equity=dl["equity_end_realized"],
                            ret=dl["portfolio_return_pct"], rmdd=dl["realized_mdd_pct"]),
                diff=dict(s2_minus_s1_filled=s2["n_filled"] - s1["n_filled"],
                          s2_minus_s1_equity=round(s2["equity_end_realized"] - s1["equity_end_realized"], 4),
                          s2_minus_s1_ret_pp=round(s2["portfolio_return_pct"] - s1["portfolio_return_pct"], 4),
                          delete_minus_s2_filled=dl["n_filled"] - s2["n_filled"],
                          delete_minus_s2_equity=round(dl["equity_end_realized"] - s2["equity_end_realized"], 4)))
        single[m] = dict(tag=v["tag"], cost_pct=v["cost_pct"], n_signals=v["n_signals"],
                         n_pattern=v["n_pattern"], pools=pools)
    folds = []
    for f in stages["up90"]["folds"]:
        s1, s2, dl = f["variants"]["STAGE1"], f["variants"]["STAGE2"], f["variants"]["DELETE"]
        lg = f["variants"]["LEGACY"]
        folds.append(dict(fold=f["name"], n_oos=f["n_oos"],
                          id_match_pct=f["id_check_stage1_vs_legacy"]["id_match_pct"],
                          n_unresolved=f["n_unresolved_candidates"],
                          legacy=dict(n_filled=lg["n_filled"], equity=lg["equity_end"], mdd=lg["mdd_pct"]),
                          s1=dict(n_filled=s1["n_filled"], equity=s1["equity_end_realized"],
                                  rmdd=s1["realized_mdd_pct"]),
                          s2=dict(n_filled=s2["n_filled"], settled=s2["n_settled"],
                                  open=s2["n_open_unresolved"], equity=s2["equity_end_realized"],
                                  equity_mtm=s2["equity_end_mtm"], rmdd=s2["realized_mdd_pct"],
                                  mmdd=s2["mtm_mdd_pct"]),
                          delete=dict(n_filled=dl["n_filled"], equity=dl["equity_end_realized"])))
    return dict(single=single, up90_folds=folds)


def unresolved_char():
    """만기 미도래(NOT_MATURED) 후보의 위치 분포 — 자료 말단인지, 거래 중단 종목인지."""
    import glob as g
    import polars as pl
    out = {}
    for tag in ("UP_full", "KR_full", "US_regular_v2"):
        fs = sorted(g.glob(f"{NEW}/signals_{tag}_part*.parquet"))
        df = pl.concat([pl.read_parquet(f, columns=["symbol", "entry_ts", "h120_status",
                                                    f"{R}_exit_ts"]) for f in fs])
        u = df.filter(pl.col("h120_status") == "NOT_MATURED")
        gmax = df["entry_ts"].max()
        out[tag] = dict(n_signals=df.height, n_not_matured=u.height,
                        share=round(u.height / df.height, 4),
                        n_symbols=int(u["symbol"].n_unique()) if u.height else 0,
                        within_6h_of_dataset_end=int(u.filter(
                            pl.col(f"{R}_exit_ts") > gmax - 6 * 3600).height) if u.height else 0,
                        within_24h=int(u.filter(
                            pl.col(f"{R}_exit_ts") > gmax - 86400).height) if u.height else 0,
                        earlier_than_24h=int(u.filter(
                            pl.col(f"{R}_exit_ts") <= gmax - 86400).height) if u.height else 0)
    return out


def abcd_cmp():
    """ABCD 실험 재산출 대조 — %p 효과는 회계 불변, 자본 효과만 변한다."""
    o = jl(f"{OLD}/abcd_UP.json")
    n = jl(f"{NEW}/abcd_UP.json")
    rows = []
    for s in n["sets"]:
        a_o = o["sets"][s]["res"]["A"]["oos"]
        a_n = n["sets"][s]["res"]["A"]["oos"]
        rows.append(dict(set=s, n_candidates=n["sets"][s]["n"],
                         filled_before=a_o.get("n_filled"), filled_after=a_n.get("n_filled"),
                         mean_before=a_o.get("mean_net"), mean_after=a_n.get("mean_net"),
                         equity_before=a_o.get("equity_end"), equity_after=a_n.get("equity_end_realized"),
                         mdd_before=a_o.get("mdd_pct"), rmdd_after=a_n.get("realized_mdd_pct"),
                         net_per_sent_old=a_o.get("net_per_sent"),
                         net_per_sent_pct_new=a_n.get("net_per_sent_pct"),
                         pnl_per_sent_capital_new=a_n.get("pnl_per_sent_capital"),
                         effects_before=o["sets"][s]["effects"],
                         effects_after=n["sets"][s]["effects"]))
    return dict(market="UP", rows=rows)


def main():
    stages = jl(f"{BASE}/out/p80a_stages.json")
    amb = jl(f"{BASE}/out/us_ambiguity_audit.json")
    out = dict(
        meta=dict(round="제80차 트랙A", generated=stages["generated_kst"],
                  backup=BK, engine="<WORKSPACE>/research/.p78_work/p78_strategy.py",
                  rule=R, slots=3, cooldown_sec=3600,
                  tests="<WORKSPACE>/research/test_results/verify_p80_track_a_20261123.json"),
        field_spec=ST.FIELD_SPEC,
        accounting_change=dict(
            old="notional = 청산시점잔고/3 (보유 중 다른 포지션 손익이 섞임), n_sent=후보수, 낙폭 1종",
            new="notional = min(진입시점 가용현금, (가용현금+보유취득원가)/3), 진입 시 수량 고정, 낙폭 2종(실현/MTM)",
            removed_fields=["net_per_sent", "mdd_pct", "sum_trade_nets", "pnl_per_sent(자본)",
                            "pnl_per_candidate(자본)", "pnl_per_filled(자본)"],
            added_fields=["net_per_candidate_pct", "net_per_sent_pct", "net_per_filled_pct",
                          "total_pnl_capital", "pnl_per_candidate_capital",
                          "pnl_per_sent_capital", "pnl_per_filled_capital",
                          "equity_end_realized", "equity_end_mtm",
                          "portfolio_return_mtm_pct", "realized_mdd_pct", "mtm_mdd_pct",
                          "n_virtual_sent", "n_settled", "n_open_unresolved",
                          "n_early_forced_exit", "gates"]),
        stage1_single={m: strat_cmp(m) for m in ("UP_full", "KR_full", "US_regular")},
        stage1_us_v2=strat_cmp("US_regular_v2", old_tag="US_regular", old_dir=NEW),
        stage1_wf_up90=wf_cmp(),
        wf_krus=krus_cmp(),
        stage_tables=stage_tables(stages),
        us_same_bar=amb,
        abcd_up=abcd_cmp(),
        unresolved_characterization=unresolved_char(),
        callers=dict(
            changed=["<WORKSPACE>/research/.p78_work/p78_strategy.py (portfolio 교체·FIELD_SPEC·"
                     "portfolio_legacy 신설·prep에 entry_px/_unresolved/_early_forced/_mtm_net 추가)",
                     "<WORKSPACE>/research/.p78_work/p78_wf.py (scan에 reason/hold/net_alt/data_end 기록·"
                     "mk()가 entry_px·미확정 플래그 전달·출력 필드명 변경)",
                     "<WORKSPACE>/research/.p78_work/p78_oracle.py (O5가 새 필드로 자체 산술 대조)"],
            unchanged=["p78_common.py(공통 엔진·청산규칙)", "p78_scan.py(스캔)",
                       "p78_abcd.py(호출부 — n_filled/mean_net/portfolio_return_pct만 읽어 호환)",
                       "p78_build.py(원장 — n_filled/mean_net만 읽어 호환)",
                       "p78_analysis.py / p78_shadow.py"],
            dashboard="export_dashboard_json.py·dashboard_lastgood.json 어디에도 p78 포트폴리오 "
                      "EQUITY/MDD 필드가 없다(대시보드는 시장별 state 통계만 읽음) → 대시보드 수정 불필요. "
                      "단일 출처는 out/strategy_*.json·walkforward_*.json 이며 각 파일에 field_spec이 실린다.",
            report04="scheduled-actions/🌅-매일-04시-종합-성과-리뷰-보고서/action.md 에는 필드명·분모 "
                     "규정이 없다(편집하지 않음). 아래 '제안 표기 규칙'을 보고서에 명시했고, action.md 반영은 "
                     "메인 판단으로 남긴다."),
        cost_audit=dict(
            rule="비용은 진입 시 1회만 차감 — net(=원수익-cost)에 이미 반영되고 회계·MDD는 다시 빼지 않는다",
            call_sites=[
                "p78_strategy.prep(): raw - cost (1회)",
                "p78_strategy.run(oos_cost_1p0): raw - 1.00 (1회, cost 재차감 없음)",
                "p78_wf.mk(): v - base_cost (1회) / cost1p0: (v-base_cost)+base_cost-1.00 (1회)",
                "p78_abcd.trades(): v - cost (1회)",
                "portfolio(): 거래별 net을 그대로 사용(cost를 다시 빼는 항 없음 — grep 증빙), "
                "MTM 경로 평가에서만 (r/px0-1)*100 - cost_pct 1회"],
            verification="test_results T8(평균손익률=원수익-비용, 자본손익 손계산 일치, 비용0 대조군 분리)"),
        tests=json.load(open("<WORKSPACE>/research/test_results/verify_p80_track_a_20261123.json")),
    )
    for p in ("<WORKSPACE>/research/evaluation_summaries/gpt_80th_track_a_20261123.json",
              f"{BASE}/out/p80a_summary.json"):
        os.makedirs(os.path.dirname(p), exist_ok=True)
        json.dump(out, open(p, "w"), ensure_ascii=False, indent=1)
    # 콘솔 요약
    for m, v in out["stage1_single"].items():
        print(f"[{m}] strategies={v['n_strategies']} filled동일={v['filled_identical']} "
              f"meanΔmax={v['mean_net_max_abs_diff']} equityΔ={v['equity_diff_min']}~"
              f"{v['equity_diff_max']} (평균 {v['equity_diff_mean']})")
    w = out["stage1_wf_up90"]
    print(f"[UP90] filled {w['filled_sum_before']}→{w['filled_sum_after']} "
          f"폴드산술평균 수익률 {w['fold_ret_arith_before']}→{w['fold_ret_arith_after']}")
    for m, v in out["wf_krus"].items():
        print(m, [(f.get("fold"), f.get("filled_before"), f.get("filled_after")) for f in v["folds"]])
    print("written: evaluation_summaries/gpt_80th_track_a_20261123.json")


if __name__ == "__main__":
    main()
