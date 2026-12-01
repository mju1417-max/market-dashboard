#!/usr/bin/env python3
"""P123 6단계 — 원장 재구성 + 보고용 표/백데이터 조립."""
import json
import sys
from datetime import datetime

import numpy as np

BASE = "<WORKSPACE>/research/.p123/"
REP = "<WORKSPACE>/research/reports/"
EVAL = "<WORKSPACE>/research/evaluation_summaries/"
FILES = [("KR", ""), ("US", ""), ("UP", ""), ("UP", "_nt")]


def load(p):
    return json.load(open(p))


def spearman(a, b):
    a, b = np.asarray(a, float), np.asarray(b, float)
    if len(a) < 3:
        return None
    ra = np.argsort(np.argsort(a)).astype(float)
    rb = np.argsort(np.argsort(b)).astype(float)
    return float(np.corrcoef(ra, rb)[0, 1])


def row_of(r, mk, tag):
    return dict(market=mk, variant=tag, family=r["family"], mode=r.get("mode"), name=r["name"],
                p=r["chosen"]["p"], thr=r["chosen"].get("thr"),
                dev1=r["chosen"]["dev1"], dev2=r["chosen"]["dev2"],
                dev_score=float(r["chosen"]["dev_score"]),
                oos=dict(n=r["oos"].get("n"), mean=r["oos"].get("mean"), ci_lo=r["oos"].get("ci_lo"),
                         ci_hi=r["oos"].get("ci_hi"), win=r["oos"].get("win_rate"),
                         ex5=r["oos"].get("mean_ex_top5"), pf=r["oos"].get("pf"),
                         per_day=r["oos"].get("per_day"),
                         port=(r["oos"].get("portfolio") or {}).get("ret"),
                         mdd=(r["oos"].get("portfolio") or {}).get("mdd")),
                strict30=(r.get("oos_strict30") or {}).get("mean"),
                excess=(r.get("excess") or {}).get("mean"),
                nodes=r.get("nodes"), depth=r.get("depth"), vars=r.get("vars"), src=r.get("src"),
                blocks=[dict(block=b.get("block"), n=b.get("n"), mean=b.get("mean"), ci_lo=b.get("ci_lo"))
                        for b in (r["oos"].get("blocks") or [])],
                plateau=r.get("plateau"), status=r["status"], reasons=r["reasons"])


def main():
    evals = {}
    for mk, suf in FILES:
        evals[(mk, suf)] = load(BASE + f"eval_{mk}{suf}.json")
    wfs = {mk: load(BASE + f"wf_{mk}.json") for mk in ("KR", "US", "UP")}
    invs = {mk: load(BASE + f"inv_{mk}.json") for mk in ("KR", "US", "UP")}
    evo = {}
    for mk in ("KR", "US", "UP"):
        import glob
        for f in glob.glob(BASE + f"evolve_{mk}*.json"):
            evo[os.path.basename(f)] = load(f)

    out = dict(phase="P123", title="순수 NumPy 기호 회귀(GP) 스윙 공식 초기 발굴 및 검증",
               generated_at=datetime.now().astimezone().isoformat(timespec="seconds"),
               design="H72h·TP+10% (1시간봉, 다음 봉 시가 진입, 손절 없음, 비용 차감)",
               cost={"KR": 0.0025, "US": 0.0015, "UP": 0.0045},
               pre_registration=dict(
                   evolution="개발 전반(dev1) 표본에서만 진화",
                   p_selection="dev1·dev2 평균 순손익의 최솟값 최대화(개발구간만)",
                   oos="1회만 평가, 평가 후 변경 금지",
                   modes=["ts: 같은 봉 시각 횡단면 상위 p%", "abs: 개발구간 분포 상위 p% 절대 임계"],
                   multiplicity="시장당 GP 20개 팔(수식 10 × 방식 2) + 결합 3 + 대조 4 + 단일 24"),
               markets={}, walk_forward={}, invariance={}, evolution={}, verdict={})

    # ---------------- 시장별 결과
    ledger, cnt = [], {}
    for (mk, suf), e in evals.items():
        tag = "all" if not suf else suf.lstrip("_")
        cands = [row_of(r, mk, tag) for r in e["cands"]]
        blends = [row_of(r, mk, tag) for r in e["blends"]]
        singles = [row_of(r, mk, tag) for r in e["singles"]]
        controls = {}
        for k, v in e["controls"].items():
            controls[k] = (row_of(v, mk, tag) if isinstance(v, dict) and "oos" in v else v)
        npass = sum(1 for r in cands if r["status"] == "oos_pass")
        nborder = sum(1 for r in cands if r["status"] == "borderline")
        fit_rows = [r for r in e["cands"]]
        fitmax_raw = max(fit_rows, key=lambda r: r["fit_train"])
        fitmax = [c for c in cands if c["name"] == fitmax_raw["name"] and c["mode"] == fitmax_raw["mode"]][0]
        devmax = max(cands, key=lambda r: r["dev_score"])
        out["markets"][f"{mk}{suf}"] = dict(
            dataset=dict(split=e.get("split"), cost=e["cost"], base_rate=e["base_rate"], rank_modes=e.get("modes")),
            counts=dict(arms=len(cands), oos_pass=npass, borderline=nborder,
                        pass_expected_by_chance=round(0.05 * len(cands), 2)),
            selection_power=dict(spearman_devScore_vs_oos=spearman([r["dev_score"] for r in cands],
                                                                   [r["oos"]["mean"] or 0 for r in cands])),
            primary_by_fit=fitmax, primary_by_dev=devmax,
            cands=cands, blends=blends, controls=controls, singles=singles[:12],
            baselines=e.get("baselines"), seconds=e.get("seconds"))
        for r in cands + blends:
            cnt[mk] = cnt.get(mk, 0) + 1
            ledger.append(dict(
                id=f"SYM-{mk}-{cnt[mk]:03d}", market=mk, variant=tag, family=r["family"],
                mode=r["mode"], expr=r["name"], nodes=r["nodes"], depth=r["depth"], vars=r["vars"],
                design=out["design"], cost=e["cost"], p=r["p"], threshold=r.get("thr"),
                train=dict(n=r["dev1"].get("n"), mean=r["dev1"].get("mean"), ci_lo=r["dev1"].get("ci_lo"),
                           win=r["dev1"].get("win")),
                valid=dict(n=r["dev2"].get("n"), mean=r["dev2"].get("mean"), ci_lo=r["dev2"].get("ci_lo"),
                           win=r["dev2"].get("win")),
                oos=r["oos"], oos_blocks=r["blocks"], oos_portfolio=dict(ret=r["oos"]["port"], mdd=r["oos"]["mdd"]),
                oos_strict30=r["strict30"], excess=r["excess"], status=r["status"], reasons=r["reasons"],
                parent_id=None,
                lineage=dict(method=("pure-numpy GP" if r["family"] == "gp" else r["family"]),
                             evolve_file=r.get("src"),
                             parents=(r.get("members") if r["family"] in ("gp_blend", "gp_ens") else None),
                             generation=("hall(top fit)" if r["family"] == "gp" else None))))

    # ---------------- 워크포워드
    for mk, w in wfs.items():
        out["walk_forward"][mk] = dict(
            design=w["design"], cost=w["cost"], folds=w["folds"],
            folds_positive=w["folds_positive"], folds_total=w["folds_total"],
            mean_test=w["mean_test"], sec_per_gen=w["sec_per_gen_median"])

    # ---------------- 불변성
    out["invariance"] = {mk: dict(PASS=v["PASS"], tail_bars=v["tail_bars"],
                                  symbols=len(v["per_symbol"]),
                                  npz_vs_recompute_max_abs=v["npz_vs_recompute_max_abs"],
                                  max_formula_abs_diff=v["max_formula_abs_diff"]) for mk, v in invs.items()}

    # ---------------- 진화 실측
    for name, d in evo.items():
        out["evolution"][name] = dict(market=d["market"], design=d["design"],
                                      dev1_rows=d["dev1_rows"], sample_rows=d["sample_rows"],
                                      gens=d["evolve"]["gens"], pop=d["evolve"]["pop_size"],
                                      seconds=d["evolve"]["seconds"],
                                      gen_sec=[h["sec"] for h in d["evolve"]["history"]][:10],
                                      best_curve=[round(h["best"], 5) for h in d["evolve"]["history"]],
                                      best_single_feature=d["singles"][0] if d["singles"] else None,
                                      top=[dict(expr=c["expr_raw"], fit=c["fit"], nodes=c["nodes"],
                                                top_net=c["top_mean_net"]) for c in d["candidates"][:5]])

    # ---------------- 지속 자가발전 체크포인트 실측
    try:
        st = load(BASE + "state/gp_KR.json")
        out["checkpoint"] = dict(runner="research/.p123/gp_checkpoint.py", market="KR",
                                 state_file=BASE + "state/gp_KR.json",
                                 runs=st.get("runs"), gen=st.get("gen"),
                                 budget_used_sec=st.get("budget_used"),
                                 best=[dict(expr=h["expr"], fit=h["fit"], gen=h["gen"]) for h in st.get("hall", [])[:3]])
    except Exception as ex:  # noqa: BLE001
        out["checkpoint"] = f"unavailable: {ex}"

    # ---------------- 판정
    kr = out["markets"]["KR"]["counts"]
    us = out["markets"]["US"]["counts"]
    up = out["markets"]["UP"]["counts"]
    out["verdict"] = dict(
        gp_pass_markets=[],
        summary="3시장 모두 사전등록 1순위(GP 적합도 최고 수식)는 OOS 게이트를 통과하지 못했다. "
                "KR에서 20개 팔 중 1개(+0.86%, CI 하한 +0.08%)가 명목상 통과했으나 우연 기대치가 1.0개로 유의하지 않다. "
                "US는 전 팔 실패(최고 +0.68%, CI 0 포함), UP는 전 팔 음수(평균 -0.5% 내외, 일부 CI 전체가 0 아래)다.",
        pass_counts=dict(KR=kr, US=us, UP=up),
        gp_vs_baseline="기호 회귀 공식은 기존 P120 MLP/HGB·P119 규칙과 같은 수준이거나 열위다. "
                       "KR은 P120 mlp_alpha p1(일별 횡단면, +0.79%·CI 하한 +0.08%)와 비슷한 최고치(+0.40~0.86%)를 냈지만 "
                       "선택 규칙에 따라 실패/명목통과로 갈렸다. US는 P120 최고 +0.56%·P121 +0.23%와 큰 차이가 없고, "
                       "UP는 P120 +0.15%보다 나쁘다.",
        recommendation="프로덕션·Shadow 편입 보류. 실거래 연결 없음. 엔진은 무과금 야간 탐색용으로 유지하고, "
                       "다음 라운드는 특징 확장(마이크로구조·수급)과 다목표 적합도(구간 부호 안정성)로 승부를 봐야 한다.")

    # ---------------- 원장 저장
    with open(BASE + "formula_ledger.jsonl", "w") as fh:
        for r in ledger:
            fh.write(json.dumps(r, ensure_ascii=False, default=float) + "\n")
    out["ledger"] = dict(path=BASE + "formula_ledger.jsonl", rows=len(ledger),
                         by_status={s: sum(1 for r in ledger if r["status"] == s)
                                    for s in ("oos_pass", "borderline", "fail")},
                         by_market={mk: sum(1 for r in ledger if r["market"] == mk)
                                    for mk in ("KR", "US", "UP")})

    json.dump(out, open(EVAL + "p123_symbolic_gp_discovery_20261201.json", "w"),
              ensure_ascii=False, indent=1, default=float)
    print("wrote", EVAL + "p123_symbolic_gp_discovery_20261201.json")
    print("ledger rows", len(ledger), out["ledger"]["by_status"])

    # ---------------- 마크다운 표
    L = []
    for key, m in out["markets"].items():
        L.append(f"\n### {key} — GP 팔 {m['counts']['arms']}개 (통과 {m['counts']['oos_pass']}, "
                 f"경계 {m['counts']['borderline']}, 우연 기대 {m['counts']['pass_expected_by_chance']})")
        L.append("| 방식 | p | 식 | dev1 | dev2 | OOS n | OOS 평균 | 95% CI | 상위5일제외 | 승률 | 5슬롯 | MDD | 판정 |")
        L.append("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
        for r in m["cands"]:
            o = r["oos"]
            L.append(f"| {r['mode']} | {r['p']} | `{r['name'][:58]}` | {r['dev1'].get('mean') or 0:+.2%} | "
                     f"{r['dev2'].get('mean') or 0:+.2%} | {o['n']} | {(o['mean'] or 0):+.2%} | "
                     f"[{(o['ci_lo'] or 0):+.2%},{(o['ci_hi'] or 0):+.2%}] | {(o['ex5'] or 0):+.2%} | "
                     f"{(o['win'] or 0):.1%} | {(o['port'] or 0):+.0%} | {(o['mdd'] or 0):.0%} | {r['status']} |")
    for mk in ("KR", "US", "UP"):
        w = out["walk_forward"][mk]
        L.append(f"\n### WF {mk} — 재진화 fold {w['folds_positive']}/{w['folds_total']}")
        L.append("| fold | 학습 끝 | 시험 구간 | 고른 식 | p | train 후반 | 시험 n | 시험 평균 | CI 하한 |")
        L.append("|---|---|---|---|---|---|---|---|---|")
        for f in w["folds"]:
            if "test" not in f:
                continue
            L.append(f"| {f['fold']} | {f['train_to']} | {f['test_from']}~{f['test_to']} | `{f['expr'][:52]}` | "
                     f"{f['p']} | {f['dev'][str(f['p'])]['train_late']['mean'] or 0:+.2%} | {f['test']['n']} | "
                     f"{(f['test']['mean'] or 0):+.2%} | {(f['test']['ci_lo'] or 0):+.2%} |")
    open(BASE + "report_tables.md", "w").write("\n".join(L))
    print("wrote tables")


import os  # noqa: E402
if __name__ == "__main__":
    main()
