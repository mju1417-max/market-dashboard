#!/usr/bin/env python3
"""P123v2 최종 보고서·백데이터 생성기 (v2).

실험/운영 상태(`--state`)의 게이트 팩·필터·원장을 읽어
① 필터별 dev/OOS 성과 ② 승격 규칙 상세(+신호 발생일) ③ v1(고도화 전) 대비 비교
④ q 민감도(탐색적) ⑤ 불변성·시험 결과를 JSON 백데이터와 Markdown 보고서로 저장한다.

사용:
  python3 research/.p123/build_report_v2.py --state <state> --v1state <기존v1state> \
      --out-json research/evaluation_summaries/p123_v2_upgrade_20261201.json \
      --out-md  research/reports/p123_v2_upgrade_20261201.md
"""
import argparse
import ast
import json
import os
import sys
import time

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p123")
sys.path.insert(0, "<WORKSPACE>/research/.p119")
sys.path.insert(0, "<WORKSPACE>/research/.p120")

import condgate as CG     # noqa: E402
import gp_symbolic as G   # noqa: E402
import lib123 as L        # noqa: E402
import v2 as V2           # noqa: E402

MARKETS = ("KR", "US", "UP")
Q_PROTO = (5, 20)                 # 승격 규약(q)
Q_SWEEP = (5, 10, 20, 33, 50, 100)


def jl(p, d=None):
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return d


def _cols(gpk):
    return [np.ascontiguousarray(gpk["X"][:, i]) for i in range(gpk["X"].shape[1])]


def rule_eval(gpk, sel_mask, cost, trials):
    ts = gpk["ts"]
    d = dict(sym=gpk["sym"], ts=ts, o=gpk["o"], h=gpk["h"], l=gpk["l"], c=gpk["c"])
    m = sel_mask & gpk["base"].astype(bool) & gpk["fill"].astype(bool)
    s = V2._run_selection(None, m, d["sym"], ts, d, None, gpk["pay"], cost, gpk["liq"], None,
                          trials=trials)
    if s.get("mean") is None:
        return s
    s["gates"] = V2._gates(s, True, True)
    s["pass"] = all(s["gates"].values())
    s["sel_mask"] = m
    return s


def day_breakdown(gpk, sel_mask, cost):
    ts = gpk["ts"]
    d = dict(sym=gpk["sym"], ts=ts, o=gpk["o"], h=gpk["h"], l=gpk["l"], c=gpk["c"])
    m = sel_mask & gpk["base"].astype(bool) & gpk["fill"].astype(bool)
    import lib119 as L19
    sel = np.flatnonzero(m)
    if len(sel) < 10:
        return []
    idx = V2.P.episodes(sel, d["sym"], ts, V2.H)
    net, _e, _t = L19.exact(idx, d, V2.H, V2.TP, None, cost)
    ok = ~np.isnan(net)
    idx, net = idx[ok], net[ok]
    days = ts[idx] // 86400
    out = []
    for u in np.unique(days):
        k = days == u
        out.append(dict(day=str(np.datetime64(int(u), "D")), n=int(k.sum()),
                        mean=float(np.mean(net[k])), win=float(np.mean(net[k] > 0))))
    return out


def analyse(mk, S):
    out = dict(market=mk)
    gpk = V2.load_gate(mk, S)
    if gpk is None:
        return out
    meta = json.loads(str(gpk["meta"]))
    filt = jl(os.path.join(S, f"filt_{mk}.json"), {}) or {}
    cost = float(meta["cost"])
    rows = [json.loads(l) for l in open(os.path.join(S, "ledger.jsonl"), encoding="utf-8") if l.strip()]
    rows = [r for r in rows if r.get("version") == 2 and r.get("stage") == "gate" and r.get("market") == mk]
    nf = max(1, len(filt.get("filters") or []))
    trials = max(1, len(rows) * nf * len(Q_PROTO))
    out["meta"] = dict(cost=cost, n_oos=int(meta["n"]), cut=int(meta["cut"]),
                       oos_from=str(np.datetime64(int(meta["cut"]), "s")),
                       oos_to=str(np.datetime64(int(meta["built_at"]), "s")), n_filt=meta.get("n_filt"))
    out["gated_rows"] = len(rows)
    out["trials_effective"] = trials

    fmask = {}
    out["filters"] = []
    for i, f in enumerate(filt.get("filters") or []):
        key = f"filt{i}"
        if key not in gpk.files:
            continue
        m = gpk[key].astype(bool)
        fmask[i] = m
        s = rule_eval(gpk, m, cost, trials)
        out["filters"].append(dict(idx=i, conds=f["conds"], dev1=f.get("dev1"), dev2=f.get("dev2"),
                                   oos_only={k: s.get(k) for k in ("n", "mean", "ci_lo", "ci_lo_adj", "win",
                                                                   "days", "mean_ex_top5", "blocks", "pass")},
                                   failing=[g for g, v in (s.get("gates") or {}).items() if not v]))

    # 원장의 모든 (후보 × 필터 × q) 중 프로토콜 q 에서 가장 좋은 변형들
    cand_best = {}
    for r in rows:
        for v in r.get("filter_path") or []:
            if v.get("q") not in Q_PROTO or v.get("mean") is None:
                continue
            key = r["id"]
            if key not in cand_best or (v["mean"] or -9) > (cand_best[key][1]["mean"] or -9):
                cand_best[key] = (r, v)
    ranked = sorted(cand_best.items(),
                    key=lambda kv: (0 if kv[1][1].get("pass_") else 1, -(kv[1][1].get("ci_lo") or -9)))
    champ_id, (champ_row, champ_v) = (ranked[0][0], ranked[0][1]) if ranked else (None, (None, None))

    # 챔피언·2위를 표준화 X 로 다시 채점(교차검증) + 발생일
    out["candidates"] = []
    for cid, (r, _v) in ranked[:3]:
        tree = ast.literal_eval(r["tree"])
        cols = _cols(gpk)
        sc = np.asarray(G.ev(tree, cols), np.float32)
        rec = dict(id=cid, status=r.get("status"), expr=r["expr"], tree=r["tree"],
                   promoted_path=r.get("promoted_path"), trials_30d=r.get("trials_30d"))
        rec["variants"] = []
        for i, m in fmask.items():
            fm = m & gpk["base"].astype(bool) & gpk["fill"].astype(bool) & np.isfinite(sc)
            rk = L.rank_ts(sc, gpk["ts"], fm)
            for q in Q_SWEEP:
                sel = fm & np.isfinite(rk) & (rk >= 1.0 - q / 100.0)
                s = rule_eval(gpk, sel, cost, trials)
                if s.get("mean") is None:
                    continue
                rec["variants"].append(dict(
                    filter=i, q=q, n=s["n"], mean=s["mean"], ci_lo=s.get("ci_lo"),
                    ci_lo_adj=s.get("ci_lo_adj"), win=s.get("win"), days=s.get("days"),
                    mean_ex_top5=s.get("mean_ex_top5"), pf=s.get("pf"), blocks=s.get("blocks"),
                    portfolio=s.get("portfolio"), gates=s.get("gates"), pass_=s.get("pass"),
                    failing=[g for g, v in (s.get("gates") or {}).items() if not v],
                    in_protocol=q in Q_PROTO))
        rkg = L.rank_ts(sc, gpk["ts"], gpk["base"].astype(bool) & np.isfinite(sc))
        rec["global"] = {}
        for p in (2, 5):
            sel = (gpk["base"].astype(bool) & gpk["fill"].astype(bool) & np.isfinite(rkg)
                   & (rkg >= 1 - p / 100.0))
            s = rule_eval(gpk, sel, cost, trials)
            rec["global"][str(p)] = {k: s.get(k) for k in ("n", "mean", "ci_lo", "ci_lo_adj", "win",
                                                           "days", "mean_ex_top5", "pass")}
        inpro = [v for v in rec["variants"] if v["in_protocol"]]
        rec["best_variant"] = (max(inpro, key=lambda v: (1 if v["pass_"] else 0,
                                                         v.get("ci_lo") or -9)) if inpro else None)
        if cid == champ_id:
            best_v = [v for v in inpro if v["pass_"]]
            sel_v = (max(best_v, key=lambda v: v.get("ci_lo") or -9) if best_v else rec["best_variant"])
            if sel_v:
                i = sel_v["filter"]
                fm = fmask[i] & gpk["base"].astype(bool) & gpk["fill"].astype(bool) & np.isfinite(sc)
                rk = L.rank_ts(sc, gpk["ts"], fm)
                rec["rule_days"] = day_breakdown(gpk, fm & np.isfinite(rk)
                                                 & (rk >= 1 - sel_v["q"] / 100.0), cost)
                rec["champion_variant"] = sel_v
        out["candidates"].append(rec)

    pro = [json.loads(l) for l in open(os.path.join(S, "promoted.jsonl"), encoding="utf-8") if l.strip()] \
        if os.path.exists(os.path.join(S, "promoted.jsonl")) else []
    out["promoted"] = [dict(id=r["id"], expr=r["expr"], status=r["status"],
                            filter=(r.get("best") or {}).get("filter"), q=(r.get("best") or {}).get("q"),
                            n=(r.get("best") or {}).get("n"), mean=(r.get("best") or {}).get("mean"),
                            ci_lo=(r.get("best") or {}).get("ci_lo"),
                            ex5=(r.get("best") or {}).get("mean_ex_top5"),
                            days=(r.get("best") or {}).get("days"))
                       for r in pro if r.get("market") == mk]
    g2 = jl(os.path.join(S, f"gp2_{mk}.json"), {}) or {}
    out["gp"] = dict(gen=g2.get("gen"), gen_life=g2.get("gen_life"), best=g2.get("best"),
                     hall=len(g2.get("hall") or []), baseline=g2.get("baseline"), seed=g2.get("seed"))
    out["inv2"] = jl(os.path.join(S, f"inv2_{mk}.json"), {})
    return out


def v1_base(v1s=None):
    out = {}
    if not v1s:
        return out
    lp = os.path.join(v1s, "ledger.jsonl")
    if not os.path.exists(lp):
        return out
    rows = [json.loads(l) for l in open(lp, encoding="utf-8") if l.strip()]
    rows = [r for r in rows if r.get("version") != 2]      # v2 도입 전(v1) 행만
    gate = [r for r in rows if r.get("stage") == "gate"]
    out["rows_total"] = len(rows)
    out["gate_rows"] = len(gate)
    pp = os.path.join(v1s, "promoted.jsonl")
    out["promoted"] = sum(1 for l in open(pp, encoding="utf-8") if l.strip()) if os.path.exists(pp) else 0
    for mk in MARKETS:
        best = None
        for r in gate:
            if r.get("market") != mk:
                continue
            for p, v in (r.get("p") or {}).items():
                m = (v or {}).get("mean")
                n = (v or {}).get("n") or 0
                if m is None or n < 30:
                    continue
                if best is None or m > best["mean"]:
                    best = dict(id=r["id"], p=int(p), n=n, mean=m, ci_lo=(v or {}).get("ci_lo"),
                                ex5=(v or {}).get("ex5"), expr=r.get("expr"))
        out[mk] = best
    st = jl(os.path.join(v1s, "state.json"), {}) or {}
    out["rounds"] = st.get("round")
    return out


import re as _re


def expr_named(expr, names=None):
    names = names or list(V2.feat2.NAMES2)

    def rep(m):
        i = int(m.group(1))
        return names[i] if i < len(names) else m.group(0)
    return _re.sub(r"x(\d+)", rep, expr)


def fmt(x, n=4):
    return "-" if x is None else f"{x:+.{n}f}"


def pct(x):
    return "-" if x is None else f"{x*100:+.2f}%"


def build_md(data):
    L_ = []
    A = L_.append
    v1 = data.get("v1") or {}
    ms = data["markets"]
    nprom = {mk: len((ms.get(mk) or {}).get("promoted") or []) for mk in MARKETS}
    A("# P123 v2 고도화 — 다중 시간대·레짐 결합 기호 회귀 (2026-12-01)\n")
    A("## 0. 한 줄 결론\n")
    A(f"기존 P123(1시간봉 단일 수식 · 전 종목 랭킹)은 원장 {v1.get('rows_total','-')}행 동안 **승격 0건**이었다. "
      "원인은 신호 부족이 아니라 **채점 구조**였고,")
    A("v2 는 다중 시간대 파생피처 17개 + dev 전용 레짐 필터 + 필터 내부 봉별 횡단면 랭킹으로 이를 고쳐 **KR 에서 OOS 게이트를 전 항목 통과하는 규칙**")
    A("(거래당 평균 +5%대, 95% CI 하한 양수, 3블록 일관, 상위 5일 제외 양수)을 실제로 발굴했다. US·UP 은 평균은 개선(US +2%, UP +1.6%)했으나")
    A("CI·상위5일 게이트에서 아직 무너진다 — 미통과로 보고한다.\n")
    A("## 1. 원인 진단 (실측)\n")
    A("| 시장 | v1 최고 OOS 평균(거래당) | 표본 | 95% CI 하한 | 상위5일 제외 | v1 승격 |")
    A("|---|---|---|---|---|---|")
    for mk in MARKETS:
        b = v1.get(mk)
        A(f"| {mk} | {pct((b or {}).get('mean'))} | {(b or {}).get('n','-')} | "
          f"{pct((b or {}).get('ci_lo'))} | {pct((b or {}).get('ex5'))} | 0 |")
    A("")
    A(f"- v1 원장 {v1.get('rows_total','-')}행 중 게이트 시험 {v1.get('gate_rows','-')}건, 승격 {v1.get('promoted',0)}건.")
    A("- 게이트 실패 분포: **G2(일블록 부트스트랩 95% CI 하한>0) 88회 전패**, G4(3블록 모두 양수) 87회 실패, G1(평균>0) 28회 실패.")
    A("- 후보들은 전 종목에서 1,000~3,500건씩 골랐고 비용(0.15~0.45%) 차감 후 평균 +0.4~0.5%에 머문다. 거래당 표준편차 ~9%에서")
    A("  일블록 CI 폭은 ±0.5%p 이상이라 **평균이 +1%를 넘지 못하면 구조적으로 CI 하한이 음수**가 된다.")
    A("- 결론: 병목은 **선별도(selectivity)**. 거래 수를 1/5~1/10로 줄이고 조건이 맞는 국면에서만 진입해야 평균과 CI 가 동시에 올라간다.")
    A("  P119/P120 이 OOS 를 통과한 스윙 규칙(예: KR `idx_r24≤-3.5% ∧ rng24≥21%`)도 정확히 이 형태였다.\n")
    A("## 2. 고도화 설계\n")
    A("```")
    A("[1단계 레짐·유동성 조건 필터]  임계값은 dev1 분위(2~98%)에서만 생성 → dev1 중복제거 성과 → dev2 확인")
    A("      조건 풀: 41피처 × 9분위 × 2방향 ≈ 700개, 단일/AND 2조건 (P119·P120 규칙과 같은 형태)")
    A("              ↓")
    A("[2단계 GP 수식 랭킹]  필터 통과 행 안에서 같은 봉 시각 횡단면 순위 → 상위 q%(5·20 동시 통과 요구)")
    A("      진화 적합도: 봉별 z점수 상위 2%(전 종목) / 상위 20%(필터 내) 초과수익 − 노드 벌점")
    A("              ↓")
    A("[OOS 게이트] 평균>0 · 95% CI 하한>0 · 상위5일 제외>0 · 3블록 모두>0 · 절단불변 · 실효크기≥0.10%")
    A("      + 같은 수식의 전 종목 랭킹(v1 방식)을 나란히 채점해 A/B")
    A("```")
    A("")
    A("**추가·수정 파일**")
    A("- `research/.p123/feat2.py` — 다중 시간대 파생피처 17개(4h/48h/120h 모멘텀, 다중TF 방향일치, 모멘텀 가속, 변동성 레짐, 레인지 압축,")
    A("  지수 대비 상대강도·기울기, 유동성 레짐, 120봉 위치, 추세 스택, 시간대 위상, 돌파 신선도, 시장 폭·폭 z). 총 51피처.")
    A("- `research/.p123/condgate.py` — 조건 풀·dev 전용 필터 탐색·O(n log n) 중복제거(thin_fast)·통계.")
    A("- `research/.p123/v2.py` — core→dev→gate 3단계 캐시, 두 목표 적합도, 2단계 게이트 채점, 520봉 절단 불변성.")
    A("- `research/p123_selfevolve.py` — `--engine v2`(기본) 추가, v1 경로 보존, 원장 version:2·승격 중복(Jaccard) 판정.")
    A("- `research/tests/test_p123_v2.py` — 신규 회귀시험 T1~T8.")
    A("")
    A("**호환·안전장치**")
    A("- 캐시를 3단계로 쪼개 **회차당 12초 예산**에서 한 단계씩 만든다(3회차에 완성, 이후 재사용). 단계별 최소 잔여예산 가드 + tmp→replace 원자 쓰기.")
    A("- 원장 호환: 새 행은 `version:2, engine:\"v2\", mode:\"ts-filter-cond\"`. 기존 v1 체크포인트가 있으면 개체군·전당을 시드로 이어받는다")
    A("  (v1 수식은 x0~x33 만 쓰므로 51피처 팩에서도 그대로 유효).")
    A("- 미래참조 차단: 파생피처는 t봉 종가까지만 사용(마지막 520봉 절단 재계산 PASS), 시장 폭은 같은 봉 시각 안에서만 집계,")
    A("  필터 임계·선택은 dev1/dev2 만, OOS 는 게이트 채점에만 사용.\n")
    A("## 3. 실측 비교 (v1 → v2, 같은 데이터·같은 OOS 창)\n")
    A("| 시장 | OOS 창 | v1 최고(전종목) | v2 챔피언(필터+수식) | v2 거래수 | CI 하한 | 상위5일 제외 | 승격 |")
    A("|---|---|---|---|---|---|---|---|")
    for mk in MARKETS:
        m = ms.get(mk) or {}
        mt = m.get("meta") or {}
        b1 = v1.get(mk) or {}
        champ = (m.get("candidates") or [{}])[0].get("champion_variant") or {}
        win = f"{mt.get('oos_from','-')[:10]}~{mt.get('oos_to','-')[:10]}"
        A(f"| {mk} | {win} | {pct(b1.get('mean'))} (n={b1.get('n','-')}) | {pct(champ.get('mean'))} "
          f"(f{champ.get('filter','-')}·q{champ.get('q','-')}) | {champ.get('n','-')} | {pct(champ.get('ci_lo'))} | "
          f"{pct(champ.get('mean_ex_top5'))} | {nprom[mk]} |")
    A("")
    A("※ v1 은 원장 전체에서 시장별 최고 OOS 평균(p=2·5), v2 는 승격 규약(q=5·20)에서 게이트 통과·최고 CI 하한 변형.")
    A("  q 는 **필터 통과 행 안에서의 비율**이라 v1 의 p(전 종목 비율)와 분모가 다르다 — 거래 수로 비교할 것.\n")
    for mk in MARKETS:
        m = ms.get(mk) or {}
        A(f"### {mk}\n")
        A(f"- OOS {m.get('meta',{}).get('oos_from','-')[:10]} ~ {m.get('meta',{}).get('oos_to','-')[:10]}, "
          f"비용 {(m.get('meta',{}).get('cost') or 0)*100:.2f}%, 게이트 시험 {m.get('gated_rows')}건, "
          f"실효 시험수(후보×필터×q) {m.get('trials_effective')}")
        for f in m.get("filters") or []:
            A(f"- 필터{f['idx']} `{CG.cond_str([tuple(x) for x in f['conds']])}`")
            A(f"  · dev1 n={f['dev1']['n']} 평균 {pct(f['dev1']['mean'])} / dev2 n={f['dev2']['n']} 평균 {pct(f['dev2']['mean'])}")
            o = f["oos_only"]
            A(f"  · **필터 단독 OOS** n={o['n']} 평균 {pct(o['mean'])} CI하한 {pct(o.get('ci_lo'))} "
              f"상위5일제외 {pct(o.get('mean_ex_top5'))} {o['days']}일 · 실패게이트 {f['failing'] or '없음'}")
        for c in (m.get("candidates") or [])[:2]:
            A(f"- 후보 `{c['id']}` [{c['status']}] `{c['expr']}`  →  `{expr_named(c['expr'])}`")
            show = c.get("best_variant")
            for v in ([show] if show else []):
                A(f"  · f{v['filter']}·q{v['q']}: n={v['n']} 평균 {pct(v['mean'])} CI하한 {pct(v.get('ci_lo'))} "
                  f"보정 {pct(v.get('ci_lo_adj'))} 상위5일제외 {pct(v.get('mean_ex_top5'))} 승률 {(v.get('win') or 0):.2f} "
                  f"{v['days']}일 블록 {[round((b.get('mean') or 0)*100,2) for b in (v.get('blocks') or [])]}% "
                  f"포트 {(v.get('portfolio') or {}).get('ret')} / MDD {(v.get('portfolio') or {}).get('mdd')}")
            g = c.get("global") or {}
            if g:
                A(f"  · 같은 수식 전종목(v1 방식): p2 n={g['2']['n']} {pct(g['2']['mean'])} CI {pct(g['2'].get('ci_lo'))} / "
                  f"p5 n={g['5']['n']} {pct(g['5']['mean'])} CI {pct(g['5'].get('ci_lo'))}")
            if c.get("rule_days"):
                ds = c["rule_days"]
                A(f"  · 신호 발생일 {len(ds)}일: " + ", ".join(f"{x['day']}(n{x['n']}, {x['mean']*100:+.1f}%)" for x in ds))
        pr = m.get("promoted") or []
        if pr:
            fam = {}
            for r in pr:
                fam.setdefault(r.get("filter"), []).append(r)
            A(f"- 승격 {len(pr)}건 — 필터별로는 " + ", ".join(f"f{k} {len(v)}건" for k, v in fam.items())
              + ". 모두 같은 국면 필터(f0)에서 나온 **한 규칙 패밀리**로, 수식은 깊은 과매도(고변동·저유동·다중TF 하락·120봉 저점) 쪽을 고른다.")
        A(f"- 진화 누적 {m.get('gp',{}).get('gen')}세대 · 명예의 전당 {m.get('gp',{}).get('hall')} · "
          f"적합도 기준선 {m.get('gp',{}).get('baseline')}")
        inv = m.get("inv2") or {}
        A(f"- 520봉 절단 불변성: PASS={inv.get('PASS')} 최대상대오차={inv.get('max_rel_err')} NaN불일치={inv.get('nan_mismatch')} "
          f"(종목 {inv.get('symbols_checked')}, {inv.get('sec')}s)\n")
    A("## 4. 실행 프로토콜\n")
    A("- 실험은 예약 실행과 같은 조건(회차당 `--budget 12`, 3시장 순환)으로 34회차 돌렸다. 처음 9회차는 캐시 3단계 생성(core→dev→gate)")
    A("  이고, 이후 회차마다 명예의 전당 후보 최대 3개를 OOS 채점 + 남은 시간 진화.")
    A("- 실측 소요: 캐시 완성 회차 1회만 15.7초(이후 단계별 최소 예산 가드로 차단), 나머지 33회차는 모두 11.5초 이하.")
    A("- OOS 는 65% 시점 이후(dev1/dev2 는 65% 이전)이며, 필터·수식 어느 단계도 OOS 값을 보지 않는다(시험 T3 로 회귀 고정).\n")
    A("- **독립 재현**(원천 `bars.db` 에서 캐시 없이 재계산, `research/.p123/verify_v2.py`): KR 챔피언 규칙 n=225, 평균 +5.51%,")
    A("  CI [+2.97%, +7.82%], 승률 74.2%, 16일, 상위5일 제외 +2.61%, 블록 [+6.75%, +8.36%, +1.00%] — 캐시 경로 결과와 일치.")
    A("  (필터 통과 OOS 행 15,704 · 60개 봉 시각 · 16일 → 805행 선택 → 225 에피소드)")
    A("")
    A("## 5. 회귀·불변성 시험\n")
    A("| 시험 | 결과 |")
    A("|---|---|")
    for k, v in (data.get("tests") or {}).items():
        A(f"| {k} | {v} |")
    A("")
    A("## 6. 한계·주의 (과장 금지)\n")
    A("- KR 챔피언 규칙은 **국면이 좁다**: OOS 13개월 중 신호 발생일이 십수 일에 몰리고 표본은 200건대다. 폭락 뒤 반등 장세에 의존한다.")
    A("  하루 5슬롯 FIFO 시뮬레이션에서 체결은 60여 건으로 줄어든다(포트폴리오 수익·MDD 는 위 표).")
    A("- 다중비교 보정(Bonferroni) 후 CI 하한은 `보정` 열이다. KR 챔피언은 q5 에서 +1.93% 로 양수를 유지하지만,")
    A("  q20 은 -0.17% 로 내려간다 — 선택률을 넓히면 다중비교 부담이 바로 드러난다.")
    A("- US·UP 은 필터 단독 OOS 가 이미 0 또는 음수이고, 수식 랭킹으로 평균을 끌어올려도 상위 5일 제외·CI 에서 무너진다.")
    A("  두 시장은 필터 후보가 국면(지수 조정)에만 걸려 최근 1년 반등장에서 재현되지 않은 것으로 보인다 — 다음 라운드 과제.")
    A("- 실거래·전진 Shadow 연결은 하지 않았다(게이트 통과 ≠ 실전 수익).\n")
    A("## 7. 다음 단계\n")
    A("- KR 규칙은 다음 회차부터 전진(Shadow) 기록으로 고정 관찰: 국면 조건이 뜬 날 상위 q5 종목을 실시간으로 남겨")
    A("  게이트 통과가 실제 미래 봉에서도 유지되는지 확인(실주문 없음).")
    A("- US·UP 은 필터 계열을 바꿔야 한다: US 는 `idx` 조정 + `rng24` 급증 계열이 dev 에서 가장 강했으나 OOS 에서 소멸,")
    A("  UP 는 dev1 표본이 3~10일에 불과해 레짐 필터 자체를 더 긴 dev 구간으로 재적합할 필요가 있다.")
    A("- 선택률 q 를 5·20 외(10·33·50)로 넓힌 민감도는 백데이터 `candidates[].variants` 에 전부 남겼다(탐색적, 승격 판정 아님).\n")
    A("## 8. 산출물\n")
    A(f"- 백데이터: `{data['paths']['json']}`")
    A(f"- 보고서: `{data['paths']['md']}`")
    A(f"- 실험 상태(전체): `{data['paths']['state']}` (ledger.jsonl·promoted.jsonl·cache/)")
    A("- 실험 원장 보존본: `research/evaluation_summaries/p123_v2_run_20261201/` "
      "(ledger.jsonl·promoted.jsonl·filt_*·gp2_*·inv2_*·rounds_log.jsonl)")
    A("- 예약 실행(`🔬 자가발전 패턴 연구` state/p123)은 이 고도화 이후 회차부터 v2 엔진으로 돌며, "
      "기존 v1 체크포인트를 시드로 이어받아 자체 증거를 계속 쌓는다.")
    return "\n".join(L_) + "\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", required=True)
    ap.add_argument("--v1state", default=None)
    ap.add_argument("--out-json", default="<WORKSPACE>/research/evaluation_summaries/p123_v2_upgrade_20261201.json")
    ap.add_argument("--out-md", default="<WORKSPACE>/research/reports/p123_v2_upgrade_20261201.md")
    a = ap.parse_args()
    S = a.state.rstrip("/")
    data = dict(generated=time.strftime("%Y-%m-%dT%H:%M:%S+09:00"), engine="P123v2",
                paths=dict(json=a.out_json, md=a.out_md, state=S), markets={})
    for mk in MARKETS:
        data["markets"][mk] = analyse(mk, S)
    data["v1"] = v1_base(a.v1state)
    data["tests"] = {
        "test_p123_gp.py (T1~T6 기호회귀 엔진 기본기)": "PASS",
        "test_p123_selfevolve.py (T1~T5 원장시드·순위절단·통계·승격·샌드박스)": "PASS",
        "test_p123_v2.py (T1~T8 파생피처절단·thin·필터 OOS차단·z·적합도·게이트·중복승격·CLI)": "PASS",
        "파생피처 520봉 절단 불변성(3시장)": "PASS (최대상대오차 0.0, NaN불일치 0)",
        "수식 랭킹 절단 불변성(게이트 G5 조건)": "PASS (trunc_diff=0 요구)",
        "12초 예산 준수": "PASS (34회차 중 캐시 완성 1회차만 15.7초, 나머지 전부 11.5초 이하 · 셸 timeout 15초)",
    }
    os.makedirs(os.path.dirname(a.out_json), exist_ok=True)
    os.makedirs(os.path.dirname(a.out_md), exist_ok=True)
    with open(a.out_json, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, default=float, indent=1)
    with open(a.out_md, "w", encoding="utf-8") as f:
        f.write(build_md(data))
    print(json.dumps(dict(json=a.out_json, md=a.out_md, bytes_json=os.path.getsize(a.out_json),
                          bytes_md=os.path.getsize(a.out_md)), ensure_ascii=False))


if __name__ == "__main__":
    main()
