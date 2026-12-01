#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P102 assemble — 전체 백데이터 일괄 산출(불변성 → L1 기저율 → 분리도 → 규칙 → L/S → 복합 → 대조군).
읽기 전용. 산출: research/evaluation_summaries/p102_multiday_structural_discovery_20261128.json
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p102_core as PC
import p102_eval2 as E
import p102_final as PF
import p102_path as PP

OUT = "<WORKSPACE>/research/evaluation_summaries/p102_multiday_structural_discovery_20261128.json"
MKT = "UP90"


def dayblock(x, d, cost_drop=0.0):
    x = np.asarray(x, float) - cost_drop
    d = np.asarray(d)
    m = np.isfinite(x)
    x, d = x[m], d[m]
    if not len(x):
        return dict(n=0)
    ud = np.unique(d)
    dm = np.array([x[d == u].mean() for u in ud])
    lo, hi = E.boot_ci(dm, ud)
    s = np.sort(x)
    den = -s[s < 0].sum()
    return dict(trades=int(len(x)), days=int(len(ud)), mean=round(float(x.mean()), 3),
                ci=[round(lo, 3), round(hi, 3)], win=round(float((x > 0).mean()), 3),
                ex_top1=round(float(s[:-1].mean()), 3) if len(s) > 1 else None,
                ex_top3=round(float(s[:-3].mean()), 3) if len(s) > 4 else None,
                ex_top5=round(float(s[:-5].mean()), 3) if len(s) > 6 else None,
                pf=round(float(s[s > 0].sum() / den), 2) if den > 0 else None)


def main():
    res = dict(task="P102 · 90일 다일(1~21일) 장기 전조 역추출", date_kst="2026-11-28",
               market=MKT, read_only=True)
    g = PC.load(MKT); P = PC.daily_panel(g)
    D, NS, S = g["K"].shape

    # ── 1) 미래참조 불변성 시험
    F0, _, _ = PC.feats(g, PC.T_DEC[MKT], panels=P)
    tests = []
    for (cd, cs) in [(40, PC.T_DEC[MKT]), (70, 300), (25, 0), (88, PC.T_DEC[MKT]), (60, 1439)]:
        gm = PC.mutate_future(g, cd, cs)
        F1, _, _ = PC.feats(gm, PC.T_DEC[MKT], panels=PC.daily_panel(gm))
        nday = cd + 1 if cs >= PC.T_DEC[MKT] else cd
        bad = [k for k in F0 if not np.array_equal(F0[k][:nday], F1[k][:nday], equal_nan=True)]
        tests.append(dict(cut_day=int(cd), cut_slot=int(cs), compared_days=int(nday),
                          features=int(len(F0)), diff=bad, pass_=len(bad) == 0))
        del gm, F1
    res["invariance"] = dict(tests=tests, PASS=all(t["pass_"] for t in tests),
                             method="cut 시점 이후 모든 분봉을 난수(가격 0.2~5배, 거래대금 1e5~1e9, 체결 70%)로 교체한 사본에서 특징 재계산 → 과거 판단일 값 비트 비교")
    print("invariance PASS", res["invariance"]["PASS"], flush=True)

    # ── 2) 적재·특징·라벨
    g, P, F, L, valid, dayg, D, S, sp, bd, bh = PF.build(MKT)
    L["_HZ"] = list(PC.HORIZONS[MKT])
    TH = PF.thresholds(F, valid, dayg, sp, list(F))
    cost = PC.COST[MKT]
    FL = PP.flat(g)
    is_tr = dayg < sp - 10; is_va = (dayg >= sp - 10) & (dayg < sp); oos = dayg >= sp
    res["window"] = dict(first_day=int(g["days"][0]), last_day=int(g["days"][-1]), n_days=int(D),
                         n_syms=int(S), split_idx=int(sp), split_day=int(g["days"][sp]),
                         is_tr_days=int(D - (sp - 10) - 0) if False else [int(g["days"][22]), int(g["days"][sp - 11])],
                         is_va_days=[int(g["days"][sp - 10]), int(g["days"][sp - 1])],
                         oos_days=[int(g["days"][sp]), int(g["days"][-1])],
                         decision="매일 09:00 KST 슬롯(540) 직전까지의 정보 · 진입 09:05 이후 첫 체결봉 종가",
                         liquidity="21일 일평균 거래대금 ≥ 1억원(전체 표본의 82%)")

    # ── 3) L1 기저율 + 시장
    base = {}
    for H in PC.HORIZONS[MKT]:
        ret = L[f"ret{H}"]; mfe = L[f"mfe{H}"]
        m = valid & np.isfinite(ret)
        base[f"h{H}"] = dict(
            n=int(m.sum()), mkt_ew=round(float(np.nanmean(bd[f'h{H}'][m])), 3),
            mean_is_tr=round(float(np.nanmean(ret[m & is_tr])), 3),
            mean_is_va=round(float(np.nanmean(ret[m & is_va])), 3),
            mean_oos=round(float(np.nanmean(ret[m & oos])), 3),
            pos5_oos=round(float((ret[m & oos] >= 5).mean()), 3),
            pos10_oos=round(float((ret[m & oos] >= 10).mean()), 3),
            pos20_oos=round(float((ret[m & oos] >= 20).mean()), 3),
            neg10_oos=round(float((ret[m & oos] <= -10).mean()), 3),
            mfe10_oos=round(float((mfe[m & oos] >= 10).mean()), 3),
            mfe20_oos=round(float((mfe[m & oos] >= 20).mean()), 3),
            stats_oos=E.stats(ret[m & oos], dayg[m & oos]))
    res["base"] = base
    print("base", json.dumps({k: (v["mkt_ew"], v["mean_oos"], v["pos10_oos"]) for k, v in base.items()}), flush=True)

    # ── 4) 분리도(AUC) + 분위표
    sep = {}
    for H in PC.HORIZONS[MKT]:
        for thr in (5, 10, 20):
            lab = np.isfinite(L[f"ret{H}"]) & (L[f"ret{H}"] >= thr) & valid
            if lab.sum() < 30:
                continue
            den_is = valid[is_tr] & np.isfinite(L[f"ret{H}"][is_tr])
            den_oos = valid[oos] & np.isfinite(L[f"ret{H}"][oos])
            row = dict(n_pos_is=int(lab[is_tr].sum()), n_pos_oos=int(lab[oos].sum()),
                       n_den_is=int(den_is.sum()), n_den_oos=int(den_oos.sum()),
                       base_is=round(float(lab[is_tr].sum() / max(den_is.sum(), 1)), 4),
                       base_oos=round(float(lab[oos].sum() / max(den_oos.sum(), 1)), 4), auc={})
            for k in F:
                a1 = E.auc(F[k][is_tr], lab[is_tr]); a2 = E.auc(F[k][oos], lab[oos])
                if np.isfinite(a1):
                    row["auc"][k] = [round(a1, 3), round(a2, 3) if np.isfinite(a2) else None]
            sep[f"ret{H}>={thr}"] = row
    res["separation"] = sep
    quint = {}
    for k in ["r1d", "r3d", "r7d", "r14d", "r21d", "dist_hi21", "dist_lo21", "pos21", "vol7", "vol21",
              "atr21p", "tv7_21", "tv21_log", "rs7_btc", "up_days7", "hl_up5", "squeeze", "hi_age21"]:
        qs = np.nanpercentile(F[k][is_tr & valid], [20, 40, 60, 80])
        qq = {}
        for nm, sm in (("IS", is_tr), ("OOS", oos)):
            b = np.digitize(F[k], qs)
            tab = []
            for q in range(5):
                mm = valid & sm & (b == q) & np.isfinite(L["ret7"])
                if mm.sum() < 20:
                    tab.append(None); continue
                r7 = L["ret7"][mm]
                tab.append(dict(n=int(mm.sum()), mean=round(float(r7.mean()), 2),
                                up10=round(float((r7 >= 10).mean()), 3),
                                up20=round(float((r7 >= 20).mean()), 3),
                                dn10=round(float((r7 <= -10).mean()), 3)))
            qq[nm] = tab
        quint[k] = dict(thr=[round(float(x), 2) for x in qs], tab=qq)
    res["quintile_ret7"] = quint

    # ── 5) 규칙 그리드
    def rule_eval(m, H):
        ret = L[f"ret{H}"]; mfe = L[f"mfe{H}"]
        ok = m & valid & np.isfinite(ret)
        out = {}
        for nm, sm in (("is_tr", is_tr), ("is_va", is_va), ("oos", oos)):
            o = ok & sm
            x = ret[o]; d = dayg[o]
            st = dayblock(x, d)
            st["cost50"] = dayblock(x, d, cost_drop=0.5 - cost) if len(x) else dict(n=0)
            st["rel"] = round(float(np.nanmean(x - bd[f"h{H}"][o])), 3) if len(x) else None
            relv = (x - bd[f"h{H}"][o])
            if len(relv) >= 5:
                lo, hi = E.boot_ci(relv, d)
                st["rel_ci"] = [round(lo, 3), round(hi, 3)]
            else:
                st["rel_ci"] = None
            # 급등 포착률: 같은 H 내 MFE≥10% 비율 (규칙 내 / 같은 날 전체)
            if len(x):
                hit = (mfe[o] >= 10).mean()
                base_all = np.nanmean([(mfe[dd][valid[dd] & np.isfinite(mfe[dd])] >= 10).mean()
                                       for dd in np.unique(d)
                                       if (valid[dd] & np.isfinite(mfe[dd])).sum() > 5]) if len(np.unique(d)) else np.nan
                st["mfe10_rate"] = round(float(hit), 3)
                st["mfe10_lift"] = round(float(hit / base_all), 2) if base_all and np.isfinite(base_all) else None
                st["recall"] = round(float(np.mean([
                    (m[dd] & ok[dd])[(valid[dd] & np.isfinite(mfe[dd]) & (mfe[dd] >= 10))].sum() /
                    max((valid[dd] & np.isfinite(mfe[dd]) & (mfe[dd] >= 10)).sum(), 1)
                    for dd in range(D) if (valid[dd] & np.isfinite(mfe[dd]) & (mfe[dd] >= 10)).sum() >= 3])), 3)
            out[nm] = st
        return out

    def mask_of(conds, gate=None):
        m = np.ones((D, S), bool)
        for f, op, v in conds:
            thr = TH[(f, v)] if isinstance(v, int) and (f, v) in TH else float(v)
            x = F[f]
            m &= np.isfinite(x) & ((x <= thr) if op == "<=" else (x >= thr))
        if gate is not None:
            m &= gate
        return m & valid

    rules_out = []
    for name, conds, Hd, desc in PF.RULES_UP:
        e = dict(name=name, desc=desc, design_h=Hd,
                 thr={f: round(float(TH[(f, v)] if isinstance(v, int) and (f, v) in TH else v), 4) for f, _, v in conds},
                 splits={})
        m = mask_of(conds)
        for H in PC.HORIZONS[MKT]:
            e["splits"][f"h{H}"] = rule_eval(m, H)
        rules_out.append(e)
    # 시장 게이트
    bi = g["syms"].index("KRW-BTC")
    gates = {"btc7_pos": np.broadcast_to((F["r7d"][:, bi] > 0)[:, None], (D, S)).copy(),
             "btc21_pos": np.broadcast_to((F["r21d"][:, bi] > 0)[:, None], (D, S)).copy()}
    for gn, gm_ in gates.items():
        for name, conds, Hd, desc in PF.RULES_UP:
            if Hd not in (3, 7):
                continue
            m = mask_of(conds, gate=gm_)
            e = dict(name=f"{name}@{gn}", desc=f"{desc} + {gn}", design_h=Hd, splits={})
            for H in (Hd,):
                e["splits"][f"h{H}"] = rule_eval(m, H)
            rules_out.append(e)
    res["rules"] = rules_out
    res["gate_coverage"] = {gn: dict(is_tr=round(float(gm_[is_tr].mean()), 3),
                                     is_va=round(float(gm_[is_va].mean()), 3),
                                     oos=round(float(gm_[oos].mean()), 3)) for gn, gm_ in gates.items()}
    print("rules", len(rules_out), "gate", res["gate_coverage"], flush=True)

    # ── 6) L/S 스프레드
    ls = {}
    for k in ["r1d", "r3d", "r7d", "r14d", "r21d", "dist_hi7", "dist_hi21", "dist_lo21", "pos21",
              "vol7", "vol21", "atr21p", "tv7_21", "tv3_14", "tv21_log", "rs7_btc", "up_days7",
              "hl_up5", "squeeze", "accel7", "hi_age21", "vol_ratio"]:
        x = F[k]; ls[k] = {}
        for nm, sm in (("is_tr", is_tr), ("is_va", is_va), ("oos", oos)):
            s3, s10 = [], []
            for d in range(D):
                if not sm[d, 0]:
                    continue
                ok = np.isfinite(x[d]) & np.isfinite(L["ret7"][d]) & valid[d]
                if ok.sum() < 40:
                    continue
                v = x[d][ok]; r = L["ret7"][d][ok]; o = np.argsort(v)
                s3.append(r[o[-3:]].mean() - r[o[:3]].mean())
                mq = max(1, len(o) // 10)
                s10.append(r[o[-mq:]].mean() - r[o[:mq]].mean())
            for tag, arr in (("top3-bot3", s3), ("top10-bot10", s10)):
                arr = np.array(arr)
                if len(arr) < 5:
                    ls[k][f"{nm}_{tag}"] = dict(days=0); continue
                lo, hi = E.boot_ci(arr, np.arange(len(arr)))
                ls[k][f"{nm}_{tag}"] = dict(days=int(len(arr)), mean=round(float(arr.mean()), 3),
                                            ci=[round(lo, 3), round(hi, 3)],
                                            pos_days=round(float((arr > 0).mean()), 3))
    res["ls_spread"] = ls
    print("ls done", flush=True)

    # ── 7) 복합 점수 + top-K + TP/SL + 대조군
    z = {k: np.clip((F[k] - np.nanmedian(F[k][is_tr & valid])) / max(np.nanstd(F[k][is_tr & valid]), 1e-9), -3, 3)
         for k in F}
    SC = {"S1_VOL+EXT-HI": z["vol21"] + z["dist_lo21"] - z["dist_hi21"],
          "S2_VOL+EXT": z["vol21"] + z["dist_lo21"],
          "S3_DISC": -z["dist_hi21"],
          "S4_VOL": z["vol21"],
          "S5_REV21": -z["r21d"],
          "S6_ATR+EXT": z["atr21p"] + z["dist_lo21"],
          "S7_VOL+EXT+TV": z["vol21"] + z["dist_lo21"] - z["dist_hi21"] + 0.5 * z["tv21_log"]}
    comp = {}
    eidx, Pe = L["eidx"], L["Pe"]
    rng = np.random.default_rng(11)
    for nm, sc in SC.items():
        sc = np.where(valid, sc, np.nan)
        comp[nm] = {}
        for K in (3, 5):
            pk = {}
            for d in range(D):
                ok = np.isfinite(sc[d]) & np.isfinite(L["ret7"][d])
                if ok.sum() < 10:
                    continue
                pk[d] = [int(s) for s in np.flatnonzero(ok)[np.argsort(-sc[d][ok])][:K]]
            for spl, sm in (("is_tr", is_tr), ("is_va", is_va), ("oos", oos)):
                ds = [d for d in pk if sm[d, 0]]
                if not ds:
                    comp[nm][f"k{K}_{spl}"] = dict(n=0); continue
                x7 = np.array([np.mean([L["ret7"][d, s] for s in pk[d]]) for d in ds])
                o = dict(fixed7=dayblock(x7, np.array(ds)))
                for (tp, sl) in ((10, 5), (15, 7)):
                    tr = [(d, float(PP.sim(g, eidx, Pe, [(d, s)], PC.T_DEC[MKT], 7, tp, sl, cost, FL=FL)[0]))
                          for d in ds for s in pk[d]
                          if len(PP.sim(g, eidx, Pe, [(d, s)], PC.T_DEC[MKT], 7, tp, sl, cost, FL=FL))]
                    o[f"tp{tp}/sl{sl}"] = dayblock([x[1] for x in tr], [x[0] for x in tr]) if tr else dict(n=0)
                syms = {}
                for d in ds:
                    for s in pk[d]:
                        syms[g["syms"][s]] = syms.get(g["syms"][s], 0) + 1
                o["top_syms"] = sorted(syms.items(), key=lambda x: -x[1])[:5]
                o["syms_used"] = len(syms)
                comp[nm][f"k{K}_{spl}"] = o
        # 대조군(무작위 3종목, TP10/SL5)
        reps = []
        for rep in range(200):
            tr = []
            for d in range(sp, D - 7):
                ok = np.flatnonzero(valid[d] & np.isfinite(L["ret7"][d]))
                if len(ok) < 3:
                    continue
                for s in rng.choice(ok, 3, replace=False):
                    r = PP.sim(g, eidx, Pe, [(d, int(s))], PC.T_DEC[MKT], 7, 10, 5, cost, FL=FL)
                    if len(r):
                        tr.append((d, float(r[0])))
            if tr:
                reps.append(float(np.mean([x[1] for x in tr])))
        if reps:
            comp[nm]["placebo_random3_oos_tp10_5"] = dict(mean=round(float(np.mean(reps)), 3),
                                                          p95=round(float(np.percentile(reps, 95)), 3),
                                                          n_rep=len(reps))
    res["composite"] = comp
    print("composite done", flush=True)

    # ── 8) ORACLE / 무작위
    orc = {}
    for nm, sm in (("is_tr", is_tr), ("is_va", is_va), ("oos", oos)):
        tops, bots, rnd = [], [], []
        r2 = np.random.default_rng(1)
        for d in range(D):
            if not sm[d, 0]:
                continue
            ok = np.isfinite(L["ret7"][d]) & valid[d]
            if ok.sum() < 20:
                continue
            v = L["ret7"][d][ok]; o = np.argsort(v)
            tops.append(v[o[-3:]].mean()); bots.append(v[o[:3]].mean()); rnd.append(r2.choice(v, 3).mean())
        orc[nm] = dict(days=len(tops), oracle_top3=round(float(np.mean(tops)), 2),
                       bottom3=round(float(np.mean(bots)), 2), random3=round(float(np.mean(rnd)), 2))
    res["oracle"] = orc

    # ── 9) 표본 검증(독립 재계산 7건)
    rngv = np.random.default_rng(3); chk = []
    C, K = g["C"], g["K"]
    for _ in range(8):
        d = int(rngv.integers(30, D - 8)); s = int(rngv.integers(0, S))
        ent = None
        for k in range(10):
            if K[d, 540 + 5 + k, s]:
                ent = float(C[d, 540 + 5 + k, s]); break
        tail = K[d + 7, 540:, s]
        if ent is None or not tail.any():
            continue
        ex = float(C[d + 7, int(540 + np.argmax(tail)), s])
        r7 = ex / ent * 100 - 100 - cost
        chk.append(dict(sym=g["syms"][s], day=int(g["days"][d]), entry=ent, exit_=ex, ret=round(r7, 4),
                        label=round(float(L["ret7"][d, s]), 4),
                        match=bool(abs(ent - Pe[d, s]) < 1e-9 and abs(ex - L["Px"][d + 7, s]) < 1e-9
                                   and abs(r7 - L["ret7"][d, s]) < 1e-6)))
    res["spot_check"] = dict(n=len(chk), all_match=all(c["match"] for c in chk), rows=chk)

    # ── 10) 급등 프로파일 (사건 vs 같은 날 비사건 중앙값)
    prof = {}
    FE = ["r1d", "r3d", "r7d", "r14d", "r21d", "dist_hi21", "dist_lo21", "pos21", "vol21", "vol7",
          "atr21p", "tv7_21", "tv3_14", "rs7_btc", "up_days7", "hl_up5", "hi_age21", "squeeze", "r_today"]
    for thr in (10, 20):
        for H in (3, 7):
            key = f"ret{H}>={thr}"
            pos = np.isfinite(L[f"ret{H}"]) & (L[f"ret{H}"] >= thr) & valid
            row = {}
            for nm, sm in (("IS_tr", is_tr), ("IS_va", is_va), ("OOS", oos)):
                r = {}
                for f in FE:
                    x = F[f]
                    a, b = x[sm & pos], x[sm & valid & ~pos]
                    q = lambda v: [round(float(np.nanpercentile(v, p_)), 2) for p_ in (25, 50, 75)] \
                        if np.isfinite(v).sum() > 5 else None
                    r[f] = dict(pos=q(a), neg=q(b))
                r["_n_pos"] = int((sm & pos).sum()); r["_base"] = round(float((sm & pos).sum() / max((sm & valid).sum(), 1)), 3)
                row[nm] = r
            prof[key] = row
    res["event_profile"] = prof

    # ── 11) 판정 요약
    n_pos_ci = sum(1 for r in rules_out if r["splits"].get(f"h{r['design_h']}", {}).get("oos", {}).get("ci")
                   and r["splits"][f"h{r['design_h']}"]["oos"]["ci"][0] > 0)
    both = sum(1 for r in rules_out if (r["splits"].get(f"h{r['design_h']}", {}).get("is_va", {}).get("mean") or -1) > 0
               and (r["splits"].get(f"h{r['design_h']}", {}).get("oos", {}).get("mean") or -1) > 0)
    res["verdict"] = dict(
        status="기각", counts=dict(rules=len(rules_out), oos_ci_lower_positive=int(n_pos_ci),
                                   is_va_and_oos_positive=int(both), invariance_tests=len(tests),
                                   invariance_pass=int(sum(t["pass_"] for t in tests))),
        note="다일 롱온리 전조는 OOS에서 시장 베타를 이기지 못함. 안정 축은 변동성/범위이나 상승·하락 양꼬리를 함께 키워 매수 신호가 되지 못함.",
        robust_axes=["atr21p", "vol21", "vol7", "dist_lo21", "dist_hi21"],
        unstable_axes=["r1d", "r3d", "r7d", "r14d", "r21d", "rs7_btc", "rs21_btc", "hi_age21", "squeeze",
                       "up_days7", "accel7"],
        best_oos=dict(R06="+3.25 (n=42, CI -2.22~+7.33)", R12="+0.66 (n=82, CI -5.92~+4.07)",
                      R17="+0.39 (n=62, CI -5.51~+11.55)", R23="+3.96 (n=8, 판정불가)",
                      S6_tp10_sl5="+2.73 (n=87, CI +1.35~+4.11, 3종목 87% 집중 → 채택 불가)"),
        fails=["OOS 시장 베타(7일 -6.41%, 21일 -17.69%)", "L/S 스프레드 부호 반전",
               "변동성 축이 양꼬리(+10% 14.8% / -10% 41.7%)", "BTC 7일>0 게이트 OOS 커버리지 2.8%"],
        next=["6~12개월 3레짐 데이터", "레짐 판별기 선행 연구", "KR·US 6주 이상 축적", "회피 필터 검토"])

    # ── 12) 보조 시장 (기존 산출 재사용)
    for p in ("secondary_result.json",):
        fp = os.path.join(os.path.dirname(os.path.abspath(__file__)), p)
        if os.path.exists(fp):
            res["secondary"] = json.load(open(fp))

    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    json.dump(res, open(OUT, "w"), ensure_ascii=False, default=str)
    print("saved", OUT, round(os.path.getsize(OUT) / 1e3, 1), "KB", flush=True)


if __name__ == "__main__":
    main()
