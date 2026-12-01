#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P102 final — 다일 전조 역추출 전체 파이프라인 (UP90 주, UP·KR·US 부).

산출: research/evaluation_summaries/p102_multiday_structural_discovery_20261128.json
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p102_core as PC
import p102_eval2 as E

OUT = "<WORKSPACE>/research/evaluation_summaries/p102_multiday_structural_discovery_20261128.json"
SPLIT = E.SPLIT
WARM = E.WARM
LIQ = E.LIQ


def rule_eval(F, L, valid, dayg, D, S, m, H, cost, base_hit, base_days, ret_all):
    ret = L[f"ret{H}"]; mfe = L[f"mfe{H}"]
    ok = m & valid & np.isfinite(ret)
    abs_s = E.stats(ret[ok], dayg[ok])
    abs50 = E.stats(ret[ok], dayg[ok], cost_extra=0.5 - cost)
    db = base_days[f"h{H}"]
    rel = np.where(ok, ret - db, np.nan)
    rel_s = E.rel_stats(np.where(ok, ret, np.nan), db, dayg)
    # 급등 포착: 동일 H 내 MFE ≥ 10/20% 비율, 같은 날 기준 대비 lift
    hit10 = np.where(ok, (mfe >= 10).astype(float), np.nan)
    lift = E.per_date_lift(np.nan_to_num(hit10, nan=0.0).astype(bool) & ok, base_hit[f"h{H}"], dayg)
    recall = []
    for d in range(ret.shape[0]):
        md = ok[d]
        allrise = valid[d] & np.isfinite(mfe[d]) & (mfe[d] >= 10)
        if allrise.sum() >= 3 and md.sum() >= 1:
            recall.append(md[allrise].sum() / allrise.sum())
    return dict(abs=abs_s, abs_cost50=abs50, rel=rel_s,
                mfe10_rate=round(float(np.nanmean(hit10[ok])), 3) if ok.sum() else None,
                mfe20_rate=round(float(np.nanmean(np.where(ok, (mfe >= 20), np.nan)[ok])), 3) if ok.sum() else None,
                lift_med=round(lift[0], 2) if np.isfinite(lift[0]) else None,
                lift_mean=round(lift[1], 2) if np.isfinite(lift[1]) else None,
                recall=round(float(np.mean(recall)), 3) if recall else None)


def build(mkt):
    cost = PC.COST[mkt]; HZ = PC.HORIZONS[mkt]; tdec = PC.T_DEC[mkt]
    g, P, F, L, valid, dayg, D, S = E.prep(mkt)
    sp = SPLIT[mkt]
    base_days, base_hit = {}, {}
    for H in HZ:
        ret = L[f"ret{H}"]; mfe = L[f"mfe{H}"]
        base_days[f"h{H}"] = E.day_base(ret, valid, dayg, D)
        bh = np.zeros((D, S), bool)
        for d in range(D):
            m = valid[d] & np.isfinite(mfe[d])
            if m.sum() >= 5:
                thr = np.nanquantile(mfe[d][m], 1 - min(0.2, 0.2))
                bh[d] = m & (mfe[d] >= 10)
        base_hit[f"h{H}"] = bh
    return g, P, F, L, valid, dayg, D, S, sp, base_days, base_hit


def thresholds(F, valid, dayg, sp, feats):
    is_tr = dayg < sp - 10
    TH = {}
    for f in feats:
        for p in (5, 10, 20, 25, 30, 40, 50, 60, 70, 75, 80, 90, 95):
            TH[(f, p)] = float(np.nanpercentile(F[f][is_tr & valid], p))
    return TH


RULES_UP = [
    ("R01_REV21_25", [("r21d", "<=", 25)], 7, "21일 누적 하락 상위 25%"),
    ("R02_REV21_10", [("r21d", "<=", 10)], 7, "21일 누적 하락 상위 10%"),
    ("R03_REV21xVOLHI", [("r21d", "<=", 25), ("vol7", ">=", 50)], 7, "하락 + 변동성 상위"),
    ("R04_DISC21_-15", [("dist_hi21", "<=", -15.0)], 7, "21일 고점 대비 -15% 이하"),
    ("R05_DISC21_ATR10", [("dist_hi21_atr", "<=", 10)], 7, "ATR 정규화 할인 하위 10%"),
    ("R06_EXT_LO21_80", [("dist_lo21", ">=", 80)], 1, "21일 저점 대비 확장 상위 20%"),
    ("R07_VOL7_80", [("vol7", ">=", 80)], 7, "7일 변동성 상위 20%"),
    ("R08_ATR21_80", [("atr21p", ">=", 80)], 7, "21일 일중범위 상위 20%"),
    ("R09_TV3_14_70", [("tv3_14", ">=", 70)], 7, "거래대금 3일/14일 가속 상위 30%"),
    ("R10_TV1_7_80", [("tv1_7", ">=", 80)], 3, "전일 거래대금 급증 상위 20%"),
    ("R11_RS7BTC_70", [("rs7_btc", ">=", 70)], 7, "BTC 대비 7일 상대강도 상위 30%"),
    ("R12_RS21BTC_70", [("rs21_btc", ">=", 70)], 7, "BTC 대비 21일 상대강도 상위 30%"),
    ("R13_HLUP5_4", [("hl_up5", ">=", 4.0)], 7, "최근 5일 중 4일 저점 상승"),
    ("R14_POS21_25_75", [("pos21", ">=", 25), ("pos21", "<=", 75)], 7, "21일 레인지 중앙"),
    ("R15_SQUEEZE_25", [("squeeze", "<=", 25)], 7, "7일/21일 레인지 수축 하위 25%"),
    ("R16_HIAGE_10", [("hi_age21", ">=", 10.0)], 7, "21일 고점 경과 10일 이상"),
    ("R17_MOM7_80", [("r7d", ">=", 80)], 7, "7일 상승 상위 20%"),
    ("R18_MOM1_80", [("r1d", ">=", 80)], 1, "전일 상승 상위 20%"),
    ("R19_REV21xRS7", [("r21d", "<=", 25), ("rs7_btc", ">=", 50)], 7, "하락 + BTC 대비 반등"),
    ("R20_ACCEL7_70", [("accel7", ">=", 70)], 7, "7일 가속 상위 30%"),
    ("R21_UPDAYS7_5", [("up_days7", ">=", 5.0)], 7, "7일 중 5일 상승"),
    ("R22_MOM1xTVZ", [("r1d", ">=", 70), ("tv_z1", ">=", 60)], 3, "전일 상승 + 거래대금 z"),
    ("R23_DIP_IN_UP", [("r7d", "<=", 25), ("r21d", ">=", 60)], 7, "상승추세 내 눌림"),
    ("R24_DISC21xTV", [("dist_hi21", "<=", -10.0), ("tv7_21", ">=", 70)], 7, "할인 + 거래대금 누적"),
    ("R25_EXT_LO21xVOL", [("dist_lo21", ">=", 70), ("vol7", ">=", 60)], 1, "확장 + 변동성 (1일)"),
    ("R26_QUIET_REV", [("r21d", "<=", 25), ("vol_ratio", "<=", 50)], 7, "하락 + 변동성 수축"),
    ("R27_REV21_5", [("r21d", "<=", 5)], 3, "21일 하락 극단 5% (3일)"),
    ("R28_DISC21_ABS20", [("dist_hi21", "<=", -20.0)], 7, "21일 고점 대비 -20% 이하"),
]


def eval_rules(F, L, valid, dayg, D, S, sp, TH, cost, base_days, base_hit, rules, gate=None, feats=None):
    is_tr = dayg < sp - 10; is_va = (dayg >= sp - 10) & (dayg < sp); oos = dayg >= sp
    out = []
    for name, conds, Hd, desc in rules:
        m = np.ones((D, S), bool)
        for f, op, v in conds:
            thr = TH[(f, v)] if isinstance(v, int) and (f, v) in TH else float(v)
            x = F[f]
            m &= np.isfinite(x) & ((x <= thr) if op == "<=" else (x >= thr))
        if gate is not None:
            m &= gate
        m &= valid
        e = dict(name=name, desc=desc, design_h=Hd,
                 conds=[[f, op, (round(TH[(f, v)], 4) if isinstance(v, int) and (f, v) in TH else float(v))]
                        for f, op, v in conds], splits={})
        for H in L["_HZ"]:
            r = dict(is_tr=rule_eval(F, L, valid, dayg, D, S, m & is_tr, H, cost, base_hit, base_days, None),
                     is_va=rule_eval(F, L, valid, dayg, D, S, m & is_va, H, cost, base_hit, base_days, None),
                     oos=rule_eval(F, L, valid, dayg, D, S, m & oos, H, cost, base_hit, base_days, None))
            e["splits"][f"h{H}"] = r
        out.append(e)
    return out


def main():
    res = dict(task="P102 다일(1~21일) 장기 전조 역추출", date="2026-11-28",
               windows={}, invariance={}, base={}, sep={}, rules={}, composite={}, notes=[])
    # ── 불변성 시험
    g = PC.load("UP90"); P = PC.daily_panel(g); tdec = PC.T_DEC["UP90"]
    F0, _, _ = PC.feats(g, tdec, panels=P)
    inv = []
    for (cd, cs) in [(40, tdec), (70, 300), (25, 0), (88, tdec), (60, 1439)]:
        gm = PC.mutate_future(g, cd, cs)
        F1, _, _ = PC.feats(gm, tdec, panels=PC.daily_panel(gm))
        nday = cd + 1 if cs >= tdec else cd
        bad = []
        for k in F0:
            a, b = F0[k][:nday], F1[k][:nday]
            if not np.array_equal(a, b, equal_nan=True):
                bad.append(k)
        inv.append(dict(cut=[int(cd), int(cs)], compare_days=int(nday), features=int(len(F0)),
                        bitdiff=bad, PASS=len(bad) == 0))
        del gm, F1
    res["invariance"] = dict(tests=inv, PASS=all(x["PASS"] for x in inv),
                             desc="컷 이후 모든 봉을 난수로 교체한 사본에서 과거 특징 재계산 → 비트 단위 비교")
    print("INVARIANCE", res["invariance"]["PASS"], [x["PASS"] for x in inv], flush=True)

    specs = [("UP90", RULES_UP, 1)]
    for mkt, rules, n in specs:
        g, P, F, L, valid, dayg, D, S, sp, base_days, base_hit = build(mkt)
        L["_HZ"] = list(PC.HORIZONS[mkt])
        TH = thresholds(F, valid, dayg, sp, list(F))
        cost = PC.COST[mkt]
        res["windows"][mkt] = dict(days=[int(g["days"][0]), int(g["days"][-1])], n_days=int(D), n_sym=int(S),
                                   split_idx=int(sp), split_day=int(g["days"][sp]),
                                   is_tr=[int(g["days"][E.WARM[mkt]]), int(g["days"][sp - 11])],
                                   is_va=[int(g["days"][sp - 10]), int(g["days"][sp - 1])],
                                   oos=[int(g["days"][sp]), int(g["days"][-1])], cost=cost)
        # 기저율·시장
        bb = {}
        for H in PC.HORIZONS[mkt]:
            ret = L[f"ret{H}"]; mfe = L[f"mfe{H}"]
            m = valid & np.isfinite(ret)
            bb[f"h{H}"] = dict(
                n=int(m.sum()), mkt_ew=round(float(np.nanmean(base_days[f'h{H}'][m])), 3),
                is_tr=round(float(np.nanmean(ret[m & (dayg < sp - 10)])), 3),
                is_va=round(float(np.nanmean(ret[m & (dayg >= sp - 10) & (dayg < sp)])), 3),
                oos=round(float(np.nanmean(ret[m & (dayg >= sp)])), 3),
                pos5=round(float((ret[m & (dayg >= sp)] >= 5).mean()), 3),
                pos10=round(float((ret[m & (dayg >= sp)] >= 10).mean()), 3),
                pos20=round(float((ret[m & (dayg >= sp)] >= 20).mean()), 3),
                mfe10=round(float((mfe[m & (dayg >= sp)] >= 10).mean()), 3),
                mfe20=round(float((mfe[m & (dayg >= sp)] >= 20).mean()), 3),
                oos_stats=E.stats(ret[m & (dayg >= sp)], dayg[m & (dayg >= sp)]))
        res["base"][mkt] = bb
        print(f"\n### {mkt} base", json.dumps(bb, ensure_ascii=False)[:600], flush=True)

        # ── 분리도 (AUC) IS/OOS
        sep = {}
        for H in PC.HORIZONS[mkt]:
            for thr in (5, 10, 20):
                lab = np.isfinite(L[f"ret{H}"]) & (L[f"ret{H}"] >= thr) & valid
                if lab.sum() < 30:
                    continue
                row = dict(n_pos_is=int(lab[dayg < sp].sum()), n_pos_oos=int(lab[dayg >= sp].sum()), auc={})
                for k in F:
                    a1 = E.auc(F[k][dayg < sp], lab[dayg < sp])
                    a2 = E.auc(F[k][dayg >= sp], lab[dayg >= sp])
                    if np.isfinite(a1):
                        row["auc"][k] = [round(a1, 3), round(a2, 3) if np.isfinite(a2) else None]
                sep[f"ret{H}>={thr}"] = row
        res["sep"][mkt] = sep

        # ── 규칙 평가 (게이트 없음)
        rl = eval_rules(F, L, valid, dayg, D, S, sp, TH, cost, base_days, base_hit, rules)
        # ── 시장 게이트 규칙 (BTC 7일 수익 > 0 / > 21일선)
        btc = g["syms"].index("KRW-BTC") if "KRW-BTC" in g["syms"] else None
        gates = {}
        if btc is not None:
            bt = F["r7d"][:, btc][:, None]
            gates["btc7_pos"] = np.broadcast_to(bt > 0, (D, S)).copy()
            gates["btc21_pos"] = np.broadcast_to(F["r21d"][:, btc][:, None] > 0, (D, S)).copy()
            for hh in ("btc7_pos", "btc21_pos"):
                gm_ = gates[hh]
                res.setdefault("gate_cover", {})[hh] = {
                    "is_tr": round(float(gm_[dayg < sp - 10][valid[dayg < sp - 10]].mean()), 3),
                    "is_va": round(float(gm_[(dayg >= sp - 10) & (dayg < sp)][valid[(dayg >= sp - 10) & (dayg < sp)]].mean()), 3),
                    "oos": round(float(gm_[dayg >= sp][valid[dayg >= sp]].mean()), 3)}
            for hh in ("btc7_pos", "btc21_pos"):
                gr = eval_rules(F, L, valid, dayg, D, S, sp, TH, cost, base_days, base_hit,
                                [r for r in rules if r[2] in (3, 7)], gate=gates[hh])
                rl += [dict(x, name=x["name"] + "@" + hh) for x in gr]
        res["rules"][mkt] = rl

        # ── 복합 점수 top-K (IS-train AUC 방향, 7일 +10% 라벨)
        Hc = 7 if 7 in PC.HORIZONS[mkt] else max(PC.HORIZONS[mkt])
        y = (np.isfinite(L[f"ret{Hc}"]) & (L[f"ret{Hc}"] >= 10) & valid)
        is_tr = dayg < sp - 10
        w = {}
        for k in F:
            a = E.auc(F[k][is_tr], y[is_tr])
            if np.isfinite(a) and abs(a - 0.5) >= 0.03:
                w[k] = float(a - 0.5)
        score = np.zeros((D, S))
        for k, wt in w.items():
            x = F[k]
            mu, sd = np.nanmedian(x[is_tr]), np.nanstd(x[is_tr])
            z = np.clip((x - mu) / max(sd, 1e-9), -3, 3)
            score += wt * np.where(np.isfinite(z), z, 0.0)
        score[~valid] = np.nan
        ret = L[f"ret{Hc}"]; db = base_days[f"h{Hc}"]
        comp = dict(h=Hc, weights={k: round(v, 3) for k, v in w.items()}, topk={})
        for K in (1, 3, 5, 10):
            per_day = []
            for d in range(D):
                sc = score[d]; ok = np.isfinite(sc) & np.isfinite(ret[d])
                if ok.sum() < max(K, 10):
                    continue
                idx = np.flatnonzero(ok)[np.argsort(-sc[ok])][:K]
                if sc[idx].max() <= 0:
                    continue
                per_day.append((d, float(np.mean(ret[d, idx])), float(np.mean(db[d, idx]))))
            for split, fn in (("is_tr", lambda d: d < sp - 10), ("is_va", lambda d: sp - 10 <= d < sp),
                              ("oos", lambda d: d >= sp)):
                v = [(d, x, r) for d, x, r in per_day if fn(d)]
                if not v:
                    comp["topk"][f"k{K}_{split}"] = dict(n=0); continue
                dd = np.array([a for a, _, _ in v]); xx = np.array([b for _, b, _ in v]); rr = np.array([c for _, _, c in v])
                lo, hi = E.boot_ci(xx, dd); lo2, hi2 = E.boot_ci(xx - rr, dd)
                comp["topk"][f"k{K}_{split}"] = dict(
                    n=int(len(v)), mean=round(float(xx.mean()), 3), ci=[round(lo, 3), round(hi, 3)],
                    rel=round(float((xx - rr).mean()), 3), rel_ci=[round(lo2, 3), round(hi2, 3)],
                    win=round(float((xx > 0).mean()), 3), cum=round(float(xx.sum()), 2))
        # 무작위 top3 대조 (OOS)
        rng = np.random.default_rng(5)
        pl = []
        for d in range(D):
            if d < sp:
                continue
            ok = valid[d] & np.isfinite(ret[d])
            if ok.sum() < 10:
                continue
            pick = rng.choice(np.flatnonzero(ok), size=3, replace=False)
            pl.append((d, float(np.mean(ret[d, pick])), float(np.mean(db[d, pick]))))
        if pl:
            dd = np.array([a for a, _, _ in pl]); xx = np.array([b for _, b, _ in pl]); rr = np.array([c for _, _, c in pl])
            lo, hi = E.boot_ci(xx, dd)
            comp["placebo_top3_oos"] = dict(n=int(len(pl)), mean=round(float(xx.mean()), 3),
                                            ci=[round(lo, 3), round(hi, 3)],
                                            rel=round(float((xx - rr).mean()), 3),
                                            win=round(float((xx > 0).mean()), 3))
        res["composite"][mkt] = comp
        print(f"composite {mkt}", json.dumps(comp["topk"], ensure_ascii=False)[:900], flush=True)
        del g, P, F, L
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w") as f:
        json.dump(res, f, ensure_ascii=False, default=str)
    print("saved", OUT, round(os.path.getsize(OUT) / 1e3, 1), "KB", flush=True)


if __name__ == "__main__":
    main()
