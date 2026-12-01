#!/usr/bin/env python3
"""3차 재검증 D — 미국 모멘텀 후보 자격 & 편향 민감도 실측 (읽기 전용)

시점별 종목구성이 없으므로 '생존 유니버스' 조건부 백테스트임을 전제로,
가능한 민감도 검사를 실제로 돌린다.
  · 유동성(=시총 대리변수) 상·하위 분위 제거
  · 최상위 극단 기여 종목 5%/10% 제거, 월별 최고 종목 제거
  · 상장폐지 드래그 2/3/5% 연 스트레스
  · 최고 월 제거(시간 집중도)
"""
import json
import sys
from pathlib import Path

import numpy as np

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import global_strategies_lab as L  # noqa: E402
sys.path.insert(0, str(ROOT / ".reval_20261118"))
import s5_us_momentum as S5  # noqa: E402

OUT = ROOT / ".reval3_20261118"
COST = 0.10


def prep(syms, nd):
    for sym, s in syms.items():
        s["sym"] = sym
        pos = np.full(nd, -1, np.int32)
        pos[s["di"]] = np.arange(len(s["di"]), dtype=np.int32)
        s["pos"] = pos
        s["dv20"] = L.rmean(s["c"] * s["v"], 20)


def run(syms, dates, look=252, skip=0, top=0.10, cap=50, cand_filter=None):
    """월말 리밸런스 모멘텀. cand_filter(sym, dv20_at_rebalance, cross_section)->bool"""
    nd = len(dates)
    ml = {}
    for i, d in enumerate(dates):
        ml[d[:7]] = i
    reb = [i for i in ml.values() if i >= look + skip + 1 and i < nd - 1]
    recs = []
    prev = set()
    for k in range(len(reb) - 1):
        dk, nxt = reb[k], reb[k + 1]
        cands = []
        for sym, s in syms.items():
            p = s["pos"]; j = int(p[dk]); j2 = int(p[nxt])
            if j < 0 or j2 < 0 or j2 <= j + 1 or j - look - skip < 0:
                continue
            if not (np.isfinite(s["dv20"][j]) and s["dv20"][j] >= 5e5):
                continue
            c0 = s["c"][j - look - skip]; c1 = s["c"][j - skip]
            if not (np.isfinite(c0) and c0 > 0):
                continue
            cands.append([c1 / c0 - 1, sym, j, j2, s["dv20"][j]])
        if len(cands) < 40:
            continue
        if cand_filter is not None:
            cands = [c for c in cands if cand_filter(c[1], c[4])]
            if len(cands) < 40:
                continue
        cands.sort(key=lambda x: -x[0])
        kk = min(cap, max(3, int(len(cands) * top)))
        topk = cands[:kk]
        neg = sum(1 for p in topk if p[0] <= 0)
        pick = [p for p in topk if p[0] > 0]
        def ret_of(p):
            s = syms[p[1]]
            o = s["o"][p[2] + 1]
            return (s["c"][p[3]] / o - 1) * 100 if o > 0 else np.nan
        bench_vals = [ret_of(p) for p in cands]
        bench = float(np.nanmean(bench_vals)) if bench_vals else np.nan
        if not pick:
            recs.append(dict(d=dates[dk], picks=[], pr=[], gross=0.0, bench=bench, turnover=1.0, removed=neg))
            prev = set(); continue
        prs = [ret_of(p) for p in pick]
        g = float(np.nanmean(prs))
        hold = {p[1] for p in pick}
        to = 1 - len(hold & prev) / max(len(hold), 1)
        recs.append(dict(d=dates[dk], picks=[p[1] for p in pick], pr=prs, gross=g, bench=bench,
                         turnover=to, removed=neg))
        prev = hold
    return recs


def summarize(recs, split, drop_picks=0.0, delist_drag=0.0, only_syms=None):
    """drop_picks: 매월 성과 상위 비율(0.05=5%)을 제거한 포트폴리오 수익률로 α 재계산."""
    rets, bms, ds = [], [], []
    for r in recs:
        pr = np.array(r["pr"], float)
        picks = list(r["picks"])
        if only_syms is not None:
            keep = np.array([p in only_syms for p in picks])
            if keep.sum() >= 3:
                pr2 = pr[keep]; n = keep.sum()
                gross = float(np.nanmean(pr2))
                # 회전율은 원 포트폴리오 값 유지(보수적)
                to = r["turnover"]
            else:
                gross, to = 0.0, r["turnover"]
        elif drop_picks > 0 and len(pr) >= 5:
            k = max(1, int(round(len(pr) * drop_picks)))
            keep = np.argsort(-pr)[k:]
            gross = float(np.nanmean(pr[keep])); to = r["turnover"]
        else:
            gross, to = r["gross"], r["turnover"]
        rets.append(gross - COST * to - delist_drag / 12 * 100)
        bms.append(r["bench"]); ds.append(r["d"])
    ret = np.array(rets); bm = np.array(bms)
    ex = ret - bm
    ds = np.array(ds)
    ism = ds < split
    def st(x):
        return dict(mean=round(float(np.mean(x)), 3), t=round(float(np.mean(x) / (np.std(x, ddof=1) / np.sqrt(len(x)))), 2),
                    n=int(len(x)))
    return dict(alpha=st(ex), alpha_oos=st(ex[~ism]), alpha_is=st(ex[ism]),
                avg=round(float(ret.mean()), 3), oos=round(float(ret[~ism].mean()), 3))


def main():
    lab_syms, dates = L.load_daily("US")
    raw_syms, _ = S5.load_raw_us()
    nd = len(dates)
    split = dates[int(nd * 0.6)]
    prep(raw_syms, nd)
    print("raw syms", len(raw_syms), "dates", nd, "split", split)

    base = run(raw_syms, dates)
    res = {"split": split, "n_months": len(base), "variants": {}}
    res["variants"]["base"] = summarize(base, split)
    print("base", res["variants"]["base"])

    # 유동성(시총 대리) 분위 필터
    def dv_rank_filter(q_lo=None, q_hi=None):
        def f(sym, dv):
            return True
        return f

    # 분위 경계는 리밸런스 시점 횡단면에서 계산해야 하므로 run 내부를 확장
    def run_dv(drop_q):
        """drop_q: ('bottom',0.1) / ('top',0.2) / ('both',0.1)"""
        nd_ = len(dates)
        ml = {}
        for i, d in enumerate(dates):
            ml[d[:7]] = i
        reb = [i for i in ml.values() if i >= 253 and i < nd_ - 1]
        recs = []; prev = set()
        for k in range(len(reb) - 1):
            dk, nxt = reb[k], reb[k + 1]
            cands = []
            for sym, s in raw_syms.items():
                p = s["pos"]; j = int(p[dk]); j2 = int(p[nxt])
                if j < 0 or j2 < 0 or j2 <= j + 1 or j - 252 < 0:
                    continue
                if not (np.isfinite(s["dv20"][j]) and s["dv20"][j] >= 5e5):
                    continue
                c0 = s["c"][j - 252]; c1 = s["c"][j]
                cands.append([c1 / c0 - 1, sym, j, j2, s["dv20"][j]])
            if len(cands) < 50:
                continue
            dvs = np.array([c[4] for c in cands])
            lo = np.quantile(dvs, drop_q[1]) if drop_q[0] in ("bottom", "both") else -np.inf
            hi = np.quantile(dvs, 1 - drop_q[1]) if drop_q[0] in ("top", "both") else np.inf
            cands = [c for c in cands if lo <= c[4] <= hi]
            if len(cands) < 40:
                continue
            cands.sort(key=lambda x: -x[0])
            kk = min(50, max(3, int(len(cands) * 0.10)))
            topk = cands[:kk]
            pick = [p for p in topk if p[0] > 0]
            def ret_of(p):
                s = raw_syms[p[1]]; o = s["o"][p[2] + 1]
                return (s["c"][p[3]] / o - 1) * 100 if o > 0 else np.nan
            bench = float(np.nanmean([ret_of(p) for p in cands]))
            if not pick:
                recs.append(dict(d=dates[dk], picks=[], pr=[], gross=0.0, bench=bench, turnover=1.0)); prev = set(); continue
            prs = [ret_of(p) for p in pick]
            hold = {p[1] for p in pick}
            to = 1 - len(hold & prev) / max(len(hold), 1)
            recs.append(dict(d=dates[dk], picks=[p[1] for p in pick], pr=prs, gross=float(np.nanmean(prs)),
                             bench=bench, turnover=to))
            prev = hold
        return recs

    for tag, q in (("excl_dv_bottom10", ("bottom", 0.10)), ("excl_dv_bottom20", ("bottom", 0.20)),
                   ("excl_dv_top10", ("top", 0.10)), ("excl_dv_top20", ("top", 0.20)),
                   ("excl_dv_both10", ("both", 0.10)), ("excl_dv_both20", ("both", 0.20))):
        r = run_dv(q)
        res["variants"][tag] = summarize(r, split)
        print(tag, res["variants"][tag])

    # 종목 기여도 상위 제거 (기간 전체 누적 기여)
    contrib = {}
    for r in base:
        for sym, pr in zip(r["picks"], r["pr"]):
            contrib.setdefault(sym, []).append(pr)
    total = {s: float(np.nansum(v)) for s, v in contrib.items()}
    order = sorted(total, key=lambda s: -total[s])
    for pct in (0.05, 0.10):
        k = max(1, int(round(len(order) * pct)))
        drop = set(order[:k])
        res["variants"][f"excl_top{pct*100:.0f}pct_contrib_{k}syms"] = summarize(base, split,
                                                                                 only_syms=set(order) - drop)
        print(f"excl_top{pct*100:.0f}pct", k, res["variants"][f"excl_top{pct*100:.0f}pct_contrib_{k}syms"])
    res["top_contributors"] = [[s, round(total[s], 1), len(contrib[s])] for s in order[:12]]

    # 월별 최고 종목 제거
    for pct in (0.02, 0.05, 0.10):
        res["variants"][f"drop_best_pick_{pct*100:.0f}pct"] = summarize(base, split, drop_picks=pct)
        print("drop_best", pct, res["variants"][f"drop_best_pick_{pct*100:.0f}pct"])

    # 상장폐지 드래그
    for dr in (0.02, 0.03, 0.05):
        res["variants"][f"delist_drag_{dr*100:.0f}pct"] = summarize(base, split, delist_drag=dr)
        print("drag", dr, res["variants"][f"delist_drag_{dr*100:.0f}pct"])

    # 시간 집중도: 최고 월 제거
    ex = np.array([r["gross"] - COST * r["turnover"] - r["bench"] for r in base])
    ds = np.array([r["d"] for r in base]); ism = ds < split
    xo = ex[~ism]
    res["month_concentration"] = dict(
        oos_mean=round(float(xo.mean()), 3),
        drop_best1=round(float(np.sort(xo)[:-1].mean()), 3),
        drop_best3=round(float(np.sort(xo)[:-3].mean()), 3),
        drop_best5=round(float(np.sort(xo)[:-5].mean()), 3),
        best=[round(float(v), 2) for v in np.sort(xo)[-3:]])

    (OUT / "d_bias.json").write_text(json.dumps(res, ensure_ascii=False, indent=1))
    print(json.dumps(res["month_concentration"], ensure_ascii=False))
    print(json.dumps(res["top_contributors"], ensure_ascii=False))


if __name__ == "__main__":
    main()
