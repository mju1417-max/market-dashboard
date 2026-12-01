#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p100 2단계 — 조건부 슬라이스·장기창·클러스터 전파 진단.

1) 이벤트별 조건(대장 급등 크기·선행 진행도·후발주 거래량·시장 폭·세션·클러스터 크기)별 h60 순손익
2) 120분 창(전파가 느리게 오는지)
3) 클러스터 전체(상관 상위 파트너 동일가중)의 60분 전방수익 − 시장 EW = '전파' 크기
4) +1/2/3% 도달률: 이벤트 vs 대조군(같은 후발주 무작위 시각)
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p100_core as C

OUT = os.path.dirname(os.path.abspath(__file__))


def quant_buckets(x, labels):
    ok = np.isfinite(x)
    if ok.sum() < 20:
        return []
    qs = np.nanquantile(x[ok], [0.25, 0.5, 0.75])
    cut = np.digitize(np.nan_to_num(x, nan=np.nanmedian(x[ok])), qs)
    out = []
    for i, lb in enumerate(labels):
        m = ok & (cut == i)
        out.append((lb, int(m.sum()), m))
    return out


def table(R, feats, day, idx_all, specs):
    res = {}
    for name, x, labels in specs:
        rows = []
        for lb, n, m in quant_buckets(x, labels):
            m = m & idx_all
            v = R["n60"][m]
            ok = np.isfinite(v)
            xv = v[ok]
            lo, hi = C.boot_ci(xv, day[m][ok]) if ok.sum() >= 5 else (np.nan, np.nan)
            rows.append(dict(bucket=lb, n=int(ok.sum()),
                             mean=round(float(xv.mean()), 4) if len(xv) else None,
                             win=round(float((xv > 0).mean()), 4) if len(xv) else None,
                             ci=[round(lo, 4), round(hi, 4)] if np.isfinite(lo) else None))
        res[name] = rows
    return res


def run(mkt):
    g = C.load(mkt)
    F = C.features(g)
    cfg = C.cfg_for(mkt)
    ms = C.liq_set(g, cfg["liq_top"])
    maps = C.corr_maps(g, F, cfg, ms)
    ev, lm = C.gen_events(g, F, maps, cfg, ms, lag=5, variant="lag")
    R = C.returns(mkt, g, F, ev, lag=5)
    D, NS, S = g["C"].shape
    days = g["days"]
    pos = np.full(S, -1, np.int64)
    pos[ms] = np.arange(len(ms))
    R15, R30, R60 = F["R15"], F["R30"], F["R60"]
    P2 = F["P"].reshape(-1, S)
    act = (F["n15"] >= cfg["act_min"]) & (F["age"] <= 2)

    n = len(ev)
    feat = {k: np.full(n, np.nan) for k in
            ("lead_r15", "lead_r30", "lead_r60", "lead_surge", "f_r15", "f_r30", "f_tvx",
             "breadth", "n_part", "corr_lf", "sess_frac", "lead_tvx", "f_lag_rank")}
    # 시장 폭·세션
    with np.errstate(invalid="ignore"):
        brd = np.nanmean(np.where(act, (F["R5"] > 0).astype(np.float32), np.nan), axis=2)
    # 120분 창
    n120 = np.full(n, np.nan)
    clu = np.full(n, np.nan)      # 클러스터 EW 60분 전방(대장 제외)
    clu_all = np.full(n, np.nan)  # 대장 포함
    mk60 = R["mkt60"]

    for j in range(n):
        d, t, l, f = int(ev[j, 0]), int(ev[j, 1]), int(ev[j, 2]), int(ev[j, 3])
        feat["lead_r15"][j] = R15[d, t, l]
        feat["lead_r30"][j] = R30[d, t, l]
        feat["lead_r60"][j] = R60[d, t, l]
        feat["lead_surge"][j] = F["vol_surge"][d, t, l]
        feat["lead_tvx"][j] = F["tv5"][d, t, l] / max(F["tv60_med"][d, t] * 5 / 60, 1e-9)
        feat["f_r15"][j] = R15[d, t, f]
        feat["f_r30"][j] = R30[d, t, f]
        feat["f_tvx"][j] = F["vol_surge"][d, t, f]
        feat["breadth"][j] = brd[d, t]
        pl = pos[l]
        if pl >= 0:
            cm = maps[d][pl]
            nb = int((cm >= cfg["corr_min"]).sum()) - 1
            feat["n_part"][j] = nb
            feat["corr_lf"][j] = cm[pos[f]] if pos[f] >= 0 else np.nan
        feat["sess_frac"][j] = t / max(NS - 1, 1)
        e, x60, _fb = C.entry_exit(g, d * NS + t, f, 5, 60)
        if e >= 0 and x60 >= 0:
            _, x120, _fb2 = C.entry_exit(g, e, f, 0, 120)
            if x120 >= 0:
                n120[j] = (float(P2[x120, f]) / float(P2[e, f]) - 1.0) * 100.0 - cfg["cost"]
        # 클러스터 EW: t+5 ~ t+65 고정행(가격 바스켓)
        if pl >= 0:
            pr = np.flatnonzero(maps[d][pl] >= cfg["corr_min"])
            pr = pr[np.argsort(-maps[d][pl, pr])][:cfg["top_corr"]]
            ps = ms[pr]
            r0, r1 = t + 5, t + 65
            if r1 < NS:
                p0, p1 = P2[d * NS + r0, ps], P2[d * NS + r1, ps]
                okp = np.isfinite(p0) & np.isfinite(p1) & (p0 > 0)
                if okp.any():
                    rr = (p1[okp] / p0[okp] - 1.0) * 100.0
                    clu_all[j] = float(rr.mean())
                    ex = ps[okp] != l
                    if ex.any():
                        clu[j] = float(rr[ex].mean())
    day = R["day"]
    allm = np.ones(n, bool)
    specs = [
        ("lead_r15", feat["lead_r15"], ["q1(약)", "q2", "q3", "q4(강)"]),
        ("lead_r30", feat["lead_r30"], ["q1", "q2", "q3", "q4"]),
        ("lead_r60", feat["lead_r60"], ["q1(초기)", "q2", "q3", "q4(후기)"]),
        ("lead_surge", feat["lead_surge"], ["q1", "q2", "q3", "q4(거래폭증)"]),
        ("f_tvx", feat["f_tvx"], ["q1", "q2", "q3", "q4(자체거래증가)"]),
        ("breadth", feat["breadth"], ["q1(약세장)", "q2", "q3", "q4(강세장)"]),
        ("n_part", feat["n_part"], ["소", "중", "대"]),
        ("corr_lf", feat["corr_lf"], ["q1(약결합)", "q2", "q3", "q4(강결합)"]),
        ("sess_frac", feat["sess_frac"], ["장초반", "q2", "q3", "장후반"]),
    ]
    tab = table(R, feat, day, allm, specs)

    def agg(v, m=None):
        m = allm if m is None else m
        x = v[m]
        ok = np.isfinite(x)
        lo, hi = C.boot_ci(x[ok], day[m][ok]) if ok.sum() >= 5 else (np.nan, np.nan)
        return dict(n=int(ok.sum()), mean=round(float(np.nanmean(x)), 4) if ok.any() else None,
                    win=round(float(np.nanmean(x[ok] > 0)), 4) if ok.any() else None,
                    ci=[round(lo, 4), round(hi, 4)] if np.isfinite(lo) else None)

    res = dict(market=mkt, n_events=int(n),
               h120=agg(n120),
               cluster_fwd60=dict(all=agg(clu_all), ex_leader=agg(clu),
                                  ex_leader_ex_mkt=round(float(np.nanmean(clu - mk60)), 4)),
               fb=dict(fb60=round(float(np.nansum(R["fb"])), 0), share=round(float(np.nanmean(R["fb"])), 4)),
               hit=dict(
                   p1=round(float(np.isfinite(R["t1"]).mean()), 4),
                   p2=round(float(np.isfinite(R["t2"]).mean()), 4),
                   p3=round(float(np.isfinite(R["t3"]).mean()), 4),
                   t1_med=round(float(np.nanmedian(R["t1"])), 1),
                   mfe=round(float(np.nanmean(R["mfe60"])), 4),
                   mae=round(float(np.nanmean(R["mae60"])), 4)),
               slices=tab)
    json.dump(res, open(os.path.join(OUT, f"stage2_{mkt}.json"), "w"), ensure_ascii=False, indent=1, default=str)
    print(json.dumps({k: res[k] for k in ("market", "n_events", "h120", "cluster_fwd60", "hit")},
                     ensure_ascii=False, indent=1, default=str), flush=True)
    np.savez_compressed(os.path.join(OUT, f"stage2_{mkt}.npz"), ev=ev, n60=R["n60"], n120=n120,
                        clu=clu, clu_all=clu_all, mkt60=mk60, day=day,
                        **{k: v for k, v in feat.items()})
    return res


if __name__ == "__main__":
    for m in (sys.argv[1:] or ["UP", "KR", "US"]):
        run(m)
