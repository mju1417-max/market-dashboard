#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""97차 — 진단: 왜 +3/+5분 지연에서 깨지는가, 어디가 남는가.

산출(`diagnosis.json`)
  A. 소진율: 급등 사건(lab0_3/5)에서 t+3/t+5 시점까지 이미 소진된 상승폭 비율과 잔여 상승폭
  B. 선행 구간별(즉시/중반/후반) 지연 손실·잔여·완전예지 상한
  C. 인과 상태별 지연 순손익 지도 (미래정보 없이 실행 가능한 조건)
  D. 지연 게이트 진입(체이싱 회피) / 지정가 리테스트 체결
  E. 시간대별 , F. 지연 급등 예측력(AUC), G. 3시장 교차 동조
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p97")
KST_OFF = 9 * 3600
KS = [2, 3, 5]
COST = {"UP": 0.1999, "KR": 0.2999, "US": 0.1999}
FN = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "z_ret15", "pct5", "vol_ratio", "z_vol", "vcontract",
      "range_pos", "dist_high60", "log_tv60", "ret_from_open", "up_frac10", "tv5_share", "prior15", "ret1_sum5"]
XN = ["r1", "r3", "r10", "tv1", "tv3", "tv5", "tv15", "tv30", "log_tv60x", "tvacc", "dist_dh", "daypos"]
FULL = FN + XN + ["rs60", "rs15", "breadth"]
DIAGN = ["d3", "d5", "cls5", "cls10", "cls20", "cls30", "fmax1_9", "fmax1_10", "fmax1_60",
         "fmax10_40", "fmax10_60", "remE5_10", "remE5_20", "remE5_30", "remE5_60",
         "lowE5_60", "remE3_60"]


def log(*a):
    print(*a, flush=True)


def dstr_of(day):
    return pd.to_datetime(np.asarray(day) * 86400, unit="s", utc=True).tz_convert("Asia/Seoul").strftime("%Y-%m-%d").to_numpy()


def q(a, ps):
    a = np.asarray(a, float)
    a = a[np.isfinite(a)]
    if len(a) == 0:
        return [None] * len(ps)
    return [round(float(np.quantile(a, p)), 4) for p in ps]


def stat(a):
    a = np.asarray(a, float)
    a = a[np.isfinite(a)]
    if len(a) == 0:
        return dict(n=0)
    return dict(n=int(len(a)), mean=round(float(a.mean()), 4), median=round(float(np.median(a)), 4),
                p10=round(float(np.quantile(a, .1)), 4), p90=round(float(np.quantile(a, .9)), 4),
                pos_share=round(float((a > 0).mean()), 4))


def dedupe(sym, ts, idx, gap=7200):
    if len(idx) == 0:
        return idx
    idx = idx[np.lexsort((ts[idx], sym[idx]))]
    keep, last = [], {}
    for i in idx:
        s = int(sym[i])
        if int(ts[i]) - last.get(s, -10 ** 12) >= gap:
            keep.append(int(i))
            last[s] = int(ts[i])
    return np.array(keep, dtype=np.int64)


def load(mkt, keys):
    d = np.load(os.path.join(OUT, f"panel_{mkt}.npz"))
    return {k: d[k] for k in keys}


def auc(a, b):
    a = np.asarray(a, float); b = np.asarray(b, float)
    a = a[np.isfinite(a)]; b = b[np.isfinite(b)]
    if len(a) < 20 or len(b) < 20:
        return None
    r = pd.Series(np.concatenate([a, b])).rank().to_numpy()
    return round(float((r[:len(a)].sum() - len(a) * (len(a) + 1) / 2) / (len(a) * len(b))), 4)


def diagnose(mkt, spec):
    keys = ("ts", "sym", "day", "tod", "F", "X", "net", "lab0", "labd", "rs60", "rs15", "breadth", "diag")
    P = load(mkt, keys)
    dstr = dstr_of(P["day"])
    sp = spec["splits"][mkt]
    is_m = dstr <= sp["is_end"]
    oos_m = dstr >= sp["oos_start"]
    Dg = P["diag"]
    net = P["net"]; lab0 = P["lab0"]; labd = P["labd"]
    cost = COST[mkt]
    out = dict(market=mkt, rows=int(len(P["ts"])), days=int(len(np.unique(dstr))),
               split=sp, cost_rt_pct=cost, base_rate_3=round(float(lab0[:, 1].mean()), 4),
               base_rate_5=round(float(lab0[:, 2].mean()), 4),
               base_rate_delay5=round(float(labd[:, 2].mean()), 5))
    uni = dict(
        net_h60_E1=stat(net[:, 0]), net_h60_E3=stat(net[:, 1]), net_h60_E5=stat(net[:, 2]),
        net_tp3sl3_E5=stat(net[:, 5]), net_tp5sl3h120_E5=stat(net[:, 6]), net_limit=stat(net[:, 7]),
        d3=stat(Dg[:, 0]), d5=stat(Dg[:, 1]),
        remE5_10=stat(Dg[:, 11]), remE5_30=stat(Dg[:, 13]), remE5_60=stat(Dg[:, 14]),
        limit_fill_rate=round(float(np.isfinite(net[:, 7]).mean()), 4))
    out["universe"] = uni

    # A. 소진율 — 사건(급등) 기준
    A = {}
    for K, j in (("+3%", 1), ("+5%", 2)):
        idx = dedupe(P["sym"], P["ts"], np.flatnonzero(lab0[:, j] == 1))
        amp = Dg[idx, 8]          # fmax1_60 (%)
        d3 = Dg[idx, 0]; d5 = Dg[idx, 1]
        rem5 = Dg[idx, 14]; rem5_30 = Dg[idx, 13]
        ratio = np.where(amp > 0, d5 / amp, np.nan)
        A[K] = dict(n=int(len(idx)), amp=q(amp, [.25, .5, .75]),
                    d3=q(d3, [.25, .5, .75]), d5=q(d5, [.25, .5, .75]),
                    consumed_ratio_med=q(ratio, [.5])[0],
                    consumed_gt30pct=round(float(np.nanmean(ratio > 0.3)), 4) if len(ratio) else None,
                    consumed_gt50pct=round(float(np.nanmean(ratio > 0.5)), 4) if len(ratio) else None,
                    remE5_60=q(rem5, [.25, .5, .75]), remE5_30=q(rem5_30, [.25, .5, .75]),
                    rem_ge_cost=round(float(np.nanmean(rem5 >= cost)), 4) if len(rem5) else None,
                    net_h60_E5_ceiling=stat(net[idx, 2]), net_h60_E1=stat(net[idx, 0]),
                    net_h60_E3=stat(net[idx, 1]),
                    share_E5_net_pos=round(float(np.nanmean(net[idx, 2] > 0)), 4))
    out["A_consumption"] = A

    # A2. '조용한 선행 급등'(labd) 완전예지 상한 — 탐지 문제의 가치
    A2 = {}
    for K, j in (("+3%", 1), ("+5%", 2)):
        idx = dedupe(P["sym"], P["ts"], np.flatnonzero(labd[:, j] == 1))
        A2[K] = dict(n=int(len(idx)), share_of_rows=round(float(labd[:, j].mean()), 5),
                     d5=q(Dg[idx, 1], [.25, .5, .75]),
                     remE5_60=q(Dg[idx, 14], [.25, .5, .75]),
                     net_h60_E5_ceiling=stat(net[idx, 2]),
                     net_tp3sl3_E5=stat(net[idx, 5]),
                     net_h60_E1=stat(net[idx, 0]))
    out["A2_delayed_surge_ceiling"] = A2

    # B. 선행 구간별 (즉시 0~10 / 중반 10~40 / 후반 40~60) — +3% 사건 기준
    B = {}
    ev = dedupe(P["sym"], P["ts"], np.flatnonzero(lab0[:, 1] == 1))
    f1_10 = Dg[ev, 7]; f10_40 = Dg[ev, 9]; f1_60 = Dg[ev, 8]
    imm = f1_10 >= 3.0
    mid = (~imm) & (f10_40 >= 3.0)
    late = (~imm) & (~mid) & (f1_60 >= 3.0)
    for nm, m in (("immediate_0_10", imm), ("mid_10_40", mid), ("late_40_60", late)):
        r = ev[m]
        if len(r) < 20:
            B[nm] = dict(n=int(len(r)))
            continue
        B[nm] = dict(n=int(len(r)), share=round(len(r) / len(ev), 4),
                     d5=q(Dg[r, 1], [.5])[0], d3=q(Dg[r, 0], [.5])[0],
                     quiet1_9=round(float(np.nanmean(Dg[r, 6] < 1.0)), 4),
                     remE5_60=q(Dg[r, 14], [.5])[0],
                     net_h60_E5=stat(net[r, 2]), net_h60_E3=stat(net[r, 1]),
                     labd3_rate=round(float(np.nanmean(labd[r, 1])), 4))
    out["B_lead_buckets"] = B
    out["B_share_quiet_first9"] = round(float(np.nanmean(Dg[ev, 6] < 1.0)), 4)

    # C. 인과 상태별 지연 순손익 지도 — 미래정보 없음
    C = {}
    v15 = P["F"][:, 1].astype(float) * 100
    vc = P["F"][:, 9].astype(float)
    vr = P["F"][:, 7].astype(float)
    shares = P["F"][:, 15].astype(float)
    def bucket_report(mask, name):
        if mask.sum() < 100:
            return None
        return dict(n=int(mask.sum()), net_E1=round(float(np.nanmean(net[mask, 0])), 4),
                    net_E3=round(float(np.nanmean(net[mask, 1])), 4),
                    net_E5=round(float(np.nanmean(net[mask, 2])), 4),
                    net_tp3_E5=round(float(np.nanmean(net[mask, 5])), 4),
                    prec3=round(float(lab0[mask, 1].mean()), 4), d5_med=round(float(np.nanmedian(Dg[mask, 1])), 3),
                    labd3_rate=round(float(labd[mask, 1].mean()), 5), labd5_rate=round(float(labd[mask, 2].mean()), 5))
    for nm, v in (("ret15", v15), ("vcontract", vc), ("vol_ratio", vr), ("tv5_share", shares)):
        edges = np.nanquantile(v[is_m], [0.2, 0.4, 0.6, 0.8])
        bins = np.searchsorted(edges, v)
        rows = {}
        for b in range(5):
            r = bucket_report((bins == b), nm)
            if r:
                rows[f"Q{b+1}"] = r
        C[nm] = dict(edges=[round(float(x), 5) for x in edges], bins=rows)
    out["C_state_map"] = C

    # D. 지연 게이트 / 지정가 리테스트
    Dd = {}
    d5 = Dg[:, 1]
    for thr in (0.0, 0.3, 0.5, 1.0, 2.0):
        m = d5 <= thr
        Dd[f"gate_d5_le_{thr}"] = dict(share=round(float(np.nanmean(m)), 4),
                                       net_E5=round(float(np.nanmean(net[m, 2])), 4),
                                       net_tp3_E5=round(float(np.nanmean(net[m, 5])), 4),
                                       prec3=round(float(lab0[m, 1].mean()), 4))
    fill = np.isfinite(net[:, 7])
    Dd["limit_retest"] = dict(fill_rate=round(float(fill.mean()), 4),
                              net=round(float(np.nanmean(net[fill, 7])), 4),
                              net_pos_share=round(float(np.nanmean(net[fill, 7] > 0)), 4),
                              same_rows_net_E5=round(float(np.nanmean(net[fill, 2])), 4),
                              prec3=round(float(lab0[fill, 1].mean()), 4))
    out["D_execution"] = Dd

    # E. 시간대
    tod = P["tod"]
    E = {}
    for lo in range(0, 24, 4):
        hi = lo + 4
        m = (tod >= lo * 60) & (tod < hi * 60)
        if m.sum() < 300:
            continue
        E[f"{lo:02d}-{hi:02d}"] = dict(n=int(m.sum()), net_E5=round(float(np.nanmean(net[m, 2])), 4),
                                       prec3=round(float(lab0[m, 1].mean()), 4))
    out["E_tod"] = E

    # F. 지연 급등(labd_2/3) 예측력 — 인과 특징 AUC
    Fl = np.concatenate([P["F"], P["X"], P["rs60"][:, None], P["rs15"][:, None], P["breadth"][:, None]], 1)
    pos = labd[:, 1] == 1
    Fout = {}
    for ci, nm in enumerate(FULL):
        Fout[nm] = auc(Fl[pos, ci], Fl[~pos, ci])
    out["F_auc_delayed_surge"] = Fout
    out["F_delayed_surge_n"] = int(pos.sum())

    # G. 시장 내 IS/OOS 안정성 (전체 우주, 지연)
    out["G_split_universe"] = dict(
        is_net_E5=round(float(np.nanmean(net[is_m, 2])), 4),
        oos_net_E5=round(float(np.nanmean(net[oos_m, 2])), 4),
        is_net_E1=round(float(np.nanmean(net[is_m, 0])), 4),
        oos_net_E1=round(float(np.nanmean(net[oos_m, 0])), 4))
    return out


def main(argv):
    spec = json.load(open(os.path.join(OUT, "p97_spec.json")))
    targets = argv[1:] or list(spec["splits"])
    p = os.path.join(OUT, "diagnosis.json")
    allr = json.load(open(p)) if os.path.exists(p) else {}
    for m in targets:
        allr[m] = diagnose(m, spec)
        json.dump(allr, open(p, "w"), ensure_ascii=False, indent=1, default=str)
        log(f"[{m}] 진단 저장")
    log("done")


if __name__ == "__main__":
    main(sys.argv)
