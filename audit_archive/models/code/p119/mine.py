#!/usr/bin/env python3
"""P119 — 데이터 우선 역추출(사건 센서스) + 규칙 탐색(개발 65% → OOS 35%).

출력: mine_{M}.json
 - census: 지평·목표별 +5/10/15% 사건률·독립 에피소드
 - auc: 특징별 사건 AUC(dev/oos)와 분위 사건률
 - rules: 단일·쌍 조건 규칙의 dev1·dev2 안정성 + OOS 성적
 - strat: P118 검증축(급락반등·돌파·스퀴즈·RS눌림·깊은할인) 파라미터 격자
"""
import json
import sys

import numpy as np

import lib119 as L

HS = [6, 12, 24, 48, 72]
DESIGNS = [(H, TP) for H in HS for TP in (5, 10)]   # 프록시 청산(TP만) — 정밀 손절은 validate.py


def load(market):
    z = np.load(f"{L.BASE}feat_{market}.npz", mmap_mode="r")
    return z


def split_mask(ts):
    t0, t1 = ts.min(), ts.max()
    cut = t0 + 0.65 * (t1 - t0)
    dev = ts < (cut - 72 * 3600)
    oos = ts >= cut
    dm = ts[dev]
    mid = dm.min() + 0.5 * (dm.max() - dm.min())
    dev1 = dev & (ts < mid)
    dev2 = dev & (ts >= mid)
    return dict(cut=int(cut), dev=dev, dev1=dev1, dev2=dev2, oos=oos)


def census(z, market, sp, valid):
    out = {}
    mfe = z["mfe"]; ts = z["ts"]; sym = z["sym"]
    for j, H in enumerate(HS):
        row = {}
        for TP in (5, 8, 10, 15):
            ev = valid & (mfe[:, j] >= TP / 100.0)
            # 독립 에피소드: 같은 종목 H시간 내 중복 제거
            n_ep = 0
            for s in np.unique(sym[ev]):
                ii = np.flatnonzero(ev & (sym == s))
                last = -10 ** 18
                for i in ii:
                    if ts[i] - last >= H * 3600:
                        n_ep += 1
                        last = ts[i]
            row[f"tp{TP}"] = dict(rate=float(ev[valid].mean()), n=int(ev.sum()), episodes=int(n_ep))
        row["dev_rate_tp5"] = float((valid & (mfe[:, j] >= 0.05) & sp["dev"]).sum() / max((valid & sp["dev"]).sum(), 1))
        row["oos_rate_tp5"] = float((valid & (mfe[:, j] >= 0.05) & sp["oos"]).sum() / max((valid & sp["oos"]).sum(), 1))
        out[str(H)] = row
    return out


def auc_score(x, y):
    ok = np.isfinite(x)
    x, y = x[ok], y[ok]
    if len(x) < 100 or y.sum() < 20 or (~y).sum() < 20:
        return None, 0.0
    r = np.argsort(np.argsort(x))
    n1 = y.sum(); n0 = (~y).sum()
    auc = (r[y].sum() - n1 * (n1 - 1) / 2) / (n1 * n0)
    return float(auc), float(y.mean())


def feature_scan(F, mfe, sp, valid, H=48, TP=5):
    j = HS.index(H)
    ev = mfe[:, j] >= TP / 100.0
    res = []
    for fi, name in enumerate(L.FEATS):
        a_dev, base_dev = auc_score(F[sp["dev"], fi], ev[sp["dev"]])
        a_oos, base_oos = auc_score(F[sp["oos"], fi], ev[sp["oos"]])
        d = dict(feat=name, auc_dev=a_dev, auc_oos=a_oos, base_dev=base_dev, base_oos=base_oos)
        # 분위 사건률(개발 분위 임계를 OOS에 적용)
        xdev = F[sp["dev"], fi]
        if a_oos is not None:
            x = F[sp["oos"], fi]
            evo = ev[sp["oos"]] & valid[sp["oos"]]
            try:
                qs = np.nanpercentile(xdev, [10, 30, 50, 70, 90])
                for nm, thr, direction in [("lo10", qs[0], "<="), ("hi10", qs[4], ">=")]:
                    m = (x <= thr) if direction == "<=" else (x >= thr)
                    d[f"oos_rate_{nm}"] = float(evo[m & np.isfinite(x)].mean()) if (m & np.isfinite(x)).sum() > 50 else None
            except Exception:
                pass
        res.append(d)
    res.sort(key=lambda r: -(abs((r["auc_oos"] or 0.5) - 0.5)))
    return res


def proxy_net(z, valid, H, TP, cost):
    j = HS.index(H)
    hit = z["mfe"][:, j] >= TP / 100.0
    term = z["term"][:, j]
    net = np.where(hit, TP / 100.0, term) - cost
    net[~valid] = np.nan
    return net


def quant_conds(F, dev, valid):
    """개발 구간 분위로 조건 목록 생성."""
    conds = []
    for fi, name in enumerate(L.FEATS):
        x = F[dev & valid, fi]
        x = x[np.isfinite(x)]
        if len(x) < 500:
            continue
        qs = np.nanpercentile(x, [5, 10, 20, 30, 70, 80, 90, 95])
        for q, thr in zip([5, 10, 20, 30, 70, 80, 90, 95], qs):
            conds.append(dict(feat=name, fi=fi, op="<=" if q <= 30 else ">=", thr=float(thr), q=q))
    return conds


def mask_of(F, cond):
    x = F[:, cond["fi"]]
    m = (x <= cond["thr"]) if cond["op"] == "<=" else (x >= cond["thr"])
    return m & np.isfinite(x)


def score_rules(F, nets, masks_tpl, sp, valid, min_n=80):
    """masks_tpl: list of (label, mask) — dev1/dev2 부호 일관성과 설계별 평균."""
    rows = []
    for label, m in masks_tpl:
        out = dict(rule=label)
        ok = True
        for H, TP in DESIGNS:
            d1 = m & sp["dev1"] & valid
            d2 = m & sp["dev2"] & valid
            oo = m & sp["oos"] & valid
            n1, n2 = int(d1.sum()), int(d2.sum())
            if n1 < min_n or n2 < min_n:
                continue
            a = nets[(H, TP)]
            m1 = np.nanmean(a[d1]); m2 = np.nanmean(a[d2]); mo = np.nanmean(a[oo]) if oo.any() else np.nan
            out[f"H{H}_TP{TP}"] = dict(n1=n1, n2=n2, n_oos=int(oo.sum()),
                                       dev1=float(m1), dev2=float(m2), oos=float(mo),
                                       stable=bool(m1 > 0 and m2 > 0))
        if len(out) > 1:
            rows.append(out)
    return rows


def representative_strategies(F, sp, valid):
    """P118 검증축의 분봉/시간봉 대응판 — 파라미터 격자."""
    grid = []
    f = lambda n: F[:, L.FI[n]]
    for lo in (-5, -8, -12):
        for gap in (0.3, 1.0, 2.0):
            grid.append((f"급락반등 r24<={lo}% & d_gap>={gap}%",
                         (f("r24") <= lo / 100) & (f("d_gap") >= gap / 100)))
    for lo in (-8, -12, -18):
        for rs in (-3, 0):
            grid.append((f"급락반등 r24<={lo}% & d_rs5>={rs}%",
                         (f("r24") <= lo / 100) & (f("d_rs5") >= rs / 100)))
    for hh in (-0.5, -2, -5):
        for vr in (1.2, 1.6, 2.5):
            grid.append((f"돌파 hh120>={hh}% & vr6_24>={vr}",
                         (f("hh120") >= hh / 100) & (f("vr6_24") >= vr)))
    for hh in (-0.5, -2):
        for idxf in (0.0, 0.02):
            grid.append((f"돌파 hh120>={hh}% & idx_ma60>={idxf}",
                         (f("hh120") >= hh / 100) & (f("idx_ma60") >= idxf)))
    for sq in (0.7, 0.85, 1.0):
        for rng in (0.03, 0.05, 0.08):
            grid.append((f"스퀴즈 vr24_120<={sq} & rng24<={rng}",
                         (f("vr24_120") <= sq) & (f("rng24") <= rng)))
    for r20 in (0.10, 0.20, 0.35):
        for r3 in (-0.03, -0.06):
            for idxf in (0.0, 0.02):
                grid.append((f"RS눌림 d_ret20>={r20} & r3<={r3} & idx_ma60>={idxf}",
                             (f("d_ret20") >= r20) & (f("r3") <= r3) & (f("idx_ma60") >= idxf)))
    for dd in (-0.25, -0.35, -0.45):
        for r1 in (0.0, 0.02):
            grid.append((f"깊은할인 d_dd20<={dd} & r1>={r1}",
                         (f("d_dd20") <= dd) & (f("r1") >= r1)))
    for hh24 in (-0.01, -0.03):
        for upf in (0.6, 0.75):
            grid.append((f"강세지속 hh24>={hh24} & upfrac24>={upf}",
                         (f("hh24") >= hh24) & (f("upfrac24") >= upf)))
    out = []
    for label, m in grid:
        d = dict(rule=label)
        for H, TP in DESIGNS:
            a = proxy_net_cache[(H, TP)]
            for k, mm in (("dev1", sp["dev1"]), ("dev2", sp["dev2"]), ("oos", sp["oos"])):
                sel = m & mm & valid
                d[f"H{H}_TP{TP}_{k}"] = float(np.nanmean(a[sel])) if sel.sum() >= 50 else None
                d[f"H{H}_TP{TP}_n_{k}"] = int(sel.sum())
        out.append(d)
    return out


proxy_net_cache = {}


def main(market):
    global proxy_net_cache
    z = load(market)
    F = z["F"]; ts = z["ts"]; valid = np.asarray(z["valid"], bool)
    cost = L.COST[market]
    sp = split_mask(ts)
    print(f"{market}: dev {sp['dev'].sum():,} oos {sp['oos'].sum():,} cut {sp['cut']}", flush=True)
    proxy_net_cache = {k: proxy_net(z, valid, k[0], k[1], cost) for k in DESIGNS}

    res = dict(market=market, cost=cost, n_bars=int(len(ts)), valid=int(valid.sum()),
               split={k: int(v.sum()) if hasattr(v, "sum") else v for k, v in sp.items()},
               census=census(z, market, sp, valid),
               feature_scan=feature_scan(F, z["mfe"], sp, valid, 48, 5))

    conds = quant_conds(F, sp["dev"], valid)
    print(f"conds {len(conds)}", flush=True)
    t0 = __import__("time").time()
    singles = []
    for c in conds:
        m = mask_of(F, c)
        label = f"{c['feat']}{c['op']}{c['thr']:.5g}"
        r = score_rules(F, proxy_net_cache, [(label, m)], sp, valid)
        del m
        if r:
            singles.append(r[0])
            singles[-1]["cond"] = dict(feat=c["feat"], fi=c["fi"], op=c["op"], thr=c["thr"])
    print("singles", len(singles), round(__import__("time").time() - t0, 1), flush=True)
    # 쌍 조건: 개발 성적 상위 조건끼리
    def dev_score(row):
        vals = [v["dev1"] + v["dev2"] for k, v in row.items()
                if k != "rule" and isinstance(v, dict) and "dev1" in v and v["dev1"] > 0 and v["dev2"] > 0]
        return (len(vals), sum(vals) / len(vals) if vals else -9)
    singles.sort(key=dev_score, reverse=True)
    top = singles[:70]
    top_def = [(r["rule"], r["cond"]) for r in top]
    pair_rows = []
    npair = 0
    for i in range(len(top_def)):
        l1, c1 = top_def[i]
        m1 = mask_of(F, c1)
        for j in range(i + 1, len(top_def)):
            l2, c2 = top_def[j]
            if c1["fi"] == c2["fi"]:
                continue
            m2 = mask_of(F, c2)
            m = m1 & m2
            npair += 1
            if m.sum() >= 400:
                r = score_rules(F, proxy_net_cache, [(f"{l1} & {l2}", m)], sp, valid)
                if r:
                    pair_rows.append(r[0])
            del m, m2
        del m1
    print("pairs", npair, flush=True)
    res["rules"] = dict(n_single=len(singles), n_pair=npair, singles=singles, pairs=pair_rows)
    res["strat"] = representative_strategies(F, sp, valid)
    json.dump(res, open(f"{L.BASE}mine_{market}.json", "w"), ensure_ascii=False)
    print(market, "saved: singles", len(singles), "pairs", len(pair_rows), flush=True)


if __name__ == "__main__":
    for m in (sys.argv[1:] or ["US"]):
        main(m)
