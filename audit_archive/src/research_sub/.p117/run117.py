#!/usr/bin/env python3
"""P117 — 13개 기법/모델: dev 선택(파라미터·청산) → OOS 1회 평가 → 시장별 JSON."""
import numpy as np, json, sys, time, os
sys.path.insert(0, "<WORKSPACE>/research/.p117")
import build117 as B
from lib117 import (load, split, EXITS, episode_ids, first_per_ep, summ, fifo,
                    COST, COST_LO, COST_HI, LI, gross)
from strats_sweep import variants, quick

PRE = "<WORKSPACE>/research/.p117/"
STASH = {}
GRP = {f"S{i:02d}": n for i, n in enumerate(
    ["변동성돌파", "볼린저스퀴즈", "과매도평균회귀", "돈치안신고가", "거래량VWAP",
     "2차모멘텀", "정배열눌림", "캔들패턴", "상대강도", "저변동첫돌파"], start=1)}
MLNAME = {"mlp": "MLP신경망", "hgb": "그래디언트부스팅", "kmeans": "KMeans궤적군집"}


def build_net(L, idx, spec, cost):
    """idx(전체 인덱스)에 대한 순수익 전체 길이 배열(NaN=무효)."""
    g, ok = quick(L, idx, spec, cost)
    full = np.full(len(L), np.nan)
    full[idx[ok]] = g[ok] - cost
    return full


def dev_pick(L, di, ep, cost, exs=EXITS, min_n=30, min_ep=30):
    best = None
    for exname, spec in exs:
        full = build_net(L, di, spec, cost)
        m = np.isfinite(full)
        if m.sum() < min_n:
            continue
        e1 = first_per_ep(ep, m)
        v = full[e1]
        if len(v) < min_ep:
            continue
        mn = float(v.mean())
        if best is None or mn > best[0]:
            best = (mn, exname, spec, int(m.sum()), int(len(v)))
    return best


EXITS120 = tuple(e for e in EXITS if e[1][3] == 120)


def main(mkt, mode="all"):
    t0 = time.time()
    EXS = EXITS if mode == "all" else EXITS120
    SUF = "" if mode == "all" else "_120"
    F, L, sym, day, ts = load(mkt)
    dev, oos, dl = split(mkt, day)
    ep = np.load(PRE + f"{mkt.lower()}_ep.npy")
    cost = COST[mkt]
    n = len(F)
    res = {"market": mkt, "rows": int(n), "dev_rows": int(dev.sum()), "oos_rows": int(oos.sum()),
           "cost": cost, "cost_range": [COST_LO[mkt], COST_HI[mkt]],
           "dev_days": sorted(set(dl[dev])), "oos_days": sorted(set(dl[oos])),
           "symbols": int(len(np.unique(sym))), "strategies": []}

    def dev_eval(mask):
        di = np.flatnonzero(mask & dev)
        if len(di) < 30:
            return None
        bp = dev_pick(L, di, ep, cost, exs=EXS)
        if bp is None:
            return None
        return dict(dev_net_ep=round(bp[0], 4), exit=bp[1], spec=bp[2], dev_n=bp[3],
                    dev_n_ep=bp[4], dev_sig=int(len(di)))

    def oos_eval(mask, spec, name, devinfo):
        gg = build_net(L, np.arange(n), spec, 0.0)
        net = gg - cost
        m = mask & oos & np.isfinite(net)
        e1 = first_per_ep(ep, m)
        out = dict(name=name, dev=devinfo, oos={})
        out["oos"]["sig"] = summ(net[m], ep[m], dl[m])
        out["oos"]["ep"] = summ(net[e1], ep[e1], dl[e1])
        f5 = L[e1, LI["fmax60"]] * 100
        out["oos"]["hit5"] = round(float((f5 >= 5).mean()), 3) if len(e1) else None
        order = e1[np.argsort(ts[e1], kind="stable")]
        pick = fifo(order, ts, sym, hold_min=spec[3], daylab=dl)
        out["oos"]["fifo"] = summ(net[pick], ep[pick], dl[pick])
        out["oos"]["fifo"]["n_cand"] = int(len(e1))
        # 시장 초과(같은 분 단면 평균 대비) — 비용 항은 상쇄
        okg = np.isfinite(gg)
        mi = (ts // 60)
        u, inv = np.unique(mi[okg], return_inverse=True)
        sm = np.bincount(inv, weights=gg[okg]); cn = np.bincount(inv)
        bm = sm / np.maximum(cn, 1)
        excess = np.full(n, np.nan); excess[okg] = gg[okg] - bm[inv]
        out["oos"]["ex_ep"] = summ(excess[e1], ep[e1], dl[e1])
        out["oos"]["ex_fifo"] = summ(excess[pick], ep[pick], dl[pick])
        out["oos"]["ex_sig"] = summ(excess[m], ep[m], dl[m])
        out["trades"] = [(int(sym[i]), str(dl[i]), round(float(net[i]), 4), round(float(excess[i]), 4)) for i in pick]
        STASH[name] = dict(net=net[e1], ex=excess[e1], day=dl[e1].astype("U10"), ep=ep[e1],
                           ts=ts[e1], fifo=np.isin(e1, pick), entry=L[e1, LI["entry"]])
        return out

    picks = []
    # ---------- ①~⑩ 고전 기법 ----------
    V = variants(mkt, F, dev)
    by = {}
    for name, mask, params in V:
        g = name.split("_")[0]
        d = dev_eval(mask)
        if d is None:
            continue
        by.setdefault(g, []).append((name, params, mask, d))
    for g in sorted(by):
        lst = by[g]
        best = max(lst, key=lambda x: x[3]["dev_net_ep"])
        picks.append((g, best[0], best[1], best[2], best[3], len(lst)))
    print(mkt, "classic picks", len(picks), round(time.time() - t0, 1), flush=True)

    # ---------- ⑪⑫ ML 점수 ----------
    for model in ("mlp", "hgb"):
        sc = np.load(PRE + f"{mkt.lower()}_{model}.npy")
        fin = np.isfinite(sc)
        cand = []
        dayu = np.unique(day)
        for q in (1, 2, 5, 10, 20):
            # 실시간 구현 가능한 확장창(직전일까지) 점수 상위 q% 규칙
            mask = np.zeros(n, bool)
            for d in dayu:
                m = (day == d) & fin
                if m.sum() < 20:
                    continue
                # 직전까지의 점수 분포로만 임계값 결정(당일 장후 정보 미사용)
                prior = (day < d) & fin
                if prior.sum() < 2000:
                    prior = m
                thr = float(np.percentile(sc[prior], 100 - q))
                mask |= m & (sc >= thr)
            d = dev_eval(mask)
            if d is None:
                continue
            cand.append((model, f"{MLNAME[model]}_top{q}%",
                         {"model": model, "q": q, "score_cut": round(thr, 4)}, mask, d, 5 * 16))
        cand.sort(key=lambda x: -x[4]["dev_net_ep"])
        good = [c for c in cand if c[4]["dev_n_ep"] >= 50]
        choice = good[0] if good else (cand[0] if cand else None)
        if choice is not None:
            picks.append(choice)
    # ---------- ⑬ KMeans 궤적 군집 ----------
    lab_km = np.load(PRE + f"{mkt.lower()}_kmeans.npy")
    best_km = None
    ddi = np.flatnonzero(dev)
    for exname, spec in EXS:
        full = build_net(L, ddi, spec, cost)
        sel_cl, devnets = [], []
        for c in range(8):
            m = dev & (lab_km == c) & np.isfinite(full)
            if m.sum() < 100:
                continue
            e1 = first_per_ep(ep, m)
            v = full[e1]
            if len(v) >= 50 and v.mean() > 0:
                sel_cl.append(c); devnets.append(float(v.mean()))
        if not sel_cl:
            # dev 양수 군집이 없으면 최선 1개(음수여도) 사용
            bestc = None
            for c in range(8):
                m = dev & (lab_km == c) & np.isfinite(full)
                if m.sum() < 100:
                    continue
                e1 = first_per_ep(ep, m); v = full[e1]
                if len(v) >= 50 and (bestc is None or v.mean() > bestc[1]):
                    bestc = (c, float(v.mean()))
            if bestc is None:
                continue
            sel_cl = [bestc[0]]; devnets = [bestc[1]]
        ordr = np.argsort(-np.array(devnets))[:4]
        cl = [sel_cl[i] for i in ordr]
        mask = np.isin(lab_km, cl)
        d = dev_eval(mask)
        if d is None:
            continue
        if best_km is None or d["dev_net_ep"] > best_km[0]:
            best_km = (d["dev_net_ep"], exname, spec, mask, d, cl)
    if best_km:
        picks.append(("kmeans", f"KMeans궤적군집_{best_km[5]}", {"clusters": best_km[5]},
                      best_km[3], best_km[4], 8 * 16))

    # ---------- 선택 구성 OOS 1회 ----------
    for g, name, params, mask, d, ntr in picks:
        r = oos_eval(mask, d["spec"], name, d)
        r["group"] = g
        r["group_name"] = GRP.get(g, MLNAME.get(g, g))
        r["params"] = params
        r["trials"] = ntr
        res["strategies"].append(r)

    # ---------- 기준선 ----------
    bd = dev_eval(np.ones(n, bool))
    if bd:
        r = oos_eval(np.ones(n, bool), bd["spec"], "BASELINE_전신호", bd)
        r["group"] = "base"; r["group_name"] = "기준선(무조건 매수)"
        r["params"] = {"note": "모든 판단"}; r["trials"] = 16
        res["baseline"] = r

    if STASH:
        names = list(STASH)
        flat = {}
        for nm in names:
            d = STASH[nm]
            for k, v in d.items():
                flat[f"{nm}||{k}"] = v
        flat["__names__"] = np.array(names)
        np.savez_compressed(PRE + f"{mkt.lower()}_trades{SUF}.npz", **flat)
    json.dump(res, open(PRE + f"{mkt.lower()}_result{SUF}.json", "w"), ensure_ascii=False, indent=1)
    print(mkt, "done", round(time.time() - t0, 1), flush=True)
    for s in res["strategies"]:
        e = s["oos"]["ep"]
        print(f"  {s['name']:24s} {s['dev']['exit']:16s} dev {s['dev']['dev_net_ep']:+.3f} "
              f"oos {e.get('mean', float('nan')):+.3f} n={e.get('n', 0):5d} ci={e.get('ci_ep')} "
              f"fifo {s['oos']['fifo'].get('mean')}")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else "all")
