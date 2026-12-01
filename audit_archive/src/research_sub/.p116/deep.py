#!/usr/bin/env python3
"""P116 6단계 — 후보 심층 게이트: 에피소드 중복제거·일 CI·상위3/상위5일 제외·3슬롯 FIFO·
트레일 변형·비용 민감도·엄격 체결·승률. 미래참조 없음."""
import numpy as np, json, sys
sys.path.insert(0, "<WORKSPACE>/research/.p116")
import analyze as A
import lib116 as L

P116 = "<WORKSPACE>/research/.p116/"
HS = A.HS
FN = A.FN
FI = A.FI


def bars_paths(mkt):
    import functools
    z = np.load(P116 + f"{mkt}_15m.npz")
    sym = z["sym"]
    st, en = L.seg_bounds(sym)
    return {int(sym[a]): (a, b) for a, b in zip(st, en)}, z


def mask_of(F, rules):
    m = np.ones(len(F), bool)
    for f, q, d in rules:
        x = F[:, FI[f]]
        m &= (x <= q) if d == "le" else (x >= q)
    return m


def evaluate(mkt, H, tp, rules, slots=3, budget=10, cost=None, strict=False):
    hn = A.hn_of(H)
    d, g, ex, ok = A.prep(mkt, H, tp)
    F, sym, ts, day = d["F"], d["sym"], d["ts"], d["day"]
    cash = A.COST[mkt] if cost is None else cost
    m = mask_of(F, rules) & ok
    idx_ep = A.ep_first(m, sym, ts, H)
    dev = d["is_dev"]; oos = ~d["is_dev"]
    out = dict(mkt=mkt, H=hn, tp=tp, rules=rules, cost=cash,
               n_signals=int(m.sum()), n_ep=len(idx_ep))
    for tag, sel in (("dev", dev), ("oos", oos), ("all", np.ones(len(F), bool))):
        ii = idx_ep[sel[idx_ep]]
        if len(ii) == 0:
            out[tag] = {"n": 0}
            continue
        v = g[ii] if cost is None else A.policy(d[hn], H, tp) [ii] - cash
        v = np.where(np.isfinite(v), v, np.nan)
        ii2 = ii[np.isfinite(v)]
        v = v[np.isfinite(v)]
        st = A.stats(v, day[ii2], sym[ii2], ts[ii2], H)
        st["win"] = round(float((v > 0).mean()), 3)
        st["tprate"] = round(float((A.policy(d[hn], H, tp)[ii2] > 0).mean()), 3)
        stx = A.stats(ex[ii2], day[ii2])
        st["ex_mean"] = stx["mean"]
        out[tag] = st
    # FIFO 실집행 (OOS, 3슬롯, 일 예산, 보유 H, 종목 쿨다운 H)
    tr = L.fifo(sym, day, ts, m & oos, hold_sec=H, budget=budget, slots=slots, cooldown=H)
    if len(tr):
        gpol = A.policy(d[hn], H, tp) - cash
        v = gpol[tr]
        okv = np.isfinite(v)
        v = v[okv]; tr = tr[okv]
        st = A.stats(v, day[tr], sym[tr], ts[tr], H)
        st["win"] = round(float((v > 0).mean()), 3)
        stx = A.stats(ex[tr], day[tr])
        st["ex_mean"] = stx["mean"]
        st["trades"] = [[str(int(x)), str(int(y)), round(float(z), 3)] for x, y, z in zip(day[tr], sym[tr], v)]
        out["fifo_oos"] = st
    else:
        out["fifo_oos"] = {"n": 0}
    # 비용 민감도
    sen = {}
    for c in (0.2, 0.6, 1.0, 1.5):
        v = np.where(np.isfinite(g), g, np.nan) - (c - cash)
        ii = idx_ep[oos[idx_ep]]
        sen[str(c)] = round(float(np.nanmean(v[ii])), 4) if len(ii) else None
    out["cost_sens"] = sen
    return out


def trailing(mkt, H, tp, rules, trail, slots=3, budget=10, cost=None):
    """3슬롯 FIFO 집행분에 대해 트레일 청산을 실제 경로로 재생."""
    hn = A.hn_of(H)
    d, g, ex, ok = A.prep(mkt, H, tp)
    F, sym, ts, day = d["F"], d["sym"], d["ts"], d["day"]
    cash = A.COST[mkt] if cost is None else cost
    m = mask_of(F, rules) & ok
    oos = ~d["is_dev"]
    tr = L.fifo(sym, day, ts, m & oos, hold_sec=H, budget=budget, slots=slots, cooldown=H)
    if len(tr) == 0:
        return {"n": 0}
    seg, z = bars_paths(mkt)
    bo, bh, bl, bc, bt = z["o"], z["h"], z["l"], z["c"], z["ts"]
    vals = []
    W = H // 900
    for i in tr:
        a, b = seg[int(sym[i])]
        j = a + int(np.searchsorted(bt[a:b], ts[i]))
        j = min(j, b - 1)
        if j + 1 >= b:
            vals.append(np.nan); continue
        entry = float(bo[j + 1])
        if entry <= 0:
            vals.append(np.nan); continue
        k1 = j + 2; k2 = min(b, j + 1 + W + 1)
        tsec = bt[k1:k2]
        keep = (tsec - ts[i]) <= H
        if keep.sum() == 0:
            vals.append(np.nan); continue
        O = bo[k1:k2][keep]; Hh = bh[k1:k2][keep]; Ll = bl[k1:k2][keep]; Cc = bc[k1:k2][keep]
        run = entry; res = (Cc[-1] / entry - 1) * 100; code = 2
        for k in range(len(Cc)):
            if Hh[k] >= entry * (1 + tp / 100):
                res = tp; code = 0; break
            sl = run * (1 - trail / 100)
            if Ll[k] <= sl:
                res = (min(sl, O[k]) / entry - 1) * 100; code = 1; break
            run = max(run, Hh[k])
        vals.append(res - cash)
    v = np.array(vals)
    okv = np.isfinite(v)
    v = v[okv]
    st = A.stats(v, day[tr[okv]], sym[tr[okv]], ts[tr[okv]], H)
    st["win"] = round(float((v > 0).mean()), 3)
    st["exit_mix"] = "trail"
    return st


if __name__ == "__main__":
    specs = json.load(open(sys.argv[1]))
    res = []
    for sp in specs:
        H = HS[sp["H"]]
        r = evaluate(sp["mkt"], H, sp["tp"], [tuple(x) for x in sp["rules"]])
        r["id"] = sp.get("id")
        tr = {}
        for tv in (3, 5):
            tr[f"trail{tv}"] = trailing(sp["mkt"], H, sp["tp"], [tuple(x) for x in sp["rules"]], tv)
        r["trail"] = tr
        res.append(r)
        print(r["id"], r["mkt"], r["H"], "tp", r["tp"], "oos n", r.get("oos", {}).get("n"),
              "mean", r.get("oos", {}).get("mean"), "win", r.get("oos", {}).get("win"),
              "ci", r.get("oos", {}).get("ci_day"), "fifo", r.get("fifo_oos", {}).get("n"),
              r.get("fifo_oos", {}).get("mean"), flush=True)
    json.dump(res, open(P116 + "deep_" + sys.argv[2] + ".json", "w"), ensure_ascii=False, indent=1)
