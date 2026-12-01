#!/usr/bin/env python3
"""P116 10단계 — 체결 현실성: 엄격 TP체결(봉 종가 확인)·상한가 진입 배제·트레일 경로 재생."""
import numpy as np, json, sys
sys.path.insert(0, "<WORKSPACE>/research/.p116")
import analyze as A
import lib116 as L

P116 = "<WORKSPACE>/research/.p116/"
HS = A.HS


def replay(mkt, H, tp, rules, mode="strict", trail=None, slots=3, budget=10, cost=None, gap_cap=None):
    hn = A.hn_of(H)
    d, g, ex, ok = A.prep(mkt, H, tp)
    F, sym, ts, day = d["F"], d["sym"], d["ts"], d["day"]
    cash = A.COST[mkt] if cost is None else cost
    m = A.deep_mask(F, rules) if hasattr(A, "deep_mask") else None
    m = np.ones(len(F), bool)
    for f, q, dr in rules:
        x = F[:, A.FI[f]]
        m &= (x <= q) if dr == "le" else (x >= q)
    m &= ok
    oos = ~d["is_dev"]
    tr = L.fifo(sym, day, ts, m & oos, hold_sec=H, budget=budget, slots=slots, cooldown=H)
    z = np.load(P116 + f"{mkt}_15m.npz")
    bs, bo, bh, bl, bc, bt, bv = z["sym"], z["o"], z["h"], z["l"], z["c"], z["ts"], z["v"]
    st, en = L.seg_bounds(bs)
    seg = {int(bs[a]): (a, b) for a, b in zip(st, en)}
    vals, skipped = [], 0
    W = H // 900
    for i in tr:
        a, b = seg[int(sym[i])]
        j = a + int(np.searchsorted(bt[a:b], ts[i]))
        if j + 1 >= b:
            skipped += 1; continue
        entry = float(bo[j + 1])
        prev_c = float(bc[j]) if j >= a else entry
        if entry <= 0 or prev_c <= 0:
            skipped += 1; continue
        if gap_cap is not None and entry / prev_c - 1 > gap_cap:
            skipped += 1; continue
        k1 = j + 2
        k2 = min(b, j + 2 + W + 2)
        tsec = bt[k1:k2]
        keep = (tsec - ts[i]) <= H
        if keep.sum() == 0:
            skipped += 1; continue
        O = bo[k1:k2][keep].astype(float); Hh = bh[k1:k2][keep].astype(float)
        Ll = bl[k1:k2][keep].astype(float); Cc = bc[k1:k2][keep].astype(float); Vv = bv[k1:k2][keep]
        lvl = entry * (1 + tp / 100)
        run = entry; res = None
        for k in range(len(Cc)):
            if Vv[k] <= 0:
                continue
            if Hh[k] >= lvl:
                if mode == "strict" and Cc[k] < lvl:
                    res = (Cc[k] / entry - 1) * 100
                else:
                    res = tp
                break
            if trail is not None:
                sl = run * (1 - trail / 100)
                if Ll[k] <= sl:
                    res = (min(sl, O[k]) / entry - 1) * 100
                    break
            run = max(run, Hh[k])
        if res is None:
            last = np.flatnonzero(Vv > 0)
            res = ((Cc[last[-1]] if len(last) else Cc[-1]) / entry - 1) * 100
        vals.append(res - cash)
    v = np.array(vals)
    if len(v) == 0:
        return {"n": 0, "skipped": skipped}
    stt = A.stats(v, day[tr[0:len(v)]], sym[tr[0:len(v)]], ts[tr[0:len(v)]], H) if len(v) == len(tr) else {"mean": round(float(v.mean()), 3), "n": int(len(v))}
    stt["win"] = round(float((v > 0).mean()), 3)
    stt["skipped"] = skipped
    return stt


if __name__ == "__main__":
    specs = json.load(open(sys.argv[1]))
    out = []
    for sp in specs:
        H = HS[sp["H"]]
        rules = [tuple(x) for x in sp["rules"]]
        r = dict(id=sp["id"], mkt=sp["mkt"], H=sp["H"], tp=sp["tp"], rule=sp.get("rule"))
        r["optimistic"] = replay(sp["mkt"], H, sp["tp"], rules, mode="level")
        r["strict"] = replay(sp["mkt"], H, sp["tp"], rules, mode="strict")
        r["strict_noGap"] = replay(sp["mkt"], H, sp["tp"], rules, mode="strict", gap_cap=0.25)
        r["trail3_strict"] = replay(sp["mkt"], H, sp["tp"], rules, mode="strict", trail=3)
        r["trail5_strict"] = replay(sp["mkt"], H, sp["tp"], rules, mode="strict", trail=5)
        out.append(r)
        print(sp["id"], "opt", r["optimistic"].get("n"), r["optimistic"].get("mean"),
              "strict", r["strict"].get("n"), r["strict"].get("mean"),
              "strictNoGap", r["strict_noGap"].get("n"), r["strict_noGap"].get("mean"),
              "trail3", r["trail3_strict"].get("mean"), "trail5", r["trail5_strict"].get("mean"), flush=True)
    json.dump(out, open(P116 + "replay_" + sys.argv[2] + ".json", "w"), ensure_ascii=False, indent=1)
