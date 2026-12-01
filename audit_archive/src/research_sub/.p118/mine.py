#!/usr/bin/env python3
"""P118 3단계 — 일봉 중기(2~10일) 스윙 공식 발굴.

구조
 - 구간: dev(전반 65%) = dev1(전반 절반) + dev2(후반 절반) / oos(후반 35%, 15일 엠바고)
 - 규칙 채택: dev1·dev2 모두에서 플러스인 것만 후보(국면 안정성), 점수 = min(dev1, dev2) 평균
 - OOS: 독립 구간 절대 성과 + 같은 설계 기저 대비 초과 + 상위 5일 제외 내성 + 일 블록 부트스트랩 CI
 - 비용: UP 0.45% / KR 0.25% / US 0.15% 왕복 차감
"""
import json
import sys
import time

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p118")
import lib118 as L

F = {n: i for i, n in enumerate(L.FEATS)}
DESIGNS = [
    (2, 0.05, None), (3, 0.05, None), (5, 0.05, None), (10, 0.05, None),
    (3, 0.10, None), (5, 0.10, None), (10, 0.10, None),
    (5, 0.15, None), (10, 0.15, None),
    (5, 0.05, 0.04), (10, 0.05, 0.07), (5, 0.03, None), (3, 0.03, None),
]
BEAM_DESIGNS = [(3, 0.05, None), (5, 0.05, None), (10, 0.05, None),
                (5, 0.10, None), (10, 0.10, None), (10, 0.15, None)]


def thin(mask, exit_k, sym, day):
    """같은 종목 보유 중 중복 진입 제거(실전 자본 회전)."""
    idx = np.flatnonzero(mask)
    out = np.zeros(len(mask), bool)
    free = {}
    n = len(day)
    for i in idx:
        s = sym[i]
        if day[i] < free.get(s, -1):
            continue
        out[i] = True
        k = int(exit_k[i]) if np.isfinite(exit_k[i]) else 0
        j = i + max(k, 1)
        free[s] = day[j] if (j < n and sym[j] == s) else day[i]
    return out


def stats(mask, net, hit, day, exit_k=None, sym=None):
    if mask.sum() == 0:
        return dict(n=0)
    if exit_k is not None:
        mask = thin(mask, exit_k, sym, day)
    if mask.sum() == 0:
        return dict(n=0)
    return L.summarize(net[mask], net[mask], hit[mask], day[mask])


def split_masks(day, frac=0.65, embargo=15):
    ud = np.unique(day)
    split = int(ud[int(len(ud) * frac)])
    mid = int(ud[int(len(ud) * frac / 2)])
    dev = day <= split - embargo
    d1 = dev & (day <= mid)
    d2 = dev & (day > mid)
    oos = day >= split
    return dev, d1, d2, oos, split, mid


def cond_pool(Fm, dv, qs=(0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9)):
    pool = []
    for name, j in F.items():
        col = Fm[:, j]
        fin = np.isfinite(col)
        v = col[dv & fin]
        if v.size < 5000:
            continue
        for th in np.unique(np.quantile(v, qs)):
            for op in ("<=", ">="):
                m = fin & ((col <= th) if op == "<=" else (col >= th))
                if m.sum() < 400:
                    continue
                pool.append(dict(f=name, op=op, th=float(th), mask=m))
    return pool


def beam(Fm, dv, d1, d2, ov, net, day, exit_k, sym, hit, top=10, w=0.5,
         min_n_half=50, min_n_dev=250):
    """dev1·dev2 안정 규칙 합성. 점수 = min(dev1평균, dev2평균) - 0.5*se."""
    dev_idx = np.flatnonzero(dv)
    i1 = np.flatnonzero(d1)
    i2 = np.flatnonzero(d2)
    netd, net1, net2 = net[dev_idx], net[i1], net[i2]
    pool = cond_pool(Fm, dv)
    p_dev = [c["mask"][dev_idx] for c in pool]
    p_1 = [c["mask"][i1] for c in pool]
    p_2 = [c["mask"][i2] for c in pool]

    def ev(a, b, c):
        n1, n2 = int(b.sum()), int(c.sum())
        if n1 < min_n_half or n2 < min_n_half:
            return None
        x1, x2 = net1[b], net2[c]
        m1, m2 = x1.mean(), x2.mean()
        if m1 <= 0 or m2 <= 0:
            return dict(n=n1 + n2, mean=min(m1, m2), se=9, win=float((np.r_[x1, x2] > 0).mean()),
                        score=min(m1, m2) - 9, m1=float(m1), m2=float(m2), n1=n1, n2=n2)
        se = 0.5 * (x1.std(ddof=1) / np.sqrt(n1) + x2.std(ddof=1) / np.sqrt(n2))
        win = float((np.r_[x1, x2] > 0).mean())
        return dict(n=n1 + n2, mean=float(min(m1, m2)), se=float(se), win=win,
                    score=float(min(m1, m2) - w * se), m1=float(m1), m2=float(m2), n1=n1, n2=n2)

    base = []
    for i in range(len(pool)):
        r = ev(None, p_1[i], p_2[i])
        if r:
            base.append((r["score"], (i,)))
    base.sort(reverse=True)
    beams = [t[1] for t in base[:100]]
    seen = set(beams)
    levels = [list(beams)]
    for _ in range(2):
        cand = []
        for b in beams:
            used = set(b)
            fs = {pool[j]["f"] for j in b}
            for i in range(len(pool)):
                if i in used or pool[i]["f"] in fs:
                    continue
                m1 = p_1[b[0]]
                m2 = p_2[b[0]]
                for j in b[1:]:
                    m1 = m1 & p_1[j]
                    m2 = m2 & p_2[j]
                m1 = m1 & p_1[i]; m2 = m2 & p_2[i]
                r = ev(None, m1, m2)
                if r is None or r["score"] <= 0:
                    continue
                key = tuple(sorted(b + (i,)))
                if key in seen:
                    continue
                seen.add(key)
                cand.append((r["score"], key))
        cand.sort(reverse=True)
        beams = [c[1] for c in cand[:80]]
        levels.append(list(beams))
        if not beams:
            break

    cand_all = []
    for lv in levels:
        for b in lv[:25]:
            m1 = np.ones(len(i1), bool); m2 = np.ones(len(i2), bool)
            for i in b:
                m1 &= p_1[i]; m2 &= p_2[i]
            r = ev(None, m1, m2)
            if r:
                cand_all.append((r["score"], b, r))
    cand_all.sort(key=lambda t: -t[0])
    out, seen_m = [], set()
    for score, b, r in cand_all:
        if score <= 0:
            continue
        sig = tuple(sorted((pool[i]["f"], pool[i]["op"], round(pool[i]["th"], 6)) for i in b))
        if sig in seen_m:
            continue
        seen_m.add(sig)
        m = np.ones(len(net), bool)
        for i in b:
            m &= pool[i]["mask"]
        out.append(dict(conds=[dict(f=pool[i]["f"], op=pool[i]["op"], th=pool[i]["th"]) for i in b],
                        dev=r, mask=m))
        if len(out) >= top:
            break
    return out, len(pool)


def families(Fm):
    out = []
    C = lambda k: Fm[:, F[k]]
    q = {k: np.nanquantile(Fm[:, j], [0.2, 0.4, 0.6, 0.8]) for k, j in F.items()}

    def add(name, mask):
        out.append(dict(name=name, mask=mask))

    sq, rr, cm60, pos = C("sq_v5_20"), C("rng5_20"), C("c_ma60"), C("pos20")
    for a in (0.6, 0.75, 0.9):
        for b in (0.5, 0.7):
            for p in (0.4, 0.6):
                add(f"VCP_sq{a}_rr{b}_pos{p}", (sq <= a) & (rr <= b) & (cm60 >= -0.02) & (pos >= p))
    d60, vr5, r1, cm20 = C("dd60"), C("vratio5"), C("r1"), C("c_ma20")
    for a in (-0.15, -0.25, -0.35):
        for v in (1.3, 1.8):
            add(f"BOTTOM_dd{a}_v{v}", (d60 <= a) & (vr5 >= v) & (r1 > 0) & (cm20 >= -0.12))
    h60, h252 = C("hh60"), C("hh252")
    for hh in (-0.005, -0.03):
        for v in (1.2, 1.6):
            add(f"BRK60_h{hh}_v{v}", (h60 >= hh) & (vr5 >= v) & (cm20 > 0))
    add("BRK252", (h252 >= -0.01) & (vr5 >= 1.1) & (cm20 > 0))
    rs20, r3, ma = C("rs20"), C("r3"), C("ma20_ma60")
    for r in (0.05, 0.10, 0.20):
        for pb in (-0.02, -0.05):
            add(f"RS_r{r}_pull{pb}", (rs20 >= r) & (cm60 > 0) & (ma > 0) & (r3 <= pb) & (r3 >= -0.12))
    r5, d252 = C("r5"), C("dd252")
    for a in (-0.4, -0.55):
        add(f"DEEP_dd{a}_v1.5", (d252 <= a) & (r5 >= 0.03) & (vr5 >= 1.5))
    v20, vr20, up10 = C("vol20"), C("vratio20"), C("up10")
    for k, a in ((0, 0.2), (1, 0.4)):
        for v in (1.1, 1.4):
            add(f"QUIET_volq{int(a*100)}_v{v}", (v20 <= q["vol20"][k]) & (vr20 >= v) & (up10 >= 0.5) & (h60 >= -0.12))
    # 지수 국면 결합(대표 기법 + 시장 60일선 위)
    above = C("idx_ma60") > 0
    for fm in list(out):
        if fm["name"].startswith(("BRK60", "VCP", "RS_")):
            add(fm["name"] + "+IDXUP", fm["mask"] & above)
    return out


def run(mk):
    z = np.load(L.BASE + f"feat_{mk}.npz")
    Fm, E, HI, LO, CL, OP = z["F"], z["E"], z["HI"], z["LO"], z["CL"], z["OP"]
    day, sym = z["day"], z["sym"]
    cost = L.COST[mk]
    dv, d1, d2, ov, split, mid = split_masks(day)
    res = dict(market=mk, split_date=str(np.datetime64(int(split), "D")),
               dev2_start=str(np.datetime64(int(mid), "D")),
               first_kst=str(np.datetime64(int(day.min()), "D")), last_kst=str(np.datetime64(int(day.max()), "D")),
               rows=int(len(day)), dev_rows=int(dv.sum()), oos_rows=int(ov.sum()), cost=float(cost),
               designs={}, families={}, beam={}, regime={})
    print(mk, "split", res["split_date"], "dev", int(dv.sum()), "oos", int(ov.sum()), flush=True)
    for (H, TP, SL) in DESIGNS:
        gross, eks, valid, hit = L.outcomes(E, HI, LO, CL, OP, H, TP, SL)
        net = gross - cost
        key = f"H{H}_tp{int(TP*100)}_sl{int(SL*100) if SL else 0}"
        res["designs"][key] = dict(
            dev=stats(valid & dv, net, hit, day, eks, sym),
            dev1=stats(valid & d1, net, hit, day, eks, sym),
            dev2=stats(valid & d2, net, hit, day, eks, sym),
            oos=stats(valid & ov, net, hit, day, eks, sym))
        d = res["designs"][key]
        print(" ", key, "dev1", round(d["dev1"].get("mean", np.nan), 4), "dev2", round(d["dev2"].get("mean", np.nan), 4),
              "oos", round(d["oos"].get("mean", np.nan), 4), "n", d["oos"].get("n"),
              "win", round(d["oos"].get("win_rate", np.nan), 3), flush=True)

    reg = {}
    for (H, TP, SL) in BEAM_DESIGNS:
        gross, eks, valid, hit = L.outcomes(E, HI, LO, CL, OP, H, TP, SL)
        net = gross - cost
        key = f"H{H}_tp{int(TP*100)}_sl{int(SL*100) if SL else 0}"
        up = Fm[:, F["idx_ma60"]] > 0
        reg[key] = dict(above=stats(valid & up & dv, net, hit, day, eks, sym),
                        below=stats(valid & ~up & dv, net, hit, day, eks, sym),
                        above_oos=stats(valid & up & ov, net, hit, day, eks, sym),
                        below_oos=stats(valid & ~up & ov, net, hit, day, eks, sym))
    res["regime"] = reg
    print(" regime", {k: (round(v["above"].get("mean", np.nan), 4), round(v["below"].get("mean", np.nan), 4),
                          round(v["above_oos"].get("mean", np.nan), 4), round(v["below_oos"].get("mean", np.nan), 4))
                       for k, v in reg.items()}, flush=True)

    for (H, TP, SL) in BEAM_DESIGNS:
        t0 = time.time()
        gross, eks, valid, hit = L.outcomes(E, HI, LO, CL, OP, H, TP, SL)
        net = gross - cost
        key = f"H{H}_tp{int(TP*100)}_sl{int(SL*100) if SL else 0}"
        rules, npool = beam(Fm, dv & valid, d1 & valid, d2 & valid, ov & valid, net, day, eks, sym, hit)
        out = []
        for r in rules:
            m = r["mask"] & valid
            out.append(dict(conds=r["conds"], dev=r["dev"],
                            oos=stats(m & ov, net, hit, day, eks, sym)))
        res["beam"][key] = dict(pool=npool, rules=out)
        print(" beam", key, len(out), "rules", round(time.time() - t0), "s", flush=True)
        for x in out[:4]:
            print("    ", [(c["f"], c["op"], round(c["th"], 3)) for c in x["conds"]],
                  "dev", round(x["dev"].get("m1", 0), 4), round(x["dev"].get("m2", 0), 4),
                  "| oos", x["oos"].get("n"), round(x["oos"].get("mean", np.nan) if x["oos"].get("n") else np.nan, 4),
                  round(x["oos"].get("win_rate", np.nan) if x["oos"].get("n") else np.nan, 3), flush=True)

    fams = families(Fm)
    for (H, TP, SL) in BEAM_DESIGNS + [(2, 0.05, None), (5, 0.03, None), (5, 0.05, 0.04)]:
        gross, eks, valid, hit = L.outcomes(E, HI, LO, CL, OP, H, TP, SL)
        net = gross - cost
        key = f"H{H}_tp{int(TP*100)}_sl{int(SL*100) if SL else 0}"
        rows = []
        for fm in fams:
            m = fm["mask"] & valid
            d1s = stats(m & d1, net, hit, day, eks, sym)
            if d1s.get("n", 0) < 40:
                continue
            d2s = stats(m & d2, net, hit, day, eks, sym)
            if d2s.get("n", 0) < 40:
                continue
            rows.append(dict(name=fm["name"], dev1=d1s, dev2=d2s, oos=stats(m & ov, net, hit, day, eks, sym)))
        rows.sort(key=lambda x: -min(x["dev1"].get("mean", -9), x["dev2"].get("mean", -9)))
        res["families"][key] = rows
        print(" fam", key, [(x["name"], round(x["dev1"].get("mean", 0), 4), round(x["dev2"].get("mean", 0), 4),
                             x["oos"].get("n"), round(x["oos"].get("mean", 0) if x["oos"].get("n") else np.nan, 4),
                             round(x["oos"].get("win_rate", 0) if x["oos"].get("n") else np.nan, 3)) for x in rows[:3]], flush=True)

    json.dump(res, open(L.BASE + f"mine_{mk}.json", "w"), ensure_ascii=False, indent=1, default=float)
    print(mk, "saved", flush=True)
    return res


if __name__ == "__main__":
    for mk in (sys.argv[1:] or ["UP", "KR", "US"]):
        run(mk)
