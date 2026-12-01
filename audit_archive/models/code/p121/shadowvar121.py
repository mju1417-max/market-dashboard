#!/usr/bin/env python3
"""P121 Shadow 설계 선택용 실측 — '일별 횡단면 상위 1%'를 실시간으로 구현하는 세 가지 방식 비교.

A(연구 규격 그대로)      : 하루 전체 봉을 모아 상위 1% → 신호봉 다음 봉 시가 진입(같은 날).
C(일 마감 확정 + 지연진입): A와 같은 신호 집합 → 다음 거래일 첫 봉 시가 진입(= 확정 직후 다음 봉).
B(봉 마감 누적 순위)      : 각 봉 마감 시점에 '그날 지금까지' 봉들로 백분위 → 상위 1% → 다음 봉 시가.
E(과거 20일 분포 문턱)     : 그날 봉 점수를 '직전 20거래일 점수 분포'의 99백분위와 비교 → 다음 봉 시가.

청산은 모두 TP+10% 지정가 · 손절 없음 · 72시간(신호봉 기준 / C·D는 진입봉 기준) 종가, 비용 0.15%.
출력: research/.p121/shadowvar121.json
"""
import json
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p121")
import lib121 as Q  # noqa: E402
import lib120 as P  # noqa: E402
import lib119 as L19  # noqa: E402

OUT = Q.BASE + "shadowvar121.json"


def replay(idx, entry_idx, d, H, TP, cost):
    """신호 idx(전역) → entry_idx(전역, 같은 종목의 진입봉) 경로 재생.
    진입=entry_idx 시가, TP=+TP 지정가(봉 고가 도달 시 max(시,목표)), 손절 없음,
    청산=entry_idx 시각 + H시간을 품은 봉의 종가. 반환 (net, exit_idx)."""
    sym, ts, o, h, l, c = d["sym"], d["ts"], d["o"], d["h"], d["l"], d["c"]
    n = len(c)
    out = np.full(len(idx), np.nan)
    ex = np.zeros(len(idx), np.int64)
    for s in np.unique(sym[idx]):
        base_arr = np.flatnonzero(sym == s)
        base, end = base_arr[0], base_arr[-1] + 1
        sel = np.flatnonzero(sym[idx] == s)
        ii, jj = idx[sel], entry_idx[sel]
        ok = (jj < end) & (jj > ii)
        e = np.full(len(ii), np.nan)
        e[ok] = o[jj[ok]]
        # 마감 = 진입봉 시각 + H시간을 품은 봉
        dl = ts[jj] + H * 3600
        exj = np.searchsorted(ts[base:end], dl, side="right") - 1 + base
        exj = np.clip(np.where(ok, exj, jj), 0, end - 1)
        tgt = e * (1 + TP)
        done = np.zeros(len(ii), bool)
        px = np.full(len(ii), np.nan)
        jx = np.zeros(len(ii), np.int64)
        # 진입봉부터 만기봉까지 순회
        maxk = int((exj - jj).max()) if len(ii) else 0
        for k in range(0, maxk + 1):
            act = ok & ~done & ((jj + k) <= exj)
            if not act.any():
                break
            j = jj[act] + k
            hit = h[j] >= tgt[act]
            fill = np.where(o[j] > tgt[act], o[j], tgt[act])
            sub = np.flatnonzero(act)[hit]
            px[sub] = fill[hit]
            jx[sub] = j[hit]
            done[sub] = True
        rem = np.flatnonzero(ok & ~done)
        if rem.size:
            j = exj[rem]
            px[rem] = c[j]
            jx[rem] = j
        out[sel] = px / e - 1 - cost
        ex[sel] = jx
    return out, ex


def next_bar_idx(idx, d):
    """신호봉의 같은 종목 다음 봉(전역 인덱스). 없으면 -1."""
    sym = d["sym"]
    nxt = np.full(len(idx), -1, np.int64)
    for s in np.unique(sym[idx]):
        base_arr = np.flatnonzero(sym == s)
        base, end = base_arr[0], base_arr[-1] + 1
        sel = np.flatnonzero(sym[idx] == s)
        nxt[sel] = np.where(idx[sel] + 1 < end, idx[sel] + 1, -1)
    return nxt


def next_day_first_idx(idx, d, day):
    """신호봉 다음 거래일의 그 종목 첫 봉(전역 인덱스)."""
    sym, ts = d["sym"], d["ts"]
    out = np.full(len(idx), -1, np.int64)
    for s in np.unique(sym[idx]):
        base_arr = np.flatnonzero(sym == s)
        base, end = base_arr[0], base_arr[-1] + 1
        sel = np.flatnonzero(sym[idx] == s)
        ii = idx[sel]
        sd = day[ii]
        tsub = ts[base:end]
        dsub = (tsub // 86400)
        for t, i, dd in zip(sel, ii, sd):
            # 그 종목의 다음 날짜 첫 봉
            pos = np.searchsorted(dsub, dd, side="right")
            out[t] = base + pos if pos < len(dsub) else -1
    return out


def dayrls(idx, entry_idx, d, day, H, TP, cost):
    net, ex = replay(idx, entry_idx, d, H, TP, cost)
    ok = ~np.isnan(net)
    return dict(idx=idx[ok], net=net[ok], exit_idx=ex[ok], day=day[idx[ok]])


def stat(net, key, ctx=None, r=None, top_k=5):
    s = P.summ(net, key)
    if r is not None and s.get("n", 0) > 5:
        days = np.unique(np.r_[r["day"], ctx["d"]["ts"][r["exit_idx"]] // 86400])
        liq = np.nan_to_num(ctx["d"]["F"][r["idx"], ctx["d"]["feats"].index("d_liq20")], nan=0.0)
        s["portfolio"] = P.portfolio5(r["day"], ctx["d"]["ts"][r["exit_idx"]] // 86400,
                                      r["net"], liq, days=days)
    return s


def slim(s):
    return dict(n=s.get("n"), mean=s.get("mean"), ci_lo=s.get("ci_lo"), ci_hi=s.get("ci_hi"),
                win=s.get("win_rate"), ex5=s.get("mean_ex_top5"), days=s.get("days"),
                per_day=s.get("per_day"), pf=s.get("pf"),
                portfolio=(s.get("portfolio") or {}).get("ret"),
                mdd=(s.get("portfolio") or {}).get("mdd"))


def rank_upto(day, ts, sc, valid, min_n=20, pct=0.99):
    """그날 '지금까지' 봉들(같은 day, ts' <= ts) 안에서의 백분위 — 봉 마감 시점 누적 순위."""
    out = np.full(len(sc), np.nan, np.float32)
    o = np.argsort(ts, kind="stable")          # ts 오름차순 = (day, 시각) 오름차순
    dsub, tsub = day[o], ts[o]
    bnd = np.r_[0, np.flatnonzero((np.diff(dsub) != 0)) + 1, len(dsub)]
    for a, b in zip(bnd[:-1], bnd[1:]):
        sl = o[a:b]
        sts = ts[sl]
        order = np.argsort(sts, kind="stable")
        sl, sts = sl[order], sts[order]
        ub = np.r_[0, np.flatnonzero(np.diff(sts) != 0) + 1, len(sts)]
        for k in range(len(ub) - 1):
            a2, b2 = ub[k], ub[k + 1]
            sofar = sl[:b2]
            sofar = sofar[valid[sofar] & np.isfinite(sc[sofar])]
            incur = sl[a2:b2]
            if len(sofar) < min_n:
                continue
            sv = sc[sofar]
            x = sc[incur]
            okx = np.isfinite(x)
            if not okx.any():
                continue
            r = np.searchsorted(np.sort(sv), x[okx], side="left") + np.searchsorted(
                np.sort(sv), x[okx], side="right") - 1
            out[incur[okx]] = (r / 2.0) / max(len(sv) - 1, 1)
    return out


def main():
    ctx = Q.prep()
    d, base, fill, day, ts = ctx["d"], ctx["base"], ctx["fill"], ctx["day"], ctx["ts"]
    sc = np.load(Q.BASE + "wf121_US.npz")["alpha4810"]
    meta = json.load(open(Q.BASE + "wf121_US.json"))
    split = meta["split_day"]
    dev, oos = day < split, day >= split
    H, TP, cost = 72, 0.10, ctx["cost"]
    res = dict(split_day=int(split), cost=cost, note="wf121 점수(블록별 WF) 기준 · 창 없음")

    v = base & np.isfinite(sc)
    # ---- A: 하루 전체 상위 1% (연구 규격)
    rA = Q.rank_by(day, sc, v)
    mA = base & fill & np.isfinite(rA) & (rA >= 0.99)
    idxA = np.flatnonzero(mA)
    idxA = P.episodes(idxA, d["sym"], d["ts"], H)
    # A 경로
    jA = next_bar_idx(idxA, d)
    keep = jA > 0
    idxA, jA = idxA[keep], jA[keep]
    netA, exA = replay(idxA, jA, d, H, TP, cost)
    ok = ~np.isnan(netA)
    rA_ = dict(idx=idxA[ok], net=netA[ok], exit_idx=exA[ok], day=day[idxA[ok]])
    for nm, msk in (("dev", dev[rA_["idx"]]), ("oos", oos[rA_["idx"]])):
        sel = np.asarray(msk, bool)
        res[f"A_{nm}"] = slim(stat(rA_["net"][sel], rA_["day"][sel],
                                   ctx, dict(idx=rA_["idx"][sel], net=rA_["net"][sel],
                                             exit_idx=rA_["exit_idx"][sel], day=rA_["day"][sel])))
    print("A", json.dumps(res["A_oos"], ensure_ascii=False), flush=True)

    # ---- C: 같은 신호 집합, 다음 거래일 첫 봉 시가 진입
    jC = next_day_first_idx(idxA, d, day)
    keepC = jC > 0
    netC, exC = replay(idxA[keepC], jC[keepC], d, H, TP, cost)
    okc = ~np.isnan(netC)
    rC = dict(idx=idxA[keepC][okc], net=netC[okc], exit_idx=exC[okc], day=day[idxA[keepC][okc]])
    for nm, msk in (("dev", dev[rC["idx"]]), ("oos", oos[rC["idx"]])):
        res[f"C_{nm}"] = slim(stat(rC["net"][msk], rC["day"][msk], ctx,
                                   dict(idx=rC["idx"][msk], net=rC["net"][msk],
                                        exit_idx=rC["exit_idx"][msk], day=rC["day"][msk])))
    print("C", json.dumps(res["C_oos"], ensure_ascii=False), flush=True)

    # ---- B: 봉 마감 누적 순위
    rB = rank_upto(day, ts, sc, v)
    mB = base & fill & np.isfinite(rB) & (rB >= 0.99)
    idxB = np.flatnonzero(mB)
    idxB = P.episodes(idxB, d["sym"], d["ts"], H)
    jB = next_bar_idx(idxB, d)
    keepB = jB > 0
    netB, exB = replay(idxB[keepB], jB[keepB], d, H, TP, cost)
    okb = ~np.isnan(netB)
    netB, idxBb, exB = netB[okb], idxB[keepB][okb], exB[okb]
    dB = day[idxBb]
    res["B_n_per_day"] = float(len(idxB) / max(len(np.unique(day[idxB])), 1))
    for nm, msk in (("dev", dev[idxBb]), ("oos", oos[idxBb])):
        res[f"B_{nm}"] = slim(stat(netB[msk], dB[msk], ctx,
                                   dict(idx=idxBb[msk], net=netB[msk], exit_idx=exB[msk], day=dB[msk])))
    print("B", json.dumps(res["B_oos"], ensure_ascii=False), "perday", res["B_n_per_day"], flush=True)

    # ---- E: 직전 20거래일 점수 분포 99백분위 문턱(봉 마감 시점, 인과)
    rE = np.full(len(sc), np.nan, np.float32)
    udays = np.unique(day)
    for k, dd in enumerate(udays):
        if k < 20:
            continue
        prev = np.isin(day, udays[k - 20:k])
        pv = sc[prev & v]
        if len(pv) < 2000:
            continue
        th = np.nanpercentile(pv, 99)
        cur = day == dd
        rE[cur] = np.where(np.isfinite(sc[cur]), (sc[cur] >= th).astype(np.float32), np.nan)
    mE = base & fill & np.isfinite(rE) & (rE > 0.5)
    idxE = np.flatnonzero(mE)
    idxE = P.episodes(idxE, d["sym"], d["ts"], H)
    jE = next_bar_idx(idxE, d)
    keepE = jE > 0
    netE, exE = replay(idxE[keepE], jE[keepE], d, H, TP, cost)
    oke = ~np.isnan(netE)
    netE, idxE2, exE = netE[oke], idxE[keepE][oke], exE[oke]
    dE = day[idxE2]
    for nm, msk in (("dev", dev[idxE2]), ("oos", oos[idxE2])):
        res[f"E_{nm}"] = slim(stat(netE[msk], dE[msk], ctx,
                                   dict(idx=idxE2[msk], net=netE[msk], exit_idx=exE[msk], day=dE[msk])))
    print("E", json.dumps(res["E_oos"], ensure_ascii=False), flush=True)

    json.dump(res, open(OUT, "w"), ensure_ascii=False, indent=1, default=float)
    print("wrote", OUT)


if __name__ == "__main__":
    main()
