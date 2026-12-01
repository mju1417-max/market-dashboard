#!/usr/bin/env python3
"""P119 — 2차 검증: 개발 전용 후보 선택 → OOS 정밀 평가(에피소드 중복제거·5슬롯·비용민감도).

게이트(전부 충족해야 PASS)
 G1 비용차감 평균 > 0 (OOS, 에피소드 중복제거 기준)
 G2 OOS 일블록 95% CI 하한 > 0
 G3 상위 5일 제외 후 평균 > 0
 G4 5슬롯 포트폴리오 OOS 순수익 > 0
 G5 미래봉 불변성 PASS (invariance.py에서 시장 단위 확인)
"""
import json
import re
import sqlite3
import sys

import numpy as np

import lib119 as L


def parse_cond(label):
    mm = re.match(r"^([a-z0-9_]+)(<=|>=)(-?[0-9.eE+]+)$", label.strip())
    if not mm:
        return None
    return mm.group(1), mm.group(2), float(mm.group(3))


def mask_label(F, label):
    c = parse_cond(label)
    if c is None:
        return None
    feat, op, thr = c
    x = F[:, L.FI[feat]]
    m = (x <= thr) if op == "<=" else (x >= thr)
    return m & np.isfinite(x)


def rule_mask(F, rule):
    m = None
    for part in rule.split("&"):
        mm = mask_label(F, part.strip())
        if mm is None:
            return None
        m = mm if m is None else (m & mm)
    return m


def split(ts):
    t0, t1 = ts.min(), ts.max()
    cut = t0 + 0.65 * (t1 - t0)
    dev = ts < (cut - 72 * 3600)
    oos = ts >= cut
    dm = ts[dev]
    mid = dm.min() + 0.5 * (dm.max() - dm.min())
    return dict(cut=int(cut), dev=dev, dev1=dev & (ts < mid), dev2=dev & (ts >= mid), oos=oos,
                t0=int(t0), t1=int(t1), mid=int(mid))


def episodes(idx, sym, ts, H):
    """종목별로 H시간 안 중복 신호를 첫 신호만 남긴다."""
    keep = []
    for s in np.unique(sym[idx]):
        ii = idx[sym[idx] == s]
        ii = ii[np.argsort(ts[ii])]
        last = -10 ** 18
        for i in ii:
            if ts[i] - last >= H * 3600:
                keep.append(i); last = ts[i]
    return np.array(sorted(keep), np.int64)


def portfolio(net, entry_ts, exit_ts, slots=5, capital_per=1.0 / 5):
    """5슬롯 FIFO 모의계좌: 슬롯이 비면 진입, 각 슬롯 자본 20% (복리)."""
    order = np.argsort(entry_ts)
    free = np.full(slots, -10 ** 18, np.int64)
    equity = 1.0
    peak = 1.0
    mdd = 0.0
    taken = 0
    curve = []
    for i in order:
        f = int(np.argmin(free))
        if free[f] <= entry_ts[i]:
            equity *= (1 + capital_per * net[i])
            free[f] = exit_ts[i]
            taken += 1
            peak = max(peak, equity)
            mdd = min(mdd, equity / peak - 1)
            curve.append((int(entry_ts[i]), equity))
    return dict(trades=taken, final=float(equity), ret=float(equity - 1), mdd=float(mdd))


def main(market, topk=25):
    con = sqlite3.connect(f"file:{L.DB}?mode=ro", uri=True)
    d = L.load(market, "1h", con)
    con.close()
    z = np.load(f"{L.BASE}feat_{market}.npz", mmap_mode="r")
    F = np.asarray(z["F"]); ts = np.asarray(z["ts"]); sym = np.asarray(z["sym"])
    valid = np.asarray(z["valid"], bool)
    sp = split(ts)
    cost = L.COST[market]
    mine = json.load(open(f"{L.BASE}mine_{market}.json"))
    rows = mine["rules"]["singles"] + mine["rules"]["pairs"]

    cand = []
    for row in rows:
        lab = row["rule"]
        parts = [p.strip() for p in lab.split("&")]
        if len(parts) > 2 or any(parse_cond(p) is None for p in parts):
            continue
        dv = [(k, v) for k, v in row.items() if k != "rule" and isinstance(v, dict) and "dev1" in v
              and v["n1"] >= 100 and v["n2"] >= 100]
        if not dv:
            continue
        k, v = max(dv, key=lambda kv: min(kv[1]["dev1"], kv[1]["dev2"]))
        H = int(k.split("_")[0][1:]); TP = int(k.split("_")[1][2:])
        if min(v["dev1"], v["dev2"]) <= 0:
            continue
        cand.append(dict(rule=lab, H=H, TP=TP, dev1=v["dev1"], dev2=v["dev2"],
                         n1=v["n1"], n2=v["n2"], score=min(v["dev1"], v["dev2"])))
    cand.sort(key=lambda c: -c["score"])
    seen = set(); uniq = []
    for c in cand:
        if c["rule"] in seen:
            continue
        seen.add(c["rule"]); uniq.append(c)
    cand = uniq[:topk]

    out = []
    for c in cand:
        m = rule_mask(F, c["rule"])
        if m is None:
            continue
        row = dict(c)
        for (H, TP, SL) in [(c["H"], c["TP"], None), (c["H"], c["TP"], 3), (c["H"], c["TP"], 5),
                            (24, 5, None), (24, 3, None), (48, 5, None), (72, 5, None), (6, 3, None)]:
            key = f"H{H}_TP{TP}_SL{SL}"
            res = {}
            for nm, msk in [("dev", sp["dev"]), ("oos", sp["oos"])]:
                idx_all = np.flatnonzero(m & msk & valid)
                idx_ep = episodes(idx_all, sym, ts, H)
                net, ex, ets = L.exact(idx_ep, d, H, TP, SL, cost)
                s = L.summarize(net, ts[idx_ep])
                s["portfolio"] = portfolio(net, ts[idx_ep], ets) if len(net) > 5 else None
                s["n_raw"] = int(len(idx_all))
                res[nm] = s
            row[key] = res
        main_key = f"H{c['H']}_TP{c['TP']}_SLNone"
        mo = row[main_key]["oos"]; md = row[main_key]["dev"]
        gates = dict(
            G1_oos_mean=bool(mo.get("mean") is not None and mo["mean"] > 0),
            G2_ci_lo=bool(mo.get("ci_lo") is not None and mo.get("mean") is not None and mo["ci_lo"] > 0),
            G3_top5=bool(mo.get("mean_ex_top5") is not None and mo["mean_ex_top5"] > 0),
            G4_portfolio=bool(mo.get("portfolio") and mo["portfolio"]["ret"] > 0),
            G5_invariance=None,
        )
        row["gates"] = gates
        row["pass4"] = all(v for k, v in gates.items() if k != "G5_invariance")
        out.append(row)

    res = dict(market=market, cost=cost, grid_note="1봉=1거래시간, 청산은 벽시계 H시간 이내 봉",
               split={k: (int(v.sum()) if hasattr(v, "sum") else v) for k, v in sp.items()},
               n_candidates=len(cand), candidates=out)
    json.dump(res, open(f"{L.BASE}validate2_{market}.json", "w"), ensure_ascii=False)
    print(f"{market}: cand {len(cand)} pass4 {sum(1 for o in out if o['pass4'])}", flush=True)
    for o in out:
        k = f"H{o['H']}_TP{o['TP']}_SLNone"
        mo = o[k]["oos"]; po = o[k]["oos"].get("portfolio") or {}
        print(f"  {'PASS' if o['pass4'] else '----'} {o['rule'][:70]} H{o['H']}TP{o['TP']} "
              f"dev {o['dev1']:+.3f}/{o['dev2']:+.3f} oos {mo.get('mean',float('nan')):+.3f} "
              f"CI[{mo.get('ci_lo',0):+.3f},{mo.get('ci_hi',0):+.3f}] n{mo.get('n')} ex5 {mo.get('mean_ex_top5',0):+.3f} "
              f"PF {mo.get('pf')} port {po.get('ret',0):+.1%} mdd {po.get('mdd',0):+.1%} tr{po.get('trades')}", flush=True)


if __name__ == "__main__":
    for m in (sys.argv[1:] or ["US"]):
        main(m)
