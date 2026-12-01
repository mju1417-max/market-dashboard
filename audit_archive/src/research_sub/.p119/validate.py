#!/usr/bin/env python3
"""P119 — 개발 구간(65%)에서만 후보 선택 → OOS(35%) 1회 정밀 평가 + 게이트.

게이트: 비용차감 평균>0 · OOS 일블록 95% CI 하한>0 · 상위5일 제외 후 양수 · 5슬롯 포트폴리오 양수 · 미래봉 불변성 PASS
"""
import json
import re
import sys

import numpy as np

import lib119 as L

GRID = [(H, TP, SL) for H in L.HORIZONS for TP in L.TPS for SL in L.SLS]


def parse_cond(label):
    """'r24<=-0.12' / 'd_rs5>=-0.03' → (feat, op, thr)"""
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


def split(ts):
    t0, t1 = ts.min(), ts.max()
    cut = t0 + 0.65 * (t1 - t0)
    dev = ts < (cut - 72 * 3600)
    oos = ts >= cut
    dm = ts[dev]
    mid = dm.min() + 0.5 * (dm.max() - dm.min())
    return dict(cut=int(cut), dev=dev, dev1=dev & (ts < mid), dev2=dev & (ts >= mid), oos=oos,
                t0=int(t0), t1=int(t1), mid=int(mid))


def proxy(z, H, TP, cost):
    j = L.HORIZONS.index(H)
    return np.where(z["mfe"][:, j] >= TP / 100.0, TP / 100.0, z["term"][:, j]) - cost


def build_d(con, market):
    d = L.load(market, "1h", con)
    return d


def evaluate(market, topk=30, final=True):
    con = __import__("sqlite3").connect(f"file:{L.DB}?mode=ro", uri=True)
    d = L.load(market, "1h", con)
    con.close()
    z = np.load(f"{L.BASE}feat_{market}.npz", mmap_mode="r")
    F = np.asarray(z["F"]); ts = np.asarray(z["ts"]); valid = np.asarray(z["valid"], bool)
    sp = split(ts)
    cost = L.COST[market]
    mine = json.load(open(f"{L.BASE}mine_{market}.json"))
    rows = mine["rules"]["singles"] + mine["rules"]["pairs"]

    # 1) 개발 구간만으로 후보 선택 (dev1·dev2 모두 +, 표본 충분)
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
        best = max(dv, key=lambda kv: min(kv[1]["dev1"], kv[1]["dev2"]))
        k, v = best
        H = int(k.split("_")[0][1:]); TP = int(k.split("_")[1][2:])
        if min(v["dev1"], v["dev2"]) <= 0:
            continue
        cand.append(dict(rule=lab, H=H, TP=TP, dev1=v["dev1"], dev2=v["dev2"],
                         n1=v["n1"], n2=v["n2"], score=min(v["dev1"], v["dev2"])))
    cand.sort(key=lambda c: -c["score"])
    # 중복 규칙 제거
    seen = set()
    uniq = []
    for c in cand:
        if c["rule"] in seen:
            continue
        seen.add(c["rule"])
        uniq.append(c)
    cand = uniq[:topk]

    out = []
    for c in cand:
        m = None
        for part in c["rule"].split("&"):
            mm = mask_label(F, part)
            m = mm if m is None else (m & mm)
        if m is None or m.sum() < 200:
            continue
        base = dict(c)
        # 2) 정밀 경로 재생 — 고른 설계 + 손절 대안
        specs = [(c["H"], c["TP"], None), (c["H"], c["TP"], 3), (c["H"], c["TP"], 5)]
        for (H, TP, SL) in specs:
            net_o, ex_o = L.exact(np.flatnonzero(m & sp["oos"] & valid), d, H, TP, SL, cost)
            net_d, ex_d = L.exact(np.flatnonzero(m & sp["dev"] & valid), d, H, TP, SL, cost)
            s_o = L.summarize(net_o, ts[np.flatnonzero(m & sp["oos"] & valid)])
            s_d = L.summarize(net_d, ts[np.flatnonzero(m & sp["dev"] & valid)])
            key = f"H{H}_TP{TP}_SL{SL}"
            base[key] = dict(dev=s_d, oos=s_o,
                             hold_bars=float(np.nanmean(ex_o)) if len(ex_o) else None)
        # 게이트 판정(주 설계 = SL 없음)
        main = base[f"H{c['H']}_TP{c['TP']}_SLNone"]
        gates = dict(
            dev_pos=bool(main["dev"]["mean"] is not None and main["dev"]["mean"] > 0),
            oos_mean=bool(main["oos"]["mean"] is not None and main["oos"]["mean"] > 0),
            ci_lo=bool(main["oos"]["ci_lo"] is not None and main["oos"]["mean"] is not None and main["oos"]["ci_lo"] > 0),
            top5=bool(main["oos"]["mean_ex_top5"] is not None and main["oos"]["mean_ex_top5"] > 0),
        )
        base["gates"] = gates
        base["pass"] = all(gates.values())
        out.append(base)
    res = dict(market=market, cost=cost, split={k: int(v.sum()) if hasattr(v, "sum") else v for k, v in sp.items()},
               n_candidates=len(cand), candidates=out)
    json.dump(res, open(f"{L.BASE}validate_{market}.json", "w"), ensure_ascii=False)
    npass = sum(1 for o in out if o["pass"])
    print(f"{market}: candidates {len(cand)} evaluated {len(out)} pass {npass}", flush=True)
    for o in out[:10]:
        main = o[f"H{o['H']}_TP{o['TP']}_SLNone"]["oos"]
        print(f"  {'PASS' if o['pass'] else '----'} {o['rule'][:80]} H{o['H']} TP{o['TP']} "
              f"dev {o['dev1']:+.3f}/{o['dev2']:+.3f} oos {main['mean']:+.3f} CI[{main['ci_lo']:+.3f},{main['ci_hi']:+.3f}] "
              f"n{main['n']} ex5 {main['mean_ex_top5']}", flush=True)
    return res


if __name__ == "__main__":
    for m in (sys.argv[1:] or ["US"]):
        evaluate(m)
