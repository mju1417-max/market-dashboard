#!/usr/bin/env python3
"""P119 — (규칙 × 청산설계) 조합 탐색: 개발 구간에서만 선택 → OOS 1회 평가.

mine_*.json의 모든 (규칙, 지평, 목표) 조합 중 dev1·dev2가 모두 플러스인 것을 개발 점수로 정렬해
상위 N개를 골라 OOS에서 정밀 재생(에피소드·체결필터·5슬롯)한다. 선택에 OOS를 쓰지 않는다.
"""
import json
import sys

import numpy as np

import lib119 as L
from final import (eval_rule, parse_cond, rule_mask, episodes, exec_filter, split, portfolio)


def main(market, topn=30):
    import sqlite3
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

    combos = []
    for row in rows:
        lab = row["rule"]
        parts = [p.strip() for p in lab.split("&")]
        if len(parts) > 2 or any(parse_cond(p) is None for p in parts):
            continue
        for k, v in row.items():
            if k == "rule" or not isinstance(v, dict) or "dev1" not in v:
                continue
            if v["n1"] < 100 or v["n2"] < 100:
                continue
            if min(v["dev1"], v["dev2"]) <= 0:
                continue
            H = int(k.split("_")[0][1:]); TP = int(k.split("_")[1][2:])
            combos.append(dict(rule=lab, H=H, TP=TP, dev1=v["dev1"], dev2=v["dev2"],
                               score=min(v["dev1"], v["dev2"]), n_dev=v["n1"] + v["n2"]))
    combos.sort(key=lambda c: -c["score"])
    picked, seen = [], set()
    for c in combos:
        key = (c["rule"], c["H"], c["TP"])
        if key in seen:
            continue
        seen.add(key)
        # 규칙당 최대 2개 설계
        if sum(1 for p in picked if p["rule"] == c["rule"]) >= 2:
            continue
        picked.append(c)
        if len(picked) >= topn:
            break
    out = []
    for c in picked:
        m = rule_mask(F, c["rule"])
        if m is None:
            continue
        r = dict(c)
        r["dev"] = eval_rule(d, F, ts, sym, valid, m, c["H"], c["TP"], None, cost)["dev"]
        r["oos"] = eval_rule(d, F, ts, sym, valid, m, c["H"], c["TP"], None, cost)["oos"]
        o = r["oos"]
        r["gates"] = dict(G1=bool(o.get("mean", 0) > 0),
                          G2=bool(o.get("ci_lo") is not None and o.get("mean", 0) > 0 and o["ci_lo"] > 0),
                          G3=bool(o.get("mean_ex_top5") is not None and o["mean_ex_top5"] > 0),
                          G4=bool(o.get("portfolio") and o["portfolio"]["ret"] > 0))
        r["pass4"] = all(r["gates"].values())
        out.append(r)
        print(f"{'PASS' if r['pass4'] else '----'} {c['rule'][:66]} H{c['H']}TP{c['TP']} "
              f"dev {r['dev'].get('mean',0):+.3f} oos {o.get('mean',0):+.3f} "
              f"CI[{o.get('ci_lo',0):+.3f},{o.get('ci_hi',0):+.3f}] n{o.get('n')} ex5 {o.get('mean_ex_top5',0):+.3f} "
              f"wr {o.get('win_rate',0):.2f} pf {o.get('pf')} port {(o.get('portfolio') or {}).get('ret',0):+.1%}", flush=True)
    json.dump(dict(market=market, combos=out), open(f"{L.BASE}combos_{market}.json", "w"), ensure_ascii=False)
    print(market, "picked", len(picked), "pass", sum(1 for r in out if r["pass4"]), flush=True)


if __name__ == "__main__":
    for m in (sys.argv[1:] or ["US"]):
        main(m)
