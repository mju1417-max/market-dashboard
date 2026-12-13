#!/usr/bin/env python3
"""P119 — 최종 후보 정밀 평가: 체결 현실성 필터 + 에피소드 + 게이트 + 5슬롯 + 비용/체결 민감도 + 플래토.

체결 필터(보수적):
 - 다음 봉 시가가 신호봉 종가 대비 +5% 초과 갭이면 미체결로 제외(상한가 갭락·추격 불가)
 - 신호봉 자체가 +25% 이상(한국 상한가/미국 급등 정지 근처)이면 제외
 - 다음 봉 거래량 0 이면 제외
"""
import json
import re
import sqlite3
import sys

import numpy as np

import lib119 as L

MAXGAP = 0.05
MAXBAR = 0.25


def parse_cond(label):
    mm = re.match(r"^([a-z0-9_]+)(<=|>=)(-?[0-9.eE+]+)$", label.strip())
    if not mm:
        return None
    return mm.group(1), mm.group(2), float(mm.group(3))


def mask_label(F, label, frozen=True):
    """조건 문자열 하나 → 마스크.

    `frozen=True`(기본) — 이 스크립트가 재현하는 것은 **2026-12-13 이전에 저장된 규칙 문자열**이다.
    그때 `idx_dd20` 은 이름과 달리 `idx_ma60` 식(지수/60봉 평균−1) 열로 채점됐다(2026-12-13 수리 기록).
    그래서 수리 후에도 같은 열을 읽어 성적표를 똑같이 재현한다(`lib119.LEGACY_FI`). 새 의미로 보려면 `frozen=False`.
    """
    c = parse_cond(label)
    if c is None:
        return None
    x = F[:, L.fi(c[0], frozen=frozen)]
    m = (x <= c[2]) if c[1] == "<=" else (x >= c[2])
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
    return dict(cut=int(cut), dev=dev, dev1=dev & (ts < mid), dev2=dev & (ts >= mid), oos=oos)


def episodes(idx, sym, ts, H):
    keep = []
    for s in np.unique(sym[idx]):
        ii = idx[sym[idx] == s]
        ii = ii[np.argsort(ts[ii])]
        last = -10 ** 18
        for i in ii:
            if ts[i] - last >= H * 3600:
                keep.append(i); last = ts[i]
    return np.array(sorted(keep), np.int64)


def exec_filter(idx, d):
    nxt = idx + 1
    ok = (nxt < len(d["c"])) & (d["o"][nxt] / d["c"][idx] - 1 <= MAXGAP)
    # 상한가/거래정지 락: 진입봉이 시·고·저 동일(가격 고정)이거나 거래량이 신호봉의 20% 미만이면 미체결
    ok &= ~((d["o"][nxt] == d["h"][nxt]) & (d["h"][nxt] == d["l"][nxt]))
    ok &= ~(d["v"][nxt] < 0.2 * d["v"][idx])
    ok &= (d["c"][idx] / d["o"][idx] - 1) < MAXBAR if False else True
    r = np.where(d["o"][idx] > 0, d["c"][idx] / d["o"][idx] - 1, 0)
    ok &= r < MAXBAR
    ok &= d["v"][nxt] > 0
    return idx[ok]


def portfolio(net, entry_ts, exit_ts, slots=5):
    order = np.argsort(entry_ts)
    free = np.full(slots, -10 ** 18, np.int64)
    eq = 1.0; peak = 1.0; mdd = 0.0; taken = 0
    for i in order:
        f = int(np.argmin(free))
        if free[f] <= entry_ts[i]:
            eq *= (1 + net[i] / slots)
            free[f] = exit_ts[i]
            taken += 1
            peak = max(peak, eq); mdd = min(mdd, eq / peak - 1)
    return dict(trades=taken, ret=float(eq - 1), mdd=float(mdd))


def eval_rule(d, F, ts, sym, valid, mask, H, TP, SL, cost, strict=False):
    """에피소드 중복제거 + 체결필터 후 정밀 재생."""
    out = {}
    for nm, msk in (("dev1", None), ("dev2", None), ("oos", None)):
        pass
    sp = split(ts)
    for nm in ("dev", "dev1", "dev2", "oos"):
        m = mask & sp[nm] & valid
        idx = np.flatnonzero(m)
        idx = exec_filter(idx, d)
        idx = episodes(idx, sym, ts, H)
        net, ex, ets = L.exact(idx, d, H, TP, SL, cost + (0.003 if strict else 0.0))
        s = L.summarize(net, ts[idx])
        if len(net) > 5:
            s["portfolio"] = portfolio(net, ts[idx], ets)
        out[nm] = s
    return out


def quarterly(net, ts):
    q = (ts.astype("datetime64[s]").astype("datetime64[M]").astype(int) // 3).astype(int)
    out = {}
    for u in np.unique(q):
        x = net[q == u]
        x = x[np.isfinite(x)]
        if len(x):
            out[str(u)] = dict(n=int(len(x)), mean=float(x.mean()))
    return out


def main(market, topk=8):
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
        cand.append(dict(rule=lab, H=H, TP=TP, dev1=v["dev1"], dev2=v["dev2"], score=min(v["dev1"], v["dev2"])))
    cand.sort(key=lambda c: -c["score"])
    seen = set(); uniq = []
    for c in cand:
        if c["rule"] in seen:
            continue
        seen.add(c["rule"]); uniq.append(c)
    cand = uniq[:topk]

    res = []
    for c in cand:
        m = rule_mask(F, c["rule"])
        if m is None:
            continue
        row = dict(c)
        row["main"] = eval_rule(d, F, ts, sym, valid, m, c["H"], c["TP"], None, cost)
        row["sl3"] = eval_rule(d, F, ts, sym, valid, m, c["H"], c["TP"], 3, cost)["oos"]
        row["sl5"] = eval_rule(d, F, ts, sym, valid, m, c["H"], c["TP"], 5, cost)["oos"]
        row["strict_cost"] = eval_rule(d, F, ts, sym, valid, m, c["H"], c["TP"], None, cost, strict=True)["oos"]
        # 분기별
        idx = np.flatnonzero(m & sp["oos"] & valid)
        idx = episodes(exec_filter(idx, d), sym, ts, c["H"])
        net, ex, ets = L.exact(idx, d, c["H"], c["TP"], None, cost)
        row["quarterly"] = quarterly(net, ts[idx])
        # 플래토: 조건 임계값 ±20% 변형
        parts = [p.strip() for p in c["rule"].split("&")]
        plat = []
        for p in parts:
            feat, op, thr = parse_cond(p)
            variants = [thr * 0.8, thr * 1.2] if abs(thr) > 1e-9 else [thr - 0.01, thr + 0.01]
            for v in variants:
                rr = " & ".join([q for q in parts if q != p] + [f"{feat}{op}{v:.6g}"])
                mm = rule_mask(F, rr)
                if mm is None:
                    continue
                ii = episodes(exec_filter(np.flatnonzero(mm & sp["oos"] & valid), d), sym, ts, c["H"])
                nn, _, _ = L.exact(ii, d, c["H"], c["TP"], None, cost)
                plat.append(dict(rule=rr, n=int(np.isfinite(nn).sum()), mean=float(np.nanmean(nn)) if len(nn) else None))
        row["plateau"] = plat
        o = row["main"]["oos"]; dv = row["main"]["dev"]
        row["gates"] = dict(
            G1=bool(o.get("mean") is not None and o["mean"] > 0),
            G2=bool(o.get("ci_lo") is not None and o["mean"] is not None and o["ci_lo"] > 0),
            G3=bool(o.get("mean_ex_top5") is not None and o["mean_ex_top5"] > 0),
            G4=bool(o.get("portfolio") and o["portfolio"]["ret"] > 0),
            G5=None,
        )
        row["pass4"] = all(v for v in row["gates"].values() if v is not None)
        res.append(row)
        print(f"  {'PASS' if row['pass4'] else '----'} {c['rule'][:70]} H{c['H']}TP{c['TP']} dev {dv.get('mean',0):+.3f} "
              f"oos {o.get('mean',0):+.3f} CI[{o.get('ci_lo',0):+.3f},{o.get('ci_hi',0):+.3f}] n{o.get('n')} "
              f"ex5 {o.get('mean_ex_top5',0):+.3f} port {(o.get('portfolio') or {}).get('ret',0):+.1%} "
              f"SL3 {row['sl3'].get('mean',0):+.3f} strict {row['strict_cost'].get('mean',0):+.3f}", flush=True)
    json.dump(dict(market=market, cost=cost, filters=dict(MAXGAP=MAXGAP, MAXBAR=MAXBAR),
                   candidates=res), open(f"{L.BASE}final_{market}.json", "w"), ensure_ascii=False)


if __name__ == "__main__":
    for m in (sys.argv[1:] or ["US"]):
        main(m)
