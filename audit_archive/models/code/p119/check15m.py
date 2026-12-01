#!/usr/bin/env python3
"""P119 — 15분봉 재생(체결 해상도) 점검: 최종 후보 신호를 15m 봉 경로로 다시 청산."""
import json
import sqlite3

import numpy as np

import lib119 as L
from final import episodes, exec_filter, rule_mask, split


def load15(market, symbols):
    con = sqlite3.connect(f"file:{L.DB}?mode=ro", uri=True)
    out = {}
    for s in symbols:
        rows = con.execute("select ts,open,high,low,close from bars where market=? and interval='15m' and symbol=? order by ts",
                           (market, s)).fetchall()
        if len(rows) > 100:
            out[s] = (np.array([r[0] for r in rows], np.int64), np.array([r[1] for r in rows]),
                      np.array([r[2] for r in rows]), np.array([r[3] for r in rows]), np.array([r[4] for r in rows]))
    con.close()
    return out


def replay(sig_ts, H, TP, cost, bars):
    """15m 경로 재생: 신호 시각 이후 첫 15m 봉 시가 진입, TP 도달 봉 고가 체결, 만기 종가."""
    ts, o, h, l, c = bars
    i = np.searchsorted(ts, sig_ts, side="right")
    if i >= len(ts) - 2:
        return None
    e = o[i]
    if not np.isfinite(e) or e <= 0:
        return None
    tgt = e * (1 + TP / 100)
    deadline = sig_ts + H * 3600
    j1 = np.searchsorted(ts, deadline, side="right")
    hs = h[i:j1]
    hit = np.flatnonzero(hs >= tgt)
    if hit.size:
        return tgt / e - 1 - cost
    j = min(j1 - 1, len(c) - 1)
    return c[j] / e - 1 - cost


def main():
    res = {}
    for market, rule, H, TP in [("KR", "rng24>=0.21448 & hh24>=-0.0046083", 72, 10)]:
        con = sqlite3.connect(f"file:{L.DB}?mode=ro", uri=True)
        d = L.load(market, "1h", con)
        con.close()
        z = np.load(f"{L.BASE}feat_{market}.npz", mmap_mode="r")
        F = np.asarray(z["F"]); ts = np.asarray(z["ts"]); sym = np.asarray(z["sym"])
        names = np.asarray(z["names"])
        valid = np.asarray(z["valid"], bool)
        sp = split(ts)
        m = rule_mask(F, rule)
        idx = episodes(exec_filter(np.flatnonzero(m & sp["oos"] & valid), d), sym, ts, H)
        win = 15 * 86400 * 6       # 15m 데이터는 최근 90일
        recent = idx[ts[idx] >= ts.max() - win]
        bars = load15(market, sorted(set(names[sym[i]] for i in recent)))
        net15, net1h = [], []
        for i in recent:
            s = names[sym[i]]
            if s not in bars:
                continue
            v = replay(ts[i], H, TP, L.COST[market], bars[s])
            if v is None:
                continue
            net15.append(v)
            # 같은 창의 1h 기준 값
            net, _, _ = L.exact(np.array([i]), d, H, TP, None, L.COST[market])
            net1h.append(net[0])
        net15 = np.array(net15); net1h = np.array(net1h)
        res[f"{market}_{H}_{TP}"] = dict(
            n=int(len(net15)), mean_15m=float(np.nanmean(net15)), mean_1h=float(np.nanmean(net1h)),
            win_15m=float(np.nanmean(net15 > 0)), win_1h=float(np.nanmean(net1h > 0)),
            symbols_15m=int(len(bars)))
        print(res[f"{market}_{H}_{TP}"], flush=True)
    json.dump(res, open(f"{L.BASE}replay15m.json", "w"), ensure_ascii=False)


if __name__ == "__main__":
    main()
