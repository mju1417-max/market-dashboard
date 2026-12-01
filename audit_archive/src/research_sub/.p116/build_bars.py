#!/usr/bin/env python3
"""P116 1단계 — 3시장 1분봉 → 15분/1시간/일봉 리샘플. 모든 DB mode=ro."""
import sqlite3, os, sys, time, json
import numpy as np
sys.path.insert(0, "<WORKSPACE>/research/.p116")
import lib116 as L

P116 = "<WORKSPACE>/research/.p116/"
P114 = "<WORKSPACE>/research/.p114/"
UP_DBS = [("precut", "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/archive/upbit_1m_precutover_20261127T160033.db"),
          ("live", "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db")]


def load_up():
    out = P116 + "up_canon.npz"
    if os.path.exists(out):
        z = np.load(out)
        return {k: z[k] for k in z.files}
    symmap = {}
    S, T, O, H, Lo, C, V = [], [], [], [], [], [], []
    t0 = time.time()
    for tag, p in UP_DBS:
        con = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
        cur = con.execute("select market,cast(round((julianday(ts_utc)-2440587.5)*86400) as integer) t,open,high,low,close,volume from candles_1m")
        n = 0
        while True:
            rows = cur.fetchmany(200000)
            if not rows:
                break
            s = np.empty(len(rows), np.int32); t = np.empty(len(rows), np.int64)
            o = np.empty(len(rows), np.float32); h = np.empty(len(rows), np.float32)
            l = np.empty(len(rows), np.float32); c = np.empty(len(rows), np.float32)
            v = np.empty(len(rows), np.float32)
            for j, (mk, tt, oo, hh, ll, cc, vv) in enumerate(rows):
                i = symmap.get(mk)
                if i is None:
                    i = len(symmap); symmap[mk] = i
                s[j] = i; t[j] = tt; o[j] = oo; h[j] = hh; l[j] = ll; c[j] = cc; v[j] = vv
            S.append(s); T.append(t); O.append(o); H.append(h); Lo.append(l); C.append(c); V.append(v)
            n += len(rows)
        con.close()
        print("up read", tag, n, round(time.time() - t0, 1), flush=True)
    sym = np.concatenate(S); ts = np.concatenate(T); o = np.concatenate(O)
    h = np.concatenate(H); l = np.concatenate(Lo); c = np.concatenate(C); v = np.concatenate(V)
    key = sym.astype(np.int64) * 2_000_000_000 + ts
    _, keep = np.unique(key[::-1], return_index=True)
    keep = np.sort(len(key) - 1 - keep)
    sym, ts, o, h, l, c, v = sym[keep], ts[keep], o[keep], h[keep], l[keep], c[keep], v[keep]
    order = np.lexsort((ts, sym))
    sym, ts, o, h, l, c, v = sym[order], ts[order], o[order], h[order], l[order], c[order], v[order]
    names = np.empty(len(symmap), dtype="U24")
    for s_, i in symmap.items():
        names[i] = s_
    np.savez(out, sym=sym, ts=ts, o=o, h=h, l=l, c=c, v=v, names=names)
    print("UP canon", len(sym), "markets", len(symmap), "days", flush=True)
    return dict(sym=sym, ts=ts, o=o, h=h, l=l, c=c, v=v, names=names)


def load_114(mkt):
    m = mkt.lower()
    return dict(sym=np.load(P114 + m + "_sym.npy"), ts=np.load(P114 + m + "_ts.npy"),
                o=np.load(P114 + m + "_o.npy"), h=np.load(P114 + m + "_h.npy"),
                l=np.load(P114 + m + "_l.npy"), c=np.load(P114 + m + "_c.npy"),
                v=np.load(P114 + m + "_v.npy"), names=np.load(P114 + m + "_names.npy"))


def build(mkt):
    d = load_up() if mkt == "UP" else load_114(mkt)
    sym, ts = d["sym"], d["ts"]
    o, h, l, c, v = d["o"], d["h"], d["l"], d["c"], d["v"]
    print(mkt, "bars", len(sym), flush=True)
    info = {"mkt": mkt, "bars_1m": int(len(sym)), "symbols": [str(x) for x in d["names"]], "res": {}}
    for tag, bs in [("15m", 900), ("1h", 3600), ("1d", 0)]:
        t0 = time.time()
        g = L.resample(mkt, sym, ts, o, h, l, c, v, bs)
        np.savez(P116 + f"{mkt}_{tag}.npz", **{k: g[k] for k in g})
        ud = np.unique(g["day"])
        info["res"][tag] = dict(bars=int(len(g["sym"])), symbols=int(len(np.unique(g["sym"]))),
                                days=int(len(ud)), cov_med=float(np.median(g["nb"])),
                                first=str(np.datetime64(int(ud.min()), "D")), last=str(np.datetime64(int(ud.max()), "D")),
                                secs=round(time.time() - t0, 1))
        print(mkt, tag, info["res"][tag], flush=True)
    json.dump(info, open(P116 + f"bars_{mkt}.json", "w"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    for m in sys.argv[1:]:
        build(m)
