#!/usr/bin/env python3
"""P110 보조 — TP3/60m 청산 유형 분해(몇 건이 실제 +3% 익절에 닿았는지)와 거래별 상세."""
import json
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd

import importlib.util
spec = importlib.util.spec_from_file_location("cmp", str(Path(__file__).parent / "p108_exit_compare.py"))
cmp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cmp)

WS = Path("<WORKSPACE>")
d = json.load(open(Path(__file__).parent / "p110_exit_compare.json"))
out = {}
for cid, v in d["results"].items():
    if cid.startswith("__"):
        continue
    tr = v["trades"]
    out[cid] = dict(n=len(tr),
                    tp5_sl3_best3=[round(x, 3) for x in sorted([t["net_tp5sl3"] for t in tr], reverse=True)[:5]],
                    worst5=[round(x, 3) for x in sorted([t["net_tp5sl3"] for t in tr])[:5]],
                    top3_share_of_sum=None)
    tot = sum(t["net_tp5sl3"] for t in tr)
    top3 = sum(sorted([t["net_tp5sl3"] for t in tr], reverse=True)[:3])
    out[cid]["top3_share_of_sum"] = round(top3 / tot, 3) if tot else None

# TP3 청산 유형 재계산(두 후보 + 합집합)
con = cmp.ro(cmp.ENG)
df = pd.read_sql_query("select * from p108_samples where day_i>=20778", con)
con.close()
df = df.sort_values("bar_ts").reset_index(drop=True)
sym_ids = np.unique(df.symbol.values, return_inverse=True)[1].astype(np.int64)
day = df.day_i.values.astype(np.int64)
ts = df.bar_ts.values.astype(np.int64)
order = np.lexsort((ts, day))
b = cmp.ro(cmp.BARS)
bars = pd.read_sql_query(
    "select market,ts_utc,open,high,low,close from candles_1m where ts_utc>=?",
    b, params=(pd.Timestamp(int(df.entry_ts.min()) - 120, unit="s").strftime("%Y-%m-%dT%H:%M:%S"),))
b.close()
bars["ts"] = ((pd.to_datetime(bars.ts_utc) - pd.Timestamp("1970-01-01")) // pd.Timedelta("1s")).astype("int64")
bars = bars.sort_values(["market", "ts"])
bmap = {mk: (g.ts.values, g.open.values, g.high.values, g.low.values, g.close.values)
        for mk, g in bars.groupby("market", sort=False)}

def path(i):
    t, o, h, l, c = bmap[df.symbol.values[i]]
    ets = int(df.entry_ts.values[i])
    j = int(np.searchsorted(t, ets))
    e = min(j + 121, len(t))
    if e - j < 121:
        return None
    return o[j:e], h[j:e], l[j:e], c[j:e]

def detail(conds_list):
    m = np.zeros(len(df), dtype=bool)
    for conds in conds_list:
        m |= cmp.mask(df, conds)
    sel = cmp.fifo(order[m[order]], day, ts, sym_ids)
    sel = sel[np.isin(day[sel], [20784, 20785, 20786])]
    rows = []
    for i in sel:
        p = path(i)
        if p is None:
            continue
        o, h, l, c = p
        entry = float(o[0])
        cost = float(df.cost_pct.values[i])
        k, g = cmp.sim_tp_sl(o, h, l, c, entry, tp=0.03, sl=None, hold=60)
        k2, g2 = cmp.sim_tp_sl(o, h, l, c, entry, tp=0.05, sl=0.03, hold=60)
        rows.append(dict(symbol=str(df.symbol.values[i]), day=str(df.day.values[i]),
                         entry_ts=int(df.entry_ts.values[i]),
                         tp3_exit_bar=int(k), tp3_gross=round(g, 3), tp3_net=round(g - cost, 3),
                         tp3_kind=("TP_HIT" if abs(g - 3.0) < 1e-9 else "TIME_EXIT"),
                         tp5sl3_net=round(g2 - cost, 3), cost=round(cost, 3),
                         src=str(df.cost_src.values[i])))
    net = np.array([r["tp3_net"] for r in rows])
    tp_hits = sum(1 for r in rows if r["tp3_kind"] == "TP_HIT")
    pos = net[net > 0].sum(); neg = -net[net < 0].sum()
    return dict(n=len(rows), tp_hits=tp_hits, time_exits=len(rows) - tp_hits,
                mean=round(float(net.mean()), 4), win=round(float((net > 0).mean()), 3),
                pf=round(pos / neg, 3) if neg else None,
                sum_tp_hits=round(float(sum(r["tp3_net"] for r in rows if r["tp3_kind"] == "TP_HIT")), 3),
                sum_time=round(float(sum(r["tp3_net"] for r in rows if r["tp3_kind"] != "TP_HIT")), 3),
                trades=rows)

for cid, v in d["results"].items():
    if cid.startswith("__"):
        continue
    det = detail([v["conds"]])
    out[cid]["tp3_detail"] = {k2: det[k2] for k2 in det if k2 != "trades"}
    out[cid]["tp3_trades"] = det["trades"]

(Path(__file__).parent / "p110_detail.json").write_text(json.dumps(out, ensure_ascii=False, indent=1))
for cid, v in out.items():
    print(cid, v["tp3_detail"])
