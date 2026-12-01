#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""⑩ KR·US 24시간 정의 재현 — 인과 표본(look-ahead 제거) 기준."""
from __future__ import annotations

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import audit_common as A  # noqa: E402

meta = json.load(open(os.path.join(A.P101, "out", "meta.json")))
R = {"generated_kst": "2026-11-28", "part": "krus_causal", "markets": {}}

for mkt in ["KR", "US"]:
    d = np.load(os.path.join(A.HERE, "causal", f"deepc_{mkt}.npz"))
    g = A.Grid(mkt)
    cost = A.COST[mkt]
    rows = []
    for i in range(len(d["day"])):
        nm = g.syms[int(d["sym"][i])]
        e = int(d["e"][i])
        j = g.col_of[nm]
        close = g.close[:, j].astype(np.float64)
        E = close[e]
        rec = dict(sym=nm, day=int(d["day"][i]), entry=int(g.cal[e]),
                   npz1440=float(d["ret1440"][i]), npz_tr12=float(d["ret_tr12"][i]))
        xc, hc = g.exit_clock(nm, e, 1440)
        rec.update(clock=xc, hold=hc, ret_clock=(close[xc] / E - 1) * 100 - cost)
        j2 = int(np.searchsorted(g.cal, g.cal[e] + 1440, side="left"))
        while j2 < len(g.cal) and not g.keep[j2, j]:
            j2 += 1
        if j2 >= len(g.cal):
            j2 = xc
        rec.update(nxt=j2, hold_next=int(g.cal[j2] - g.cal[e]), ret_next=(close[j2] / E - 1) * 100 - cost)
        xt, ht = g.exit_trademin(nm, e, 1440)
        rec.update(tm=xt, hold_tm=ht, ret_tm=(close[xt] / E - 1) * 100 - cost)
        for lab, mm in (("tm390", 390), ("tm780", 780)):
            xx, _ = g.exit_trademin(nm, e, mm)
            rec[lab] = (close[xx] / E - 1) * 100 - cost
        nrows = len(g.rows(nm))
        j0 = int(np.searchsorted(g.rows(nm), e, side="right"))
        rec["tm_complete"] = bool(nrows - j0 >= 1440)
        rec["clock_complete"] = bool(g.cal[-1] >= g.cal[e] + 1440)
        rec["session_days"] = int(len(np.unique(g.cal[e:xt + 1] // 1440)))
        rows.append(rec)

    split = int(meta[mkt]["split_day"])
    for r in rows:
        r["is_"] = r["day"] < split

    def ms(key, sub=None):
        x = np.array([r[key] for r in rows if (sub is None or r[sub])], float)
        x = x[np.isfinite(x)]
        return dict(n=int(len(x)), mean=float(x.mean()) if len(x) else None,
                    median=float(np.median(x)) if len(x) else None,
                    win=float((x > 0).mean()) if len(x) else None)

    def isoos(key):
        a = [r[key] for r in rows if r["is_"]]
        b = [r[key] for r in rows if not r["is_"]]
        return (dict(n=len(a), mean=float(np.mean(a))), dict(n=len(b), mean=float(np.mean(b))))

    blk = dict(
        n=len(rows), split_day=split, split_date=A.day2date(split),
        clock=ms("ret_clock"), next=ms("ret_next"), tm=ms("ret_tm"),
        clock_complete=ms("ret_clock", "clock_complete"), next_complete=ms("ret_next", "clock_complete"),
        tm_complete=ms("ret_tm", "tm_complete"),
        share_tm_complete=float(np.mean([r["tm_complete"] for r in rows])),
        share_clock_complete=float(np.mean([r["clock_complete"] for r in rows])),
        share_hold_lt_1440=float(np.mean([r["hold"] < 1440 for r in rows])),
        share_hold_lt_390=float(np.mean([r["hold"] < 390 for r in rows])),
        hold_p50=float(np.percentile([r["hold"] for r in rows], 50)),
        tm_span_p50=float(np.percentile([r["hold_tm"] for r in rows], 50)),
        isoos={k: isoos(k) for k in ("ret_clock", "ret_next", "ret_tm")},
        one_session=ms("tm390"), two_session=ms("tm780"),
    )
    R["markets"][mkt] = blk
    print("=" * 92)
    print(f"{mkt} (인과) n={len(rows)}  split {blk['split_date']}")
    for lab, k in (("시계·원구현", "clock"), ("시계·다음개장", "next"), ("거래분1440", "tm"),
                   ("시계완결", "clock_complete"), ("다음개장완결", "next_complete"), ("거래분완결", "tm_complete")):
        s = blk[k]
        print(f"  {lab:12s} n={s['n']:5d} 평균 {s['mean']:6.2f}%  중앙 {s['median']:6.2f}%  승률 {s['win']*100:4.1f}%")
    print(f"  24h 미만 보유 {blk['share_hold_lt_1440']*100:.1f}% (<390분 {blk['share_hold_lt_390']*100:.1f}%) | "
          f"완결 비중 시계 {blk['share_clock_complete']*100:.0f}% · 거래분 {blk['share_tm_complete']*100:.0f}%")
    for k in ("ret_clock", "ret_next", "ret_tm"):
        a, b = blk["isoos"][k]
        print(f"  {k:10s} IS n={a['n']:5d} {a['mean']:6.2f}% | OOS n={b['n']:5d} {b['mean']:6.2f}%")

json.dump(R, open(os.path.join(A.HERE, "out_causal_krus.json"), "w"), ensure_ascii=False, indent=1)
print("\nwrote out_causal_krus.json")
