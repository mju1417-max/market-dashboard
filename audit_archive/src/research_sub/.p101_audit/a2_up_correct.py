#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""② UP 20일 표본 정정 재계산(오염 제거) — 등·사다리·기존신호 (읽기 전용)."""
from __future__ import annotations

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import audit_common as A  # noqa: E402

meta = json.load(open(os.path.join(A.P101, "out", "meta.json")))
R = {"generated_kst": "2026-11-28", "part": "2_up20_corrected", "markets": {}}

BANDS = [(-100, -20), (-20, -15), (-15, -10), (-10, -5), (-5, -2), (-2, 0)]


def ladder(day, dist, ret, split):
    is_ = day < split
    out = []
    for lo, hi in BANDS:
        m = (dist > lo) & (dist <= hi)
        if m.sum() < 30:
            continue
        out.append(dict(band=f"({lo},{hi}]", n=int(m.sum()),
                        IS=A.dayboot(day[m & is_], ret[m & is_]),
                        OOS=A.dayboot(day[m & ~is_], ret[m & ~is_])))
    return out


for mkt in ["UP90", "UP"]:
    split = int(meta[mkt]["split_day"])
    d = A.load_exact(A.DEEP_FILES[mkt])
    e = A.load_exact(A.DET_FILES[mkt])
    day = d["day"].astype(int)
    is_ = day < split
    block = dict(
        split_day=split, split_date=A.day2date(split),
        deep=dict(n=int(len(day)), n_is=int(is_.sum()), n_oos=int((~is_).sum()),
                  days=int(len(np.unique(day))), days_is=int(len(np.unique(day[is_]))),
                  days_oos=int(len(np.unique(day[~is_]))),
                  per_day=float(len(day) / len(np.unique(day))),
                  hold1440_is=A.dayboot(day[is_], d["hold1440"][is_]),
                  hold1440_oos=A.dayboot(day[~is_], d["hold1440"][~is_]),
                  tr12_is=A.dayboot(day[is_], d["tr12"][is_]),
                  tr12_oos=A.dayboot(day[~is_], d["tr12"][~is_]),
                  depth_q={f"p{q}": float(np.nanpercentile(d["dist_hi1440"], q)) for q in (10, 50, 90)}),
        det=dict(n=int(len(e["day"])), days=int(len(np.unique(e["day"]))),
                 per_day=float(len(e["day"]) / len(np.unique(e["day"])))),
    )
    eday = e["day"].astype(int)
    ei = eday < split
    block["det"]["ladder_hold1440"] = ladder(eday, e["dist_hi1440"], e["hold1440"], split)
    block["det"]["ladder_hold120"] = ladder(eday, e["dist_hi1440"], e["hold120"], split)
    g3 = (e["pos_day"] <= 15) & (e["r60"] <= -1.5)
    zv = (e["tv_z"] >= 2.5) & (e["r5"] >= 1.0)
    g3d = g3 & (e["dist_hi1440"] <= -10)
    g3d5 = g3 & (e["dist_hi1440"] <= -5)
    block["signals"] = dict(
        n=dict(det=int(len(eday)), gen3=int(g3.sum()), gen3_deep=int(g3d.sum()),
               gen3_deep5=int(g3d5.sum()), zvol=int(zv.sum())),
        gen3_like={p: dict(IS=A.dayboot(eday[g3 & ei], e[p][g3 & ei]),
                           OOS=A.dayboot(eday[g3 & ~ei], e[p][g3 & ~ei]))
                   for p in ("hold120", "hold480", "hold1440", "tr12")},
        gen3_like_deep={p: dict(IS=A.dayboot(eday[g3d & ei], e[p][g3d & ei]),
                                OOS=A.dayboot(eday[g3d & ~ei], e[p][g3d & ~ei]))
                        for p in ("hold120", "hold480", "hold1440", "tr12")},
        gen3_like_deep5={p: dict(IS=A.dayboot(eday[g3d5 & ei], e[p][g3d5 & ei]),
                                 OOS=A.dayboot(eday[g3d5 & ~ei], e[p][g3d5 & ~ei]))
                         for p in ("hold1440", "tr12")},
        det_all={p: dict(IS=A.dayboot(eday[ei], e[p][ei]), OOS=A.dayboot(eday[~ei], e[p][~ei]))
                 for p in ("hold120", "hold1440", "tr12")},
    )
    R["markets"][mkt] = block
    print("=" * 70)
    print(mkt, "deep n", block["deep"]["n"], "IS/OOS", block["deep"]["n_is"], block["deep"]["n_oos"],
          "days", block["deep"]["days"], "per_day %.1f" % block["deep"]["per_day"])
    print("  hold1440 IS %.2f %s" % (block["deep"]["hold1440_is"]["mean"], block["deep"]["hold1440_is"]["ci"]))
    print("  hold1440 OOS %.2f %s" % (block["deep"]["hold1440_oos"]["mean"], block["deep"]["hold1440_oos"]["ci"]))
    print("  tr12     OOS %.2f %s" % (block["deep"]["tr12_oos"]["mean"], block["deep"]["tr12_oos"]["ci"]))
    print("  det n", block["det"]["n"], "per_day %.1f" % block["det"]["per_day"])
    for row in block["det"]["ladder_hold1440"]:
        o = row["OOS"]
        print(f"   ladder {row['band']:>14} n={row['n']:6d}  IS {row['IS']['mean'] if row['IS']['mean'] is not None else float('nan'):6.2f}"
              f"  OOS {o['mean'] if o['mean'] is not None else float('nan'):6.2f}  {o['ci'] if o['ci'] else ''}")
    s = block["signals"]
    print("  gen3_like 1440 OOS", round(s["gen3_like"]["hold1440"]["OOS"]["mean"], 2),
          "| gen3_deep(-10)", round(s["gen3_like_deep"]["hold1440"]["OOS"]["mean"], 2),
          "n", s["n"]["gen3_deep"], "| deep5", round(s["gen3_like_deep5"]["hold1440"]["OOS"]["mean"], 2),
          "n", s["n"]["gen3_deep5"])

json.dump(R, open(os.path.join(A.HERE, "out_part2.json"), "w"), ensure_ascii=False, indent=1)
print("\nwrote out_part2.json")
