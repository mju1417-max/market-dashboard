#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""101차: 급등 직전 상태의 특징 분포 vs 전체 분포 — 후보 생성 조건을 데이터로 좁히기."""
from __future__ import annotations
import json, sqlite3, sys, datetime, statistics
from pathlib import Path
import numpy as np
ROOT = Path("<WORKSPACE>")
sys.path.insert(0, str(ROOT / "research"))
OUT = ROOT / "research" / ".p101c"
KST = datetime.timezone(datetime.timedelta(hours=9))
NAMES = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "z_ret15", "pct", "vol_ratio", "z_vol",
         "vcontract", "range_pos", "dist_high60", "log_tv60", "ret_from_open", "up_frac",
         "tv5_share", "prior15", "ret1_sum5"]


def run():
    import replay as RP
    events = json.loads((OUT / "events2_r1.json").read_text(encoding="utf-8"))["events"]
    bars, rcv = RP.load()
    feats = {}
    for sym, arr in bars.items():
        fe = RP.feats_for(sym, arr)
        if fe is not None:
            feats[sym] = fe
    # 전체 분포
    allF = np.concatenate([fe["F"] for fe in feats.values()], 0)
    qs = [1, 5, 10, 25, 50, 75, 90, 95, 99]
    base = {n: dict(zip(qs, np.round(np.percentile(allF[:, i], qs), 5).tolist())) for i, n in enumerate(NAMES)}
    # 사건 전 5분 상태
    pre = {n: [] for n in NAMES}
    pre2 = {n: [] for n in NAMES}
    for e in events:
        fe = feats.get(e["symbol"])
        if fe is None:
            continue
        for lag_min, bag in ((1, pre), (5, pre2)):
            tgt = e["start_ts"] - lag_min * 60
            j = np.searchsorted(fe["ts"], tgt)
            if j < len(fe["ts"]) and abs(int(fe["ts"][j]) - tgt) <= 120:
                i = j
                k = np.where(fe["idx"] == i)[0]
                if len(k):
                    for c, n in enumerate(NAMES):
                        bag[n].append(float(fe["F"][k[0], c]))
    rows = {}
    for n in NAMES:
        v = pre[n]
        v2 = pre2[n]
        rows[n] = dict(
            all_p50=base[n][50], all_p75=base[n][75], all_p90=base[n][90],
            pre1_p50=round(float(np.median(v)), 5) if v else None,
            pre1_share_ge_p75=round(float(np.mean([x >= base[n][75] for x in v])), 3) if v else None,
            pre1_share_ge_p90=round(float(np.mean([x >= base[n][90] for x in v])), 3) if v else None,
            pre5_p50=round(float(np.median(v2)), 5) if v2 else None,
            pre5_share_ge_p75=round(float(np.mean([x >= base[n][75] for x in v2])), 3) if v2 else None,
        )
    print("n events with pre bars", len(pre[NAMES[0]]))
    for n in NAMES:
        r = rows[n]
        print(f"{n:15s} all p50={r['all_p50']:>10} p75={r['all_p75']:>10} p90={r['all_p90']:>10} | "
              f"pre1m p50={r['pre1_p50']:>10} ≥p75 {r['pre1_share_ge_p75']} ≥p90 {r['pre1_share_ge_p90']} | "
              f"pre5m p50={r['pre5_p50']:>10} ≥p75 {r['pre5_share_ge_p75']}")
    (OUT / "pre_event_feats.json").write_text(json.dumps(dict(n=len(pre[NAMES[0]]), base=base, rows=rows),
                                                         ensure_ascii=False, indent=1), encoding="utf-8")


if __name__ == "__main__":
    run()
