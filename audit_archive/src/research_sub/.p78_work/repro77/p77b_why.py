#!/usr/bin/env python3
"""P77 트랙B 5단계 — 왜 확률이 돈이 되지 않는가: 순서·역행폭·손익분기 승률 분석.

산출물: out/why_<M>_<mode>.json
"""
import json
import os
import sys
import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from p77b_common import PATTERNS, BASELINES

OUT = "<WORKSPACE>/research/.p78_work/repro77/out"


def main(market, mode):
    tag = f"{market}_{mode}"
    base = json.load(open(f"{OUT}/baseline_{tag}.json"))
    cost = base["cost_pct"]
    import polars as pl
    df = pl.read_parquet(f"{OUT}/signals_{tag}.parquet").to_dicts()
    out = dict(cost_pct=cost, patterns={})
    for p in PATTERNS + BASELINES:
        rows = [r for r in df if r["pattern"] == p]
        if not rows:
            out["patterns"][p] = dict(n=0)
            continue
        fmax60 = np.array([r["fmax_60"] if r["fmax_60"] is not None else np.nan for r in rows])
        fmin60 = np.array([r["fmin_60"] if r["fmin_60"] is not None else np.nan for r in rows])
        x2 = np.array([r["x2_tp2_sl1.5_h120"] if r["x2_tp2_sl1.5_h120"] is not None else np.nan for r in rows])
        hit = np.isfinite(fmax60) & (fmax60 >= 2.0)
        adv_hit = fmin60[hit & np.isfinite(fmin60)]
        # 손익분기 승률: TP2/SL1.5, 왕복비용 c
        be_w = (1.5 + cost) / (2.0 + 1.5)
        win = np.isfinite(x2) & (x2 > 0)
        n = int(np.isfinite(x2).sum())
        out["patterns"][p] = dict(
            n=len(rows),
            hit2_60=int(hit.sum()), p_hit2=round(float(hit.mean()), 4) if len(hit) else None,
            mae_median=round(float(np.median(adv_hit)), 3) if len(adv_hit) else None,
            mae_mean=round(float(np.mean(adv_hit)), 3) if len(adv_hit) else None,
            share_hit_but_touched_sl=round(float((adv_hit <= -1.5).mean()), 4) if len(adv_hit) else None,
            actual_win_x2=round(float(win.mean()), 4) if n else None,
            breakeven_win_x2=round(float(be_w), 4),
            gap_vs_breakeven=round(float(win.mean() - be_w), 4) if n else None,
            mae_p10=round(float(np.percentile(adv_hit, 10)), 3) if len(adv_hit) > 5 else None,
            mae_p90=round(float(np.percentile(adv_hit, 90)), 3) if len(adv_hit) > 5 else None)
    json.dump(out, open(f"{OUT}/why_{tag}.json", "w"), ensure_ascii=False, indent=1)
    for p, v in out["patterns"].items():
        if v.get("n"):
            print(f"{p:22s} p_hit2={v['p_hit2']} mae_med={v['mae_median']} "
                  f"hit_but_SL={v['share_hit_but_touched_sl']} win={v['actual_win_x2']} "
                  f"be={v['breakeven_win_x2']} gap={v['gap_vs_breakeven']}")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
