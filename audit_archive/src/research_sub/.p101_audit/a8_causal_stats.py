#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""⑧ 인과 표본 통계 + 오염 진단 + 경계 누수 + UP90/UP 중복 (읽기 전용)."""
from __future__ import annotations

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import audit_common as A  # noqa: E402
from a7_causal_extract import ffill_close, roll_max_trailing  # noqa: E402

meta = json.load(open(os.path.join(A.P101, "out", "meta.json")))
R = {"generated_kst": "2026-11-28", "part": "causal_stats", "markets": {}}


def load_c(mkt):
    d = np.load(os.path.join(A.HERE, "causal", f"deepc_{mkt}.npz"))
    return {k: d[k] for k in d.files}


def causal_dist_map(mkt, syms_needed):
    """필요한 종목만 인과 dist 배열을 다시 만들어 (sym -> (cal배열, dist배열, keep)) 캐시."""
    g = A.Grid(mkt)
    out = {}
    for s in syms_needed:
        nm = g.syms[int(s)]
        j = g.col_of.get(nm)
        if j is None:
            continue
        C = g.close[:, j].astype(np.float64)
        H = g.high[:, j].astype(np.float64)
        K = g.keep[:, j]
        Cf = ffill_close(C, K)
        Hn = np.where(K, H, np.nan)
        hi = roll_max_trailing(np.where(np.isfinite(Hn), Hn, -np.inf), 1440)
        with np.errstate(invalid="ignore"):
            out[int(s)] = ((Cf / hi - 1.0) * 100.0)
    return out


for mkt in ["UP90", "UP", "KR", "US"]:
    split = int(meta[mkt]["split_day"])
    c = load_c(mkt)
    day = c["day"].astype(int)
    is_ = day < split
    b = dict(
        split_day=split, split_date=A.day2date(split),
        n=int(len(day)), n_is=int(is_.sum()), n_oos=int((~is_).sum()),
        days=int(len(np.unique(day))), days_is=int(len(np.unique(day[is_]))),
        days_oos=int(len(np.unique(day[~is_]))),
        per_day=float(len(day) / max(len(np.unique(day)), 1)),
        hold1440_is=A.dayboot(day[is_], c["ret1440"][is_]) if is_.any() else None,
        hold1440_oos=A.dayboot(day[~is_], c["ret1440"][~is_]) if (~is_).any() else None,
        tr12_is=A.dayboot(day[is_], c["ret_tr12"][is_]) if is_.any() else None,
        tr12_oos=A.dayboot(day[~is_], c["ret_tr12"][~is_]) if (~is_).any() else None,
        dist_q={f"p{q}": float(np.nanpercentile(c["dist"], q)) for q in (10, 50, 90)},
        per_day_dates={},
    )
    cnt = {}
    for d_ in day:
        cnt[int(d_)] = cnt.get(int(d_), 0) + 1
    b["per_day_dates"] = {A.day2date(k): v for k, v in sorted(cnt.items())}

    # 경계 누수(IS 진입 · 24h 청산이 경계 이후)
    leak = int(((day < split) & (c["exit_cal"] // 1440 >= split)).sum()) if is_.any() else 0
    b["leak_hold1440"] = dict(n=leak, share=leak / max(int(is_.sum()), 1))
    b["oos_exit_beyond_data_end"] = int(((day >= split) & (c["exit_cal"] > c["entry_cal"].max() + 0)).sum()) if False else None
    # 진짜 데이터끝 절단: 청산이 격자 마지막 봉인 경우
    b["truncated_hold_lt_1400"] = int((c["hold1440"] < 1400).sum())
    R["markets"][mkt] = b
    print("=" * 90)
    print(f"{mkt}: n={b['n']} (IS {b['n_is']} / OOS {b['n_oos']})  일수 {b['days']} (IS {b['days_is']} / OOS {b['days_oos']})  {b['per_day']:.1f}건/일")
    for pol, k_is, k_oos in (("24h", "hold1440_is", "hold1440_oos"), ("tr12", "tr12_is", "tr12_oos")):
        a1, a2 = b[k_is], b[k_oos]
        f = lambda x: f"{x['mean']:6.2f} {['%.2f' % v for v in x['ci']]}" if x and x.get("mean") is not None else "  n/a"
        print(f"   {pol:5s} IS {f(a1)} | OOS {f(a2)}")
    print(f"   경계 누수 {leak}건({b['leak_hold1440']['share']*100:.1f}%) · 24h 미완(<1400분) {b['truncated_hold_lt_1400']}건")

# ── 오염 진단: 원 표본의 (sym,t) 에서 인과 dist 는 얼마인가
print("\n" + "=" * 90)
print("오염 진단 — 원(버그) 표본이 인과 기준에서도 '깊은 할인'인가")
R["contamination_diag"] = {}
for mkt in ["UP90", "UP", "KR", "US"]:
    old = A.load_exact(A.DEEP_FILES[mkt])
    syms = np.unique(old["sym"].astype(int))
    dmap = causal_dist_map(mkt, syms)
    dists = np.full(len(old["day"]), np.nan)
    for i in range(len(old["day"])):
        s = int(old["sym"][i])
        arr = dmap.get(s)
        if arr is not None:
            dists[i] = arr[int(old["t"][i])]
    ok = np.isfinite(dists)
    false_pos = ok & (dists > -10.0)
    R["contamination_diag"][mkt] = dict(
        n_old=int(len(old["day"])), n_checked=int(ok.sum()),
        share_false_positive=float(false_pos.sum() / max(ok.sum(), 1)),
        n_false_positive=int(false_pos.sum()),
        dist_true_p50=float(np.nanmedian(dists[ok])) if ok.any() else None,
        dist_bug_p50=float(np.nanmedian(old["dist_hi1440"][ok])) if ok.any() else None,
        mean_ret_1440_false_positive=float(np.nanmean(old["hold1440"][false_pos])) if false_pos.any() else None,
    )
    print(f"  {mkt}: 원 표본 {len(old['day'])}건 중 인과 확인 {int(ok.sum())}건 · "
          f"인과 기준 −10% 미달(가짜 신호) {int(false_pos.sum())}건 ({false_pos.mean()*100:.1f}%) | "
          f"dist 중앙 버그 {np.nanmedian(old['dist_hi1440'][ok]):.2f}% vs 인과 {np.nanmedian(dists[ok]):.2f}%")

# ── UP90/UP 중복(인과 표본)
print("\n" + "=" * 90)
g90 = A.Grid("UP90"); gup = A.Grid("UP")
c90, cup = load_c("UP90"), load_c("UP")
k90 = {(g90.syms[int(s)], int(t)) for s, t in zip(c90["sym"], c90["t"])}
kup = {(gup.syms[int(s)], int(t)) for s, t in zip(cup["sym"], cup["t"])}
both = k90 & kup
ov_lo, ov_hi = max(g90.cal[0], gup.cal[0]), min(g90.cal[-1], gup.cal[-1])
print(f"인과 표본 UP90 {len(k90)} / UP {len(kup)} · 동일(종목·분) 중복 {len(both)}")
R["overlap_causal"] = dict(up90=len(k90), up=len(kup), exact_dup=len(both),
                           window=[A.day2date(ov_lo // 1440), A.day2date(ov_hi // 1440)])

json.dump(R, open(os.path.join(A.HERE, "out_causal_stats.json"), "w"), ensure_ascii=False, indent=1)
print("\nwrote out_causal_stats.json")
