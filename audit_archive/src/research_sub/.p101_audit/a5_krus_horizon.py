#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""⑤ KR·US 24시간 보유: '시계 1440분' vs '장중 거래분 1440분' 재현 (읽기 전용)."""
from __future__ import annotations

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import audit_common as A  # noqa: E402

meta = json.load(open(os.path.join(A.P101, "out", "meta.json")))
R = {"generated_kst": "2026-11-28", "part": "5_kr_us_horizon", "markets": {}}

for mkt in ["KR", "US"]:
    d = A.load_exact(A.DEEP_FILES[mkt])
    g = A.Grid(mkt)
    cost = A.COST[mkt]
    rows = []
    ntr = len(d["day"])
    for i in range(ntr):
        nm = g.syms[int(d["sym"][i])]
        e = g.entry_index(nm, int(d["t"][i]))
        if e is None:
            continue
        j = g.col_of[nm]
        close = g.close[:, j].astype(np.float64)
        e_px = close[e]
        rec = dict(sym=nm, day=int(d["day"][i]), entry_cal=int(g.cal[e]), entry_px=float(e_px),
                   npz1440=float(d["hold1440"][i]) if np.isfinite(d["hold1440"][i]) else None,
                   npz_tr12=float(d["tr12"][i]) if np.isfinite(d["tr12"][i]) else None)
        # (a) 시계 1440분: cal[e]+1440 이하 마지막 봉
        xc, hc = g.exit_clock(nm, e, 1440)
        rec["clock_cal"] = int(g.cal[xc]); rec["clock_hold"] = int(hc)
        rec["ret_clock"] = (close[xc] / e_px - 1.0) * 100.0 - cost
        # (a2) 시계 1440분 · 진정한 24h: 마감이 휴장에 걸리면 **다음 개장 첫 봉**에 청산
        j2 = int(np.searchsorted(g.cal, g.cal[e] + 1440, side="left"))
        while j2 < len(g.cal) and not g.keep[j2, j]:
            j2 += 1
        if j2 >= len(g.cal):
            j2 = xc
        rec["next_cal"] = int(g.cal[j2]); rec["next_hold"] = int(g.cal[j2] - g.cal[e])
        rec["ret_next"] = (close[j2] / e_px - 1.0) * 100.0 - cost
        nrows = len(g.rows(nm))
        j0 = int(np.searchsorted(g.rows(nm), e, side="right"))
        rec["n_avail"] = nrows - j0
        rec["tm_complete"] = bool(nrows - j0 >= 1440)
        rec["clock_complete"] = bool(g.cal[-1] >= g.cal[e] + 1440)
        # (b) 장중 거래분 1440분
        xt, ht = g.exit_trademin(nm, e, 1440)
        rec["tm_cal"] = int(g.cal[xt]); rec["tm_hold"] = int(ht)
        rec["ret_tm"] = (close[xt] / e_px - 1.0) * 100.0 - cost
        # 참고: 1세션(390분)·2세션(780분) 거래분
        for mlabel, mm in (("tm390", 390), ("tm780", 780)):
            xx, hh = g.exit_trademin(nm, e, mm)
            rec[f"ret_{mlabel}"] = (close[xx] / e_px - 1.0) * 100.0 - cost
        # 세션 경계 횟수(진입일~청산일 거래일 수)
        days_between = len(np.unique(g.cal[e:xt + 1] // 1440)) if xt > e else 1
        rec["session_days"] = int(days_between)
        rows.append(rec)

    def ms(key, sub=None):
        x = np.array([r[key] for r in rows if (sub is None or r[sub])], float)
        x = x[np.isfinite(x)]
        return dict(n=int(len(x)), mean=float(x.mean()), median=float(np.median(x)),
                    win=float((x > 0).mean()), sd=float(x.std()))

    split = int(meta[mkt]["split_day"])
    for r in rows:
        r["is_"] = r["day"] < split
    block_isoos = {}
    for lab in ("clock", "ret_next", "ret_tm", "ret_tm390", "ret_tm780"):
        key = lab if lab.startswith("ret_") else "ret_clock"
        block_isoos[lab] = dict(IS=ms(key, "is_"), OOS=None)
        o = np.array([(not r["is_"]) for r in rows])
        x = np.array([r[key] for r in rows], float)[o]
        x = x[np.isfinite(x)]
        block_isoos[lab]["OOS"] = dict(n=int(len(x)), mean=float(x.mean()), median=float(np.median(x)),
                                       win=float((x > 0).mean()))

    clk = np.array([r["ret_clock"] for r in rows], float)
    tm = np.array([r["ret_tm"] for r in rows], float)
    hold = np.array([r["clock_hold"] for r in rows], float)
    tmhold = np.array([r["tm_hold"] for r in rows], float)
    # npz 재현 검증
    ok = np.array([r["npz1440"] for r in rows], float)
    diff = np.abs(ok - clk)
    block = dict(
        n=len(rows),
        clock=dict(stats=ms("ret_clock"),
                   hold_p10=float(np.percentile(hold, 10)), hold_p50=float(np.percentile(hold, 50)),
                   hold_p90=float(np.percentile(hold, 90)),
                   share_hold_lt_1440=float((hold < 1440).mean()),
                   share_hold_lt_720=float((hold < 720).mean()),
                   share_hold_lt_390=float((hold < 390).mean())),
        trademin=dict(stats=ms("ret_tm"),
                      hold_clock_p10=float(np.percentile(tmhold, 10)),
                      hold_clock_p50=float(np.percentile(tmhold, 50)),
                      hold_clock_p90=float(np.percentile(tmhold, 90)),
                      days_p50=float(np.median([r["session_days"] for r in rows])),
                      share_days_ge3=float(np.mean([r["session_days"] >= 3 for r in rows]))),
        one_session=ms("ret_tm390"), two_session=ms("ret_tm780"),
        clock_next_open=dict(stats=ms("ret_next"),
                             hold_p50=float(np.percentile([r["next_hold"] for r in rows], 50)),
                             share_hold_gt_1440=float(np.mean([r["next_hold"] > 1440 for r in rows]))),
        reproduce_max_abs_diff=float(np.nanmax(diff)),
        reproduce_share_within_0p01=float(np.mean(diff <= 0.01)),
        split_day=split, split_date=A.day2date(split), isoos=block_isoos,
        complete=dict(
            tm_share=float(np.mean([r["tm_complete"] for r in rows])),
            clock_share=float(np.mean([r["clock_complete"] for r in rows])),
            tm_only=ms("ret_tm", "tm_complete"),
            clock_only=ms("ret_clock", "clock_complete"),
            next_only=ms("ret_next", "clock_complete")),
    )
    R["markets"][mkt] = block
    print("=" * 90)
    print(f"{mkt}: 표본 {len(rows)} | npz hold1440 재현 최대오차 {block['reproduce_max_abs_diff']:.4f}%p "
          f"(0.01 이내 {block['reproduce_share_within_0p01']*100:.1f}%)")
    for lab in ("clock", "trademin", "clock_next_open"):
        s = block[lab]["stats"]
        print(f"  {lab:15s} 평균 {s['mean']:6.2f}% 중앙 {s['median']:6.2f}% 승률 {s['win']*100:4.1f}%")
    print(f"  시계 보유 실제 분포 p10/50/90 = {block['clock']['hold_p10']:.0f}/{block['clock']['hold_p50']:.0f}/{block['clock']['hold_p90']:.0f}분, "
          f"<1440분 {block['clock']['share_hold_lt_1440']*100:.1f}%, <720분 {block['clock']['share_hold_lt_720']*100:.1f}%, <390분 {block['clock']['share_hold_lt_390']*100:.1f}%")
    print(f"  거래분 1440의 실제 경과(시계) p10/50/90 = {block['trademin']['hold_clock_p10']:.0f}/{block['trademin']['hold_clock_p50']:.0f}/{block['trademin']['hold_clock_p90']:.0f}분, "
          f"거래일수 중앙 {block['trademin']['days_p50']:.0f}일, ≥3거래일 {block['trademin']['share_days_ge3']*100:.0f}%")
    print(f"  참고 1세션(390분) 평균 {block['one_session']['mean']:.2f}% | 2세션(780분) {block['two_session']['mean']:.2f}%")
    c = block["complete"]
    print(f"  완결 표본(중도 절단 제외) 비중: 거래분 {c['tm_share']*100:.0f}% · 시계 {c['clock_share']*100:.0f}%"
          f" | 완결만: 시계 {c['clock_only']['mean']:.2f}% (n={c['clock_only']['n']}) / 다음개장 {c['next_only']['mean']:.2f}% / 거래분 {c['tm_only']['mean']:.2f}%")
    print("  IS/OOS( split %s ):" % block["split_date"])
    for lab in ("clock", "ret_next", "ret_tm"):
        a, b = block_isoos[lab]["IS"], block_isoos[lab]["OOS"]
        print(f"    {lab:9s} IS n={a['n']:4d} {a['mean']:6.2f}% | OOS n={b['n']:4d} {b['mean']:6.2f}%")
    R["markets"][mkt]["gap_collapse"] = dict(
        share_deadline_in_gap=block["clock"]["share_hold_lt_1440"],
        share_next_open_gt_1440=block["clock_next_open"]["share_hold_gt_1440"],
        next_open_hold_p50=block["clock_next_open"]["hold_p50"])

json.dump(R, open(os.path.join(A.HERE, "out_part5.json"), "w"), ensure_ascii=False, indent=1)
print("\nwrote out_part5.json")
