#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""① P101 백데이터 날짜 집계 정정 · 경계 누수 · 중복 점검 (읽기 전용)."""
from __future__ import annotations

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import audit_common as A  # noqa: E402

R = {"generated_kst": "2026-11-28", "part": "1_dates_boundary_overlap", "markets": {}}


def dt_str(cal):
    import datetime as dt
    return (A.EPOCH + dt.timedelta(days=int(cal) // 1440, minutes=int(cal) % 1440)).strftime("%Y-%m-%d %H:%M")


def section(name):
    print("\n" + "=" * 78)
    print(name)
    print("=" * 78)


for mkt in ["UP90", "UP", "KR", "US"]:
    d = A.load_exact(A.DEEP_FILES[mkt])
    meta = json.load(open(os.path.join(A.P101, "out", "meta.json")))[mkt]
    split = meta["split_day"]
    days = d["day"].astype(int)
    udays = np.unique(days)
    is_mask = days < split
    oos_mask = days >= split
    per_day = {int(x): int((days == x).sum()) for x in udays}
    block = dict(
        n=int(len(days)), n_is=int(is_mask.sum()), n_oos=int(oos_mask.sum()),
        n_days=int(len(udays)), n_days_is=int(len(np.unique(days[is_mask]))), n_days_oos=int(len(np.unique(days[oos_mask]))),
        split_day=int(split), split_date=A.day2date(split),
        per_day_dates={A.day2date(k): v for k, v in per_day.items()},
        days_is=[A.day2date(x) for x in np.unique(days[is_mask])],
        days_oos=[A.day2date(x) for x in np.unique(days[oos_mask])],
        hold1440_is_mean=float(d["hold1440"][is_mask].mean()) if is_mask.any() else None,
        hold1440_oos_mean=float(d["hold1440"][oos_mask].mean()) if oos_mask.any() else None,
        tr12_is_mean=float(d["tr12"][is_mask].mean()) if is_mask.any() else None,
        tr12_oos_mean=float(d["tr12"][oos_mask].mean()) if oos_mask.any() else None,
    )
    R["markets"][mkt] = block
    section(f"{mkt} — 실제 파일 {A.DEEP_FILES[mkt]}")
    print(f"rows {len(days)}  IS {block['n_is']} / OOS {block['n_oos']}   "
          f"distinct days {block['n_days']} (IS {block['n_days_is']} / OOS {block['n_days_oos']})  split {block['split_date']}")
    print("  IS mean hold1440 %.2f  tr12 %.2f | OOS mean hold1440 %.2f  tr12 %.2f" % (
        block["hold1440_is_mean"] or float("nan"), block["tr12_is_mean"] or float("nan"),
        block["hold1440_oos_mean"] or float("nan"), block["tr12_oos_mean"] or float("nan")))
    print("  per-day:", ", ".join(f"{A.day2date(k)[5:]}:{v}" for k, v in per_day.items()))

# ── UP 오염 재구성
section("UP 글롭 오염 재구성 (원 analyze.load 과 동일 경로)")
globbed, files = A.load_glob("deep", "UP")
print("matched files:", files)
up_only = A.load_exact(A.DEEP_FILES["UP"])
up90 = A.load_exact(A.DEEP_FILES["UP90"])
print(f"deep_UP.npz {len(up_only['day'])} + deep_UP90.npz {len(up90['day'])} = {len(up_only['day'])+len(up90['day'])} vs 글롭 로더 {len(globbed['day'])}")
print("글롭 로더의 day 고유일수", len(np.unique(globbed["day"])))
extra = np.load(os.path.join(A.OUT, "deep_UP90_extra.npz"))
print("deep_UP90_extra.npz keys:", extra.files, {k: extra[k].shape for k in extra.files})
R["up_contamination"] = dict(
    glob_files=files, glob_rows=int(len(globbed["day"])),
    up_only_rows=int(len(up_only["day"])), up90_rows=int(len(up90["day"])),
    glob_distinct_days=int(len(np.unique(globbed["day"]))),
    glob_distinct_days_is=int(len(np.unique(globbed["day"][globbed["day"] < 20777]))),
    glob_distinct_days_oos=int(len(np.unique(globbed["day"][globbed["day"] >= 20777]))),
    extra_keys=list(extra.files), extra_rows=int(extra["tv60"].shape[0]) if "tv60" in extra.files else 0,
    note="deep_UP* 글롭이 deep_UP90.npz(1,583행)를 함께 집어 UP 20일 표본이 UP90 표본으로 오염. "
         "UP IS 88일 = UP90 IS 55일 ∪ UP 자체 12일(11-09~11-19 중 신호일).")
print("글롭 IS 고유일", R["up_contamination"]["glob_distinct_days_is"], "OOS 고유일", R["up_contamination"]["glob_distinct_days_oos"])

# ── UP90 vs UP 중복
section("UP90 ↔ UP 날짜·거래 중복")
g90 = A.Grid("UP90")
gup = A.Grid("UP")
s90 = [g90.syms[i] for i in up90["sym"]]
sup = [gup.syms[i] for i in up_only["sym"]]
cal90 = g90.cal[up90["t"].astype(int)]
calup = gup.cal[up_only["t"].astype(int)]
print("UP90 symbols", len(g90.syms), "UP symbols", len(gup.syms),
      "교집합", len(set(g90.syms) & set(gup.syms)))
ov_lo, ov_hi = max(g90.cal[0], gup.cal[0]), min(g90.cal[-1], gup.cal[-1])
print("UP90 기간", A.day2date(g90.cal[0] // 1440), "~", A.day2date(g90.cal[-1] // 1440),
      "| UP 기간", A.day2date(gup.cal[0] // 1440), "~", A.day2date(gup.cal[-1] // 1440))
print("겹치는 시계 구간", A.day2date(ov_lo // 1440), "~", A.day2date(ov_hi // 1440),
      f"({(ov_hi-ov_lo)/1440:.0f}일)")
key90 = {(s, c) for s, c in zip(s90, cal90)}
keyup = {(s, c) for s, c in zip(sup, calup)}
both = key90 & keyup
in_window_90 = sum(1 for c in cal90 if ov_lo <= c <= ov_hi)
print(f"UP90 거래 {len(cal90)}건 중 UP 구간 내 {in_window_90}건")
print(f"완전 동일(종목·동일 분) 중복 {len(both)}건")
print(f"UP 자체 {len(calup)}건 중 UP90 구간 내 {(np.array([ov_lo<=c<=ov_hi for c in calup])).sum()}건")
R["overlap"] = dict(
    sym_intersection=len(set(g90.syms) & set(gup.syms)),
    up90_n=int(len(cal90)), up_n=int(len(calup)),
    up90_in_up_window=int(in_window_90), exact_dup=int(len(both)),
    up_in_up90_window=int(np.array([ov_lo <= c <= ov_hi for c in calup]).sum()),
    window=[A.day2date(ov_lo // 1440), A.day2date(ov_hi // 1440)],
    both_sample=sorted([(s, A.day2date(c // 1440)) for s, c in list(both)[:10]]),
)

# ── 경계 누수: IS 진입이 청산에서 OOS 로 넘어간 건수
section("경계 누수 (IS 진입 · 24h/트레일 청산이 OOS 경계를 넘은 건수)")
R["leakage"] = {}
for mkt in ["UP90", "UP", "KR", "US"]:
    d = A.deep if False else A.load_exact(A.DEEP_FILES[mkt])
    meta = json.load(open(os.path.join(A.P101, "out", "meta.json")))[mkt]
    split = int(meta["split_day"])
    g = A.Grid(mkt)
    day = d["day"].astype(int)
    t = d["t"].astype(int)
    sym = d["sym"].astype(int)
    is_idx = np.flatnonzero(day < split)
    oos_idx = np.flatnonzero(day >= split)
    out = dict(n_is=int(len(is_idx)), n_oos=int(len(oos_idx)))
    for pol, col in (("hold1440", "hold1440_h"), ("tr12", "tr12_h"), ("hold120", "hold120_h")):
        if col not in d:
            continue
        hold = d[col]
        leak_entries = []
        truncated = 0
        for i in is_idx:
            nm, tt = g.syms[int(sym[i])], int(t[i])
            e = g.entry_index(nm, tt)
            if e is None:
                continue
            enter_cal = g.cal[e]
            exit_cal = enter_cal + int(round(hold[i]))
            if exit_cal // 1440 >= split:
                leak_entries.append(dict(sym=nm, entry=dt_str(enter_cal), exit=dt_str(exit_cal),
                                         hold=int(hold[i]), ret=float(d[pol][i])))
            if hold[i] < 0.99 * dict(hold1440=1440, tr12=1440, hold120=120)[pol] and pol != "tr12":
                truncated += 1
        out[pol] = dict(leak=len(leak_entries), leak_share=len(leak_entries) / max(len(is_idx), 1),
                        leak_sum_ret=float(sum(x["ret"] for x in leak_entries)),
                        leak_mean_ret=float(np.mean([x["ret"] for x in leak_entries])) if leak_entries else None,
                        examples=leak_entries[:5], truncated_is=truncated)
    # OOS 진입이 데이터 끝에서 절단됐는지(청산 미완)
    end_cal = g.cal[-1]
    cut = 0
    for i in oos_idx:
        e = g.entry_index(g.syms[int(sym[i])], int(t[i]))
        if e is not None and g.cal[e] + 1440 > end_cal:
            cut += 1
    out["oos_entry_exit_beyond_data_end"] = int(cut)
    R["leakage"][mkt] = out
    print(f"{mkt}: IS {out['n_is']}건 | hold1440 누수 {out['hold1440']['leak']}건 "
          f"({out['hold1440']['leak_share']*100:.1f}%, 누수군 평균 {out['hold1440']['leak_mean_ret']:.2f}%) "
          f"| tr12 누수 {out['tr12']['leak']}건 | IS 24h 미완(데이터끝) {out['hold1440']['truncated_is']}건 "
          f"| OOS 진입·데이터끝 절단 {cut}건")
    if out["hold1440"]["examples"]:
        for x in out["hold1440"]["examples"][:3]:
            print("   ex)", x)


json.dump(R, open(os.path.join(A.HERE, "out_part1.json"), "w"), ensure_ascii=False, indent=1)
print("\nwrote out_part1.json")
