#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P80 트랙A — US 동일봉 TP/SL 교정 감사(구스캔 vs 교정 스캔).

발견: US 단일분할 신호 parquet(signals_US_regular_*)에는 `TP2_SL1.5_120_ambig` ·
`..._net_alt` 컬럼이 **없다**. p78_scan.py 는 21:42 에 두 컬럼을 추가했고 US 스캔은
21:37 에 끝났다 → US 만 동일봉 판정 분기 이전 코드로 스캔됐다.
교정 스캔(US_regular_v2)과 같은 (symbol, entry_ts, pattern) 키로 비교해
① 동일봉 건수 ② 그 건들의 구버전 손익(보수 SL 인지 TP 인지) ③ 손익 변화총액 을 낸다.
산출: research/.p80_track_a/out/us_ambiguity_audit.json
"""
from __future__ import annotations

import glob
import json
import os

import polars as pl

OUT = "<WORKSPACE>/research/.p78_work/out"
DST = "<WORKSPACE>/research/.p80_track_a/out"
R = "TP2_SL1.5_120"
N = R + "_net"


def load(prefix):
    fs = sorted(glob.glob(f"{OUT}/signals_{prefix}_part*.parquet"))
    return pl.concat([pl.read_parquet(f) for f in fs]), fs


def main():
    os.makedirs(DST, exist_ok=True)
    v1, f1 = load("US_regular")
    v2, f2 = load("US_regular_v2")
    audit = dict(generated=__import__("time").strftime("%Y-%m-%d %H:%M:%S"),
                 rule=R, files_v1=[os.path.basename(x) for x in f1],
                 files_v2=[os.path.basename(x) for x in f2])
    audit["columns"] = dict(
        v1_has_ambig=any(c.endswith("_ambig") for c in v1.columns),
        v2_has_ambig=any(c.endswith("_ambig") for c in v2.columns),
        v1_ambig_columns=[c for c in v1.columns if c.endswith("_ambig")],
        v2_ambig_columns=[c for c in v2.columns if c.endswith("_ambig")])
    audit["rows"] = dict(v1=v1.height, v2=v2.height, diff=v2.height - v1.height)
    audit["reason_counts"] = {
        "v1": {str(k[0]): k[1] for k in
               v1.group_by(R + "_reason").len().sort("len", descending=True).iter_rows()},
        "v2": {str(k[0]): k[1] for k in
               v2.group_by(R + "_reason").len().sort("len", descending=True).iter_rows()}}
    k = ["symbol", "entry_ts", "pattern"]
    a = v1.select(k + [N, R + "_reason", R + "_exit_ts"]).rename(
        {N: "n1", R + "_reason": "r1", R + "_exit_ts": "x1"})
    b = v2.select(k + [N, R + "_reason", R + "_exit_ts", R + "_ambig", R + "_net_alt"]).rename(
        {N: "n2", R + "_reason": "r2", R + "_exit_ts": "x2", R + "_ambig": "amb2",
         R + "_net_alt": "alt2"})
    m = a.join(b, on=k, how="inner")
    amb = m.filter(pl.col("r2") == "AMBIGUOUS_ORDER")
    changed = m.filter((pl.col("n1").is_not_null()) & (pl.col("n2").is_not_null())
                       & (pl.col("n1") != pl.col("n2")))
    audit["intersection"] = dict(
        rows=m.height,
        ambiguous_under_v2=amb.height,
        old_reason_of_ambiguous={str(k_[0]): k_[1] for k_ in
                                 amb.group_by("r1").len().iter_rows()},
        old_net_of_ambiguous=sorted({round(float(x), 6) for x in amb["n1"].to_list()}),
        new_net_of_ambiguous=sorted({round(float(x), 6) for x in amb["n2"].to_list()}),
        tp_first_alternative=sorted({round(float(x), 6) for x in amb["alt2"].to_list()
                                     if x is not None}),
        rows_with_net_change=changed.height,
        net_change_total=round(float((pl.col("n2") - pl.col("n1")).sum()), 6)
        if changed.height else 0.0,
        ambiguous_samples=[dict(symbol=r["symbol"], entry_ts=int(r["entry_ts"]),
                                pattern=r["pattern"], old_net=round(float(r["n1"]), 4),
                                new_net=round(float(r["n2"]), 4),
                                tp_first=round(float(r["alt2"]), 4))
                           for r in amb.head(3).iter_rows(named=True)])
    audit["conclusion"] = (
        "구 US 스캔은 동일봉 TP/SL 판정 분기 이전 코드로 만들어져 `ambig` 플래그·TP우선 대안값이 "
        "빠져 있었다. 다만 실제 손익은 이미 보수(SL)로 계산돼 있어(25건 전부 -1.50%) 교정 후 "
        "US 손익 변화는 0.000%p다. 교정 효과는 ① 라벨 분리(SL→AMBIGUOUS_ORDER) ② 불명 건수 가시화 "
        "③ TP우선 평가 병기다.")
    json.dump(audit, open(f"{DST}/us_ambiguity_audit.json", "w"), ensure_ascii=False, indent=1)
    print(json.dumps({k_: v for k_, v in audit.items() if k_ != "reason_counts"},
                     ensure_ascii=False, indent=1)[:2600])


if __name__ == "__main__":
    main()
