#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""#13 1단계 — US 프리마켓 volume=0 실측 감사.

질문: ①프리마켓 봉 수·volume=0 비율 ②volume=0 구간의 경계(시간대별)
      ③volume=0인데 가격이 움직이는가(=필드 미기재 결함인가, 실제 무거래인가)
      ④현행 파이프라인(거래대금 게이트·P1~P5)이 프리마켓에서 신호를 낼 수 있는가
산출: out/us_pre_audit.json
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from t3_common import OUT, US_ARC, US_DB, US_ET_OFF, ro

BUCKETS = [(240, 300), (300, 360), (360, 420), (420, 480), (480, 540),
           (540, 570), (570, 600)]


def main():
    out = dict(markets={}, note="")
    for tag, db in (("us_1m", US_DB), ("us_archive", US_ARC)):
        con = ro(db)
        q = """
        SELECT substr(ts_kst,1,10) AS d,
               ((ts_utc + :off)/60)%1440 AS mod,
               count(*) AS n,
               sum(CASE WHEN volume=0 THEN 1 ELSE 0 END) AS z,
               sum(CASE WHEN close<>open THEN 1 ELSE 0 END) AS moved,
               sum(CASE WHEN high>low THEN 1 ELSE 0 END) AS hl
        FROM candles_1m
        WHERE ((ts_utc + :off)/60)%1440 >= 240 AND ((ts_utc + :off)/60)%1440 < 960
        GROUP BY d, mod
        """
        rows = con.execute(q, {"off": US_ET_OFF}).fetchall()
        con.close()
        bucket = {}
        days = {}
        tot = dict(pre=0, pre_zero=0, pre_moved=0, reg=0, reg_zero=0, reg_moved=0)
        for d, mod, n, z, moved, hl in rows:
            hour = int(mod) // 60
            inpre = 240 <= mod < 570
            b = None
            for lo, hi in BUCKETS:
                if lo <= mod < hi:
                    b = f"{lo//60:02d}:{(lo%60):02d}-{hi//60:02d}:{(hi%60):02d}ET"
            if b:
                r = bucket.setdefault(b, dict(n=0, zero=0, moved=0))
                r["n"] += n; r["zero"] += z; r["moved"] += moved
            dd = days.setdefault(d, dict(pre=0, pre_zero=0, reg=0, reg_zero=0, syms=set()))
            if inpre:
                tot["pre"] += n; tot["pre_zero"] += z; tot["pre_moved"] += moved
                dd["pre"] += n; dd["pre_zero"] += z
            else:
                tot["reg"] += n; tot["reg_zero"] += z; tot["reg_moved"] += moved
                dd["reg"] += n; dd["reg_zero"] += z
        for b in bucket:
            r = bucket[b]
            r["zero_pct"] = round(r["zero"] / max(r["n"], 1) * 100, 2)
            r["moved_pct"] = round(r["moved"] / max(r["n"], 1) * 100, 2)
        for k in ("pre", "reg"):
            tot[f"{k}_zero_pct"] = round(tot[f"{k}_zero"] / max(tot[k], 1) * 100, 2)
            tot[f"{k}_moved_pct"] = round(tot[f"{k}_moved"] / max(tot[k], 1) * 100, 2)
        out["markets"][tag] = dict(total=tot, by_bucket=bucket,
                                   by_day={d: dict(pre=v["pre"], pre_zero=v["pre_zero"],
                                                   reg=v["reg"], reg_zero=v["reg_zero"])
                                           for d, v in sorted(days.items())})
        print(tag, tot)
        for b in BUCKETS:
            key = f"{b[0]//60:02d}:{(b[0]%60):02d}ET-{b[1]//60:02d}:{(b[1]%60):02d}ET"
            if key in bucket:
                print("  ", key, bucket[key])
    json.dump(out, open(f"{OUT}/us_pre_audit.json", "w"), ensure_ascii=False, indent=1)

    # ── 두 파일 합집합(중복 제거) 프리마켓 봉 수
    con = ro(US_DB)
    con.execute(f"ATTACH DATABASE 'file:{US_ARC}?mode=ro' AS arc")
    q = f"""
    SELECT count(*) FROM (
      SELECT symbol, ts_utc FROM main.candles_1m
        WHERE ((ts_utc + {US_ET_OFF})/60)%1440 >= 240 AND ((ts_utc + {US_ET_OFF})/60)%1440 < 570
      UNION
      SELECT symbol, ts_utc FROM arc.candles_1m
        WHERE ((ts_utc + {US_ET_OFF})/60)%1440 >= 240 AND ((ts_utc + {US_ET_OFF})/60)%1440 < 570)
    """
    u = con.execute(q).fetchone()[0]
    q2 = f"""
    SELECT count(*) FROM (
      SELECT symbol, ts_utc FROM main.candles_1m
      UNION
      SELECT symbol, ts_utc FROM arc.candles_1m)
    """
    uall = con.execute(q2).fetchone()[0]
    con.close()
    out["union"] = dict(premarket_bars_distinct=int(u), all_bars_distinct=int(uall))
    json.dump(out, open(f"{OUT}/us_pre_audit.json", "w"), ensure_ascii=False, indent=1)
    print("union", out["union"])


if __name__ == "__main__":
    main()
