#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P108 동결 5공식 Shadow 관측기 회귀시험 (2026-12-02).

T1 동결 해시 — 조건·청산·비용 정의가 바뀌면 해시가 바뀐다(계보 고정 확인)
T2 코호트 분리 — 동결 시각 이전은 reference, 이후는 forward
T3 관측 기록 — 같은 (arm, 종목, 봉)은 한 번만 남고 재실행이 중복을 만들지 않는다
T4 요약 — reference/forward 통계가 따로 계산되고 live_enabled=false 다
T5 제외 목록 — 승격 6건·보류 3건이 실전 후보 제외로 표시된다
"""
import hashlib
import importlib.util
import json
import sqlite3
import sys
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd

WS = Path("/workspace")
spec = importlib.util.spec_from_file_location("p108_shadow_arms", WS / "research" / "p108_shadow_arms.py")
SA = importlib.util.module_from_spec(spec)
spec.loader.exec_module(SA)

PASS, FAIL = [], []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(f"{'PASS' if cond else 'FAIL'} {name} {detail}")


def make_engine_db(path: Path):
    """작은 가짜 원장 — 11-27(참조) 3행 + 12-03 00:30(동결 이후) 1행."""
    c = sqlite3.connect(str(path))
    cols = ["symbol", "bar_ts", "day_i", "entry_ts", "cost_pct", "x5_gross", "lab5_120"] + \
           [f"f{i}" for i in range(18)] + [f"m{i}" for i in range(14)]
    c.execute("create table p108_samples(" + ",".join(f"{x} REAL" if x not in ("symbol",) else "symbol TEXT"
                                                      for x in cols) + ")"
              if False else
              "create table p108_samples(symbol TEXT, bar_ts INTEGER, day_i INTEGER, entry_ts INTEGER,"
              " cost_pct REAL, x5_gross REAL, lab5_120 INTEGER,"
              + ",".join(f"f{i} REAL" for i in range(18)) + ","
              + ",".join(f"m{i} REAL" for i in range(14)) + ")")
    rows = []
    base = {"f13": -0.15, "f10": 0.5, "f7": 1.2, "m2": 17.0, "m3": 0.2, "m0": 30.0, "m10": 1.2}
    for k, (ts, day) in enumerate([(1795760000, 20784), (1795760600, 20784), (1795761200, 20784),
                                   (1796220600, 20790)]):
        d = {"symbol": "KRW-T", "bar_ts": ts, "day_i": day, "entry_ts": ts + 120,
             "cost_pct": 0.3, "x5_gross": 5.0 if k % 2 == 0 else -2.0, "lab5_120": 1 if k % 2 == 0 else 0}
        d.update({f"f{i}": np.nan for i in range(18)})
        d.update({f"m{i}": np.nan for i in range(14)})
        for kk, v in base.items():
            d[kk] = v
        rows.append(d)
    df = pd.DataFrame(rows)
    df.to_sql("p108_samples", c, if_exists="append", index=False)
    c.commit()
    c.close()


def main():
    tmp = Path(tempfile.mkdtemp(prefix="p108sa_test_"))
    make_engine_db(tmp / "p108_engine.db")

    # T1 해시
    h1 = SA.spec_hash("A")
    check("T1-1 동결 해시 16자", len(h1) == 16 and all(ch in "0123456789abcdef" for ch in h1), h1)
    check("T1-2 조건 변경 → 해시 변경", (lambda old: (SA.ARMS["A"]["conds"][0].update({"thr": -0.2}),
                                                   SA.spec_hash("A"))[1] != old)(h1))
    SA.ARMS["A"]["conds"][0]["thr"] = -0.10843373835086823     # 원복
    check("T1-3 원복 → 해시 복귀", SA.spec_hash("A") == h1)

    # T2/T3/T4
    r1 = SA.update(tmp, budget=5)
    c = sqlite3.connect(str(tmp / "p108_shadow_arms.db"))
    ref = c.execute("select count(*) from p108_shadow_obs where cohort='reference'").fetchone()[0]
    fwd = c.execute("select count(*) from p108_shadow_obs where cohort='forward'").fetchone()[0]
    c.close()
    check("T2-1 reference 코호트", ref > 0, f"ref={ref}")
    check("T2-2 forward 코호트", fwd > 0, f"fwd={fwd}")
    check("T3-1 재실행 중복 없음", (lambda: (SA.update(tmp, budget=5),
                                          sqlite3.connect(str(tmp / "p108_shadow_arms.db"))
                                          .execute("select count(*) from p108_shadow_obs").fetchone()[0] == ref + fwd)[1])())
    check("T4-1 live_enabled=false", r1.get("live_enabled") is False)
    j = json.loads((tmp / "p108_shadow_arms.json").read_text(encoding="utf-8"))
    check("T4-2 코호트 통계 분리", j["arms"]["A"]["reference"]["n"] >= 1 and j["arms"]["A"]["forward"]["n"] >= 1)
    check("T4-3 판정 규칙 문구", "forward" in j["rule"])
    # T5
    ex = j["excluded_live_candidate"]
    check("T5-1 승격 6건 제외", len(ex["promoted"]) == 6)
    check("T5-2 보류 3건 제외", len(ex["hold"]) == 3)
    check("T5-3 제외 사유 존재", all(v for v in ex["promoted"].values()))

    print(f"\n{len(PASS)}/{len(PASS)+len(FAIL)} PASS")
    return 0 if not FAIL else 1


if __name__ == "__main__":
    sys.exit(main())
