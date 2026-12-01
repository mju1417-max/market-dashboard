#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.bk18/panel_boundary_check.py — 재계산 vs 저장 패널 '경계 1행' 규명(19차).

18차 보고의 "감사 재계산 15,055행 vs 재패널 적재 15,054행 — 경계 1봉 차이" 가설을
**실제 행 단위로** 확인한다. 대상은 현재 원장(state/knowledge.db)의 DEV 구간.

  A. 감사 방식(직접 호출): AR.panel_rows(sym, rows, lo, hi-60, dopen) 한 번에 계산
  B. 저장 방식(청크 적재): research_panel 에 실제로 들어간 행
  → 차집합의 (종목, 시각)과 그 시각이 청크 경계/구간 시작/구간 끝 중 어디인지 출력.

사용: python3 research/.bk18/panel_boundary_check.py [--json out.json]
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
R = WS / "research"
sys.path.insert(0, str(R))
import auto_researcher as AR          # noqa: E402
import online_evaluator as OE         # noqa: E402

LIVE = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
KST = AR._dt.timezone(AR._dt.timedelta(hours=9))


def kst(ts):
    return AR._dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--fwd", type=int, default=300, help="전방 읽기 여유(초). 300=감사 방식, 3600=전방60봉")
    ap.add_argument("--db", default=str(LIVE))
    ap.add_argument("--json", default=None)
    a = ap.parse_args(argv)
    FWD = a.fwd
    if not a.json:
        a.json = str(R / ".bk18" / ("panel_boundary_check_f%d.json" % FWD))
    lc = sqlite3.connect(f"file:{a.db}?mode=ro", uri=True)
    d0 = int(AR.meta_get(lc, "UP", "dev_day_i_start", 0))
    d1 = int(AR.meta_get(lc, "UP", "dev_day_i_end", 0))
    lo = AR.day_start_ts("UP", d0)
    hi = AR.day_start_ts("UP", d1) + 86400
    stored = {(r[0], int(r[1])) for r in lc.execute(
        "select symbol,bar_ts from research_panel where market='UP' and day_i between ? and ?", (d0, d1))}
    lc.close()

    op = sqlite3.connect(f"file:{AR.MARKETS['UP']['db']}?mode=ro", uri=True)
    dopen = AR.day_open_map(op, "UP", lo, hi)
    syms = [r[0] for r in op.execute(
        "select distinct market from candles_1m where ts_utc>=? and ts_utc<? order by market",
        (AR.fmt_ts("UP", lo), AR.fmt_ts("UP", hi)))]
    recomp = set()
    per_sym = []
    for sym in syms:
        rows = AR.read_rows(op, "UP", key=sym, lo=lo - 3600, hi=hi + FWD)
        if len(rows) == 0:
            continue
        A = AR.to_arrays(np.array(rows, dtype=object))
        got = AR.panel_rows("UP", sym, A, lo, hi - 60, dopen)
        for r in got:
            recomp.add((r[1], int(r[2])))
        per_sym.append(dict(symbol=sym, recomputed=len(got),
                            stored=sum(1 for s in stored if s[0] == sym)))
    op.close()

    only_re = sorted(recomp - stored)
    only_st = sorted(stored - recomp)
    ck = None
    lc2 = sqlite3.connect(f"file:{a.db}?mode=ro", uri=True)
    row = lc2.execute("select last_bar_ts from ingest_checkpoint where dataset=? and market='UP' and rule_id='panel'",
                      (AR.DS_PANEL,)).fetchone()
    if row:
        ck = int(row[0])
    lc2.close()
    detail = []
    for (sym, ts) in only_re:
        rel = (int(ts) - lo) // 60
        detail.append(dict(side="recompute_only", symbol=sym, bar_ts=int(ts), kst=kst(ts),
                           minutes_from_dev_start=int(rel),
                           is_dev_end=(int(ts) == hi - 60),
                           chunk_boundary_30m=(int(rel) % 30 == 29)))
    for (sym, ts) in only_st:
        detail.append(dict(side="stored_only", symbol=sym, bar_ts=int(ts), kst=kst(ts),
                           minutes_from_dev_start=int((int(ts) - lo) // 60)))
    out = dict(dev_window=dict(day_i=[d0, d1], lo_kst=kst(lo), hi_kst=kst(hi - 60)),
               n_dev_days=d1 - d0 + 1,
               recomputed_rows=len(recomp), stored_rows=len(stored),
               diff_rows=len(only_re) + len(only_st),
               recompute_only=len(only_re), stored_only=len(only_st),
               panel_checkpoint_kst=kst(ck) if ck else None,
               detail=detail[:50],
               per_symbol=[p for p in per_sym if p["recomputed"] != p["stored"]][:20],
               symbols_recomputed=len(per_sym))
    Path(a.json).write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: v for k, v in out.items() if k != "per_symbol"}, ensure_ascii=False, indent=1))
    print("saved", a.json)
    return 0


if __name__ == "__main__":
    sys.exit(main())
