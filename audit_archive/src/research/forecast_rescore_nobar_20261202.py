#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/forecast_rescore_nobar_20261202.py — KR Shadow 'no_bars' 오채점 정정(1회).

왜
  2026-12-02 P0 규명: `rec_lifecycle.Bars.rows()` 가 KR 심볼을 **6자리 코드 그대로** 조회했는데
  KR 1분봉 DB의 키는 야후식 `005930.KS`/`.KQ` 다. 그래서 KR Shadow 채점은 **항상 0봉**을 받아
  지평+1일이 지나면 `SKIPPED(score_basis='no_bars', '지평 구간 1분봉 없음(자료 공백)')` 로 닫혔다.
  실제로는 봉이 있었으므로 그 SKIPPED 는 **측정 오류**다(자료 공백으로 기록된 것이 틀렸다).

하는 일
  1. `shadow_handoff` 에서 `state='SKIPPED' AND score_basis='no_bars'` 행을 고른다.
  2. 고친 `L.Bars`(심볼 변형 조회)로 같은 창을 다시 읽어 2봉 이상이면 원래 규칙(고저·종가)으로 채점한다.
  3. 채점되면 `state='SCORED'` 로 정정하고, **정정 전 상태를 `correction_record`에 남긴다**
     (scope='shadow_score_fix' · 원본 값 SKIPPED:no_bars 보존). 예측 원장(forecast_immutable_ledger)은
     건드리지 않는다 — 그건 "그때 무엇을 예측했는가"이고 여기는 "결과를 쟀는가"다.
  4. 결과 요약을 JSON 으로 남긴다(기본 `research/evaluation_summaries/forecast_rescore_nobar_20261202.json`).

사용
  python3 research/forecast_rescore_nobar_20261202.py --db <rec_live.db> [--dry-run] [--out <json>]
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time

sys.path.insert(0, "<WORKSPACE>/research")
import rec_lifecycle as L   # noqa: E402
import rec_ledger as R      # noqa: E402

DB = "<WORKSPACE>/scheduled-actions/🚀-실시간-추천-발송-연결/state/rec_live.db"
OUT = "<WORKSPACE>/research/evaluation_summaries/forecast_rescore_nobar_20261202.json"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=DB)
    ap.add_argument("--out", default=OUT)
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)
    con = sqlite3.connect(a.db, timeout=30)
    con.execute("PRAGMA busy_timeout=30000")
    con.row_factory = sqlite3.Row
    bars = L.Bars()
    now = int(time.time())
    rows = [dict(r) for r in con.execute(
        "SELECT rec_id, market, symbol, judged_at_ts, horizon_sec, entry_ref, target_pct, stop_pct,"
        " score_note FROM shadow_handoff WHERE state='SKIPPED' AND score_basis='no_bars'")]
    out = {"kind": "forecast_rescore_nobar", "at": time.strftime("%Y-%m-%dT%H:%M:%S"),
           "db": a.db, "candidates": len(rows), "rescored": 0, "still_no_bars": 0,
           "by_market": {}, "examples": []}
    for r in rows:
        mk = r["market"]
        b = out["by_market"].setdefault(mk, {"candidates": 0, "rescored": 0, "still_no_bars": 0})
        b["candidates"] += 1
        j0, h = int(r["judged_at_ts"]), int(r["horizon_sec"])
        win = bars.rows(mk, r["symbol"], j0, j0 + h)
        if len(win) < 2:
            b["still_no_bars"] += 1
            out["still_no_bars"] += 1
            continue
        entry = r["entry_ref"] or float(win[0][1])
        if not entry or float(entry) <= 0:
            b["still_no_bars"] += 1
            out["still_no_bars"] += 1
            continue
        highs = [float(x[2]) for x in win]
        lows = [float(x[3]) for x in win]
        max_pct = round((max(highs) / float(entry) - 1.0) * 100.0, 4)
        min_pct = round((min(lows) / float(entry) - 1.0) * 100.0, 4)
        end_pct = round((float(win[-1][4]) / float(entry) - 1.0) * 100.0, 4)
        hit_t = None if r["target_pct"] is None else int(max_pct >= float(r["target_pct"]))
        hit_s = None if r["stop_pct"] is None else int(min_pct <= -abs(float(r["stop_pct"])))
        b["rescored"] += 1
        out["rescored"] += 1
        if len(out["examples"]) < 5:
            out["examples"].append({"rec_id": r["rec_id"], "market": mk, "symbol": r["symbol"],
                                    "n_bars": len(win), "max_pct": max_pct, "end_pct": end_pct,
                                    "hit_target": hit_t})
        if a.dry_run:
            continue
        con.execute(
            "UPDATE shadow_handoff SET state='SCORED', scored_at=?, max_pct=?, min_pct=?, end_pct=?,"
            " hit_target=?, hit_stop=?, n_bars=?, score_basis='bar_high_low_rescored', score_note=?"
            " WHERE rec_id=? AND state='SKIPPED' AND score_basis='no_bars'",
            (R.iso(now), max_pct, min_pct, end_pct, hit_t, hit_s, len(win),
             "2026-12-02 정정: KR 심볼 접미사(.KS/.KQ) 불일치로 '자료 공백' 오판 → 같은 창 재채점"
             "(원본 SKIPPED:no_bars 는 correction_record 에 보존)", r["rec_id"]))
        con.execute(
            "INSERT OR IGNORE INTO correction_record (at, scope, target_key, field, original_value,"
            " corrected_value, method, evidence, reason, source_table, created_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (R.iso(now), "shadow_score_fix", "rec_id=%s" % r["rec_id"], "state",
             "SKIPPED:no_bars", "SCORED:bar_high_low_rescored", "recomputed",
             json.dumps({"n_bars": len(win), "max_pct": max_pct, "end_pct": end_pct}),
             "KR 1분봉 키는 '005930.KS/.KQ' 인데 6자리 코드로 조회해 0봉 → 자료 공백 오판"
             "(rec_lifecycle.symbol_variants 수리 후 재채점)", "shadow_handoff", R.iso(now)))
    if not a.dry_run:
        con.commit()
    con.close()
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
