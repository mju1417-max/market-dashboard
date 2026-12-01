#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p73_work/p73_rounds_reconcile.py — 제73차 과업4: 13/14/15 불일치를 **동일 기준 시각**으로 통일.

읽기 전용(mode=ro). 원장을 고치지 않는다.

정의(재현 가능)
  · 대상 원장: scheduled-actions/🔬-p1-p2-독립-shadow-전진/state/prospective_shadow.db `rounds`
  · "신규 회차" = round_at >= 2026-11-23T16:35 (첫 신규 평가 회차) 인 rounds 행.
    (= 제72차 JSON `rounds_since_1641` 과 같은 집합. 이름의 1641 은 첫 평가시각 16:41:49 를 뜻한다.)
  · 어떤 스냅숏 시각 T 에서의 회차 수 = `evaluated_at <= T` 인 행 수.
    (T 이후에 평가된 회차를 세면 같은 원장에서도 숫자가 달라진다 — 제72차 13/14/15 의 원인)
"""
from __future__ import annotations

import datetime as dt
import json
import sqlite3
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
KST = dt.timezone(dt.timedelta(hours=9))
DB = WS / "scheduled-actions/🔬-p1-p2-독립-shadow-전진/state/prospective_shadow.db"
OUT = WS / "research/.p73_work/p73_rounds_reconcile.json"
BASE_ROUND = "2026-11-23T16:35:00+09:00"

SNAPSHOTS = {
    "p72_verdict_13": "2026-11-23T17:47:28+09:00",
    "p72_report_table_14": "2026-11-23T17:52:44+09:00",
    "p72_bundle_written": "2026-11-23T17:59:04+09:00",
}


def main() -> int:
    c = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=20)
    c.execute("pragma query_only=1")
    rows = c.execute("select round_at,evaluated_at,decision_at,rows,candidates,signals,note "
                     "from rounds where round_at>=? order by round_at", (BASE_ROUND,)).fetchall()
    ticks = c.execute("select tick_id,run_at,round_at,rows_built,rule_candidates,signals_emitted,"
                      "blocking_reason from ticks where run_at>='2026-11-23T16:30:00' order by run_at").fetchall()
    c.close()
    now_iso = dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")

    def count_at(t: str) -> int:
        return sum(1 for r in rows if r[1] <= t)

    snaps = {k: {"as_of": v, "rounds": count_at(v),
                 "last_round_included": max((r[0] for r in rows if r[1] <= v), default=None)}
             for k, v in SNAPSHOTS.items()}
    snaps["now"] = {"as_of": now_iso, "rounds": count_at(now_iso),
                    "last_round_included": rows[-1][0] if rows else None}

    evaluated_rounds = [r[0] for r in rows]
    grid = []
    t = dt.datetime.fromisoformat(BASE_ROUND)
    end = dt.datetime.fromisoformat(rows[-1][0]) if rows else t
    while t <= end:
        grid.append(t.strftime("%Y-%m-%dT%H:%M:%S+09:00"))
        t += dt.timedelta(minutes=5)
    missing = [g for g in grid if g not in set(evaluated_rounds)]
    dup = [t_ for t_ in ticks if t_[6]]          # blocking_reason != None → 중복 tick
    new_eval_ticks = [t_ for t_ in ticks if not t_[6]]

    out = {
        "generated_at": now_iso,
        "db": str(DB),
        "definition": {
            "new_round": f"rounds.round_at >= {BASE_ROUND}",
            "count_at_T": "rounds.evaluated_at <= T (그 시각까지 원장에 확정된 회차만)",
            "note_1641": "제72차 이름의 1641 = 첫 신규 회차(16:35)의 evaluated_at 16:41:49",
        },
        "reconciliation": {
            "why_13": "13 = 17:47:28 스냅숏(17:45 회차 평가 직후, 17:50·17:55 미평가)",
            "why_14": "14 = 17:52:44 이후(17:50 회차 추가) · 보고서 표가 이 시점 값",
            "why_15": "15 = 17:57:53 이후(17:55 회차 추가) · 백데이터 rounds_since_1641 이 최종 시점 값",
            "same_snapshot_p72_bundle": snaps["p72_bundle_written"]["rounds"],
            "root_cause": "세 숫자는 서로 다른 스냅숏 시각의 같은 정의였다(집계 오류 아님). "
                          "백데이터의 표(리스트)와 verdict 문장이 서로 다른 시각에 만들어져 13/14/15 로 갈렸다.",
            "unified_rule": "보고 시점을 명시하고 `evaluated_at <= T` 로 한 번만 센다.",
        },
        "snapshots": snaps,
        "rounds": [{"round_at": r[0], "evaluated_at": r[1], "decision_at": r[2], "rows": r[3],
                    "candidates": r[4], "signals": r[5], "note": r[6]} for r in rows],
        "totals_now": {
            "n_rounds": len(rows), "candidates": sum(r[4] for r in rows), "signals": sum(r[5] for r in rows),
            "rows_min": min((r[3] for r in rows), default=None), "rows_max": max((r[3] for r in rows), default=None),
            "first_round": rows[0][0] if rows else None, "last_round": rows[-1][0] if rows else None,
        },
        "grid_gaps": {"missing_5min_slots": missing,
                      "note": "5분 격자에서 rounds 행이 없는 슬롯 = 그 회차가 평가되지 않았다(평가 지연·중복 tick)."},
        "ticks_since_1630": {"n": len(ticks), "new_eval": len(new_eval_ticks), "duplicates": len(dup),
                             "duplicate_ticks": [{"run_at": x[1], "round_at": x[2], "reason": x[6]} for x in dup]},
    }
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: out[k] for k in ("generated_at", "reconciliation", "snapshots",
                                         "totals_now", "grid_gaps")}, ensure_ascii=False, indent=2))
    print("ticks:", json.dumps(out["ticks_since_1630"], ensure_ascii=False)[:400])
    return 0


if __name__ == "__main__":
    sys.exit(main())
