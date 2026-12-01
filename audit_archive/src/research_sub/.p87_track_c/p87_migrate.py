#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p87_track_c/p87_migrate.py — 제87차 트랙C 1회 이관(추가만·덮어쓰기 없음).

하는 일
  1. rec_live.db 에 87차 스키마(스코프 뷰·judgment_record·shadow_handoff)를 만든다(IF NOT EXISTS).
  2. 기존 추천 405건에 판단 시점 기록을 **새 테이블로 추가**한다.
     · 과거 행의 `eta_sec`(3600/86400 상수)는 **예측 기간**으로 재표기한다(note 에 근거 표기).
     · 모델 확률·도달 시간은 실제 모델 출력이 없으므로 미측정(NULL)으로 둔다.
  3. 아직 지평이 남은 실시간 추천만 shadow_handoff 에 PENDING 으로 넣는다.
     기존 recommendation/rec_item/rec_state 행은 **읽기만** 한다(수정·삭제 0).

사용:
  python3 research/.p87_track_c/p87_migrate.py --db <rec_live.db> [--dry-run]
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
from pathlib import Path

ROOT = Path("<WORKSPACE>")
sys.path.insert(0, str(ROOT / "research"))
import rec_ledger as R  # noqa: E402


def horizon_for(con, rec_id, market, strategy):
    """기존 행의 예측 기간 — 85차 이전에는 `eta_sec` 에 3600/86400 상수로 들어가 있었다."""
    row = con.execute("SELECT value FROM rec_item WHERE rec_id=? AND item_key='eta_sec'",
                      (rec_id,)).fetchone()
    if row and row[0]:
        return int(row[0]), "relabeled_from_eta_sec"
    if "KR" in (strategy or "").upper() or market == "KR":
        return 86400, "derived_from_cadence(daily)"
    return 3600, "derived_from_cadence(intraday)"


def migrate(db, dry_run=False, now=None):
    now = int(now or time.time())
    con = sqlite3.connect(db)
    con.execute("PRAGMA busy_timeout=20000")
    con.executescript(R.SCHEMA)
    if dry_run:
        con.rollback()
    rep = dict(db=str(db), at=R.iso(now), dry_run=dry_run, judgment=dict(inserted=0, existing=0,
               by_scope={}, by_horizon={}), handoff=dict(inserted=0, skipped_mature=0),
               untouched=dict(recommendation="read-only", rec_item="read-only", rec_state="read-only"))
    rows = con.execute("SELECT rec_id,market,symbol,strategy,recommend_ts,data_provenance "
                       "FROM recommendation ORDER BY recommend_ts").fetchall()
    concepts = {(r[0]) for r in con.execute("SELECT rec_id FROM judgment_record")}
    for rec_id, market, symbol, strategy, rec_ts, prov in rows:
        scope = R.scope_of(prov)
        if rec_id in concepts:
            rep["judgment"]["existing"] += 1
            continue
        h, basis = horizon_for(con, rec_id, market, strategy)
        if not dry_run:
            R.record_judgment(con, rec_id, judged_at_ts=int(rec_ts), strategy_version=strategy,
                              horizon_sec=h, horizon_label=("PT60M" if h == 3600 else "PT1440M"),
                              model_prob=None, eta_sec=None, pred_source="none", scope=scope,
                              note=("85차 이전 행: eta_sec 상수(%d초)를 예측 기간으로 재표기(%s) · "
                                    "확률·도달시간은 미측정" % (h, basis)),
                              created_at=R.iso(int(rec_ts)))
        rep["judgment"]["inserted"] += 1
        rep["judgment"]["by_scope"][scope] = rep["judgment"]["by_scope"].get(scope, 0) + 1
        rep["judgment"]["by_horizon"][h] = rep["judgment"]["by_horizon"].get(h, 0) + 1
        if scope != R.SCOPE_REALTIME:
            continue
        if int(rec_ts) + h <= now:
            rep["handoff"]["skipped_mature"] += 1        # 지평이 이미 지난 과거분은 채점 대상 아님
            continue
        items = dict(con.execute("SELECT item_key, value FROM rec_item WHERE rec_id=?", (rec_id,)).fetchall())
        if not dry_run:
            R.enqueue_shadow_handoff(
                con, rec_id, market=market, symbol=symbol, strategy_version=strategy,
                judged_at_ts=int(rec_ts), horizon_sec=h, entry_ref=items.get("entry_ref"),
                target_pct=items.get("sell_target_pct"), stop_pct=items.get("downside_risk_pct"),
                scope=scope, created_at=R.iso(int(rec_ts)))
        rep["handoff"]["inserted"] += 1
    con.commit()
    rep["counts"] = dict(
        recommendation=con.execute("SELECT COUNT(*) FROM recommendation").fetchone()[0],
        judgment_record=con.execute("SELECT COUNT(*) FROM judgment_record").fetchone()[0],
        shadow_handoff=con.execute("SELECT COUNT(*) FROM shadow_handoff").fetchone()[0])
    rep["counts"]["handoff_states"] = {r[0]: int(r[1]) for r in con.execute(
        "SELECT state,COUNT(*) FROM shadow_handoff GROUP BY state")}
    con.close()
    return rep


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    rep = migrate(a.db, dry_run=a.dry_run)
    txt = json.dumps(rep, ensure_ascii=False, indent=1)
    if a.out:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        Path(a.out).write_text(txt, encoding="utf-8")
    print(txt)
    return 0


if __name__ == "__main__":
    sys.exit(main())
