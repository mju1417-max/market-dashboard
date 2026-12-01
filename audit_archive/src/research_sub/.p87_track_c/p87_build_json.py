#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p87_track_c/p87_build_json.py — 87차 트랙C 백데이터(JSON) 조립."""
from __future__ import annotations

import json
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("<WORKSPACE>")
RES = ROOT / "research"
KST = timezone(timedelta(hours=9))
PROD = ROOT / "scheduled-actions" / "🚀-실시간-추천-발송-연결" / "state" / "rec_live.db"
P55 = ROOT / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진" / "state" / "prospective_shadow.db"
A = RES / ".p87_track_c" / "artifacts"


def load(p, d=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return d


def main():
    now = int(time.time())
    before = load(A / "snapshot_before.json", {})
    after = load(A / "snapshot_after.json", {})
    ba = (load(RES / ".p87_track_c" / "before_after" / "before_after.json", {}) or {}).get("comparison", {})
    mig = load(A / "migrate_prod.json", {})
    ver = load(RES / "test_results" / "verify_p87_track_c_20261126.json", {})
    sch = load(A / "schema_diff.json", {})
    con = sqlite3.connect("file:%s?mode=ro" % PROD, uri=True)
    q = lambda s, a=(): con.execute(s, a).fetchall()
    cur = dict(
        total=q("SELECT COUNT(*) FROM recommendation")[0][0],
        by_prov_tier=[dict(provenance=r[0], tier=r[1], n=r[2]) for r in q(
            "SELECT data_provenance,tier,COUNT(*) FROM recommendation GROUP BY 1,2 ORDER BY 1,2")],
        review=dict(realtime=q("SELECT COUNT(*) FROM recommendation WHERE tier='매수 검토 가능' "
                               "AND data_provenance='prospective_shadow'")[0][0],
                    backfill=q("SELECT COUNT(*) FROM recommendation WHERE tier='매수 검토 가능' "
                               "AND data_provenance<>'prospective_shadow'")[0][0]),
        judgment=q("SELECT scope,COUNT(*),SUM(model_prob_state='measured'),SUM(horizon_state='measured'),"
                   "SUM(eta_state='measured') FROM judgment_record GROUP BY 1"),
        handoff={r[0]: r[1] for r in q("SELECT state,COUNT(*) FROM shadow_handoff GROUP BY 1")},
        handoff_rows=[dict(rec_id=r[0], market=r[1], symbol=r[2], horizon_sec=r[3], max_pct=r[4],
                           min_pct=r[5], end_pct=r[6], hit_target=r[7], hit_stop=r[8], n_bars=r[9],
                           basis=r[10], state=r[11])
                      for r in q("SELECT rec_id,market,symbol,horizon_sec,max_pct,min_pct,end_pct,"
                                 "hit_target,hit_stop,n_bars,score_basis,state FROM shadow_handoff "
                                 "ORDER BY judged_at_ts DESC")],
        send=dict(outbox=q("SELECT COUNT(*) FROM outbox")[0][0],
                  eligible=q("SELECT COUNT(*) FROM gate_eval WHERE eligible=1")[0][0],
                  message=q("SELECT COUNT(*) FROM rec_event WHERE message_id IS NOT NULL "
                            "AND message_id<>'None'")[0][0],
                  delivery=q("SELECT COUNT(*) FROM delivery_attempt WHERE ok=1")[0][0]),
        rounds=[dict(at=r[0], status=r[1], n_candidates=r[2], n_ready=r[3], n_eligible=r[4],
                     n_sent=r[5], elapsed_ms=r[6]) for r in q(
            "SELECT at,status,n_candidates,n_ready,n_eligible,n_sent,elapsed_ms FROM scheduled_round "
            "ORDER BY round_id DESC LIMIT 8")],
        n_judgment=q("SELECT COUNT(*) FROM judgment_record")[0][0],
        eta_valued_new=q("SELECT COUNT(*) FROM rec_item i JOIN recommendation r ON r.rec_id=i.rec_id "
                         "WHERE i.item_key='eta_sec' AND i.value IS NOT NULL AND r.created_at>'2026-11-26T09:00'"
                         )[0][0],
    )
    con.close()
    con5 = sqlite3.connect("file:%s?mode=ro" % P55, uri=True)
    p55 = dict(
        columns=[r[1] for r in con5.execute("PRAGMA table_info(ledger)") if r[1].startswith("decision_lag")],
        rows=con5.execute("SELECT COUNT(*) FROM ledger").fetchone()[0],
        lags=[])
    for dec, first, stored, planned, src in con5.execute(
            "SELECT decision_at,first_received_at,decision_lag_s,decision_lag_planned_s,"
            "decision_lag_source FROM ledger ORDER BY decision_at"):
        from datetime import datetime as dt
        a, b = dec, first
        try:
            a_ep = int(dt.fromisoformat(a).timestamp())
            b_ep = int(dt.fromisoformat(b).timestamp())
            measured = round(a_ep - b_ep, 1)
        except Exception:
            measured = None
        p55["lags"].append(dict(stored=stored, planned=planned, source=src, measured=measured))
    con5.close()

    doc = dict(
        kind="gpt_87th_track_c", at=datetime.fromtimestamp(now, KST).strftime("%Y-%m-%dT%H:%M:%S"),
        directive="research/directives/gpt_86th_followup_20261126.md 4항",
        scope_note=("실시간 집계 = recommendation.data_provenance='prospective_shadow'. "
                    "과거 재생은 라벨로만 분리하고 원장 행은 삭제·덮어쓰기하지 않는다."),
        before=dict(at=before.get("at"), total=before.get("total"), tier_review=before.get("tier_review"),
                    last_24h=before.get("last_24h"), send=before.get("send"),
                    eta_valued=(before.get("judgment_items_24h") or {}).get("eta_sec"),
                    rounds=before.get("rounds")),
        after=dict(at=after.get("at"), total=after.get("total"), tier_review=after.get("tier_review"),
                   last_24h=after.get("last_24h"), send=after.get("send"),
                   judgment_items_24h=after.get("judgment_items_24h"),
                   judgment_record=after.get("judgment_record"),
                   shadow_handoff=after.get("shadow_handoff"),
                   rounds=after.get("rounds")),
        same_data_before_after=dict(
            fixed_now="2026-11-26T09:05:00+09:00", db="research/.p87_track_c/before_after/base.db",
            one_lines_before=(ba.get("before") or {}).get("one_lines"),
            one_lines_after=(ba.get("after") or {}).get("one_lines"),
            markets_before=(ba.get("before") or {}).get("markets"),
            markets_after=(ba.get("after") or {}).get("markets"),
            tier_scope_before=(ba.get("status_before") or {}).get("tier_scope"),
            tier_scope_after=(ba.get("status_after") or {}).get("tier_scope"),
            status_recs_before=(ba.get("status_before") or {}).get("recommendations"),
            status_recs_after=(ba.get("status_after") or {}).get("recommendations")),
        migration=mig,
        schema_diff=sch,
        synthetic_split=(ver.get("artifacts") or {}).get("synthetic"),
        shadow_score_synthetic=(ver.get("artifacts") or {}).get("scoring"),
        verify=dict(passed=ver.get("passed"), total=ver.get("total"), all_pass=ver.get("all_pass"),
                    failed=[c["name"] for c in (ver.get("checks") or []) if not c["ok"]]),
        live=cur, p55_lag=p55,
        boundary=dict(live_enabled=False, approved=0, outbox=cur["send"]["outbox"],
                      gate_eligible=cur["send"]["eligible"], sent_messages=cur["send"]["message"]),
    )
    out = RES / "evaluation_summaries" / "gpt_87th_track_c_20261126.json"
    out.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: doc[k] for k in ("at", "verify", "boundary")}, ensure_ascii=False, indent=1))
    print("->", out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
