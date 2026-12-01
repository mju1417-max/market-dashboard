#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제87차 트랙C — 집계 스냅숏(변경 전/후 비교용).

읽기 전용. 같은 DB·같은 시각 기준으로:
  · 추천 원장의 provenance × tier 분포
  · '실시간 후보'로 읽히는 수(전체 / 실시간 / 과거재생)
  · 24시간 추천 수(전체 / 실시간 / 과재재생)
  · 발송·자격 계정(outbox·gate_eval·message_id)
  · 판단 시점 필드(확률·기간·도달시간) 측정/미측정 수
사용:
  python3 research/.p87_track_c/p87_snapshot.py --db <rec_live.db> --out <json>
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
REALTIME = "prospective_shadow"


def iso(ep):
    return datetime.fromtimestamp(int(ep), KST).strftime("%Y-%m-%dT%H:%M:%S")


def tables(con):
    return {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def snapshot(db, now=None):
    now = int(now or datetime.now(KST).timestamp())
    con = sqlite3.connect("file:%s?mode=ro" % db, uri=True)
    con.execute("PRAGMA query_only=ON")
    t = tables(con)
    out = dict(db=str(db), at=iso(now), tables=sorted(t))
    q = lambda sql, args=(): con.execute(sql, args).fetchall()

    out["by_provenance_tier"] = [
        dict(provenance=r[0], tier=r[1], n=r[2])
        for r in q("SELECT data_provenance,tier,COUNT(*) FROM recommendation GROUP BY 1,2 ORDER BY 1,2")]
    out["total"] = q("SELECT COUNT(*) FROM recommendation")[0][0]
    out["by_market_provenance"] = [
        dict(market=r[0], provenance=r[1], n=r[2])
        for r in q("SELECT market,data_provenance,COUNT(*) FROM recommendation GROUP BY 1,2 ORDER BY 1,2")]
    out["tier_review"] = dict(
        all=q("SELECT COUNT(*) FROM recommendation WHERE tier='매수 검토 가능'")[0][0],
        realtime=q("SELECT COUNT(*) FROM recommendation WHERE tier='매수 검토 가능' "
                   "AND data_provenance=?", (REALTIME,))[0][0],
        backfill=q("SELECT COUNT(*) FROM recommendation WHERE tier='매수 검토 가능' "
                   "AND data_provenance<>?", (REALTIME,))[0][0],
    )
    out["last_24h"] = dict(
        all=q("SELECT COUNT(*) FROM recommendation WHERE recommend_ts>=?", (now - 86400,))[0][0],
        realtime=q("SELECT COUNT(*) FROM recommendation WHERE recommend_ts>=? AND data_provenance=?",
                   (now - 86400, REALTIME))[0][0],
        backfill=q("SELECT COUNT(*) FROM recommendation WHERE recommend_ts>=? AND data_provenance<>?",
                   (now - 86400, REALTIME))[0][0],
    )
    out["last_24h_by_market"] = [
        dict(market=r[0], provenance=r[1], n=r[2]) for r in q(
            "SELECT market,data_provenance,COUNT(*) FROM recommendation WHERE recommend_ts>=? "
            "GROUP BY 1,2 ORDER BY 1,2", (now - 86400,))]
    out["send"] = dict(
        outbox={r[0]: r[1] for r in q("SELECT state,COUNT(*) FROM outbox GROUP BY 1")},
        gate_eligible=q("SELECT COUNT(*) FROM gate_eval WHERE eligible=1")[0][0] if "gate_eval" in t else None,
        message_id_rows=q("SELECT COUNT(*) FROM rec_event WHERE message_id IS NOT NULL "
                          "AND message_id<>'None'")[0][0] if "rec_event" in t else None,
        delivery_ok=q("SELECT COUNT(*) FROM delivery_attempt WHERE ok=1")[0][0],
        message_link=q("SELECT COUNT(*) FROM message_link")[0][0] if "message_link" in t else None,
    )
    out["rounds"] = [
        dict(at=r[0], n_candidates=r[1], n_ready=r[2], n_eligible=r[3], n_sent=r[4], markets=r[5])
        for r in q("SELECT at,n_candidates,n_ready,n_eligible,n_sent,markets_json FROM scheduled_round "
                   "ORDER BY round_id DESC LIMIT 3")]
    # 판단 시점 필드 — 최근 24시간 기록분의 측정/미측정
    keys = ("p_up_2", "p_up_3", "p_up_5", "pred_prob", "eta_sec", "horizon_sec",
            "model_prob", "model_prob_state", "eta_state", "first_received_ts", "strategy")
    jf = {}
    for k in keys:
        rows = q("SELECT COUNT(*), SUM(CASE WHEN i.value IS NOT NULL THEN 1 ELSE 0 END),"
                 " SUM(CASE WHEN i.text_value='미측정' THEN 1 ELSE 0 END) "
                 "FROM rec_item i JOIN recommendation r ON r.rec_id=i.rec_id "
                 "WHERE i.item_key=? AND r.recommend_ts>=?", (k, now - 86400))
        if rows and rows[0][0]:
            jf[k] = dict(rows=rows[0][0], valued=int(rows[0][1] or 0), unmeasured=int(rows[0][2] or 0))
    out["judgment_items_24h"] = jf
    for name, sql in (("judgment_record", "SELECT COUNT(*) FROM judgment_record"),
                      ("shadow_handoff", "SELECT COUNT(*) FROM shadow_handoff")):
        if name in t:
            out[name] = q(sql)[0][0]
            if name == "shadow_handoff":
                out["shadow_handoff_states"] = {r[0]: r[1] for r in
                                                q("SELECT state,COUNT(*) FROM shadow_handoff GROUP BY 1")}
    # rec_state 판단 시점
    if "rec_state" in t:
        out["rec_state"] = dict(
            rows=q("SELECT COUNT(*) FROM rec_state")[0][0],
            with_version=q("SELECT COUNT(*) FROM rec_state WHERE version IS NOT NULL "
                           "AND version<>''")[0][0],
            with_first_received=q("SELECT COUNT(*) FROM rec_state WHERE first_received_ts IS NOT NULL")[0][0],
        )
    con.close()
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--out", default=None)
    ap.add_argument("--now", type=int, default=None)
    a = ap.parse_args()
    snap = snapshot(a.db, a.now)
    txt = json.dumps(snap, ensure_ascii=False, indent=1)
    if a.out:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        Path(a.out).write_text(txt, encoding="utf-8")
    print(txt[:4000])
    return 0


if __name__ == "__main__":
    sys.exit(main())
