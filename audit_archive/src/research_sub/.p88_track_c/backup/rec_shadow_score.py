#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/rec_shadow_score.py — 제87차 트랙C (b): 미측정 확률·도달시간의 **독립 Shadow 채점**.

왜 필요한가
  추천 원장은 "얼마의 확률로 언제 도달한다"고 말하지 못한다(보정 모델 없음). 그 값을 지어내는 대신,
  판단 시점의 목표·손절·예측 기간(horizon)을 `shadow_handoff` 로 넘겨 **사후 채점**한다.
  채점 결과는 관측된 적중률이며 **모델 확률로 승격하지 않는다**(pred_source='shadow_scored' 는 판단 기록에만 표시).

채점 방법(정직하게 남긴다)
  · 판단시각 ~ 판단시각+horizon 사이의 1분봉 high/low/close 만 쓴다(그 구간만 관측 가능한 정보).
  · max_pct = (구간 최고 high / 진입 기준가 − 1)×100, min_pct = (구간 최저 low / 기준가 − 1)×100
  · hit_target = max_pct ≥ 목표%, hit_stop = min_pct ≤ −|손절|%
  · 1분봉이 성긴 시장(UP 약 29% 밀도)은 실제 고저를 놓칠 수 있다 → n_bars 를 함께 남긴다.
  · 봉이 아예 없으면 SKIPPED(사유 기록). 지평 미도래는 PENDING 유지.

사용
  python3 research/rec_shadow_score.py --pass --db <rec_live.db> --limit 25
  python3 research/rec_shadow_score.py --summary --db <rec_live.db>
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path("<WORKSPACE>")
sys.path.insert(0, str(ROOT / "research"))

import rec_ledger as R       # noqa: E402
import rec_lifecycle as L    # noqa: E402


def _score_row(con, row, bars, now):
    rid = row["rec_id"]
    mkt, sym = row["market"], row["symbol"]
    j0 = int(row["judged_at_ts"])
    h = int(row["horizon_sec"])
    rows = bars.rows(mkt, sym, j0, j0 + h)
    if len(rows) < 2:
        # 지평이 오래 지났는데 봉이 전혀 없으면 영구 대기 대신 SKIPPED 로 닫는다(사유 기록).
        if now > j0 + h + 86400:
            con.execute("UPDATE shadow_handoff SET state='SKIPPED', scored_at=?, score_basis='no_bars',"
                        " score_note=? WHERE rec_id=? AND state='PENDING'",
                        (R.iso(now), "지평 구간 1분봉 없음(자료 공백)", rid))
            con.commit()
            return dict(rec_id=rid, result="SKIPPED", n_bars=len(rows))
        return dict(rec_id=rid, result="PENDING", n_bars=len(rows))
    entry = row["entry_ref"] or float(rows[0][1])
    if not entry or entry <= 0:
        return dict(rec_id=rid, result="PENDING", n_bars=len(rows), note="entry_ref 없음")
    highs = [float(r[2]) for r in rows]
    lows = [float(r[3]) for r in rows]
    max_pct = round((max(highs) / entry - 1.0) * 100.0, 4)
    min_pct = round((min(lows) / entry - 1.0) * 100.0, 4)
    end_pct = round((float(rows[-1][4]) / entry - 1.0) * 100.0, 4)
    hit_t = None if row["target_pct"] is None else int(max_pct >= float(row["target_pct"]))
    hit_s = None if row["stop_pct"] is None else int(min_pct <= -abs(float(row["stop_pct"])))
    R.record_shadow_score(con, rid, max_pct=max_pct, min_pct=min_pct, end_pct=end_pct,
                          hit_target=hit_t, hit_stop=hit_s, n_bars=len(rows),
                          basis="bar_high_low", note="1분봉 고저 기준 사후 채점(확률 아님)")
    return dict(rec_id=rid, result="SCORED", n_bars=len(rows), max_pct=max_pct, min_pct=min_pct,
                end_pct=end_pct, hit_target=hit_t, hit_stop=hit_s)


def score_pass(con, *, bars=None, now=None, limit=25, scope=None, verbose=False):
    now = int(now or time.time())
    bars = bars or L.Bars()
    rows = R.pending_shadow_handoff(con, now=now, limit=limit, scope=scope)
    out = dict(checked=len(rows), scored=0, skipped=0, pending=0, details=[])
    for row in rows:
        try:
            r = _score_row(con, row, bars, now)
        except Exception as exc:            # 채점 실패는 원장을 깨지 않는다
            r = dict(rec_id=row["rec_id"], result="ERROR", error="%s:%s" % (type(exc).__name__, exc))
        out["details"].append(r)
        key = {"SCORED": "scored", "SKIPPED": "skipped", "PENDING": "pending"}.get(r["result"])
        if key:
            out[key] += 1
        if verbose:
            print(" ", r)
    return out


def summary(con):
    """채점 집계 — 지평·스코프별 적중률(사후 관측, 모델 확률 아님)."""
    out = dict(by_horizon=[], handoff_states={}, note=(
        "hit_target/hit_stop 은 1분봉 고저 기준 사후 채점이다. 표본이 작으면 결론으로 쓰지 않는다."))
    for r in con.execute(
            "SELECT state,COUNT(*) FROM shadow_handoff GROUP BY state"):
        out["handoff_states"][r[0]] = int(r[1])
    for r in con.execute(
            "SELECT horizon_sec,scope,COUNT(*) AS n,SUM(hit_target),SUM(hit_stop),"
            " ROUND(AVG(max_pct),4), ROUND(AVG(min_pct),4), ROUND(AVG(end_pct),4),"
            " ROUND(AVG(CASE WHEN n_bars IS NULL THEN 0 ELSE n_bars END),1)"
            " FROM shadow_handoff WHERE state='SCORED' GROUP BY horizon_sec,scope ORDER BY horizon_sec,scope"):
        n = int(r[2])
        out["by_horizon"].append(dict(
            horizon_sec=int(r[0]), scope=r[1], n=n,
            hit_target=int(r[3] or 0), hit_stop=int(r[4] or 0),
            hit_target_rate=round((r[3] or 0) / n, 4) if n else None,
            hit_stop_rate=round((r[4] or 0) / n, 4) if n else None,
            avg_max_pct=r[5], avg_min_pct=r[6], avg_end_pct=r[7], avg_bars=r[8]))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--pass", dest="do_pass", action="store_true")
    ap.add_argument("--summary", action="store_true")
    ap.add_argument("--limit", type=int, default=25)
    ap.add_argument("--scope", choices=["realtime", "backfill"], default=None)
    ap.add_argument("--out", default=None)
    ap.add_argument("--verbose", action="store_true")
    a = ap.parse_args()
    con = __import__("sqlite3").connect(a.db)
    con.execute("PRAGMA busy_timeout=15000")
    con.executescript(R.SCHEMA)
    res = {}
    if a.do_pass:
        res["pass"] = score_pass(con, limit=a.limit, scope=a.scope, verbose=a.verbose)
    if a.summary or not a.do_pass:
        res["summary"] = summary(con)
    txt = json.dumps(res, ensure_ascii=False, indent=1)
    if a.out:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        Path(a.out).write_text(txt, encoding="utf-8")
    print(txt[:4000])
    return 0


if __name__ == "__main__":
    sys.exit(main())
