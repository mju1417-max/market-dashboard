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

ROOT = Path("/workspace")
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
        # 2026-12-02 P0: **그 종목의 1분봉이 아예 없는 경우**(수집기가 본 적 없음·심볼 표기 불일치)는
        #   하루를 더 기다리지 않고 지금 닫는다. 종전에는 41건이 '지평+1일'까지 PENDING 으로 남아
        #   회당 상한(10건)을 차지해 **다른 시장(UP) 채점까지 막았다**(실측: 지평 경과 PENDING 245건).
        #   봉은 있는데 그 창만 비었으면(자료 공백) 종전대로 지평+1일 뒤 SKIPPED 로 닫는다.
        if bars.last_close(mkt, sym) is None:
            con.execute("UPDATE shadow_handoff SET state='SKIPPED', scored_at=?, score_basis='no_bar_coverage',"
                        " score_note=? WHERE rec_id=? AND state='PENDING'",
                        (R.iso(now), "%s %s 1분봉 없음(수집 이력 0 또는 심볼 표기 불일치)" % (mkt, sym), rid))
            con.commit()
            return dict(rec_id=rid, result="SKIPPED", n_bars=0, basis="no_bar_coverage")
        if now > j0 + h + 86400:
            # 지평이 오래 지났는데 봉이 전혀 없으면 영구 대기 대신 SKIPPED 로 닫는다(사유 기록).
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
    """지평이 지난 Shadow 행을 채점한다.

    2026-12-02 P0: 상한(limit)은 '**종결(SCORED/SKIPPED)한 건수**'로 센다. 종전에는 조회 상한이
    곧 작업 상한이라, 그 창(window)에 봉이 없는 PENDING 행이 앞자리를 차지하면 회차마다 같은
    행만 다시 보고 끝나 **뒤의 채점 가능한 행이 영구히 밀렸다**(실측: 지평 경과 PENDING 245건 중
    UP 204건 미채점). 후보를 넓게 읽고 종결 건수로 멈춘다.
    """
    now = int(now or time.time())
    bars = bars or L.Bars()
    rows = R.pending_shadow_handoff(con, now=now, limit=max(limit * 8, limit + 40), scope=scope)
    out = dict(checked=0, scored=0, skipped=0, pending=0, details=[])
    done = 0
    for row in rows:
        if done >= limit:
            break
        out["checked"] += 1
        try:
            r = _score_row(con, row, bars, now)
        except Exception as exc:            # 채점 실패는 원장을 깨지 않는다
            r = dict(rec_id=row["rec_id"], result="ERROR", error="%s:%s" % (type(exc).__name__, exc))
        out["details"].append(r)
        key = {"SCORED": "scored", "SKIPPED": "skipped", "PENDING": "pending"}.get(r["result"])
        if key:
            out[key] += 1
        if r["result"] in ("SCORED", "SKIPPED"):
            done += 1
        if verbose:
            print(" ", r)
    return out


def _rescore_row(con, row, bars, now, plus_sec=3600):
    """지평+1시간 재채점 — **최초 채점을 덮어쓰지 않고** 별도 행으로 보존한다."""
    rid = row["rec_id"]
    j0 = int(row["judged_at_ts"])
    h = int(row["horizon_sec"])
    end = j0 + h + int(plus_sec)
    rows = bars.rows(row["market"], row["symbol"], j0, end)
    if len(rows) < 2:
        return dict(rec_id=rid, result="NO_BARS", n_bars=len(rows))
    entry = row["entry_ref"] or float(rows[0][1])
    if not entry or entry <= 0:
        return dict(rec_id=rid, result="NO_ENTRY", n_bars=len(rows))
    highs = [float(r[2]) for r in rows]
    lows = [float(r[3]) for r in rows]
    max_pct = round((max(highs) / entry - 1.0) * 100.0, 4)
    min_pct = round((min(lows) / entry - 1.0) * 100.0, 4)
    end_pct = round((float(rows[-1][4]) / entry - 1.0) * 100.0, 4)
    hit_t = None if row["target_pct"] is None else int(max_pct >= float(row["target_pct"]))
    hit_s = None if row["stop_pct"] is None else int(min_pct <= -abs(float(row["stop_pct"])))
    R.record_rescore(con, rid, stage="plus1h", scored_at=R.iso(now),
                     window_start_ts=j0, window_end_ts=end, max_pct=max_pct, min_pct=min_pct,
                     end_pct=end_pct, hit_target=hit_t, hit_stop=hit_s, n_bars=len(rows),
                     basis="bar_high_low_plus1h",
                     note="지평+1시간 재채점 — 최초 채점과 별도 보존(확률 아님)")
    return dict(rec_id=rid, result="RESCORED", n_bars=len(rows), max_pct=max_pct,
                min_pct=min_pct, end_pct=end_pct, hit_target=hit_t, hit_stop=hit_s)


def rescore_pass(con, *, bars=None, now=None, limit=50, plus_sec=3600, verbose=False):
    """지평+1시간이 지난 SCORED 건을 재채점해 `shadow_rescore` 에 별도 보존한다."""
    now = int(now or time.time())
    bars = bars or L.Bars()
    rows = R.rescore_candidates(con, now=now, limit=limit, plus_sec=plus_sec)
    out = dict(checked=len(rows), rescored=0, no_bars=0, details=[])
    for row in rows:
        try:
            r = _rescore_row(con, row, bars, now, plus_sec=plus_sec)
        except Exception as exc:
            r = dict(rec_id=row["rec_id"], result="ERROR", error="%s:%s" % (type(exc).__name__, exc))
        out["details"].append(r)
        if r["result"] == "RESCORED":
            out["rescored"] += 1
        elif r["result"] == "NO_BARS":
            out["no_bars"] += 1
        if verbose:
            print(" ", r)
    return out


def rescore_summary(con):
    """최초 채점 vs 지평+1시간 재채점 비교(둘을 합치지 않는다)."""
    out = dict(n=0, by_horizon=[], note=(
        "지평+1시간 재채점은 늦게 도착한 봉을 반영한 **별도 기록**이다. 최초 채점을 대체하지 않는다."))
    out["n"] = int(con.execute("SELECT COUNT(*) FROM shadow_rescore WHERE stage='plus1h'").fetchone()[0])
    for r in con.execute(
            "SELECT h.horizon_sec, COUNT(*), SUM(s.hit_target), SUM(s.hit_stop),"
            " ROUND(AVG(s.delta_max_pct),4), ROUND(AVG(s.delta_end_pct),4),"
            " SUM(CASE WHEN s.delta_max_pct>0 THEN 1 ELSE 0 END),"
            " SUM(CASE WHEN s.delta_end_pct<0 THEN 1 ELSE 0 END)"
            " FROM shadow_rescore s JOIN shadow_handoff h ON h.rec_id=s.rec_id"
            " WHERE s.stage='plus1h' GROUP BY h.horizon_sec ORDER BY h.horizon_sec"):
        n = int(r[1])
        out["by_horizon"].append(dict(
            horizon_sec=int(r[0]), n=n, hit_target=int(r[2] or 0), hit_stop=int(r[3] or 0),
            hit_target_rate=round((r[2] or 0) / n, 4) if n else None,
            hit_stop_rate=round((r[3] or 0) / n, 4) if n else None,
            avg_delta_max_pct=r[4], avg_delta_end_pct=r[5],
            max_up_improved=int(r[6] or 0), end_down_worse=int(r[7] or 0)))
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
    out["rescore"] = rescore_summary(con)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--pass", dest="do_pass", action="store_true")
    ap.add_argument("--rescore", action="store_true")
    ap.add_argument("--rescore-plus-sec", type=int, default=3600)
    ap.add_argument("--summary", action="store_true")
    ap.add_argument("--limit", type=int, default=25)
    ap.add_argument("--scope", choices=["realtime", "backfill"], default=None)
    ap.add_argument("--out", default=None)
    ap.add_argument("--verbose", action="store_true")
    a = ap.parse_args()
    con = __import__("sqlite3").connect(a.db)
    con.execute("PRAGMA busy_timeout=15000")
    con.executescript(R.SCHEMA)
    R.ensure_schema(con)
    res = {}
    if a.do_pass:
        res["pass"] = score_pass(con, limit=a.limit, scope=a.scope, verbose=a.verbose)
    if a.rescore:
        res["rescore"] = rescore_pass(con, limit=a.limit, plus_sec=a.rescore_plus_sec,
                                      verbose=a.verbose)
    if a.summary or not (a.do_pass or a.rescore):
        res["summary"] = summary(con)
    txt = json.dumps(res, ensure_ascii=False, indent=1)
    if a.out:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        Path(a.out).write_text(txt, encoding="utf-8")
    print(txt[:4000])
    return 0


if __name__ == "__main__":
    sys.exit(main())
