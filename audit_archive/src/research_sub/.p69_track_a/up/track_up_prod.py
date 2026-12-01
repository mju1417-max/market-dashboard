#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p69_track_a/up/track_up_prod.py — UP prod 연결 후 최초 24시간 추적.

읽기 전용(`mode=ro`)으로 `knowledge.db` 를 조회해 다음을 남긴다.
  · 시장별·단계별 실행 횟수/누적·중앙 실행시간(sec)  ← `prod_runs`
  · 시장별 마지막 단계 시각과 '단계 지연'(지금−마지막 실행)  ← `prod_state.last_scan_at`
  · UP prod 첫 실행 이후 경과와 회차 수(연결이 실제로 도는지)
  · 예산 소진/중단: `prod_runs.status` 분포 + rotation 예산(`research_runs`/`rotation_runs` status)
  · `shadow_evaluations` 이력(무엇을 언제 어떤 근거로 평가했는지) 및 `prod_shadow.status` 변화
사용: python3 research/.p69_track_a/up/track_up_prod.py [--since ISO] [--json PATH]
"""
import argparse
import json
import sqlite3
import statistics
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
KDB = next((WS / "scheduled-actions").glob("*자가발전-패턴-연구")) / "state" / "knowledge.db"
MARKETS = ("UP", "KR", "US")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", default=None, help="ISO(기본: 24시간 전)")
    ap.add_argument("--json", default=str(Path(__file__).resolve().parent / "up_prod_track.json"))
    args = ap.parse_args()
    since = args.since or (datetime.now(KST) - timedelta(hours=24)).isoformat(timespec="seconds")
    c = sqlite3.connect("file:%s?mode=ro" % KDB, uri=True)
    c.execute("pragma query_only=1")
    out = dict(at=datetime.now(KST).isoformat(timespec="seconds"), since=since,
               prod_markets=(c.execute("select value from prod_state where market='GLOBAL' and key='prod_markets'")
                             .fetchone() or [None])[0],
               has_prod_markets_row=bool(c.execute("select 1 from prod_state where market='GLOBAL'"
                                                   " and key='prod_markets'").fetchone()))
    runs = []
    for market, stage, status, sec, at, detail in c.execute(
            "select market, stage, status, sec, at, detail_json from prod_runs where at>=? order by at", (since,)):
        runs.append(dict(market=market, stage=stage, status=status, sec=sec, at=at, detail=detail))
    by = {}
    for r in runs:
        k = "%s|%s" % (r["market"], r["stage"])
        by.setdefault(k, []).append(r)
    stats = {}
    for k, rows in sorted(by.items()):
        secs = [r["sec"] for r in rows if isinstance(r["sec"], (int, float))]
        stats[k] = dict(runs=len(rows), sec_p50=(round(statistics.median(secs), 2) if secs else None),
                        sec_max=(round(max(secs), 2) if secs else None),
                        status={s: sum(1 for r in rows if r["status"] == s) for s in set(x["status"] for x in rows)},
                        last_at=rows[-1]["at"])
    out["runs_by_market_stage"] = stats
    out["markets_seen"] = sorted({r["market"] for r in runs})
    out["up_runs"] = sum(1 for r in runs if r["market"] == "UP")
    # 단계 지연
    lag = {}
    for market in MARKETS:
        row = c.execute("select value from prod_state where market=? and key='last_scan_at'", (market,)).fetchone()
        if row and row[0]:
            try:
                age = (datetime.now(KST) - datetime.fromisoformat(row[0])).total_seconds() / 3600.0
            except Exception:
                age = None
            lag[market] = dict(last_scan_at=row[0], age_h=(round(age, 2) if age is not None else None))
        else:
            lag[market] = dict(last_scan_at=None, age_h=None)
    out["stage_lag"] = lag
    # 예산 소진(회전 러너 status)
    try:
        out["rotation_status_24h"] = {s: n for s, n in c.execute(
            "select status, count(*) from rotation_runs where started_at>=? group by 1", (since,))}
    except sqlite3.Error as exc:
        out["rotation_status_24h"] = "error:%s" % exc
    # 평가 이력
    try:
        ev = [dict(zip(("shadow_id", "evaluated_at", "n_labelled", "n_tp", "precision", "mean_net",
                        "verdict", "reason", "metrics", "source"), r)) for r in c.execute(
            "select shadow_id, evaluated_at, n_labelled, n_tp, precision, mean_net, verdict, reason,"
            " metrics_json, source from shadow_evaluations where evaluated_at>=? order by evaluated_at", (since,))]
        out["shadow_evaluations"] = dict(rows=len(ev), sample=ev[:5])
    except sqlite3.Error as exc:
        out["shadow_evaluations"] = "error:%s" % exc
    out["prod_shadow"] = [dict(zip(("prod_id", "market", "shadow_id", "rule_id", "registered_at",
                                    "status", "last_scanned_ts", "fee_pct"), r))
                          for r in c.execute("select prod_id, market, shadow_id, rule_id, registered_at,"
                                             " status, last_scanned_ts, fee_pct from prod_shadow")]
    out["promotion_boundary"] = ("자동 승격 없음 확인 필요: shadow_registry/ prod_shadow 에 새 승격이 생기면 경계 위반"
                                 " (지시 4항: 신규 전략 자동 승격 금지, 기존 등록 모델 연구용 전진평가만)")
    c.close()
    Path(args.json).write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps({k: out[k] for k in ("prod_markets", "has_prod_markets_row", "markets_seen", "up_runs",
                                          "stage_lag")}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
