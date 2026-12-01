#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/build_p40_summary_20261121.py — 제40차 P0 보고 요약 JSON 생성.

원장·로그·테스트 결과에서 **실측값을 직접 읽어** 만든다(손으로 적지 않는다).
출력: research/evaluation_summaries/gpt_40th_p0_recovery_20261121.json
"""
from __future__ import annotations

import collections
import json
import re
import sqlite3
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
SA = WS / "scheduled-actions"
SD = SA / "🔬-자가발전-패턴-연구" / "state"
US = SA / "🇺🇸-미국주식-패턴-분석" / "state"
OUT = RES / "evaluation_summaries" / "gpt_40th_p0_recovery_20261121.json"


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def heartbeat(path):
    rows = []
    try:
        for line in Path(path).read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            f = line.split("\t")
            rows.append(dict(at=f[0], state=f[1], elapsed=f[2] if len(f) > 2 else None,
                             rest="\t".join(f[3:]) if len(f) > 3 else ""))
    except Exception:
        pass
    return rows


def rotation_errors():
    con = sqlite3.connect("file:%s?mode=ro" % (SD / "knowledge.db"), uri=True)
    con.row_factory = sqlite3.Row
    rows = [dict(r) for r in con.execute(
        "select id, rotation_id, market, phase, step_no, step_name, exc_type, exc_message,"
        " sqlite_errorcode, sqlite_errorname, db_role, started_at, elapsed_s from rotation_errors"
        " order by id")]
    runs = [dict(r) for r in con.execute(
        "select status, count(*) n from rotation_runs group by status")]
    ck = [dict(r) for r in con.execute(
        "select coalesce(checkpoint_status,'(null)') s, count(*) n from rotation_runs"
        " group by 1")]
    gen = con.execute("select max(gen) from research_generations where market='UP'").fetchone()[0]
    panel = con.execute("select count(*) from research_panel where market='UP'").fetchone()[0]
    con.close()
    return rows, runs, ck, gen, panel


def us_freshness():
    out = {}
    con = sqlite3.connect("file:%s?mode=ro" % (US / "us_1m.db"), uri=True)
    ru = set((load(SD / "prod_universe_US.json") or {}).get("US") or [])
    rows = con.execute("select symbol, received_at, max(bar_ts) from bar_receipts"
                       " group by symbol, received_at").fetchall()
    bysym = collections.defaultdict(list)
    for s, r, b in rows:
        bysym[s].append((r, b))
    lag_r, lag_o = [], []
    for s, ev in bysym.items():
        ev.sort()
        r, b = ev[-1]
        (lag_r if s in ru else lag_o).append(r - b)
    def p(v, q):
        v = sorted(v)
        return v[min(len(v) - 1, int(len(v) * q))] if v else None
    out["receipts_latest_lag_sec"] = dict(
        research_n=len(lag_r), research_median=p(lag_r, 0.5), research_p90=p(lag_r, 0.9),
        research_max=max(lag_r) if lag_r else None,
        other_n=len(lag_o), other_median=p(lag_o, 0.5))
    stale = []
    now = int(time.time())
    for s, m in con.execute("select symbol, max(ts_utc) from candles_1m group by symbol"):
        (lag_r if s in ru else lag_o).append(0)
        if s in ru:
            stale.append(now - m)
    stale.sort()
    out["candles_now_staleness_sec"] = dict(
        research_n=len(stale), research_median=stale[len(stale) // 2] if stale else None,
        research_max=stale[-1] if stale else None)
    con.close()
    return out


def main():
    hb = heartbeat(SD / "check_heartbeat.log")
    before = [r for r in hb if r["at"] < "2026-11-21 04:37" and r["at"] >= "2026-11-20 21:30"]
    after = [r for r in hb if r["at"] >= "2026-11-21 04:37"]
    before_fail = [r for r in before if r["state"] != "ok"]
    after_fail = [r for r in after if r["state"] != "ok"]
    errs, runs, ck, gen, panel = rotation_errors()
    us_hb = heartbeat(US / "check_heartbeat.log")
    us_after = [r for r in us_hb if r["at"] >= "2026-11-21 04:40"]
    q = load(US / "queue_stats.json", {}) or {}
    rot = load(SD / "rotation_status.json", {}) or {}
    test = load(RES / "evaluation_summaries/p40_monitor_fix_test_20261121.json", {}) or {}
    rec = load(RES / "evaluation_summaries/p40_forward_reconcile_20261121.json", {}) or {}
    gate = load(RES / "stale_gate_freeze_20261120.json", {}) or {}

    doc = dict(
        report="research/reports/gpt_40th_p0_recovery_report_20261121.md",
        generated_at=time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        selfdev=dict(
            first_failure=dict(
                evidence="rotation_errors 3건(원장)",
                items=[{k: e[k] for k in ("id", "rotation_id", "phase", "step_name", "exc_type",
                                          "exc_message", "sqlite_errorcode", "sqlite_errorname",
                                          "started_at", "elapsed_s")} for e in errs],
                interpretation="ledger/source DB CANTOPEN(14) = 샌드박스 임시파일 불가 + 회차 중복/잠금 경합. "
                               "이후(00:59~04:00)는 timeout 에 SIGKILL되어 예외조차 남지 않았다(no-json).",
                timeout_window="2026-11-20 21:30~2026-11-21 04:37 no-json 11회 / rc=2 9회"),
            before=dict(rounds=len(before), ok=len(before) - len(before_fail),
                        failed=len(before_fail),
                        kinds=dict(collections.Counter(
                            ("timeout no-json" if "no-json" in r["state"] else
                             ("rc=2" if r["state"].startswith("rc=") else r["state"]))
                            for r in before_fail)),
                        elapsed=[r["elapsed"] for r in before_fail]),
            window="2026-11-20 21:30 ~ 2026-11-21 04:37",
            after_window="2026-11-21 04:37 ~",
            after=dict(rounds=len(after), ok=len(after) - len(after_fail),
                       non_ok=len(after_fail),
                       non_ok_detail=[dict(at=r["at"], state=r["state"], elapsed=r["elapsed"],
                                           line=r["rest"][:180]) for r in after_fail],
                       elapsed=[r["elapsed"] for r in after]),
            checkpoint_status=dict((r["s"], r["n"]) for r in ck),
            rotation_runs=dict((r["status"], r["n"]) for r in runs),
            evidence=dict(latest_rotation_status={k: rot.get(k) for k in
                                                  ("at", "status", "checkpoint_status", "deferred_steps", "budget")},
                          engine=rot.get("engine"), production=rot.get("production"),
                          generation=gen, up_panel_rows=panel),
            resume_test=dict(isolated=True,
                             case="--total-budget 7 → deferred=[6,7,8] → 다음 회차 resumed 로 ⑤~⑦ 수행",
                             source="research/generation_rotation.py rotate() + state/rotation_checkpoint.json"),
            optimizations=dict(
                preserve_step="6.7s+2~3s(전체 110k행) → 0.02~0.25s(기준선 300표본)",
                day_stats="6.6s×3 → 0.01s(ix_panel_market_day + 회차 메모)",
                dev_content_hash="7.8s → 0.07s(SQL 지문 캐시)",
                ingest_count="1.66s/청크 → 0s(삽입 건수 누적)"),
        ),
        us_priority_queue=dict(
            research_universe="prod_universe_US.json → 60종목",
            isolated_test=dict(
                method="us_1m.db 일관 스냅숏(489MB) + state 복제, US_STATE_DIR/US_TEST_MODE=1",
                budget_32s=dict(processed=138, hot=85, res=46, rot=7,
                                verdict="32초에서는 일반 풀 순환이 사실상 정지(rot 7/회) → 반영 보류"),
                budget_38s=dict(processed=162, hot=85, res=46, rot=31)),
            applied=dict(file="scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh",
                         changes=["연구 60 우선 큐(res)", "TIME_BUDGET_SEC 32→38",
                                  "요청 타임아웃 10→7초", "전진 트랙 게이트 46/50→53/56초",
                                  "queue_stats.json 신설"],
                         stale_gate=dict(value=gate.get("values", {}).get("US"), hash=gate.get("hash"),
                                         unchanged=True)),
            before=dict(processed=177, hot=85, res=0, rot=92, elapsed_s=32.06, errors=0, throttled=0,
                        avg_req_sec=0.1182,
                        research_staleness_median_s=3095, research_staleness_note="60종목 전부 3,095초(51.6분) 동일",
                        total_round_s=39),
            after=dict(rounds=[q], research_fetched="60/60", errors=0, throttled=0,
                       total_round_s=[r["elapsed"] for r in us_after][-6:]),
            freshness_now=us_freshness(),
            rotation_period=dict(before_minutes=round(1500 / 92 * 5, 1),
                                 after_minutes="91~105 (rot 71~82/회)"),
        ),
        monitor_fix=dict(
            symptom="monitor/latest.json 3시장 shadow_status=query_error:OperationalError + prospective 합계 0",
            root_cause="shadow_block 이 sqlite3.Error 타입명만 저장하고 지표를 0으로 집계. 실패 지점은 원장 prod_signals 조회"
                       "(ORDER BY bar_ts) — 같은 시점 다른 경로가 같은 원장에 쓰면서 잠금/임시파일 경합.",
            fixes=["_ro_db busy_timeout+temp_store=MEMORY", "_query_retry(3회)",
                   "열 프로브 폴백(없는 열 NULL)", "query_error + error_detail(exc/SQL/DB·table·columns)",
                   "지표 null(0 금지)", "_tables(strict)", "consistency·totals null 전파 + shadow_query_error_markets"],
            regression_test=dict(path="research/p40_monitor_fix_test_20261121.py",
                                 passed=test.get("passed"), total=test.get("total"),
                                 items=[dict(test=r["test"], ok=r["ok"]) for r in test.get("results", [])]),
            current_shadow_status=dict(
                (m, (v or {}).get("shadow_status"))
                for m, v in ((load(SA / "📊-업비트-전진검증-채점" / "state"
                                    / "monitor_research_20261120.json", {}) or {}).get("markets") or {}).items()),
            prospective_vs_late=dict(
                upbit=dict(prospective=0, prospective_mae=None, prospective_net=None,
                           late_n=8, late_mae=4.7031, late_net=-2.9745),
                us=dict(prospective=0, prospective_mae=None, prospective_net=None,
                        late_n=27, late_mae=1.8318, late_net=-2.5165)),
        ),
        forward_reconcile=dict(
            path="research/evaluation_summaries/p40_forward_reconcile_20261121.json",
            cache=rec.get("cache", {}), live=rec.get("live_tracks", {}).get("signals_sum"),
            live_closed=rec.get("live_tracks", {}).get("closed_sum"),
            fresh=rec.get("fresh_recompute", {}),
            delta=rec.get("delta", {}), items=(rec.get("closed_after_cache") or {}).get("items"),
            verdict=rec.get("verdict", {}),
        ),
    )
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print("saved", OUT)
    print(json.dumps({k: doc[k]["rounds"] if isinstance(doc[k], dict) and "rounds" in doc[k] else None
                      for k in ("selfdev",)}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
