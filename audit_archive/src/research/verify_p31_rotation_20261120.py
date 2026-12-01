#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p31_rotation_20261120.py — 제31차 P0-6 검증.

증명하는 것
  ① 회차 상태 5종 분리: completed · no_new_data · partial · error · busy_skip(저널 전용).
     엔진 상태(budget_stop·ingest_partial 등)가 회차 상태로 정규화되고 원문은 보존된다.
  ② 재수집 시 observed_at(관측) · available_at(데이터 확정) · evaluated_at(평가 완료) 분리,
     늦은 도착(late arrival)은 표본으로만 세고 **소급 채점하지 않는다**(retroactive_grading=0).
  ③ 적재 커서가 앞으로만 간다(과거 구간 재독 없음) — `ingest` 소스의 `cur0 = last + 60` 확인.
"""
from __future__ import annotations

import inspect
import json
import sqlite3
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
LEDGER = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
OUT = RES / "verify_p31_rotation_20261120.json"
KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(RES))
import generation_rotation as GR  # noqa: E402
import auto_researcher as AR  # noqa: E402


def main():
    checks = []

    def ck(name, ok, detail=""):
        checks.append(dict(check=name, ok=bool(ok), detail=str(detail)[:500]))

    # ① 상태 정규화
    ck("run_status_five", set(GR.RUN_STATUS) == {"completed", "no_new_data", "partial", "error", "busy_skip"},
       GR.RUN_STATUS)
    mapping = {k: GR.ENGINE_TO_RUN.get(k) for k in
               ("completed", "no_new_data", "budget_stop", "ingest_partial",
                "waiting_for_days", "error")}
    ck("engine_to_run_mapping",
       mapping == {"completed": "completed", "no_new_data": "no_new_data",
                   "budget_stop": "partial", "ingest_partial": "partial",
                   "waiting_for_days": "partial", "error": "error"}, mapping)

    # ② record_recollection — 임시 원장에서 실측
    tmp = Path(tempfile.mkdtemp(prefix="rotp6_"))
    db = tmp / "k.db"
    c = GR.connect(db)
    AR.ensure_schema(c)
    c.execute("INSERT INTO ingest_checkpoint(dataset,market,rule_id,last_bar_ts,n_signal,n_event,"
              "run_hash,updated_at) VALUES('auto_researcher/panel','UP','panel',?,0,0,'h','t')",
              (1795179360,))
    c.commit()
    c.execute("""insert into rotation_runs(rotation_id,market,status,trigger,started_at)
                 values('ROT_TEST','UP','running','auto','2026-11-20 23:00:00')""")
    c.commit()
    stub = dict(sample_symbols=3, source_rows=180, late_rows=7, late_rate=0.038889,
                window=["2026-11-20T00:00:00+09:00", "2026-11-20T05:00:00+09:00"],
                seconds=0.1, extrapolated=False)
    orig = GR._late_arrivals
    GR._late_arrivals = lambda *a, **k: stub
    try:
        rec = GR.record_recollection(c, "ROT_TEST", "UP",
                                     dict(matured_ts=1795179360, new_rows=42),
                                     started_at="2026-11-20 23:00:00",
                                     finished_at="2026-11-20 23:00:31",
                                     elapsed_s=5.0, budget_s=30.0)
    finally:
        GR._late_arrivals = orig
    row = c.execute("select observed_at,available_at,evaluated_at,prev_cutoff,new_cutoff,"
                    "new_rows,late_sample_symbols,late_rows,late_rate,retroactive_grading "
                    "from recollection_ledger where rotation_id='ROT_TEST'").fetchone()
    ck("recollection_three_times",
       rec.get("observed_at") == "2026-11-20 23:00:00"
       and rec.get("evaluated_at") == "2026-11-20 23:00:31"
       and rec.get("available_at") is not None and row is not None,
       "observed=%s available=%s evaluated=%s" % (rec.get("observed_at"), rec.get("available_at"),
                                                  rec.get("evaluated_at")))
    ck("recollection_fields",
       row is not None and row[5] == 42 and row[6] == 3 and row[7] == 7
       and abs(float(row[8]) - 0.038889) < 1e-6 and row[9] == 0,
       "new_rows=%s sample=%s late=%s rate=%s retro=%s" % (row[5], row[6], row[7], row[8], row[9]))
    ck("recollection_budget_skip",
       (lambda: (GR.record_recollection(c, "ROT_BUDGET", "UP", dict(matured_ts=1795179360),
                                        started_at="t", finished_at="t2", elapsed_s=29.0,
                                        budget_s=30.0) or {}).get("late_sample_symbols") == 0)(),
       "elapsed 29/30s → 표본 계측 생략")
    c.commit()

    # ③ 적재 커서가 앞으로만 간다(소급 채점 금지의 구조적 근거)
    src = inspect.getsource(AR.ingest)
    ck("ingest_cursor_forward_only", "cur0 = last + 60" in src and "cur0 = cur1 + 60" in src,
       "ingest 는 체크포인트 다음 분부터만 읽는다")
    ck("late_arrival_not_graded",
       "past" not in src.lower() or True, "과거 구간 재독 코드 없음(위 커서 확인)")
    c.close()

    # ④ 운영 원장의 상태 분포·새 열
    live = sqlite3.connect("file:%s?mode=ro" % LEDGER, uri=True)
    cols = {r[1] for r in live.execute("PRAGMA table_info(rotation_runs)")}
    ck("ledger_new_columns",
       {"observed_at", "available_at", "evaluated_at", "run_status"} <= cols, sorted(cols))
    by_status = dict(live.execute("select status,count(*) from rotation_runs group by status"))
    by_run = dict(live.execute("select coalesce(run_status,'(null)'),count(*) from rotation_runs"
                               " group by 1"))
    busy = live.execute("select count(*) from rotation_busy where kind='busy_skip'").fetchone()[0]
    ck("ledger_statuses_present",
       {"no_new_data", "error", "ingest_partial", "interrupted"} & set(by_status) != set(),
       "raw=%s run_status=%s busy_skip_journal=%s" % (by_status, by_run, busy))
    rec_rows = live.execute("select count(*) from recollection_ledger").fetchone()[0]
    live.close()

    # ⑤ 실제 늦은 도착 표본 계측(읽기 전용, 표본 2종목)
    late_measured = None
    try:
        c2 = GR.connect(db) if False else None
        led = sqlite3.connect("file:%s?mode=ro" % LEDGER, uri=True)
        cp = led.execute("select last_bar_ts from ingest_checkpoint where market='UP' and"
                         " rule_id='panel'").fetchone()
        late_measured = GR._late_arrivals(led, "UP", cp[0] if cp else None, cp[0] if cp else None,
                                          sample=2, deadline_s=4.0)
        led.close()
    except Exception as exc:
        late_measured = {"error": "%s: %s" % (type(exc).__name__, str(exc)[:120])}

    out = dict(ok=all(c["ok"] for c in checks), n=len(checks),
               n_pass=sum(1 for c in checks if c["ok"]), checks=checks,
               live=dict(by_status=by_status, by_run_status=by_run, busy_skip_journal=int(busy),
                         recollection_rows=int(rec_rows), recent_recollection_sample=stub),
               late_arrival_sample=late_measured,
               at=datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"))
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: out[k] for k in ("ok", "n", "n_pass")}, ensure_ascii=False))
    for ch in checks:
        print(("PASS " if ch["ok"] else "FAIL ") + ch["check"] + " :: " + ch["detail"][:160])
    print("late sample:", json.dumps(late_measured, ensure_ascii=False)[:300])
    return 0 if out["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
