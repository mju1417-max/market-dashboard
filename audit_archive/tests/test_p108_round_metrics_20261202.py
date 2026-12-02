#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P108 회차 지표·정체 감지·계보 회귀시험 (2026-12-02, #28584 3·8항 · #28582 9항).

무엇을 고정하나
  T1 `_round_quality` — 새 표본의 실측 비용·HF 결합·수신없음 카운터.
  T2 `_streak_update` — 적재 0행 3회/6회에서 자동 복구와 경보가 실제로 걸리는가.
  T3 `_round_metrics_write` — 매 회차 지표가 JSON/JSONL 로 남고 24시간 집계가 맞는가.
  T4 `_lineage_write` — 승격·보류·시험·다음 방향이 한 파일로 연결되는가.
  T5 `backfill_hf(mark=)` — 이번 회차 신표본 결합률(new_rows/new_attached)이 정확한가.

쓰기는 전부 tmp/ 안에서만 한다(운영 원장·운영 DB 무수정).
실행: python3 research/tests/test_p108_round_metrics_20261202.py
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

WS = Path("/workspace")
sys.path.insert(0, str(WS / "research"))
import p108_engine as E  # noqa: E402

KST = timezone(timedelta(hours=9))
TMP = WS / "tmp" / "p108_round_metrics_test"
RESULT = dict(test="p108_round_metrics", at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
              checks={}, fails=[])


def ok(name, **detail):
    RESULT["checks"][name] = dict(status="PASS", **detail)
    print(f"  [PASS] {name} " + " ".join(f"{k}={v}" for k, v in detail.items()))


def fail(name, msg):
    RESULT["checks"][name] = dict(status="FAIL", detail=str(msg)[:800])
    RESULT["fails"].append(f"{name}: {msg}")
    print(f"  [FAIL] {name}: {msg}")


def new_state(name):
    d = TMP / name
    if d.exists():
        shutil.rmtree(d)
    d.mkdir(parents=True, exist_ok=True)
    return d


def insert_sample(c, symbol, bar_ts, created_at, hf_ts=None, cost_src="measured", cost=0.4,
                  x5=1.0):
    cols = ["market", "symbol", "bar_ts", "day", "day_i", "tod", "price", "entry_ts", "delay_s",
            "cost_pct", "cost_src", "hf_ts", "created_at", "x5_gross"]
    vals = ["UP", symbol, int(bar_ts), "2026-12-02", 20789, 36000, 100.0, int(bar_ts) + 60, 30.0,
            float(cost), cost_src, hf_ts, created_at, float(x5)]
    c.execute(f"insert into p108_samples({','.join(cols)}) values({','.join('?' * len(cols))})", vals)


def t1_quality():
    st = dict(new=0)
    E._round_quality(st, "measured", 3, False, 1)
    E._round_quality(st, "fallback", 0, True, 1)
    E._round_quality(st, "measured", 0, False, 1)
    got = (st.get("new_measured"), st.get("new_hf"), st.get("new_no_receipt"))
    if got == (2, 1, 1):
        ok("T1_round_quality", measured=got[0], hf=got[1], no_receipt=got[2])
    else:
        fail("T1_round_quality", f"counters={got}")


def t2_streak():
    d = new_state("state_streak")
    c = E.db_open(d / "p108_engine.db")
    E.meta_set(c, "last_full_load", str(time.time()))
    E.meta_set(c, "full_cursor", "KRW-ZZZ")
    c.commit()
    st = dict(ingest=dict(new=0), tested=0)
    for _ in range(2):
        E._streak_update(c, st)
    mid = dict(meta_get_cursor=E.meta_get(c, "full_cursor"))
    E._streak_update(c, st)                       # 3회차
    st3 = dict(st)
    zs3 = st3.get("streaks", {}).get("zero_new")
    rec3 = st3.get("stagnation", {}).get("recovery")
    cur = E.meta_get(c, "full_cursor")
    lfl = E.meta_get(c, "last_full_load")
    for _ in range(3):
        E._streak_update(c, st)                   # 6회차
    alert = st.get("stagnation", {}).get("alert")
    # 적재가 재개되면 연속이 끊긴다
    E._streak_update(c, dict(ingest=dict(new=5), tested=3))
    zs_after = E.meta_get(c, "zero_new_streak")
    good = (mid["meta_get_cursor"] == "KRW-ZZZ" and zs3 == 3 and "full_scan_armed" in (rec3 or [])
            and cur == "" and str(lfl) == "0" and alert == "ingest_zero" and zs_after == "0")
    c.close()
    if good:
        ok("T2_streak_stagnation", zero_new_3=zs3, recovery=rec3, alert=alert, reset_on_new=zs_after)
    else:
        fail("T2_streak_stagnation",
             f"cursor_before={mid['meta_get_cursor']} zs3={zs3} rec={rec3} cur={cur} lfl={lfl} alert={alert} after={zs_after}")


def t3_round_metrics():
    d = new_state("state_metrics")
    c = E.db_open(d / "p108_engine.db")
    st = dict(ok=True, engine=E.ENGINE_VERSION, tested=10, promoted=0,
              window=dict(id="abc123"), note=None, error=None,
              ingest=dict(new=100, new_hf=60, new_measured=80),
              hf_attach=dict(null_rows=200, attached=60), streaks=dict(zero_new=0, zero_test=0),
              stagnation=None)
    E._round_metrics_write(d, c, st)
    m = json.loads((d / "p108_round_metrics.json").read_text(encoding="utf-8"))
    lat = m["latest"]
    t = m["today"]
    # 2·3회차를 같은 파일에 이어 쓴다(24시간 집계)
    st2 = dict(st, ingest=dict(new=50, new_hf=25, new_measured=50), tested=0)
    time.sleep(0.01)
    E._round_metrics_write(d, c, st2)
    m2 = json.loads((d / "p108_round_metrics.json").read_text(encoding="utf-8"))
    n_lines = len((d / "p108_round_metrics.jsonl").read_text(encoding="utf-8").splitlines())
    good = (lat["hf_join_rate_new"] == 0.6 and lat["cost_measured_rate_new"] == 0.8
            and m2["last24h"]["rounds"] == 2 and m2["last24h"]["new"] == 150
            and m2["last24h"]["hf_join_rate"] == round(85 / 150, 4)
            and m2["last24h"]["zero_test_rounds"] == 1 and n_lines == 2)
    # 경보 파일
    st3 = dict(st, stagnation=dict(alert="ingest_zero", zero_new_streak=6, zero_test_streak=0,
                                   detected_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")))
    E._round_metrics_write(d, c, st3)
    E._round_metrics_write(d, c, st3)      # 중복은 6시간 안에 다시 쓰지 않는다
    n_alert = (len((d / "p108_alerts.jsonl").read_text(encoding="utf-8").splitlines())
               if (d / "p108_alerts.jsonl").exists() else 0)
    c.close()
    if good and n_alert == 1:
        ok("T3_round_metrics", hf_rate=lat["hf_join_rate_new"], cost_rate=lat["cost_measured_rate_new"],
           rounds=m2["last24h"]["rounds"], new=m2["last24h"]["new"], alerts=n_alert, lines=n_lines)
    else:
        fail("T3_round_metrics", f"good={good} alerts={n_alert} lines={n_lines} "
                                 f"last24h={m2.get('last24h')}")


def t4_lineage():
    d = new_state("state_lineage")
    c = E.db_open(d / "p108_engine.db")
    conds = json.dumps([dict(feature="ret60", op=">=", thr=0.02)])
    c.execute("insert into p108_promotions(cand_id,window_id,family,conds_json,metrics_json,status,promoted_at)"
              " values(?,?,?,?,?,?,?)", ("c1", "w1", "m1", conds,
                                         json.dumps(dict(spec="x5", mean_net=1.2, oos_start=1,
                                                         oos_end=3, ep_ci_lo=0.4)),
                                         "promoted", "2026-12-02 01:00:00"))
    c.execute("insert into p108_holds(cand_id,family,spec,status,reason,conds_json,registered_at)"
              " values(?,?,?,?,?,?,?)", ("c2", "m1", "x6", "hold_pending_oos",
                                         "dev_mean_not_positive", conds, "2026-12-02 02:00:00"))
    c.execute("insert into p108_trials(trial_id,cand_id,window_id,family,conds_json,verdict,reason,"
              "mean_net,ep_ci_lo,evaluated_at) values(?,?,?,?,?,?,?,?,?,?)",
              ("t1", "c1", "w1", "m1", conds, "promoted", "passed_all_gates", 1.2, 0.4,
               "2026-12-02 03:00:00"))
    c.commit()
    E._lineage_write(d, c, dict(window=dict(days=4), ingest=dict(new=10), promoted=1))
    doc = json.loads((d / "p108_lineage.json").read_text(encoding="utf-8"))
    c.close()
    good = (len(doc["promotions"]) == 1 and len(doc["holds"]) == 1 and len(doc["recent_trials"]) == 1
            and doc["next_direction"])
    if good:
        ok("T4_lineage", promotions=len(doc["promotions"]), holds=len(doc["holds"]),
           trials=len(doc["recent_trials"]), next=len(doc["next_direction"]))
    else:
        fail("T4_lineage", f"{ {k: len(v) if isinstance(v, list) else v for k, v in doc.items()} }")


def t5_backfill_mark():
    d = new_state("state_hf")
    c = E.db_open(d / "p108_engine.db")
    mark = "2099-01-01 00:00:00"
    old = "2026-12-01 00:00:00"
    base = 1_796_000_000
    # 이번 회차 표본 2건 + 옛 표본 1건, 모두 hf_ts NULL
    insert_sample(c, "KRW-AAA", base, mark)
    insert_sample(c, "KRW-AAA", base + 60, mark)
    insert_sample(c, "KRW-AAA", base - 600, old)
    c.commit()
    n = 6
    ts = np.arange(base - 900, base + 700, 15, dtype=np.int64)
    raw = pd.DataFrame(dict(market="KRW-AAA", ts=ts,
                            bid5_krw=1000.0, ask5_krw=1100.0, imb_all_bp=5.0, spread_bp10=10.0,
                            ask1=105.0, bid1=104.0))
    det = E.backfill_hf(c, raw_frame=raw, limit=100, deadline=time.monotonic() + 5,
                        mark=mark, detail=True)
    got = c.execute("select count(*) from p108_samples where hf_ts>0").fetchone()[0]
    c.close()
    good = (det.get("new_rows") == 2 and det.get("new_attached") == 2 and got == 3)
    if good:
        ok("T5_backfill_mark", new_rows=det["new_rows"], new_attached=det["new_attached"],
           attached=det["attached"], rows_with_hf=got)
    else:
        fail("T5_backfill_mark", f"{det} rows_with_hf={got}")


def t6_budget_zero_test():
    """예산에 먹혀 시험이 0건인 회차 — 캐시 복구 대상은 아니지만 6회면 경보(tested_zero_budget)."""
    d = new_state("state_budget")
    c = E.db_open(d / "p108_engine.db")
    st = dict(ingest=dict(new=50, budget_hit=True), tested=0)
    for _ in range(6):
        E._streak_update(c, st)
    zt = int(E.meta_get(c, "zero_test_streak", 0) or 0)
    ztb = int(E.meta_get(c, "zero_test_budget_streak", 0) or 0)
    alert = (st.get("stagnation") or {}).get("alert")
    E._streak_update(c, dict(ingest=dict(new=10), tested=5))
    ztb2 = int(E.meta_get(c, "zero_test_budget_streak", 0) or 0)
    c.close()
    good = (ztb == 6 and zt == 0 and alert == "tested_zero_budget" and ztb2 == 0)
    if good:
        ok("T6_budget_zero_test", zero_test_budget=ztb, zero_test_nonbudget=zt, alert=alert, reset=ztb2)
    else:
        fail("T6_budget_zero_test", f"ztb={ztb} zt={zt} alert={alert} reset={ztb2}")


def main():
    TMP.mkdir(parents=True, exist_ok=True)
    print(f"P108 회차 지표·정체·계보 회귀시험 — {RESULT['at']}")
    for fn in (t1_quality, t2_streak, t3_round_metrics, t4_lineage, t5_backfill_mark, t6_budget_zero_test):
        try:
            fn()
        except Exception as exc:
            import traceback
            traceback.print_exc()
            fail(fn.__name__, f"{type(exc).__name__}: {exc}")
    RESULT["status"] = "PASS" if not RESULT["fails"] else "FAIL"
    out = TMP / "result.json"
    out.write_text(json.dumps(RESULT, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(f"{RESULT['status']} — {len(RESULT['checks'])} checks, {len(RESULT['fails'])} fails → {out}")
    return 0 if RESULT["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
