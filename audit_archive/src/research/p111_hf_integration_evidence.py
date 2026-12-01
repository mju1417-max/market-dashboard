#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P111 증거 묶음 — 회귀시험 결과 + 운영 회차 실측을 파일럿 JSON 에 합쳐 1개 요약으로 만든다.

재현 순서(전부 0원 · AI 호출 0)
  1) python3 research/tests/test_p111_hf_orderbook.py          # T1~T5 (미래 불변성 포함)
  2) python3 research/p111_hf_pilot.py                         # 파일럿 측정 → 요약 JSON
  3) scheduled-action check scheduled-actions/🔬-자가발전-패턴-연구   # 실제 스케줄러 샌드박스 1회
  4) python3 research/p111_hf_integration_evidence.py          # 1~3 결과를 요약 JSON 에 병합

이 스크립트는 숫자를 **읽어서 옮기기만** 한다(계산 없음). 출처를 각 항목에 남긴다.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
STATE = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state"
SUMMARY = WS / "research" / "evaluation_summaries" / "p111_hf_orderbook_p108_integration_20261129.json"
TEST_RESULT = WS / "tmp" / "p111_hf_test" / "result.json"


def main():
    doc = json.loads(SUMMARY.read_text(encoding="utf-8")) if SUMMARY.exists() else {}
    ev = dict(built_at=datetime.now(timezone(timedelta(hours=9))).strftime("%Y-%m-%d %H:%M:%S"),
              sources=dict(pilot=str(SUMMARY), test=str(TEST_RESULT),
                           p108_status=str(STATE / "p108_status.json"),
                           heartbeat=str(STATE / "check_heartbeat.log")))
    # ① 회귀시험
    if TEST_RESULT.exists():
        t = json.loads(TEST_RESULT.read_text(encoding="utf-8"))
        ev["regression_tests"] = dict(overall=t.get("overall"), at=t.get("at"),
                                      checks={k: {kk: vv for kk, vv in (v or {}).items()
                                                  if kk in ("status", "past_bitwise_identical",
                                                            "future_sensitive", "perturbed_rows",
                                                            "past_rows", "future_changed",
                                                            "markets_checked", "n_obs", "lift",
                                                            "base_obs", "checked", "must_nan")}
                                              for k, v in (t.get("checks") or {}).items()},
                                      fails=t.get("fails") or [])
    # ② 최근 P108 회차(내 코드가 돈 회차)
    try:
        st = json.loads((STATE / "p108_status.json").read_text(encoding="utf-8"))
        fam = st.get("families") or {}
        ev["p108_round"] = dict(
            at=st.get("at"), engine=st.get("engine"), sec=st.get("sec"),
            budget=st.get("budget"), tested=st.get("tested"), tested_new=st.get("tested_new"),
            watch=st.get("watch"), promoted=st.get("promoted"),
            ingest=st.get("ingest"), hf=st.get("hf"), hf_backfill=st.get("hf_backfill"),
            micro=st.get("micro"), binance=st.get("binance"),
            window={k: (st.get("window") or {}).get(k) for k in
                    ("id", "rows", "days", "events5", "events3", "hf_rows", "micro_rows")},
            families={k: {kk: v.get(kk) for kk in ("status", "rows", "days", "features",
                                                   "events5", "hf_rows", "tested", "queue_left")}
                      for k, v in fam.items()},
            census_top=[(x.get("feature"), x.get("auc")) for x in (st.get("census_top") or [])][:6],
            hf_census_top=[(x.get("feature"), x.get("auc"), x.get("lift"))
                           for x in (st.get("hf_census_top") or [])])
    except Exception as exc:
        ev["p108_round"] = dict(error=str(exc))
    # ③ 하트비트 최근 P108 줄(샌드박스 실행 흔적)
    try:
        lines = (STATE / "check_heartbeat.log").read_text(encoding="utf-8").splitlines()[-40:]
        hits = [ln for ln in lines if "p108=st=" in ln]
        ev["heartbeat_p108"] = hits[-3:]
    except Exception as exc:
        ev["heartbeat_p108"] = [f"error: {exc}"]
    # ④ 원장 상태
    try:
        con = sqlite3.connect(f"file:{STATE / 'p108_engine.db'}?mode=ro", uri=True)
        tot = con.execute("select count(*) from p108_samples").fetchone()[0]
        hf = con.execute("select count(*) from p108_samples where hf_ts>0").fetchone()[0]
        sent = con.execute("select count(*) from p108_samples where hf_ts=0").fetchone()[0]
        htrials = con.execute("select count(*) from p108_trials where conds_json like '%hf_%'"
                              ).fetchone()[0]
        colsn = len([1 for r in con.execute("pragma table_info(p108_samples)") if r[1].startswith("h")
                     and r[1][1:].isdigit()])
        con.close()
        ev["ledger"] = dict(samples=int(tot), samples_with_hf=int(hf), samples_hf_marked_none=int(sent),
                            hf_columns=int(colsn), trials_with_hf_cond=int(htrials))
    except Exception as exc:
        ev["ledger"] = dict(error=str(exc))
    doc["integration_evidence"] = ev
    SUMMARY.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(dict(ok=True, out=str(SUMMARY), keys=list(ev)), ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
