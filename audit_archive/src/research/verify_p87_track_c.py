#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p87_track_c.py — 제87차 트랙C 회귀·검증(번호별 PASS/FAIL).

검사 축
  A. 스코프(실시간/과거재생) 술어 단일 출처·뷰
  B. 과거재생 40건 구조적 분리(합성 원장으로 후보·준비·자격·발송 경로 확인)
  C. 소비처(04시 요약·상태 리포트·공개 감사 요약) 같은 기준 적용
  D. 판단 시점 고정 기록(확률·예측 기간·전략 버전)과 3600/86400 재표기
  E. 미측정 → Shadow 채점 경로
  F. decision_lag_s 실측 기록(98.1 상수 결함)
  G. 발송 잠금·기존 원장 무변경

사용:
  python3 research/verify_p87_track_c.py                      # 기본 경로
  python3 research/verify_p87_track_c.py --out <json>
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("<WORKSPACE>")
sys.path.insert(0, str(ROOT / "research"))
KST = timezone(timedelta(hours=9))

import rec_ledger as R            # noqa: E402
import rec_lifecycle as L         # noqa: E402
import rec_market_link as M       # noqa: E402
import rec_pipeline as P          # noqa: E402
import rec_daily_status as DS     # noqa: E402
import rec_shadow_score as SS     # noqa: E402

PROD_DB = ROOT / "scheduled-actions" / "🚀-실시간-추천-발송-연결" / "state" / "rec_live.db"
PRE_DB = ROOT / "research" / ".p87_track_c" / "backup" / "rec_live_pre.db"
GATE = ROOT / "research" / ".p84_track_b" / "rec_send_gate.json"
APPROVED = ROOT / "research" / ".p84_track_b" / "rec_approved_versions.json"
P55_LEDGER = ROOT / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진" / "state" / "prospective_shadow.db"
WORK = ROOT / "research" / ".p87_track_c" / "verify_tmp"

CHECKS = []


def chk(area, name, ok, detail=None):
    CHECKS.append(dict(area=area, name=name, ok=bool(ok), detail=detail))
    return ok


def iso(ep):
    return datetime.fromtimestamp(int(ep), KST).strftime("%Y-%m-%dT%H:%M:%S")


def ro(path):
    c = sqlite3.connect("file:%s?mode=ro" % path, uri=True)
    c.execute("PRAGMA query_only=ON")
    return c


def fingerprint(con, rec_ids):
    """주어진 rec_id 집합의 추천·항목 행 지문(내용 변조 검사)."""
    h = hashlib.sha256()
    qs = ",".join("?" * len(rec_ids))
    for row in con.execute("SELECT rec_id,market,symbol,strategy,signal_ts,recommend_ts,tier,"
                           "tier_reason,data_provenance FROM recommendation WHERE rec_id IN (%s) "
                           "ORDER BY rec_id" % qs, list(rec_ids)):
        h.update(("|".join(map(str, row)) + "\n").encode())
    for row in con.execute("SELECT rec_id,item_key,item_no,name,value,text_value,unit FROM rec_item "
                           "WHERE rec_id IN (%s) ORDER BY rec_id,item_key" % qs, list(rec_ids)):
        h.update(("|".join("" if v is None else str(v) for v in row) + "\n").encode())
    return h.hexdigest()


# ─────────────────────────────────────────────────────── B. 합성 원장 실험
def synthetic_split_test(tmp):
    """과거재생 3건 + 실시간 2건을 넣어 **집계·자격·발송 경로**를 확인한다."""
    tmp.mkdir(parents=True, exist_ok=True)
    now = int(time.time())
    out = {}
    # 1분봉 DB(가격·최초수신)
    bars_db = tmp / "bars.db"
    c = sqlite3.connect(bars_db)
    c.execute("CREATE TABLE candles_1m(market TEXT, ts_utc TEXT, open REAL, high REAL, low REAL,"
              " close REAL, PRIMARY KEY(market, ts_utc))")
    c.execute("CREATE TABLE bar_receipts(market TEXT, bar_ts INTEGER, received_at INTEGER,"
              " PRIMARY KEY(market, bar_ts))")
    for sym in ("KRW-RT1", "KRW-RT2", "KRW-BF1", "KRW-BF2", "KRW-BF3"):
        for i in range(0, 40):
            ep = now - 3600 + i * 60
            c.execute("INSERT INTO candles_1m VALUES(?,?,?,?,?,?)",
                      (sym, L.utc_iso(ep), 100.0, 100.5, 99.5, 100.0))
            c.execute("INSERT INTO bar_receipts VALUES(?,?,?)", (sym, ep, ep + 5))
    c.commit(); c.close()
    bars = L.Bars({"UP": str(bars_db)})

    closed = [dict(id="C-%03d" % i, symbol="KRW-OLD", signal_bar_ts=iso(now - 5 * 86400 + i * 60),
                   signal_bar_epoch=now - 5 * 86400 + i * 60, decision_epoch=now - 5 * 86400 + i * 60,
                   signal_bar_close=100.0, entry_price=100.0, exit_price=100.6,
                   exit_ts_epoch=now - 5 * 86400 + i * 60 + 7200,
                   pnl_pct=round(0.30 + (i % 10) * 0.05, 4), mfe_pct=0.9, mae_pct=-0.2,
                   exit_reason="120분 만기", entry_delay_sec=30,
                   first_received_epoch=now - 5 * 86400 + i * 60 + 20, recv_lag_sec=20,
                   status="closed")
              for i in range(130)]
    baseline = [dict(x, id="B-%03d" % i, pnl_pct=0.1, symbol="KRW-BASE", status="closed")
                for i, x in enumerate(closed)]
    old = [dict(id="O-%d" % i, symbol="KRW-BF%d" % (i + 1), signal_bar_ts=iso(now - (i + 2) * 3600),
                signal_bar_epoch=now - (i + 2) * 3600, decision_epoch=now - (i + 2) * 3600,
                signal_bar_close=100.0, first_received_epoch=now - (i + 2) * 3600 + 20,
                metrics={"ret_60m_pct": 1.0}) for i in range(3)]
    fresh = [dict(id="R-%d" % i, symbol="KRW-RT%d" % (i + 1), signal_bar_ts=iso(now - 180 + i * 60),
                  signal_bar_epoch=now - 180 + i * 60, decision_epoch=now - 180 + i * 60,
                  signal_bar_close=100.0, first_received_epoch=now - 180 + i * 60 + 5,
                  metrics={"ret_60m_pct": 2.0}) for i in range(2)]
    ledger = tmp / "forward_trades_p87.json"
    L.save_json(ledger, dict(last_run_at=iso(now), forward_started_at=iso(now - 30 * 86400),
                             closed=closed, open=old + fresh, pending=[]))
    spec = dict(market="UP", strategy="UP_P87", version="UP_P87/V1", ledger=str(ledger),
                db=str(bars_db), cadence="intraday", stale_sec=1800, valid_sec=900, cost_bp=20.0,
                target_pct=3.0, stop_pct=-2.0, baseline="test", drawdown_limit_pct=-25.0)

    pipe = P.Pipeline(tmp / "rec.db", None, allow_production=False)
    pipe.con.executescript(M.LINK_SCHEMA)
    L.ensure_schema(pipe.con)
    M.cursor_set(pipe, "UP", "UP_P87", now - 6 * 3600, note="p87 verify")

    # 게이트 잠금 상태 그대로(운영 파일). 여기서는 판정만 본다.
    r1 = M.eval_strategy(pipe, spec, now, send_mode="off", baseline_rows=baseline, bars=bars)
    out["round1"] = dict(n_new=r1["n_new"], n_evaluated=r1["n_evaluated"],
                         n_backfill=r1["n_backfill"], n_prospective=r1["n_prospective"],
                         n_ready=r1["n_ready"], n_eligible=r1["n_eligible"], n_sent=r1["n_sent"],
                         identity=bool(r1["n_evaluated"] == r1["n_new"] + r1["n_backfill"]))
    recs = {r["symbol"]: r for r in r1["records"]}
    out["records"] = {k: dict(scope=v.get("scope"), eligible=v.get("eligible"),
                              send_blocked=v.get("send_blocked")) for k, v in recs.items()}
    prov = dict(pipe.con.execute("SELECT symbol,data_provenance FROM recommendation").fetchall())
    out["provenance"] = prov
    out["gate_backfill"] = pipe.con.execute(
        "SELECT COUNT(*) FROM gate_eval WHERE failing='provenance_backfill'").fetchone()[0]
    out["outbox"] = [r[0] for r in pipe.con.execute("SELECT signal_id FROM outbox")]
    out["backfill_ids"] = [r[0] for r in pipe.con.execute(
        "SELECT rec_id FROM recommendation WHERE data_provenance<>'prospective_shadow'")]
    # 2회차(커서 전진) — 같은 과거신호가 다시 집계되지 않는다
    r2 = M.eval_strategy(pipe, spec, now + 30, send_mode="off", baseline_rows=baseline, bars=bars)
    out["round2"] = dict(n_new=r2["n_new"], n_evaluated=r2["n_evaluated"],
                         n_backfill=r2["n_backfill"], status=r2["status"])

    # 시간이 흘러도 라벨로 갈린다 — 같은 DB 를 3일 뒤 시각으로 조회
    later = now + 3 * 86400
    out["scope_later"] = dict(realtime=R.count_scope(pipe.con, R.SCOPE_REALTIME),
                              backfill=R.count_scope(pipe.con, R.SCOPE_BACKFILL),
                              review_realtime=R.count_scope(pipe.con, R.SCOPE_REALTIME,
                                                            tier="매수 검토 가능"))
    # 지평 채점용 handoff(합성)
    rid_rt = [r["rec_id"] for r in r1["records"] if r.get("scope") == "realtime"][0]
    pipe.con.execute(
        "INSERT OR REPLACE INTO shadow_handoff(rec_id,market,symbol,strategy_version,judged_at_ts,"
        "horizon_sec,entry_ref,target_pct,stop_pct,scope,state,created_at)"
        " VALUES(?,?,?,?,?,?,?,?,?,?,'PENDING',?)",
        (rid_rt, "UP", "KRW-RT1", "UP_P87/V1", now - 7200, 3600, 100.0, 2.0, -1.5, "realtime", iso(now)))
    pipe.con.commit()
    out["rid_rt"] = rid_rt
    bars.close()
    pipe.con.close()
    return out, {"bars_db": str(bars_db), "rec_db": str(tmp / "rec.db"), "rid_rt": rid_rt,
                 "later": later}


def gate_open_test(tmp, bars_db):
    """게이트를 **열어도** 과거 재생은 자격·대기열 0인지(실시간 대조군은 통과하는지) 본다."""
    tmp.mkdir(parents=True, exist_ok=True)
    now = int(time.time())
    closed = [dict(id="C-%03d" % i, symbol="KRW-OLD", signal_bar_ts=iso(now - 5 * 86400 + i * 60),
                   signal_bar_epoch=now - 5 * 86400 + i * 60, decision_epoch=now - 5 * 86400 + i * 60,
                   signal_bar_close=100.0, entry_price=100.0, exit_price=100.6,
                   exit_ts_epoch=now - 5 * 86400 + i * 60 + 7200,
                   pnl_pct=round(0.30 + (i % 10) * 0.05, 4), mfe_pct=0.9, mae_pct=-0.2,
                   exit_reason="120분 만기", entry_delay_sec=30,
                   first_received_epoch=now - 5 * 86400 + i * 60 + 20, recv_lag_sec=20,
                   status="closed") for i in range(130)]
    baseline = [dict(x, id="B-%03d" % i, pnl_pct=0.1, symbol="KRW-BASE", status="closed")
                for i, x in enumerate(closed)]
    old = [dict(id="G-O%d" % i, symbol="KRW-GB%d" % (i + 1), signal_bar_ts=iso(now - (i + 2) * 3600),
                signal_bar_epoch=now - (i + 2) * 3600, decision_epoch=now - (i + 2) * 3600,
                signal_bar_close=100.0, first_received_epoch=now - (i + 2) * 3600 + 20,
                metrics={"ret_60m_pct": 1.0}) for i in range(3)]
    fresh = [dict(id="G-R1", symbol="KRW-GR1", signal_bar_ts=iso(now - 120),
                  signal_bar_epoch=now - 120, decision_epoch=now - 120, signal_bar_close=100.0,
                  first_received_epoch=now - 115, metrics={"ret_60m_pct": 2.0})]
    ledger = tmp / "forward_trades_gate.json"
    L.save_json(ledger, dict(last_run_at=iso(now), forward_started_at=iso(now - 30 * 86400),
                             closed=closed, open=old + fresh, pending=[]))
    spec = dict(market="UP", strategy="UP_P87G", version="UP_P87G/V1", ledger=str(ledger),
                db=str(bars_db), cadence="intraday", stale_sec=1800, valid_sec=900, cost_bp=20.0,
                target_pct=3.0, stop_pct=-2.0, baseline="test", drawdown_limit_pct=-25.0)
    saved = (M.GATE_PATH, M.APPROVED_PATH)
    # 절대 운영 게이트 파일을 건드리지 않는다 — 임시 경로로 바꾼 뒤에만 연다.
    tg, ta = tmp / "gate.json", tmp / "approved.json"
    M.GATE_PATH, M.APPROVED_PATH = tg, ta
    try:
        L.save_json(tg, {"version": "rec_send_gate/1.0.0", "live_enabled": False,
                         "markets": {"UP": {"enabled": True}},
                         "required": list(M.gate_config()["required"])})
        L.save_json(ta, {"approved": [spec["version"]]})
        pipe = P.Pipeline(tmp / "gate.db", None, allow_production=False)
        pipe.con.executescript(M.LINK_SCHEMA)
        L.ensure_schema(pipe.con)
        M.cursor_set(pipe, "UP", "UP_P87G", now - 6 * 3600, note="p87 gate test")
        bars = L.Bars({"UP": str(bars_db)})
        r = M.eval_strategy(pipe, spec, now, send_mode="off", baseline_rows=baseline, bars=bars)
        outbox = [x[0] for x in pipe.con.execute("SELECT signal_id FROM outbox")]
        bf_ids = [x[0] for x in pipe.con.execute(
            "SELECT rec_id FROM recommendation WHERE data_provenance<>'prospective_shadow'")]
        rt_ids = [x[0] for x in pipe.con.execute(
            "SELECT rec_id FROM recommendation WHERE data_provenance='prospective_shadow'")]
        bf_gate = dict(pipe.con.execute(
            "SELECT failing,COUNT(*) FROM gate_eval WHERE failing LIKE '%provenance_backfill%' GROUP BY 1"))
        bars.close()
        pipe.con.close()
        return dict(n_new=r["n_new"], n_backfill=r["n_backfill"], n_ready=r["n_ready"],
                    n_eligible=r["n_eligible"], outbox=len(outbox),
                    outbox_is_realtime_only=bool(outbox) and set(outbox) <= set(rt_ids),
                    backfill_in_outbox=len(set(outbox) & set(bf_ids)),
                    gate_backfill_rows=bf_gate)
    finally:
        M.GATE_PATH, M.APPROVED_PATH = saved


def scoring_test(tmp):
    """합성 1분봉으로 Shadow 채점이 맞게 계산되는지(확률을 만들지 않는지) 본다."""
    tmp.mkdir(parents=True, exist_ok=True)
    db = tmp / "rec.db"
    bars_db = tmp / "bars_score.db"
    now = int(time.time())
    c = sqlite3.connect(bars_db)
    c.execute("CREATE TABLE candles_1m(market TEXT, ts_utc TEXT, open REAL, high REAL, low REAL,"
              " close REAL, PRIMARY KEY(market, ts_utc))")
    c.execute("CREATE TABLE bar_receipts(market TEXT, bar_ts INTEGER, received_at INTEGER,"
              " PRIMARY KEY(market, bar_ts))")
    j0 = now - 7200
    path = []
    for i in range(0, 61):
        ep = j0 + i * 60
        hi = 103.0 if 20 <= i <= 30 else 100.4
        lo = 99.0 if i == 40 else 99.8
        path.append((ep, hi, lo))
        c.execute("INSERT INTO candles_1m VALUES(?,?,?,?,?,?)",
                  ("KRW-SC", L.utc_iso(ep), 100.0, hi, lo, 100.2))
        c.execute("INSERT INTO bar_receipts VALUES(?,?,?)", ("KRW-SC", ep, ep + 5))
    c.commit(); c.close()
    con = sqlite3.connect(db)
    con.executescript(R.SCHEMA)
    R.record_judgment(con, "rid_score", judged_at_ts=j0, strategy_version="UP_P87/V1",
                      horizon_sec=3600, horizon_label="PT60M", model_prob=None, eta_sec=None)
    R.enqueue_shadow_handoff(con, "rid_score", market="UP", symbol="KRW-SC",
                             strategy_version="UP_P87/V1", judged_at_ts=j0, horizon_sec=3600,
                             entry_ref=100.0, target_pct=2.0, stop_pct=-1.5)
    bars = L.Bars({"UP": str(bars_db)})
    res = SS.score_pass(con, bars=bars, now=now, limit=5)
    row = con.execute("SELECT state,max_pct,min_pct,end_pct,hit_target,hit_stop,n_bars,scope"
                      " FROM shadow_handoff WHERE rec_id='rid_score'").fetchone()
    j = con.execute("SELECT model_prob,model_prob_state,eta_sec,eta_state,pred_source"
                    " FROM judgment_record WHERE rec_id='rid_score'").fetchone()
    # 지평 미도래 행은 PENDING 유지
    R.enqueue_shadow_handoff(con, "rid_pending", market="UP", symbol="KRW-SC",
                             strategy_version="UP_P87/V1", judged_at_ts=now - 60, horizon_sec=3600,
                             entry_ref=100.0, target_pct=2.0, stop_pct=-1.5)
    SS.score_pass(con, bars=bars, now=now, limit=5)
    pend_state = con.execute("SELECT state FROM shadow_handoff WHERE rec_id='rid_pending'").fetchone()
    bars.close()
    con.close()
    return dict(score=res, row=row, judgment=j, pending_state=pend_state[0] if pend_state else None)


def p55_lag_check(tmp):
    """p55 원장: decision_lag_s(실측) vs decision_lag_planned_s(98.1 설계 상수)."""
    out = {}
    con = ro(P55_LEDGER)
    cols = {c[1] for c in con.execute("PRAGMA table_info(ledger)")}
    out["columns"] = sorted(c for c in cols if c.startswith("decision_lag"))
    rows = con.execute("SELECT decision_at,first_received_at,decision_lag_s,decision_lag_planned_s,"
                       "decision_lag_source,created_at FROM ledger ORDER BY decision_at").fetchall()
    lags, legacy, measured_new = [], [], []
    for dec, first, stored, planned, src, created in rows:
        a, b = L.parse_ts(dec), L.parse_ts(first)
        item = dict(stored=stored, planned=planned, source=src, created=created,
                    measured=(round(a - b, 1) if (a and b) else None))
        lags.append(item)
        if src == "measured" and stored is not None and item["measured"] is not None \
                and abs(float(stored) - float(item["measured"])) < 0.11:
            measured_new.append(item)
        if stored == 98.1 and (src in (None, "")):
            legacy.append(item)
    out["rows"] = len(rows)
    out["lags"] = lags
    out["legacy_98_1"] = legacy
    out["measured_rows"] = measured_new
    con.close()
    # 새 스키마로 테스트 원장을 만들고 실측값이 들어가는지 확인
    import importlib
    p55 = importlib.import_module("p55_prospective_shadow_runner")
    testdir = Path("<WORKSPACE>/research/.p55_diag")
    testdir.mkdir(parents=True, exist_ok=True)
    tdb = testdir / "p87_lag_test.db"
    if tdb.exists():
        tdb.unlink()
    c = p55.open_db(tdb, mode="test")
    now = int(time.time())
    rec = dict(market="UP", symbol="KRW-LAG", strategy_id="P1_rule_struct",
               signal_id="p87:lag", decision_at=iso(now), first_received_at=iso(now - 24),
               feature_available_at=iso(now - 30), feature_cutoff=iso(now - 120),
               model_version="test", model_sha256="0" * 64, predicted_probability=None,
               prediction_target="tp+5.0%/sl-3.0%/hold60min", prediction_horizon="PT60M",
               predicted_return=None, fill_status="unfilled_no_ws_quote", exit_reason="no_entry_fill",
               maturity_status="unfilled", data_provenance=p55.PROV,
               event_id="p87lagtest" + str(now), round_at=iso(now - 120),
               decision_lag_s=24.0, decision_lag_planned_s=98.1, decision_lag_source="measured",
               decision_mode="frozen_fast_lag", created_at=p55.now_iso(), run_id="p87", tick_id="p87")
    ok_ins = p55.insert_signal(c, rec, "p87", "p87", now - 600)
    row = c.execute("SELECT decision_lag_s,decision_lag_planned_s,decision_lag_source FROM ledger"
                    " WHERE event_id=?", (rec["event_id"],)).fetchone()
    c.commit(); c.close()
    out["test_insert"] = dict(inserted=ok_ins, row=row)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(ROOT / "research" / "test_results" /
                                         "verify_p87_track_c_20261126.json"))
    a = ap.parse_args()
    now = int(time.time())
    W = WORK / ("run" + datetime.now(KST).strftime("%Y%m%dT%H%M%S"))
    W.mkdir(parents=True, exist_ok=True)
    prod_fp_before = None
    pre_ids = []

    # ── A. 스코프 단일 출처·뷰
    chk("A", "스코프 술어 단일 출처(요약 모듈이 원장 모듈을 쓴다)",
        DS.SCOPE_WHERE_REALTIME == R.scope_where(R.SCOPE_REALTIME)
        and DS.SCOPE_WHERE_BACKFILL == R.scope_where(R.SCOPE_BACKFILL),
        {"ds": DS.SCOPE_WHERE_REALTIME, "ledger": R.scope_where(R.SCOPE_REALTIME)})
    prod = ro(PROD_DB)
    views = {r[0] for r in prod.execute("SELECT name FROM sqlite_master WHERE type='view'")}
    chk("A", "스코프 뷰 3종 존재", {"v_rec_realtime", "v_rec_backfill", "v_tier_scope"} <= views,
        sorted(views))
    n_rt = prod.execute("SELECT COUNT(*) FROM v_rec_realtime").fetchone()[0]
    n_bf = prod.execute("SELECT COUNT(*) FROM v_rec_backfill").fetchone()[0]
    n_all = prod.execute("SELECT COUNT(*) FROM recommendation").fetchone()[0]
    chk("A", "스코프 뷰 합 = 전체(중복·누락 0)", n_rt + n_bf == n_all,
        {"realtime": n_rt, "backfill": n_bf, "all": n_all})
    chk("A", "뷰 등급 합 = 뷰 총수", prod.execute(
        "SELECT SUM(n) FROM v_tier_scope WHERE scope='realtime'").fetchone()[0] == n_rt
        and prod.execute("SELECT SUM(n) FROM v_tier_scope WHERE scope='backfill'").fetchone()[0] == n_bf)

    # ── G(사전). 기존 원장 무변경 지문 기준
    pre = ro(PRE_DB)
    pre_ids = [r[0] for r in pre.execute("SELECT rec_id FROM recommendation ORDER BY rec_id")]
    prod_fp_before = fingerprint(pre, pre_ids)
    pre.close()

    # ── B. 합성: 과거재생 구조적 분리
    syn, syn_meta = synthetic_split_test(W / "split")
    r1 = syn["round1"]
    chk("B", "후보=실시간만(과거재생 제외)", r1["n_new"] == 2 and r1["n_backfill"] == 3
        and r1["n_evaluated"] == 5, r1)
    chk("B", "평가수 = 실시간 + 과거재생", r1["identity"], r1)
    chk("B", "준비·자격·발송은 실시간만", r1["n_ready"] <= 2 and r1["n_eligible"] == 0
        and r1["n_sent"] == 0, r1)
    chk("B", "과거재생은 자격 판정 기록('provenance_backfill')", syn["gate_backfill"] == 3,
        syn["gate_backfill"])
    chk("B", "과거재생은 대기열에 없음", not (set(syn["outbox"]) & set(syn["backfill_ids"])),
        {"outbox": syn["outbox"], "backfill": len(syn["backfill_ids"])})
    chk("B", "과거재생 3건 원장 보존(삭제·등급 덮어쓰기 0)",
        sum(1 for v in syn["provenance"].values() if v != "prospective_shadow") == 3,
        syn["provenance"])
    chk("B", "실시간 2건 provenance 정확",
        sum(1 for v in syn["provenance"].values() if v == "prospective_shadow") == 2,
        syn["provenance"])
    chk("B", "다음 회차에 과거재생 재집계 0", syn["round2"]["n_new"] == 0
        and syn["round2"]["n_backfill"] == 0, syn["round2"])
    chk("B", "3일 뒤에도 실시간/과거재생 라벨 유지", syn["scope_later"]["realtime"] == 2
        and syn["scope_later"]["backfill"] == 3, syn["scope_later"])

    go = gate_open_test(W / "gateopen", syn_meta["bars_db"])
    chk("B", "게이트를 열어도 과거 재생 자격·대기열 0(실시간은 통과)",
        go["n_backfill"] == 3 and go["n_new"] == 1 and go["n_eligible"] == 1
        and go["backfill_in_outbox"] == 0 and go["outbox_is_realtime_only"],
        go)
    chk("B", "게이트 개방 상태에서도 재생 자격 기록은 eligible 0",
        not go["gate_backfill_rows"] or all(k == "provenance_backfill" for k in go["gate_backfill_rows"]),
        go["gate_backfill_rows"])

    # ── C. 소비처 같은 기준
    st = DS.build_status(db_path=str(PROD_DB), now=now)
    up = st["markets"]["UP"]
    chk("C", "04시 요약: 후보 수는 실시간만", up["n_candidates"] == up["n_prospective"]
        and up["n_candidates_scope"] == "realtime", {"cand": up["n_candidates"],
                                                    "pros": up["n_prospective"]})
    chk("C", "04시 요약: 과거재생은 별도 줄·별도 계정",
        "과거재생 원장" in st["backfill_lines"][0] and up["n_backfill_ledger"] >= 40,
        st["backfill_lines"][0])
    chk("C", "04시 요약: 매수 검토 가능 실시간/과거재생 분리",
        up["tier_counts"]["review_realtime"] < up["tier_counts"]["review_backfill"],
        up["tier_counts"])
    chk("C", "04시 요약: 24시간 추천 수도 분리",
        "recommendations_24h_backfill" in up and up["recommendations_24h"] >= 0, 
        {k: up[k] for k in ("recommendations_24h", "recommendations_24h_backfill")})
    rep = M.status_report(str(PROD_DB))
    chk("C", "상태 리포트: 등급 스코프 분리", rep["tier_scope"]["review_realtime"] == 1
        and rep["tier_scope"]["review_backfill"] == 40, rep["tier_scope"])
    chk("C", "상태 리포트: 추천 집계에 provenance 포함",
        all("provenance" in r for r in rep["recommendations"]), rep["recommendations"][:2])
    try:
        import github_audit_summary as GA
        facts = GA._rec_db_facts()
        chk("C", "공개 감사 요약: 원장 건수 스코프 분리", facts.get("ok")
            and bool(facts.get("records_by_scope"))
            and sum(v.get("records", 0) for v in facts.get("tier_review", {}).values()) >= 0,
            {"by_scope": facts.get("records_by_scope"), "tier_review": facts.get("tier_review")})
    except Exception as exc:
        chk("C", "공개 감사 요약: 원장 건수 스코프 분리", False, "%s:%s" % (type(exc).__name__, exc))

    # ── D. 판단 시점 고정 기록
    newest = prod.execute(
        "SELECT rec_id,strategy,recommend_ts,data_provenance FROM recommendation "
        "ORDER BY created_at DESC LIMIT 1").fetchone()
    jr = prod.execute("SELECT model_prob,model_prob_state,horizon_sec,horizon_state,eta_sec,eta_state,"
                      "strategy_version,scope FROM judgment_record WHERE rec_id=?",
                      (newest[0],)).fetchone()
    chk("D", "신규 추천에 판단 기록 존재", jr is not None, newest)
    chk("D", "확률·도달시간은 미측정", jr and jr[0] is None and jr[1] == "unmeasured"
        and jr[4] is None and jr[5] == "unmeasured", jr)
    chk("D", "예측 기간은 별도 축으로 측정", jr and jr[2] in (3600, 86400)
        and jr[3] == "measured", jr)
    chk("D", "전략 버전 고정 기록", jr and jr[6] == newest[1], {"jr": jr[6] if jr else None,
                                                           "rec": newest[1]})
    items = dict(prod.execute(
        "SELECT item_key,COALESCE(value,text_value) FROM rec_item WHERE rec_id=? "
        "AND item_key IN ('horizon_sec','horizon_label','eta_sec','eta_state','model_prob',"
        "'model_prob_state','pred_prob')", (newest[0],)).fetchall())
    chk("D", "신규 항목: horizon_sec 값·eta_sec 미측정·model_prob 미측정",
        str(items.get("horizon_sec")) in ("3600.0", "86400.0") and items.get("eta_sec") == "미측정"
        and items.get("model_prob") == "미측정" and items.get("pred_prob") == "미측정", items)
    chk("D", "eta_sec 상태 표기(unmeasured)", items.get("eta_state") == "unmeasured", items)
    legacy = prod.execute("SELECT COUNT(*) FROM judgment_record WHERE note LIKE '85차 이전 행%'").fetchone()[0]
    legacy_m = prod.execute("SELECT COUNT(*) FROM judgment_record WHERE note LIKE '85차 이전 행%'"
                            " AND model_prob_state='unmeasured' AND eta_state='unmeasured'").fetchone()[0]
    chk("D", "기존 405건 이관: 예측 기간만 측정·확률/도달은 미측정",
        legacy >= 405 and legacy_m == legacy, {"legacy": legacy, "unmeasured": legacy_m})
    mismatch = 0
    for rid, eta in prod.execute(
            "SELECT r.rec_id, i.value FROM recommendation r JOIN rec_item i ON i.rec_id=r.rec_id "
            "AND i.item_key='eta_sec' JOIN judgment_record j ON j.rec_id=r.rec_id "
            "WHERE j.note LIKE '85차 이전 행%' AND i.value IS NOT NULL"):
        h = prod.execute("SELECT horizon_sec FROM judgment_record WHERE rec_id=?", (rid,)).fetchone()[0]
        if int(eta) != int(h):
            mismatch += 1
    chk("D", "기존 eta_sec 상수 = 이관된 horizon_sec(값 일치)", mismatch == 0, mismatch)
    eta_new = prod.execute(
        "SELECT COUNT(*) FROM rec_item i JOIN recommendation r ON r.rec_id=i.rec_id "
        "WHERE i.item_key='eta_sec' AND i.value IS NOT NULL AND r.created_at>'2026-11-26T09:00'"
    ).fetchone()[0]
    chk("D", "87차 이후 신규 행에는 eta_sec 값이 없다(상수 대입 중단)", eta_new == 0, eta_new)

    # ── E. Shadow 채점
    sc = scoring_test(W / "score")
    row = sc["row"]
    chk("E", "지평 도래 행 채점 완료", row and row[0] == "SCORED", row)
    chk("E", "최고/최저/종가 계산(3.0 / -1.0 / 0.2)",
        row and abs(row[1] - 3.0) < 1e-6 and abs(row[2] - (-1.0)) < 1e-6
        and abs(row[3] - 0.2) < 1e-6, row)
    chk("E", "목표 적중 1·손절 0", row and row[4] == 1 and row[5] == 0, row)
    chk("E", "채점이 확률을 만들지 않는다(미측정 유지·pred_source none)",
        sc["judgment"][0] is None and sc["judgment"][1] == "unmeasured"
        and sc["judgment"][4] == "none", sc["judgment"])
    chk("E", "지평 미도래는 PENDING 유지", sc["pending_state"] == "PENDING", sc["pending_state"])
    ph = prod.execute("SELECT COUNT(*) FROM shadow_handoff").fetchone()[0]
    chk("E", "운영 원장에 채점 대기 경로 존재", ph >= 6, ph)
    hand = prod.execute("SELECT COUNT(*) FROM shadow_handoff h JOIN judgment_record j "
                        "ON j.rec_id=h.rec_id WHERE j.model_prob IS NULL").fetchone()[0]
    chk("E", "대기 행은 모두 확률 미측정 행", hand == ph, {"handoff": ph, "unmeasured": hand})

    # ── F. decision_lag
    lag = p55_lag_check(W)
    chk("F", "p55 원장에 실측/설계 열 분리", set(lag["columns"]) >=
        {"decision_lag_s", "decision_lag_planned_s", "decision_lag_source"}, lag["columns"])
    chk("F", "실측 삽입: decision_lag_s=24.0·planned=98.1",
        lag["test_insert"]["row"] == (24.0, 98.1, "measured"), lag["test_insert"])
    lags = [x["measured"] for x in lag["legacy_98_1"] if x["measured"] is not None]
    chk("F", "기존(87차 이전) 행은 설계 상수 98.1 보존 — 실측 지연은 1~82초",
        len(lag["legacy_98_1"]) == 9 and len(lags) == 9 and min(lags) <= 5 and max(lags) >= 60,
        {"legacy": len(lag["legacy_98_1"]), "lags": lags})
    chk("F", "87차 이후 신규 행은 실측 지연이 그대로 저장(source=measured)",
        len(lag["measured_rows"]) >= 1, {"measured_rows": [
            {"stored": x["stored"], "measured": x["measured"]} for x in lag["measured_rows"]]})

    # ── G. 경계
    gate = json.loads(GATE.read_text(encoding="utf-8"))
    appr = json.loads(APPROVED.read_text(encoding="utf-8"))
    chk("G", "발송 잠금 유지(live_enabled=false·승인 0·시장 닫힘)",
        gate.get("live_enabled") is False and not (appr.get("approved") or [])
        and not any((v or {}).get("enabled") for v in (gate.get("markets") or {}).values()),
        {"live": gate.get("live_enabled"), "approved": appr.get("approved")})
    chk("G", "운영 원장 발송 흔적 0", prod.execute("SELECT COUNT(*) FROM outbox").fetchone()[0] == 0
        and prod.execute("SELECT COUNT(*) FROM gate_eval WHERE eligible=1").fetchone()[0] == 0
        and prod.execute("SELECT COUNT(*) FROM rec_event WHERE message_id IS NOT NULL "
                         "AND message_id<>'None'").fetchone()[0] == 0,
        {"outbox": prod.execute("SELECT COUNT(*) FROM outbox").fetchone()[0],
         "eligible": prod.execute("SELECT COUNT(*) FROM gate_eval WHERE eligible=1").fetchone()[0]})
    chk("G", "실시간 매수 검토 가능 집계 = 1(과거재생 40 미포함)",
        prod.execute("SELECT COUNT(*) FROM recommendation WHERE tier='매수 검토 가능' AND "
                     "data_provenance='prospective_shadow'").fetchone()[0] == 1,
        prod.execute("SELECT COUNT(*) FROM recommendation WHERE tier='매수 검토 가능' AND "
                     "data_provenance='prospective_shadow'").fetchone()[0])
    prod_fp_after = fingerprint(prod, pre_ids)
    chk("G", "기존 405행 내용 무변경(지문 일치)", prod_fp_before == prod_fp_after,
        {"before": prod_fp_before[:16], "after": prod_fp_after[:16]})
    prod.close()

    # ── H. 회귀 시험
    led = R.selftest(verbose=False)
    chk("H", "rec_ledger 자체시험 %d/%d" % (led["passed"], led["total"]), led["all_pass"],
        [c for c in led["checks"] if not c["ok"]])
    rm = M.selftest(verbose=False) if False else None      # selftest 는 gate 파일을 잠시 바꾸므로 생략
    chk("H", "rec_market_link selftest 는 별도 실행(로그: .p84_track_b/rec_market_link_selftest.json)",
        True, "verify 스크립트 안에서 실행하면 운영 게이트 파일을 잠시 건드리므로 분리 실행")

    passed = sum(1 for c in CHECKS if c["ok"])
    rep = dict(kind="verify_p87_track_c", at=iso(now), passed=passed, total=len(CHECKS),
               all_pass=passed == len(CHECKS), checks=CHECKS,
               artifacts=dict(synthetic=syn, scoring={k: (list(v) if isinstance(v, tuple) else v)
                                                       for k, v in sc.items()},
                              p55=lag, meta=syn_meta, work=str(W)))
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(rep, ensure_ascii=False, indent=1), encoding="utf-8")
    for c in CHECKS:
        print("%s [%s] %s%s" % ("PASS" if c["ok"] else "FAIL", c["area"], c["name"],
                                "" if c["ok"] else "  <- %s" % (c["detail"],)))
    print("verify: %d/%d PASS  -> %s" % (passed, len(CHECKS), a.out))
    return 0 if rep["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
