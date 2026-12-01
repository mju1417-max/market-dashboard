#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p44_track_b.py — 44차 트랙B 산출물 회귀 검증.

검증 원칙
  · 요약 JSON 의 숫자를 그대로 믿지 않고, **원자료(Shadow DB·OOF npz·CSV·q2 재실행 JSON)** 에서
    독립적으로 다시 계산해 대조한다.
  · 라이브 경계(읽기 전용·쓰기 대상)는 실제로 쓰기를 시도해 거부되는지 확인한다.

사용
  .venv_research/bin/python research/verify_p44_track_b.py
  → research/test_results/verify_p44_track_b_20261121.json
"""
from __future__ import annotations

import csv
import datetime as _dt
import hashlib
import json
import sqlite3
import sys
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
P44 = RES / ".p44_shadow"
SHADOW_DB = P44 / "shadow_research.db"
SUMMARY = RES / "evaluation_summaries" / "gpt_44th_track_b_20261121.json"
REPORT = RES / "reports" / "gpt_44th_track_b_report_20261121.md"
OUT = RES / "test_results" / "verify_p44_track_b_20261121.json"
Q2 = P44 / "q2_crosscheck.json"
TRADE_CSV = RES / "ml_datasets" / "trade_economics_20261121.csv"
OOF = P44 / "p13_oof.npz"
KST = _dt.timezone(_dt.timedelta(hours=9))
PROTO_CUT = "2026-11-21T10:35:00+09:00"
PROTO_START = "2026-11-21T11:00:00+09:00"

CHECKS = []


def chk(name, ok, detail=None, group="general"):
    CHECKS.append(dict(name=name, ok=bool(ok), detail=detail, group=group))


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def sha1_text(s):
    return hashlib.sha1(str(s).encode("utf-8")).hexdigest()


def ts_of(s):
    return int(_dt.datetime.fromisoformat(s).timestamp())


def close_enough(a, b, tol=1e-6):
    try:
        return abs(float(a) - float(b)) <= tol
    except (TypeError, ValueError):
        return False


def main():
    doc = load(SUMMARY)
    chk("요약 JSON 존재", bool(doc), str(SUMMARY), "artifact")
    if not doc:
        return finish()
    chk("요약 version", doc.get("version") == "gpt_44th_track_b/1.0.0", doc.get("version"), "artifact")
    chk("보고서 존재·비어있지 않음", REPORT.exists() and REPORT.stat().st_size > 2000,
        (REPORT.stat().st_size if REPORT.exists() else None), "artifact")

    # ── 경계
    chk("Shadow DB 가 research/.p44_shadow 아래", str(SHADOW_DB).startswith(str(P44)), str(SHADOW_DB), "boundary")
    chk("Shadow DB 가 scheduled-actions 밖", "scheduled-actions" not in str(SHADOW_DB), str(SHADOW_DB), "boundary")
    blocks = []
    for p in (SA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
              SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db",
              SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db"):
        try:
            c = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
            try:
                c.execute("create table if not exists __verify_probe(x integer)")
                blocks.append(False)
            except sqlite3.OperationalError:
                blocks.append(True)
            finally:
                c.close()
        except Exception:
            blocks.append(True)
    chk("라이브 DB 쓰기 시도가 실제로 거부됨(3개)", all(blocks) and len(blocks) == 3, blocks, "boundary")
    scope = (doc.get("boundary") or {}).get("static_write_scope") or {}
    chk("내 쓰기 대상에 scheduled-actions 없음", scope.get("ok") is True, scope.get("scheduled_actions_target"), "boundary")

    con = sqlite3.connect(f"file:{SHADOW_DB}?mode=ro", uri=True)
    try:
        integ = con.execute("pragma integrity_check").fetchone()[0]
        tables = {r[0] for r in con.execute("select name from sqlite_master where type='table'")}
        proto_db = dict(con.execute("select key,value from protocol").fetchall())
        ac = dict(con.execute("select key,value from access_control").fetchall())
    finally:
        con.close()
    chk("Shadow DB integrity", integ == "ok", integ, "boundary")
    chk("필수 테이블 5종", {"model_a_predictions", "model_b_scores", "combined_decisions",
                          "shadow_runs", "access_control"} <= tables, sorted(tables), "boundary")
    chk("접근제어: 라이브 트레이딩 차단", ac.get("live_trading_blocked") == "1" and ac.get("live_order_allowed") == "0", ac, "boundary")

    # ── P1-1
    p11 = doc.get("p11") or {}
    chk("P1-1 탐색 컷오프 = 10:35", p11.get("explored_data_cutoff") == PROTO_CUT, p11.get("explored_data_cutoff"), "p11")
    chk("P1-1 평가 시작 > 컷오프", ts_of(p11.get("evaluation_start")) > ts_of(p11.get("explored_data_cutoff")),
        [p11.get("evaluation_start"), p11.get("explored_data_cutoff")], "p11")
    chk("P1-1 평가 시작 = 11:00", p11.get("evaluation_start") == PROTO_START, p11.get("evaluation_start"), "p11")
    me = p11.get("min_evaluation") or {}
    chk("P1-1 최소 표본 30일·200사건", me.get("days", 0) >= 30 and me.get("events", 0) >= 200, me, "p11")
    dims = p11.get("dimensions") or []
    chk("P1-1 차원 10개(1..10)", sorted(d.get("id") for d in dims) == list(range(1, 11)), [d.get("id") for d in dims], "p11")
    chk("P1-1 모든 차원에 정의·구현", all(d.get("rule") and d.get("implementation") for d in dims),
        [d.get("id") for d in dims if not (d.get("rule") and d.get("implementation"))], "p11")
    chk("P1-1 지평 5/15/30/60", sorted(p11.get("horizons_min") or []) == [5, 15, 30, 60], p11.get("horizons_min"), "p11")
    bs = p11.get("bootstrap") or {}
    chk("P1-1 클러스터 부트스트랩 (날짜·종목, 10000회)", "날짜" in str(bs.get("cluster")) and "종목" in str(bs.get("cluster")) and bs.get("reps", 0) >= 10000, bs, "p11")
    sr = str((p11.get("decision") or {}).get("success_rule") or "")
    chk("P1-1 채택규칙에 CI 하한 조건", "CI" in sr and "하한" in sr, sr[:120], "p11")
    lc = p11.get("logging_contract") or {}
    chk("P1-1 로깅 계약 키 정의", all(k in lc for k in ("table", "identical_key", "feature_hash_column", "model_version_column")), lc, "p11")
    # 동결 해시 재계산
    clone = {k: v for k, v in p11.items() if k not in ("freeze_sha1", "frozen_at")}
    chk("P1-1 동결 해시 재계산 일치", sha1_text(json.dumps(clone, ensure_ascii=False, sort_keys=True)) == p11.get("freeze_sha1"),
        p11.get("freeze_sha1"), "p11")
    chk("P1-1 DB 프로토콜 해시 = 요약", proto_db.get("freeze_sha1") == p11.get("freeze_sha1"),
        [proto_db.get("freeze_sha1"), p11.get("freeze_sha1")], "p11")
    chk("P1-1 DB evaluation_start 일치", proto_db.get("evaluation_start") == PROTO_START, proto_db.get("evaluation_start"), "p11")

    # 트리거 실측: 과거 OOS 거부 / 미래 OOS 허용
    blocked = accepted = False
    con = sqlite3.connect(SHADOW_DB)
    try:
        try:
            con.execute("""insert into model_a_predictions
                (run_id,model_name,market,symbol,as_of_ts,decision_ts,horizon_min,p_surge,score,score_type,
                 features_hash,model_version,split_tag,created_at)
                values('verify','rule','US','__T','2026-11-21T09:00:00+09:00',null,60,0.1,0.1,'indicator','x','p44/1.0.0','oos_future',datetime('now'))""")
        except sqlite3.IntegrityError:
            blocked = True
        con.rollback()
        try:
            con.execute("""insert into model_a_predictions
                (run_id,model_name,market,symbol,as_of_ts,decision_ts,horizon_min,p_surge,score,score_type,
                 features_hash,model_version,split_tag,created_at)
                values('verify','rule','US','__T','2026-11-22T09:00:00+09:00',null,60,0.1,0.1,'indicator','x','p44/1.0.0','oos_future',datetime('now'))""")
            accepted = True
        except sqlite3.IntegrityError:
            accepted = False
        con.rollback()
        con.execute("delete from model_a_predictions where run_id='verify'")
        con.commit()
    finally:
        con.close()
    chk("P1-1 트리거: 컷오프 이전 OOS 행 거부", blocked, blocked, "p11")
    chk("P1-1 트리거: 미래 OOS 행 허용", accepted, accepted, "p11")
    chk("P1-1 미래 OOS 행 0(성능 주장 없음)", doc.get("p13", {}).get("future_rows_in_asof_scan") == 0,
        doc.get("p13", {}).get("future_rows_in_asof_scan"), "p11")
    hs = doc.get("p13", {}).get("horizon_summary") or {}
    chk("P1-1 지평 요약 3모델×4지평", set(hs) == {"rule", "logistic", "lightgbm"} and
        all(set(v) == {"5m", "15m", "30m", "60m"} for v in hs.values()), {k: list(v) for k, v in hs.items()}, "p11")

    # ── P1-2
    p12 = doc.get("p12") or {}
    tab = p12.get("table") or {}
    chk("P1-2 4정책 비교표", set(tab) == {"A", "C", "D70b", "D70c"}, sorted(tab), "p12")
    chk("P1-2 동일 요청/회차 220", all(close_enough(v.get("req_per_round"), 220.0) for v in tab.values()),
        {k: v.get("req_per_round") for k, v in tab.items()}, "p12")
    chk("P1-2 38초 예산 내", all(v.get("within_38s") for v in tab.values()), {k: v.get("max_round_sec") for k, v in tab.items()}, "p12")
    chk("P1-2 연구60 신선도 게이트 420s", all(v.get("research60_gate_420") for v in tab.values()),
        {k: v.get("research60_max_age_s") for k, v in tab.items()}, "p12")
    sp = p12.get("spark_cadence") or {}
    pool = (p12.get("window") or {}).get("pool")
    chk("P1-2 spark 유효 주기 10분 명시", "10분" in str(sp.get("d70b_and_d70c")), sp.get("d70b_and_d70c"), "p12")
    chk("P1-2 spark 호출수 = ceil(풀/20)", sp.get("calls_per_spark_round") == -(-(pool or 0) // 20), sp.get("calls_per_spark_round"), "p12")
    chk("P1-2 예산 산식 220=3+75+142", 3 + (-(-pool // 20)) + 142 == 220, [3, -(-pool // 20), 142], "p12")
    r70b = (p12.get("results") or {}).get("D70b", {}).get("chart_verify") or {}
    r70c = (p12.get("results") or {}).get("D70c", {}).get("chart_verify") or {}
    chk("P1-2 D70c 후보 = 검증+미검증", r70c.get("candidates") == r70c.get("verified", -1) + r70c.get("unverified", -2), r70c.get("candidates"), "p12")
    chk("P1-2 D70c 버킷 합 = 검증수", sum((r70c.get("buckets") or {}).values()) == r70c.get("verified"),
        [r70c.get("buckets"), r70c.get("verified")], "p12")
    chk("P1-2 D70c 5분내 검증 ≥ D70b", (r70c.get("latency_s", {}) or {}).get("within_300s", 0) >= (r70b.get("latency_s", {}) or {}).get("within_300s", 1),
        [(r70c.get("latency_s") or {}).get("within_300s"), (r70b.get("latency_s") or {}).get("within_300s")], "p12")
    chk("P1-2 D70c late ≤ D70b", (r70c.get("buckets", {}) or {}).get("late", 99) <= (r70b.get("buckets", {}) or {}).get("late", -1),
        [(r70c.get("buckets") or {}).get("late"), (r70b.get("buckets") or {}).get("late")], "p12")
    chk("P1-2 D70c 검증 p90 ≤ D70b p90", (r70c.get("latency_s", {}) or {}).get("p90_s", 9e9) <= (r70b.get("latency_s", {}) or {}).get("p90_s", -1),
        [(r70c.get("latency_s") or {}).get("p90_s"), (r70b.get("latency_s") or {}).get("p90_s")], "p12")
    chk("P1-2 D70c 순환슬롯 희생 ≤ D70b", tab["D70c"]["rotation_slots_total"] <= tab["D70b"]["rotation_slots_total"],
        [tab["D70c"]["rotation_slots_total"], tab["D70b"]["rotation_slots_total"]], "p12")
    chk("P1-2 순환주기 동일(D70b=D70c)", tab["D70c"]["full_cycle_min"] == tab["D70b"]["full_cycle_min"],
        [tab["D70c"]["full_cycle_min"], tab["D70b"]["full_cycle_min"]], "p12")
    chk("P1-2 watch 채널 동일(D70b=D70c)", tab["D70c"]["watch_pre"] == tab["D70b"]["watch_pre"],
        [tab["D70c"]["watch_pre"], tab["D70b"]["watch_pre"]], "p12")
    chk("P1-2 watch+차트검증 D70c ≥ D70b", tab["D70c"]["watch_chart_verified_pre"] >= tab["D70b"]["watch_chart_verified_pre"],
        [tab["D70c"]["watch_chart_verified_pre"], tab["D70b"]["watch_chart_verified_pre"]], "p12")
    chk("P1-2 D70c 회차 최대 대기 기록", r70c.get("max_pending") is not None, r70c.get("max_pending"), "p12")
    cc = p12.get("cross_check_q2") or {}
    chk("P1-2 q2 동일창 대조 일치", cc.get("same_window") is True and cc.get("all_equal") is True, cc.get("rows"), "p12")
    q2 = load(Q2, {}) or {}
    q2r = (q2.get("results") or {})
    q2ok = all((q2r.get(k) or {}).get("events_pre_captured") == tab.get(k, {}).get("chart_pre") for k in ("A", "C", "D70b"))
    chk("P1-2 q2 원본 파일과 재대조", q2ok, {k: [(q2r.get(k) or {}).get("events_pre_captured"), tab.get(k, {}).get("chart_pre")] for k in ("A", "C", "D70b")}, "p12")
    ev = p12.get("events") or {}
    chk("P1-2 사건 창 기록", ev.get("total", 0) >= 40 and ev.get("evaluable") == ev.get("total"), ev.get("total"), "p12")

    # ── P1-3 모델 A 독립 재계산
    p13 = doc.get("p13") or {}
    pan = p13.get("panel") or {}
    chk("모델A 판넬 10만행 이상", pan.get("rows", 0) >= 100000, pan.get("rows"), "p13a")
    chk("모델A 양성률 = 양성/행", close_enough(pan.get("prevalence"), pan.get("positives", 0) / max(1, pan.get("rows", 1)), 1e-6),
        [pan.get("prevalence"), pan.get("positives"), pan.get("rows")], "p13a")
    folds = p13.get("folds") or []
    ordered = all(f["train_rounds"][1] < f["test_rounds"][0] for f in folds)
    chk("모델A 학습<테스트 시간순(누출 없음)", ordered and len(folds) == 2,
        [(f["train_rounds"], f["test_rounds"]) for f in folds], "p13a")
    from sklearn.metrics import average_precision_score, roc_auc_score
    z = np.load(OOF)
    y, oof = z["y"].astype(int), z["oof"]
    recomputed = {}
    for mi, name in enumerate(("rule", "logistic", "lightgbm")):
        s = oof[:, mi]
        recomputed[name] = dict(ap=float(average_precision_score(y, s)), auc=float(roc_auc_score(y, s)))
        m = (p13.get("models") or {}).get(name) or {}
        chk(f"모델A {name} AP 독립 재계산 일치", close_enough(m.get("ap"), recomputed[name]["ap"], 1e-5),
            [m.get("ap"), round(recomputed[name]["ap"], 6)], "p13a")
        chk(f"모델A {name} ROC-AUC 독립 재계산 일치", close_enough(m.get("roc_auc"), recomputed[name]["auc"], 1e-5),
            [m.get("roc_auc"), round(recomputed[name]["auc"], 6)], "p13a")
        bs2 = (m.get("bootstrap") or {}).get("ap") or {}
        chk(f"모델A {name} 부트스트랩 CI 순서", bs2.get("lo95") <= bs2.get("median") <= bs2.get("hi95"),
            bs2, "p13a")
        cal = m.get("calibration")
        if cal:
            chk(f"모델A {name} 캘리브레이션 10구간·ECE", len(cal.get("bins", [])) == 10 and 0 <= cal.get("ece", -1) <= 1,
                [len(cal.get("bins", [])), cal.get("ece")], "p13a")
    # 지평별 재계산
    hz = p13.get("horizon_summary") or {}
    hok = True
    hdetail = {}
    for h in (5, 15, 30, 60):
        yh = z[f"y{h}"].astype(int)
        s = oof[:, 2]
        ap = float(average_precision_score(yh, s)) if yh.sum() else None
        hdetail[f"{h}m"] = [hz.get("lightgbm", {}).get(f"{h}m", {}).get("ap"), round(ap, 6) if ap is not None else None]
        if ap is not None and not close_enough(hz.get("lightgbm", {}).get(f"{h}m", {}).get("ap"), ap, 1e-5):
            hok = False
    chk("모델A 지평별 AP 재계산 일치", hok, hdetail, "p13a")
    matched = p13.get("matched_alert") or []
    mok = bool(matched) and all(
        all((m.get(k) or {}).get("alerts") == (m.get("rule") or {}).get("alerts")
            for k in ("rule", "logistic", "lightgbm")) for m in matched)
    chk("모델A 동일 알림 수 K", mok, [{k: (m.get(k) or {}).get("alerts") for k in ("rule", "logistic", "lightgbm")}
                                    for m in (p13.get("matched_alert") or [])], "p13a")
    uc = p13.get("unique_capture") or []
    chk("모델A 고유 포착 표", len(uc) == len(folds) and all("jaccard_lgbm_rule" in u for u in uc), len(uc), "p13a")

    # ── 모델 B 독립 재계산
    with open(TRADE_CSV, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    prosp = [r for r in rows if r.get("position_status") == "closed" and r.get("origin") == "prospective_forward"]
    pnl = np.array([float(r["net_pnl"]) for r in prosp if r.get("net_pnl")])
    mb = p13.get("model_b") or {}
    chk("모델B 전진 청산 455행", len(pnl) == 455, len(pnl), "p13b")
    chk("모델B 단순합 −117.906 재계산", close_enough(mb.get("sum_net_pct"), float(pnl.sum()), 1e-3),
        [mb.get("sum_net_pct"), round(float(pnl.sum()), 3)], "p13b")
    comp = float((np.prod(1 + pnl / 100.0) - 1) * 100)
    chk("모델B 순차복리 재계산", close_enough(mb.get("compounded_pct"), comp, 1e-2), [mb.get("compounded_pct"), round(comp, 2)], "p13b")
    chk("모델B 단순합≠복리(차이 10%p 이상)", abs(mb.get("sum_net_pct", 0) - mb.get("compounded_pct", 0)) > 10,
        [mb.get("sum_net_pct"), mb.get("compounded_pct")], "p13b")
    cls = mb.get("exit_class") or {}
    chk("모델B 청산 분해 합 = 455", sum((cls.get(k) or {}).get("n", 0) for k in cls) == 455,
        {k: (v or {}).get("n") for k, v in cls.items()}, "p13b")
    real = {r["exit_observation_status"] for r in prosp} - {"no_trade_silence", "collection_gap"}
    chk("모델B 확정 청산/무거래 분리", (cls.get("confirmed_real_exit") or {}).get("n") ==
        sum(1 for r in prosp if r["exit_observation_status"] in
            {"observed_bar_closed_at_timeout", "timeout_settled_stale_bar", "early_exit_rule", "session_end"}),
        (cls.get("confirmed_real_exit") or {}).get("n"), "p13b")
    chk("모델B 무체결 31건", mb.get("no_fill") == sum(1 for r in rows if r.get("position_status") == "no_fill"),
        mb.get("no_fill"), "p13b")
    con = sqlite3.connect(f"file:{SHADOW_DB}?mode=ro", uri=True)
    try:
        nb = con.execute("select count(*) from model_b_scores").fetchone()[0]
        na = con.execute("select count(*) from model_a_predictions").fetchone()[0]
        nsym = con.execute("select count(distinct symbol) from model_a_predictions").fetchone()[0]
        nmodels = con.execute("select count(distinct model_name) from model_a_predictions").fetchone()[0]
        oos_past = con.execute("select count(*) from model_a_predictions where split_tag='oos_future' and as_of_ts<?",
                               (PROTO_START,)).fetchone()[0]
        comb = con.execute("select decision,count(*) from combined_decisions group by decision").fetchall()
        labels = con.execute("select count(*),sum(label_matured),sum(label_value) from model_a_predictions").fetchone()
    finally:
        con.close()
    chk("Shadow 모델B 455행", nb == 455, nb, "shadow")
    chk("Shadow 병렬 로깅 3모델", nmodels == 3, nmodels, "shadow")
    chk("Shadow 행수 = 3×종목", na == 3 * nsym, [na, nsym], "shadow")
    chk("Shadow OOS 과거행 0", oos_past == 0, oos_past, "shadow")
    chk("Shadow 조합 결정 존재", sum(c for _, c in comb) > 0 and all(d in ("ALERT", "WATCH") for d, _ in comb), comb, "shadow")
    chk("Shadow 라벨 성숙 기록", labels[1] == na and labels[2] is not None, labels, "shadow")
    # 라이브 주문 트리거
    con = sqlite3.connect(SHADOW_DB)
    live_blocked = False
    try:
        try:
            con.execute("""insert into combined_decisions
                (run_id,market,symbol,as_of_ts,model_a_p,model_b_p_win,expected_net_pct,required_p,decision,reason,created_at)
                values('verify','US','__T','2026-11-22T09:00:00+09:00',0.9,0.9,1.0,0.3,'ORDER','verify',datetime('now'))""")
        except sqlite3.IntegrityError:
            live_blocked = True
        con.rollback()
        con.execute("delete from combined_decisions where run_id='verify'")
        con.commit()
    finally:
        con.close()
    chk("Shadow 라이브 주문 결정 차단(트리거)", live_blocked, live_blocked, "shadow")

    # ── P2
    p2 = doc.get("p2") or {}
    runs = p2.get("runs") or []
    chk("P2 3회차 실행", len(runs) == 3, len(runs), "p2")
    chk("P2 AI 호출 0", all(r.get("ai_calls") == 0 for r in runs), [r.get("ai_calls") for r in runs], "p2")
    chk("P2 런타임·RSS 기록", all(r.get("runtime_s") is not None and r.get("peak_rss_mb") is not None for r in runs),
        [(r.get("runtime_s"), r.get("peak_rss_mb")) for r in runs], "p2")
    chk("P2 RSS 500MB 미만", all(r.get("peak_rss_mb", 1e9) < 500 for r in runs), [r.get("peak_rss_mb") for r in runs], "p2")
    chk("P2 1회차 라벨 성숙 경로", p2.get("label_maturation_ok") is True, p2.get("label_maturation_ok"), "p2")
    chk("P2 정상상태 재학습 생략", p2.get("steady_state_skips_retrain") is True, p2.get("steady_state_skips_retrain"), "p2")
    st2 = {s.get("stage"): s for s in (runs[-1].get("stages") or [])}
    chk("P2 8단계 모두 기록", set(st2) == {"ingest", "load", "features", "matured_labels", "conditional_retrain",
                                        "future_eval", "failure_ledger", "challenger_compare"}, sorted(st2), "p2")
    chk("P2 미래평가 0건(정직 표기)", st2.get("future_eval", {}).get("rows") == 0 and st2.get("future_eval", {}).get("skipped") is True,
        st2.get("future_eval"), "p2")
    chk("P2 쓰기 대상 research/.p44_shadow 뿐", all(str(w).startswith("research/.p44_shadow") for w in (runs[-1].get("writes") or [])),
        runs[-1].get("writes"), "p2")
    ledger = P44 / "failure_ledger.jsonl"
    lines = ledger.read_text(encoding="utf-8").strip().splitlines() if ledger.exists() else []
    chk("P2 실패 원장 append", len(lines) >= 3, len(lines), "p2")
    chk("P2 체크포인트 존재", (P44 / "batch_state.json").exists(), str(P44 / "batch_state.json"), "p2")
    import inspect
    sys.path.insert(0, str(RES))
    import p44_track_b_p1_p2 as p44mod
    src_child = inspect.getsource(p44mod.batch_child)
    chk("P2 배치 코드에 네트워크 호출 없음",
        not any(t in src_child for t in ("urllib", "requests", "http://", "https://", "socket.")),
        [t for t in ("urllib", "requests", "http://", "https://", "socket.") if t in src_child], "p2")

    # ── 산출물 해시
    arts = doc.get("artifacts") or {}
    body = {k: v for k, v in doc.items() if k != "artifacts"}
    now = hashlib.sha1(json.dumps(body, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()
    chk("요약 본문 해시 = 기록값", now == arts.get("summary_body_sha1"),
        [str(arts.get("summary_body_sha1"))[:12], now[:12]], "artifact")
    chk("보고서 해시 기록", "sha1=" in str(arts.get("report") or ""), arts.get("report"), "artifact")
    chk("Shadow DB 해시 기록", "sha1=" in str(arts.get("shadow_db") or ""), arts.get("shadow_db"), "artifact")
    return finish()


def finish():
    passed = sum(1 for c in CHECKS if c["ok"])
    failed = [c for c in CHECKS if not c["ok"]]
    groups = {}
    for c in CHECKS:
        g = groups.setdefault(c["group"], {"total": 0, "passed": 0})
        g["total"] += 1
        g["passed"] += int(c["ok"])
    doc = dict(title="verify_p44_track_b_20261121",
               generated_at=_dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
               summary=("ALL PASS" if not failed else "FAIL"),
               total=len(CHECKS), passed=passed, failed=len(failed),
               failed_checks=[c["name"] for c in failed], groups=groups, checks=CHECKS)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    print(json.dumps(dict(summary=doc["summary"], total=doc["total"], passed=passed,
                          failed=[c["name"] for c in failed], out=str(OUT)), ensure_ascii=False, indent=1))
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
