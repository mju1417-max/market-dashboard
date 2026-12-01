#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P103-A·P103-C 를 연구 대기열(knowledge.db `hypotheses`)에 정식 등록한다 — 제100차 2항.

지시: 정욱님 2026-11-28 16:07 KST (제100차 2항)
  "P103-A(바이낸스 동시상승 확인 필터)와 P103-C(바이낸스 3분 +2% 급등 추격 금지)를 기존 연구
   대기열에 정식 가설/후보로 등록하라."

왜 이 스크립트인가
  · 연구 대기열 원장은 `scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db` 로 **고정**이다
    (예약 check 샌드박스가 `research/` 에 쓸 수 없어 경로를 바꾸면 장부가 갈라진다 — action.md 참조).
  · 같은 방식으로 등록한 선례가 `research/p94_krus_session_hypotheses.py`(91차 원인 가설)다:
    백업 → `hypotheses` 행 → `daily_dev_retests` 재평가 조건. 그 형식을 그대로 따른다.
  · `strategy_registry`(candidate)에는 넣지 않는다. 거기 넣으면 온라인 평가기가 실제 규칙으로
    집어가므로, 아직 **전진검증 전**인 필터를 매매 규칙으로 승격시키는 셈이 된다.

등록 내용(근거 수치는 research/reports/p103_external_lead_sources_pilot_20261128.md 실측)
  P103-A  바이낸스 동시상승 확인 필터 — 업비트 1분 +1% 급등 중 바이낸스가 같은 분 +0.5% 이상
          동반한 경우 60분 내 +5% 도달 26.2% vs 미동반 20.6%(1.27배), 60분 평균 −0.44% vs −0.66%.
  P103-C  바이낸스 3분 +2% 급등 추격 금지 — BN 3분 +2% 뒤 업비트 60분 −1.58%(t=−3.59).

CLI
  python3 research/p103_queue_register.py --dry-run
  python3 research/p103_queue_register.py
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
from datetime import datetime, timedelta, timezone

WS = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
QUEUE_DB = os.path.join(WS, "scheduled-actions", "🔬-자가발전-패턴-연구", "state", "knowledge.db")
BACKUP_DIR = os.path.join(WS, "research", ".queue_backups")
OUT_JSON = os.path.join(WS, "research", "evaluation_summaries", "p103_queue_register_20261128.json")
KST = timezone(timedelta(hours=9))
VERSION = "p103/1.0.0"
TASK = "P103-QUEUE-20261128"
DATA_CUTOFF = "2026-11-28 15:00 KST (파일럿 정렬 구간 2026-11-25 15:00~11-28 15:00)"
PILOT = "research/reports/p103_external_lead_sources_pilot_20261128.md"

HYPOTHESES = [
    dict(
        hypothesis_id="P103_A_BN_SIMULTANEOUS_CONFIRM",
        market="UP",
        bucket="leading_source_filter",
        rationale=("업비트 1분 +1% 급등이 바이낸스 동시 상승(같은 분 +0.5% 이상)을 동반하면 그 급등은 "
                   "가짜(단독) 상승이 아니라 시장 공통 수급이라 60분 안 +5% 도달률이 높다 — 실측 26.2% vs 20.6%."),
        spec=dict(
            kind="filter_hypothesis_not_a_trading_rule",
            not_a_trading_rule=True,
            market="UP",
            base_signal="업비트 KRW 1분봉 +1.0% 이상 상승(직전 봉 종가 대비)",
            filter="같은 분(±60초) 바이낸스 USDT 1분봉 수익률 >= +0.5%",
            decision_time="신호 봉 마감 직후(트레일링만 사용, 미래 봉 없음)",
            metric=["60분 내 +5% 도달률(동반 vs 미동반)", "60분 평균 수익률 − 왕복비용 34bp",
                    "동반 여부별 AUC·이항 p(다중비교 Bonferroni)"],
            data="업비트 1분봉(운영 upbit_1m.db) + 바이낸스 klines(data-api.binance.vision, api.binance.com은 451 차단)",
            falsifier=("동반/미동반 도달률 차이의 95% CI가 0을 포함하거나, 비용 34bp 차감 후 기대수익이 "
                       "미동반보다 낮으면 기각"),
            cost_bps=34,
            pilot_evidence=dict(note="3일 파일럿(1분 정렬 4,314분·60종목)", reach5_within60_pct=26.2,
                                reach5_within60_pct_unconfirmed=20.6, lift=1.27,
                                mean60_with=(-0.44), mean60_without=(-0.66)),
            caution="동반군도 60분 평균이 −0.44%다 — **단독 매매 신호가 아니라 기존 신호의 필터**로만 검증한다.",
        ),
        retest=dict(type="forward_filter_eval", market="UP", min_new_base_signals=300, window_days=14,
                    cost_bps=34, needs="필터 적용/미적용 두 팔의 전진 표본이 300건 이상 쌓이면 재판정"),
    ),
    dict(
        hypothesis_id="P103_C_BN_3MIN_2PCT_CHASE_BAN",
        market="UP",
        bucket="leading_source_exhaustion",
        rationale=("바이낸스가 3분에 +2% 급등하면 그 뒤 업비트는 따라 오르는 대신 60분 뒤 −1.58%(t=−3.59)로 "
                   "되돌린다 — 선행 신호를 따라 사는 진입을 금지하는 규칙이 손실을 줄인다."),
        spec=dict(
            kind="avoid_rule_hypothesis",
            not_a_trading_rule=True,
            market="UP",
            trigger="바이낸스 USDT 3분 수익률 >= +2.0%(업비트 3분 수익률 < +2.0%인 구간만)",
            action="그 시점 신규 진입 금지(보유 중이면 청산 후보)",
            metric=["발동 시점 이후 업비트 60분 수익률", "발동 회피로 피한 손실 vs 놓친 수익",
                    "회피 규칙 적용/미적용 두 팔의 비용 차감 순수익"],
            data="업비트 1분봉 + 바이낸스 klines(data-api.binance.vision)",
            falsifier="발동 구간 이후 60분 평균 수익률이 0 이상으로 바뀌면(또는 기존 진입보다 좋으면) 기각",
            cost_bps=34,
            pilot_evidence=dict(note="3일 파일럿", n=193, mean60=(-0.218), t60=(-2.13),
                                mean60_excess_vs_control=(-1.58), t_excess=(-3.59)),
            caution="청산·회피 규칙 후보다 — 진입 신호로 쓰지 않는다.",
        ),
        retest=dict(type="forward_avoid_eval", market="UP", min_new_triggers=150, window_days=14,
                    cost_bps=34, needs="발동 150건 이상 누적 뒤 회피 손익 비교로 재판정"),
    ),
]


def now_s():
    return datetime.now(KST).isoformat(timespec="seconds")


def backup(db):
    os.makedirs(BACKUP_DIR, exist_ok=True)
    dst = os.path.join(BACKUP_DIR, "knowledge.db.bak_p103queue_%s" % datetime.now(KST).strftime("%Y%m%d_%H%M%S"))
    shutil.copy2(db, dst)
    return dst


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)
    if not os.path.exists(QUEUE_DB):
        print(json.dumps({"ok": False, "note": "knowledge.db 없음: %s" % QUEUE_DB}, ensure_ascii=False))
        return 2
    now = now_s()
    bak = None if a.dry_run else backup(QUEUE_DB)
    con = sqlite3.connect(QUEUE_DB, timeout=30)
    con.execute("pragma busy_timeout=30000")
    plan, inserted, skipped = [], [], []
    for h in HYPOTHESES:
        spec = dict(h["spec"])
        spec["retest_condition"] = h["retest"]
        spec["pilot_report"] = PILOT
        disc = dict(source="P103 외부 선행정보원 파일럿(2026-11-28 15:40 KST)",
                    pilot_report=PILOT,
                    registered_by="제100차 2항(정욱님 2026-11-28 16:07 KST)",
                    evidence=h["spec"]["pilot_evidence"],
                    fact_vs_hypothesis="evidence 는 파일럿 실측치, 규칙화·전진검증 여부는 아직 가설이다")
        val = dict(status="queued", verdict="미판정(전진검증 전)",
                   verdict_rule="재평가 조건(min 표본)을 채우면 재판정 — 이 행은 매매 규칙이 아니며 승격·발송과 무관",
                   retest_condition=h["retest"], live_promotion_unchanged={"live_enabled": False})
        feats = dict(feature_set="업비트 1분봉 수익률 + 바이낸스 1분봉 수익률(정렬 키: 분 단위 UTC)",
                     note="두 시장 봉을 같은 분에 정렬한다. 업비트 봉 수신 지연(p50 수십 초)이 있어 "
                          "판단 시각은 '업비트 봉 마감 + 수신' 기준으로만 잡는다(미래참조 금지)")
        plan.append(dict(hypothesis_id=h["hypothesis_id"], market=h["market"], status="queued",
                         spec=spec, retest=h["retest"]))
        if a.dry_run:
            continue
        cur = con.execute(
            "insert or ignore into hypotheses(hypothesis_id, version, market, source_failure_type,"
            " source_bucket, source_n, rationale, spec_json, features_json, counterexamples_json,"
            " discovery_json, validation_json, holdout_json, status, trigger_sig, data_cutoff, created_at)"
            " values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (h["hypothesis_id"], VERSION, h["market"], "P103_LEADING_SOURCE", h["bucket"],
             int(h["spec"]["pilot_evidence"].get("n") or 0), h["rationale"],
             json.dumps(spec, ensure_ascii=False), json.dumps(feats, ensure_ascii=False),
             json.dumps([], ensure_ascii=False), json.dumps(disc, ensure_ascii=False),
             json.dumps(val, ensure_ascii=False), None, "queued", None, DATA_CUTOFF, now))
        (inserted if cur.rowcount else skipped).append(h["hypothesis_id"])
    if not a.dry_run:
        con.commit()
        retests = []
        for h in HYPOTHESES:
            cond = json.dumps(h["retest"], ensure_ascii=False, sort_keys=True)
            rid = "RT-P103-" + hashlib.sha256((TASK + h["hypothesis_id"] + cond).encode()).hexdigest()[:8]
            con.execute("insert or ignore into daily_dev_retests(retest_id, task_id, hypothesis_id, reason,"
                        " condition_json, status, created_at) values(?,?,?,?,?,?,?)",
                        (rid, TASK, h["hypothesis_id"],
                         "P103 파일럿에서 살아남은 필터/회피 후보 — 전진 표본이 조건을 채우면 재판정",
                         cond, "waiting", now))
            retests.append(dict(retest_id=rid, hypothesis_id=h["hypothesis_id"], status="waiting"))
        con.commit()
        rows = con.execute("select hypothesis_id, version, market, status, created_at from hypotheses"
                           " where hypothesis_id like 'P103_%' order by hypothesis_id").fetchall()
        out = dict(ok=True, at=now, db=os.path.relpath(QUEUE_DB, WS), backup=bak,
                   inserted=inserted, skipped=skipped, retests=retests,
                   rows=[dict(zip(["hypothesis_id", "version", "market", "status", "created_at"], r))
                         for r in rows],
                   plan=plan)
        os.makedirs(os.path.dirname(OUT_JSON), exist_ok=True)
        with open(OUT_JSON, "w", encoding="utf-8") as fh:
            json.dump(out, fh, ensure_ascii=False, indent=1)
        con.close()
        print(json.dumps({k: out[k] for k in ("ok", "at", "inserted", "skipped", "retests", "rows")},
                         ensure_ascii=False, indent=1))
        return 0
    con.close()
    print(json.dumps({"ok": True, "dry_run": True, "plan": plan}, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
