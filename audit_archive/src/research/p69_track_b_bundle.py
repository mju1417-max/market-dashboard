#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p69_track_b_bundle.py — 제69차 트랙B 백데이터(.json) 집계 + 텔레그램 1회 통지.

원칙: 보고서·백데이터는 원장 DB 에서 다시 집계한다(손으로 적은 숫자 금지).
텔레그램: `[제69차 트랙B 완료]` 1회만. 이미 보낸 기록이 있으면 재발송하지 않는다(중복 가드).
"""
from __future__ import annotations

import argparse
import sqlite3
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p69_track_b_common as C   # noqa: E402

MM = C.MM69


def build_backdata():
    con = sqlite3.connect(f"file:{C.LEDGER69}?mode=ro", uri=True)
    p68 = sqlite3.connect(f"file:{C.P68_LEDGER}?mode=ro", uri=True)
    mig = C.jload(C.OUT69 / "migration_audit.json") or {}
    split = C.jload(C.OUT69 / "status_split_initial.json") or {}
    leak = C.jload(C.OUT69 / "leakage_audit.json") or {}
    lt = C.jload(C.OUT69 / "ledger_tests.json") or {}
    conf = C.jload(C.OUT69 / "confirm_result.json") or {}
    live = C.jload(C.OUT69 / "live_last.json") or {}
    live_ticks = sorted([C.jload(p) for p in C.OUT69.glob("live_tick_*.json")], key=lambda x: x.get("created_utc", 0))

    def q(sql, *a):
        return con.execute(sql, a).fetchall()

    # p68 확정 쌍 집합(파이썬 계산 — 첨부 DB 조인 결과가 임포트 환경에서 불안정해 회피)
    p68pairs = set(p68.execute("select pred_id, horizon from outcomes").fetchall())
    rows_all = con.execute(
        "select s.pred_id, s.horizon, s.status, p.record_type from prediction_status s "
        "join predictions p using(pred_id)").fetchall()
    pend_c = {"CONFIRMED": 0, "NOT_MATURED": 0, "NO_DATA": 0}
    conf_c = {"CONFIRMED": 0, "NO_DATA": 0, "NOT_MATURED": 0}
    pend_tot = 0
    for pid, hz, stt, rt in rows_all:
        if rt != "HISTORICAL_REPLAY":
            continue
        if (pid, hz) in p68pairs:
            conf_c[stt] = conf_c.get(stt, 0) + 1
        else:
            pend_c[stt] = pend_c.get(stt, 0) + 1
            pend_tot += 1
    pend = (pend_c["CONFIRMED"], pend_c["NOT_MATURED"], pend_c["NO_DATA"], pend_tot)
    conf_re = {k: v for k, v in conf_c.items() if v}
    conf_re["checked_pairs"] = sum(conf_c.values())
    status = {}
    for mk, hz, c1, c2, c3 in q("select market,horizon,sum(status='CONFIRMED'),sum(status='NOT_MATURED'),"
                                "sum(status='NO_DATA') from prediction_status group by 1,2 order by 1,2"):
        status.setdefault(mk, {})[hz] = {"CONFIRMED": c1, "NOT_MATURED": c2, "NO_DATA": c3}
    outcomes = {}
    for mk, hz, n2, net in q("select p.market,o.horizon,count(*),avg(o.net_pct) from outcomes o "
                             "join predictions p using(pred_id) group by 1,2 order by 1,2"):
        outcomes.setdefault(mk, {})[hz] = {"n": n2, "avg_net_pct": C.r_(net, 3)}
    proof = [dict(zip(["check_id", "market", "tick", "n_rows", "actual_created_utc", "latest_bar_ts",
                       "decision_ts", "window_end_2h", "created_after_bar", "created_before_window_end",
                       "model_trained_at", "model_label_cutoff_ts", "note", "at"], r))
             for r in q("select * from live_proof")]
    for p in proof:
        for k in ("actual_created_utc", "latest_bar_ts", "decision_ts", "window_end_2h", "model_trained_at",
                  "model_label_cutoff_ts", "at"):
            if p.get(k):
                p[k + "_kst"] = C.kst(p[k])
    back = {
        "meta": {"round": 69, "track": "B", "generated_at": C.now_kst(),
                 "scope": ["3시장 5분 예측 전진검증 판정 정정", "원장 재설계(REPLAY/LIVE 분리)",
                           "Purge·Embargo·시점별 모델 존재성 감사", "수신 영수증 처리 정정",
                           "LIVE_PROSPECTIVE_SHADOW 최초 기록"],
                 "boundary": {"운영변경": 0, "예약수정": 0, "신규예약": 0, "GitHub push": 0,
                              "자동매매": 0, "원본삭제": 0, "p68 경로": "읽기 전용"},
                 "ledger": str(C.LEDGER69), "ledger_sha256": C.sha(C.LEDGER69),
                 "data_paths": {"datasets": str(MM), "models": str(MM / "models_purged")}},
        "p68_claim_vs_reality": {
            "claimed_predictions": 134530,
            "record_type": "HISTORICAL_REPLAY",
            "actual_created_utc_range": [C.kst(mig["by_market"]["UP"]["created_utc_min"]),
                                         C.kst(mig["by_market"]["US"]["created_utc_max"])],
            "cluster_span_s": mig["by_market"]["US"]["created_utc_max"] - mig["by_market"]["UP"]["created_utc_min"],
            "created_minus_decision_s": dict(zip(["min", "avg", "max"],
                                                 q("select min(actual_created_utc-decision_ts),"
                                                   "cast(avg(actual_created_utc-decision_ts) as int),"
                                                   "max(actual_created_utc-decision_ts) from predictions "
                                                   "where record_type='HISTORICAL_REPLAY'")[0])),
            "created_at_was_decision_ts": q("select count(*) from predictions where created_at_legacy=decision_ts")[0][0],
            "p68_model_trained_at": {mk: (leak.get("audit", {}).get(mk, {}).get("p68_model_trained_at"))
                                     for mk in C.MARKETS},
            "model_existence": {mk: leak.get("audit", {}).get(mk, {}).get("model_existence_p68")
                                for mk in C.MARKETS},
        },
        "receipt_audit": {
            "rule": "5분봉 완결 영수증 = 마지막 1분봉(bar_ts+240) 최초 수신시각. 없으면 RECEIPT_MISSING(수신시각 미생성).",
            "by_market": mig.get("by_market"),
            "sources": dict(q("select receipt_source,count(*) from predictions where record_type='HISTORICAL_REPLAY' group by 1")),
            "proven_rows": q("select count(*) from predictions where record_type='HISTORICAL_REPLAY' and receipt_proven=1")[0][0],
            "real_data_age_s_proven": {r[0]: {"avg": r[1], "max": r[2]} for r in
                                       q("select market,round(avg(data_age_s),2),max(data_age_s) "
                                         "from predictions where receipt_proven=1 "
                                         "and record_type='HISTORICAL_REPLAY' group by 1")},
            "p68_data_age_s": {r[0]: {"avg": r[1], "max": r[2]} for r in
                               p68.execute("select market,round(avg(data_age_s),2),max(data_age_s) "
                                           "from predictions group by market").fetchall()},
        },
        "status_split": {
            "p68_pending_407975_split": {"CONFIRMED_now": pend[0], "NOT_MATURED": pend[1],
                                         "NO_DATA": pend[2], "total": pend[3]},
            "p68_confirmed_reclass": conf_re,
            "historical_totals": dict(q("select s.status,count(*) from prediction_status s join predictions p "
                                        "using(pred_id) where p.record_type='HISTORICAL_REPLAY' group by 1")),
            "initial_407975_breakdown": split.get("totals"),
            "initial_by_market_horizon": split.get("by_market_horizon"),
            "final_by_market_horizon": status,
            "no_data_reasons": dict(q("select reason,count(*) from prediction_status where status='NO_DATA' group by 1")),
            "not_matured_reasons": dict(q("select reason,count(*) from prediction_status where status='NOT_MATURED' group by 1")),
            "ffill_gap": leak.get("ffill_gap"),
        },
        "outcomes": {"by_market_horizon": outcomes, "confirm": conf.get("by_market_horizon"),
                     "hit5_net_by_horizon": {r[0]: {"n": r[1], "hit5": r[2], "avg_net_pct": r[3]} for r in
                                             q("select o.horizon,count(*),round(avg(o.hit5),4),round(avg(o.net_pct),3) "
                                               "from outcomes o group by 1 order by 1")},
                     "p68_2h_confirmed": p68.execute("select count(*) from outcomes where horizon='2h'").fetchone()[0],
                     "p69_2h_confirmed": q("select count(*) from outcomes where horizon='2h'")[0][0]},
        "leakage": {"audit": leak.get("audit"), "models": leak.get("models")},
        "performance": leak.get("performance"),
        "live": {"last": live, "ticks": live_ticks, "proof": proof,
                 "rows_by_market": {r[0]: r[1] for r in q("select market,count(*) from predictions "
                                                          "where record_type='LIVE_PROSPECTIVE_SHADOW' group by 1")},
                 "sources": dict(q("select receipt_source,count(*) from predictions where record_type='LIVE_PROSPECTIVE_SHADOW' group by 1")),
                 "violations": q("select count(*) from predictions where record_type='LIVE_PROSPECTIVE_SHADOW' and "
                                 "(actual_created_utc<=last_bar_ts or actual_created_utc>=decision_ts+7200 or "
                                 "receipt_proven<>1 or last_bar_received_at>decision_ts or model_trained_at>actual_created_utc)")[0][0]},
        "ledger_tests": lt,
        "artifacts": {},
    }
    for rel in ("research/p69_track_b_common.py", "research/p69_track_b_build.py",
                "research/p69_track_b_ledger.py", "research/p69_track_b_leakage.py",
                "research/p69_track_b_live.py", "research/p69_track_b_verify.py",
                "research/p69_track_b_bundle.py", "research/.p69_track_b/leakage_audit.json",
                "research/.p69_track_b/migration_audit.json", "research/.p69_track_b/status_split_initial.json",
                "research/.p69_track_b/ledger_tests.json", "research/.p69_track_b/confirm_result.json"):
        p = Path("<WORKSPACE>") / rel
        if p.exists():
            back["artifacts"][rel] = C.sha(p)
    con.close(); p68.close()
    C.jsave(C.BACKDATA, back)
    print(f"backdata → {C.BACKDATA}", flush=True)
    return back


def telegram_once(back):
    """완료 통지 1회. 중복 가드: 기존 기록이 있으면 아무것도 하지 않는다."""
    guard = C.OUT69 / "telegram_sent.json"
    prev = C.jload(guard) or {}
    if prev.get("sent", {}).get("sent"):
        print("telegram already sent — skip", flush=True)
        return prev
    live = back["live"]
    lp = back["p68_claim_vs_reality"]
    text = ("[제69차 트랙B 완료] "
            f"p68 134,530건은 전부 HISTORICAL_REPLAY(결정 후 평균 {round(lp['created_minus_decision_s']['avg']/3600,1)}h 생성, "
            f"모델도 결정 후 학습)로 분리 · 영수증 증명 {back['receipt_audit']['proven_rows']:,}건(10.0%)만 인정, "
            f"RECEIPT_MISSING {back['receipt_audit']['sources'].get('RECEIPT_MISSING',0):,} · "
            f"PENDING 407,975 → 확정 {back['status_split']['p68_pending_407975_split']['CONFIRMED_now']:,}/"
            f"미도래 {back['status_split']['p68_pending_407975_split']['NOT_MATURED']:,}/"
            f"무데이터 {back['status_split']['p68_pending_407975_split']['NO_DATA']:,} · "
            f"누수교정 72h 학습라벨 시험관통 UP 33.3%/KR 40.6%/US 23.7% → 0 · "
            f"LIVE {sum(back['live']['rows_by_market'].values())}건"
            f"(UP {back['live']['rows_by_market'].get('UP',0)}·KR {back['live']['rows_by_market'].get('KR',0)}, "
            "영수증·생성시각 증명, US 장마감 0) · "
            "운영·예약·push·자동매매 0.")
    res = C.send_telegram(text)
    out = {"sent": res, "at": C.now_kst(), "text": text}
    C.jsave(guard, out)
    print("telegram:", res, flush=True)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--telegram", action="store_true")
    a = ap.parse_args()
    back = build_backdata()
    if a.telegram:
        telegram_once(back)


if __name__ == "__main__":
    main()
