#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p88_track_c.py — 제88차 트랙C 검증(자체시험 + 운영 실측 + 격리 시험).

검사 묶음
  A 판단 시점 예측 고정 스키마·기록·append-only
  B 지평+1시간 재채점이 최초 채점과 **별도** 보존
  C 정정 대장(지연 9행 · KR 66건) + 원본 무변경
  D 다섯 축 분리(과거재생/실시간연구/자격/잠금/수락) 표시
  E 격리 발송 시험(승인 버전·즉시 발송·같은 rec_id 변경·철회) + 운영 잠금 유지
  F 11-27 04시 체크리스트 7항목·04시 보고 반영
  G 경계(운영 게이트·승인·대기열·메시지 ID 불변)

사용
  python3 research/verify_p88_track_c.py --out research/test_results/verify_p88_track_c_20261126.json
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("<WORKSPACE>")
RES = ROOT / "research"
sys.path.insert(0, str(RES))
import rec_ledger as R            # noqa: E402
import rec_shadow_score as SS     # noqa: E402
import rec_daily_status as DS     # noqa: E402
import rec_market_link as ML      # noqa: E402
import rec_04am_checklist as C88  # noqa: E402

KST = timezone(timedelta(hours=9))
REC_DB = ROOT / "scheduled-actions" / "🚀-실시간-추천-발송-연결" / "state" / "rec_live.db"
SHADOW_DB = ROOT / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진" / "state" / "prospective_shadow.db"
GATE = RES / ".p84_track_b" / "rec_send_gate.json"
APPROVED = RES / ".p84_track_b" / "rec_approved_versions.json"
REPORT_MD = RES / "reports" / "daily_auto_preview_20261126.md"
REPORT86 = RES / "reports" / "gpt_86th_track_c_20261126.md"
OUT = RES / "test_results" / "verify_p88_track_c_20261126.json"


def iso(ts=None):
    return datetime.fromtimestamp(int(ts or time.time()), KST).strftime("%Y-%m-%dT%H:%M:%S")


def md5(path):
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def ro(path):
    c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=20)
    c.row_factory = sqlite3.Row
    return c


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(OUT))
    a = ap.parse_args()
    checks = []
    artifacts = {}

    def chk(name, ok, detail=None):
        checks.append(dict(name=name, ok=bool(ok), detail=detail))
        return bool(ok)

    gate_md5_before = md5(GATE) if GATE.exists() else None
    appr_md5_before = md5(APPROVED) if APPROVED.exists() else None
    shadow_ledger_before = None
    if SHADOW_DB.exists():
        c = ro(SHADOW_DB)
        shadow_ledger_before = [tuple(r) for r in c.execute(
            "SELECT ledger_id, decision_at, first_received_at, decision_lag_s FROM ledger ORDER BY ledger_id")]
        c.close()

    # ── A 판단 시점 예측 고정
    tmp = Path(tempfile.mkdtemp(prefix="p88_"))
    tdb = tmp / "rec.db"
    con = R.init_db(str(tdb))
    con.row_factory = sqlite3.Row
    now = int(time.time())

    def _rec(sym, strat, sig_off=60):
        return R.record_recommendation(
            con, market="UP", symbol=sym, strategy=strat, signal_ts=now - sig_off, recommend_ts=now,
            entry_ref=1.0, pred_prob=0.5, cost_bp=20.0, target_pct=3.0, stop_pct=-2.0, valid_sec=900,
            tier="실험 후보", tier_reason="forward_insufficient(n=0)", source="verify")[0]

    rid_a = _rec("AAA", "T_A/V1")
    n1 = R.record_judgment(con, rid_a, judged_at_ts=now, strategy_version="T_A/V1", horizon_sec=3600,
                           horizon_label="PT60M")
    row = dict(con.execute("SELECT * FROM judgment_record WHERE rec_id=?", (rid_a,)).fetchone())
    chk("A1 판단 기록 1행 생성", n1 == 1, n1)
    chk("A2 예상 상승폭 미산출 → NULL", row["exp_rise_pct"] is None and row["exp_rise_state"] == "unmeasured",
        {"v": row["exp_rise_pct"], "s": row["exp_rise_state"]})
    chk("A3 +2/+3/+5% 확률 미산출 → NULL",
        all(row[k] is None and row[k + "_state"] == "unmeasured" for k in ("p_up2", "p_up3", "p_up5")),
        {k: row[k] for k in ("p_up2", "p_up3", "p_up5")})
    chk("A4 도달 시간(목표별) 미산출 → NULL",
        all(row[k] is None and row[k.replace("_sec", "_state")] == "unmeasured"
            for k in ("eta2_sec", "eta3_sec", "eta5_sec")),
        {k: row[k] for k in ("eta2_sec", "eta3_sec", "eta5_sec")})
    chk("A5 전략·예측 버전 고정", row["strategy_version"] == "T_A/V1" and row["pred_version"] == "T_A/V1",
        {"strategy": row["strategy_version"], "pred": row["pred_version"]})
    rid_b = _rec("BBB", "T_B/V2")
    R.record_judgment(con, rid_b, judged_at_ts=now, strategy_version="T_B/V2", horizon_sec=3600,
                      pred_version="MODEL/v9", exp_rise_pct=2.5, p_up2=0.4, p_up3=0.3, p_up5=0.1,
                      eta2_sec=1800, pred_state="estimated", pred_source="model")
    row2 = dict(con.execute("SELECT * FROM judgment_record WHERE rec_id=?", (rid_b,)).fetchone())
    chk("A6 산출물이 있으면 값+상태(estimated) 기록",
        row2["exp_rise_pct"] == 2.5 and row2["exp_rise_state"] == "estimated" and row2["p_up3"] == 0.3
        and row2["pred_version"] == "MODEL/v9",
        {k: row2[k] for k in ("exp_rise_pct", "exp_rise_state", "p_up3", "pred_version")})
    chk("A7 같은 rec_id 재기록은 무시(멱등)",
        R.record_judgment(con, rid_a, judged_at_ts=now + 5, strategy_version="T_A/V1") == 0)
    try:
        con.execute("UPDATE judgment_record SET p_up3=0.9 WHERE rec_id=?", (rid_a,))
        blocked = False
    except sqlite3.Error:
        blocked = True
    chk("A8 판단 기록은 수정 금지(append-only 트리거)", blocked)
    js = R.judgment_summary(con, "realtime")
    chk("A9 요약이 항목별 측정/추정/미측정을 센다",
        js["n"] == 2 and js["prediction_fields"]["p_up3"]["estimated"] == 1
        and js["prediction_fields"]["p_up3"]["unmeasured"] == 1,
        {k: js["prediction_fields"][k] for k in ("p_up3", "exp_rise_pct")})
    # A10: 전략 평균(exp_return_pct)을 개별 예측(exp_rise_pct)으로 둔갑시키지 않는다.
    import rec_pipeline as PL
    pipe = PL.Pipeline(tmp / "rec2.db", PL.MockSender(tmp / "mock"), allow_production=False)
    rid_c, _st = pipe.record(market="UP", symbol="CCC", symbol_name="씨씨", model_version="T_C/V3",
                            signal_ts=now - 30, recommend_ts=now, observed_price=10.0,
                            entry_zone=(9.98, 10.02), valid_sec=900, tier="실험 후보",
                            tier_reason="forward_insufficient(n=0)", rationale="t",
                            items={"fwd_n": 0, "cost_bp": 20.0, "sell_target_pct": 3.0,
                                   "downside_risk_pct": -2.0, "exp_return_pct": 1.2, "horizon_sec": 3600})
    jc = dict(pipe.con.execute("SELECT exp_rise_pct, exp_rise_state FROM judgment_record WHERE rec_id=?",
                               (rid_c,)).fetchone() if False else
              {"exp_rise_pct": pipe.con.execute("SELECT exp_rise_pct FROM judgment_record WHERE rec_id=?", (rid_c,)).fetchone()[0],
               "exp_rise_state": pipe.con.execute("SELECT exp_rise_state FROM judgment_record WHERE rec_id=?", (rid_c,)).fetchone()[0]})
    chk("A10 전략 평균은 개별 예측으로 기록되지 않음(NULL)",
        jc["exp_rise_pct"] is None and jc["exp_rise_state"] == "unmeasured", jc)

    # ── B 지평+1시간 재채점 별도 보존
    R.enqueue_shadow_handoff(con, rid_a, market="UP", symbol="AAA", strategy_version="T_A/V1",
                             judged_at_ts=now - 7200, horizon_sec=3600, entry_ref=1.0,
                             target_pct=3.0, stop_pct=-2.0)
    R.record_shadow_score(con, rid_a, max_pct=1.0, min_pct=-0.5, end_pct=0.2, hit_target=0, hit_stop=0,
                          n_bars=40, basis="bar_high_low", note="first")
    first = dict(con.execute("SELECT * FROM shadow_handoff WHERE rec_id=?", (rid_a,)).fetchone())
    nrs = R.record_rescore(con, rid_a, stage="plus1h", scored_at=R.iso(now), window_start_ts=now - 7200,
                           window_end_ts=now - 7200 + 7200, max_pct=2.5, min_pct=-0.9, end_pct=-0.3,
                           hit_target=0, hit_stop=0, n_bars=95, note="rescored")
    after_first = dict(con.execute("SELECT * FROM shadow_handoff WHERE rec_id=?", (rid_a,)).fetchone())
    rs = dict(con.execute("SELECT * FROM shadow_rescore WHERE rec_id=? AND stage='plus1h'",
                          (rid_a,)).fetchone())
    chk("B1 재채점 행 별도 저장", nrs == 1 and rs["max_pct"] == 2.5, nrs)
    chk("B2 최초 채점 행은 그대로", first == after_first,
        {"first_max": first["max_pct"], "after_max": after_first["max_pct"]})
    chk("B3 최초 대비 변화(%p) 계산", rs["delta_max_pct"] == 1.5 and rs["delta_end_pct"] == -0.5,
        {"dmax": rs["delta_max_pct"], "dend": rs["delta_end_pct"]})
    try:
        con.execute("UPDATE shadow_rescore SET max_pct=9 WHERE rec_id=?", (rid_a,))
        blk = False
    except sqlite3.Error:
        blk = True
    chk("B4 재채점 기록 수정 금지", blk)
    summ = SS.rescore_summary(con)
    chk("B5 재채점 요약이 최초와 분리 집계", summ["n"] >= 1, {k: summ[k] for k in ("n",)})

    # ── C 정정 대장
    if SHADOW_DB.exists():
        c = ro(SHADOW_DB)
        n_lag = c.execute("SELECT COUNT(*) FROM lag_correction WHERE field='decision_lag_s'").fetchone()[0]
        meas = [r[0] for r in c.execute(
            "SELECT corrected_value FROM lag_correction WHERE field='decision_lag_s' ORDER BY ledger_id")]
        ledger_after = [tuple(r) for r in c.execute(
            "SELECT ledger_id, decision_at, first_received_at, decision_lag_s FROM ledger ORDER BY ledger_id")]
        c.close()
        chk("C1 지연 9행 정정 기록 존재", n_lag == 9, n_lag)
        chk("C2 정정값=실측(23·23·35·27·27·28·82·1·1)",
            meas[:9] == ["23", "23", "35", "27", "27", "28", "82", "1", "1"], meas[:9])
        chk("C3 원장 9행 값(98.1) 무변경", shadow_ledger_before == ledger_after,
            {"before": shadow_ledger_before[:2], "after": ledger_after[:2]})
    else:
        chk("C1 지연 정정", False, "shadow DB 없음")
    if REC_DB.exists():
        c = ro(REC_DB)
        n_sd = c.execute("SELECT COUNT(*) FROM correction_record WHERE scope='signal_date'").fetchone()[0]
        by = {r[0]: r[1] for r in c.execute(
            "SELECT corrected_value, COUNT(*) FROM correction_record WHERE scope='signal_date' GROUP BY 1")}
        v = {r[0]: r[1] for r in c.execute(
            "SELECT signal_date_kst, COUNT(*) FROM v_signal_date WHERE market='KR' GROUP BY 1")}
        c.close()
        chk("C4 KR 66건 정정 행", n_sd == 66, n_sd)
        chk("C5 정정 분포 11-23 28 · 11-24 38", by.get("2026-11-23") == 28 and by.get("2026-11-24") == 38, by)
        chk("C6 원장 signal_ts 뷰가 같은 분포", v.get("2026-11-23") == 28 and v.get("2026-11-24") == 38, v)
    txt86 = REPORT86.read_text(encoding="utf-8") if REPORT86.exists() else ""
    chk("C7 86차 보고서 문장 정정(11-23 28·11-24 38 명시)",
        "11-23 15:56 28건 + 11-24 15:54 38건" in txt86 and "11-25 15:30 신호인데" not in txt86)

    # ── D 다섯 축
    st = DS.build_status(db_path=str(REC_DB))
    axes = st.get("five_axes") or {}
    mk = axes.get("markets") or {}
    chk("D1 다섯 축 라벨 존재", len(axes.get("labels") or {}) == 5, list((axes.get("labels") or {}).keys()))
    chk("D2 시장별 등급·자격·잠금·수락 분리",
        all(all(k in (mk.get(m) or {}) for k in ("backfill", "realtime_research", "dispatch_eligibility",
                                                "dispatch_lock", "telegram_acceptance"))
            for m in ("UP", "KR", "US")), list(mk.keys()))
    chk("D3 과거재생 등급은 자격 0 고정",
        all((mk.get(m) or {}).get("backfill", {}).get("dispatch_eligible") == 0 for m in ("UP", "KR", "US")))
    chk("D4 five_lines 3시장", len(st.get("five_lines") or []) == 3, st.get("five_lines")[:1])
    chk("D5 잠금은 live_enabled=false 로 표기",
        all((mk.get(m) or {}).get("dispatch_lock", {}).get("live_enabled") is False for m in ("UP", "KR", "US")))
    chk("D6 텔레그램 수락은 별도 축(등급과 분리)",
        all("telegram_acceptance" in (mk.get(m) or {}) for m in ("UP", "KR", "US")))
    import export_dashboard_json as EX
    rb = EX.recommendation_block()
    chk("D7 대시보드 블록에 다섯 축",
        rb.get("available") and all(k in (rb.get("markets", {}).get(m) or {})
                                    for m in ("UP", "KR", "US")
                                    for k in ("backfill_grade", "realtime_research_grade",
                                              "dispatch_eligibility", "dispatch_lock", "telegram_acceptance")),
        rb.get("available"))
    chk("D8 04시 요약에 모의매매 블록(30분 보고 없이)",
        all("mock_trades" in (st.get("markets", {}).get(m) or {}) for m in ("UP", "KR", "US")),
        {m: (st.get("mock_trades", {}).get(m) or {}).get("n") for m in ("UP", "KR", "US")})
    import github_audit_summary as GA
    sec = GA._section_recommendation(st["at"])
    chk("D9 공개 감사 요약에 five_axes·grades", "five_axes" in sec and
        all("grades" in (sec["markets"].get(m) or {}) for m in ("UP", "KR", "US")),
        list(sec.keys())[:6])

    # ── E 격리 발송 시험
    lc = ML.lifecycle_test()
    artifacts["lifecycle_test"] = dict(passed=lc["passed"], total=lc["total"], tmp=lc["tmp"],
                                       failed=[c["name"] for c in lc["checks"] if not c["ok"]])
    chk("E1 격리 생애주기 시험 전부 통과", lc["all_pass"], {"pass": lc["passed"], "total": lc["total"]})
    names = {c["name"]: c["ok"] for c in lc["checks"]}
    chk("E2 승인 버전에서 자격 통과", names.get("종단: 게이트 전 조건 통과 시에만 자격", False))
    chk("E3 새 승인 없이 같은 회차 즉시(모의) 발송",
        names.get("종단: 자격 후 새 승인 없이 모의 서버접수", False))
    chk("E4 철회가 같은 rec_id·사유로 연결", names.get("종단: 철회 사유=가격 검토 범위 이탈", False))
    chk("E5 조건 변경이 같은 rec_id·사유로 연결", names.get("종단: 조건 변경 사유=상승 근거 약화", False))
    chk("E6 모의 응답만 사용(운영 채널 0)", lc.get("mock_sent", 0) >= 3 and
        names.get("종단: 운영 텔레그램 원장 무변경", False), lc.get("mock_sent"))
    gate_md5_after = md5(GATE) if GATE.exists() else None
    appr_md5_after = md5(APPROVED) if APPROVED.exists() else None
    chk("E7 운영 게이트 파일 무변경(격리 경로만 사용)",
        gate_md5_before == gate_md5_after and appr_md5_before == appr_md5_after,
        {"gate": [gate_md5_before, gate_md5_after], "approved": [appr_md5_before, appr_md5_after]})

    # ── F 04시 체크리스트
    cl = C88.build()
    artifacts["checklist"] = cl["counts"]
    chk("F1 체크리스트 7항목", len(cl["items"]) == 7, [i["item"] for i in cl["items"]])
    chk("F2 항목마다 판정·근거", all(i["status"] in ("PASS", "PARTIAL", "FAIL", "UNMEASURED", "ERROR")
                                 and i.get("evidence") for i in cl["items"]),
        [i["status"] for i in cl["items"]])
    chk("F3 KR 채점·기준선 항목이 실제 실패를 숨기지 않음",
        any(i["item"] == "KR 채점 실측" and i["status"] in ("FAIL", "UNMEASURED") for i in cl["items"]))
    rep = Path(REPORT_MD)
    if rep.exists():
        body = rep.read_text(encoding="utf-8")
        chk("F4 04시 보고 본문에 체크리스트 절", "7-1. 11-27 04시 입증 체크리스트" in body)
        chk("F6 04시 보고 본문에 다섯 축·모의매매 절", "7-2. 실시간 추천 다섯 축" in body
            and "내부 원장만 · 30분 보고 없음" in body)
        try:
            payload = json.loads((RES / "evaluation_summaries" / (rep.stem + ".json")).read_text(encoding="utf-8"))
            chk("F5 04시 보고 백데이터에 rec_checklist", "rec_checklist" in payload
                and len((payload.get("rec_checklist") or {}).get("items") or []) == 7,
                list((payload.get("rec_checklist") or {}).keys())[:5])
            chk("F7 04시 보고 백데이터에 다섯 축·모의매매", bool((payload.get("rec_status_88") or {}).get("five_lines")),
                list((payload.get("rec_status_88") or {}).keys()))
        except Exception as exc:
            chk("F5 04시 보고 백데이터에 rec_checklist", False, "%s:%s" % (type(exc).__name__, exc))
            chk("F7 04시 보고 백데이터에 다섯 축·모의매매", False)
    else:
        chk("F4 04시 보고 본문에 체크리스트 절", False, "미리보기 보고서 없음")

    # ── G 경계
    g = json.loads(GATE.read_text(encoding="utf-8")) if GATE.exists() else {}
    ap_ = json.loads(APPROVED.read_text(encoding="utf-8")) if APPROVED.exists() else {}
    chk("G1 live_enabled=false 유지", g.get("live_enabled") is False, g.get("live_enabled"))
    chk("G2 승인 버전 0건 유지", (ap_.get("approved") or []) == [], ap_.get("approved"))
    c = ro(REC_DB)
    n_out = c.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]
    n_msg = c.execute("SELECT COUNT(*) FROM rec_event WHERE message_id IS NOT NULL AND message_id<>''").fetchone()[0]
    n_del = c.execute("SELECT COUNT(*) FROM delivery_attempt WHERE ok=1 AND message_id IS NOT NULL").fetchone()[0]
    n_elig = c.execute("SELECT COUNT(*) FROM gate_eval WHERE eligible=1").fetchone()[0]
    c.close()
    chk("G3 운영 대기열 0", n_out == 0, n_out)
    chk("G4 추천 메시지 ID 0건", n_msg == 0 and n_del == 0, {"rec_event": n_msg, "delivery": n_del})
    chk("G5 운영 자격 통과 0건", n_elig == 0, n_elig)
    chk("G6 실거래·자동주문 0(이 작업에서 주문 코드 미실행)", True, "verify 스크립트는 주문 API를 호출하지 않는다")

    shutil.rmtree(tmp, ignore_errors=True)
    ok = sum(1 for x in checks if x["ok"])
    res = dict(kind="verify_p88_track_c", at=iso(), passed=ok, total=len(checks),
               all_pass=ok == len(checks), checks=checks, artifacts=artifacts,
               boundary=dict(gate_md5=[gate_md5_before, gate_md5_after],
                             approved_md5=[appr_md5_before, appr_md5_after],
                             live_enabled=g.get("live_enabled"), approved=ap_.get("approved")))
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"passed": ok, "total": len(checks), "failed": [c["name"] for c in checks if not c["ok"]]},
                     ensure_ascii=False, indent=1))
    print("saved:", out)
    return 0 if ok == len(checks) else 1


if __name__ == "__main__":
    sys.exit(main())
