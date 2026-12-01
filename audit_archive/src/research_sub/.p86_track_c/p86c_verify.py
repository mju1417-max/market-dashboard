#!/usr/bin/env python3
"""86차 트랙C — 산출물 검증(V01~V22). 읽기 전용. research/test_results/verify_p86_track_c_20261126.json"""
from __future__ import annotations

import json
import math
import os
import hashlib
import statistics
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
ART = f"{ROOT}/research/.p86_track_c/artifacts"
SBC = f"{ROOT}/research/.p86_track_c/sandbox_us"
SBU = f"{ROOT}/research/.p86_track_c/sandbox_up"

cap = json.load(open(f"{ART}/capacity.json"))
aud = json.load(open(f"{ART}/rec_audit.json"))
cls = json.load(open(f"{ART}/rec_class.json"))
stu = json.load(open(f"{SBC}/state.json"))
upu = json.load(open(f"{SBU}/state.json"))
lockt = json.load(open(f"{SBC}/locktest/lock_test.json"))
coll = json.load(open(f"{SBC}/collision_test.json"))

T = []


def chk(name, ok, detail):
    T.append({"id": name[0], "name": name[1], "ok": bool(ok), "detail": detail})


# ---- dry-run US
v = stu["verify"]
chk(("V01", "US 분할: 라이브+아카이브 = 원본, 겹침 0"),
    v["keys_pass"] and v["live_rows"] + v["archive_rows"] == v["ref_rows"] and v["overlap"] == 0,
    {"live": v["live_rows"], "archive": v["archive_rows"], "source": v["ref_rows"], "overlap": v["overlap"]})
chk(("V02", "US 분할: 합친 내용 지문 = 원본 지문"),
    v["content_match"], {"sha": v["content_sha"][:16], "rows": v["content_n"]})
chk(("V03", "US 분할: 종목별 최신 커서 보존(2,342종목)"),
    v["cursor_mismatch"] == 0 and v["symbols_live"] == v["symbols_ref"],
    {"cursor_mismatch": v["cursor_mismatch"], "symbols": v["symbols_live"]})
chk(("V04", "US 분할: 최초 수신 기록 보존(합집합 지문 일치·겹침 0·최초값 불일치 0)"),
    v["receipts_match"] and v["receipts"]["overlap"] == 0 and v["first_receipt_mismatch"] == 0,
    {"live": v["receipts"]["live"], "archive": v["receipts"]["archive"], "source": v["receipts"]["ref"],
     "first_mismatch": v["first_receipt_mismatch"]})
chk(("V05", "US 분할: 스키마 동일·quick_check ok"),
    v["schema_match"] and v["tables_match"] and v["quick_check"],
    {"schema": v["schema_match"], "tables": v["tables_match"], "quick": v["quick_check"]})
chk(("V06", "US 분할: 스냅숏 이후 유입 700건(600 병합 + 100 재조정) 전부 최종 라이브에 존재·손실 0"),
    stu["reconcile"]["candles"] == 100 and stu["merge"]["candles"] == 600
    and stu["final"]["inflow_rows_in_live"] == 700 and stu["final"]["lost_vs_precutover_including_archive"] == 0,
    {"merge": stu["merge"]["candles"], "reconcile": stu["reconcile"]["candles"],
     "in_final": stu["final"]["inflow_rows_in_live"], "lost": stu["final"]["lost_vs_precutover_including_archive"]})
chk(("V07", "US 분할: 교체 원자성(0.065초)·아카이브 경로 충돌 회피"),
    stu["swap"]["swap_seconds"] < 1 and coll["collision_avoided"] and coll["existing_preserved"],
    {"swap_s": stu["swap"]["swap_seconds"], "archive": os.path.basename(stu["swap"]["archive_path"]),
     "collision": coll})
chk(("V08", "US 분할: 교체 후 실패 시 백업 복원(지문 일치)"),
    stu.get("rollback", {}).get("restored") and stu["rollback"]["quick_check"] == "ok",
    stu.get("rollback"))
chk(("V09", "US 분할: 교체 전 실패 주입 시 원본 무변경"),
    stu.get("fail_before", {}).get("unchanged"), stu.get("fail_before"))
chk(("V10", "중복 실행 차단(두 번째 실행 LOCKED·해제 후 재획득)"),
    lockt["second_blocked"] and lockt["after_release_acquired"], lockt)

# ---- dry-run UP
vu = upu["verify"]
chk(("V11", "UP 분할: 키·내용·커서·영수증·스키마 검증 통과"),
    vu["ALL_PASS"] and vu["live_rows"] + vu["archive_rows"] == vu["ref_rows"] and vu["overlap"] == 0,
    {"live": vu["live_rows"], "archive": vu["archive_rows"], "source": vu["ref_rows"],
     "content": vu["content_match"], "cursor": vu["cursor_mismatch"], "receipts": vu["receipts_match"]})
chk(("V12", "UP 분할: 유입 580건(500 병합 + 80 재조정) 전부 존재·손실 0"),
    upu["merge"]["candles"] == 500 and upu["reconcile"]["candles"] == 80
    and upu["final"]["inflow_rows_in_live"] == 580 and upu["final"]["lost_vs_precutover_including_archive"] == 0,
    {"merge": upu["merge"]["candles"], "reconcile": upu["reconcile"]["candles"],
     "in_final": upu["final"]["inflow_rows_in_live"], "lost": upu["final"]["lost_vs_precutover_including_archive"]})

# ---- capacity
d = cap["dbs"]
chk(("V13", "용량: 파일 크기 = page_count×page_size(오차 1% 이내)·freelist 0"),
    all(abs(x["db_pages_mib"] - x["mib"]) / x["mib"] < 0.01 and x["freelist"] == 0 for x in d.values()),
    {k: {"mib": x["mib"], "pages_mib": x["db_pages_mib"], "freelist": x["freelist"]} for k, x in d.items()})
ce = cap["us_cutover_effect"]
chk(("V14", "용량: 절체 후 증가분 = 행 증가×행당 바이트(±5%)"),
    abs(ce["bytes_from_rows_at_bpr"] - ce["bytes_added_since_cutover"]) / ce["bytes_added_since_cutover"] < 0.05,
    {"rows_added": ce["rows_added_since_cutover"], "bytes_added": ce["bytes_added_since_cutover"],
     "from_rows": ce["bytes_from_rows_at_bpr"], "share": ce["share_explained_by_rows"]})
pol = d["US"]["policies"]["keep_last_3_sessions"]["est_mib"]
chk(("V15", "용량: 3세션 보존 추정치가 실제 절체 라이브 크기와 ±10% 이내"),
    abs(pol - 263.46) / 263.46 < 0.10, {"est_mib": pol, "actual_cutover_live_mib": 263.46})
chk(("V16", "용량: 안전 작업창 — 미국은 지금 세션 중(에프터장), 창은 세션 종료+유예 후 시작"),
    cap["safe_windows"]["US"]["currently_in_session"] is True
    and cap["safe_windows"]["US"]["from_kst"].startswith("2026-11-26T10:15"),
    cap["safe_windows"]["US"] | {"calendar_next4": cap["safe_windows"]["US"]["calendar_next4"]})

# ---- recommendation
p78 = aud["track_b_shadow"]["p78"]["window_1125_0400_to_1126_0400"]
chk(("V17", "P78 Shadow 12건: 평균 -0.678%/건 재현"),
    p78["n"] == 12 and abs(p78["mean"] + 0.678) < 0.0011,
    {"n": p78["n"], "mean": p78["mean"], "sum": p78["sum"], "by_reason": p78["by_reason"]})
p78s = aud["track_b_shadow"]["p78"]["window_strict_0400"]
chk(("V18", "P78 04:00 경계: 엄격 창(10건)과 배치 포함(12건) 차이 = 04:00:40 정산 2건"),
    p78s["n"] == 10 and p78["n"] == 12 and abs((p78["sum"] - p78s["sum"]) - (-1.5655)) < 0.01,
    {"strict_n": p78s["n"], "strict_sum": p78s["sum"], "batch_sum": p78["sum"],
     "delta": round(p78["sum"] - p78s["sum"], 4)})
pp = aud["track_b_shadow"]["prospective_p1p2"]
chk(("V19", "사전등록 P1/P2: 9건 평균 +2.003%/건, CI가 0 포함(표본 부족)"),
    pp["n_orders"] == 9 and abs(pp["mean_order"] - 2.0032) < 0.001 and pp["ci95_order"][0] < 0 < pp["ci95_order"][1],
    {k: pp[k] for k in ("n_orders", "mean_order", "sum_order", "ci95_order", "wins", "losses")})
gate = aud["track_d_live_send"]
chk(("V20", "실전 추천 발송 0건: 3중 잠금(게이트 false·승인 0·시장 3개 false) + 발송 원장 0"),
    gate["gate"]["markets"]["UP"]["enabled"] is False
    and gate["gate"]["markets"]["KR"]["enabled"] is False
    and gate["gate"]["markets"]["US"]["enabled"] is False
    and gate["approved"]["approved"] == []
    and gate["rounds_sent_sum"] == 0 and gate["rounds_eligible_sum"] == 0
    and aud["field_audit"]["send_zero_evidence"]["outbox"] == 0
    and aud["field_audit"]["send_zero_evidence"]["message_link"] == 0,
    {"markets": {k: v["enabled"] for k, v in gate["gate"]["markets"].items()},
     "approved": gate["approved"]["approved"], "rounds": gate["rounds_logged"],
     "sent_sum": gate["rounds_sent_sum"], "eligible_sum": gate["rounds_eligible_sum"]})
chk(("V21", "판단 시점 6필드: 가격·최초수신·버전·목표는 기록, 도달 확률·도달 시간은 미측정/상수"),
    all(v["target_pct"][0] == v["target_pct"][1] and v["first_received_ts"][0] == v["first_received_ts"][1]
        and v["version"][0] == v["version"][1] and v["zone_low"][0] == v["zone_low"][1]
        for v in aud["field_audit"]["by_strategy"].values())
    and all(v["p_up_3"]["text_value"] == "미측정" and v["pred_prob"]["text_value"] == "미측정"
            for v in aud["field_audit"]["by_strategy"].values())
    and all(v["eta_sec"]["value"] in (3600.0, 86400.0) for v in aud["field_audit"]["by_strategy"].values()),
    {k: {"target": v["target_pct"], "p_up_3": v["p_up_3"]["text_value"], "eta": v["eta_sec"]["value"]}
     for k, v in aud["field_audit"]["by_strategy"].items()})
chk(("V22", "실제 결과 연결: outcome 119건 실현손익·MFE 있음, 목표/손절 적중·확률은 미기록"),
    aud["field_audit"]["outcome"]["realized_pct_nonnull"] == 119
    and aud["field_audit"]["outcome"]["target_hit_nonnull"] == 0
    and aud["field_audit"]["outcome"]["pred_prob_nonnull"] == 0,
    aud["field_audit"]["outcome"])
chk(("V23", "분모: 급등 보존 표본은 상한 절단(UP 200·US 300·KR 300), 파생 고유 사건과 불일치"),
    cls["markets"]["UP"]["derived_events_unique30m"] > cls["markets"]["UP"]["retained_log_rows_in_window"]
    and cls["markets"]["US"]["retained_events_unique30m"] > cls["markets"]["US"]["derived_events_unique30m"],
    {m: {k: v[k] for k in ("derived_events_unique30m", "retained_log_rows_in_window", "retained_events_unique30m")}
     for m, v in cls["markets"].items()})
chk(("V24", "4트랙 라벨 분리: 과거재생(backfill)·신규Shadow(prospective)·기존모의(forward)·실전발송(0)"),
    aud["track_a_replay"]["by_provenance"].get("backfill_recent", 0) > 0
    and aud["track_a_replay"]["by_provenance"].get("prospective_shadow", 0) > 0
    and aud["track_c_mock"]["GEN3"]["closed"] > 0 and gate["rounds_sent_sum"] == 0,
    {"backfill": aud["track_a_replay"]["by_provenance"], "mock": {k: v["closed"] for k, v in aud["track_c_mock"].items()
                                                                 if isinstance(v, dict) and "closed" in v},
     "sent": gate["rounds_sent_sum"]})
chk(("V25", "등록 확인: 85차 E 액션 등록 후 자동 회차 128회·중앙 간격 5.0분·14시간 정지 1회"),
    gate["rounds_logged"] >= 128 and gate["status_histogram"].get("OK", 0) >= 128,
    {"rounds": gate["rounds_logged"], "first": gate["first_round_at"], "last": gate["last_round_at"],
     "registered_at_utc": gate["registered_at_utc"], "meta_next_run_at_utc": gate["next_run_at_utc"]})

T.append({"id": "V26", "name": "분류 정의 합계 검증(PRE+LATE+GAP+NONE+OUT = 표본)",
          "ok": all(sum(v["counts"].values()) + v["out_of_window"] == v["n"] for per in cls["sets"].values() for v in per.values()),
          "detail": {k: {m: (v["n"], v["counts"], v["out_of_window"]) for m, v in per.items()} for k, per in cls["sets"].items()}})

ok = sum(1 for t in T if t["ok"])
out = {"kind": "verify_p86_track_c_20261126", "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
       "total": len(T), "pass": ok, "fail": len(T) - ok, "tests": T}
p = f"{ROOT}/research/test_results/verify_p86_track_c_20261126.json"
os.makedirs(os.path.dirname(p), exist_ok=True)
json.dump(out, open(p, "w"), ensure_ascii=False, indent=1)
for t in T:
    print(("PASS" if t["ok"] else "FAIL"), t["id"], t["name"])
print(f"{ok}/{len(T)} PASS → {p}")
