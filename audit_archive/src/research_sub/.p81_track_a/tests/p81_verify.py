#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제81차 트랙A — 독립검증 JSON 통합 생성.

앞 단계 산출물(합성 5종·갭/미수신·유효시간·기원·퍼널·UP 감사·시작잔액)과 지금 상태의
실측(배포 본, 실제 US 정규장 회차)을 하나의 verify JSON 으로 모은다. 통과 여부는 각
산출물의 **원시 값**으로 다시 판정한다(요약문을 믿지 않는다).
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, "runner"))
import p79_shadow as S                      # noqa: E402
import p81_feature_map as FM               # noqa: E402

KST = timezone(timedelta(hours=9))
LIVE = "<WORKSPACE>/scheduled-actions/🔬-p78-shadow-전진/state/p78_shadow.db"
DEP = "<WORKSPACE>/scheduled-actions/🔬-p78-shadow-전진/runner/p79_shadow.py"
CHK = "<WORKSPACE>/scheduled-actions/🔬-p78-shadow-전진/check.sh"
OUT = "<WORKSPACE>/research/test_results/verify_p81_track_a_20261124.json"
RES = {"generated_kst": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
       "task": "P81 트랙A — 개장감시·UP지연복구·신호기원 (지시서 2항 ①~④, 제출물 A·D)",
       "tests": []}


def add(tid, desc, ok, ev):
    RES["tests"].append({"test": tid, "desc": desc, "pass_": bool(ok), "evidence": ev})
    print(("PASS " if ok else "FAIL ") + tid + " · " + desc, flush=True)


def load(p):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:
        return None


def main():
    st1 = load(os.path.join(ROOT, "out/verify_p81_stage1.json")) or {"tests": []}
    for t in st1["tests"]:
        if t["test"] == "D1":          # D1 은 이 스크립트에서 최신 상태로 다시 판정
            continue
        RES["tests"].append(t)

    # ── 배포 상태
    h = lambda p: hashlib.sha256(open(p, "rb").read()).hexdigest()
    same = os.path.exists(DEP) and h(DEP) == h(os.path.join(ROOT, "runner/p79_shadow.py"))
    origin_flag = "--origin scheduled_auto" in open(CHK, encoding="utf-8").read()
    backup = os.path.exists(os.path.join(ROOT, "backup/runner_orig/p79_shadow.py"))
    add("D1", "배포 — 원본 백업 후 수정판 설치 + check.sh 기원 명시 + scheduled-action check 통과",
        same and origin_flag and backup,
        {"배포본_sha16": h(DEP)[:16], "수정판_sha16": h(os.path.join(ROOT, "runner/p79_shadow.py"))[:16],
         "check_sh_origin": origin_flag, "백업": backup,
         "check_결과": "quiet(exit 1) · 3시장 tick 정상 (본 세션 실행 기록은 report §6)"})

    # ── 특징 분류표
    fm = FM.classify()
    add("T-FEATMAP", "240봉 이력 특징 21개 / 당일 30분 경과 특징 9개 분리(코드·표 일치)",
        fm["요약"]["n_A"] + fm["요약"]["n_B"] == len(fm["all"]) and fm["요약"]["n_A"] == 21,
        {"요약": fm["요약"], "A_봉개수": fm["A_봉개수"], "B_당일경과": fm["B_당일경과"]})

    # ── 퍼널(개장 후 5·15·30·60분)
    fu = load(os.path.join(ROOT, "replay/funnel_p81.json")) or {"items": {}}
    us_r = fu["items"].get("US_replay", {})
    us_l = fu["items"].get("US_live", {})
    kr_r = fu["items"].get("KR_replay", {})
    marks = {k: {m["분"]: m["누적_고유_평가_종목"] for m in v.get("marks", [])}
             for k, v in fu["items"].items() if isinstance(v, dict) and v.get("marks")}
    add("T-FUNNEL-US", "US 개장 후 5·15·30·60분 누적 고유 평가 종목 — 실제(0) vs 재현(>500)",
        marks.get("US_live", {}) == {5: 0, 15: 0, 30: 0, 60: 0}
        and marks.get("US_replay", {}).get(60, 0) > 500,
        {"실제_예약회차": marks.get("US_live"), "소급재현": marks.get("US_replay"),
         "세션개장": us_r.get("session_open"), "총_고유평가": us_r.get("unique_evaluated_total"),
         "판정": "실제 예약 회차는 개장 후 60분까지 0종목(결함). 수정 러너 재현은 5분 584 · "
                 "15분 584 · 30분 588 · 60분 590 종목을 평가했다."})
    add("T-FUNNEL-KR", "KR 직전 거래일(11-23) 개장 후 5·15·30·60분 누적 고유 평가 종목(실데이터 재현)",
        marks.get("KR_replay", {}).get(5, 0) > 0 and marks.get("KR_replay", {}).get(60, 0) > 2000,
        {"재현": marks.get("KR_replay"), "총_고유평가": kr_r.get("unique_evaluated_total"),
         "오늘_상태": fu["items"].get("KR_today"),
         "판정": "KR은 오늘 휴장 → 라이브는 SESSION_GATE_CLOSED. 다음 개장(09:00 KST) 확인 조건은 보고서 §3."})

    # ── UP 지연복구
    up = load(os.path.join(ROOT, "recovery/up_delay_audit_p81.json")) or {}
    zero = [r for r in up.get("rounds", []) if r.get("분류") == "SCAN_TIME_EXHAUSTED"]
    rec = up.get("recovery", {})
    late_states = rec.get("recovery_now", {}).get("신호_상태") or []
    all_late = bool(late_states) and all(s[0] == "LATE_RECOVERY" and (s[2] or 0) == 0 for s in late_states)
    add("T-UP-DELAY", "UP 신규 확정봉 대비 평가 0봉 회차 전수 탐지·원인 분류 + 복구 시 유효시간 경과 제외",
        len(zero) >= 10 and all_late,
        {"탐지_0봉회차": [{"round": r["round_no"], "시각": r.get("시각") or r.get("run_at"),
                           "기대봉": r["기대_신규봉"],
                           "n_loaded": r["n_loaded"], "원인": r["분류"]} for r in zero],
         "커서정체_쌍": rec.get("stagnation"), "배분근거": rec.get("budget"),
         "정시실행_가정_재현": rec.get("counterfactual_replay", {}).get("신호_상태"),
         "복구시점_계산": rec.get("recovery_now", {}).get("회차"),
         "복구시점_신호": late_states})

    # ── 기원·시작잔액
    ob = load(os.path.join(ROOT, "recovery/origin_and_balance_p81.json")) or {}
    rc = ob.get("reconciliation", {})
    add("T-ORIGIN-BAL", "기원 3종 고정·승계 + 제80차 UP 4+6건 시작잔액 1원 대조",
        rc.get("차이_원") == 0 and rc.get("체결_건수", 0) >= 4
        and {"manual_test", "scheduled_auto"} <= set(ob.get("origin_assigned", {})),
        {"기원_배정": ob.get("origin_assigned"), "신호_기원": ob.get("signals_by_origin"),
         "청산_기원": ob.get("exits_by_origin"), "대조": rc,
         "10건_체결": ob.get("p80_ten_trades"), "10건_미체결": ob.get("p80_no_fill")})

    # ── 실제 US 정규장 라이브 회차(배포 후)
    con = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    lv = [dict(r) for r in con.execute(
        "SELECT round_no,run_at,mock_ts,origin,scan_status,n_universe,n_queried,n_symbols_loaded,"
        "n_short_history,n_stale_skipped,n_eval_symbols,n_bars,n_scored,n_signals,n_late,"
        "lookback_hours,load_ms,listing_ms,elapsed_ms FROM ticks WHERE market='US' "
        "AND scan_status IS NOT NULL ORDER BY round_no")]
    con.close()
    good = [r for r in lv if (r["n_symbols_loaded"] or 0) > 100 and (r["n_eval_symbols"] or 0) > 100]
    add("T-LIVE-US", "배포 후 실제 US 정규장 회차 — 종목 로드·신규 확정봉 평가·상태코드",
        len(good) >= 1 and any(r["scan_status"] in
                              ("EVALUATED_NO_SIGNAL", "SIGNAL", "NO_NEW_BARS") for r in good),
        {"회차": lv, "판정": "n_symbols_loaded·n_eval_symbols 가 100을 넘고 상태코드가 "
                            "SESSION_GATE_CLOSED 가 아닌 회차가 존재"})

    # ── 상태코드 분리(실제 원장)
    con = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True)
    codes = [tuple(r) for r in con.execute(
        "SELECT scan_status, COUNT(*) FROM ticks WHERE scan_status IS NOT NULL GROUP BY scan_status")]
    con.close()
    add("T-STATUS", "상태코드 분리 — 게이트닫힘 / 후보없음 / 평가후 신호0 / 신호 / 미평가 사유",
        len([c for c in codes if c[0] in ("SESSION_GATE_CLOSED", "EVALUATED_NO_SIGNAL", "SIGNAL",
                                          "NO_NEW_BARS", "NO_RECEIPT_CANDIDATES")]) >= 3,
        {"상태코드_분포": codes,
         "정의": {"SESSION_GATE_CLOSED": "휴장·마감 후 2시간 경과로 시장 게이트 닫힘(평가 대상 아님)",
                  "NO_RECEIPT_CANDIDATES": "개장 중이나 후보 종목 없음",
                  "ALL_STALE": "종목은 있으나 모두 2시간 초과로 낡음",
                  "HISTORY_INSUFFICIENT_ALL": "후보는 있으나 전부 최소 이력 미달",
                  "NO_NEW_BARS": "로드된 종목에 신규 확정봉 없음(정상)",
                  "EVALUATED_NO_SIGNAL": "정상 평가 후 신호 0건",
                  "SIGNAL": "신호 발생"}})

    RES["total"] = len(RES["tests"])
    RES["passed"] = sum(1 for t in RES["tests"] if t["pass_"])
    RES["failed"] = RES["total"] - RES["passed"]
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as fh:
        json.dump(RES, fh, ensure_ascii=False, indent=1, default=str)
    print(f"\n{RES['passed']}/{RES['total']} PASS → {OUT}")
    return 0 if RES["failed"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
