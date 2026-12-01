#!/usr/bin/env python3
"""제85차 GitHub 자동감사 2단계 — 시나리오 회귀시험(PASS/FAIL).

검증 대상
  · `research/github_audit_summary.py` (audit 블록 생성)
  · `research/collab_ledger.build_latest` 에의 결선(기존 최상위 필드 보존·실패 격리)
  · 공개 적합성(종목명·가격·토큰·전략 임계값·절대경로 없음)

시나리오: 정상 / 데이터 공백(요약 누락·파싱 오류) / 후보 0건 / 발송 잠금 /
          요약 파일 누락에서도 기존 게시 유지 / 절 예외 / 시간 예산 / DB 잠금.
"""
from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

WS = Path(__file__).resolve().parent.parent
R = WS / "research"
sys.path.insert(0, str(R))
os.environ.setdefault("DASH_STATE_DIR",
                      str(WS / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state"))

import github_audit_summary as A   # noqa: E402
import collab_ledger as C          # noqa: E402

OUT = R / "test_results" / "verify_p85_audit_p2_20261125.json"
RESULTS = []

FAKE_STATUS = {
    "generated_at": "2026-11-25T08:35:00+09:00",
    "markets": {
        "upbit": {"collector_last_run_at": "2026-11-25T08:34:00", "candle_to": "2026-11-25T08:33:00",
                  "candles_1m": 100, "db_ok": True},
        "kr": {"collector_last_run_at": "2026-11-24T15:43:37", "candle_to": "2026-11-24T15:42:00",
               "candles_1m": 200, "db_ok": True},
        "us": {"collector_last_run_at": "2026-11-25T08:34:10", "candle_to": "2026-11-25T08:33:00",
               "candles_1m": 300, "db_ok": True},
    },
}
FAKE_RESEARCH = {"generated_at": "2026-11-25T08:30:00+09:00",
                 "markets": {"UP": {"connection": {"state": "ok"}}, "KR": {}, "US": {}},
                 "consistency": {}}


def check(name: str, cond: bool, detail=""):
    RESULTS.append({"test": name, "pass": bool(cond), "detail": detail})
    return bool(cond)


class Sandbox:
    """모듈 경로를 임시 폴더로 갈아끼우는 헬퍼(운영 파일 무접촉)."""

    def __init__(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="p85audit_"))
        self.saved = {}

    def redirect(self, **paths):
        for attr, val in paths.items():
            self.saved[attr] = getattr(A, attr)
            setattr(A, attr, val)

    def restore(self):
        for attr, val in self.saved.items():
            setattr(A, attr, val)
        self.saved = {}

    def close(self):
        self.restore()
        shutil.rmtree(self.tmp, ignore_errors=True)


def write(path: Path, obj, raw=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    if raw is not None:
        path.write_text(raw, encoding="utf-8")
    else:
        path.write_text(json.dumps(obj, ensure_ascii=False), encoding="utf-8")


def rec_summary(category: str, cands: int, ready: int, elig: int, sent: int, n_source: int):
    return {"at": "2026-11-25T08:35:01", "live_enabled": False, "approved_n": 0,
            "markets": {mk: {"label": mk, "category": category,
                             "reason": "시험용 사유", "n_candidates": cands, "n_ready": ready,
                             "n_eligible": elig, "n_sent": sent,
                             "strategies": [{"strategy": "S", "n_source": n_source,
                                             "detail": "원장 신선(60s)·신규 신호 0"}],
                             "blocked": {"version_approved": cands} if cands else {}}
                        for mk in ("UP", "KR", "US")}}


def main() -> int:
    base = A.build(FAKE_STATUS)

    # ── T01 정상
    secs = (base.get("build") or {}).get("sections") or {}
    ok_all = all(secs.get(k, {}).get("status") == "ok" for k in
                 ("usage_accounting", "recommendation_judgement", "collection",
                  "performance_0400", "precomputed"))
    check("T01 정상 — 5개 절 모두 생성", ok_all, json.dumps(secs, ensure_ascii=False))
    check("T01b 필수 키 존재",
          all(k in base for k in ("schema_version", "published_at", "usage_accounting",
                                  "recommendation_judgement", "collection", "performance_0400",
                                  "precomputed", "pending_followup", "build")),
          str(sorted(base)))
    ua = base["usage_accounting"]
    check("T01c 사용량 회계 — AI 0·핸드오프 0·크레딧 미확인",
          ua.get("ai_calls_per_normal_run") == 0 and ua.get("handoffs_per_normal_run") == 0
          and str(ua.get("account_credit_deduction")).startswith("미확인"), json.dumps(ua, ensure_ascii=False))
    valid = set(base["recommendation_judgement"]["status_codes"])
    states = {mk: m["state"] for mk, m in base["recommendation_judgement"]["markets"].items()}
    check("T01d 상태 코드가 정해진 6개 안에 있음", all(s in valid for s in states.values()), str(states))
    check("T01e 항목마다 원본 기준시각·게시 시각", all(
        ("source_ts" in base[k] and "published_at" in base[k])
        for k in ("usage_accounting", "recommendation_judgement", "collection",
                  "performance_0400", "precomputed")), "")
    check("T01f 04시 성과 — 확정/이벤트 기준 분리",
          "confirmed_metrics" in base["performance_0400"] and "event_basis" in base["performance_0400"]
          and "확정 지표가 아니다" in str(base["performance_0400"]["event_basis"].get("label")), "")
    check("T01g 04시 성과 — message_id 825 연결",
          str(base["performance_0400"].get("telegram", {}).get("message_id")) == "825", "")

    # ── T02 요약 파일 누락
    sb = Sandbox()
    empty = sb.tmp / "empty"
    empty.mkdir()
    sb.redirect(REC_STATE=empty, EVAL_DIR=empty)
    try:
        b2 = A.build(FAKE_STATUS)
    finally:
        sb.close()
    m2 = b2["recommendation_judgement"]["markets"]
    check("T02 요약 파일 누락 — 상태 data_shortage_or_delay",
          all(m["state"] == "data_shortage_or_delay" for m in m2.values()),
          str({k: v["state"] for k, v in m2.items()}))
    check("T02b 누락 시 0 이 아니라 미확인",
          all(m["candidates"] == A.UNKNOWN and m["qualified"] == A.UNKNOWN for m in m2.values()),
          str({k: (v["candidates"], v["qualified"]) for k, v in m2.items()}))
    check("T02c 04시 리뷰 누락 — 사유 있음",
          b2["performance_0400"].get("reason") not in (None, "")
          and "mean_pnl_pct" not in b2["performance_0400"], "")
    check("T02d 공백 근거 누락 — 사유 있음",
          "reason" in b2["collection"]["markets"]["UP"]["gap_evidence"], "")

    # ── T03 파싱 오류
    sb = Sandbox()
    broken = sb.tmp / "broken"
    write(broken / "rec_daily_status.json", None, raw="{not json")
    sb.redirect(REC_STATE=broken)
    try:
        b3 = A.build(FAKE_STATUS)
    finally:
        sb.close()
    m3 = b3["recommendation_judgement"]["markets"]["UP"]
    check("T03 파싱 오류 — data_shortage_or_delay + 파싱 오류 사유",
          m3["state"] == "data_shortage_or_delay" and "파싱" in str(m3["state_reason"]),
          json.dumps(m3, ensure_ascii=False)[:300])

    # ── T04 후보 0건
    sb = Sandbox()
    d4 = sb.tmp / "t04"
    write(d4 / "rec_daily_status.json", rec_summary("보낼 종목 없음", 0, 0, 0, 0, 42))
    sb.redirect(REC_STATE=d4)
    try:
        b4 = A.build(FAKE_STATUS)
    finally:
        sb.close()
    check("T04 후보 0건 — no_candidates",
          all(m["state"] == "no_candidates" for m in b4["recommendation_judgement"]["markets"].values()),
          str({k: v["state"] for k, v in b4["recommendation_judgement"]["markets"].items()}))

    # ── T05 발송 잠금
    sb = Sandbox()
    d5 = sb.tmp / "t05"
    write(d5 / "rec_daily_status.json", rec_summary("발송 비활성·실패", 3, 1, 0, 0, 42))
    sb.redirect(REC_STATE=d5)
    try:
        b5 = A.build(FAKE_STATUS)
    finally:
        sb.close()
    m5 = b5["recommendation_judgement"]
    # 85차 정정(#17243 2항): 후보 3·준비 1·자격 0 은 이제 'qualified_zero' 로 게시하고
    #   발송 잠금은 **별도 불리언**으로 남긴다(상태 코드에 섞지 않는다).
    check("T05 발송 잠금 — send_locked 별도 표기 + 자격 0 구분",
          all(m["state"] == "qualified_zero" for m in m5["markets"].values())
          and all(m["send_locked"] for m in m5["markets"].values())
          and all("send_locked_reason" in m for m in m5["markets"].values()),
          str({k: v["state"] for k, v in m5["markets"].items()}))

    # ── T06 요약 누락에서도 기존 게시 유지(build_latest)
    sb = Sandbox()
    d6 = sb.tmp / "t06"
    d6.mkdir()
    sb.redirect(REC_STATE=d6, EVAL_DIR=d6)
    try:
        doc6 = C.build_latest(FAKE_STATUS, FAKE_RESEARCH)
    finally:
        sb.close()
    keep = ("schema", "generated_at", "note", "totals", "markets", "forward_tracks",
            "candle_count_audit", "research", "research_consistency", "stale_gate")
    check("T06 요약 누락 — 기존 최상위 필드 전부 유지",
          all(k in doc6 for k in keep) and isinstance(doc6.get("audit"), dict),
          str([k for k in keep if k not in doc6]))
    check("T06b 요약 누락 — audit 이 미확인으로 남고 게시 중단 없음",
          doc6["audit"]["recommendation_judgement"]["markets"]["UP"]["state"] == "data_shortage_or_delay",
          "")

    # ── T07 절 예외 격리
    orig = A._section_collection
    A._section_collection = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom"))
    try:
        b7 = A.build(FAKE_STATUS)
    finally:
        A._section_collection = orig
    s7 = b7["build"]["sections"]
    check("T07 절 예외 — 해당 절만 미확인, 나머지 정상",
          s7["collection"]["status"] == "unconfirmed" and "boom" not in str(s7)
          and all(s7[k]["status"] == "ok" for k in s7 if k != "collection"),
          json.dumps(s7, ensure_ascii=False))
    check("T07b 절 예외 — 사유에 예외형 기록", "RuntimeError" in str(b7["collection"].get("reason")),
          str(b7["collection"].get("reason")))

    # ── T08 시간 예산
    b8 = A.build(FAKE_STATUS, budget_s=0)
    s8 = b8["build"]["sections"]
    check("T08 예산 0초 — 전 절 미확인(budget) + 예외 없음",
          all(v["reason"] == "budget" for v in s8.values()), json.dumps(s8, ensure_ascii=False))

    # ── T09 공개 적합성
    blob = json.dumps(base, ensure_ascii=False)
    forbidden = ["KRW-", "symbol_name", "chat_tail", "Bearer", "daily_budget", "cooldown",
                 "slots", "cost_stress_pct", "<WORKSPACE>", "mju1417", "dashboard_pat"]
    hits = [f for f in forbidden if f in blob]
    check("T09 공개 적합성 — 금지 문자열 없음", not hits, str(hits))
    leaked = []
    try:
        tc = json.loads((R / "evaluation_summaries" / "gpt_85th_track_c_20261125.json")
                        .read_text(encoding="utf-8"))
        lost = (((tc.get("sections") or {}).get("3d_event_availability") or {}).get("lost_symbols") or [])
        for row in lost:
            for tok in row[:1]:
                if isinstance(tok, str) and tok and tok in blob:
                    leaked.append(tok)
    except Exception:
        pass
    check("T09b 공개 적합성 — 원장 종목코드/이름 미노출", not leaked, str(leaked))

    # ── T10 미확인 vs 0
    check("T10 값 없음은 0 이 아니라 미확인",
          base["usage_accounting"]["account_credit_deduction"].startswith("미확인")
          and base["recommendation_judgement"]["markets"]["UP"]["ledger_age_sec"] is not None, "")

    # ── T11 rec_live.db 없음
    sb = Sandbox()
    sb.redirect(REC_DB=sb.tmp / "nope.db")
    try:
        b11 = A.build(FAKE_STATUS)
    finally:
        sb.close()
    rq = b11["recommendation_judgement"]
    check("T11 DB 없음 — telegram_accepted 미확인 + 사유",
          rq["db_query"]["ok"] is False and rq["db_query"]["reason"]
          and all(m["telegram_accepted"] == A.UNKNOWN for m in rq["markets"].values()),
          json.dumps(rq["db_query"], ensure_ascii=False))

    # ── T12 결정성(같은 입력 → 같은 값, 시각·계측 제외)
    b12a = A.build(FAKE_STATUS)
    b12b = A.build(FAKE_STATUS)

    TIME_KEYS = ("published_at", "build", "scored_age_sec", "last_scored_age_sec",
                 "expected_today_kst", "expected_first_scoring_kst")

    def strip(d):
        # 시각·경과초는 정의상 매 회차 달라진다 — 그 외 값의 결정성만 본다.
        s = json.loads(json.dumps(d, ensure_ascii=False))

        def walk(o):
            if isinstance(o, dict):
                for k in list(o):
                    if k in TIME_KEYS:
                        o.pop(k, None)
                    else:
                        walk(o[k])
            elif isinstance(o, list):
                for x in o:
                    walk(x)
        walk(s)
        return s
    check("T12 결정성 — 같은 입력이면 같은 값", strip(b12a) == strip(b12b), "")

    # ── T13 게시 ≠ 분석 문구·시장별 범위
    col = base["collection"]
    check("T13 게시≠분석 — 주의 문구와 시장별 analysis_scope",
          "게시 회차가 돌았다고 3시장이 모두 분석된 것은 아니다" in str(col.get("note"))
          and all("analysis_scope" in m for m in col["markets"].values()),
          str({k: v.get("analysis_scope") for k, v in col["markets"].items()}))

    # ── T14 audit 생성 전체 실패 시에도 push 는 0(게시 유지)
    import push_dashboard_api as P
    import base64
    calls = {"n": 0}

    def fake_req(url, token, method="GET", payload=None, timeout=6):
        calls["n"] += 1
        if method == "PUT":
            return {"commit": {"sha": "0" * 40}}
        return {"sha": "f" * 40, "content": base64.b64encode(b"{}").decode()}

    def fake_api(url, token, method="GET", payload=None, timeout=8):
        calls["n"] += 1
        if method == "PUT":
            return {"commit": {"sha": "0" * 40}}
        return {"sha": "f" * 40, "content": base64.b64encode(b"{}").decode()}

    orig_build, o_api, o_req = A.build, C.api, P.api_req
    A.build = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("total-fail"))
    C.api, P.api_req = fake_api, fake_req
    try:
        rc = P.main()
    finally:
        A.build, C.api, P.api_req = orig_build, o_api, o_req
    check("T14 audit 전체 실패 — push rc=0(게시 유지·예외 삼킴)", rc == 0, "rc=%s" % rc)
    check("T14b audit 전체 실패 — 커밋은 그대로 올라감", calls["n"] >= 4, "calls=%s" % calls["n"])

    # ── T15 실측 시간 예산 준수
    import time as _t
    t0 = _t.perf_counter()
    b15 = A.build(FAKE_STATUS)
    dt = _t.perf_counter() - t0
    check("T15 실측 소요 < 예산 2.5s", dt < 2.5 and b15["build"]["over_budget"] is False,
          "%.3fs" % dt)

    n_pass = sum(1 for r in RESULTS if r["pass"])
    summary = {"generated_at_kst": _t.strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               "n_pass": n_pass, "n_fail": len(RESULTS) - n_pass, "tests": RESULTS}
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(summary, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    for r in RESULTS:
        print(("PASS " if r["pass"] else "FAIL ") + r["test"] + ("  " + r["detail"] if not r["pass"] else ""))
    print("\n%d/%d PASS" % (n_pass, len(RESULTS)))
    return 0 if n_pass == len(RESULTS) else 1


if __name__ == "__main__":
    raise SystemExit(main())
