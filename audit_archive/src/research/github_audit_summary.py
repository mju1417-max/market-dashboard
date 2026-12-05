#!/usr/bin/env python3
"""제85차 — GitHub 자동감사 2단계: `monitor/latest.json` 의 `audit` 블록.

기존 5분 게시 경로(`check.sh` → `push_dashboard_api.py` → `collab_ledger.push_latest` →
`build_latest`)에 **읽기 전용**으로 얹힌다. 새 예약·새 수집·새 계산은 만들지 않고,
이미 있는 요약 JSON·하트비트·세션 게이트·04시 리뷰의 **값을 그대로** 옮겨 적는다.

경계(설계 계약)
  1. **오류 격리**: 어떤 항목이 없거나 깨졌거나 느려도 그 항목만 `"미확인"`(+사유)이 된다.
     이 모듈은 예외를 밖으로 던지지 않는다. `build_latest` 는 이 함수의 반환값만 dict 에 끼운다.
  2. **시간 예산**: 전체 `budget_s`(기본 2.5초)를 넘으면 남은 절을 `"미확인"`(예산 초과)으로
     남기고 즉시 반환한다. 5분 푸시 회차(푸시 단계 25초 상한)를 잡아먹지 않는다.
  3. **공개 적합성**: 집계·상태·사유만 쓴다. 미발송 후보의 종목명·가격, 전략 임계값·조건,
     토큰·채팅 ID, 원장 원본 행은 넣지 않는다.
  4. **0 위장 금지**: 측정 못 한 값은 0 이 아니라 `"미확인"` + 사유.
  5. **게시 ≠ 분석**: GitHub 게시가 돌았다고 3시장이 모두 분석된 것처럼 쓰지 않는다
     (`collection.note`, 시장별 `analysis_scope`).

사용:
    import github_audit_summary as A
    block = A.build(status)          # status = export_dashboard_json.build_status()
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WORKSPACE = Path(__file__).resolve().parent.parent
RESEARCH = WORKSPACE / "research"
EVAL_DIR = RESEARCH / "evaluation_summaries"
SA = WORKSPACE / "scheduled-actions"

REC_STATE = SA / "🚀-실시간-추천-발송-연결" / "state"
REC_DB = REC_STATE / "rec_live.db"
PUSH_STATE = SA / "📊-업비트-전진검증-채점" / "state"
GATE_FILE = RESEARCH / ".p84_track_b" / "rec_send_gate.json"
APPROVED_FILE = RESEARCH / ".p84_track_b" / "rec_approved_versions.json"
# 85차 정정(#17243 3항): UP 공백 359분의 '0분 vs 34분' 대조 실측(1회, .p85_audit_fix/measure_gap_reconcile.py).
GAP_RECON_FILE = EVAL_DIR / "gpt_85th_gap_reconcile_20261125.json"

# 86차 P0-1 정정 **전** 게시본(2026-11-26 07:15~07:20 GitHub monitor/latest.json 실측) — 코드가 아니라 기록이다.
#   by_rule 381+9(11-25 값)가 11-26 표에 붙어 있었고, 전체 n·합계·평균은 미확인이었다.
#   정정 후 값은 `after` 에 실시간으로 들어간다(비교용).
P86_BEFORE_0720 = {
    "observed_at_kst": "2026-11-26 07:15~07:20",
    "source": "GitHub monitor/latest.json suite.audit.performance_0400 (정정 전)",
    "by_rule": {"UPBIT_GEN3": 381, "UP_ZVOL_GATE": 9},
    "by_rule_source": "gpt_85th_track_a_20261125.json (11-25 트랙A 산출물) — 날짜 불일치 혼입",
    "n_total": "미확인",
    "sum_pnl_pct": "미확인",
    "mean_pnl_pct": "미확인",
    "headline_mean_pnl": -0.3605,
    "headline_mean_basis": "GEN3 단독 151건 평균 — 옆의 합계(-29.386)·건수(161)와 분모 불일치",
    "event_n": 183,
    "after_cutoff": {"UP": 22, "portfolio_confirm_unknown": 5},
    "consistency_ok": False,
}


# 85차 정정(#17243 2항): KR 은 **일봉 스윙** 트랙이라 장중에 채점이 없다.
#   조건은 scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh 280~312행(정적)에서 그대로 옮긴 것이다.
#   (test_postclose 수동 스위치 제외 · 평일 hm >= 15:45 VCP / >= 15:46 S16)
SCORING_SCHEDULE_KR = {
    "KR_VCP": "평일 15:45 이후 매 회차(일봉 확정 후)",
    "KR_S16": "평일 15:46 이후 매 회차(일봉 확정 후)",
    "intraday": "개장(09:00~15:45)에는 1분봉 수집만 하고 일봉 채점을 하지 않는다",
    "expected_first_scoring_kst": "15:45",
    "source": "한국주식 패턴 분석 check.sh 의 정적 조건(장중에는 일봉 채점 없음)",
}
FRESH_SCORING_SEC = 1800  # 이보다 오래된 장부 값은 '신선한 신규 평가'로 보지 않는다(5분 회차 6회)

COLLECTORS = {
    "UP": SA / "📈-업비트-모의투자-분석" / "state" / "check_heartbeat.log",
    "KR": SA / "🇰🇷-한국주식-패턴-분석" / "state" / "check_heartbeat.log",
    "US": SA / "🇺🇸-미국주식-패턴-분석" / "state" / "check_heartbeat.log",
}
LEDGER_FILES = {
    "UP": [PUSH_STATE / "forward_trades_gen3.json", PUSH_STATE / "forward_trades_zvol.json",
           PUSH_STATE / "forward_trades_gen2.json"],
    "KR": [SA / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_s16.json",
           SA / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_vcp.json"],
    "US": [SA / "🇺🇸-미국주식-패턴-분석" / "state" / "forward_trades_gen16.json",
           SA / "🇺🇸-미국주식-패턴-분석" / "state" / "forward_trades_wave.json"],
}

SESSION_FILES = {
    "US": SA / "🇺🇸-미국주식-패턴-분석" / "state" / "session_gate.json",
    "KR": SA / "🇰🇷-한국주식-패턴-분석" / "state" / "session_state.json",
}
STATUS_KEY = {"UP": "upbit", "KR": "kr", "US": "us"}

KST = timezone(timedelta(hours=9))
UNKNOWN = "미확인"

# rec_daily_status.category → 공개 상태 코드
CATEGORY_STATE = {
    "보낼 종목 없음": "no_candidates",
    "분석 공백": "data_shortage_or_delay",
    "발송 비활성·실패": "send_locked",
    "부분 스캔": "partial_scan",
}


def _now_kst() -> str:
    return datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def _load_json(path: Path):
    """(obj, reason). 없거나 깨지면 (None, 사유)."""
    try:
        if not path.exists():
            return None, "파일 없음"
        raw = path.read_bytes()
        if not raw.strip():
            return None, "빈 파일"
        return json.loads(raw.decode("utf-8")), None
    except json.JSONDecodeError as exc:
        return None, "파싱 오류(%s)" % type(exc).__name__
    except OSError as exc:
        return None, "읽기 오류(%s)" % type(exc).__name__
    except Exception as exc:  # noqa: BLE001 - 절대 밖으로 던지지 않는다
        return None, "오류(%s)" % type(exc).__name__


def _mtime_kst(path: Path) -> str:
    try:
        return datetime.fromtimestamp(path.stat().st_mtime, KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")
    except Exception:
        return UNKNOWN


def _tail_lines(path: Path, n: int = 1, max_bytes: int = 4096):
    """하트비트 로그의 마지막 줄 — 파일 전체를 읽지 않는다."""
    try:
        with open(path, "rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            fh.seek(max(0, size - max_bytes))
            tail = fh.read().decode("utf-8", "replace").splitlines()
        return [ln for ln in tail if ln.strip()][-n:]
    except Exception:
        return []


def _as_int(value):
    try:
        if value is None:
            return None
        return int(value)
    except (TypeError, ValueError):
        return None


def _int_or_unknown(value):
    """0 위장 금지: 값이 없으면 0 이 아니라 "미확인"."""
    got = _as_int(value)
    return got if got is not None else UNKNOWN


def _sum_ints(values):
    vals = [v for v in values if isinstance(v, int)]
    if len(vals) != len(values) or not vals:
        return None
    return sum(vals)


def _hhmm_range(special):
    """고유동성 종목들의 '공백 앞구간 마지막 결손' 시각 범위 — 종목명 없이 시각만."""
    try:
        vals = sorted(str(v.get("first_kst") or "") for v in (special or {}).values())
        vals = [v for v in vals if len(v) >= 16]
        if not vals:
            return UNKNOWN
        return {"earliest": vals[0][11:16], "latest": vals[-1][11:16], "count": len(vals)}
    except Exception:
        return UNKNOWN


def _parse_kst(ts):
    """ISO 문자열/None → datetime(KST) 또는 None."""
    try:
        dt = datetime.fromisoformat(str(ts))
        return dt.replace(tzinfo=KST) if dt.tzinfo is None else dt
    except Exception:
        return None


def _hm_kst(value: datetime):
    return (value.hour, value.minute)


def _latest_daily_review():
    """가장 최근 **04시 보고 산출물**(`daily_review_*` / `daily_auto_preview_*`) — 없으면 (None, None).

    2026-11-27 수리(91차 #19490 5항): 예전에는 `daily_review_*.json` 만 봤다. 그런데 04시 생성기는
    `daily_auto_preview_YYYYMMDD.json` 을 쓰고 `daily_review_*` 사본은 따로 만드는 단계라, 사본이
    없던 날(11-27)에는 **전날 파일로 되돌아가 message_id=897 을 계속 게시**했다. 이제 두 패턴을 모두
    보고, **파일 이름이 아니라 `meta.cutoff_kst` 가 가장 늦은 산출물**을 고른다(이름이 오늘인데 내용이
    어제인 경우를 배제).
    """
    try:
        best = None
        for pat in ("daily_review_*.json", "daily_auto_preview_*.json"):
            for path in EVAL_DIR.glob(pat):
                obj, _reason = _load_json(path)
                if not isinstance(obj, dict):
                    continue
                cut = str(((obj.get("meta") or {}).get("cutoff_kst")) or "")
                if not cut:
                    continue
                if best is None or cut > best[0]:
                    best = (cut, obj, path)
        if best is None:
            return None, None
        return best[1], best[2]
    except Exception:
        return None, None


# ─────────────────────────────────────────────── 절별 빌더 (각자 예외를 삼킨다)
def _section_usage(status, published_at: str):
    """사용량 회계 — 이 경로는 AI 를 부르지 않는다(정적 호출 수 + 회계 미확인)."""
    py_runs, py_src = UNKNOWN, "check.sh 정적 계산 실패"
    try:
        sh = (SA / "📊-업비트-전진검증-채점" / "check.sh").read_text(encoding="utf-8")
        calls = sum(1 for ln in sh.splitlines()
                    if "python3 " in ln and not ln.lstrip().startswith("#"))
        # 전진 채점 루프는 트랙 3개를 차례로 돌린다(정적 1줄 → 회차 3회).
        py_runs = calls + 2
        py_src = "check.sh 정적 호출 수(전진 채점 루프 3회 포함) · 회차별 프로세스 계수 미수집"
    except Exception:
        pass
    return {
        "source_ts": published_at,
        "published_at": published_at,
        "ai_calls_per_normal_run": 0,
        "handoffs_per_normal_run": 0,
        "python_runs": py_runs,
        "python_runs_source": py_src,
        "account_credit_deduction": "미확인(앱 화면 전용)",
        "account_credit_reason": "Pickle 크레딧 차감은 앱 계정 화면에만 있어 Python 에서 읽을 수 없다",
        "note": "이 감사 블록은 추가 AI 호출·핸드오프·예약을 만들지 않는다(기존 5분 회차에 얹힘).",
    }


def _rec_db_facts(deadline_s=1.2):
    """rec_live.db 소형 조회(읽기 전용·짧은 busy_timeout). 실패는 사유로만.

    2026-12-05: 이 조회가 잠금과 겹치면 6개 질의 × 800ms 로 2.8~3.8초가 걸려
    audit 2.5초 예산을 통째로 먹고 뒤 절(daily_dev·kr_scan_recovery·precomputed)을
    미확인으로 밀어냈다(15:49 실측 2563ms). 전체 마감(기본 1.2s)을 둔다.
    """
    t0 = time.monotonic()
    out = {"ok": False, "reason": None, "telegram_accepted": None,
           "evaluated_symbols": {}, "accepted_by_market": {}, "last_round": None,
           "db_mtime": _mtime_kst(REC_DB)}
    if not REC_DB.exists():
        out["reason"] = "rec_live.db 없음"
        return out
    last = None
    # 추천 액션 회차(약 16초)와 겹치면 읽기 잠금에 걸린다. 푸시 예산을 지키기 위해
    # 시도는 1회·짧은 대기만 하고, 실패하면 요약(rec_daily_status) 값으로 대체한다.
    for attempt in range(1):
      try:
        con = sqlite3.connect("file:%s?mode=ro" % REC_DB, uri=True, timeout=0.35)
        try:
            con.execute("PRAGMA busy_timeout=200")

            def _q(sql, args=()):
                if deadline_s - (time.monotonic() - t0) <= 0:
                    raise TimeoutError("rec_db_facts budget %.1fs" % deadline_s)
                return con.execute(sql, args)
            out["telegram_accepted"] = int(_q(
                "select count(*) from rec_event where message_id is not null and message_id != 'None'"
            ).fetchone()[0])
            for mk, n_sym, n_rec in _q(
                    "select market, count(distinct symbol), count(*) from recommendation group by market"):
                out["evaluated_symbols"][mk] = {"symbols": int(n_sym), "records": int(n_rec)}
            # 87차 트랙C: 원장 건수를 **실시간/과거재생으로 나눠** 남긴다(한 칸에 섮지 않는다).
            out["records_by_scope"] = {}
            try:
                for mk, sc, n_sym, n_rec in _q(
                        "select market, case when data_provenance='prospective_shadow' then 'realtime'"
                        " else 'backfill' end, count(distinct symbol), count(*) from recommendation"
                        " group by 1,2"):
                    out["records_by_scope"].setdefault(mk, {})[sc] = {
                        "symbols": int(n_sym), "records": int(n_rec)}
                out["tier_review"] = {}
                for mk, sc, n in _q(
                        "select market, case when data_provenance='prospective_shadow' then 'realtime'"
                        " else 'backfill' end, count(*) from recommendation"
                        " where tier='매수 검토 가능' group by 1,2"):
                    out["tier_review"].setdefault(mk, {})[sc] = int(n)
            except Exception as exc:      # 구버전 DB(스코프 없음)도 실패로 만들지 않는다
                out["records_by_scope_error"] = "%s:%s" % (type(exc).__name__, exc)
            for mk, n_acc in _q(
                    "select r.market, count(*) from rec_event e join recommendation r on r.rec_id=e.rec_id "
                    "where e.message_id is not null and e.message_id != 'None' group by r.market"):
                out["accepted_by_market"][mk] = int(n_acc)
            row = _q(
                "select at, trigger, n_candidates, n_ready, n_eligible, n_sent "
                "from scheduled_round order by at desc limit 1").fetchone()
            if row:
                out["last_round"] = dict(at=row[0], trigger=row[1], candidates=row[2],
                                         ready=row[3], eligible=row[4], sent=row[5])
            out["ok"] = True
            last = None
        finally:
            con.close()
        break
      except Exception as exc:  # noqa: BLE001
        last = exc
        out["last_error"] = str(exc).replace(str(REC_DB), "<db>").replace("rec_live.db", "<db>")[:120]
        out["telegram_accepted"] = None
        out["evaluated_symbols"] = {}
        out["accepted_by_market"] = {}
        out["last_round"] = None
        time.sleep(0.15)
    if last is not None:
        out["reason"] = ("DB 읽기 잠금/오류(%s) — 추천 액션 회차와 겹침. "
                         "요약 JSON 값으로 대체" % type(last).__name__)
    return out


def _section_recommendation(published_at: str):
    summary, sreason = _load_json(REC_STATE / "rec_daily_status.json")
    gate, _ = _load_json(GATE_FILE)
    approved, _ = _load_json(APPROVED_FILE)
    dbf = _rec_db_facts()

    gate_markets = (gate or {}).get("markets") or {}
    live_enabled = (gate or {}).get("live_enabled")
    approved_n = len((approved or {}).get("approved") or []) if isinstance(approved, dict) else None

    markets = {}
    for mk, kb in STATUS_KEY.items():
        item = {"published_at": published_at}
        src = ((summary or {}).get("markets") or {}).get(mk) or {}
        item["source_ts"] = (summary or {}).get("at") or UNKNOWN
        strategies = src.get("strategies") or []
        evaluated = _sum_ints([_as_int(s.get("n_source")) for s in strategies]) if strategies else None
        if evaluated is None:
            evaluated = UNKNOWN
        item["evaluated_signals"] = evaluated
        if dbf["ok"]:
            item["evaluated_symbols"] = (dbf["evaluated_symbols"].get(mk) or {}).get("symbols", 0)
        else:
            item["evaluated_symbols"] = UNKNOWN
        item["candidates"] = _int_or_unknown(src.get("n_candidates"))
        # 87차: 후보·백필·원장 건수의 스코프(실시간/과거재생) 분리를 함께 내보낸다.
        item["backfill_candidates"] = _int_or_unknown(src.get("n_backfill"))
        item["candidates_scope"] = "realtime(provenance=prospective_shadow)"
        if dbf.get("ok"):
            item["records_by_scope"] = (dbf.get("records_by_scope") or {}).get(mk) or {}
            item["review_counts"] = (dbf.get("tier_review") or {}).get(mk) or {}
        item["ready"] = _int_or_unknown(src.get("n_ready"))
        item["qualified"] = _int_or_unknown(src.get("n_eligible"))
        item["send_attempts"] = _int_or_unknown(src.get("n_sent"))
        if dbf["ok"]:
            item["telegram_accepted"] = dbf["accepted_by_market"].get(mk, 0)
        else:
            item["telegram_accepted"] = UNKNOWN
            item["telegram_accepted_fallback"] = {
                "value": _int_or_unknown(src.get("sent_total")) if src else UNKNOWN,
                "source": "rec_daily_status.sent_total",
                "note": "rec_live.db 조회 실패 시 발송 누계(수락 기록 아님)"}
        item["send_locked"] = (gate_markets.get(mk) or {}).get("enabled") is not True
        item["category"] = src.get("category") or UNKNOWN
        blocked = src.get("blocked") or {}
        if isinstance(blocked, dict) and blocked:
            top = sorted(blocked.items(), key=lambda kv: -_as_int(kv[1]) if _as_int(kv[1]) is not None else 0)[:6]
            item["blocked_reasons"] = {str(k): v for k, v in top}
        else:
            item["blocked_reasons"] = {}
        ages, ages_by_strategy = [], {}
        for s in strategies:
            det = str(s.get("detail") or "")
            if "원장 신선(" in det:
                try:
                    seg = det.split("원장 신선(", 1)[1].split("s)", 1)[0]
                    age = int(seg)
                    ages.append(age)
                    ages_by_strategy[str(s.get("strategy") or "?")] = age
                except Exception:
                    pass
        # 시장 장부 신선도는 **가장 신선한 전략** 기준(둘 중 하나만 돌아도 '평가가 있었다').
        led_age = min(ages) if ages else None
        item["ledger_age_sec"] = led_age if led_age is not None else UNKNOWN
        item["ledger_age_by_strategy"] = ages_by_strategy or UNKNOWN
        if led_age is None:
            item["ledger_age_reason"] = "요약 문구에 원장 신선도(원장 신선(Ns))가 없음"

        # ── 상태 코드 (#17243 2항: '후보 없음'·'자격 0'·'발송 잠금'을 서로 구분) ──
        now_dt = _parse_kst(published_at)
        cat = src.get("category")
        cand, rdy, qual = item["candidates"], item["ready"], item["qualified"]
        state, why = "no_candidates", "회차 후보 0건"
        if summary is None:
            state, why = "data_shortage_or_delay", "요약 파일 %s" % (sreason or UNKNOWN)
        elif cat in CATEGORY_STATE:
            state = CATEGORY_STATE[cat]
            why = cat
        if state == "no_candidates" and item["send_locked"] is False:
            why = "후보 0건(발송 게이트는 열림)"
        if _as_int(src.get("n_sent")) and dbf["ok"] and not (item["telegram_accepted"] or 0):
            state, why = "execution_unobserved", "발송 시도는 있으나 텔레그램 수락 기록 0"
        if isinstance(cand, int) and cand > 0:
            blocked = item.get("blocked_reasons") or {}
            if isinstance(rdy, int) and rdy == 0:
                state, why = "below_threshold", "후보 %d건 중 기준 통과(ready) 0건" % cand
            elif isinstance(qual, int) and qual == 0:
                tag = ("(차단: %s)" % ", ".join(list(blocked)[:4])) if blocked else ""
                state, why = ("qualified_zero",
                              "후보 %d·준비 %d건이나 전략 자격 0건%s — 이는 후보 없음도 발송 잠금도 아니다"
                              % (cand, rdy, tag))
        # 평가 신선도 — KR 은 **일봉 채점**이라 장중 후보 0 을 '후보 없음'으로 쓰지 않는다.
        fresh = (led_age is not None and led_age <= FRESH_SCORING_SEC)
        item["evaluation_fresh"] = (fresh if led_age is not None else UNKNOWN)
        if led_age is not None:
            item["evaluation"] = {
                "last_scored_age_sec": led_age,
                "fresh_threshold_sec": FRESH_SCORING_SEC,
                "fresh": fresh,
                "basis": "rec_daily_status 전략 detail 의 '원장 신선(Ns)'",
            }
        if mk == "KR":
            sess = (_session_info("KR").get("session") or "").lower()
            expected = SCORING_SCHEDULE_KR["expected_first_scoring_kst"]
            item["scoring_schedule"] = dict(SCORING_SCHEDULE_KR,
                                            expected_today_kst=(now_dt.strftime("%Y-%m-%d") + " " + expected) if now_dt else UNKNOWN)
            if led_age is not None and not fresh and state in ("no_candidates", "send_locked"):
                if sess in ("preopen", "in_session"):
                    state = "scoring_pending"
                    why = ("채점 예정 시각(%s) 전 — %s에는 일봉 채점이 없다. 마지막 채점 %d초 전"
                           % (expected, "장전" if sess == "preopen" else "개장 중", led_age))
                elif sess in ("postclose", "after", "closed"):
                    state = "scoring_delayed"
                    why = ("채점 예정 시각 경과 후 신규 평가 미확인 — 마지막 채점 %d초 전(평가 미확인·지연)"
                           % led_age)
        # 발송 잠금은 상태와 **별도 불리언**으로 남긴다(상태 코드에 섞지 않는다).
        item["send_locked_reason"] = ("게이트 닫힘" if item["send_locked"]
                                      else "게이트 열림(발송 자격 미달은 별도)")
        item["state"] = state
        item["state_reason"] = why
        item["note"] = src.get("reason") or (sreason if summary is None else UNKNOWN)
        # 88차 트랙C 6항: 다섯 축(과거 재생 등급/실시간 연구 등급/발송 자격/발송 잠금/텔레그램 수락)을 분리 보존
        item["grades"] = (src.get("grades") or {})
        item["mock_trades"] = (src.get("mock_trades") or {})
        markets[mk] = item

    return {
        "source_ts": (summary or {}).get("at") or UNKNOWN,
        "published_at": published_at,
        "live_enabled": live_enabled if live_enabled is not None else UNKNOWN,
        "approved_versions": approved_n if approved_n is not None else UNKNOWN,
        "send_gate_markets": {mk: (gate_markets.get(mk) or {}).get("enabled") for mk in STATUS_KEY}
        if gate_markets else UNKNOWN,
        "five_axes": (summary or {}).get("five_axes") or {
            "note": "rec_daily_status 요약에 다섯 축 중이 없음(구버전 파일)— 재생성 필요"},
        "five_lines": (summary or {}).get("five_lines") or [],
        "corrections": (summary or {}).get("corrections") or {},
        "db_query": {"ok": dbf["ok"], "reason": dbf["reason"], "db_mtime": dbf["db_mtime"],
                     **({"last_error": dbf["last_error"]} if dbf.get("last_error") else {})},
        "last_round": dbf["last_round"] or UNKNOWN,
        "markets": markets,
        "status_codes": ["no_candidates", "data_shortage_or_delay", "partial_scan",
                         "below_threshold", "qualified_zero", "send_locked",
                         "execution_unobserved", "scoring_pending", "scoring_delayed"],
        "note": "evaluated_signals=원장 신호 평가 수 · candidates=회차 후보 · qualified=발송자격 · "
                "send_attempts=발송 시도 · telegram_accepted=rec_live.db rec_event.message_id 기록. "
                "전략별 임계값·미발송 종목명·가격은 공개하지 않는다.",
    }


def _last_analysis(mk: str, published_at: str):
    """그 시장 전진 장부가 마지막으로 **채점된** 시각(수집 시각과 별개)."""
    best, files = None, {}
    for path in LEDGER_FILES.get(mk, []):
        obj, _reason = _load_json(path)
        if not obj:
            files[path.stem.replace("forward_trades_", "")] = {"last_run_at": UNKNOWN}
            continue
        last = obj.get("last_run_at")
        files[obj.get("track") or path.stem] = {
            "last_run_at": last or UNKNOWN,
            "signals": (obj.get("stats") or {}).get("signals_detected"),
            "closed": (obj.get("stats") or {}).get("n_closed")}
        if last and (best is None or str(last) > str(best)):
            best = last
    age = None
    if best:
        try:
            age = int(datetime.fromisoformat(published_at).timestamp()
                      - datetime.fromisoformat(best).timestamp())
        except Exception:
            age = None
    return {"last_scored_at": best or UNKNOWN, "scored_age_sec": age if age is not None else UNKNOWN,
            "tracks": files}


def _session_info(mk: str):
    path = SESSION_FILES.get(mk)
    if path is None:
        return {"session": "24시간 연속시장" if mk == "UP" else UNKNOWN,
                "source_ts": "정적(시장 정의)"}
    obj, reason = _load_json(path)
    if obj is None:
        return {"session": UNKNOWN, "session_reason": reason, "path_ts": _mtime_kst(path)}
    if mk == "US":
        return {"session": obj.get("kind") or UNKNOWN, "in_session": obj.get("in_session"),
                "reason_text": obj.get("reason"), "date_et": obj.get("date_et"),
                "source_ts": obj.get("checked_at") or UNKNOWN, "calendar_source": obj.get("source")}
    return {"session": obj.get("state") or UNKNOWN, "trading_day": obj.get("trading_day"),
            "source_ts": obj.get("checked_at") or UNKNOWN}


def _section_collection(status, published_at: str):
    daily, dpath = _latest_daily_review()
    track_a, ta_reason = _load_json(EVAL_DIR / "gpt_85th_track_a_20261125.json")
    gap = ((track_a or {}).get("gap") or {})
    gap_mkts = gap.get("markets") or {}
    cov_mkts = (((daily or {}).get("markets")) or {})
    recon, recon_reason = _load_json(GAP_RECON_FILE)

    markets = {}
    for mk, key in STATUS_KEY.items():
        live = ((status or {}).get("markets") or {}).get(key) or {}
        item = {"published_at": published_at}
        item["last_collection_run_at"] = live.get("collector_last_run_at") or UNKNOWN
        item["last_confirmed_bar_at"] = live.get("candle_to") or UNKNOWN
        item["candles_1m"] = live.get("candles_1m", UNKNOWN)
        item["db_ok"] = live.get("db_ok")
        item["session"] = _session_info(mk)

        g = gap_mkts.get(mk) or {}
        if g:
            item["gap_evidence"] = {
                "source_ts": gap.get("generated_kst") or UNKNOWN,
                "gap_window_kst": gap.get("gap_window_kst"),
                "gap_start_kst": g.get("gap_start_kst"),
                "gap_end_kst": g.get("gap_end_kst"),
                "gap_minutes": g.get("gap_minutes"),
                "gap_minutes_with_any_bar": g.get("gap_minutes_with_any_bar"),
                "first_after_outage_kst": g.get("first_after_cut_kst"),
                "last_receipt_kst": g.get("last_receipt_kst"),
                "backfilled_bars_gt5m": (g.get("after_resume") or {}).get("backfilled_gt5m"),
            }
        else:
            item["gap_evidence"] = {"source_ts": UNKNOWN,
                                    "reason": ta_reason or "트랙A 공백 요약에 이 시장 없음"}
        ge = item["gap_evidence"]
        gm, gw = ge.get("gap_minutes"), ge.get("gap_minutes_with_any_bar")
        if isinstance(gm, int) and gm > 0:
            if gw == 0:
                ge["interpretation"] = "수집 공백 %d분 · 트랙A JSON 의 '봉 존재 0분'은 형 비교 결함(아래 대조)" % gm
            elif isinstance(gw, int):
                ge["interpretation"] = ("수집 공백 %d분 · 백필로 봉 존재(공백 구간 중 %d분에 봉 있음)"
                                        % (gm, gw))
            else:
                ge["interpretation"] = "수집 공백 %d분 · 봉 존재 여부 미확인" % gm
        elif ge.get("source_ts") != UNKNOWN:
            ge["interpretation"] = "공백 아님 — 정상 장외(마감 후 수신 없음)"

        # ── #17243 3항: UP 공백 359분의 '0분 vs 34분' 대조 ─────────────────────
        #  당시 수집 공백 / 사후 복구(백필) / 아직 조회하지 못한 구간을 **따로** 싣는다.
        if mk == "UP" and isinstance(recon, dict):
            rc = recon.get("classification") or {}
            up = recon.get("up_recheck") or {}
            ge["reconciliation"] = {
                "source_ts": recon.get("generated_kst") or UNKNOWN,
                "reported": {
                    "track_a_json_minutes_with_any_bar": (recon.get("reported_values") or {}).get(
                        "track_a_json_gap_minutes_with_any_bar"),
                    "track_a_report_recovered_minutes": (recon.get("reported_values") or {}).get(
                        "track_a_markdown_recovered_minutes"),
                    "track_a_report_recovered_bars": (recon.get("reported_values") or {}).get(
                        "track_a_markdown_recovered_bars"),
                    "track_a_report_symbols": (recon.get("reported_values") or {}).get(
                        "track_a_markdown_recovered_symbols"),
                },
                "zero_cause": rc.get("reported_0_cause"),
                "report_34_status": rc.get("reported_34_status"),
                "classified": {
                    "outage_minutes": rc.get("outage_minutes"),
                    "outage_window_kst": rc.get("outage_window_kst"),
                    "backfilled": rc.get("backfilled_now"),
                    "unqueried": rc.get("unqueried_now"),
                    "provider_unreturned": rc.get("provider_unreturned"),
                },
                "recheck": {
                    "measured_at_kst": up.get("measured_at_kst"),
                    "window_kst": up.get("window_kst"),
                    "minutes_with_any_bar": up.get("minutes_with_any_bar"),
                    "bars": up.get("bars"),
                    "symbols": up.get("symbols"),
                    "bars_per_minute_median": up.get("bars_per_minute_median"),
                    "realtime_bars_lag_le_300s": up.get("realtime_bars_lag_le_300s"),
                    "receipts_window_kst": [up.get("receipts_first_kst"), up.get("receipts_last_kst")],
                    "capped_200_markets": up.get("capped_200_markets"),
                    "capped_head_missing_minutes": up.get("capped_head_missing_minutes"),
                    # 종목명은 공개하지 않는다 — 시각 범위만.
                    "top_liquidity_head_kst_range": _hhmm_range(up.get("special_symbols")),
                },
                "interpretation": ("공백 359분 · 사후 복구는 백필(봉 %s개·%s종목, 최초 수신 %s~%s). "
                                   "고유동성 200봉 상한 종목 %s개의 앞 구간(중앙 %s분)은 아직 미조회. "
                                   "실시간 수신 봉은 %s개뿐이다."
                                   % (up.get("bars"), up.get("symbols"),
                                      up.get("receipts_first_kst"), up.get("receipts_last_kst"),
                                      up.get("capped_200_markets"),
                                      (up.get("capped_head_missing_minutes") or {}).get("median"),
                                      up.get("realtime_bars_lag_le_300s"))),
            }
        elif mk == "UP":
            ge["reconciliation"] = {"source_ts": UNKNOWN,
                                    "reason": recon_reason or "공백 대조 실측 파일 없음"}

        cov = (cov_mkts.get(mk) or {}).get("coverage") or {}
        if cov:
            item["coverage_0400"] = {
                "source_ts": ((daily or {}).get("meta") or {}).get("cutoff_kst") or UNKNOWN,
                "last_received_kst": cov.get("last_received"),
                "gap_total_minutes": cov.get("gap_total_minutes"),
                "backfilled_bars": cov.get("backfilled_bars"),
                "recv_lag_p50_sec": cov.get("recv_lag_p50_sec"),
                "fetch_errors": cov.get("fetch_errors"),
            }
        else:
            item["coverage_0400"] = {"source_ts": UNKNOWN, "reason": "04시 리뷰 없음"}

        item["ledger_analysis"] = _last_analysis(mk, published_at)
        if mk == "KR":
            la = item["ledger_analysis"]
            now_dt = _parse_kst(published_at)
            age = la.get("scored_age_sec")
            sess = (item["session"].get("session") or "").lower()
            if isinstance(age, int):
                st = "fresh" if age <= FRESH_SCORING_SEC else (
                    "pending_before_time" if sess in ("preopen", "in_session") else "delayed")
            else:
                st = UNKNOWN
            item["scoring"] = {
                "schedule": SCORING_SCHEDULE_KR,
                "last_scored_at": la.get("last_scored_at"),
                "scored_age_sec": age if age is not None else UNKNOWN,
                "state": st,
                "expected_today_kst": ((now_dt.strftime("%Y-%m-%d") + " "
                                        + SCORING_SCHEDULE_KR["expected_first_scoring_kst"])
                                       if now_dt else UNKNOWN),
                "note": "수집(1분봉)은 장중에도 매 회차 돌지만, KR_S16·KR_VCP 채점은 일봉 확정 후(15:45·15:46~)에만 돈다.",
            }

        hb = _tail_lines(COLLECTORS[mk], 1)
        if hb:
            parts = hb[-1].split("\t")
            item["collector_heartbeat"] = {"source_ts": parts[0] if parts else UNKNOWN,
                                           "state": parts[1] if len(parts) > 1 else UNKNOWN,
                                           "elapsed": parts[2] if len(parts) > 2 else UNKNOWN}
        else:
            item["collector_heartbeat"] = {"source_ts": UNKNOWN, "reason": "하트비트 없음"}

        # 게시 ≠ 분석: 지금 이 시장이 실제로 어느 범위까지 평가되고 있는지 한 줄.
        scored = item["ledger_analysis"].get("last_scored_at")
        scored_age = item["ledger_analysis"].get("scored_age_sec")
        if mk == "UP":
            item["analysis_scope"] = ("24시간 시장 — 게시 시점 수집·채점 진행(장부 채점 %s, %s초 전)"
                                      % (scored, scored_age))
        elif mk == "KR":
            sess = (item["session"].get("session") or "").lower()
            last_recv = (item.get("coverage_0400") or {}).get("last_received_kst") or UNKNOWN
            item["analysis_scope"] = (("장전(preopen) — 마지막 수신 %s 이후 신규 봉 없음. "
                                       "개장 후 첫 수신 전까지 04:00 창 분석이 최신(장부 채점 %s, %s초 전)"
                                       % (last_recv, scored, scored_age)) if sess in
                                      ("preopen", "closed", "holiday", "after") else
                                      "개장 중 — 게시 시점 수집·채점 진행(장부 채점 %s, %s초 전)"
                                      % (scored, scored_age))
        else:
            sess = (item["session"].get("session") or "").lower()
            item["analysis_scope"] = (("정규장" if sess == "regular" else "장외(%s)" % (sess or UNKNOWN))
                                      + " — 수집·채점 진행(장부 채점 %s, %s초 전)" % (scored, scored_age))
        markets[mk] = item

    return {
        "source_ts": {"status_build": (status or {}).get("generated_at") or published_at,
                      "gap_probe": gap.get("generated_kst") or UNKNOWN,
                      "daily_review": ((daily or {}).get("meta") or {}).get("cutoff_kst") or UNKNOWN,
                      "daily_review_file": dpath.name if dpath else None},
        "published_at": published_at,
        "note": ("게시 회차가 돌았다고 3시장이 모두 분석된 것은 아니다. "
                 "last_confirmed_bar_at 은 대시보드의 30분 봉수 캐시 값이라 **최대 30분 늦을 수 있다**"
                 "(예: 10:15 게시 09:47 vs 실 DB 10:22 — 수집 자체는 5분마다 정상). "
                 "last_collection_run_at·last_confirmed_bar_at 은 **게시 시점** 값이고, "
                 "gap_evidence 는 07:40:53 공백 조사, coverage_0400 은 04:00 창 기준이다. "
                 "백필 봉은 실제 수신시각이 남아 있고 소급 포착 실적으로 계상하지 않는다."),
        "markets": markets,
    }


def _section_performance(published_at: str):
    """04시 성과 — **한 파일 · 한 날짜 · 한 컷오프 · 한 시장 · 같은 집계 유형**만 쓴다(86차 P0-1).

    고친 이유(2026-11-26 07:15 GitHub 실측):
      · `confirmed_by_cutoff.by_rule` 이 **381+9(11-25 값)** 인데 `UP` 은 161 이었고,
        `n_total`·`합계`·`평균` 은 `미확인` 이었다.
        원인: 이 절이 전략별 원본으로 `gpt_85th_track_a_20261125.json`(전날 트랙A 산출물)을
        읽었다 — **날짜가 다른 파일을 같은 표에 붙이는 경로**였다.
      · 원본 `headline.up_confirmed_mean_pnl` 은 GEN3 단독(-0.3605)이라 옆의 합계(-29.386)·
        건수(161)와 분모가 달랐다. 85차 게시본은 sum/n 으로 덮어써 가렸을 뿐, 생성기는 그대로였다.

    이제 값은 `daily_review_YYYYMMDD.json` **하나**에서만 온다:
      headline(전체) + markets.UP.tracks(전략별) + markets.UP.pnl(3슬롯·MDD·승수)
      + markets.UP.portfolio(별도 포트폴리오). 파일 날짜와 meta.cutoff_kst 날짜가 다르면 불일치로 표기한다.
    """
    daily, dpath = _latest_daily_review()
    if daily is None:
        return {"source_ts": UNKNOWN, "published_at": published_at,
                "reason": "daily_review_YYYYMMDD.json 없음 또는 파싱 오류"}
    head = daily.get("headline") or {}
    meta = daily.get("meta") or {}
    mkts = daily.get("markets") or {}
    up = mkts.get("UP") or {}
    up_pnl = up.get("pnl") or {}
    port = up.get("portfolio") or {}
    shadow = daily.get("shadow_p78") or {}
    deliv = daily.get("delivery") or {}
    fname = dpath.name if dpath else None
    cutoff_kst = meta.get("cutoff_kst") or UNKNOWN

    def num(v):
        return v if isinstance(v, (int, float)) else UNKNOWN

    def _num_or_none(v):
        return v if isinstance(v, (int, float)) else None

    # ── 단일 원본 검증: 파일 날짜 == 컷오프 날짜 ────────────────────────────
    file_date = None
    try:
        # 2026-12-05 정정: 실제 산출물은 `daily_auto_preview_YYYYMMDD.json` 이다.
        #   예전엔 `daily_review_` 만 지워서 auto 파일이면 stem 전체가 남아 same_date=false 가 됐다.
        _stem = dpath.stem
        for _pfx in ("daily_review_", "daily_auto_preview_"):
            if _stem.startswith(_pfx):
                file_date = _stem[len(_pfx):]
                break
    except Exception:
        pass
    cutoff_date = (str(cutoff_kst)[:10].replace("-", "") if cutoff_kst != UNKNOWN else None)
    same_date = bool(file_date and cutoff_date and file_date == cutoff_date)

    # ── 전략별(같은 파일의 markets.UP.tracks) ─────────────────────────────
    by_rule = {}
    for tb in up.get("tracks") or []:
        name = tb.get("track")
        if not name:
            continue
        tl = tb.get("liquidation_timeline") or []
        wins = tb.get("confirmed_wins_window")
        if wins is None and tl:
            wins = sum(1 for r in tl if r.get("status") == "4시 확정 포함" and (r.get("pnl") or 0) > 0)
        by_rule[name] = {
            "event_in_window": tb.get("event_in_window"),
            "n": tb.get("confirmed_by_cutoff"),
            "sum_pnl_pct": tb.get("confirmed_sum_pnl_window"),
            "mean_pnl_pct": tb.get("confirmed_mean_pnl_window"),
            "wins": wins,
            "after_cutoff": tb.get("confirmed_after_cutoff"),
            "confirm_unknown": tb.get("confirm_unknown"),
            "source": "markets.UP.tracks[%s].confirmed_by_cutoff (같은 파일·같은 창)" % name,
        }
    n_total = _as_int(head.get("up_confirmed_n", head.get("up_confirmed_in_window")))
    sum_total = _num_or_none(head.get("up_confirmed_sum_pnl"))
    mean_total = _num_or_none(head.get("up_confirmed_mean_pnl"))
    # 같은 파일 안의 pnl 블록과 교차 확인(둘 중 하나만 있으면 그 값으로 계산)
    pnl_n = _as_int(up_pnl.get("n_confirmed"))
    pnl_sum = _num_or_none(up_pnl.get("sum_confirmed"))
    if sum_total is None and pnl_sum is not None:
        sum_total = pnl_sum
    if n_total is None and pnl_n is not None:
        n_total = pnl_n
    mean_from_sum = round(sum_total / n_total, 6) if (sum_total is not None and n_total) else None

    strata = [v for k, v in by_rule.items() if k in ("UPBIT_GEN3", "UP_ZVOL_GATE", "UPBIT_GEN2")]
    rule_ns = [v["n"] for v in strata if isinstance(v.get("n"), int)]
    # 확정 0건 트랙은 합계 0.0 으로 더한다(0건 → null 이라 합산이 막히면 전체 합 대조가 불가능해진다).
    rule_ss = [(v["sum_pnl_pct"] if isinstance(v.get("sum_pnl_pct"), (int, float))
                else (0.0 if v.get("n") == 0 else None)) for v in strata]
    n_by_rule = sum(rule_ns) if strata and len(rule_ns) == len(strata) else None
    sum_by_rule = (round(sum(rule_ss), 4) if strata and all(x is not None for x in rule_ss) else None)
    gen3 = by_rule.get("UPBIT_GEN3") or {}
    zvol = by_rule.get("UP_ZVOL_GATE") or {}

    event_n = _as_int(head.get("up_event_n_at_cutoff", head.get("up_event_in_window")))
    pf_event = _as_int(head.get("up_portfolio_event_in_window", port.get("event_in_window")))
    pf_unknown = _as_int(head.get("up_portfolio_confirm_unknown", port.get("confirm_unknown")))
    after = {
        "UP": _int_or_unknown(head.get("up_confirmed_after_cutoff")),
        "portfolio_confirm_unknown": pf_unknown if pf_unknown is not None else UNKNOWN,
        "portfolio_event_in_window": pf_event if pf_event is not None else UNKNOWN,
        "track_confirm_unknown": _int_or_unknown(head.get("up_confirm_unknown")),
    }

    checks = {
        "same_date_source": same_date,
        "file_date": file_date, "cutoff_date": cutoff_date,
        "files_used": [fname] if fname else [],
        "n_total": n_total, "n_by_rule": n_by_rule,
        "n_match": (n_by_rule == n_total) if (n_by_rule is not None and n_total is not None) else None,
        "sum_total": sum_total, "sum_by_rule": sum_by_rule,
        "sum_abs_diff": (round(abs(sum_by_rule - sum_total), 6)
                         if (sum_by_rule is not None and sum_total is not None) else None),
        "sum_match": (abs(sum_by_rule - sum_total) < 1e-3
                      if (sum_by_rule is not None and sum_total is not None) else None),
        "mean_total": mean_total,
        "mean_from_sum": mean_from_sum,
        "mean_from_sum_diff": (round(abs(mean_total - mean_from_sum), 9)
                               if (mean_total is not None and mean_from_sum is not None) else None),
        "mean_match": (abs(mean_total - mean_from_sum) < 1e-6
                       if (mean_total is not None and mean_from_sum is not None) else None),
        "gen3_only_n": gen3.get("n"),
        "gen3_distinct_from_total": (gen3.get("n") != n_total),
        "generator_sha16": meta.get("generator_sha256_16"),
        "rule": ("파일 날짜==컷오프 날짜 · n_by_rule==n_total · |sum_by_rule-sum_total|<1e-3 · "
                 "|mean-sum/n|<1e-6 · GEN3 단독≠전체"),
    }
    # 0건 케이스는 '실패'가 아니라 '해당없음'이다(0으로 위장하지도 않는다).
    checks["zero_liquidation_case"] = bool(n_total == 0)
    if n_total == 0:
        checks["ok"] = None
        checks["ok_note"] = "확정 0건 → 손익·평균 해당없음(null). 불일치 아님"
    else:
        checks["ok"] = bool(checks["same_date_source"] and checks["n_match"] and checks["sum_match"]
                            and checks["mean_match"] and checks["gen3_distinct_from_total"])

    deliv_window = deliv.get("rec_ids_linked_in_window") or []
    deliv_all = deliv.get("rec_ids_all") or []

    out = {
        "source_ts": cutoff_kst,
        "published_at": published_at,
        "file": fname,
        "cutoff_kst": cutoff_kst,
        "window": meta.get("window") or UNKNOWN,
        "source_alignment": {
            "rule": "날짜·컷오프·시장·전략·집계 유형이 같은 원본 1개만 사용",
            "file_date": file_date, "cutoff_date": cutoff_date, "same_date": same_date,
            "files_used": [fname] if fname else [],
            "no_cross_date_source": True,
            "removed_source": ("gpt_85th_track_a_20261125.json (11-25 트랙A 산출물) — "
                               "11-26 표에 381+9 를 붙이던 경로를 86차에서 제거"),
        },
        "confirmed_by_cutoff": {
            "UP": num(head.get("up_confirmed_in_window", n_total)),
            "KR": num(head.get("kr_confirmed_in_window")),
            "US": num(head.get("us_confirmed_in_window")),
            "n_by_rule": n_by_rule,
            "by_rule": {k: {"n": v["n"], "sum_pnl_pct": v["sum_pnl_pct"],
                            "mean_pnl_pct": v["mean_pnl_pct"], "wins": v["wins"],
                            "event_in_window": v["event_in_window"],
                            "after_cutoff": v["after_cutoff"]}
                        for k, v in by_rule.items()},
            "by_rule_source_ts": cutoff_kst,
            "by_rule_source": "markets.UP.tracks (same file)",
            "note": "컷오프 04:00 확정 인지(confirm_ts <= cutoff) 기준. 전략별 값도 같은 파일·같은 창",
        },
        "after_cutoff": after,
        "event_basis": {
            "n": event_n,
            "n_with_portfolio": (event_n + pf_event) if (event_n is not None and pf_event is not None) else UNKNOWN,
            "portfolio_event_in_window": pf_event if pf_event is not None else UNKNOWN,
            "sum_pnl_pct": num(head.get("up_event_sum_pnl")),
            "mean_pnl_pct": num(head.get("up_event_mean_pnl", head.get("up_mean_pnl_window_event_basis"))),
            "wins": num(head.get("up_event_wins")),
            "label": "이벤트 시각 재구성(청산 시각 기준) — 04:00 확정 지표가 아니다",
        },
        "confirmed_metrics": {
            "aggregate": "UP 전체(GEN3+ZVOL) — n·sum·mean 이 같은 분모",
            "n": n_total if n_total is not None else UNKNOWN,
            "sum_pnl_pct": sum_total if sum_total is not None else UNKNOWN,
            "mean_pnl_pct": mean_total if mean_total is not None else UNKNOWN,
            "mean_basis": "sum_pnl_pct / n (GEN3+ZVOL, 소수 6자리)",
            "mean_source_mismatch": (mean_total is not None and mean_from_sum is not None
                                     and abs(mean_total - mean_from_sum) >= 1e-6),
            "wins": num(head.get("up_confirmed_wins")),
            "slot3_return_pct": num(head.get("up_confirmed_slot3_return")),
            "slot3_mdd_pct": num(head.get("up_confirmed_slot3_mdd")),
            "cost_basis": "왕복 비용 차감 후 · 같은 04:00 확정 기준",
        },
        "gen3_only": {
            "n": gen3.get("n", UNKNOWN),
            "sum_pnl_pct": gen3.get("sum_pnl_pct", UNKNOWN),
            "mean_pnl_pct": gen3.get("mean_pnl_pct", UNKNOWN),
            "source": gen3.get("source") or "markets.UP.tracks[UPBIT_GEN3]",
            "label": "GEN3 단독 — 전체와 분모가 다르다(합산 금지)",
        },
        "zvol_only": {
            "n": zvol.get("n", UNKNOWN),
            "sum_pnl_pct": zvol.get("sum_pnl_pct", UNKNOWN),
            "mean_pnl_pct": zvol.get("mean_pnl_pct", UNKNOWN),
            "source": zvol.get("source") or "markets.UP.tracks[UP_ZVOL_GATE]",
            "label": "ZVOL 단독 — 전체 확정분의 일부",
        },
        "by_strategy_confirmed": by_rule or UNKNOWN,
        "consistency": checks,
        "correction": {
            "issue": "86차 P0-1 — 04시 성과의 분모 불일치 + 날짜가 다른 전략별 원본 혼입",
            "before": P86_BEFORE_0720,
            "after": {"n": n_total, "sum_pnl_pct": sum_total, "mean_pnl_pct": mean_total,
                      "gen3_n": gen3.get("n"), "gen3_mean_pnl_pct": gen3.get("mean_pnl_pct"),
                      "zvol_n": zvol.get("n"), "zvol_mean_pnl_pct": zvol.get("mean_pnl_pct")},
            "headline_mean_source": "headline.up_confirmed_mean_pnl (생성기가 sum/n 로 직접 계산)",
        },
        "separation": {
            "historical_replay": {
                "p78_signals_in_window": num(shadow.get("signals_in_window")),
                "p78_status_LATE_RECOVERY": num((shadow.get("signals_by_status") or {}).get("LATE_RECOVERY")),
                "note": "재생·후관측 신호는 실시간 포착 실적으로 계상하지 않는다",
            },
            "research_shadow": {
                "exits_in_window": num(shadow.get("exits_in_window")),
                "exits_mean_net_after_cost": num(shadow.get("exits_mean_net_after_cost")),
            },
            "mock_portfolio": {
                "event_in_window": pf_event if pf_event is not None else UNKNOWN,
                "confirmed_by_cutoff": _int_or_unknown(port.get("confirmed_by_cutoff")),
                "confirm_unknown": pf_unknown if pf_unknown is not None else UNKNOWN,
                "note": "별도 모의 포트폴리오 장부 — 확정 인지 시각이 없는 건은 04:00 확정 성과에 넣지 않는다",
            },
            "live_recommendation_sent": {
                "messages_by_kind": deliv.get("messages_by_kind") or UNKNOWN,
                "messages_by_kind_total": (sum((deliv.get("messages_by_kind") or {}).values())
                                           if deliv.get("messages_by_kind") else UNKNOWN),
                "live_recommendation_in_window": _int_or_unknown(deliv.get("live_recommendation_in_window")),
                "checkup_in_window": _int_or_unknown(deliv.get("checkup_in_window")),
                "mock_flash_in_window": _int_or_unknown(deliv.get("mock_flash_in_window")),
                "periodic_report_in_window": _int_or_unknown(deliv.get("periodic_report_in_window")),
                "reference_rec_ids_in_window": len(deliv_window),
                "market_ledger_messages_in_window": _int_or_unknown(deliv.get("messages_in_window")),
                "messages_server_accepted": _int_or_unknown(deliv.get("server_accepted_in_window")),
                "ledger_linked_total": len(deliv_all),
                "live_recommendation_count": _int_or_unknown(
                    (deliv.get("live_recommendation_in_window")
                     if deliv.get("live_recommendation_in_window") is not None else 0)),
                "note": ("창 내 참조 rec_id 와 전체 원장 연결 건수를 분리한다. 참조는 점검·모의 체결/청산 "
                         "속보 경유이고 실전 추천 발송은 별도 집계. 시장 5개 원장 합계"
                         "(market_ledger_messages_in_window)와 04시 보고 원장까지 포함한 "
                         "messages_by_kind_total 은 경로 범위가 다르다"),
            },
        },
        "note": ("04시 성과는 과거 재생/연구 Shadow/운영 모의매매/실전 추천 발송을 분모·기간별로 분리한다. "
                 "확정 성과의 건수·합계·평균은 한 파일·한 컷오프의 같은 분모로만 계산한다."),
    }
    return out


def _live_rec_delivery():
    """실전 추천 발송 접수 — 정기 보고와 **분리**해 센다(91차 #19490 5항).

    원천은 `rec_daily_status.json`(발송 연결 액션이 매 회차 남기는 최신 상태)이다.
    `n_sent` 가 0이고 `live_enabled=false`·승인 0건이면 **실전 추천 접수 0건**이다(미측정이 아니라 0).
    """
    out = {"accepted": None, "source": UNKNOWN, "live_enabled": None, "approved_n": None,
           "n_sent_current_round": None, "markets": {}, "reason": UNKNOWN}
    p = REC_STATE / "rec_daily_status.json"
    d, reason = _load_json(p)
    if not isinstance(d, dict):
        out["reason"] = reason or "rec_daily_status.json 없음"
        return out
    sent = 0
    mk = {}
    for code, m in (d.get("markets") or {}).items():
        r = (m.get("round") or {})
        n = int(r.get("n_sent") or 0)
        sent += n
        mk[code] = {"n_sent": n, "n_eligible": int(r.get("n_eligible") or 0),
                    "status": m.get("category") or r.get("status")}
    out.update({"accepted": sent, "source": str(p.relative_to(WORKSPACE)),
                "at": d.get("at"), "live_enabled": d.get("live_enabled"),
                "approved_n": d.get("approved_n"), "n_sent_current_round": sent, "markets": mk,
                "reason": ("발송 잠금 · 전 시장 n_sent 0" if sent == 0 else "회차 n_sent 합계")})
    return out



def _section_daily_dev(published_at: str):
    """일일 개발 1건 요약 — **기존 산출물만 읽는다**(원천 DB 전수 조회 없음, #19680 4항).

    원천: `research/evaluation_summaries/daily_dev_latest.json` (04시 보고·게시가 같은 파일을 쓴다).
    """
    p = EVAL_DIR / "daily_dev_latest.json"
    d, reason = _load_json(p)
    if not isinstance(d, dict):
        return {"published_at": published_at, "source_ts": UNKNOWN,
                "reason": reason or "daily_dev_latest.json 없음 — 일일 개발 요약 미확인"}
    w = d.get("work") or {}
    _res = w.get("result") or {}
    _rp = _res.get("replay") or {}
    _fs = _res.get("forward_shadow") or {}
    _arms = _rp.get("arms") or {}
    return {
        "published_at": published_at,
        "source_ts": d.get("generated_at_kst") or UNKNOWN,
        "file": str(p.relative_to(WORKSPACE)),
        "task_id": d.get("task_id"),
        "work_id": w.get("work_id"), "date_kst": w.get("date_kst"), "market": w.get("market"),
        "goal": w.get("goal"), "started_kst": w.get("started_kst"), "finished_kst": w.get("finished_kst"),
        "code_version": w.get("code_version"), "data_period": w.get("data_period"),
        "evaluated_n": w.get("evaluated_n"), "evaluated_detail": w.get("evaluated_detail"),
        "comparators": w.get("comparators"), "not_run": w.get("not_run"),
        "verdict": w.get("verdict"),
        "blocked_reason": w.get("blocked_reason"), "next_task": w.get("next_task"),
        "evidence_paths": w.get("evidence_paths"),
        "previous_day": d.get("previous_day"),
        "labels": d.get("labels"),
        # 과잉 재생과 신규 Shadow 성숙을 나누어 작게 싱는다(전체 문서는 비공개).
        "replay": {"window": _rp.get("window"), "test_days": _rp.get("test"), "events": _rp.get("events"),
                   "A_POSTHOC": {k: (_arms.get("A_POSTHOC") or {}).get(k) for k in ("recall_pct", "captured", "mean_pnl_pct")},
                   "B_POSTHOC": {k: (_arms.get("B_POSTHOC") or {}).get(k) for k in ("recall_pct", "captured", "mean_pnl_pct", "new_capture_339")},
                   "gate": (_rp.get("gate") or {}).get("decision")},
        "forward_shadow": {k: _fs.get(k) for k in ("n_rows", "n_settled", "first_seen_at", "matured_pnl")},
        "db_scan": (d.get("publication") or {}).get("db_scan"),
    }



def _section_kr_recovery(published_at: str):
    """KR 스캔 복구 결과 — `kr_scan_recovery_latest.json` 이 있으면 요약, 없으면 `없음`(안전). (#19732 2항)

    파일이 없어도 게시를 깨지 않는다. 원천 DB 전수 조회는 하지 않는다(파일만 읽는다).
    """
    p = EVAL_DIR / "kr_scan_recovery_latest.json"
    if not p.exists():
        return {"published_at": published_at, "source_ts": UNKNOWN, "status": "없음",
                "file": str(p.relative_to(WORKSPACE)),
                "note": "복구 트랙 산출물이 아직 게시되지 않았다 — 다음 게시에서 자동으로 채워진다."}
    d, reason = _load_json(p)
    if not isinstance(d, dict):
        return {"published_at": published_at, "source_ts": UNKNOWN, "status": UNKNOWN,
                "file": str(p.relative_to(WORKSPACE)), "reason": reason}
    w = d.get("work") if isinstance(d.get("work"), dict) else d
    return {
        "published_at": published_at,
        "source_ts": d.get("generated_at_kst") or d.get("at") or UNKNOWN,
        "status": "있음", "file": str(p.relative_to(WORKSPACE)),
        "work_id": w.get("work_id"), "change_basis": w.get("change_basis"),
        "recovered": w.get("recovered"), "remaining_todo": w.get("remaining_todo"),
        "verdict": w.get("verdict"), "evaluated_n": w.get("evaluated_n"),
        "evidence_paths": w.get("evidence_paths"),
    }


def _section_report_delivery(published_at: str):
    """04시 종합 보고의 **발송 증거** — 예약 실행 · JSON 라벨 · Telegram API 수락을 대조한다(86차 P0-1).

    11-26 04시 보고 JSON 은 `meta.telegram = "발송 시도"` 로 남아 있었다. 그 라벨은 **발송 전에
    쓰인 사전 표기**이고, 실제 서버 접수는 `.daily/auto_report_sent_YYYYMMDD.json`(중복 가드
    마커)과 `.daily/auto_report_delivery.jsonl`(API 응답)에 있다. 이 절은 그 셋을 나란히 놓고
    같은 message_id 인지 확인한다. **재발송은 하지 않는다**(기존 회차 재발송 금지).
    """
    daily, dpath = _latest_daily_review()
    if daily is None:
        return {"published_at": published_at, "source_ts": UNKNOWN,
                "reason": "daily_review_YYYYMMDD.json 없음 또는 파싱 오류"}
    meta = daily.get("meta") or {}
    cutoff_kst = meta.get("cutoff_kst") or UNKNOWN
    datekey = str(cutoff_kst)[:10].replace("-", "") if cutoff_kst != UNKNOWN else None
    daily_dir = RESEARCH / ".daily"
    out = {
        "published_at": published_at,
        "source_ts": cutoff_kst,
        "scheduled_action": "🌅-매일-04시-종합-성과-리뷰-보고서",
        "json_label": meta.get("telegram") or UNKNOWN,
        "json_label_before_correction": meta.get("telegram_label_before") or UNKNOWN,
        "json_label_meaning": "생성 시점의 사전 표기 — 발송 결과가 아니다",
        "resend": {"performed": False, "rule": "기존 회차 재발송 금지(86차 지시)"},
        "terminal_received": "미측정",
        "user_read": "미측정",
    }
    if not datekey:
        out["reason"] = "meta.cutoff_kst 없음"
        return out

    # (1) 예약 실행 회차 — runs/{UTC stamp} 중 컷오프와 가장 가까운 1회
    run_info = {"status": UNKNOWN}
    try:
        runs_dir = SA / "🌅-매일-04시-종합-성과-리뷰-보고서" / "runs"
        cut_dt = datetime.strptime(str(cutoff_kst)[:16], "%Y-%m-%d %H:%M").replace(tzinfo=KST)
        best = None
        for d in sorted(runs_dir.iterdir()) if runs_dir.exists() else []:
            try:
                t = datetime.strptime(d.name, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
            except ValueError:
                continue
            delta = abs((t - cut_dt).total_seconds())
            if best is None or delta < best[0]:
                best = (delta, d, t)
        if best:
            delta, d, t = best
            run_info = {
                "status": "found",
                "dir": str(d.relative_to(WORKSPACE)),
                "run_at_kst": t.astimezone(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
                "delta_sec_from_cutoff": int(delta),
                "within_1h": delta <= 3600,
                "has_log": (d / "log.md").exists(),
            }
    except Exception as exc:  # noqa: BLE001
        run_info = {"status": UNKNOWN, "reason": type(exc).__name__}
    out["scheduled_run"] = run_info

    # (2) 중복 가드 마커
    marker_path = daily_dir / ("auto_report_sent_%s.json" % datekey)
    marker, m_reason = _load_json(marker_path)
    marker = marker or {}
    out["dup_guard_marker"] = {
        "file": str(marker_path.relative_to(WORKSPACE)),
        "status": "found" if marker else (m_reason or UNKNOWN),
        "date": marker.get("date"),
        # 2026-12-05 정정: 실제 마커 키는 cutoff_kst/sent_at_kst 이다.
        #   예전엔 cutoff/sent_at 을 읽어 둘 다 null 로 게시했다(값이 있는데 '없음'으로 보임).
        "cutoff": marker.get("cutoff_kst", marker.get("cutoff")),
        "sent_at": marker.get("sent_at_kst", marker.get("sent_at")),
        "message_id": marker.get("message_id"),
        "mode": marker.get("mode"),
        "mock": marker.get("mock"),
    }

    # (3) Telegram API 응답 원장 — 같은 태그·같은 message_id 행
    tag = "[04시 종합 보고 · %s]" % str(cutoff_kst)[:10]
    ledger = daily_dir / "auto_report_delivery.jsonl"
    row = None
    try:
        if ledger.exists():
            for ln in ledger.read_text(encoding="utf-8").splitlines():
                if not ln.strip():
                    continue
                try:
                    r = json.loads(ln)
                except Exception:
                    continue
                if tag in str(r.get("tag") or ""):
                    row = r
    except Exception as exc:  # noqa: BLE001
        out["telegram_api"] = {"status": UNKNOWN, "reason": type(exc).__name__}
    if row is not None:
        out["telegram_api"] = {
            "status": "found",
            "file": str(ledger.relative_to(WORKSPACE)),
            "tag": row.get("tag"), "api": row.get("api"),
            "ok": row.get("ok"), "http_status": row.get("http_status"),
            "message_id": row.get("message_id"), "sent_at": row.get("sent_at"),
            "text_sha256_16": (str(row.get("text_sha256"))[:16] if row.get("text_sha256") else UNKNOWN),
            "stages": row.get("stages") or {"server_accepted": bool(row.get("ok")),
                                            "terminal_received": "미측정",
                                            "user_read": "미측정"},
        }
    else:
        out.setdefault("telegram_api", {"status": "없음",
                                        "reason": "auto_report_delivery.jsonl 에 같은 태그 행 없음"})

    mid_marker = str(marker.get("message_id") or "")
    mid_api = str((out.get("telegram_api") or {}).get("message_id") or "")
    out["verdict"] = {
        "json_label": out["json_label"],
        "server_accepted": bool((out.get("telegram_api") or {}).get("ok")),
        "http_status": (out.get("telegram_api") or {}).get("http_status"),
        "message_id": mid_api or (mid_marker or UNKNOWN),
        "marker_message_id_matches_api": bool(mid_marker and mid_api and mid_marker == mid_api),
        "label_vs_evidence": ("JSON 라벨 '%s' · API 원장 ok=%s / HTTP %s / message_id=%s → 서버 접수%s. "
                              "단말 수신·열람은 미측정. 날짜 일치 여부는 아래 date_check" % (
                                  out["json_label"],
                                  (out.get("telegram_api") or {}).get("ok"),
                                  (out.get("telegram_api") or {}).get("http_status"),
                                  mid_api or UNKNOWN,
                                  "확인" if bool((out.get("telegram_api") or {}).get("ok")) else "미확인")),
        "resent": False,
    }
    out["note"] = (
        "04시 보고 발송은 3단계로 본다: ① 서버 접수(API ok+message_id) ② 단말 수신(미측정) "
        "③ 사용자 열람(미측정). 이 회차의 ①은 "
        + ("API 원장 행으로 확인됨" if bool((out.get("telegram_api") or {}).get("ok")) else
           ("부분 확인 — 중복 가드 마커에 message_id=%s 기록은 있으나 API 원장 행은 없음" % mid_marker
            if mid_marker else "미확인 — API 원장 행도 마커 message_id 도 없다"))
        + ". 재발송은 하지 않았다.")

    # ── 91차 #19490 5항: 날짜 정합·접수 분리 ────────────────────────────────
    out["report_file"] = str(dpath.relative_to(WORKSPACE)) if dpath else UNKNOWN
    out["report_date"] = str(cutoff_kst)[:10]
    out["generated_at_kst"] = meta.get("generated_at_kst") or UNKNOWN
    _mk_date = str((out.get("dup_guard_marker") or {}).get("date") or "")
    _mk_norm = ("%s-%s-%s" % (_mk_date[:4], _mk_date[4:6], _mk_date[6:8])) if len(_mk_date) == 8 else _mk_date
    _api_sent = str(((out.get("telegram_api") or {}).get("sent_at")) or "")
    _api_date = _api_sent[:10]
    _marker_ok = bool(_mk_norm) and _mk_norm == out["report_date"]
    _api_ok = bool(_api_date) and _api_date == out["report_date"]
    out["date_check"] = {
        "report_date": out["report_date"], "cutoff_kst": cutoff_kst,
        "generated_at_kst": out["generated_at_kst"],
        "marker_date": _mk_norm or UNKNOWN, "api_sent_at": _api_sent or UNKNOWN,
        "marker_date_matches_report": _marker_ok, "api_date_matches_report": _api_ok,
        "evidence_date_match": bool(_marker_ok and _api_ok),
        "rule": "게시는 날짜가 맞는 증빙만 쓴다 — 날짜가 어긋나면 이전 회차 증빙을 그대로 두지 않고 미확인으로 내린다",
    }
    _periodic_ok = bool((out.get("telegram_api") or {}).get("ok")) and _api_ok and _marker_ok
    _live = _live_rec_delivery()
    out["acceptance_split"] = {
        "periodic_report": {"accepted": 1 if _periodic_ok else 0,
                            "message_id": ((out.get("telegram_api") or {}).get("message_id")),
                            "basis": "telegram_api ok + 날짜 일치(정기 04시 보고)"},
        "live_recommendation": _live,
        "rule": "정기 보고 접수와 실전 추천 접수를 하나의 수로 합치지 않는다",
        "terminal_received": "미확인", "user_read": "미확인",
    }
    out["verdict"]["evidence_date_match"] = out["date_check"]["evidence_date_match"]
    out["verdict"]["periodic_report_accepted"] = out["acceptance_split"]["periodic_report"]["accepted"]
    out["verdict"]["live_recommendation_accepted"] = _live.get("accepted")
    return out


def _section_precomputed(published_at: str):
    c, c_reason = _load_json(EVAL_DIR / "gpt_85th_track_c_20261125.json")
    d, d_reason = _load_json(EVAL_DIR / "gpt_85th_track_d_20261125.json")
    e, _ = _load_json(EVAL_DIR / "gpt_85th_track_e_20261125.json")

    out = {"published_at": published_at,
           "source_ts": {"track_c": (c or {}).get("generated_at") or UNKNOWN,
                         "track_d": (d or {}).get("generated_kst") or UNKNOWN,
                         "track_e": ((e or {}).get("meta") or {}).get("generated_at") or UNKNOWN}}
    # 1) 급등 미포착 원인 분류 — 트랙D layer2.capture 는 이미 계산된 값이다.
    cap = ((d or {}).get("layer2") or {}).get("capture") or {}
    if cap:
        arms = {}
        for arm, blk in cap.items():
            if not isinstance(blk, dict):
                continue
            arms[arm] = {"total": blk.get("total"), "counts": blk.get("counts")}
        out["surge_miss_attribution"] = {
            "source_ts": ((d or {}).get("layer2") or {}).get("generated_kst") or UNKNOWN,
            "scope": ("UP 단일 시장 · 레이어2 %s일(사건 %s건) 기준. 82일 전체 사건 %s건은 트랙D 본표."
                      % (((d or {}).get("data") or {}).get("layer2_days", UNKNOWN),
                         ((d or {}).get("layer2") or {}).get("n_events", UNKNOWN),
                         ((d or {}).get("data") or {}).get("events_unique", UNKNOWN))),
            "classes": ["탐지실패", "수집중단", "수신지연", "발송지연", "예산탈락", "체결불가", "포착"],
            "arms": arms,
            "caveat": "미포착 원인은 UP 단일 시장 표본이다. KR·US 분해는 미산출.",
        }
    else:
        out["surge_miss_attribution"] = {"source_ts": UNKNOWN,
                                         "reason": d_reason or "트랙D layer2.capture 없음"}

    # 2) CUSUM A/B — **세 계층을 구분**해 싣는다(#17243 3항).
    #    ① 과거 시간순 OOS(공식 1분봉) ② 실수신 영수증 재생(Layer2) ③ 신규 Shadow
    KEEP = ("n_sent", "n_fills", "mean_net", "portfolio_return_pct", "realized_mdd_pct")
    ARM_LABEL = {"A_gen3": "GEN3 단독(A)", "B_gen3_cusum": "GEN3+CUSUM 전조(B)",
                 "D_cusum_only": "CUSUM 단독(D)", "B_add_gen3+cusum": "A+B 가산(예산 2배)"}
    d_ts = (d or {}).get("generated_kst") or UNKNOWN

    def _arms(block):
        got = {}
        for k, v in (block or {}).items():
            if not isinstance(v, dict) or v.get("n_sent") is None:
                continue
            got[k] = dict({kk: v.get(kk) for kk in KEEP}, label=ARM_LABEL.get(k, k))
        return got

    ab = ((d or {}).get("ab") or {}).get("arms") or {}
    l2 = (d or {}).get("layer2") or {}
    l2_arms = _arms(l2.get("arms"))
    d_data = (d or {}).get("data") or {}
    l2_ts = l2.get("generated_kst") or d_ts
    strata = {}
    if ab:
        strata["historical_oos_90d"] = {
            "label": "과거 시간순 OOS — 공식 1분봉 %s일 중 fold %s일" % (
                d_data.get("up_official_days", UNKNOWN),
                ((((d or {}).get("ab") or {}).get("folds") or {}).get("ALL") or [None, None, UNKNOWN])[2]),
            "source_ts": d_ts,
            "basis": "시간순 fold(F1~F3) · 사전 고정 규칙 · 왕복 비용 차감",
            "folds": (d or {}).get("ab", {}).get("folds"),
            "arms": _arms(ab),
        }
    else:
        strata["historical_oos_90d"] = {"label": "과거 시간순 OOS", "source_ts": UNKNOWN,
                                        "reason": d_reason or "트랙D ab.arms 없음"}
    if l2_arms:
        strata["receipt_replay_layer2"] = {
            "label": "실수신 영수증 재생(Layer2) — %s일" % d_data.get("layer2_days", UNKNOWN),
            "source_ts": l2_ts,
            "basis": "실제 bar_receipts 수신시각으로 재생(백필·후관측 제외 판정용)",
            "n_alerts": l2.get("n_alerts"),
            "n_events": l2.get("n_events"),
            "recv_confirm": l2.get("recv_confirm"),
            "arms": l2_arms,
        }
    else:
        strata["receipt_replay_layer2"] = {"label": "실수신 영수증 재생(Layer2)", "source_ts": UNKNOWN,
                                           "reason": "트랙D layer2.arms 없음"}
    # 신규 Shadow — CUSUM 은 두 계층 모두 음수라 등록하지 않았다(사실만 적는다).
    neg = all((v.get("mean_net") is not None and v["mean_net"] < 0)
              for blk in (strata.get("historical_oos_90d", {}).get("arms") or {},
                          strata.get("receipt_replay_layer2", {}).get("arms") or {})
              for v in blk.values() if isinstance(v, dict))
    strata["live_shadow"] = {
        "label": "신규 Shadow",
        "status": "미실행",
        "reason": ("CUSUM 계열은 과거 OOS·수신 재생 두 계층에서 비용 차감 후 모두 음수라 "
                   "신규 Shadow 를 등록하지 않았다" if neg else "신규 Shadow 등록 기록 없음"),
        "source_ts": d_ts if ab else UNKNOWN,
    }
    out["cusum_ab"] = {
        "design": "GEN3 단독(A) vs GEN3+CUSUM(B) vs CUSUM 단독(D) — 계층별 동일 표본·예산·비용",
        "source_ts": d_ts,
        "strata": strata,
        "verdict": "비용 차감 후 어느 계층에서도 플러스 팔 없음 — 승격·Shadow 등록 없음",
        "note": "과거 OOS 결과를 실시간 성과로 쓰지 않는다. Layer2 는 재생이며 신규 Shadow 와 다르다.",
    }

    # 3) 트랙C 3시장 발송 자격 판정(이미 계산된 값).
    elig = ((c or {}).get("headline") or {}).get("eligibility")
    if elig:
        out["market_eligibility"] = {
            "source_ts": (c or {}).get("generated_at") or UNKNOWN,
            "verdict": elig,
            "note": "검증을 통과한 시장이 없어 실전 추천 발송 0건(설계대로 잠김).",
        }
    else:
        out["market_eligibility"] = {"source_ts": UNKNOWN, "reason": c_reason or "트랙C eligibility 없음"}

    # 4) 실패 6분류·놓친 급등 누계(트랙E) — 집계만.
    f6 = (e or {}).get("failure_6class") or {}
    if f6:
        out["failure_6class"] = {
            "source_ts": ((e or {}).get("meta") or {}).get("generated_at") or UNKNOWN,
            "counts": f6.get("counts"), "realtime_total": f6.get("realtime_total"),
            "backfill_total": f6.get("backfill_total"),
            "note": "백필은 재학습 입력으로만 쓰고 실시간 실적에 소급 계상하지 않는다.",
        }
    else:
        out["failure_6class"] = {"source_ts": UNKNOWN, "reason": "트랙E 요약 없음"}
    return out


def _section_pending_followup():
    items = [
        "급등 미포착 원인 5분류의 KR·US 분해(현재 UP 단일 표본) — 새 계산 필요",
        "예측 상승폭·도달시간·목표별 확률의 판단시점 저장값 축적 — 원장 필드 없음(미측정)",
        "실전 추천 발송 자격 통과 시장 0 — 게이트 11조건 중 미충족 사유의 시장별 잔여 표본 수",
        "계정 크레딧 차감 실측 — 앱 화면 전용이라 Python 에서 미확인",
        "3시장 원장 대조: 매 회차 자동 비교는 신호/청산 합계만 — 거래 ID 단위 잔차는 별도 점검",
        "04시 보고 생성기 headline 정정은 86차에 반영(생성기가 sum/n 로 계산 · 감사는 같은 파일만 읽음) — 다음 04시 회차에서 라이브 재확인 필요",
        "트랙A 보고서의 UP 복구 '34분(1,992봉)' 은 원 조회 조건이 파일로 남지 않아 재현 불가 — 조회 스크립트를 남기는 규칙 필요",
        "CUSUM 신규 Shadow 는 미등록(두 계층 모두 음수) — 등록하려면 사전 고정 규칙과 표본이 더 필요",
    ]
    return {"published_at": _now_kst(), "items": items,
            "note": "이 회차에 새로 계산하지 않은 항목만 남긴다. 값이 이미 있으면 위 precomputed 에 실린다."}


# ─────────────────────────────────────────────── 공개 진입점
def build(status: dict | None = None, budget_s: float = 2.5) -> dict:
    """`audit` 블록을 만든다. **절대 예외를 던지지 않는다.**"""
    t0 = time.perf_counter()
    published_at = _now_kst()
    block = {
        "schema_version": "audit/1.1-p86",
        "published_at": published_at,
        "note": ("공개 집계·상태·사유만 싣는다. 미발송 후보 종목명·가격, 전략 설정, "
                 "토큰·채팅 ID, 원장 원본은 내부 보존."),
        "build": {},
    }
    sections = (
        # 2026-12-05: 무거운 절(rec_live.db 질의·목록 JSON 파싱)을 뒤로 미룬다.
        #   예산이 모자라면 '가벼운 정적 절'이 아니라 무거운 절이 미확인이 돼야 한다
        #   (15:49 예산 초과 때 daily_dev·kr_scan_recovery·precomputed 만 빠졌다).
        ("usage_accounting", lambda: _section_usage(status, published_at)),
        ("daily_dev", lambda: _section_daily_dev(published_at)),
        ("kr_scan_recovery", lambda: _section_kr_recovery(published_at)),
        ("precomputed", lambda: _section_precomputed(published_at)),
        ("performance_0400", lambda: _section_performance(published_at)),
        ("report_delivery", lambda: _section_report_delivery(published_at)),
        ("collection", lambda: _section_collection(status, published_at)),
        ("recommendation_judgement", lambda: _section_recommendation(published_at)),
    )
    report = {}
    remaining = lambda: budget_s - (time.perf_counter() - t0)  # noqa: E731
    for name, fn in sections:
        if remaining() <= 0:
            block[name] = {"published_at": published_at, "source_ts": UNKNOWN,
                           "reason": "시간 예산(%.1fs) 초과 — 이번 회차 미확인" % budget_s}
            report[name] = {"status": "unconfirmed", "reason": "budget"}
            continue
        try:
            block[name] = fn()
            report[name] = {"status": "ok"}
        except Exception as exc:  # noqa: BLE001 — 오류 격리
            block[name] = {"published_at": published_at, "source_ts": UNKNOWN,
                           "reason": "절 생성 오류(%s)" % type(exc).__name__}
            report[name] = {"status": "unconfirmed", "reason": type(exc).__name__}
    try:
        block.setdefault("pending_followup", _section_pending_followup())
    except Exception:
        block["pending_followup"] = {"items": [UNKNOWN], "reason": "생성 오류"}
    elapsed_ms = int((time.perf_counter() - t0) * 1000)
    block["build"] = {"elapsed_ms": elapsed_ms, "budget_ms": int(budget_s * 1000),
                      "sections": report,
                      "over_budget": elapsed_ms > budget_s * 1000}
    return block


def main() -> int:
    import sys
    sys.path.insert(0, str(RESEARCH))
    os.environ.setdefault("DASH_STATE_DIR", str(PUSH_STATE))
    status = None
    try:
        import export_dashboard_json as E
        status = E.build_status()
    except Exception as exc:  # noqa: BLE001
        print("status_unavailable:%s" % type(exc).__name__)
    blk = build(status)
    print(json.dumps(blk, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
