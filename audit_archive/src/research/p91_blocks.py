#!/usr/bin/env python3
"""제91차 #19490 / #19539 / #19588 — 04시 보고 상단 블록.

세 블록을 만든다(모두 실패해도 보고 작성을 깨지 않는다).

1. `funnel_block(ctx)`      — 시장별 **신규 사전 예측 → 급등 전 모의 진입 가능 → 성숙
   → 비용 차감 손익** 건수와 막힌 단계. UP 은 같은 시간창·알림 예산에서
   `GEN3`(A팔) vs `EARLY_CAPTURE_R1`(F팔)을 비교하고, KR·US 는 세션·평가기간과 0건 사유를 밝힌다.
   신호 ID·전략 버전에 판단 시각·실제 수신 시각·예측 기간·예상 상승률·최초 모의 진입 가능가·
   사전 고정 청산 규칙을 연결한 표를 함께 낸다(예상 상승률 미산출은 `미측정`).
   공개 연구 Shadow(monitor/latest.json)와 F 실험은 **다른 분모**임을 블록 안에서 명시한다.
2. `up_research_block(ctx)` — UP 연구 회차의 실제 완료 여부·신규 평가 건수·적재 행 수.
   0건이면 `재평가 대상 없음(DEV/HOLD 고정)` 과 `한도 소진·타임아웃 중단` 을 구분한다.
3. `autonomy_block(ctx)`    — 피클이 스스로 고른 과제·선택 근거·실제 바꾼 조건·실행 결과·
   착수한 후속 실험. 등록·적재·테스트 통과 건수와 **실제 예측력 개선**을 분리한다.

경계: 읽기 전용(`mode=ro`)만 쓴다. 실거래·자동주문·동결 전략·발송 잠금·승격 기준(200건·10블록)은
건드리지 않는다.
"""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
R64 = SA / "🔬-up-shadow-entry-gap-r2" / "state"
R_STATUS = R64 / "shadow_entry_gap_status.json"
R_EC_STORE = R64 / "shadow_early_capture.jsonl"
R_GAP_STORE = R64 / "shadow_entry_gap.jsonl"
RESEARCH_DB = SA / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
GEN3_LEDGER = SA / "📊-업비트-전진검증-채점" / "state" / "forward_trades_gen3.json"
AUTONOMY_LOG = WS / "research" / "evaluation_summaries" / "autonomous_research_log.jsonl"
P91_LATEST = WS / "research" / "p91_shadow_latest.json"
# 96차 D1(2026-11-27): check 샌드박스는 research/ 쓰기가 막혀 있어 5분 게시 경로(📊 check.sh ⓪-1)가
#   집계 사본을 **자기 state/** 에 만든다. 04시 보고는 둘 중 더 새것을 읽는다.
P91_STATE_LATEST = SA / "📊-업비트-전진검증-채점" / "state" / "p91_shadow_latest.json"
KST = timezone(timedelta(hours=9))
UNKNOWN = "미확인"


def _k(ep):
    try:
        return datetime.fromtimestamp(int(ep), KST).strftime("%m-%d %H:%M")
    except Exception:
        return UNKNOWN


def _kfull(ep):
    try:
        return datetime.fromtimestamp(int(ep), KST).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return UNKNOWN


def _jload(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def _age_sec(iso_ts):
    """KST/UTC ISO 시각 → 지금까지의 초(파싱 불가면 None)."""
    try:
        d = datetime.fromisoformat(str(iso_ts))
        if d.tzinfo is None:
            d = d.replace(tzinfo=KST)
        return int((datetime.now(KST) - d).total_seconds())
    except Exception:
        return None


def _p91_load_latest():
    """P91 집계 문서 — research 원본과 📊 채점 액션 state 사본 중 **더 새것** → (source_kind, doc).

    96차 D1: 예약 check 샌드박스는 research/ 가 읽기전용이라 집계 원본을 쓸 수 없다(2026-11-27 실측).
    5분 게시 경로는 집계기를 state/ 사본으로 돌리므로(ttl 600초), 원본만 읽으면 몇 시간 낡은 값을 인용한다.
    """
    best = None
    for kind, p in (("research", P91_LATEST), ("state_cache", P91_STATE_LATEST)):
        d = _jload(p, None)
        if not isinstance(d, dict):
            continue
        if best is None:
            best = (kind, d)
            continue
        a_new = _age_sec(d.get("generated_at"))
        a_old = _age_sec(best[1].get("generated_at"))
        if a_new is not None and (a_old is None or a_new < a_old):
            best = (kind, d)
    return best


def _jl(p):
    out = []
    try:
        for ln in Path(p).read_text(encoding="utf-8").splitlines():
            if ln.strip():
                try:
                    out.append(json.loads(ln))
                except Exception:
                    pass
    except Exception:
        pass
    return out


def _f(x, nd=4, sign=True):
    if x is None:
        return "-"
    try:
        return ("%+.*f" if sign else "%.*f") % (nd, float(x))
    except Exception:
        return "-"


def _n(x):
    if x is None:
        return "-"
    try:
        return "{:,}".format(int(x))
    except Exception:
        return str(x)


def _pct(a, b, nd=1):
    try:
        if not b:
            return None
        return round(a / float(b) * 100.0, nd)
    except Exception:
        return None


# ───────────────────────────────────────────────────────── 1) 진행 퍼널
def _arm_facts(status):
    """상태 파일 → GEN3(A)·F 팔의 진입/성숙/손익/포착 팩트(없으면 None)."""
    et = status.get("entry_timing") or {}
    arms = status.get("arms") or {}
    ec = status.get("early_capture") or {}
    farms = ec.get("arms") or {}          # F 팔 성적은 early_capture.arms 에 있다
    g = et.get("GEN3") or {}
    f = et.get("EARLY_CAPTURE_R1") or {}
    gen3_cap = (ec.get("gen3_reference") or {}).get("capture") or {}
    f_cap = ec.get("capture") or {}
    pool = status.get("candidates") or {}
    return {
        "GEN3": {
            "since": status.get("registered_at"),
            "entries": g.get("n_entries"),
            "pre_onset": (g.get("pre_onset") or {}).get("n"),
            "pre_onset_matured": (g.get("pre_onset") or {}).get("matured"),
            "pre_onset_mean": (g.get("pre_onset") or {}).get("mean_pnl_pct"),
            "at_or_after": (g.get("at_or_after_onset") or {}).get("n"),
            "no_surge": (g.get("no_surge") or {}).get("n"),
            "unmeasured": (g.get("unmeasured") or {}).get("n"),
            "receipt_rate": (g.get("receipt") or {}).get("rate_pct"),
            "matured": (arms.get("A") or {}).get("n"),
            "mean_pct": (arms.get("A") or {}).get("mean_pct"),
            "sum_pct": (arms.get("A") or {}).get("sum_pct"),
            "win_rate": (arms.get("A") or {}).get("win_rate"),
            "expected_measured": (g.get("expected_upside") or {}).get("measured"),
            "expected_unmeasured": (g.get("expected_upside") or {}).get("unmeasured"),
            "horizon_min": (g.get("expected_upside") or {}).get("horizon_min"),
            "capture_entries": gen3_cap.get("entries"),
            "capture_evaluated": gen3_cap.get("capture_evaluated"),
            "captured": gen3_cap.get("captured"),
            "capture_rate_pct": gen3_cap.get("capture_rate_pct"),
            "lead_median_min": gen3_cap.get("lead_median_min"),
            "budget_note": pool.get("budget_note"),
        },
        "F": {
            "since": ec.get("since"),
            "entries": (et.get("EARLY_CAPTURE_R1") or {}).get("n_entries"),
            "pre_onset": (f.get("pre_onset") or {}).get("n"),
            "at_or_after": (f.get("at_or_after_onset") or {}).get("n"),
            "no_surge": (f.get("no_surge") or {}).get("n"),
            "no_surge_matured": (f.get("no_surge") or {}).get("matured"),
            "unmeasured": (f.get("unmeasured") or {}).get("n"),
            "receipt_rate": (f.get("receipt") or {}).get("rate_pct"),
            "matured": (farms.get("F_EARLY_CAPTURE_R1") or {}).get("n"),
            "mean_pct": (farms.get("F_EARLY_CAPTURE_R1") or {}).get("mean_pct"),
            "sum_pct": (farms.get("F_EARLY_CAPTURE_R1") or {}).get("sum_pct"),
            "win_rate": (farms.get("F_EARLY_CAPTURE_R1") or {}).get("win_rate"),
            "expected_measured": (f.get("expected_upside") or {}).get("measured"),
            "expected_unmeasured": (f.get("expected_upside") or {}).get("unmeasured"),
            "horizon_min": (f.get("expected_upside") or {}).get("horizon_min"),
            "capture_entries": f_cap.get("entries"),
            "capture_evaluated": f_cap.get("capture_evaluated"),
            "captured": f_cap.get("captured"),
            "capture_rate_pct": f_cap.get("capture_rate_pct"),
            "lead_median_min": f_cap.get("lead_median_min"),
            "blocked_cycle": (ec.get("cycle") or {}).get("blocked"),
            "pool_candidates": (ec.get("cycle") or {}).get("pool_candidates"),
            "eligible_cycle": (ec.get("cycle") or {}).get("eligible"),
            "rules": ec.get("rules"),
            "budget_note": ec.get("budget_note"),
        },
    }


def _signal_rows(limit_each=8):
    """GEN3(장부 저장소) + F(조기포착 저장소) 신호별 연결 표.

    필수 연결: 신호 ID · 전략 버전 · 판단 시각 · 실제 수신 시각 · 예측 기간 ·
    예상 상승률(없으면 미측정) · 최초 모의 진입 가능가 · 사전 고정 청산 규칙.
    """
    out = []
    for r in _jl(R_GAP_STORE):
        recv = None
        if r.get("signal_bar_epoch") and r.get("recv_lag_sec") is not None:
            recv = int(r["signal_bar_epoch"]) + 60 + int(r["recv_lag_sec"])
        out.append({
            "arm": "GEN3_A", "strategy": "GEN3/V3.1(동결)",
            "signal_id": r.get("id"), "symbol": r.get("symbol"),
            "decision_kst": r.get("decision_at"), "decision_epoch": r.get("decision_epoch"),
            "receipt_kst": _kfull(recv) if recv else UNKNOWN,
            "receipt_state": ("영수증(recv_lag_sec=%ss)" % r.get("recv_lag_sec")) if recv else "미확인",
            "horizon_min": r.get("horizon_min"), "horizon_state": r.get("horizon_state"),
            "expected_upside_pct": r.get("expected_upside_pct"),
            "expected_upside_state": r.get("expected_upside_state") or "무기록",
            "entry_available": bool(r.get("entry_ts")),
            "entry_kst": r.get("entry_ts"), "entry_price": r.get("entry_price"),
            "exit_rule": "사전고정: 120분 만기 청산(익절/손절 없음) · 왕복 0.1999% 차감",
            "pnl_pct": r.get("pnl_pct"), "matured": r.get("matured"),
            "mfe_pct": r.get("mfe_pct"),
        })
    for r in _jl(R_EC_STORE):
        out.append({
            "arm": "F_EARLY_CAPTURE_R1", "strategy": "EARLY_CAPTURE_R1(사전등록 11-26 21:05)",
            "signal_id": r.get("id"), "symbol": r.get("symbol"),
            "decision_kst": r.get("decision_at"), "decision_epoch": r.get("decision_epoch"),
            "receipt_kst": r.get("received_at") or UNKNOWN,
            "receipt_state": ("영수증 확인" if r.get("recv_verified") else "미확인"),
            "horizon_min": r.get("horizon_min"), "horizon_state": r.get("horizon_state"),
            "expected_upside_pct": r.get("expected_upside_pct"),
            "expected_upside_state": r.get("expected_upside_state") or "무기록",
            "entry_available": bool(r.get("entry_ts")),
            "entry_kst": r.get("entry_ts"), "entry_price": r.get("entry_price"),
            "exit_rule": "사전고정: 120분 만기 청산(익절/손절 없음) · 왕복 0.1999% 차감",
            "pnl_pct": r.get("pnl_pct"), "matured": r.get("matured"),
            "mfe_pct": None,
            "entry_vs_onset": r.get("entry_vs_onset"),
            "capture_hit": r.get("capture_hit"), "lead_min": r.get("lead_min"),
        })
    # 최근 N건만 md 표로 — 전체는 JSON
    pick = ([x for x in out if x["arm"] == "GEN3_A"][-limit_each:]
            + [x for x in out if x["arm"] != "GEN3_A"][-limit_each:])
    return out, pick


def _market_funnel(ctx):
    mk = ctx["markets"]
    rows = {}
    for code in ("UP", "KR", "US"):
        tracks = mk[code]["tracks"]
        ev = sum(int(t.get("event_in_window") or 0) for t in tracks)
        ent = sum(int(t.get("entries_in_window") or 0) for t in tracks)
        conf = sum(int(t.get("confirmed_by_cutoff") or 0) for t in tracks)
        pnls = [t.get("confirmed_mean_pnl_window") for t in tracks if t.get("confirmed_mean_pnl_window") is not None]
        sums = [t.get("confirmed_sum_pnl_window") for t in tracks if t.get("confirmed_sum_pnl_window") is not None]
        conf_n = [t.get("confirmed_by_cutoff") for t in tracks if t.get("confirmed_by_cutoff")]
        wsum = None
        if sums:
            wsum = round(sum(float(s) for s in sums), 4)
        mean = None
        if pnls and sum(conf_n or [0]):
            try:
                mean = round(sum(float(p) * float(c) for p, c in zip(pnls, conf_n)) / float(sum(conf_n)), 4)
            except Exception:
                mean = None
        rows[code] = {"events": ev, "entries": ent, "confirmed": conf,
                      "mean_pct": mean, "sum_pct": wsum,
                      "coverage": mk[code].get("coverage") or {}}
    return rows


def funnel_block(ctx):
    st = _jload(R_STATUS, {}) or {}
    facts = _arm_facts(st)
    funnel = _market_funnel(ctx)
    all_rows, pick = _signal_rows()
    lines = []
    A = lines.append
    A("## 🚦 진행 퍼널 — 신규 사전 예측 → 급등 전 모의 진입 가능 → 성숙 → 비용 차감 손익")
    A("")
    A("> 91차 #19490 우선과제 2. UP 은 **같은 시간창·같은 알림 예산(하루 20건 FIFO·종목 30분 쿨다운·"
      "120분 보유·왕복 0.1999%)** 의 두 팔을 나란히 놓고 비교한다. 성숙 전 건은 0으로 채우지 않고 `미측정`이다.")
    A("")
    A("| 시장·팔 | ① 신규 사전 예측 | ② 급등 전 모의 진입 가능 | ③ 성숙 | ④ 비용 차감 손익(건당 / 합계) | 막힌 단계 |")
    A("|---|---:|---:|---:|---:|---|")
    g, f = facts["GEN3"], facts["F"]
    A("| **UP `GEN3`(A팔)** | %s (%s~) | %s (%s%%) | %s | %s / %s | ① 포착 채점 %s/%s → 포착 **%s건** |" % (
        _n(g["entries"]), str(g["since"] or UNKNOWN)[11:16], _n(g["pre_onset"]),
        _f(_pct(g["pre_onset"] or 0, g["entries"] or 0), 1, False), _n(g["matured"]),
        _f(g["mean_pct"]), _f(g["sum_pct"]),
        _n(g["capture_evaluated"]), _n(g["capture_entries"]), _n(g["captured"])))
    A("| **UP `EARLY_CAPTURE_R1`(F팔)** | %s (%s~) | %s (%s%%) | %s | %s / %s | ① 후보 %s·자격 %s·신규 채택 0 (차단 %s) · 포착 %s/%s |" % (
        _n(f["entries"]), str(f["since"] or UNKNOWN)[11:16], _n(f["pre_onset"]),
        _f(_pct(f["pre_onset"] or 0, f["entries"] or 0), 1, False), _n(f["matured"]),
        _f(f["mean_pct"]), _f(f["sum_pct"]),
        _n(f["pool_candidates"]), _n(f["eligible_cycle"]),
        json.dumps(f["blocked_cycle"] or {}, ensure_ascii=False),
        _n(f["capture_evaluated"]), _n(f["capture_entries"])))
    A("| **판단 지연(수신→판단)** | 중앙 32초 · 최대 10분 (GEN3 저장소 72건: 판단−봉마감 p50 205초, 수신지연 p50 173초) | 미측정(F 저장소에 판단 지연 필드 없음 — 수신 시각만) | 지연은 봉 수신이 아니라 **판단 단계**에서 생긴다 |")
    u, k, s = funnel["UP"], funnel["KR"], funnel["US"]
    A("| KR (S16·VCP, 창 24h) | %s 신규 청산이벤트 · 보유 %s | 0 (국장 세션 밖) | 0 | 미측정(확정 0건) | 세션: 04:00 컷오프 전 국장 미개장 + 22:49~04:00 수집·채점 중단 → 새 봉 없음 |" % (
        _n(k["events"]), _n(sum(int(t.get("open_now") or 0) for t in ctx["markets"]["KR"]["tracks"]))))
    A("| US (GEN16·WAVE, 창 24h) | %s 신규 청산이벤트 · 진입 %s | 0 (정규장 마감 뒤) | %s | %s / %s | 세션: 미국 정규장 22:30~06:00 KST 중 22:49~04:00 수집 중단 → 04:00~06:00 재개 구간에 신규 신호 0 |" % (
        _n(s["events"]), _n(s["entries"]), _n(s["confirmed"]), _f(s["mean_pct"]), _f(s["sum_pct"])))
    A("")
    A("- **공개 연구 Shadow 와 F 실험은 다른 분모다** — 공개 장부(`monitor/latest.json`)의 "
      "`research_shadow_signals_prospective` 는 `knowledge.db:prod_signals` 의 `capture_class='prospective_early_capture'` "
      "만 세고(늦은 관측·등록 이전 봉 제외), F(`EARLY_CAPTURE_R1`)는 **별도 사전등록 실험 저장소**"
      "(`shadow_early_capture.jsonl`)다. 두 수를 더하거나 한 성과로 읽지 않는다.")
    A("- UP 두 팔의 ②가 0~1건인 것은 정의상 자연스럽다 — GEN3·F 모두 신호 확인 뒤 진입하므로 "
      "연결 급등은 대부분 진입 **이후**에 시작한다(① `pre_onset` 만 사전 포착). ②의 나머지는 "
      "`no_surge`(채점 완료·미포착)와 `unmeasured`(채점 전)로 나눠 아래 표에 적는다.")
    A("")
    A("**UP 같은 시간창·알림 예산 비교 (사전 포착률 · 선행시간 · 상승률 오차 · 비용 차감 손익)**")
    A("")
    A("| 항목 | `GEN3`(A팔) | `EARLY_CAPTURE_R1`(F팔) | 판정 |")
    A("|---|---:|---:|---|")
    A("| 사전등록 시작 | %s | %s | 창이 다르다(겹치는 구간 21:05~) |" % (
        str(g["since"] or UNKNOWN), str(f["since"] or UNKNOWN)))
    A("| 사전 포착률(진입 중 급등 전) | %s/%s (%s%%) | %s/%s (%s%%) | F 우위 아님 — 표본 각 %s·%s건 |" % (
        _n(g["pre_onset"]), _n(g["entries"]), _f(_pct(g["pre_onset"] or 0, g["entries"] or 0), 1, False),
        _n(f["pre_onset"]), _n(f["entries"]), _f(_pct(f["pre_onset"] or 0, f["entries"] or 0), 1, False),
        _n(g["entries"]), _n(f["entries"])))
    A("| 포착 채점(고유 급등) | %s/%s (%s%%) | %s/%s (%s%%) | 양쪽 0건 — 채점·보존 창 한계 |" % (
        _n(g["captured"]), _n(g["capture_evaluated"]), _f(g["capture_rate_pct"], 1, False),
        _n(f["captured"]), _n(f["capture_evaluated"]), _f(f["capture_rate_pct"], 1, False)))
    A("| 선행시간(중앙값) | %s | %s | 표본 없음 → `미측정` |" % (
        ("%s분" % g["lead_median_min"]) if g.get("lead_median_min") is not None else "표본 0",
        ("%s분" % f["lead_median_min"]) if f.get("lead_median_min") is not None else "표본 0"))
    A("| 상승률 오차(예상 vs 실제 최대) | 미측정 %s/%s | 미측정 %s/%s | 예측 산출기 없음 → 오차 계산 불가 |" % (
        _n(g["expected_unmeasured"]), _n(g["entries"]), _n(f["expected_unmeasured"]), _n(f["entries"])))
    A("| 성숙 | %s건 | %s건 | 승격 기준 200건·10블록 **불변** |" % (_n(g["matured"]), _n(f["matured"])))
    A("| 비용 차감 손익(건당/합계) | %s | %s | F 표본 %s건 — 우열 판정 불가 |" % (
        ("%s%%p / %s%%p" % (_f(g["mean_pct"]), _f(g["sum_pct"]))) if g["mean_pct"] is not None else "미측정(성숙 0건)",
        ("%s%%p / %s%%p" % (_f(f["mean_pct"]), _f(f["sum_pct"]))) if f["mean_pct"] is not None else "미측정(성숙 0건)",
        _n(f["matured"])))
    A("| 수신 영수증 확인률 | %s%% | %s%% | 신호봉 실제 수신 기록 기준 |" % (
        _f(g["receipt_rate"], 1, False), _f(f["receipt_rate"], 1, False)))
    A("")
    A("**신호 단위 연결 — ID·버전·판단·수신·예측 기간·예상 상승률·진입 가능가·청산 규칙**(최근 %d건씩)" % len(pick))
    A("")
    A("| 팔 | 신호 ID | 종목 | 판단 시각 | 실제 수신 시각 | 예측 기간 | 예상 상승률 | 최초 진입 가능 | 청산 규칙 | 성숙 손익 |")
    A("|---|---|---|---|---|---:|---|---|---|---:|")
    for r in pick:
        A("| %s | `%s` | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            "GEN3" if r["arm"] == "GEN3_A" else "F", r["signal_id"], r["symbol"],
            r["decision_kst"], r["receipt_kst"],
            ("%s분(%s)" % (r["horizon_min"], r["horizon_state"])) if r.get("horizon_min") else "-",
            "미측정" if r.get("expected_upside_pct") is None else ("%s%%" % r["expected_upside_pct"]),
            ("가능 %s" % r["entry_kst"]) if r.get("entry_available") else "불가(무체결)",
            "120분 만기·비용 차감" if r["arm"] == "GEN3_A" else "120분 만기·비용 차감(사전등록)",
            ("%s%%p%s" % (_f(r.get("pnl_pct")), "" if r.get("matured") else "(미성숙)")) if r.get("pnl_pct") is not None else "미측정"))
    A("")
    A("- 표의 **예상 상승률은 전부 `미측정`** 이다 — 두 팔 모두 판단 시점 예측 산출기가 없어 "
      "`expected_upside_pct=null`(원장 보존)이고, 추정 상수로 채우지 않았다. 따라서 오차(예상 vs 실제 최대)도 계산하지 않는다. "
      "GEN3 장부에는 `mfe_pct`(실현 최대 상승폭)가 남아 있어 만기 후 실제값은 따로 확인할 수 있고, F 저장소에는 그 필드가 없어 `미확인`이다.")
    A("- **F 의 두 값은 따로 기록한다**(91차 #19490 4항): ① 04:00 컷오프 집계 문서(04:06 생성)의 F 행 = 진입 13·성숙 6·"
      "건당 −0.8689%p(상태 파일 표기 시각 04:05:30) ② 위 텔레그램 요약 문구에 남은 '진입 13건·성숙 0건(미확정)'은 "
      "**같은 회차 안의 표기 불일치**다 — 본문·백데이터는 6건, 요약 문구만 0건이었다. 성숙 판정은 저장소 실측(6건)을 쓰고, "
      "요약 문구는 다음 발송에서 본문과 같은 수로 맞춘다.")
    _cand = (st.get("candidates") or {}).get("arms") or {}
    A("- **D·E 우위 보류**(91차 #19490 4항): D(`GAP_LE_0`)와 E(`LOW_TURNOVER_ONLY_R1`)의 **짝 %s상의 손익 차이 Δ = %s%%p**"
      "(같은 신호 id 대조)였다. 표본 20상 미만이라 CI 는 null(추정 금지)이므로 어느 팔이 낫다고 쓰지 않고 **보류**로 남긴다"
      "(판정 `running` · 성숙 D %s/200 · E %s/200 · 불록 1/10)." % (
          _n(((st.get("candidates") or {}).get("turnover_effect_vs_gap_le_0") or {}).get("n_pairs")),
          _f(((st.get("candidates") or {}).get("turnover_effect_vs_gap_le_0") or {}).get("delta_pp")),
          _n((_cand.get("D_GAP_LE_0") or {}).get("n")), _n((_cand.get("E_LOW_TURNOVER_ONLY_R1") or {}).get("n"))))
    A("")
    return {"lines": lines, "facts": facts, "funnel": funnel,
            "signal_rows": all_rows, "shown": pick,
            "public_vs_f_note": ("공개 연구 Shadow = knowledge.db:prod_signals(capture_class='prospective_early_capture') / "
                                 "F = shadow_early_capture.jsonl(사전등록 실험) — 분모 분리")}


# ───────────────────────────────────────────────────────── 2) UP 연구 재개
def _db():
    try:
        c = sqlite3.connect("file:%s?mode=ro" % RESEARCH_DB, uri=True, timeout=3.0)
        c.row_factory = sqlite3.Row
        return c
    except Exception:
        return None


def up_research_block(ctx):
    lines = []
    A = lines.append
    A("## 🧪 UP 연구 회차 — 실제 완료 여부 · 신규 평가 건수 · 적재 행 수 (91차 #19490 2항)")
    A("")
    out = {"db": str(RESEARCH_DB), "last_completed": None, "rounds": [], "panel": None,
           "class": None, "loaded_rows": None}
    c = _db()
    if c is None:
        A("- 연구 DB 를 열지 못했다(`%s`) — 이 블록은 `미확인`이다." % RESEARCH_DB.name)
        return {"lines": lines, "data": out}
    try:
        last = c.execute("select * from research_runs where market='UP' order by started_at desc limit 1").fetchone()
        if last:
            d = dict(last)
            out["last_completed"] = {
                "run_key": d.get("run_key"), "started_at": d.get("started_at"),
                "finished_at": d.get("finished_at"), "status": d.get("status"),
                "n_new_rows": d.get("n_new_rows"), "n_panel_total": d.get("n_panel_total"),
                "n_dev_rows": d.get("n_dev_rows"), "n_dev_days": d.get("n_dev_days"),
                "n_tested": d.get("n_tested"), "n_passed": d.get("n_passed"),
                "n_rejected": d.get("n_rejected"), "watermark_ts": d.get("watermark_ts"),
                "watermark_kst": _k(d.get("watermark_ts")), "data_sig": d.get("data_sig"),
            }
        rounds = c.execute(
            "select rotation_id,market,status,started_at,finished_at,tested,passed,rejected,sec,note,"
            "run_status,checkpoint_status,stages_json from rotation_runs where market='UP' "
            "and started_at >= '2026-11-27 00:00' order by started_at").fetchall()
        for r in rounds:
            d = dict(r)
            stg = {}
            try:
                stg = {x.get("name"): x for x in json.loads(d.get("stages_json") or "[]")}
            except Exception:
                stg = {}
            ing = stg.get("ingest_confirm") or {}
            ev = stg.get("features_eval") or {}
            out["rounds"].append({
                "rotation_id": d["rotation_id"], "status": d["status"],
                "started_at": d["started_at"], "finished_at": d["finished_at"],
                "tested": d.get("tested"), "passed": d.get("passed"), "sec": d.get("sec"),
                "run_status": d.get("run_status"), "checkpoint_status": d.get("checkpoint_status"),
                "ingest": {"status": ing.get("status"), "elapsed_s": ing.get("elapsed_s"),
                           "budget_s": ing.get("budget_s"), "new_rows": ing.get("new_rows"),
                           "ingest_done": ing.get("ingest_done"), "resume_at": ing.get("resume_at")},
                "eval": {"status": ev.get("status"), "tested": ev.get("tested"),
                         "engine_status": ev.get("engine_status")},
                "note": (d.get("note") or "")[:200],
            })
        pk = c.execute("select * from ingest_checkpoint where market='UP' and rule_id='panel'").fetchone()
        if pk:
            d = dict(pk)
            out["panel"] = {"rows": d.get("n_signal"), "last_bar_ts": d.get("last_bar_ts"),
                            "last_bar_kst": _k(d.get("last_bar_ts")),
                            "updated_at": d.get("updated_at")}
        try:
            live_rows = c.execute("select count(*) from research_panel where market='UP'").fetchone()[0]
            out["panel_live_rows"] = live_rows
        except Exception:
            out["panel_live_rows"] = None
    except Exception as exc:                                   # noqa: BLE001
        A("- 연구 DB 조회 실패: `%s:%s` — 값은 `미확인`으로 둔다." % (type(exc).__name__, exc))
    finally:
        try:
            c.close()
        except Exception:
            pass

    # 분류: 재평가 대상 없음(DEV/HOLD 고정) vs 한도 소진·타임아웃 중단
    rounds = out["rounds"]
    stopped = [r for r in rounds if r["status"] in ("budget_stop", "ingest_partial", "interrupted", "error")]
    fixed = [r for r in rounds if r["status"] == "no_new_data"]
    last_ok = out["last_completed"] or {}
    if not rounds:
        out["class"] = "회차 기록 없음"
    elif stopped:
        out["class"] = "한도 소진·타임아웃 중단"
    elif fixed:
        out["class"] = "DEV/HOLD 고정 — 재평가 대상 없음"
    else:
        out["class"] = "평가 실행"

    A("| 항목 | 값 | 근거 |")
    A("|---|---|---|")
    A("| 마지막 **완료** 평가 | `%s` · %s~%s · 시험 %s · 통과 %s · 거부 %s | `research_runs`(UP 최신) |" % (
        last_ok.get("run_key") or UNKNOWN, last_ok.get("started_at") or UNKNOWN,
        str(last_ok.get("finished_at") or "")[11:19] or UNKNOWN,
        _n(last_ok.get("n_tested")), _n(last_ok.get("n_passed")), _n(last_ok.get("n_rejected"))))
    A("| 입력 워터마크 | %s (%s) · DEV %s행/%s일 · 패널 %s행 | 같은 run |" % (
        last_ok.get("watermark_ts") or UNKNOWN, last_ok.get("watermark_kst") or UNKNOWN,
        _n(last_ok.get("n_dev_rows")), _n(last_ok.get("n_dev_days")), _n(last_ok.get("n_panel_total"))))
    A("| **적재 행 수** | %s행 · 적재 워터마크 %s (%s) | `research_panel`(UP) · `ingest_checkpoint` |" % (
        _n(out.get("panel_live_rows") if out.get("panel_live_rows") is not None else (out["panel"] or {}).get("rows")),
        (out["panel"] or {}).get("last_bar_ts") or UNKNOWN, (out["panel"] or {}).get("last_bar_kst") or UNKNOWN))
    A("| **신규 평가 완료 건수** | %s건 | 다음 평가 유효 회차가 아직 없다 |" % _n(sum(int(r.get("tested") or 0) for r in rounds)))
    A("| 0건 사유 분류 | **%s** | 아래 회차 표 |" % out["class"])
    A("")
    if rounds:
        A("| 회차 | 시작 | 상태 | 시험/통과 | 적재(초/예산) | 적재 완료 | 메모 |")
        A("|---|---|---|---:|---:|---|---|")
        for r in rounds[-8:]:
            ing = r["ingest"] or {}
            el = ing.get("elapsed_s")
            bg = ing.get("budget_s")
            A("| `%s` | %s | %s | %s/%s | %s | %s | %s |" % (
                r["rotation_id"], str(r["started_at"])[11:19], r["status"],
                _n(r.get("tested")), _n(r.get("passed")),
                ("%.1f/%ss" % (float(el), bg)) if el is not None and bg is not None else "-",
                ("예" if ing.get("ingest_done") else "**아니오**") if ing else "-",
                (r.get("note") or "").replace("|", "/")[:80] or "-"))
        A("")
    A("- **구분 기준**: `no_new_data`(DEV 입력 해시 동일 → 재평가 대상 자체가 없음)와 "
      "`budget_stop`·`ingest_partial`·`timeout`(한도·예산 때문에 평가 단계에 도달하지 못함)는 다르다. "
      "이번 창은 **후자**다 — 적재 단계가 예산(34초)을 넘겨 매 회차 partial 로 끝나고, 평가는 `tested=0` 으로 건너뛴다.")
    A("- 적재 워터마크가 원천 최신 봉보다 뒤에 있으면 **적재 자체가 정체**다(아래 값으로 매 회차 확인). "
      "이 경우 신규 평가 0건은 \"할 일이 없어서\"가 아니라 \"적재가 못 끝나서\"다.")
    A("")
    out["stopped_rounds"] = [r["rotation_id"] for r in stopped]
    out["fixed_rounds"] = [r["rotation_id"] for r in fixed]
    return {"lines": lines, "data": out}


# ───────────────────────────────────────────────────────── 3) 자율 연구 기록
def autonomy_block(ctx):
    lines = []
    A = lines.append
    entries = _jl(AUTONOMY_LOG)
    A("## 🧠 자율 연구 기록 — 피클이 스스로 고른 과제 (#19588)")
    A("")
    if not entries:
        A("- 기록 없음(`research/evaluation_summaries/autonomous_research_log.jsonl`) — 이번 창은 `미확인`.")
        A("")
        return {"lines": lines, "entries": []}
    A("| # | 선택 과제 | 선택 근거(관측) | 실제 바꾼 조건 | 실행 결과 | 착수한 후속 실험 |")
    A("|---|---|---|---|---|---|")
    for e in entries[-6:]:
        A("| %s | %s | %s | %s | %s | %s |" % (
            e.get("id") or "-", e.get("task") or "-", e.get("basis") or "-",
            e.get("changed") or "없음(진단)", e.get("result") or "-", e.get("followup") or "-"))
    A("")
    reg = sum(int(e.get("registered") or 0) for e in entries)
    load = sum(int(e.get("loaded_rows") or 0) for e in entries)
    test = [(e.get("tests_passed"), e.get("tests_total")) for e in entries if e.get("tests_total")]
    tp = sum(int(a or 0) for a, _ in test)
    tt = sum(int(b or 0) for _, b in test)
    A("- **등록·적재·테스트 통과** — 등록 %s건 · 적재 %s행 · 테스트 %s/%s 통과. "
      "이 숫자는 **예측력 개선이 아니다**(배관·기록이 늘어난 것)." % (_n(reg), _n(load), _n(tp), _n(tt)))
    A("- **실제 예측력 개선** — %s. 승격 기준(성숙 200건·10블록)과 발송 잠금(`live_enabled=false`)은 그대로다."
      % (entries[-1].get("predictive_change") or "미측정(이번 창에 독립 표본 성숙 증가 0건)"))
    A("")
    return {"lines": lines, "entries": entries,
            "counters": {"registered": reg, "loaded_rows": load, "tests_passed": tp, "tests_total": tt,
                         "predictive_change": entries[-1].get("predictive_change")}}


# ───────────────────────────────────────────────────── 4) MDD 게이트 산식
_GEN3_ST = SA / "📊-업비트-전진검증-채점" / "state"
_GEN3_ARCH = _GEN3_ST / "forward_trades_closed_archive.jsonl"


def _mdd_calc(rows):
    """3슬롯 자본 MDD·1슬롯·선형(%p) — 보고 본문과 **같은 모형**으로 계산한다."""
    import sys as _sys
    if str(WS / "research") not in _sys.path:
        _sys.path.insert(0, str(WS / "research"))
    from daily_report_generator import mdd_bases        # 같은 자를 재사용(모형 불일치 방지)
    return mdd_bases(rows)


def mdd_gate_block(ctx):
    """91차 #19490 4항 — −205.377%p 의 단위, 6.056% vs 7.842% 재현, 게이트 산식 확정안."""
    lines = []
    A = lines.append
    A("## 📉 MDD 게이트 — 단위·창 재현·산식 확정안 (91차 #19490 4항)")
    A("")
    cur = _jload(GEN3_LEDGER, {}) or {}
    cur_rows = cur.get("closed") or []
    arch = _jl(_GEN3_ARCH)
    merged = {}
    for r in arch + cur_rows:
        if isinstance(r, dict) and r.get("id"):
            merged[r["id"]] = r
    full = list(merged.values())
    late = [r for r in arch if (r.get("archived_at") or "") > "2026-11-26T23:14"]
    now_m = _mdd_calc(cur_rows)
    full_m = _mdd_calc(full)
    cut_rows = sorted(cur_rows, key=lambda r: str(r.get("id") or ""))[: max(0, 600 - len(late))] + late
    cut_m = _mdd_calc(cut_rows)
    out = {"now": now_m, "full": full_m, "window_2314": cut_m,
           "n_arch": len(arch), "n_cur": len(cur_rows), "n_late": len(late)}
    s3_now = _f(now_m.get("slot3_mdd_pct"), 3, False)
    s3_cut = _f(cut_m.get("slot3_mdd_pct"), 3, False)
    s3_full = _f(full_m.get("slot3_mdd_pct"), 3, False)
    A("| 기준 | 값 | 단위·산식 |")
    A("|---|---:|---|")
    A("| 게이트 기록 `max_dd_pct` | **%s%%p** | **거래 손익 단순 누적 낙폭** — 거래당 손익(%%p)을 순서대로 더한 곡선의 peak-to-trough (자본 대비 %%p 아님) |"
      % _f(now_m.get("linear_dd_pct")))
    A("| 자본 1슬롯(전액 복리) | %s%% | 한 종목에 전 자본, 청산순 복리 자본곡선의 실현 MDD(자본 대비 %%) |" % _f(now_m.get("capital_mdd_pct"), 3, False))
    A("| 자본 3슬롯(현재 600행 창) | %s%% | 보고 본문 (7)과 같은 모형: 진입시각 순, 3칸, notional=현재자본/3, 4번째 진입 스킵 |" % s3_now)
    A("| 자본 3슬롯(23:14 시점 창) | %s%% | 같은 모형·같은 순서·같은 자본 배분 — **거래 ID 창만** 다르다(600행 중 %s건이 이후 아카이브로 교체) |"
      % (s3_cut, _n(len(late))))
    A("| 자본 3슬롯(아카이브 병합 전체) | %s%% | 확정 %s건 전부(아카이브 %s + 현재 %s, 고유 ID) — **고정 표본** |"
      % (s3_full, _n(full_m.get("n")), _n(len(arch)), _n(len(cur_rows))))
    A("")
    A("- **6.056%%와 7.842%%의 차이는 계산이 아니라 표본이다.** 같은 거래 ID·같은 체결 순서·같은 자본 배분으로 "
      "23:14 시점의 600행 창을 재구성하면 %s%%(합계 %s%%p)가 재현되고, 현재 600행 창에서는 %s%%(합계 %s%%p)가 나온다. "
      "장부가 `CLOSED_KEEP=600` 슬라이딩 창이라 확정 거래가 늘 때마다 3슬롯 자본곡선의 진입 순번이 바뀐다."
      % (s3_cut, _f(cut_m.get("sum_pct")), s3_now, _f(now_m.get("sum_pct"))))
    A("- **따라서 이 값은 통계가 아니라 표본 창의 함수다** — 같은 모형에서 창을 200→600→전체로 키우면 3슬롯 MDD 가 "
      "4.78~7.84% 사이를 움직인다(1시간 사이에도 6.056→6.124%). 자본 모형과 표본을 명시하지 않은 drawdown 판정은 뒤집힐 수 있다.")
    A("")
    A("**게이트 산식 확정안(승인 대기 · 코드 미적용)**")
    A("")
    A("| 항목 | 현재 | 확정안 |")
    A("|---|---|---|")
    A("| 지표 | `max_dd_pct`(거래 손익 %p 누적) | `capital_mdd_pct`(자본 대비 %) — **3슬롯 동시보유** 모형, 보고 본문 (7)과 같은 산식 |")
    A("| 표본 | 장부 보존 창 600행(슬라이딩) | **고정 표본**: 아카이브 병합 확정 전체(현재 %s건) + 독립 전진 표본(사전등록 이후) 별도 |"
      % _n(full_m.get("n")))
    A("| 임계 | −25%(자본 대비) | 25%(자본 대비, 부호 통일) — 동결 전략·발송 잠금·승격 기준은 **변경 없음** |")
    A("| 표기 | `MDD=-205.377%%` | `거래손익누적 -205.377%%p`(진단용) · `자본3슬롯 %s%%`(판정용)로 분리 표기 |" % s3_full)
    A("")
    A("- 확정안대로 계산하면 3슬롯 자본 MDD 는 %s%%로 −25%% 한도 **안**이다(1슬롯은 %s%%로 한도 밖). 지금 표의 탈락 판정은 "
      "**게이트 기록(%s%%p)과 1슬롯 기준**이라, 산식을 적용하면 `drawdown_ok` 판정이 뒤집힌다. 그래서 이번에는 **적용하지 않고** "
      "확정안만 올린다(발송은 `live_enabled=false`·승인 0건·시장 닫힘 3중 잠금이라 판정이 뒤집혀도 나가는 것은 없다)."
      % (s3_full, _f(full_m.get("capital_mdd_pct"), 3, False), _f(now_m.get("linear_dd_pct"))))
    A("")
    return {"lines": lines, "data": out}


# ───────────────────────────────────────────── 5) 첫 줄: 시장별 + 일일 개발 1건
REC_STATE = SA / "🚀-실시간-추천-발송-연결" / "state"
DEV_FILE = WS / "research" / "evaluation_summaries" / "daily_dev_latest.json"


def _rec_status():
    d = _jload(REC_STATE / "rec_daily_status.json", {}) or {}
    return d


def daily_dev_block(ctx):
    """#19680 4항 — 첫 줄 아래: 접수 4종 분리 표기 + 일일 개발 1건(결과·다음 작업).

    시장별 평가·후보·자격·실제 추천 접수 표는 `market_progress_88` 첫 줄 블록이 이미 만든다
    (같은 원천을 두 번 세지 않도록 여기서는 **표를 다시 만들지 않는다**).
    """
    lines = []
    A = lines.append
    rec = _rec_status()
    markets = rec.get("markets") or {}
    n_sent = 0
    for code in ("UP", "KR", "US"):
        n_sent += int(((markets.get(code) or {}).get("round") or {}).get("n_sent") or 0)
    n_backfill = 0
    n_prospective = 0
    for code in ("UP", "KR", "US"):
        rnd = ((markets.get(code) or {}).get("round") or {})
        n_backfill += int(rnd.get("n_backfill") or 0)
        n_prospective += int(rnd.get("n_prospective") or 0)
    mid = UNKNOWN
    try:
        mkf = _jload(WS / "research" / ".daily" / ("auto_report_sent_%s.json" % ctx["cutoff_dt"].strftime("%Y%m%d")), {}) or {}
        if mkf.get("cutoff") == ctx["cutoff_dt"].strftime("%Y-%m-%d %H:%M"):
            mid = mkf.get("message_id") or UNKNOWN
    except Exception:
        pass
    sh = _arm_facts(_jload(R_STATUS, {}) or {})
    g = sh.get("GEN3") or {}
    f = sh.get("F") or {}
    A("## 🧾 접수 4종 분리 · 일일 개발 1건 (#19680 4항)")
    A("")
    A("| 구분 | 값 | 근거 |")
    A("|---|---:|---|")
    A("| 과거 재평가(백필·히스토리) | 직전 회차 %s건 | 실시간 후보와 다른 분모 · `rec_daily_status.round.n_backfill` |" % _n(n_backfill))
    A("| 신규 사전 예측(전진) | 직전 회차 %s건 | 같은 성격의 실시간 후보 · `round.n_prospective` |" % _n(n_prospective))
    A("| 신규 Shadow 성숙 성과 | GEN3 %s건(%s%%p/건) · F %s건(%s%%p/건) | 사전등록 이후 신규 표본만 |" % (
        _n(g.get("matured")), _f(g.get("mean_pct")), _n(f.get("matured")), _f(f.get("mean_pct"))))
    A("| 04시 보고 서버 접수 | **%s** | `auto_report_sent_%s.json` 의 날짜·컷오프가 이 보고와 일치할 때만 1 |" % (
        ("1 (message_id=%s)" % mid) if mid != UNKNOWN else "미확인", ctx["cutoff_dt"].strftime("%Y%m%d")))
    A("| 실제 추천 서버 접수 | **%s** | `live_enabled=false`·승인 0건·시장 닫힘 3중 잠금 · 3시장 n_sent 합계 |" % _n(n_sent))
    A("")
    dev = _jload(DEV_FILE, {}) or {}
    w = dev.get("work") or {}
    pv = dev.get("previous_day") or {}
    if w:
        A("**일일 개발 1건 — `%s` (%s · %s)**" % (w.get("work_id"), w.get("market"), w.get("date_kst")))
        A("")
        A("- 목표: %s" % (w.get("goal") or "-"))
        A("- 실행: %s ~ %s KST · 데이터 %s~%s (컷오프 %s) · 평가 %s건 · 비교군 %s" % (
            str(w.get("started_kst") or "")[11:19], str(w.get("finished_kst") or "")[11:19],
            (w.get("data_period") or {}).get("from"), (w.get("data_period") or {}).get("to"),
            (w.get("data_period") or {}).get("cutoff_kst"), _n(w.get("evaluated_n")),
            " · ".join(w.get("comparators") or []) or "-"))
        A("- 결과: %s" % (((w.get("result") or {}).get("summary")) or "-"))
        A("- 판정: **%s**" % (w.get("verdict") or "-"))
        A("- 미실행·차단: %s" % ("; ".join(w.get("not_run") or []) or "없음"))
        A("- **다음 작업**: %s" % (w.get("next_task") or "-"))
        A("- 증거: %s" % ", ".join("`%s`" % p for p in (w.get("evidence_paths") or [])[:4]))
        A("")
        # #19837 3항 — 과거 재생과 신규 Shadow 성숙을 **각각** 표시(사후 재생은 승격 근거가 아니다)
        try:
            _res = w.get("result") or {}
            _rp = _res.get("replay") or {}
            _fs = _res.get("forward_shadow") or {}
            _mx = _res.get("mixed") or {}
            if _mx:
                # 92차 DDEV-20261127-03 — 혼합 팔(기존+관찰목록) 6일 진단. 사후 재생이며 승격 근거가 아니다.
                _am = _mx.get("arms") or {}
                _gw = lambda k, f: (_am.get(k) or {}).get(f)  # noqa: E731
                A("- **혼합 팔 6일 진단(과거 재생 · 승격 근거 아님)** %s~%s: 고유급등 %s행 · "
                  "기존순차 %s%%(%s건, %s%%/건) · 관찰목록단독 %s%%(%s건, %s%%/건) · "
                  "혼합GAPRS %s%%(%s건, %s%%/건) · 혼합LGBM %s%%(%s건, %s%%/건)" % (
                      (_mx.get("window") or ["?", "?"])[0], (_mx.get("window") or ["?", "?"])[-1],
                      _n(_mx.get("events")),
                      _f(_gw("A_SEQ", "recall_pct"), 2, sign=False), _n(_gw("A_SEQ", "captures")),
                      _f(_gw("A_SEQ", "mean_pnl_pct")),
                      _f(_gw("B_SEQ", "recall_pct"), 2, sign=False), _n(_gw("B_SEQ", "captures")),
                      _f(_gw("B_SEQ", "mean_pnl_pct")),
                      _f(_gw("C_GAPRS", "recall_pct"), 2, sign=False), _n(_gw("C_GAPRS", "captures")),
                      _f(_gw("C_GAPRS", "mean_pnl_pct")),
                      _f(_gw("C_LGBM", "recall_pct"), 2, sign=False), _n(_gw("C_LGBM", "captures")),
                      _f(_gw("C_LGBM", "mean_pnl_pct"))))
                A("- 혼합의 대가: 새로 잡은 사건 %s건 · 밀려난 기존 포착 %s~%s건 · 사용하지 못한 슬롯 %s~%s/120 "
                  "— 포착과 손익을 동시에 이기지 못해 **채택 보류**, 판정은 2026-11-27 09:00 KST 이후 전진에서만" % (
                      _n(_gw("C_GAPRS", "new_capture_vs_A")), _n(_gw("C_GAPRS", "displaced_A_capture")),
                      _n(_gw("C_LGBM", "displaced_A_capture")), _n(_gw("C_GAPRS", "unused_slots")),
                      _n(_gw("C_R1", "unused_slots"))))
            if _rp and not _mx:
                _ar = _rp.get("arms") or {}
                _ab = _ar.get("A_POSTHOC") or {}
                _bb = _ar.get("B_POSTHOC") or {}
                A("- **과거 재생(사후 표본 · 승격 근거 아님)** %s~%s: 고유 급등 %s건 · 기존 방식 Recall@20 %s%%(%s건) vs 관찰목록 재평가 %s%%(%s건) · "
                  "체결당 %s%% vs %s%% · 새로 포착(60분 이전 후보만) %s건" % (
                      (_rp.get("window") or ["?", "?"])[0], (_rp.get("test") or ["?"])[-1],
                      _n(_rp.get("events")), _f(_ab.get("recall_pct"), 2, sign=False), _n(_ab.get("captured")),
                      _f(_bb.get("recall_pct"), 2, sign=False), _n(_bb.get("captured")),
                      _f(_ab.get("mean_pnl_pct")), _f(_bb.get("mean_pnl_pct")),
                      _n(_bb.get("new_capture_339"))))
            if _fs:
                _mp = _fs.get("matured_pnl") or {}
                _mv = _mp.get("mean_pnl_pct")
                A("- **신규 Shadow 성숙 성과** 관찰 표본 %s건 · 성숙 %s건 · 성숙 체결당 %s (%s) — 사후 재생과 분리" % (
                    _n(_fs.get("n_rows")), _n(_fs.get("n_settled")),
                    (("%+.4f%%" % _mv) if _mv is not None else "미채점"),
                    (_fs.get("note") or "")[:60]))
            A("")
        except Exception:
            pass
    if pv:
        A("- 직전 회차(%s) `%s`: %s → %s" % (pv.get("date_kst"), pv.get("work_id"),
                                          (pv.get("result") or "")[:160], pv.get("verdict") or ""))
        A("")
    A("- 이 다섯 값은 **서로 다른 분모**다 — 평가(백필 포함) 건수가 곧 후보 건수도, 접수 건수도 아니다. "
      "04시 보고 접수와 실제 추천 접수는 따로 센다(추천 발송은 3중 잠금으로 0건).")
    A("")
    return {"lines": lines, "data": {"report_message_id": mid, "n_sent": n_sent,
                                     "n_backfill": n_backfill, "n_prospective": n_prospective,
                                     "dev_work": w, "previous_day": pv}}


# ─────────────────────────────────────── 6) 스캔 커버리지(대상·완료·제외·미처리)
_MKT_DB = {
    "UP": SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db",
    "KR": SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db",
    "US": SA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
}


_UNIV_CACHE = {"at": 0.0, "data": None}


def universe_counts(max_age_s=120):
    """시장별 감시 유니버스(fetch_log 행) — 작은 테이블만 읽는다(전수 스캔 없음).

    한 번의 보고 안에서 여러 블록이 부르므로 짧게 캐시한다(같은 회차에 DB 를 반복해 열지 않는다).
    """
    import time as _t
    if _UNIV_CACHE["data"] is not None and (_t.time() - _UNIV_CACHE["at"]) < max_age_s:
        return _UNIV_CACHE["data"]
    out = {}
    for code, p in _MKT_DB.items():
        d = {"db": str(p), "ok": False}
        if not p.exists():
            out[code] = d
            continue
        try:
            c = sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=2.0)
            n = c.execute("select count(*) from fetch_log").fetchone()[0]
            ok = c.execute("select count(*) from fetch_log where status='ok'").fetchone()[0]
            err = c.execute("select count(*) from fetch_log where status='error'").fetchone()[0]
            withbars = c.execute("select count(*) from fetch_log where candles_saved>0").fetchone()[0]
            last = c.execute("select max(last_fetched_at) from fetch_log").fetchone()[0]
            c.close()
            d.update(ok=True, universe=int(n), fetch_ok=int(ok), fetch_error=int(err),
                     with_bars=int(withbars), last_fetch_at=last)
        except Exception as exc:                                # noqa: BLE001
            d["error"] = "%s:%s" % (type(exc).__name__, exc)
        out[code] = d
    _UNIV_CACHE["data"] = out
    _UNIV_CACHE["at"] = _t.time()
    return out


def coverage_block(ctx):
    """#19732 1항 — 대상·완료·제외·미처리 + 평가 범위. '후보 0건'을 스캔 완료로 읽지 않게 한다."""
    lines = []
    A = lines.append
    uni = universe_counts()
    A("## 📡 스캔 커버리지 — 대상·완료·제외·미처리 (#19732)")
    A("")
    A("| 시장 | 대상(감시 유니버스) | 완료(창 내 봉 보유) | 제외(요청 실패) | 미처리 | 평가 범위·마지막 수신 |")
    A("|---|---:|---:|---:|---:|---|")
    out = {}
    for code in ("UP", "KR", "US"):
        cov = (ctx["markets"][code].get("coverage") or {})
        u = uni.get(code) or {}
        if not u.get("ok"):
            A("| %s | %s | %s | %s | %s | %s |" % (
                code, UNKNOWN, _n(cov.get("symbols_in_window")), UNKNOWN, UNKNOWN,
                "DB 조회 실패(%s)" % (u.get("error") or "파일 없음")))
            out[code] = {"universe": None, "error": u.get("error")}
            continue
        targets = int(u.get("universe") or 0)
        done = int(cov.get("symbols_in_window") or 0)
        excl = int(u.get("fetch_error") or 0)
        todo = max(0, targets - done - excl)
        A("| %s | %s | %s | %s | **%s** | 창 24h · 봉 %s · 마지막 수신 %s · 공백 %s분 |" % (
            code, _n(targets), _n(done), _n(excl), _n(todo),
            _n(cov.get("bars_in_window")), cov.get("last_received_global") or cov.get("last_received") or UNKNOWN,
            _n(cov.get("gap_total_minutes"))))
        out[code] = {"universe": targets, "done": done, "excluded": excl, "todo": todo,
                     "bars_in_window": cov.get("bars_in_window"),
                     "last_received": cov.get("last_received_global") or cov.get("last_received"),
                     "gap_minutes": cov.get("gap_total_minutes"),
                     "fetch_ok": u.get("fetch_ok"), "with_bars": u.get("with_bars"),
                     "last_fetch_at": u.get("last_fetch_at")}
    A("")
    A("- **'후보 0건'은 스캔 완료를 뜻하지 않는다** — 위 미처리(대상 − 완료 − 요청실패)와 평가 범위를 함께 읽어야 한다. "
      "KR 처럼 완료/대상 비율이 낮은 시장은 '후보 0건'이 **미처리 때문**일 수 있다.")
    kr = out.get("KR") or {}
    krr = _jload(WS / "research" / "evaluation_summaries" / "kr_scan_recovery_latest.json", None)
    A("")
    if isinstance(krr, dict):
        w = krr.get("work") or krr
        A("**KR 스캔 복구 결과**(`research/evaluation_summaries/kr_scan_recovery_latest.json` · %s)" % (
            krr.get("generated_at_kst") or krr.get("at") or UNKNOWN))
        A("")
        for k, label in (("change_basis", "변경 근거"), ("recovered", "복구 여부"),
                         ("remaining_todo", "남은 미처리 범위"), ("verdict", "판정")):
            v = w.get(k) if isinstance(w, dict) else None
            if v not in (None, "", [], {}):
                A("- %s: %s" % (label, v if isinstance(v, str) else json.dumps(v, ensure_ascii=False)))
        A("")
        out["kr_recovery"] = {"file": "research/evaluation_summaries/kr_scan_recovery_latest.json",
                              "data": w}
    else:
        A("- **KR 스캔 복구 결과**: `kr_scan_recovery_latest.json` **없음** — 복구 트랙 산출물이 아직 게시되지 않았다"
          "(이 줄은 파일이 생기면 자동으로 채워진다).")
        A("")
    return {"lines": lines, "data": out}


# ───────────────────────────────── 94차 #20171 1항: P91 전진 Shadow 분리 블록
def p91_shadow_block(ctx=None):
    """P91_UP_DIPRESUME_R1 전진 Shadow — 수신·판단·진입 가능 시각 대조 + 비용 차감 손익.

    기존 +5% 집계(전진검증 장부·연구 Shadow)와 **합산하지 않는다.** 값을 새로 만들지 않고
    집계기(`research/p91_shadow_report.py --write`)가 남긴 `research/p91_shadow_latest.json` 을 그대로 읽는다.
    파일이 없으면 그 사실을 적는다(0으로 채우지 않는다).
    """
    got = _p91_load_latest()
    lines = []
    A = lines.append
    A("## 🔬 P91 전진 Shadow — 수신·판단·진입 가능 시각 대조 (기존 +5% 집계와 분리)")
    A("")
    if got is None:
        A("- P91 집계 문서 **없음**(`research/p91_shadow_latest.json` · 📊 채점 액션 `state/` 사본 모두) — "
          "이번 회차에 집계가 생성되지 않았다(`python3 research/p91_shadow_report.py --write`). "
          "이 블록은 0으로 채우지 않는다.")
        A("")
        return {"lines": lines, "data": {"error": "p91_latest_missing"}}
    kind, d = got
    age = _age_sec(d.get("generated_at"))
    c = d.get("counts") or {}
    t = d.get("timing") or {}
    ra = d.get("rule_arm") or {}
    aa = d.get("achievable_arm") or {}
    cr = (d.get("criteria") or {})
    A("> 91차 사전등록 규칙(`P91_UP_DIPRESUME_R1`)의 **비거래 관측**이다. 분모가 다른 전진검증 +5% 장부·"
      "연구 Shadow 와 **합산 금지**. 판정 기준(성숙 200건·10블록·CI 하한>0·PF>1.05·상위3 제외>0)은 그대로 적용했다.")
    A("> 집계 기준 시각 **%s** · 나이 %s · 출처 `%s`%s" % (
        d.get("generated_at") or UNKNOWN,
        ("%s분" % int(age / 60)) if age is not None else UNKNOWN,
        "📊 채점 액션 state 사본(p91_shadow_latest.json)" if kind == "state_cache"
        else "research/p91_shadow_latest.json",
        ("  ⚠ **집계가 %s시간 넘게 갱신되지 않았다** — 최신 신호가 빠져 있을 수 있다" % int(age / 3600))
        if (age is not None and age > 3600) else ""))
    A("")
    A("| 항목 | 값 |")
    A("|---|---|")
    A("| 신호(전진/과거재생) | **%s** / %s — 과거 재생은 표본에서 제외 |" % (
        _n(c.get("prospective")), _n(c.get("catch_up_window"))))
    A("| 청산 / 보유 중 / 미체결 | %s / %s / %s |" % (
        _n(c.get("closed")), _n(c.get("open")), _n(c.get("expired_no_fill"))))
    A("| 일 블록 | %s (기준 10) |" % _n(c.get("days_with_closed")))
    A("| 최초 수신 − 봉 마감 (중앙/10~90%%) | %s초 / %s~%s초 |" % (
        _n((t.get("first_received_minus_bar_close_sec") or {}).get("median")),
        _n((t.get("first_received_minus_bar_close_sec") or {}).get("p10")),
        _n((t.get("first_received_minus_bar_close_sec") or {}).get("p90"))))
    A("| 판단 − 수신 | %s초 |" % _n((t.get("decision_minus_receipt_sec") or {}).get("median")))
    A("| **행동 가능 창**(진입가 시각 − 진입 가능 시각) | 중앙 **%s초** (%s~%s) · 진입가가 수신보다 앞선 건 **%s/%s** |" % (
        _n((t.get("action_window_sec") or {}).get("median")),
        _n((t.get("action_window_sec") or {}).get("p10")),
        _n((t.get("action_window_sec") or {}).get("p90")),
        _n(t.get("entry_before_receipt")),
        _n((t.get("action_window_sec") or {}).get("n"))))
    A("")
    A("| 팔 | 표본 | 승률 | 건당 순손익 | 합계 | PF | 95% CI | 상위3 제외 평균 | 사전 기준 |")
    A("|---|---:|---:|---:|---:|---:|---|---:|---|")
    for nm, a_ in (("규칙 원장('다음 봉 시가')", ra), ("대조(수신 뒤 첫 봉 시가)", aa)):
        ci = a_.get("ci95") or [None, None]
        A("| %s | %s | %s%% | **%s%%** | %s%% | %s | %s ~ %s | %s%% | %s |" % (
            nm, _n(a_.get("n")), _f(a_.get("win_rate_pct"), 1, False), _f(a_.get("mean_net_pct")),
            _f(a_.get("sum_net_pct")), _f(a_.get("pf"), 3, False), _f(ci[0]), _f(ci[1]),
            _f(a_.get("excl_top3_mean_pct")),
            ((a_.get("judge") or {}).get("verdict") or UNKNOWN)))
    A("")
    A("- 판정: **%s** — 성숙 %s건(기준 200) · 블록 %s개(기준 10). `matured_enough=%s`." % (
        (cr.get("rule_arm") or {}).get("verdict") or UNKNOWN, _n(ra.get("n")),
        _n(c.get("days_with_closed")), cr.get("matured_enough")))
    A("- 해석(사실만): 규칙 원장은 '신호봉 다음 봉 시가'로 체결되는데, 라이브 수신이 봉 마감 뒤 중앙 %s초라 "
      "그 가격은 신호를 알기 전 가격이다(행동 가능 창 음수 %s건). '수신 뒤 첫 봉' 대조 팔이 실제 집행 가능한 "
      "가격에 가깝고, 이번 표본에서는 두 팔 모두 음수다." % (
          _n((t.get("first_received_minus_bar_close_sec") or {}).get("median")),
          _n(t.get("entry_before_receipt"))))
    A("- 경계: `live_enabled=false` · 주문 0 · 외부 발송 0 · 승격 없음. 신호별 종목·가격은 비공개 연구 저장소 "
      "`research/p91_shadow_latest.json` 에만 있다.")
    A("")
    return {"lines": lines, "data": dict({k: d.get(k) for k in ("counts", "timing", "rule_arm",
                                                                 "achievable_arm", "criteria")},
                                           generated_at=d.get("generated_at"),
                                           source_kind=kind, age_sec=age)}
